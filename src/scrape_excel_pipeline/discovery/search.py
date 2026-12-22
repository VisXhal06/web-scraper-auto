"""Search providers for niche discovery: Serper and Brave API clients plus fixtures.

Each client sends one request per result page with the key in a header (never in
the URL, logs, ``repr``, exception messages, or Bronze). Every request counts
against a per-run budget (``max_requests``), including retries, because both
providers bill per request. Serper includes 2,500 free Google queries without a
card; Brave bills $5 per 1,000 requests with $5 of free credit each month.
"""

from __future__ import annotations

import contextlib
import json
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

import structlog
from curl_cffi import requests as cffi_requests

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.core.cleaner import clean_text
from scrape_excel_pipeline.core.fetcher import (
    SSRFBlockedError,
    _header,
    _parse_retry_after,
    resolve_public_http_url,
    send_pinned,
)
from scrape_excel_pipeline.models import utcnow

logger = structlog.get_logger(__name__)

BRAVE_WEB_SEARCH_URL = "https://api.search.brave.com/res/v1/web/search"
BRAVE_MAX_COUNT = 20
BRAVE_MAX_OFFSET = 9
SERPER_SEARCH_URL = "https://google.serper.dev/search"
SERPER_MAX_COUNT = 20
SERPER_MAX_OFFSET = 9
MAX_QUERY_CHARS = 600
MAX_QUERY_WORDS = 75
DEFAULT_TIMEOUT_S = 20.0
DEFAULT_MIN_INTERVAL_S = 1.0
DEFAULT_MAX_ATTEMPTS = 3
MAX_BACKOFF_S = 30.0
SUPPORTED_PROVIDERS: tuple[str, ...] = ("brave", "serper")
MISSING_KEY_MESSAGE = "Set SEARCH_API_KEY in .env (API key for SEARCH_PROVIDER)"

_TAG_RE = re.compile(r"<[^>]+>")
_COUNTRY_RE = re.compile(r"^[A-Za-z]{2}$")
# LDH hostname after IDNA encoding: dot-separated labels of letters, digits and inner
# hyphens, at least two labels, TLD starting with a letter. ``str.encode("idna")``
# alone does not enforce this (it accepts ``=1+2`` as a label).
_LDH_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_HOSTNAME_RE = re.compile(
    rf"^(?=.{{1,253}}$)(?:{_LDH_LABEL}\.)+[a-z](?:[a-z0-9-]{{0,61}}[a-z0-9])?$"
)
RATE_LIMITED_MESSAGE = "Brave rate limited (or quota exhausted); try later"
SERPER_RATE_LIMITED_MESSAGE = "Serper rate limited (or free queries exhausted); try later"


def rate_limited_message(provider: str) -> str:
    """User-facing rate-limit message for the provider that answered 429."""
    name = (provider or "").strip().lower()
    if name == "serper":
        return SERPER_RATE_LIMITED_MESSAGE
    if name == "brave":
        return RATE_LIMITED_MESSAGE
    return "Search API rate limited (or quota exhausted); try later"


class SearchProviderError(Exception):
    """Search API failure with an actionable message (never contains the API key)."""


class SearchBudgetExhausted(SearchProviderError):
    """The per-run request budget is used up; callers keep the results they have."""


class SearchRateLimited(SearchProviderError):
    """The search API answered 429 (rate limit or quota) and no retry is possible.

    Raised without sleeping when the request budget is already used up, after the
    last allowed attempt, or immediately when the quota is exhausted.
    """


@dataclass(frozen=True)
class SearchResult:
    """One organic web result."""

    query: str
    offset: int
    position: int
    url: str
    title: str = ""
    description: str = ""
    profile_name: str = ""

    @property
    def rank(self) -> int:
        """1-based rank within its query, assuming full pages of ``BRAVE_MAX_COUNT``."""
        return self.offset * BRAVE_MAX_COUNT + self.position


@dataclass(frozen=True)
class SearchPage:
    """One search response page plus the raw JSON payload for Bronze."""

    provider: str
    query: str
    offset: int
    status_code: int
    fetched_at_utc: datetime
    results: tuple[SearchResult, ...]
    more_results_available: bool
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


class SearchProvider(Protocol):
    """Pluggable web search backend (Serper and Brave today)."""

    name: str
    requests_used: int
    max_requests: int

    def search_page(self, query: str, offset: int) -> SearchPage: ...

    def close(self) -> None: ...


def validate_query(query: str) -> str:
    """Collapse whitespace and enforce Brave's 1-600 chars / <= 75 words limits."""
    text = " ".join(str(query or "").split())
    if not text:
        raise ValueError("Search query is empty")
    if len(text) > MAX_QUERY_CHARS:
        raise ValueError(f"Search query is longer than {MAX_QUERY_CHARS} characters")
    if len(text.split(" ")) > MAX_QUERY_WORDS:
        raise ValueError(f"Search query has more than {MAX_QUERY_WORDS} words")
    return text


def _plain(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return clean_text(_TAG_RE.sub(" ", value)) or ""


def is_public_result_url(url: str) -> bool:
    """True for an ``http(s)`` URL whose host is a valid DNS hostname (IDNA allowed).

    Rejects ``javascript:``/``data:``/scheme-less values, userinfo, IP literals, and
    hosts with formula characters such as ``=1+2.acme.com`` (CWE-1236).
    """
    try:
        parts = urlsplit(url)
        host = parts.hostname
    except ValueError:
        return False
    if parts.scheme.lower() not in ("http", "https") or not host:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    try:
        ascii_host = host.rstrip(".").encode("idna").decode("ascii").lower()
    except UnicodeError:
        return False
    return bool(_HOSTNAME_RE.match(ascii_host))


def parse_brave_payload(
    payload: dict[str, Any], query: str, offset: int
) -> tuple[tuple[SearchResult, ...], bool]:
    """Read ``web.results[]`` and ``query.more_results_available`` from a Brave response."""
    web = payload.get("web")
    raw_results = web.get("results") if isinstance(web, dict) else None
    results: list[SearchResult] = []
    for item in raw_results if isinstance(raw_results, list) else []:
        if not isinstance(item, dict):
            continue
        url = item.get("url")
        if not isinstance(url, str) or not is_public_result_url(url.strip()):
            continue
        profile = item.get("profile")
        profile_name = _plain(profile.get("name")) if isinstance(profile, dict) else ""
        results.append(
            SearchResult(
                query=query,
                offset=offset,
                position=len(results) + 1,
                url=url.strip(),
                title=_plain(item.get("title")),
                description=_plain(item.get("description")),
                profile_name=profile_name,
            )
        )
    meta = payload.get("query")
    more = bool(meta.get("more_results_available")) if isinstance(meta, dict) else False
    return tuple(results), more


def parse_serper_payload(
    payload: dict[str, Any],
    query: str,
    offset: int,
    *,
    page_size: int = SERPER_MAX_COUNT,
) -> tuple[tuple[SearchResult, ...], bool]:
    """Read ``organic[]`` results from a Serper Google SERP response.

    Only result URLs passing the public-URL guard are kept; positions are
    renumbered over kept results. More pages are assumed while a full page of
    linked results is returned and the page limit (offset 0-9) is not reached.
    """
    organic = payload.get("organic")
    items = (
        [item for item in organic if isinstance(item, dict)] if isinstance(organic, list) else []
    )
    results: list[SearchResult] = []
    for item in items:
        link = item.get("link")
        if not isinstance(link, str) or not is_public_result_url(link.strip()):
            continue
        results.append(
            SearchResult(
                query=query,
                offset=offset,
                position=len(results) + 1,
                url=link.strip(),
                title=_plain(item.get("title")),
                description=_plain(item.get("snippet")),
            )
        )
    linked = sum(1 for item in items if isinstance(item.get("link"), str))
    more = linked >= max(1, int(page_size)) and 0 <= int(offset) < SERPER_MAX_OFFSET
    return tuple(results), more


def _error_code(payload: Any) -> str:
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict) and isinstance(error.get("code"), str):
            return str(error["code"]).strip().upper()
    return ""


def _json_body(response: Any) -> Any:
    content = getattr(response, "content", None)
    if isinstance(content, (bytes, bytearray)):
        text = bytes(content).decode("utf-8", errors="replace")
    else:
        raw_text = getattr(response, "text", "")
        text = raw_text if isinstance(raw_text, str) else ""
    try:
        return json.loads(text) if text.strip() else None
    except ValueError:
        return None


def _as_utc(value: datetime) -> datetime:
    return (value if value.tzinfo is not None else value.replace(tzinfo=UTC)).astimezone(UTC)


class BraveSearchClient:
    """Budgeted, paced, retrying Brave Web Search client built on curl_cffi."""

    name = "brave"

    def __init__(
        self,
        api_key: str,
        *,
        country: str = "IN",
        search_lang: str = "en",
        safesearch: str = "moderate",
        count: int = BRAVE_MAX_COUNT,
        max_requests: int = 3,
        session_factory: Callable[[], Any] | None = None,
        impersonate: str = "chrome",
        timeout_s: float = DEFAULT_TIMEOUT_S,
        min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        resolve_dns: bool = True,
        now_fn: Callable[[], datetime] = utcnow,
    ) -> None:
        key = (api_key or "").strip()
        if not key:
            raise SearchProviderError(MISSING_KEY_MESSAGE)
        country_code = (country or "").strip()
        if not _COUNTRY_RE.match(country_code):
            raise ValueError(f"country must be a 2-letter code, got {country!r}")
        self._api_key = key
        self.country = country_code.upper()
        self.search_lang = (search_lang or "en").strip().lower()
        self.safesearch = safesearch
        self.count = max(1, min(BRAVE_MAX_COUNT, int(count)))
        self.max_requests = max(0, int(max_requests))
        self.requests_used = 0
        self._session_factory = session_factory
        self._impersonate = impersonate
        self._session: Any | None = None
        self.timeout_s = float(timeout_s)
        self.min_interval_s = max(DEFAULT_MIN_INTERVAL_S, float(min_interval_s))
        self.max_attempts = max(1, int(max_attempts))
        self._sleep = sleep
        self._monotonic = monotonic
        self._resolve_dns = resolve_dns
        self._now_fn = now_fn
        self._last_request_at: float | None = None

    def __repr__(self) -> str:
        return (
            f"BraveSearchClient(country={self.country!r}, count={self.count}, "
            f"requests_used={self.requests_used}, max_requests={self.max_requests})"
        )

    def __enter__(self) -> BraveSearchClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._session is not None:
            with contextlib.suppress(Exception):
                self._session.close()
            self._session = None

    def _scrub(self, text: str) -> str:
        return text.replace(self._api_key, "***")

    def _get_session(self) -> Any:
        if self._session is None:
            factory = self._session_factory
            # trust_env=False: an ambient HTTP(S)_PROXY would bypass the DNS pin.
            self._session = (
                factory()
                if factory
                else cffi_requests.Session(impersonate=self._impersonate, trust_env=False)
            )
        return self._session

    def _headers(self) -> dict[str, str]:
        return {
            "X-Subscription-Token": self._api_key,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        }

    def _pace(self) -> None:
        if self._last_request_at is not None:
            wait = self.min_interval_s - (self._monotonic() - self._last_request_at)
            if wait > 0:
                self._sleep(wait)
        self._last_request_at = self._monotonic()

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return retry_after  # already capped at RETRY_AFTER_CAP_S (120 s)
        return min(MAX_BACKOFF_S, 2.0**attempt)

    def search_page(self, query: str, offset: int) -> SearchPage:
        """Fetch one result page; ``offset`` is Brave's zero-based page index (0-9)."""
        q = validate_query(query)
        if not 0 <= int(offset) <= BRAVE_MAX_OFFSET:
            raise ValueError(f"offset must be between 0 and {BRAVE_MAX_OFFSET}")
        params = {
            "q": q,
            "count": str(self.count),
            "offset": str(int(offset)),
            "country": self.country,
            "search_lang": self.search_lang,
            "safesearch": self.safesearch,
            "result_filter": "web",
        }
        attempt = 0
        while True:
            attempt += 1
            if self.requests_used >= self.max_requests:
                raise SearchBudgetExhausted(f"Search request budget of {self.max_requests} reached")
            try:
                target = resolve_public_http_url(
                    BRAVE_WEB_SEARCH_URL, resolve_dns=self._resolve_dns
                )
            except SSRFBlockedError as exc:
                raise SearchProviderError(f"Brave endpoint failed URL validation: {exc}") from None
            self._pace()
            self.requests_used += 1
            try:
                # Pinned to the IPs validated above for this one request.
                response = send_pinned(
                    self._get_session(),
                    "get",
                    BRAVE_WEB_SEARCH_URL,
                    target,
                    params=params,
                    headers=self._headers(),
                    timeout=self.timeout_s,
                    allow_redirects=False,
                    accept_encoding="gzip",
                )
            except Exception as exc:
                message = self._scrub(f"{type(exc).__name__}: {exc}")[:300]
                logger.warning(
                    "search_network_error", provider=self.name, attempt=attempt, error=message
                )
                if attempt >= self.max_attempts:
                    raise SearchProviderError(
                        f"Network error calling Brave Search after {attempt} attempts: {message}"
                    ) from None
                if self.requests_used >= self.max_requests:
                    raise SearchBudgetExhausted(
                        f"Search request budget of {self.max_requests} reached"
                    ) from None
                self._sleep(self._backoff(attempt, None))
                continue

            status = int(getattr(response, "status_code", 0) or 0)
            now = _as_utc(self._now_fn())
            payload = _json_body(response)
            code = _error_code(payload)
            logger.info(
                "search_request",
                provider=self.name,
                query=q,
                offset=int(offset),
                status=status,
                code=code or None,
                attempt=attempt,
            )
            if 200 <= status <= 299:
                if not isinstance(payload, dict):
                    raise SearchProviderError("Brave Search returned a non-JSON response")
                results, more = parse_brave_payload(payload, q, int(offset))
                return SearchPage(
                    provider=self.name,
                    query=q,
                    offset=int(offset),
                    status_code=status,
                    fetched_at_utc=now,
                    results=results,
                    more_results_available=more,
                    raw=payload,
                )
            if status == 429 and code == "QUOTA_LIMITED":
                raise SearchRateLimited(
                    "Brave Search quota exhausted (QUOTA_LIMITED). Wait for the monthly quota "
                    "to reset or raise the limit in the Brave Search API dashboard."
                )
            if status == 429 or 500 <= status <= 599:
                detail = f"HTTP {status} {code}" if code else f"HTTP {status}"
                if attempt >= self.max_attempts:
                    error = SearchRateLimited if status == 429 else SearchProviderError
                    raise error(
                        f"Brave Search still failing after {attempt} attempts ({detail}). "
                        "Try again later or lower --pages."
                    )
                # Never sleep for a retry the budget cannot pay for.
                if self.requests_used >= self.max_requests:
                    if status == 429:
                        raise SearchRateLimited(
                            f"Brave Search rate limited ({detail}) and the request budget of "
                            f"{self.max_requests} is used up."
                        )
                    raise SearchBudgetExhausted(
                        f"Search request budget of {self.max_requests} reached"
                    )
                headers = getattr(response, "headers", None) or {}
                retry_after = _parse_retry_after(_header(headers, "retry-after"), now)
                self._sleep(self._backoff(attempt, retry_after))
                continue
            raise SearchProviderError(self._permanent_error_message(status, code))

    @staticmethod
    def _permanent_error_message(status: int, code: str) -> str:
        if code == "SUBSCRIPTION_TOKEN_INVALID":
            return (
                "Brave Search rejected SEARCH_API_KEY (SUBSCRIPTION_TOKEN_INVALID). "
                "Check the key in .env."
            )
        if code == "SUBSCRIPTION_NOT_FOUND":
            return (
                "Brave Search subscription not found (SUBSCRIPTION_NOT_FOUND). Subscribe the "
                "key to a Search plan in the Brave Search API dashboard."
            )
        if status in (401, 403):
            return (
                f"Brave Search refused the request (HTTP {status}). Check SEARCH_API_KEY in .env."
            )
        suffix = f" {code}" if code else ""
        return f"Brave Search request failed (HTTP {status}{suffix})."


class SerperSearchClient:
    """Budgeted, paced, retrying Serper Google Search client built on curl_cffi."""

    name = "serper"

    def __init__(
        self,
        api_key: str,
        *,
        country: str = "IN",
        search_lang: str = "en",
        count: int = SERPER_MAX_COUNT,
        max_requests: int = 3,
        session_factory: Callable[[], Any] | None = None,
        impersonate: str = "chrome",
        timeout_s: float = DEFAULT_TIMEOUT_S,
        min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        resolve_dns: bool = True,
        now_fn: Callable[[], datetime] = utcnow,
    ) -> None:
        key = (api_key or "").strip()
        if not key:
            raise SearchProviderError(MISSING_KEY_MESSAGE)
        country_code = (country or "").strip()
        if not _COUNTRY_RE.match(country_code):
            raise ValueError(f"country must be a 2-letter code, got {country!r}")
        self._api_key = key
        self.country = country_code.upper()
        self.search_lang = (search_lang or "en").strip().lower()
        self.count = max(1, min(SERPER_MAX_COUNT, int(count)))
        self.max_requests = max(0, int(max_requests))
        self.requests_used = 0
        self._session_factory = session_factory
        self._impersonate = impersonate
        self._session: Any | None = None
        self.timeout_s = float(timeout_s)
        self.min_interval_s = max(DEFAULT_MIN_INTERVAL_S, float(min_interval_s))
        self.max_attempts = max(1, int(max_attempts))
        self._sleep = sleep
        self._monotonic = monotonic
        self._resolve_dns = resolve_dns
        self._now_fn = now_fn
        self._last_request_at: float | None = None

    def __repr__(self) -> str:
        return (
            f"SerperSearchClient(country={self.country!r}, count={self.count}, "
            f"requests_used={self.requests_used}, max_requests={self.max_requests})"
        )

    def __enter__(self) -> SerperSearchClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._session is not None:
            with contextlib.suppress(Exception):
                self._session.close()
            self._session = None

    def _scrub(self, text: str) -> str:
        return text.replace(self._api_key, "***")

    def _get_session(self) -> Any:
        if self._session is None:
            factory = self._session_factory
            # trust_env=False: an ambient HTTP(S)_PROXY would bypass the DNS pin.
            self._session = (
                factory()
                if factory
                else cffi_requests.Session(impersonate=self._impersonate, trust_env=False)
            )
        return self._session

    def _headers(self) -> dict[str, str]:
        return {
            "X-API-KEY": self._api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
        }

    def _body(self, query: str, offset: int) -> dict[str, Any]:
        return {
            "q": query,
            "gl": self.country.lower(),
            "hl": self.search_lang,
            "num": self.count,
            "page": int(offset) + 1,
        }

    def _pace(self) -> None:
        if self._last_request_at is not None:
            wait = self.min_interval_s - (self._monotonic() - self._last_request_at)
            if wait > 0:
                self._sleep(wait)
        self._last_request_at = self._monotonic()

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return retry_after  # already capped at RETRY_AFTER_CAP_S (120 s)
        return min(MAX_BACKOFF_S, 2.0**attempt)

    def _permanent_error_message(self, status: int, payload: Any, code: str) -> str:
        detail = ""
        if isinstance(payload, dict):
            for key_name in ("message", "detail"):
                raw = payload.get(key_name)
                if isinstance(raw, str) and raw.strip():
                    detail = self._scrub(" ".join(raw.split()))[:160]
                    break
        if status in (401, 403):
            suffix = f": {detail}." if detail else "."
            return (
                f"Serper refused the request (HTTP {status}){suffix} "
                "Check SEARCH_API_KEY and your free queries in the Serper dashboard."
            )
        suffix = f": {detail}" if detail else (f" ({code})" if code else "")
        return f"Serper Search request failed (HTTP {status}{suffix})."

    def search_page(self, query: str, offset: int) -> SearchPage:
        """Fetch one result page; Serper's ``page`` is one-based (offset + 1)."""
        q = validate_query(query)
        if not 0 <= int(offset) <= SERPER_MAX_OFFSET:
            raise ValueError(f"offset must be between 0 and {SERPER_MAX_OFFSET}")
        body = self._body(q, int(offset))
        attempt = 0
        while True:
            attempt += 1
            if self.requests_used >= self.max_requests:
                raise SearchBudgetExhausted(f"Search request budget of {self.max_requests} reached")
            try:
                target = resolve_public_http_url(SERPER_SEARCH_URL, resolve_dns=self._resolve_dns)
            except SSRFBlockedError as exc:
                raise SearchProviderError(f"Serper endpoint failed URL validation: {exc}") from None
            self._pace()
            self.requests_used += 1
            try:
                # Pinned to the IPs validated above for this one request.
                response = send_pinned(
                    self._get_session(),
                    "post",
                    SERPER_SEARCH_URL,
                    target,
                    json=body,
                    headers=self._headers(),
                    timeout=self.timeout_s,
                    allow_redirects=False,
                    accept_encoding="gzip",
                )
            except Exception as exc:
                message = self._scrub(f"{type(exc).__name__}: {exc}")[:300]
                logger.warning(
                    "search_network_error", provider=self.name, attempt=attempt, error=message
                )
                if attempt >= self.max_attempts:
                    raise SearchProviderError(
                        f"Network error calling Serper Search after {attempt} attempts: {message}"
                    ) from None
                if self.requests_used >= self.max_requests:
                    raise SearchBudgetExhausted(
                        f"Search request budget of {self.max_requests} reached"
                    ) from None
                self._sleep(self._backoff(attempt, None))
                continue

            status = int(getattr(response, "status_code", 0) or 0)
            now = _as_utc(self._now_fn())
            payload = _json_body(response)
            code = _error_code(payload)
            logger.info(
                "search_request",
                provider=self.name,
                query=q,
                offset=int(offset),
                status=status,
                code=code or None,
                attempt=attempt,
            )
            if 200 <= status <= 299:
                if not isinstance(payload, dict):
                    raise SearchProviderError("Serper Search returned a non-JSON response")
                results, more = parse_serper_payload(payload, q, int(offset), page_size=self.count)
                return SearchPage(
                    provider=self.name,
                    query=q,
                    offset=int(offset),
                    status_code=status,
                    fetched_at_utc=now,
                    results=results,
                    more_results_available=more,
                    raw=payload,
                )
            if status == 429 or 500 <= status <= 599:
                detail = f"HTTP {status}" + (f" {code}" if code else "")
                retrying = attempt < self.max_attempts
                if retrying and self.requests_used < self.max_requests:
                    headers = getattr(response, "headers", None) or {}
                    retry_after = _parse_retry_after(_header(headers, "retry-after"), now)
                    self._sleep(self._backoff(attempt, retry_after))
                    continue
                if status == 429:
                    if retrying:
                        raise SearchRateLimited(
                            f"Serper Search rate limited ({detail}) and the request budget of "
                            f"{self.max_requests} is used up."
                        )
                    raise SearchRateLimited(
                        f"Serper Search still rate limited after {attempt} attempts ({detail}). "
                        "Try again later or lower --pages."
                    )
                if retrying:
                    raise SearchBudgetExhausted(
                        f"Search request budget of {self.max_requests} reached"
                    )
                raise SearchProviderError(
                    f"Serper Search still failing after {attempt} attempts ({detail}). "
                    "Try again later or lower --pages."
                )
            raise SearchProviderError(self._permanent_error_message(status, payload, code))


class FixtureSearchProvider:
    """Offline provider serving saved Brave or Serper JSON responses from a directory.

    ``manifest.json`` (optional) maps ``"<query>|<offset>"`` to a file name; without an
    entry, ``page-<offset>.json`` is used. A missing page behaves like the end of results.
    """

    name = "fixtures"

    def __init__(
        self,
        directory: Path,
        *,
        max_requests: int = 3,
        now_fn: Callable[[], datetime] = utcnow,
    ) -> None:
        self.directory = Path(directory)
        if not self.directory.is_dir():
            raise FileNotFoundError(f"Search fixture directory not found: {self.directory}")
        manifest_path = self.directory / "manifest.json"
        self._manifest: dict[str, str] = {}
        if manifest_path.is_file():
            raw = json.loads(manifest_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError(f"Search fixture manifest must be a JSON object: {manifest_path}")
            self._manifest = {str(key): str(value) for key, value in raw.items()}
        self.max_requests = max(0, int(max_requests))
        self.requests_used = 0
        self._now_fn = now_fn

    def close(self) -> None:
        return None

    def search_page(self, query: str, offset: int) -> SearchPage:
        q = validate_query(query)
        if self.requests_used >= self.max_requests:
            raise SearchBudgetExhausted(f"Search request budget of {self.max_requests} reached")
        self.requests_used += 1
        name = self._manifest.get(f"{q}|{int(offset)}", f"page-{int(offset)}.json")
        path = self.directory / name
        now = _as_utc(self._now_fn())
        if not path.is_file():
            return SearchPage(self.name, q, int(offset), 404, now, (), False, {})
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise SearchProviderError(f"Search fixture is not a JSON object: {path}")
        if isinstance(payload.get("web"), dict):
            results, more = parse_brave_payload(payload, q, int(offset))
        else:
            results, more = parse_serper_payload(payload, q, int(offset))
        return SearchPage(self.name, q, int(offset), 200, now, results, more, payload)


def make_search_provider(
    settings: Settings,
    *,
    max_requests: int,
    country: str = "IN",
    offline_dir: Path | None = None,
    session_factory: Callable[[], Any] | None = None,
    now_fn: Callable[[], datetime] = utcnow,
) -> SearchProvider:
    """Build the configured provider; fixtures win when ``offline_dir`` is given."""
    if offline_dir is not None:
        return FixtureSearchProvider(offline_dir, max_requests=max_requests, now_fn=now_fn)
    provider = (settings.search_provider or "serper").strip().lower()
    if provider not in SUPPORTED_PROVIDERS:
        raise SearchProviderError(
            f"Search provider {provider!r} is not supported yet; set SEARCH_PROVIDER="
            + " or ".join(SUPPORTED_PROVIDERS)
        )
    if not settings.search_api_key or not settings.search_api_key.strip():
        raise SearchProviderError(MISSING_KEY_MESSAGE)
    if provider == "serper":
        return SerperSearchClient(
            settings.search_api_key,
            country=country,
            max_requests=max_requests,
            session_factory=session_factory,
            impersonate=settings.impersonate,
            now_fn=now_fn,
        )
    return BraveSearchClient(
        settings.search_api_key,
        country=country,
        max_requests=max_requests,
        session_factory=session_factory,
        impersonate=settings.impersonate,
        now_fn=now_fn,
    )


__all__ = [
    "BRAVE_WEB_SEARCH_URL",
    "BraveSearchClient",
    "FixtureSearchProvider",
    "MISSING_KEY_MESSAGE",
    "RATE_LIMITED_MESSAGE",
    "SERPER_RATE_LIMITED_MESSAGE",
    "SERPER_SEARCH_URL",
    "SUPPORTED_PROVIDERS",
    "SearchBudgetExhausted",
    "SearchPage",
    "SearchProvider",
    "SearchProviderError",
    "SearchRateLimited",
    "SearchResult",
    "SerperSearchClient",
    "is_public_result_url",
    "make_search_provider",
    "parse_brave_payload",
    "parse_serper_payload",
    "rate_limited_message",
    "validate_query",
]
