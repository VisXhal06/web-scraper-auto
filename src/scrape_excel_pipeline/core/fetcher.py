"""Polite, SSRF-guarded HTTP fetcher with robots.txt, pacing, retries, and fixtures."""

from __future__ import annotations

import contextlib
import ipaddress
import json
import random
import re
import socket
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

import yaml
from curl_cffi import requests as cffi_requests
from curl_cffi.const import CurlOpt
from curl_cffi.requests.exceptions import RequestException
from protego import Protego

from scrape_excel_pipeline.models import utcnow

ROBOTS_TTL_S = 24 * 60 * 60
MAX_REDIRECTS = 5
RETRY_AFTER_CAP_S = 120.0
SOFT_BLOCK_PATTERNS: tuple[str, ...] = (
    "cf-turnstile",
    "just a moment...",
    "just a moment…",
    "verify you are human",
    "access denied",
    "enable javascript and cookies",
    "captcha",
)


class FetchError(Exception):
    """Base fetch failure carrying URL/status metadata for the runner and DLQ."""

    def __init__(
        self, message: str, *, url: str | None = None, status_code: int | None = None
    ) -> None:
        super().__init__(message)
        self.message = message
        self.url = url
        self.status_code = status_code


class TransientFetchError(FetchError):
    """Retryable failure: network error, timeout, 429, 5xx, or soft block."""

    def __init__(
        self,
        message: str,
        *,
        url: str | None = None,
        status_code: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message, url=url, status_code=status_code)
        self.retry_after = retry_after


class PermanentFetchError(FetchError):
    """Non-retryable failure: 4xx, robots denial, blocked redirect target, SSRF."""


class SSRFBlockedError(ValueError):
    """Raised when a URL targets a non-public host/address or non-http scheme."""


@dataclass(frozen=True)
class FetchResult:
    url: str
    status_code: int
    fetched_at_utc: datetime
    body: str
    content_type: str = ""


@dataclass(frozen=True)
class _RobotsRules:
    allow_all: bool = False
    deny_all: bool = False
    parser: Any | None = None


def _is_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return _is_public_ip(ip.ipv4_mapped)
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_unspecified
    )


def _is_blocked_hostname(host: str) -> bool:
    lowered = host.lower().rstrip(".")
    if not lowered:
        return True
    return lowered == "localhost" or lowered.endswith(
        (".localhost", ".local", ".internal", ".home.arpa")
    )


@dataclass(frozen=True)
class PublicTarget:
    """A validated public http(s) target plus the IPs DNS returned for this one check.

    ``addresses`` is empty for IP-literal hosts and when DNS resolution is disabled;
    then there is nothing to pin. Never cache a ``PublicTarget`` beyond one request.
    """

    origin: str
    netloc: str
    host: str
    port: int
    addresses: tuple[str, ...] = ()
    trailing_dot: bool = False

    def resolve_entries(self) -> list[str]:
        """``CURLOPT_RESOLVE`` entries (``host:port:ip[,ip]``) pinning the validated IPs."""
        if not self.addresses:
            return []
        joined = ",".join(f"[{ip}]" if ":" in ip else ip for ip in self.addresses)
        hosts = [self.host, f"{self.host}."] if self.trailing_dot else [self.host]
        return [f"{host}:{self.port}:{joined}" for host in hosts]

    def ascii_url(self, url: str) -> str:
        """``url`` with its netloc rebuilt from the validated ASCII (punycode) host.

        libcurl would otherwise convert an IDN host itself (libidn2 / IDNA2008 on
        Linux), which can differ from the IDNA2003 ``host`` checked here (for
        example ``strasse`` vs ``xn--strae-oqa`` for ``stra\\u00dfe``). The
        ``CURLOPT_RESOLVE`` entry would then miss and curl would resolve a name that
        was never validated. Path, query, and fragment are kept as-is; the URL
        never carries userinfo because the SSRF guard rejects credentials.
        """
        parts = urlsplit(url)
        netloc = self.netloc
        if self.trailing_dot:
            # Keep the caller's trailing dot; resolve_entries() pins both spellings.
            netloc = netloc.replace(self.host, f"{self.host}.", 1)
        return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def resolve_public_http_url(url: str, *, resolve_dns: bool = True) -> PublicTarget:
    """SSRF guard that also returns the validated public IPs to pin the connection to."""
    if not isinstance(url, str) or not url.strip():
        raise SSRFBlockedError("URL is empty")
    candidate = url.strip()
    if any(ch.isspace() for ch in candidate) or "\\" in candidate:
        raise SSRFBlockedError(f"URL contains unsafe characters: {url!r}")
    try:
        parts = urlsplit(candidate)
        port = parts.port
    except ValueError as exc:
        raise SSRFBlockedError(f"Malformed URL: {url!r}") from exc
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"}:
        raise SSRFBlockedError(f"Only http/https URLs are allowed: {url!r}")
    if parts.username is not None or parts.password is not None:
        raise SSRFBlockedError(f"Credentials in URLs are not allowed: {url!r}")
    raw_host = parts.hostname
    if not raw_host:
        raise SSRFBlockedError(f"URL has no host: {url!r}")
    host = raw_host.lower().rstrip(".")
    try:
        ascii_host = host.encode("idna").decode("ascii") if not host.isascii() else host
    except UnicodeError as exc:
        raise SSRFBlockedError(f"Invalid hostname: {raw_host!r}") from exc
    if _is_blocked_hostname(ascii_host):
        raise SSRFBlockedError(f"Blocked non-public hostname: {raw_host!r}")

    default_port = 80 if scheme == "http" else 443
    effective_port = port if port is not None else default_port
    if not (0 < effective_port < 65536):
        raise SSRFBlockedError(f"Invalid port in URL: {url!r}")

    try:
        literal = ipaddress.ip_address(ascii_host.strip("[]"))
    except ValueError:
        literal = None
    addresses: list[str] = []
    if literal is not None:
        if not _is_public_ip(literal):
            raise SSRFBlockedError(f"Blocked non-public IP address: {literal}")
    elif resolve_dns:
        try:
            infos = socket.getaddrinfo(ascii_host, effective_port, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise SSRFBlockedError(f"DNS resolution failed for {ascii_host!r}: {exc}") from exc
        if not infos:
            raise SSRFBlockedError(f"DNS returned no addresses for {ascii_host!r}")
        for info in infos:
            sockaddr = info[4]
            try:
                address = ipaddress.ip_address(str(sockaddr[0]).split("%")[0])
            except ValueError as exc:
                raise SSRFBlockedError(f"Unparseable DNS address for {ascii_host!r}") from exc
            if not _is_public_ip(address):
                raise SSRFBlockedError(
                    f"Host {ascii_host!r} resolves to non-public address {address}"
                )
            if str(address) not in addresses:
                addresses.append(str(address))

    display_host = f"[{ascii_host}]" if ":" in ascii_host else ascii_host
    netloc = f"{display_host}:{port}" if port is not None and port != default_port else display_host
    origin = f"{scheme}://{netloc}"
    return PublicTarget(
        origin=origin,
        netloc=netloc,
        host=ascii_host,
        port=effective_port,
        addresses=tuple(addresses),
        trailing_dot=raw_host.endswith("."),
    )


def validate_public_http_url(url: str, *, resolve_dns: bool = True) -> tuple[str, str]:
    """SSRF guard: allow only public http(s) URLs. Returns ``(origin, netloc)``."""
    target = resolve_public_http_url(url, resolve_dns=resolve_dns)
    return target.origin, target.netloc


def send_pinned(session: Any, method: str, url: str, target: PublicTarget, **kwargs: Any) -> Any:
    """Send one request with curl connecting only to ``target``'s validated IPs.

    Defeats DNS rebinding: libcurl's ``CURLOPT_RESOLVE`` makes the connection use
    the IPs checked by the SSRF guard instead of resolving the host again, while
    the URL, ``Host`` header, TLS SNI, and certificate check keep the hostname.
    The sync ``Session.request`` in curl_cffi 0.17 has no per-request
    ``curl_options`` argument, but it re-applies ``session.curl_options`` on every
    request, so the pin is set there for exactly this call and then restored.
    The URL handed to curl always carries the ASCII host from ``target`` (see
    :meth:`PublicTarget.ascii_url`), so curl never performs its own IDN
    conversion and the ``Host`` header, SNI, cookie domain, and
    ``CURLOPT_RESOLVE`` key all use the same validated name.
    """
    send = getattr(session, method)
    url = target.ascii_url(url)
    entries = target.resolve_entries()
    if not entries:
        return send(url, **kwargs)
    had_options = hasattr(session, "curl_options")
    previous = getattr(session, "curl_options", None)
    base = dict(previous) if isinstance(previous, dict) else {}
    session.curl_options = {**base, CurlOpt.RESOLVE: entries}
    try:
        return send(url, **kwargs)
    finally:
        if had_options:
            session.curl_options = previous
        else:
            with contextlib.suppress(AttributeError):
                del session.curl_options


def _parse_retry_after(value: Any, now: datetime) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        try:
            parsed = parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError):
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        seconds = (parsed.astimezone(UTC) - now.astimezone(UTC)).total_seconds()
    return max(0.0, min(RETRY_AFTER_CAP_S, seconds))


def _header(headers: Any, name: str) -> str | None:
    if headers is None:
        return None
    if isinstance(headers, dict):
        lowered = name.casefold()
        for key, value in headers.items():
            if str(key).casefold() == lowered:
                return str(value)
        return None
    try:
        value = headers.get(name)
    except Exception:
        value = None
    if value is None:
        try:
            value = headers.get(name.casefold())
        except Exception:
            value = None
    return str(value) if value is not None else None


def _response_text(response: Any) -> str:
    content = getattr(response, "content", None)
    headers = getattr(response, "headers", None) or {}
    content_type = _header(headers, "content-type") or ""
    if isinstance(content, (bytes, bytearray)):
        match = re.search(r"charset=([A-Za-z0-9._-]+)", content_type, re.IGNORECASE)
        encoding = match.group(1) if match else "utf-8"
        try:
            return bytes(content).decode(encoding, errors="replace")
        except LookupError:
            return bytes(content).decode("utf-8", errors="replace")
    text = getattr(response, "text", "")
    if isinstance(text, bytes):
        return text.decode("utf-8", errors="replace")
    return text if isinstance(text, str) else ""


class PoliteFetcher:
    """Robots-aware, rate-limited, SSRF-guarded fetcher built on curl_cffi."""

    def __init__(
        self,
        impersonate: str = "chrome",
        min_delay_s: float = 1.5,
        timeout_s: float = 20.0,
        max_attempts: int = 4,
        user_agent_token: str = "DataCatalogBot",
        session: Any | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        retry_wait: Callable[[int, float | None], float] | None = None,
        resolve_dns: bool = True,
        now_fn: Callable[[], datetime] = utcnow,
        robots_ttl_s: float = ROBOTS_TTL_S,
        rng: random.Random | None = None,
    ) -> None:
        self.impersonate = impersonate
        self.min_delay_s = max(0.0, float(min_delay_s))
        self.timeout_s = float(timeout_s)
        self.max_attempts = max(1, int(max_attempts))
        self.user_agent_token = user_agent_token
        self._owns_session = session is None
        self._session: Any
        if session is None:
            # trust_env=False: an ambient HTTP(S)_PROXY would resolve hosts itself and
            # bypass the CURLOPT_RESOLVE pin, so environment proxies are never used.
            self._session = cffi_requests.Session(impersonate=impersonate, trust_env=False)
        else:
            self._session = session
        self._sleep = sleep
        self._monotonic = monotonic
        self._retry_wait = retry_wait
        self._resolve_dns = resolve_dns
        self._now_fn = now_fn
        self._robots_ttl_s = float(robots_ttl_s)
        self._rng = rng or random.Random()
        self._last_request_at: dict[str, float] = {}
        self._robots_cache: dict[str, tuple[float, _RobotsRules]] = {}

    def __enter__(self) -> PoliteFetcher:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_session:
            with contextlib.suppress(Exception):
                self._session.close()

    # ---------------------------------------------------------------- robots
    def _robots_url(self, origin: str) -> str:
        parts = urlsplit(origin)
        return urlunsplit((parts.scheme, parts.netloc, "/robots.txt", "", ""))

    def _load_robots(self, origin: str) -> _RobotsRules:
        """Fetch + parse robots.txt; fail closed on 401/403/5xx/network errors.

        Redirects are followed manually (RFC 9309: at least 5 hops). Every hop,
        including the first, is SSRF-validated right before its request and the
        connection is pinned to the validated IPs; an unsafe hop, a 3xx without
        Location, or more than ``MAX_REDIRECTS`` hops means deny-all. The
        resulting rules apply to the original origin (the caller caches them).
        """
        current = self._robots_url(origin)
        headers = {"User-Agent": self._user_agent()}
        response: Any = None
        for _hop in range(MAX_REDIRECTS + 1):
            try:
                target = resolve_public_http_url(current, resolve_dns=self._resolve_dns)
            except SSRFBlockedError:
                return _RobotsRules(deny_all=True)
            try:
                response = send_pinned(
                    self._session,
                    "get",
                    current,
                    target,
                    timeout=self.timeout_s,
                    allow_redirects=False,
                    headers=headers,
                )
            except Exception:
                return _RobotsRules(deny_all=True)
            status = int(getattr(response, "status_code", 0) or 0)
            if status not in (301, 302, 303, 307, 308):
                break
            location = _header(getattr(response, "headers", None) or {}, "location")
            if not location:
                return _RobotsRules(deny_all=True)
            # Validated (and pinned) at the top of the next hop.
            current = urljoin(current, location)
        else:
            # Still redirecting after MAX_REDIRECTS hops.
            return _RobotsRules(deny_all=True)
        status = int(getattr(response, "status_code", 0) or 0)
        if status == 200:
            body = _response_text(response)
            try:
                parser = Protego.parse(body) if body.strip() else None
            except Exception:
                return _RobotsRules(deny_all=True)
            if parser is None:
                return _RobotsRules(allow_all=True)
            return _RobotsRules(parser=parser)
        if status in (401, 403):
            return _RobotsRules(deny_all=True)
        if status in (404, 410) or 400 <= status < 500:
            # RFC 9309: unavailable 4xx (except 401/403) means no crawl restrictions.
            return _RobotsRules(allow_all=True)
        # Unfollowable 3xx (300/304/...), 429, 5xx => deny.
        return _RobotsRules(deny_all=True)

    def _robots_rules(self, origin: str) -> _RobotsRules:
        now = self._monotonic()
        cached = self._robots_cache.get(origin)
        if cached is not None and now - cached[0] < self._robots_ttl_s:
            return cached[1]
        rules = self._load_robots(origin)
        self._robots_cache[origin] = (now, rules)
        return rules

    def _allowed_by_robots(self, url: str, origin: str) -> bool:
        rules = self._robots_rules(origin)
        if rules.deny_all:
            return False
        if rules.allow_all:
            return True
        if rules.parser is None:
            return True
        try:
            return bool(rules.parser.can_fetch(url, self.user_agent_token))
        except Exception:
            return False

    # -------------------------------------------------------------- pacing
    def _user_agent(self) -> str:
        return f"{self.user_agent_token} (polite automated catalog bot)"

    def _pace(self, host: str) -> None:
        if self.min_delay_s <= 0:
            self._last_request_at[host] = self._monotonic()
            return
        now = self._monotonic()
        last = self._last_request_at.get(host)
        if last is not None:
            required = self.min_delay_s + self._rng.uniform(0.0, self.min_delay_s)
            wait = required - (now - last)
            if wait > 0:
                self._sleep(wait)
        self._last_request_at[host] = self._monotonic()

    def _default_retry_wait(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return float(retry_after)
        base = min(30.0, 1.0 * (2 ** max(0, attempt - 1)))
        return base + self._rng.uniform(0.0, 0.5)

    # ---------------------------------------------------------------- fetch
    def fetch(self, url: str) -> FetchResult:
        """Fetch a public URL politely; retry transient errors, fail fast on permanent."""
        try:
            validate_public_http_url(url, resolve_dns=self._resolve_dns)
        except SSRFBlockedError as exc:
            raise PermanentFetchError(str(exc), url=url) from exc

        attempt = 0
        while True:
            attempt += 1
            try:
                return self._fetch_once(url)
            except TransientFetchError as exc:
                if attempt >= self.max_attempts:
                    raise
                if self._retry_wait is not None:
                    wait = float(self._retry_wait(attempt, exc.retry_after))
                else:
                    wait = self._default_retry_wait(attempt, exc.retry_after)
                self._sleep(max(0.0, wait))

    def _fetch_once(self, url: str) -> FetchResult:
        current = url
        for _hop in range(MAX_REDIRECTS + 1):
            try:
                pinned = resolve_public_http_url(current, resolve_dns=self._resolve_dns)
            except SSRFBlockedError as exc:
                raise PermanentFetchError(str(exc), url=current) from exc
            if not self._allowed_by_robots(current, pinned.origin):
                raise PermanentFetchError(
                    f"Blocked by robots.txt for {current}", url=current, status_code=403
                )
            self._pace(pinned.netloc)
            try:
                # Pinned to the IPs validated above, so DNS rebinding cannot redirect it.
                response = send_pinned(
                    self._session,
                    "get",
                    current,
                    pinned,
                    timeout=self.timeout_s,
                    allow_redirects=False,
                    headers={"User-Agent": self._user_agent()},
                )
            except (RequestException, TimeoutError, ConnectionError, OSError) as exc:
                raise TransientFetchError(
                    f"Network error fetching {current}: {exc}", url=current
                ) from exc
            except Exception as exc:
                # Fake/custom transports may raise generic errors; treat conservatively as transient.
                raise TransientFetchError(
                    f"Transport error fetching {current}: {exc}", url=current
                ) from exc

            status = int(getattr(response, "status_code", 0) or 0)
            headers = getattr(response, "headers", None) or {}
            now = self._now_fn()
            if now.tzinfo is None:
                now = now.replace(tzinfo=UTC)
            now = now.astimezone(UTC)

            if status in (301, 302, 303, 307, 308):
                location = _header(headers, "location")
                if not location:
                    raise PermanentFetchError(
                        f"Redirect {status} without Location header",
                        url=current,
                        status_code=status,
                    )
                target = urljoin(current, location)
                try:
                    validate_public_http_url(target, resolve_dns=self._resolve_dns)
                except SSRFBlockedError as exc:
                    raise PermanentFetchError(
                        f"Unsafe redirect target {target!r}: {exc}", url=target, status_code=status
                    ) from exc
                current = target
                continue
            if status == 429:
                retry_after = _parse_retry_after(_header(headers, "retry-after"), now)
                raise TransientFetchError(
                    f"HTTP 429 rate limited for {current}",
                    url=current,
                    status_code=429,
                    retry_after=retry_after,
                )
            if 500 <= status <= 599:
                retry_after = _parse_retry_after(_header(headers, "retry-after"), now)
                raise TransientFetchError(
                    f"HTTP {status} server error for {current}",
                    url=current,
                    status_code=status,
                    retry_after=retry_after,
                )
            if 400 <= status <= 499:
                raise PermanentFetchError(
                    f"HTTP {status} for {current}", url=current, status_code=status
                )
            if not (200 <= status <= 299):
                raise PermanentFetchError(
                    f"Unexpected HTTP {status} for {current}", url=current, status_code=status
                )

            content_type = _header(headers, "content-type") or ""
            body = _response_text(response)
            head = body[:8192].casefold()
            if any(pattern in head for pattern in SOFT_BLOCK_PATTERNS):
                raise TransientFetchError(
                    f"Soft block detected for {current}", url=current, status_code=status
                )
            return FetchResult(
                url=current,
                status_code=status,
                fetched_at_utc=now,
                body=body,
                content_type=content_type,
            )
        raise PermanentFetchError(f"Too many redirects for {url}", url=url)


class FixtureFetcher:
    """Offline fetcher serving recorded HTML/JSON fixtures by exact URL."""

    def __init__(self, manifest: dict[str, Path], now_fn: Callable[[], datetime] = utcnow) -> None:
        self.manifest = {str(url): Path(path) for url, path in manifest.items()}
        self._now_fn = now_fn

    def __enter__(self) -> FixtureFetcher:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        return None

    def fetch(self, url: str) -> FetchResult:
        path = self.manifest.get(url)
        if path is None:
            raise PermanentFetchError(f"Fixture not found for {url}", url=url, status_code=404)
        if not path.is_file():
            raise PermanentFetchError(f"Fixture file missing: {path}", url=url, status_code=404)
        now = self._now_fn()
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)
        suffix = path.suffix.lower()
        content_type = {
            ".html": "text/html; charset=utf-8",
            ".htm": "text/html; charset=utf-8",
            ".json": "application/json",
            ".xml": "application/xml",
            ".txt": "text/plain; charset=utf-8",
        }.get(suffix, "application/octet-stream")
        return FetchResult(
            url=url,
            status_code=200,
            fetched_at_utc=now.astimezone(UTC),
            body=path.read_text(encoding="utf-8", errors="replace"),
            content_type=content_type,
        )


def load_fixture_manifest(directory: Path) -> dict[str, Path]:
    """Load ``manifest.json``/``manifest.yaml`` mapping URLs to fixture files."""
    base = Path(directory)
    if not base.is_dir():
        raise FileNotFoundError(f"Fixture directory not found: {base}")
    manifest_path: Path | None = None
    for candidate in ("manifest.json", "manifest.yaml", "manifest.yml", "fixtures.json"):
        path = base / candidate
        if path.is_file():
            manifest_path = path
            break
    if manifest_path is None:
        raise FileNotFoundError(f"No manifest.json/manifest.yaml found in {base}")
    if manifest_path.suffix.lower() == ".json":
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    else:
        raw = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest: dict[str, Path] = {}
    items: Iterable[tuple[Any, Any]]
    if isinstance(raw, dict):
        items = raw.items()
    elif isinstance(raw, list):
        items = [
            (str(entry.get("url")), entry.get("file") or entry.get("path"))
            for entry in raw
            if isinstance(entry, dict) and entry.get("url")
        ]
    else:
        raise ValueError(f"Unsupported fixture manifest format in {manifest_path}")
    for url, relative in items:
        if not url or not relative:
            continue
        relative_path = Path(str(relative))
        manifest[str(url)] = (
            relative_path if relative_path.is_absolute() else (base / relative_path)
        )
    return manifest
