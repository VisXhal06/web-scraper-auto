"""Offline tests for niche discovery: Serper/Brave clients, candidates, find, CLI."""

from __future__ import annotations

import csv
import gzip
import json
import logging
import shutil
import socket
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import pytest
from typer.testing import CliRunner

from scrape_excel_pipeline.cli import app
from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts.catalog import load_catalog
from scrape_excel_pipeline.contacts.policy import ROLE_EMAIL_LOCALS
from scrape_excel_pipeline.contacts.runner import (
    ContactsRunner,
    ContactsRunOptions,
    ContactsRunSummary,
)
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.contacts.storage_duckdb import acquire_lock_file
from scrape_excel_pipeline.core.fetcher import FixtureFetcher, load_fixture_manifest
from scrape_excel_pipeline.discovery import find as find_module
from scrape_excel_pipeline.discovery.candidates import (
    build_candidates,
    guess_company_name,
    write_catalog_csv,
)
from scrape_excel_pipeline.discovery.find import (
    FindOptions,
    NicheFinder,
    build_queries,
    discovery_run_label,
    niche_slug,
    store_name_for,
)
from scrape_excel_pipeline.discovery.search import (
    BRAVE_WEB_SEARCH_URL,
    MISSING_KEY_MESSAGE,
    RATE_LIMITED_MESSAGE,
    SERPER_RATE_LIMITED_MESSAGE,
    SERPER_SEARCH_URL,
    BraveSearchClient,
    FixtureSearchProvider,
    SearchBudgetExhausted,
    SearchProviderError,
    SearchRateLimited,
    SearchResult,
    SerperSearchClient,
    make_search_provider,
    parse_brave_payload,
    parse_serper_payload,
    rate_limited_message,
)
from scrape_excel_pipeline.models import utcnow
from scrape_excel_pipeline.storage.sqlite_ops import RunLockedError

REPO_ROOT = Path(__file__).resolve().parents[1]
DISCOVERY = Path(__file__).resolve().parent / "fixtures" / "discovery"
CONTACT_FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contacts"
QUERY = "IT companies Ahmedabad"
FAKE_KEY = "BSA-test-secret-key-0123456789"


def _payload(name: str) -> bytes:
    return (DISCOVERY / name).read_bytes()


class FakeResponse:
    def __init__(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
        self.status_code = status
        self.content = body
        self.headers = headers or {"content-type": "application/json"}


class FakeSession:
    """Records every GET and replays queued responses (or raises queued exceptions)."""

    def __init__(self, responses: list[FakeResponse | Exception]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"url": url, **kwargs})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def post(self, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"url": url, **kwargs})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        self.closed = True


def _client(
    session: FakeSession,
    sleeps: list[float] | None = None,
    *,
    max_requests: int = 3,
    clock: Callable[[], float] = lambda: 1000.0,
) -> BraveSearchClient:
    record = sleeps if sleeps is not None else []
    return BraveSearchClient(
        FAKE_KEY,
        country="in",
        max_requests=max_requests,
        session_factory=lambda: session,
        sleep=record.append,
        monotonic=clock,
        resolve_dns=False,
    )


def _serper_client(
    session: FakeSession,
    sleeps: list[float] | None = None,
    *,
    max_requests: int = 3,
    clock: Callable[[], float] = lambda: 1000.0,
) -> SerperSearchClient:
    record = sleeps if sleeps is not None else []
    return SerperSearchClient(
        FAKE_KEY,
        country="in",
        max_requests=max_requests,
        session_factory=lambda: session,
        sleep=record.append,
        monotonic=clock,
        resolve_dns=False,
    )


# --------------------------------------------------------------- Brave client
def test_brave_request_headers_params_and_key_never_leaks(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    caplog.set_level(logging.DEBUG)
    session = FakeSession([FakeResponse(200, _payload("brave_page0.json"))])
    client = _client(session)
    page = client.search_page(f"  {QUERY} ", 0)

    call = session.calls[0]
    assert call["url"] == BRAVE_WEB_SEARCH_URL
    assert call["params"] == {
        "q": QUERY,
        "count": "20",
        "offset": "0",
        "country": "IN",
        "search_lang": "en",
        "safesearch": "moderate",
        "result_filter": "web",
    }
    assert call["headers"] == {
        "X-Subscription-Token": FAKE_KEY,
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    }
    assert call["accept_encoding"] == "gzip"
    assert call["allow_redirects"] is False
    assert call["timeout"] == 20.0
    assert page.more_results_available is True
    assert len(page.results) == 11
    first_kept = page.results[1]
    assert first_kept.profile_name == "Acme Soft"
    assert "<strong>" not in first_kept.description
    assert client.requests_used == 1

    assert FAKE_KEY not in repr(client)
    client.close()
    assert session.closed
    out = capsys.readouterr()
    assert FAKE_KEY not in out.out + out.err
    assert FAKE_KEY not in caplog.text


def test_brave_request_is_pinned_to_validated_ip(monkeypatch: pytest.MonkeyPatch) -> None:
    from urllib.parse import urlsplit

    from curl_cffi.const import CurlOpt

    host = urlsplit(BRAVE_WEB_SEARCH_URL).hostname
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda h, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ],
    )
    session = FakeSession([FakeResponse(200, _payload("brave_page0.json"))])
    seen: list[Any] = []
    original_get = session.get

    def get(url: str, **kwargs: Any) -> FakeResponse:
        seen.append(getattr(session, "curl_options", {}).get(CurlOpt.RESOLVE))
        return original_get(url, **kwargs)

    session.get = get  # type: ignore[method-assign]
    client = BraveSearchClient(
        FAKE_KEY,
        session_factory=lambda: session,
        sleep=lambda _s: None,
        monotonic=lambda: 1000.0,
        resolve_dns=True,
    )
    client.search_page("dentists in pune", 0)
    assert seen == [[f"{host}:443:93.184.216.34"]]
    assert not hasattr(session, "curl_options")


def test_rate_limited_then_success_honours_retry_after() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [
            FakeResponse(429, _payload("brave_rate_limited.json"), {"Retry-After": "7"}),
            FakeResponse(200, _payload("brave_page1.json")),
        ]
    )
    client = _client(session, sleeps)
    page = client.search_page(QUERY, 1)
    assert len(page.results) == 2
    assert page.more_results_available is False
    assert client.requests_used == 2
    assert 7.0 in sleeps


def test_retry_after_is_capped_at_120_seconds() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [
            FakeResponse(429, _payload("brave_rate_limited.json"), {"Retry-After": "9999"}),
            FakeResponse(200, _payload("brave_page1.json")),
        ]
    )
    _client(session, sleeps).search_page(QUERY, 0)
    assert 120.0 in sleeps
    assert max(sleeps) == 120.0


def test_rate_limited_gives_up_after_three_attempts() -> None:
    session = FakeSession([FakeResponse(429, _payload("brave_rate_limited.json"))] * 3)
    client = _client(session, max_requests=10)
    with pytest.raises(SearchProviderError, match="after 3 attempts") as info:
        client.search_page(QUERY, 0)
    assert len(session.calls) == 3
    assert FAKE_KEY not in str(info.value)


@pytest.mark.parametrize(
    ("status", "fixture", "expected"),
    [
        (429, "brave_quota_limited.json", "QUOTA_LIMITED"),
        (422, "brave_token_invalid.json", "SUBSCRIPTION_TOKEN_INVALID"),
        (404, "brave_subscription_not_found.json", "SUBSCRIPTION_NOT_FOUND"),
    ],
)
def test_permanent_errors_raise_without_retry(status: int, fixture: str, expected: str) -> None:
    sleeps: list[float] = []
    session = FakeSession([FakeResponse(status, _payload(fixture))])
    client = _client(session, sleeps, max_requests=10)
    with pytest.raises(SearchProviderError, match=expected) as info:
        client.search_page(QUERY, 0)
    assert len(session.calls) == 1
    assert sleeps == []
    assert FAKE_KEY not in str(info.value)


def test_request_budget_counts_retries() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [
            FakeResponse(429, _payload("brave_rate_limited.json"), {"Retry-After": "60"}),
            FakeResponse(200, _payload("brave_page0.json")),
        ]
    )
    client = _client(session, sleeps, max_requests=1)
    # No budget left for a retry: stop immediately, never sleep for Retry-After.
    with pytest.raises(SearchRateLimited, match="budget of 1"):
        client.search_page(QUERY, 0)
    assert len(session.calls) == 1
    assert client.requests_used == 1
    assert sleeps == []


def test_5xx_without_budget_stops_without_sleeping() -> None:
    sleeps: list[float] = []
    session = FakeSession([FakeResponse(503, b"{}")])
    client = _client(session, sleeps, max_requests=1)
    with pytest.raises(SearchBudgetExhausted):
        client.search_page(QUERY, 0)
    assert sleeps == []


def test_quota_limited_raises_rate_limited() -> None:
    session = FakeSession([FakeResponse(429, _payload("brave_quota_limited.json"))])
    with pytest.raises(SearchRateLimited, match="QUOTA_LIMITED"):
        _client(session, max_requests=10).search_page(QUERY, 0)


def test_network_error_message_scrubs_key() -> None:
    session = FakeSession([RuntimeError(f"boom token={FAKE_KEY}")] * 3)
    client = _client(session, max_requests=10)
    with pytest.raises(SearchProviderError) as info:
        client.search_page(QUERY, 0)
    assert FAKE_KEY not in str(info.value)
    assert "***" in str(info.value)
    assert info.value.__cause__ is None


def test_pacing_waits_at_least_one_second_between_calls() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [
            FakeResponse(200, _payload("brave_page0.json")),
            FakeResponse(200, _payload("brave_page1.json")),
        ]
    )
    client = _client(session, sleeps, clock=lambda: 50.0)
    client.search_page(QUERY, 0)
    client.search_page(QUERY, 1)
    assert sleeps == [1.0]


def test_query_and_offset_limits() -> None:
    client = _client(FakeSession([]))
    with pytest.raises(ValueError, match="600"):
        client.search_page("x" * 601, 0)
    with pytest.raises(ValueError, match="75 words"):
        client.search_page(" ".join(["w"] * 76), 0)
    with pytest.raises(ValueError, match="offset"):
        client.search_page(QUERY, 10)


def test_make_search_provider_requires_key_and_supported_provider(
    make_settings: Callable[..., Settings],
) -> None:
    with pytest.raises(SearchProviderError, match=r"Set SEARCH_API_KEY in \.env"):
        make_search_provider(
            make_settings(search_provider="brave", search_api_key=None), max_requests=3
        )
    with pytest.raises(SearchProviderError, match="not supported yet"):
        make_search_provider(
            make_settings(search_provider="tavily", search_api_key="k"), max_requests=3
        )
    provider = make_search_provider(
        make_settings(search_provider="brave", search_api_key=FAKE_KEY), max_requests=3
    )
    assert isinstance(provider, BraveSearchClient)
    assert FAKE_KEY not in repr(provider)
    serper = make_search_provider(
        make_settings(search_provider="serper", search_api_key=FAKE_KEY), max_requests=3
    )
    assert isinstance(serper, SerperSearchClient)
    assert FAKE_KEY not in repr(serper)
    serper.close()
    offline = make_search_provider(
        make_settings(search_api_key=None), max_requests=3, offline_dir=DISCOVERY
    )
    assert isinstance(offline, FixtureSearchProvider)


# --------------------------------------------------------------- Serper client
def test_serper_request_headers_body_and_key_never_leaks(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    caplog.set_level(logging.DEBUG)
    session = FakeSession([FakeResponse(200, _payload("serper_page0.json"))])
    client = _serper_client(session)
    page = client.search_page(f"  {QUERY} ", 0)

    call = session.calls[0]
    assert call["url"] == SERPER_SEARCH_URL
    assert call["json"] == {"q": QUERY, "gl": "in", "hl": "en", "num": 20, "page": 1}
    assert call["headers"] == {
        "X-API-KEY": FAKE_KEY,
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    }
    assert call["accept_encoding"] == "gzip"
    assert call["allow_redirects"] is False
    assert call["timeout"] == 20.0
    assert page.provider == "serper"
    assert page.more_results_available is False
    assert len(page.results) == 4
    assert page.results[1].title == "Web Development Services | Acme Soft"
    assert "<strong>" not in page.results[1].description
    assert client.requests_used == 1

    assert FAKE_KEY not in repr(client)
    client.close()
    assert session.closed
    out = capsys.readouterr()
    assert FAKE_KEY not in out.out + out.err
    assert FAKE_KEY not in caplog.text


def test_serper_page_number_is_one_based() -> None:
    session = FakeSession([FakeResponse(200, _payload("serper_page1.json"))])
    page = _serper_client(session).search_page(QUERY, 1)
    assert session.calls[0]["json"]["page"] == 2
    assert [r.url for r in page.results] == [
        "https://acmesoft.test/contact-us",
        "https://www.facebook.com/brewcafe",
    ]
    assert page.more_results_available is False


def test_serper_request_is_pinned_to_validated_ip(monkeypatch: pytest.MonkeyPatch) -> None:
    from urllib.parse import urlsplit

    from curl_cffi.const import CurlOpt

    host = urlsplit(SERPER_SEARCH_URL).hostname
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda h, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ],
    )
    session = FakeSession([FakeResponse(200, _payload("serper_page0.json"))])
    seen: list[Any] = []
    original_post = session.post

    def post(url: str, **kwargs: Any) -> FakeResponse:
        seen.append(getattr(session, "curl_options", {}).get(CurlOpt.RESOLVE))
        return original_post(url, **kwargs)

    session.post = post  # type: ignore[method-assign]
    client = SerperSearchClient(
        FAKE_KEY,
        session_factory=lambda: session,
        sleep=lambda _s: None,
        monotonic=lambda: 1000.0,
        resolve_dns=True,
    )
    client.search_page(QUERY, 0)
    assert seen == [[f"{host}:443:93.184.216.34"]]
    assert not hasattr(session, "curl_options")


def test_serper_rate_limited_then_success_honours_retry_after() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [
            FakeResponse(429, _payload("serper_rate_limited.json"), {"Retry-After": "7"}),
            FakeResponse(200, _payload("serper_page1.json")),
        ]
    )
    client = _serper_client(session, sleeps)
    page = client.search_page(QUERY, 1)
    assert len(page.results) == 2
    assert client.requests_used == 2
    assert 7.0 in sleeps


def test_serper_rate_limited_gives_up_after_three_attempts() -> None:
    session = FakeSession([FakeResponse(429, _payload("serper_rate_limited.json"))] * 3)
    client = _serper_client(session, max_requests=10)
    with pytest.raises(SearchRateLimited, match="after 3 attempts") as info:
        client.search_page(QUERY, 0)
    assert len(session.calls) == 3
    assert FAKE_KEY not in str(info.value)


def test_serper_retry_budget_is_checked_before_sleeping() -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [FakeResponse(429, _payload("serper_rate_limited.json"), {"Retry-After": "60"})]
    )
    client = _serper_client(session, sleeps, max_requests=1)
    with pytest.raises(SearchRateLimited, match="budget of 1"):
        client.search_page(QUERY, 0)
    assert len(session.calls) == 1
    assert client.requests_used == 1
    assert sleeps == []


def test_serper_5xx_without_budget_stops_without_sleeping() -> None:
    sleeps: list[float] = []
    session = FakeSession([FakeResponse(503, b"{}")])
    client = _serper_client(session, sleeps, max_requests=1)
    with pytest.raises(SearchBudgetExhausted):
        client.search_page(QUERY, 0)
    assert sleeps == []


def test_serper_permanent_error_scrubs_key() -> None:
    payload = json.dumps({"message": f"Unauthorized: invalid API key {FAKE_KEY}."}).encode()
    session = FakeSession([FakeResponse(403, payload)])
    with pytest.raises(SearchProviderError, match="Serper refused") as info:
        _serper_client(session, max_requests=10).search_page(QUERY, 0)
    assert len(session.calls) == 1
    assert FAKE_KEY not in str(info.value)
    assert "***" in str(info.value)


def test_serper_network_error_message_scrubs_key() -> None:
    session = FakeSession([RuntimeError(f"boom token={FAKE_KEY}")] * 3)
    client = _serper_client(session, max_requests=10)
    with pytest.raises(SearchProviderError) as info:
        client.search_page(QUERY, 0)
    assert FAKE_KEY not in str(info.value)
    assert "***" in str(info.value)
    assert info.value.__cause__ is None


def test_parse_serper_payload_more_flag_and_unsafe_urls() -> None:
    organic = [{"title": f"Site {i}", "link": f"https://s{i}.test/"} for i in range(20)]
    payload = {"organic": [{"title": "Bad", "link": "javascript:alert(1)"}, *organic]}
    results, more = parse_serper_payload(payload, QUERY, 0)
    assert len(results) == 20
    assert [r.position for r in results] == list(range(1, 21))
    assert more is True
    _, at_limit = parse_serper_payload(payload, QUERY, 9)
    assert at_limit is False
    _, short = parse_serper_payload({"organic": organic[:19]}, QUERY, 0)
    assert short is False


def test_fixture_provider_serves_serper_payload(tmp_path: Path) -> None:
    (tmp_path / "page-0.json").write_bytes(_payload("serper_page1.json"))
    provider = FixtureSearchProvider(tmp_path, max_requests=2)
    page = provider.search_page(QUERY, 0)
    assert len(page.results) == 2
    assert page.results[0].url == "https://acmesoft.test/contact-us"


def test_rate_limited_message_per_provider() -> None:
    assert rate_limited_message("serper") == SERPER_RATE_LIMITED_MESSAGE
    assert rate_limited_message("BRAVE") == RATE_LIMITED_MESSAGE
    assert "rate limited" in rate_limited_message("other")


# ---------------------------------------------------------------- candidates
def _fixture_results(name: str, offset: int = 0) -> tuple[SearchResult, ...]:
    payload = json.loads((DISCOVERY / name).read_text(encoding="utf-8"))
    results, _ = parse_brave_payload(payload, QUERY, offset)
    return results


def test_candidates_filter_dedupe_and_name() -> None:
    results = _fixture_results("brave_page0.json") + _fixture_results("brave_page1.json", 1)
    built = build_candidates(results, limit=30)
    assert built.results_seen == 13
    assert [c.website_url for c in built.candidates] == [
        "https://acmesoft.test/",
        "https://nimbuslabs.test/",
        "https://brewcafe.test/",
        "https://deadsite.test/",
    ]
    assert [c.company_name for c in built.candidates] == [
        "Acme Soft",
        "Nimbus Labs",
        "Brew Cafe",
        "Dead Site",
    ]
    assert built.candidates[0].rank == 2
    assert dict(built.dropped) == {
        "directory_or_social": 6,
        "listing_or_media": 1,
        "duplicate_domain": 2,
    }


def test_candidates_limit_and_subdomain_homepage() -> None:
    results = [
        SearchResult(QUERY, 0, 1, "https://blog.newco.test/post/1", "Post | NewCo"),
        SearchResult(QUERY, 0, 2, "http://www.oldco.test/x", "OldCo"),
        SearchResult(QUERY, 0, 3, "https://third.test/", "Third"),
        SearchResult(QUERY, 0, 4, "mailto:info@x.test", "bad"),
    ]
    built = build_candidates(results, limit=2)
    assert [c.website_url for c in built.candidates] == [
        "https://newco.test/",
        "http://www.oldco.test/",
    ]
    assert built.candidates[0].domain == "newco.test"
    assert built.candidates[1].domain == "oldco.test"
    assert built.dropped["over_limit"] == 1
    assert built.dropped["invalid_url"] == 1


@pytest.mark.parametrize(
    ("title", "profile", "root", "expected"),
    [
        ("Top IT Company | Acme Soft", "", "acmesoft.in", "Acme Soft"),
        ("Nimbus Labs - Cloud Software", "nimbuslabs.test", "nimbuslabs.test", "Nimbus Labs"),
        ("Acme :: Software Services :: India", "", "zzz.com", "Acme"),
        ("Home", "", "foo-bar.com", "Foo Bar"),
        ("", "", "foo.com", "Foo"),
        ("Whatever | X", "Profile Name", "x.com", "Profile Name"),
        ("Welcome \u2013 Kite Systems", "", "kitesys.com", "Kite Systems"),
    ],
)
def test_guess_company_name(title: str, profile: str, root: str, expected: str) -> None:
    assert guess_company_name(title, profile, root) == expected


def test_catalog_csv_round_trips_and_is_safe(tmp_path: Path) -> None:
    results = [
        SearchResult(QUERY, 0, 1, "https://acmesoft.test/x", "=HYPERLINK(1) | Acme Soft"),
        SearchResult(QUERY, 0, 2, "https://evil.test/?e=bob@evil.test", "-2+3", "", "+Evil"),
        SearchResult(QUERY, 0, 3, "https://dde-tech.test/", "DDE Tech"),
    ]
    built = build_candidates(results, limit=5)
    path = write_catalog_csv(built.candidates, "=IT niche", tmp_path / "c" / "catalog.csv")
    raw = path.read_bytes()
    assert raw.startswith(b"\xef\xbb\xbf")
    assert b"bob@evil.test" not in raw
    with path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        for value in row.values():
            assert not value.startswith(("=", "+", "-", "@", "\uff1d"))
    # Formula leads are neutralised by prefixing ', never stripped.
    assert rows[0]["website_title"] == "'=HYPERLINK(1) | Acme Soft"
    assert rows[1]["company_name"] == "'+Evil"
    assert rows[1]["website_title"] == "'-2+3"
    assert rows[0]["niche"] == "'=IT niche"
    catalog = load_catalog(path)
    assert [t.domain for t in catalog.targets] == ["acmesoft.test", "evil.test", "dde-tech.test"]
    assert not catalog.skipped
    assert not list(tmp_path.rglob("*.tmp"))


@pytest.mark.parametrize(
    "url",
    [
        "=1+2.acme.com",
        "https://=1+2.acme.com/",
        '=HYPERLINK("x")acme.com',
        'https://=HYPERLINK("x")acme.com/',
        "javascript:alert(1)",
        "JavaScript://acme.test/%0aalert(1)",
        "data:text/html,acme.test",
        "ftp://acme.test/",
        "https://user@acme.test/",
        "https://[::1]/",
        "https://under_score.test/",
    ],
)
def test_parse_brave_payload_drops_unsafe_urls(url: str, tmp_path: Path) -> None:
    payload = {
        "web": {
            "results": [
                {"title": "=1+2", "url": url},
                {"title": "Good", "url": "https://good.test/"},
            ]
        }
    }
    results, _ = parse_brave_payload(payload, QUERY, 0)
    assert [r.url for r in results] == ["https://good.test/"]
    # Even if such a result reached candidate building, it is dropped as invalid.
    built = build_candidates([SearchResult(QUERY, 0, 1, url, "=1+2")], limit=5)
    assert not built.candidates
    assert built.dropped["invalid_url"] == 1


def test_parse_brave_payload_keeps_idna_hosts() -> None:
    payload = {
        "web": {
            "results": [
                {"title": "A", "url": "https://b\u00fccher.test/"},
                {"title": "B", "url": "https://xn--bcher-kva.example/"},
            ]
        }
    }
    results, _ = parse_brave_payload(payload, QUERY, 0)
    assert len(results) == 2


# ------------------------------------------------------------------- queries
def test_discovery_run_label_hashes_parameters() -> None:
    base = discovery_run_label("s", ["b", "a"], "Ahmedabad", "IN", 30, 3)
    assert base.startswith("contacts:s:")
    assert base == discovery_run_label("s", ["a", "b"], " ahmedabad ", "in", 30, 3)
    assert base != discovery_run_label("s", ["a", "b"], "Ahmedabad", "IN", 5, 3)
    assert base != discovery_run_label("s", ["a", "b"], "Ahmedabad", "IN", 30, 4)
    assert base != discovery_run_label("s", ["a"], "Ahmedabad", "IN", 30, 3)
    assert base != discovery_run_label("s", ["a", "b"], "Ahmedabad", "US", 30, 3)
    assert store_name_for("it-companies-ahmedabad") == "contacts_it-companies-ahmedabad"


def test_slug_and_queries() -> None:
    assert niche_slug("IT companies", "Ahmedabad") == "it-companies-ahmedabad"
    assert niche_slug("***") == "niche"
    assert build_queries("IT companies", "Ahmedabad", []) == ["IT companies Ahmedabad"]
    assert build_queries("IT companies", None, ["a b", " a  b ", "c"]) == ["a b", "c"]


# ------------------------------------------------------------- orchestration
def _write_pages(directory: Path, pages: list[tuple[list[str], bool]]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    for index, (urls, more) in enumerate(pages):
        payload = {
            "query": {"more_results_available": more},
            "web": {"results": [{"title": url, "url": url} for url in urls]},
        }
        (directory / f"page-{index}.json").write_text(json.dumps(payload), encoding="utf-8")
    return directory


def _finder(settings: Settings, clock: Any, **kwargs: Any) -> NicheFinder:
    fetcher = FixtureFetcher(load_fixture_manifest(CONTACT_FIXTURES), now_fn=clock)
    return NicheFinder(settings, fetcher=fetcher, now_fn=clock, **kwargs)


def test_paging_stops_when_no_more_results(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings(search_api_key=None)
    summary = _finder(settings, clock).run(
        FindOptions(
            niche="IT companies",
            location="Ahmedabad",
            pages=10,
            offline_search_dir=DISCOVERY,
            dry_run=True,
        )
    )
    assert summary.status == "dry_run"
    assert summary.requests_used == 2
    assert summary.budget_exhausted is False
    assert summary.candidates_kept == 4
    assert summary.catalog_path is not None and summary.catalog_path.is_file()
    assert summary.catalog_path.parent == settings.data_dir / "discovery" / summary.slug
    assert not (settings.gold_dir / "contacts").exists()
    assert not (settings.sqlite_dir / "contacts.db").exists()


def test_paging_stops_when_page_adds_no_new_domains(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    pages = _write_pages(
        tmp_path / "search",
        [
            (["https://a.test/", "https://b.test/"], True),
            (["https://a.test/x", "https://www.b.test/y"], True),
            (["https://c.test/"], True),
        ],
    )
    summary = _finder(make_settings(), clock).run(
        FindOptions(niche="n", pages=10, offline_search_dir=pages, dry_run=True)
    )
    assert summary.requests_used == 2
    assert summary.candidates_kept == 2


def test_request_budget_caps_pages_and_round_robins_queries(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    pages = _write_pages(
        tmp_path / "search",
        [(["https://a.test/"], True), (["https://b.test/"], True), (["https://c.test/"], True)],
    )
    summary = _finder(make_settings(), clock).run(
        FindOptions(
            niche="n", queries=["q1", "q2"], pages=3, offline_search_dir=pages, dry_run=True
        )
    )
    assert summary.requests_used == 3
    assert summary.budget_exhausted is True
    lines = gzip.decompress(
        next((make_settings().bronze_dir / "discovery").rglob("raw.jsonl.gz")).read_bytes()
    ).splitlines()
    assert [(json.loads(x)["query"], json.loads(x)["offset"]) for x in lines] == [
        ("q1", 0),
        ("q2", 0),
        ("q1", 1),
    ]


def test_no_candidates_status(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    pages = _write_pages(tmp_path / "search", [(["https://www.facebook.com/x"], False)])
    summary = _finder(make_settings(), clock).run(FindOptions(niche="n", offline_search_dir=pages))
    assert summary.status == "no_candidates"
    assert summary.contacts is None


def test_missing_key_fails_fast(make_settings: Callable[..., Settings], clock: Any) -> None:
    with pytest.raises(SearchProviderError, match=r"Set SEARCH_API_KEY in \.env"):
        _finder(make_settings(search_provider="brave", search_api_key=None), clock).run(
            FindOptions(niche="IT companies")
        )


def test_brave_bronze_archive_has_no_key_or_personal_email(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    session = FakeSession(
        [
            FakeResponse(200, _payload("brave_page0.json")),
            FakeResponse(200, _payload("brave_page1.json")),
        ]
    )
    provider = _client(session)
    summary = _finder(settings, clock, provider=provider).run(
        FindOptions(niche="IT companies", location="Ahmedabad", dry_run=True)
    )
    assert summary.requests_used == 2
    files = list((settings.bronze_dir / "discovery").rglob("raw.jsonl.gz"))
    assert len(files) == 1
    text = gzip.decompress(files[0].read_bytes()).decode("utf-8")
    assert FAKE_KEY not in text
    assert "john.smith" not in text
    lines = [json.loads(line) for line in text.splitlines()]
    assert len(lines) == 2
    for record in lines:
        assert "response" not in record
        for result in record["results"]:
            assert set(result) <= {"rank", "url", "title", "host", "kept", "drop_reason"}
    for key in ('"description"', '"profile"', '"extra_snippets"'):
        assert key not in text
    for path in settings.data_dir.rglob("*"):
        if path.is_file() and path.suffix != ".gz":
            assert FAKE_KEY.encode() not in path.read_bytes()


def test_serper_bronze_archive_uses_provider_and_drops_snippets(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    session = FakeSession([FakeResponse(200, _payload("serper_page0.json"))])
    summary = _finder(settings, clock, provider=_serper_client(session)).run(
        FindOptions(niche="IT companies", location="Ahmedabad", dry_run=True)
    )
    assert summary.status == "dry_run"
    assert summary.requests_used == 1
    files = list((settings.bronze_dir / "discovery").rglob("raw.jsonl.gz"))
    assert len(files) == 1
    text = gzip.decompress(files[0].read_bytes()).decode("utf-8")
    record = json.loads(text.splitlines()[0])
    assert record["provider"] == "serper"
    assert FAKE_KEY not in text
    assert "john.smith" not in text
    assert "snippet" not in text


PERSON_PATH = "/in/ravi-patel-9a1b2c"
PERSON_TITLE = "Ravi Patel - Senior Developer"
PERSON_PHONE = "+91 98250 12345"


def test_bronze_minimizes_person_results(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    pages = tmp_path / "search"
    pages.mkdir()
    payload = {
        "query": {"more_results_available": False},
        "web": {
            "results": [
                {
                    "title": PERSON_TITLE,
                    "url": f"https://in.linkedin.com{PERSON_PATH}",
                    "description": f"Ravi Patel, call {PERSON_PHONE}",
                    "extra_snippets": [f"Mobile {PERSON_PHONE}"],
                    "profile": {"name": "Ravi Patel"},
                },
                {
                    "title": "Acme Soft | IT Services",
                    "url": "https://acmesoft.test/about",
                    "description": f"Founder Ravi Patel {PERSON_PHONE}",
                    "profile": {"name": "Acme Soft"},
                },
            ]
        },
    }
    (pages / "page-0.json").write_text(json.dumps(payload), encoding="utf-8")
    _finder(settings, clock).run(FindOptions(niche="n", offline_search_dir=pages, dry_run=True))
    text = gzip.decompress(
        next((settings.bronze_dir / "discovery").rglob("raw.jsonl.gz")).read_bytes()
    ).decode("utf-8")
    assert PERSON_PATH not in text
    assert "ravi-patel" not in text
    assert PERSON_TITLE not in text
    assert "Ravi Patel" not in text
    assert "98250" not in text
    record = json.loads(text.splitlines()[0])
    assert record["query"] == "n"
    assert record["offset"] == 0
    assert record["more_results_available"] is False
    assert record["result_count"] == 2
    assert "fetched_at_utc" in record
    assert record["results"] == [
        {"rank": 1, "host": "in.linkedin.com", "kept": False, "drop_reason": "directory_or_social"},
        {
            "rank": 2,
            "url": "https://acmesoft.test/about",
            "title": "Acme Soft | IT Services",
            "kept": True,
            "drop_reason": None,
        },
    ]


def test_find_rate_limited_without_results(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    sleeps: list[float] = []
    session = FakeSession(
        [FakeResponse(429, _payload("brave_rate_limited.json"), {"Retry-After": "60"})]
    )
    provider = _client(session, sleeps, max_requests=1)
    summary = _finder(make_settings(), clock, provider=provider).run(
        FindOptions(niche="IT companies", pages=1)
    )
    assert summary.status == "rate_limited"
    assert summary.rate_limited is True
    assert summary.contacts is None
    assert sleeps == []


# ------------------------------------------------ per-niche Silver isolation
def _contacts(db: Path) -> list[dict[str, Any]]:
    with ContactStore(db) as store:
        return sorted(
            store.fetch_contacts(active_only=False), key=lambda row: str(row["canonical_id"])
        )


def test_two_niches_use_separate_stores_and_baselines(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    first = _finder(settings, clock).run(
        FindOptions(
            niche="IT companies",
            location="Ahmedabad",
            offline_search_dir=DISCOVERY,
            formats=["csv"],
        )
    )
    assert first.status == "success"
    assert first.contacts_kept == 8
    niche_a = settings.sqlite_dir / "contacts_it-companies-ahmedabad.db"
    assert niche_a.is_file()
    assert not (settings.sqlite_dir / "contacts.db").exists()
    before_a = _contacts(niche_a)
    clock.advance(hours=1)
    pages = _write_pages(tmp_path / "cafes", [(["https://brewcafe.test/"], False)])
    second = _finder(settings, clock).run(
        FindOptions(niche="cafes", offline_search_dir=pages, formats=["csv"])
    )
    # 3 contacts vs. the first niche's 8 would trip a shared 25% recall gate.
    assert second.status == "success", second.contacts and second.contacts.gate_reason
    assert second.contacts_kept == 3
    frame = pl.read_csv(settings.gold_dir / "contacts" / "cafes" / "cafes.csv")
    assert set(frame["company_domain"].to_list()) == {"brewcafe.test"}
    assert {c["company_domain"] for c in _contacts(settings.sqlite_dir / "contacts_cafes.db")} == {
        "brewcafe.test"
    }
    assert _contacts(niche_a) == before_a
    assert not (settings.sqlite_dir / "contacts.db").exists()


def test_base_runs_never_touch_niche_store_or_export_niche_rows(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    niche = _finder(settings, clock).run(
        FindOptions(
            niche="IT companies",
            location="Ahmedabad",
            offline_search_dir=DISCOVERY,
            formats=["csv"],
        )
    )
    assert niche.status == "success"
    niche_db = settings.sqlite_dir / "contacts_it-companies-ahmedabad.db"
    before = _contacts(niche_db)
    assert before and all(row["is_active"] for row in before)
    niche_domains = {row["company_domain"] for row in before}
    assert "nimbuslabs.test" in niche_domains

    base_catalog = tmp_path / "base.csv"
    base_catalog.write_text(
        "company_name,company_website,website_title\nOther,https://other.test/,Other\n",
        encoding="utf-8",
    )
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    (fixtures / "other.html").write_text(
        '<html><body><a href="mailto:info@other.test">info@other.test</a></body></html>',
        encoding="utf-8",
    )
    (fixtures / "manifest.json").write_text(
        json.dumps({"https://other.test/": "other.html"}), encoding="utf-8"
    )
    for index in range(2):
        clock.advance(hours=1)
        fetcher = FixtureFetcher(load_fixture_manifest(fixtures), now_fn=clock)
        summary = ContactsRunner(settings, fetcher=fetcher, now_fn=clock).run(
            ContactsRunOptions(catalog_path=base_catalog, formats=["csv"], run_id=f"base{index}")
        )
        assert summary.status == "success", summary.gate_reason

    assert _contacts(niche_db) == before
    gold = pl.read_csv(settings.gold_dir / "contacts" / "contacts_catalog.csv")
    assert set(gold["company_domain"].to_list()) == {"other.test"}
    assert not niche_domains & {
        row["company_domain"] for row in _contacts(settings.sqlite_dir / "contacts.db")
    }


def test_duckdb_backend_uses_per_niche_store(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    pytest.importorskip("duckdb")
    settings = make_settings()
    summary = _finder(settings, clock).run(
        FindOptions(
            niche="IT companies",
            location="Ahmedabad",
            offline_search_dir=DISCOVERY,
            formats=["csv"],
            backend="duckdb",
        )
    )
    assert summary.status == "success"
    assert (settings.duckdb_dir / "contacts_it-companies-ahmedabad.duckdb").is_file()
    assert not (settings.duckdb_dir / "contacts.duckdb").exists()
    assert not (settings.sqlite_dir / "contacts.db").exists()


def test_store_name_rejects_path_tricks(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    with pytest.raises(ValueError, match="store name"):
        ContactsRunner(make_settings(), now_fn=clock).run(
            ContactsRunOptions(
                catalog_path=CONTACT_FIXTURES / "companies.catalog.txt",
                formats=["csv"],
                store_name="../evil",
            )
        )


def test_niche_recall_gate_baseline_is_per_discovery_parameters(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    one_site = _write_pages(tmp_path / "one", [(["https://brewcafe.test/"], False)])

    def run(search_dir: Path, limit: int) -> str:
        clock.advance(hours=1)
        summary = _finder(settings, clock).run(
            FindOptions(
                niche="IT companies",
                location="Ahmedabad",
                offline_search_dir=search_dir,
                limit=limit,
                formats=["csv"],
            )
        )
        return summary.status

    assert run(DISCOVERY, 100) == "success"  # 8 contacts
    # Different --limit -> different baseline, so a smaller run is not gated.
    assert run(one_site, 5) == "success"  # 3 contacts
    # Same parameters as the first run and a real drop (8 -> 3): gated.
    assert run(one_site, 100) == "aborted_gate"


@pytest.mark.parametrize(("full_run", "acme_active"), [(True, False), (False, True)])
def test_full_run_false_never_delists_other_catalogs(
    make_settings: Callable[..., Settings],
    clock: Any,
    tmp_path: Path,
    full_run: bool,
    acme_active: bool,
) -> None:
    settings = make_settings()
    catalog_b = tmp_path / "b.csv"
    catalog_b.write_text(
        "company_name,company_website,website_title\nNimbus,https://nimbuslabs.test/,Nimbus\n",
        encoding="utf-8",
    )

    def run(catalog: Path, run_id: str, **kwargs: Any) -> None:
        fetcher = FixtureFetcher(load_fixture_manifest(CONTACT_FIXTURES), now_fn=clock)
        summary = ContactsRunner(settings, fetcher=fetcher, now_fn=clock).run(
            ContactsRunOptions(
                catalog_path=catalog,
                formats=["csv"],
                run_id=run_id,
                run_label=f"contacts:{run_id}",
                **kwargs,
            )
        )
        assert summary.status == "success"
        clock.advance(hours=1)

    run(CONTACT_FIXTURES / "companies.catalog.txt", "a1")
    run(catalog_b, "b1", full_run=full_run)
    run(catalog_b, "b2", full_run=full_run)
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        active = {c["company_domain"] for c in store.fetch_contacts()}
    assert ("acmesoft.test" in active) is acme_active
    assert "nimbuslabs.test" in active


# ----------------------------------------------------------------------- CLI
@pytest.fixture
def _cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    for key in ("SQLITE_DIR", "DUCKDB_DIR", "CONTACTS_BACKEND", "BRONZE_DIR", "GOLD_DIR"):
        monkeypatch.delenv(key, raising=False)
    data_dir = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("CONFIG_PATH", str(REPO_ROOT / "config" / "targets.yaml"))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    monkeypatch.setenv("MIN_DELAY_S", "0")
    monkeypatch.setenv("SEARCH_PROVIDER", "brave")
    monkeypatch.setenv("SEARCH_API_KEY", "")
    monkeypatch.chdir(REPO_ROOT)
    return data_dir


def test_cli_find_end_to_end_role_emails_only(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app,
        [
            "find",
            "IT companies",
            "--location",
            "Ahmedabad",
            "--offline-search-fixtures",
            str(DISCOVERY),
            "--offline-fixtures",
            str(CONTACT_FIXTURES),
            "--formats",
            "xlsx,csv",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Find [it-companies-ahmedabad] -> success" in result.output
    assert "requests_used=2" in result.output
    assert "personal_emails_dropped=4" in result.output
    gold = _cli_env / "gold" / "contacts" / "it-companies-ahmedabad"
    assert sorted(p.name for p in gold.iterdir()) == [
        "it-companies-ahmedabad.csv",
        "it-companies-ahmedabad.xlsx",
    ]
    frame = pl.read_csv(gold / "it-companies-ahmedabad.csv")
    xlsx = fastexcel.read_excel(str(gold / "it-companies-ahmedabad.xlsx"))
    clean = xlsx.load_sheet("Clean_Data").to_polars()
    for table in (frame, clean):
        emails = table.filter(pl.col("contact_type") == "email")["contact_value"].to_list()
        assert sorted(emails) == [
            "hello@brewcafe.test",
            "info@acmesoft.test",
            "sales@acmesoft.test",
            "support@nimbuslabs.test",
        ]
        assert all(email.split("@", 1)[0] in ROLE_EMAIL_LOCALS for email in emails)
    catalogs = list((_cli_env / "discovery" / "it-companies-ahmedabad").glob("*-catalog.csv"))
    assert len(catalogs) == 1
    assert (_cli_env / "silver" / "contacts_it-companies-ahmedabad.db").is_file()
    assert not (_cli_env / "silver" / "contacts.db").exists()


def test_cli_find_dry_run(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app,
        [
            "find",
            "IT companies",
            "--location",
            "Ahmedabad",
            "--offline-search-fixtures",
            str(DISCOVERY),
            "--dry-run",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "-> dry_run" in result.output
    assert "candidates=4" in result.output
    assert not (_cli_env / "gold").exists()


def test_cli_find_missing_key_exits_1(_cli_env: Path) -> None:
    result = CliRunner().invoke(app, ["find", "IT companies"])
    assert result.exit_code == 1
    assert MISSING_KEY_MESSAGE in result.output


def test_cli_find_no_candidates_exits_1(_cli_env: Path, tmp_path: Path) -> None:
    pages = _write_pages(tmp_path / "s", [(["https://www.linkedin.com/company/x"], False)])
    result = CliRunner().invoke(app, ["find", "n", "--offline-search-fixtures", str(pages)])
    assert result.exit_code == 1
    assert "no_candidates" in result.output


def test_cli_find_rate_limited_exits_1(_cli_env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    session = FakeSession(
        [FakeResponse(429, _payload("brave_quota_limited.json"), {"Retry-After": "60"})]
    )

    def provider(settings: Settings, **kwargs: Any) -> BraveSearchClient:
        return _client(session, max_requests=kwargs["max_requests"])

    monkeypatch.setattr(find_module, "make_search_provider", provider)
    result = CliRunner().invoke(app, ["find", "IT companies", "--pages", "1"])
    assert result.exit_code == 1
    assert "-> rate_limited" in result.output
    assert RATE_LIMITED_MESSAGE in result.output
    assert "no usable company websites" not in result.output


def test_cli_find_serper_rate_limited_message(
    _cli_env: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SEARCH_PROVIDER", "serper")
    session = FakeSession(
        [FakeResponse(429, _payload("serper_rate_limited.json"), {"Retry-After": "60"})]
    )

    def provider(settings: Settings, **kwargs: Any) -> SerperSearchClient:
        return _serper_client(session, max_requests=kwargs["max_requests"])

    monkeypatch.setattr(find_module, "make_search_provider", provider)
    result = CliRunner().invoke(app, ["find", "IT companies", "--pages", "1"])
    assert result.exit_code == 1
    assert "-> rate_limited" in result.output
    assert SERPER_RATE_LIMITED_MESSAGE in result.output
    assert "no usable company websites" not in result.output


def test_cli_find_rejects_too_many_pages(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app, ["find", "n", "--pages", "11", "--offline-search-fixtures", str(DISCOVERY)]
    )
    assert result.exit_code != 0


def test_fixture_dir_is_self_contained(tmp_path: Path) -> None:
    copy = tmp_path / "d"
    shutil.copytree(DISCOVERY, copy)
    provider = FixtureSearchProvider(copy, max_requests=2)
    assert len(provider.search_page(QUERY, 0).results) == 11
    assert provider.search_page(QUERY, 1).more_results_available is False
    with pytest.raises(SearchBudgetExhausted):
        provider.search_page(QUERY, 2)


# ------------------------------------------------- early store-lock check
NICHE_STORE = "contacts_it-companies-ahmedabad"


def _lock_sqlite_store(settings: Settings, clock: Any, run_id: str = "other-run") -> Path:
    db = settings.sqlite_dir / f"{NICHE_STORE}.db"
    with ContactStore(db) as store:
        store.acquire_run_lock(run_id, now_utc=clock(), ttl_hours=settings.run_lock_ttl_hours)
    return db


def _niche_options(**kwargs: Any) -> FindOptions:
    return FindOptions(niche="IT companies", location="Ahmedabad", formats=["csv"], **kwargs)


def test_find_live_lock_refuses_before_any_search(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    _lock_sqlite_store(settings, clock)
    session = FakeSession([])  # any search request would raise IndexError
    with pytest.raises(RunLockedError, match=f"db unlock --store {NICHE_STORE} --backend sqlite"):
        _finder(settings, clock, provider=_client(session)).run(_niche_options())
    assert session.calls == []
    assert not (settings.data_dir / "discovery").exists()
    assert not (settings.bronze_dir / "discovery").exists()


def test_find_live_duckdb_lock_refuses_before_any_search(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    pytest.importorskip("duckdb")
    settings = make_settings()
    db = settings.duckdb_dir / f"{NICHE_STORE}.duckdb"
    acquire_lock_file(
        db, "other-run", now=clock(), ttl=timedelta(hours=settings.run_lock_ttl_hours)
    )
    session = FakeSession([])
    with pytest.raises(RunLockedError, match=f"db unlock --store {NICHE_STORE} --backend duckdb"):
        _finder(settings, clock, provider=_client(session)).run(_niche_options(backend="duckdb"))
    assert session.calls == []
    assert not db.exists()
    assert not (settings.data_dir / "discovery").exists()


def test_find_expired_lock_does_not_block(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    _lock_sqlite_store(settings, clock)
    clock.advance(hours=settings.run_lock_ttl_hours + 1)
    summary = _finder(settings, clock).run(_niche_options(offline_search_dir=DISCOVERY))
    assert summary.status == "success"
    assert summary.requests_used == 2


def test_find_dry_run_ignores_live_lock(make_settings: Callable[..., Settings], clock: Any) -> None:
    settings = make_settings()
    _lock_sqlite_store(settings, clock)
    summary = _finder(settings, clock).run(
        _niche_options(offline_search_dir=DISCOVERY, dry_run=True)
    )
    assert summary.status == "dry_run"


def test_find_lock_check_never_creates_the_store(
    make_settings: Callable[..., Settings], clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = make_settings()
    db = settings.sqlite_dir / f"{NICHE_STORE}.db"
    seen: list[bool] = []

    class StubRunner:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def run(self, options: ContactsRunOptions) -> ContactsRunSummary:
            seen.append(db.exists())
            return ContactsRunSummary(run_id="stub", status="success")

    monkeypatch.setattr(find_module, "ContactsRunner", StubRunner)
    summary = _finder(settings, clock).run(_niche_options(offline_search_dir=DISCOVERY))
    assert summary.status == "success"
    assert seen == [False]
    assert not db.exists()
    assert not settings.sqlite_dir.exists() or not any(settings.sqlite_dir.iterdir())


def test_find_rejects_unknown_backend_before_search(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    session = FakeSession([])
    with pytest.raises(ValueError, match="Unsupported contacts storage backend"):
        _finder(make_settings(), clock, provider=_client(session)).run(
            _niche_options(backend="postgres")
        )
    assert session.calls == []


def test_cli_find_live_lock_exits_1(_cli_env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _cli_env / "silver" / f"{NICHE_STORE}.db"
    with ContactStore(db) as store:
        store.acquire_run_lock("other-run", now_utc=utcnow(), ttl_hours=6)
    session = FakeSession([])

    def provider(settings: Settings, **kwargs: Any) -> BraveSearchClient:
        return _client(session, max_requests=kwargs["max_requests"])

    monkeypatch.setattr(find_module, "make_search_provider", provider)
    result = CliRunner().invoke(app, ["find", "IT companies", "--location", "Ahmedabad"])
    assert result.exit_code == 1
    assert "is locked by run 'other-run'" in result.output
    assert f"scrape-tool db unlock --store {NICHE_STORE}" in result.output
    assert session.calls == []
    assert not (_cli_env / "discovery").exists()


def test_brave_idn_endpoint_is_sent_ascii_and_pinned(monkeypatch: pytest.MonkeyPatch) -> None:
    from curl_cffi.const import CurlOpt

    from scrape_excel_pipeline.discovery import search as search_module

    monkeypatch.setattr(
        search_module, "BRAVE_WEB_SEARCH_URL", "https://stra\u00dfe.de/res/v1/web/search"
    )
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda h, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ],
    )
    session = FakeSession([FakeResponse(200, _payload("brave_page0.json"))])
    seen: list[list[str]] = []
    original_get = session.get

    def get(url: str, **kwargs: Any) -> FakeResponse:
        resolve = getattr(session, "curl_options", {}).get(CurlOpt.RESOLVE, [])
        seen.append([entry.split(":", 1)[0] for entry in resolve])
        return original_get(url, **kwargs)

    session.get = get  # type: ignore[method-assign]
    client = BraveSearchClient(
        FAKE_KEY,
        session_factory=lambda: session,
        sleep=lambda _s: None,
        monotonic=lambda: 1000.0,
        resolve_dns=True,
    )
    client.search_page("dentists in pune", 0)
    assert session.calls[0]["url"] == "https://strasse.de/res/v1/web/search"
    assert seen == [["strasse.de"]]


def test_brave_default_session_ignores_environment_proxies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    client = BraveSearchClient(FAKE_KEY)
    try:
        assert client._get_session().trust_env is False
    finally:
        client.close()
