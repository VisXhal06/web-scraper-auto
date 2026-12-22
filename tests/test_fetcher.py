"""Offline fetcher tests: SSRF, robots, retries, soft-block, redirects, pacing, fixtures."""

from __future__ import annotations

import random
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
from curl_cffi.const import CurlOpt
from curl_cffi.requests.exceptions import RequestException

from scrape_excel_pipeline.core.fetcher import (
    FixtureFetcher as OfflineFixtureFetcher,
)
from scrape_excel_pipeline.core.fetcher import (
    PermanentFetchError,
    PoliteFetcher,
    PublicTarget,
    SSRFBlockedError,
    TransientFetchError,
    resolve_public_http_url,
    send_pinned,
    validate_public_http_url,
)
from scrape_excel_pipeline.core.fetcher import (
    load_fixture_manifest as load_manifest,
)
from tests.conftest import FIXED_NOW

PAGE_URL = "https://example.com/page"
ROBOTS_URL = "https://example.com/robots.txt"
OTHER_ORIGIN = "https://other.example.com"
OTHER_ROBOTS = f"{OTHER_ORIGIN}/robots.txt"
OTHER_PAGE = f"{OTHER_ORIGIN}/final"
ROBOTS_ALLOW = "User-agent: *\nAllow: /\n"
ROBOTS_DISALLOW_PRIVATE = "User-agent: *\nDisallow: /private\n"


class FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        body: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        if "content-type" not in {k.lower() for k in self.headers} and status_code == 200:
            self.headers = {**self.headers, "content-type": "text/html; charset=utf-8"}
        self.content = body.encode("utf-8")


class FakeSession:
    """Tiny scripted HTTP transport: maps URLs to responses, lists, or exceptions."""

    def __init__(self, routes: dict[str, Any]) -> None:
        self.routes = routes
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"url": url, **kwargs})
        route = self.routes.get(url)
        if isinstance(route, list):
            route = route.pop(0)
        if isinstance(route, BaseException):
            raise route
        if callable(route):
            route = route(url, kwargs)
            if isinstance(route, BaseException):
                raise route
        if route is None:
            return FakeResponse(404, "not found")
        if isinstance(route, str):
            return FakeResponse(200, route)
        return route

    def urls(self, exclude_robots: bool = False) -> list[str]:
        return [
            call["url"]
            for call in self.calls
            if not (exclude_robots and call["url"].endswith("/robots.txt"))
        ]

    def close(self) -> None:
        return None


def _fetcher(
    routes: dict[str, Any],
    *,
    max_attempts: int = 3,
    sleeps: list[float] | None = None,
    now_fn: Any = None,
    rng: random.Random | None = None,
    min_delay_s: float = 0.0,
    monotonic: Any = None,
    sleep_fn: Any = None,
) -> tuple[PoliteFetcher, FakeSession, list[float]]:
    session = FakeSession(routes)
    recorded = sleeps if sleeps is not None else []
    kwargs: dict[str, Any] = dict(
        session=session,
        resolve_dns=False,
        min_delay_s=min_delay_s,
        max_attempts=max_attempts,
        timeout_s=5.0,
        sleep=sleep_fn if sleep_fn is not None else recorded.append,
        rng=rng or random.Random(0),
        now_fn=now_fn or (lambda: FIXED_NOW),
    )
    if monotonic is not None:
        kwargs["monotonic"] = monotonic
    return PoliteFetcher(**kwargs), session, recorded


# --------------------------------------------------------------------- SSRF


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost/",
        "http://localhost:8080/",
        "http://127.0.0.1/",
        "http://127.0.0.2/",
        "http://10.0.0.1/",
        "http://172.16.5.4/",
        "http://192.168.1.1/",
        "http://169.254.169.254/latest/meta-data",
        "http://0.0.0.0/",
        "http://[::1]/",
        "http://[fc00::1]/",
        "http://[fe80::1]/",
        "http://[::ffff:127.0.0.1]/",
        "https://printer.local/",
        "https://metadata.google.internal/",
        "https://service.home.arpa/",
        "ftp://example.com/file",
        "file:///etc/passwd",
        "https://user:pass@example.com/",
        "https://example.com/path with space",
        "https://example.com\\@127.0.0.1/",
        "https://example.com:0/",
        "https://example.com:70000/",
        "",
    ],
)
def test_validate_public_http_url_blocks_non_public_targets(url: str) -> None:
    with pytest.raises(SSRFBlockedError):
        validate_public_http_url(url, resolve_dns=False)


def test_validate_public_http_url_accepts_public_targets() -> None:
    assert validate_public_http_url("https://93.184.216.34/x", resolve_dns=True) == (
        "https://93.184.216.34",
        "93.184.216.34",
    )
    assert validate_public_http_url("http://example.com:8080/x", resolve_dns=False) == (
        "http://example.com:8080",
        "example.com:8080",
    )
    assert validate_public_http_url("https://example.com:443/x", resolve_dns=False) == (
        "https://example.com",
        "example.com",
    )
    assert validate_public_http_url("HTTPS://Example.COM./x", resolve_dns=False) == (
        "https://example.com",
        "example.com",
    )
    assert validate_public_http_url("https://[2606:4700:4700::1111]/", resolve_dns=False) == (
        "https://[2606:4700:4700::1111]",
        "[2606:4700:4700::1111]",
    )


def test_dns_resolution_blocks_hostname_resolving_to_private_ip(monkeypatch) -> None:
    def fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[Any]:
        assert host == "rebind.example.com"
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    with pytest.raises(SSRFBlockedError, match="non-public"):
        validate_public_http_url("https://rebind.example.com/x", resolve_dns=True)

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))
        ],
    )
    assert validate_public_http_url("https://public.example.com/x", resolve_dns=True)[0] == (
        "https://public.example.com"
    )


def test_fetcher_refuses_private_url_without_touching_session() -> None:
    fetcher, session, _ = _fetcher({})
    with pytest.raises(PermanentFetchError):
        fetcher.fetch("http://127.0.0.1/admin")
    assert session.calls == []


# ------------------------------------------------------------------- robots


def test_robots_disallow_blocks_before_page_request() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_DISALLOW_PRIVATE),
            "https://example.com/private/x": FakeResponse(200, "secret"),
        }
    )
    with pytest.raises(PermanentFetchError, match="robots.txt") as excinfo:
        fetcher.fetch("https://example.com/private/x")
    assert excinfo.value.status_code == 403
    assert session.urls() == [ROBOTS_URL]


@pytest.mark.parametrize(
    "robots_route",
    [
        FakeResponse(403, "forbidden"),
        FakeResponse(401, "unauthorized"),
        FakeResponse(500, "boom"),
        FakeResponse(503, "unavailable"),
        RequestException("network down"),
        OSError("connection reset"),
        FakeResponse(302, ""),  # redirect without Location
        FakeResponse(300, "multiple choices"),  # unfollowable 3xx
    ],
)
def test_robots_fetch_failure_fails_closed(robots_route: Any) -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: robots_route,
            PAGE_URL: FakeResponse(200, "should not be fetched"),
        }
    )
    with pytest.raises(PermanentFetchError, match="robots.txt"):
        fetcher.fetch(PAGE_URL)
    assert session.urls() == [ROBOTS_URL]


@pytest.mark.parametrize(
    "robots_route",
    [
        FakeResponse(404, "not found"),
        FakeResponse(410, "gone"),
        FakeResponse(200, ""),
        FakeResponse(200, "User-agent: *\nAllow: /\n"),
    ],
)
def test_robots_missing_or_allow_fetches_page(robots_route: Any) -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: robots_route,
            PAGE_URL: FakeResponse(200, "<html>ok</html>"),
        }
    )
    result = fetcher.fetch(PAGE_URL)
    assert result.status_code == 200
    assert result.body == "<html>ok</html>"
    assert result.fetched_at_utc == FIXED_NOW
    assert result.content_type.startswith("text/html")
    assert session.urls() == [ROBOTS_URL, PAGE_URL]


def test_robots_cached_then_refreshed_after_ttl() -> None:
    now = [0.0]
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(200, "ok"),
            "https://example.com/page2": FakeResponse(200, "ok2"),
        },
        monotonic=lambda: now[0],
    )
    fetcher.fetch(PAGE_URL)
    fetcher.fetch("https://example.com/page2")
    assert session.urls().count(ROBOTS_URL) == 1
    now[0] += 24 * 60 * 60 + 1
    fetcher.fetch(PAGE_URL)
    assert session.urls().count(ROBOTS_URL) == 2


def test_robots_http_to_https_redirect_is_followed_and_cached() -> None:
    http_robots = "http://example.com/robots.txt"
    fetcher, session, _ = _fetcher(
        {
            http_robots: FakeResponse(301, "", headers={"Location": ROBOTS_URL}),
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            "http://example.com/a": FakeResponse(200, "a"),
            "http://example.com/b": FakeResponse(200, "b"),
        }
    )
    assert fetcher.fetch("http://example.com/a").body == "a"
    assert fetcher.fetch("http://example.com/b").body == "b"
    assert session.urls() == [
        http_robots,
        ROBOTS_URL,
        "http://example.com/a",
        "http://example.com/b",
    ]


def _robots_chain(hops: int) -> dict[str, Any]:
    """Robots.txt that redirects ``hops`` times before serving an allow-all body."""
    routes: dict[str, Any] = {}
    current = ROBOTS_URL
    for idx in range(1, hops + 1):
        target = f"https://example.com/robots-hop-{idx}.txt"
        routes[current] = FakeResponse(302, "", headers={"Location": f"/robots-hop-{idx}.txt"})
        current = target
    routes[current] = FakeResponse(200, ROBOTS_ALLOW)
    routes[PAGE_URL] = FakeResponse(200, "<html>ok</html>")
    return routes


def test_robots_redirect_chain_of_five_hops_is_allowed() -> None:
    fetcher, session, _ = _fetcher(_robots_chain(5))
    assert fetcher.fetch(PAGE_URL).body == "<html>ok</html>"
    assert len(session.urls()) == 7  # 6 robots requests + page
    assert session.urls()[-1] == PAGE_URL


def test_robots_redirect_chain_longer_than_five_hops_denies() -> None:
    fetcher, session, _ = _fetcher(_robots_chain(6))
    with pytest.raises(PermanentFetchError, match="robots.txt"):
        fetcher.fetch(PAGE_URL)
    assert len(session.urls()) == 6  # initial robots + 5 followed hops, 6th not followed
    assert PAGE_URL not in session.urls()


def test_robots_redirect_to_private_ip_denies() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(302, "", headers={"Location": "http://127.0.0.1/robots.txt"}),
            "http://127.0.0.1/robots.txt": FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(200, "should not be fetched"),
        }
    )
    with pytest.raises(PermanentFetchError, match="robots.txt"):
        fetcher.fetch(PAGE_URL)
    assert session.urls() == [ROBOTS_URL]
    assert all("127.0.0.1" not in call["url"] for call in session.calls)


def test_robots_redirect_target_rules_are_enforced_for_original_origin() -> None:
    www_robots = "https://www.example.com/robots.txt"
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(301, "", headers={"Location": www_robots}),
            www_robots: FakeResponse(200, ROBOTS_DISALLOW_PRIVATE),
            PAGE_URL: FakeResponse(200, "public"),
            "https://example.com/private/x": FakeResponse(200, "secret"),
        }
    )
    with pytest.raises(PermanentFetchError, match="robots.txt"):
        fetcher.fetch("https://example.com/private/x")
    assert fetcher.fetch(PAGE_URL).body == "public"
    assert session.urls() == [ROBOTS_URL, www_robots, PAGE_URL]


# ------------------------------------------------------------ DNS pinning

PUBLIC_IP = "93.184.216.34"
OTHER_PUBLIC_IP = "93.184.216.35"
REBIND_IP = "169.254.169.254"


def _pinned_ip(curl_options: Any, host: str, port: int) -> str | None:
    """Mimic libcurl's CURLOPT_RESOLVE lookup: first address of a matching entry."""
    for entry in (curl_options or {}).get(CurlOpt.RESOLVE, []):
        entry_host, entry_port, addresses = entry.split(":", 2)
        if entry_host == host and int(entry_port) == port:
            return addresses.split(",")[0].strip("[]")
    return None


class RebindingSession(FakeSession):
    """Fake curl: connects to a pinned IP when one matches, else resolves DNS again."""

    def __init__(self, routes: dict[str, Any]) -> None:
        super().__init__(routes)
        self.connected: list[str] = []

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        parts = urlsplit(url)
        host = parts.hostname or ""
        port = parts.port or (443 if parts.scheme == "https" else 80)
        options = getattr(self, "curl_options", None)
        ip = _pinned_ip(options, host, port)
        if ip is None:  # unpinned: curl would do its own (attacker-controlled) lookup
            ip = str(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0][4][0])
        self.connected.append(ip)
        kwargs["resolve"] = list((options or {}).get(CurlOpt.RESOLVE, []))
        return super().get(url, **kwargs)


def _rebinding_dns(monkeypatch: pytest.MonkeyPatch, answers: dict[str, list[str]]) -> list[str]:
    """Each host answers its scripted IPs in order, then the private rebind IP forever."""
    lookups: list[str] = []

    def fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[Any]:
        lookups.append(host)
        queue = answers.setdefault(host, [])
        ip = queue.pop(0) if queue else REBIND_IP
        family = socket.AF_INET6 if ":" in ip else socket.AF_INET
        return [(family, socket.SOCK_STREAM, 6, "", (ip, port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    return lookups


def _dns_fetcher(session: FakeSession) -> PoliteFetcher:
    return PoliteFetcher(
        session=session,
        resolve_dns=True,
        min_delay_s=0.0,
        max_attempts=1,
        sleep=lambda _s: None,
        rng=random.Random(0),
        now_fn=lambda: FIXED_NOW,
    )


def test_public_target_resolve_entries_format(monkeypatch: pytest.MonkeyPatch) -> None:
    _rebinding_dns(monkeypatch, {"example.com": [PUBLIC_IP], "v6.example.com": ["2606:4700::1"]})
    v4 = resolve_public_http_url("https://Example.COM/x")
    assert (v4.host, v4.port, v4.addresses) == ("example.com", 443, (PUBLIC_IP,))
    assert v4.resolve_entries() == [f"example.com:443:{PUBLIC_IP}"]
    v6 = resolve_public_http_url("http://v6.example.com:8080/x")
    assert v6.resolve_entries() == ["v6.example.com:8080:[2606:4700::1]"]
    assert (v6.origin, v6.netloc) == ("http://v6.example.com:8080", "v6.example.com:8080")
    # IP literals and disabled DNS have nothing to pin.
    assert resolve_public_http_url("https://[2606:4700:4700::1111]/").resolve_entries() == []
    assert resolve_public_http_url("https://example.com/", resolve_dns=False).addresses == ()


def test_public_target_pins_every_validated_address_and_trailing_dot() -> None:
    target = PublicTarget(
        origin="https://example.com",
        netloc="example.com",
        host="example.com",
        port=443,
        addresses=(PUBLIC_IP, "2606:4700::1"),
        trailing_dot=True,
    )
    assert target.resolve_entries() == [
        f"example.com:443:{PUBLIC_IP},[2606:4700::1]",
        f"example.com.:443:{PUBLIC_IP},[2606:4700::1]",
    ]


def test_send_pinned_uses_first_validated_ip_not_rebound_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookups = _rebinding_dns(monkeypatch, {"example.com": [PUBLIC_IP]})
    target = resolve_public_http_url(PAGE_URL)  # DNS call 1: public
    session = RebindingSession({PAGE_URL: FakeResponse(200, "ok")})
    send_pinned(session, "get", PAGE_URL, target, timeout=5.0)
    assert session.calls[0]["resolve"] == [f"example.com:443:{PUBLIC_IP}"]
    assert session.connected == [PUBLIC_IP]
    assert lookups == ["example.com"]  # curl never resolved again
    assert not hasattr(session, "curl_options")  # pin lasted one request only
    # Control: unpinned, the fake curl resolves again and hits the rebound IP.
    unpinned = RebindingSession({PAGE_URL: FakeResponse(200, "ok")})
    unpinned.get(PAGE_URL)
    assert unpinned.connected == [REBIND_IP]


def test_send_pinned_restores_existing_session_curl_options() -> None:
    session = FakeSession({PAGE_URL: FakeResponse(200, "ok")})
    original = {CurlOpt.VERBOSE: 0}
    session.curl_options = original  # type: ignore[attr-defined]
    target = PublicTarget("https://example.com", "example.com", "example.com", 443, (PUBLIC_IP,))
    seen: list[Any] = []

    def record(_url: str, _kwargs: Any) -> FakeResponse:
        seen.append(dict(session.curl_options))  # type: ignore[attr-defined]
        return FakeResponse(200, "ok")

    session.routes[PAGE_URL] = record
    send_pinned(session, "get", PAGE_URL, target)
    assert seen == [{CurlOpt.VERBOSE: 0, CurlOpt.RESOLVE: [f"example.com:443:{PUBLIC_IP}"]}]
    assert session.curl_options is original  # type: ignore[attr-defined]


def test_fetch_pins_robots_and_page_to_validated_ips(monkeypatch: pytest.MonkeyPatch) -> None:
    # Every validation sees a public IP; any extra lookup (curl re-resolving) gets the rebind IP.
    _rebinding_dns(monkeypatch, {"example.com": [PUBLIC_IP] * 3})
    session = RebindingSession(
        {ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW), PAGE_URL: FakeResponse(200, "ok")}
    )
    assert _dns_fetcher(session).fetch(PAGE_URL).body == "ok"
    assert session.urls() == [ROBOTS_URL, PAGE_URL]
    pin = [f"example.com:443:{PUBLIC_IP}"]
    assert [call["resolve"] for call in session.calls] == [pin, pin]
    assert session.connected == [PUBLIC_IP, PUBLIC_IP]
    assert REBIND_IP not in session.connected


def test_fetch_redirect_hop_gets_its_own_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    _rebinding_dns(
        monkeypatch,
        {"example.com": [PUBLIC_IP] * 4, "other.example.com": [OTHER_PUBLIC_IP] * 4},
    )
    session = RebindingSession(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(302, "", headers={"Location": OTHER_PAGE}),
            OTHER_ROBOTS: FakeResponse(200, ROBOTS_ALLOW),
            OTHER_PAGE: FakeResponse(200, "final"),
        }
    )
    assert _dns_fetcher(session).fetch(PAGE_URL).url == OTHER_PAGE
    pins = {call["url"]: call["resolve"] for call in session.calls}
    assert pins[PAGE_URL] == [f"example.com:443:{PUBLIC_IP}"]
    assert pins[OTHER_ROBOTS] == [f"other.example.com:443:{OTHER_PUBLIC_IP}"]
    assert pins[OTHER_PAGE] == [f"other.example.com:443:{OTHER_PUBLIC_IP}"]
    assert REBIND_IP not in session.connected


def test_robots_redirect_hop_gets_its_own_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    www_robots = "https://www.example.com/robots.txt"
    _rebinding_dns(
        monkeypatch, {"example.com": [PUBLIC_IP] * 4, "www.example.com": [OTHER_PUBLIC_IP]}
    )
    session = RebindingSession(
        {
            ROBOTS_URL: FakeResponse(301, "", headers={"Location": www_robots}),
            www_robots: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(200, "ok"),
        }
    )
    assert _dns_fetcher(session).fetch(PAGE_URL).body == "ok"
    pins = {call["url"]: call["resolve"] for call in session.calls}
    assert pins[ROBOTS_URL] == [f"example.com:443:{PUBLIC_IP}"]
    assert pins[www_robots] == [f"www.example.com:443:{OTHER_PUBLIC_IP}"]
    assert session.connected == [PUBLIC_IP, OTHER_PUBLIC_IP, PUBLIC_IP]


def test_robots_hop_rebinding_to_private_ip_denies(monkeypatch: pytest.MonkeyPatch) -> None:
    # Page check passes, then the robots validation sees the private answer: fail closed.
    _rebinding_dns(monkeypatch, {"example.com": [PUBLIC_IP, PUBLIC_IP]})
    session = RebindingSession({ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW)})
    with pytest.raises(PermanentFetchError, match="robots.txt"):
        _dns_fetcher(session).fetch(PAGE_URL)
    assert session.calls == []


def test_fetch_hostname_resolving_to_private_ip_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _rebinding_dns(monkeypatch, {"example.com": []})  # only the private IP
    session = RebindingSession({PAGE_URL: FakeResponse(200, "secret")})
    with pytest.raises(PermanentFetchError, match="non-public"):
        _dns_fetcher(session).fetch(PAGE_URL)
    assert session.calls == []


# ---------------------------------------------------------- status handling


@pytest.mark.parametrize("status", [400, 401, 403, 404, 410, 451])
def test_permanent_4xx_is_not_retried(status: int) -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [FakeResponse(status, "no"), FakeResponse(200, "would be retry")],
        },
        max_attempts=4,
    )
    with pytest.raises(PermanentFetchError) as excinfo:
        fetcher.fetch(PAGE_URL)
    assert excinfo.value.status_code == status
    assert session.urls() == [ROBOTS_URL, PAGE_URL]
    assert sleeps == []


def test_429_honors_retry_after_then_succeeds() -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [
                FakeResponse(429, "slow down", headers={"Retry-After": "7"}),
                FakeResponse(200, "finally"),
            ],
        },
    )
    result = fetcher.fetch(PAGE_URL)
    assert result.body == "finally"
    assert session.urls(exclude_robots=True) == [PAGE_URL, PAGE_URL]
    assert sleeps == [7.0]


def test_retry_after_is_capped_at_120_seconds() -> None:
    fetcher, _, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [
                FakeResponse(429, "slow", headers={"retry-after": "999"}),
                FakeResponse(200, "ok"),
            ],
        },
    )
    assert fetcher.fetch(PAGE_URL).body == "ok"
    assert sleeps == [120.0]


def test_retry_after_http_date_is_relative_to_now() -> None:
    retry_at = (FIXED_NOW + timedelta(seconds=30)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    fetcher, _, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [
                FakeResponse(503, "busy", headers={"Retry-After": retry_at}),
                FakeResponse(200, "ok"),
            ],
        },
    )
    assert fetcher.fetch(PAGE_URL).body == "ok"
    assert sleeps == [30.0]


def test_429_exhausts_attempts() -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: lambda _url, _kw: FakeResponse(429, "limited", headers={"Retry-After": "2"}),
        },
        max_attempts=2,
    )
    with pytest.raises(TransientFetchError) as excinfo:
        fetcher.fetch(PAGE_URL)
    assert excinfo.value.status_code == 429
    assert session.urls(exclude_robots=True) == [PAGE_URL, PAGE_URL]
    assert sleeps == [2.0]


def test_5xx_retries_then_succeeds_with_backoff() -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [
                FakeResponse(503, "down"),
                FakeResponse(500, "error"),
                FakeResponse(200, "recovered"),
            ],
        },
        max_attempts=3,
    )
    assert fetcher.fetch(PAGE_URL).body == "recovered"
    assert len(session.urls(exclude_robots=True)) == 3
    assert len(sleeps) == 2
    assert all(wait > 0 for wait in sleeps)


def test_5xx_exhausts_attempts() -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: lambda _url, _kw: FakeResponse(502, "bad gateway"),
        },
        max_attempts=3,
    )
    with pytest.raises(TransientFetchError) as excinfo:
        fetcher.fetch(PAGE_URL)
    assert excinfo.value.status_code == 502
    assert len(session.urls(exclude_robots=True)) == 3
    assert len(sleeps) == 2


def test_network_error_is_transient_and_retried() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [RequestException("reset by peer"), FakeResponse(200, "ok")],
        },
    )
    assert fetcher.fetch(PAGE_URL).body == "ok"
    assert len(session.urls(exclude_robots=True)) == 2


@pytest.mark.parametrize(
    "marker",
    [
        "<div class='cf-turnstile'></div>",
        "<title>Just a moment...</title>",
        "Verify you are human",
        "Access Denied",
        "Enable JavaScript and cookies to continue",
        "<p>Please solve the CAPTCHA</p>",
    ],
)
def test_soft_block_200_is_transient_and_retries(marker: str) -> None:
    fetcher, session, sleeps = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: [FakeResponse(200, f"<html>{marker}</html>"), FakeResponse(200, "real")],
        },
    )
    assert fetcher.fetch(PAGE_URL).body == "real"
    assert len(session.urls(exclude_robots=True)) == 2
    assert len(sleeps) == 1


def test_soft_block_exhaustion_raises_transient() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: lambda _url, _kw: FakeResponse(200, "<html>Just a moment...</html>"),
        },
        max_attempts=2,
    )
    with pytest.raises(TransientFetchError, match="Soft block"):
        fetcher.fetch(PAGE_URL)
    assert len(session.urls(exclude_robots=True)) == 2


# ---------------------------------------------------------------- redirects


def test_redirect_to_public_url_is_followed() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            OTHER_ROBOTS: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(302, "", headers={"Location": OTHER_PAGE}),
            OTHER_PAGE: FakeResponse(200, "final body"),
        }
    )
    result = fetcher.fetch(PAGE_URL)
    assert result.url == OTHER_PAGE
    assert result.body == "final body"
    assert session.urls() == [ROBOTS_URL, PAGE_URL, OTHER_ROBOTS, OTHER_PAGE]


def test_redirect_relative_location_is_resolved() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(301, "", headers={"Location": "/moved"}),
            "https://example.com/moved": FakeResponse(200, "moved body"),
        }
    )
    result = fetcher.fetch(PAGE_URL)
    assert result.url == "https://example.com/moved"
    assert result.body == "moved body"
    # Same origin: robots.txt is reused from cache.
    assert session.urls().count(ROBOTS_URL) == 1


def test_redirect_to_private_ip_is_blocked_without_fetching_target() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(302, "", headers={"Location": "http://127.0.0.1/secret"}),
        }
    )
    with pytest.raises(PermanentFetchError, match="Unsafe redirect"):
        fetcher.fetch(PAGE_URL)
    assert all("127.0.0.1" not in call["url"] for call in session.calls)


def test_redirect_loop_and_missing_location_are_permanent() -> None:
    loop_routes: dict[str, Any] = {
        ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
        PAGE_URL: lambda _url, _kw: FakeResponse(302, "", headers={"Location": PAGE_URL}),
    }
    fetcher, session, _ = _fetcher(loop_routes)
    with pytest.raises(PermanentFetchError, match="Too many redirects"):
        fetcher.fetch(PAGE_URL)
    assert len(session.urls(exclude_robots=True)) == 6  # initial + MAX_REDIRECTS hops

    no_loc, _, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(302, ""),
        }
    )
    with pytest.raises(PermanentFetchError, match="without Location"):
        no_loc.fetch(PAGE_URL)


# ------------------------------------------------------------------ pacing


def test_randomized_per_domain_pacing_sleeps_between_requests() -> None:
    now = [0.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(200, "a"),
            "https://example.com/page2": FakeResponse(200, "b"),
            "https://example.com/page3": FakeResponse(200, "c"),
            OTHER_ROBOTS: FakeResponse(200, ROBOTS_ALLOW),
            OTHER_PAGE: FakeResponse(200, "d"),
        },
        min_delay_s=1.5,
        rng=random.Random(42),
        monotonic=lambda: now[0],
        sleep_fn=fake_sleep,
    )
    fetcher.fetch(PAGE_URL)
    assert sleeps == []  # first request on the domain
    fetcher.fetch("https://example.com/page2")
    assert len(sleeps) == 1
    assert 1.5 <= sleeps[0] <= 3.0
    fetcher.fetch("https://example.com/page3")
    assert len(sleeps) == 2
    # A different domain has its own pacing bucket.
    fetcher.fetch(OTHER_PAGE)
    assert len(sleeps) == 2
    assert session.urls().count(ROBOTS_URL) == 1


def test_user_agent_header_sent() -> None:
    fetcher, session, _ = _fetcher(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(200, "ok"),
        }
    )
    fetcher.fetch(PAGE_URL)
    page_calls = [call for call in session.calls if call["url"] == PAGE_URL]
    assert page_calls[0]["headers"]["User-Agent"].startswith("DataCatalogBot")
    assert page_calls[0]["allow_redirects"] is False


# ------------------------------------------------------------------ fixtures


def test_load_fixture_manifest_and_fixture_fetcher(tmp_path: Path) -> None:
    (tmp_path / "page.html").write_text("<html>hello</html>", encoding="utf-8")
    (tmp_path / "data.json").write_text('{"a": 1}', encoding="utf-8")
    (tmp_path / "manifest.json").write_text(
        '{"https://example.com/a": "page.html", "https://example.com/b": "data.json"}',
        encoding="utf-8",
    )
    manifest = load_manifest(tmp_path)
    assert manifest["https://example.com/a"] == tmp_path / "page.html"

    from tests.conftest import Clock

    clock = Clock()
    fetcher = OfflineFixtureFetcher(manifest, now_fn=clock)
    result = fetcher.fetch("https://example.com/a")
    assert result.status_code == 200
    assert result.body == "<html>hello</html>"
    assert result.content_type.startswith("text/html")
    assert result.fetched_at_utc == FIXED_NOW
    assert fetcher.fetch("https://example.com/b").content_type == "application/json"
    fetcher.close()

    with pytest.raises(PermanentFetchError) as excinfo:
        fetcher.fetch("https://example.com/missing")
    assert excinfo.value.status_code == 404

    manifest_missing_file = {"https://example.com/x": tmp_path / "nope.html"}
    with pytest.raises(PermanentFetchError, match="missing"):
        OfflineFixtureFetcher(manifest_missing_file).fetch("https://example.com/x")


def test_fixture_manifest_variants_and_errors(tmp_path: Path) -> None:
    yaml_dir = tmp_path / "yaml_fixtures"
    yaml_dir.mkdir()
    (yaml_dir / "page.html").write_text("hi", encoding="utf-8")
    (yaml_dir / "manifest.yaml").write_text(
        "- url: https://example.com/a\n  file: page.html\n", encoding="utf-8"
    )
    manifest = load_manifest(yaml_dir)
    assert manifest["https://example.com/a"] == yaml_dir / "page.html"

    list_dir = tmp_path / "list_fixtures"
    list_dir.mkdir()
    (list_dir / "manifest.json").write_text(
        '[{"url": "https://example.com/a", "file": "x.html"}]', encoding="utf-8"
    )
    assert load_manifest(list_dir)["https://example.com/a"] == list_dir / "x.html"

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError):
        load_manifest(empty_dir)
    with pytest.raises(FileNotFoundError):
        load_manifest(tmp_path / "does_not_exist")

    scalar_dir = tmp_path / "scalar"
    scalar_dir.mkdir()
    (scalar_dir / "manifest.json").write_text('"not-a-mapping"', encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported fixture manifest"):
        load_manifest(scalar_dir)


def test_fixture_fetcher_normalizes_naive_clock(tmp_path: Path) -> None:
    path = tmp_path / "p.html"
    path.write_text("x", encoding="utf-8")
    naive = datetime(2026, 12, 18, 9, 30)
    fetcher = OfflineFixtureFetcher({"https://example.com": path}, now_fn=lambda: naive)
    result = fetcher.fetch("https://example.com")
    assert result.fetched_at_utc == datetime(2026, 12, 18, 9, 30, tzinfo=UTC)


# ------------------------------------------------------------- IDN + pinning
IDN_HOST = "stra\u00dfe.de"  # Python's idna codec (IDNA2003) maps this to strasse.de
IDN_ASCII = "strasse.de"
LIBIDN2_ASCII = "xn--strae-oqa.de"  # what libcurl/libidn2 (IDNA2008) would compute


class PinCheckingSession(FakeSession):
    """Fake curl that records the URL it got and whether its host matched a RESOLVE key."""

    def __init__(self, routes: dict[str, Any]) -> None:
        super().__init__(routes)
        self.sent: list[tuple[str, list[str]]] = []

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        self._record(url)
        return super().get(url, **kwargs)

    def _record(self, url: str) -> None:
        resolve = list((getattr(self, "curl_options", None) or {}).get(CurlOpt.RESOLVE, []))
        self.sent.append((url, [entry.split(":", 1)[0] for entry in resolve]))


def _public_dns(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    lookups: list[str] = []

    def fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[Any]:
        lookups.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (PUBLIC_IP, port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    return lookups


def _assert_ascii_and_pinned(sent: list[tuple[str, list[str]]]) -> None:
    assert sent
    for url, resolve_hosts in sent:
        assert url.isascii(), url
        host = urlsplit(url).hostname
        assert host in resolve_hosts, (url, resolve_hosts)
        assert LIBIDN2_ASCII not in url


def test_ascii_url_keeps_path_query_fragment_port_and_trailing_dot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _public_dns(monkeypatch)
    url = f"https://{IDN_HOST}:8443/a%20b/\u00fc?q=stra\u00dfe&x=1#frag"
    target = resolve_public_http_url(url)
    assert target.ascii_url(url) == (
        f"https://{IDN_ASCII}:8443/a%20b/\u00fc?q=stra\u00dfe&x=1#frag"
    )
    dotted = f"https://{IDN_HOST}./p"
    assert resolve_public_http_url(dotted).ascii_url(dotted) == f"https://{IDN_ASCII}./p"


def test_send_pinned_sends_ascii_host_matching_resolve_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookups = _public_dns(monkeypatch)
    url = f"https://{IDN_HOST}/page?x=1"
    target = resolve_public_http_url(url)
    session = PinCheckingSession({f"https://{IDN_ASCII}/page?x=1": FakeResponse(200, "ok")})
    assert send_pinned(session, "get", url, target).status_code == 200
    assert session.sent == [(f"https://{IDN_ASCII}/page?x=1", [IDN_ASCII])]
    assert lookups == [IDN_ASCII]


def test_fetch_idn_page_and_robots_use_ascii_pinned_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _public_dns(monkeypatch)
    session = PinCheckingSession(
        {
            f"https://{IDN_ASCII}/robots.txt": FakeResponse(200, ROBOTS_ALLOW),
            f"https://{IDN_ASCII}/page": FakeResponse(200, "ok"),
        }
    )
    result = _dns_fetcher(session).fetch(f"https://{IDN_HOST}/page")
    assert result.body == "ok"
    assert [url for url, _ in session.sent] == [
        f"https://{IDN_ASCII}/robots.txt",
        f"https://{IDN_ASCII}/page",
    ]
    _assert_ascii_and_pinned(session.sent)


def test_fetch_redirect_hop_to_idn_host_is_sent_ascii(monkeypatch: pytest.MonkeyPatch) -> None:
    _public_dns(monkeypatch)
    session = PinCheckingSession(
        {
            ROBOTS_URL: FakeResponse(200, ROBOTS_ALLOW),
            PAGE_URL: FakeResponse(301, "", {"Location": f"https://{IDN_HOST}/final?q=1"}),
            f"https://{IDN_ASCII}/robots.txt": FakeResponse(200, ROBOTS_ALLOW),
            f"https://{IDN_ASCII}/final?q=1": FakeResponse(200, "landed"),
        }
    )
    assert _dns_fetcher(session).fetch(PAGE_URL).body == "landed"
    assert session.sent[-1][0] == f"https://{IDN_ASCII}/final?q=1"
    _assert_ascii_and_pinned(session.sent)


def test_robots_redirect_hop_to_idn_host_is_sent_ascii(monkeypatch: pytest.MonkeyPatch) -> None:
    _public_dns(monkeypatch)
    session = PinCheckingSession(
        {
            ROBOTS_URL: FakeResponse(301, "", {"Location": f"https://{IDN_HOST}/robots.txt"}),
            f"https://{IDN_ASCII}/robots.txt": FakeResponse(200, ROBOTS_DISALLOW_PRIVATE),
            PAGE_URL: FakeResponse(200, "ok"),
        }
    )
    assert _dns_fetcher(session).fetch(PAGE_URL).body == "ok"
    assert session.sent[1][0] == f"https://{IDN_ASCII}/robots.txt"
    _assert_ascii_and_pinned(session.sent)


def test_default_session_ignores_environment_proxies(monkeypatch: pytest.MonkeyPatch) -> None:
    # An ambient proxy would resolve the host itself and bypass the RESOLVE pin.
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    fetcher = PoliteFetcher()
    try:
        assert fetcher._session.trust_env is False
    finally:
        fetcher.close()
