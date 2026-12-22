"""Offline tests for best-effort run-failure webhook alerts."""

from __future__ import annotations

import socket
from typing import Any

import pytest
import structlog
from curl_cffi.const import CurlOpt

from scrape_excel_pipeline.alerts import (
    ALERT_TIMEOUT_S,
    MAX_MESSAGE_CHARS,
    build_alert_message,
    send_run_alert,
)

# Public IP literal: passes the SSRF guard without DNS, so the test stays offline.
WEBHOOK = "https://93.184.215.14/api/webhooks/123/SECRET-TOKEN"
PAYLOAD: dict[str, Any] = {
    "template": "ecommerce",
    "run_id": "run-2",
    "status": "aborted_gate",
    "reason": "Quality gate failed: 95.0% drop",
    "rows_clean": 2,
    "rows_quarantined": 1,
    "pages_fetched": 3,
    "failures": 0,
}


class FakeResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code


class FakeSession:
    def __init__(self, status_code: int = 204, error: BaseException | None = None) -> None:
        self.status_code = status_code
        self.error = error
        self.posts: list[dict[str, Any]] = []
        self.closed = False

    def post(self, url: str, **kwargs: Any) -> FakeResponse:
        self.posts.append({"url": url, **kwargs})
        if self.error is not None:
            raise self.error
        return FakeResponse(self.status_code)

    def close(self) -> None:
        self.closed = True


def test_send_run_alert_posts_json_with_text_and_content() -> None:
    session = FakeSession(204)
    assert send_run_alert(WEBHOOK, PAYLOAD, session_factory=lambda: session) is True
    assert session.closed
    (post,) = session.posts
    assert post["url"] == WEBHOOK
    assert post["timeout"] == ALERT_TIMEOUT_S
    assert post["allow_redirects"] is False
    body = post["json"]
    for key, value in PAYLOAD.items():
        assert body[key] == value
    assert body["text"] == body["content"]
    assert "aborted_gate" in body["text"]
    assert "ecommerce" in body["text"]
    assert "Quality gate failed" in body["text"]


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "http://10.0.0.5/hook",
        "http://169.254.169.254/latest",
        "http://localhost:8080/hook",
        "file:///etc/passwd",
        "not a url",
    ],
)
def test_send_run_alert_rejects_non_public_urls_without_posting(url: str) -> None:
    calls: list[int] = []

    def factory() -> FakeSession:
        calls.append(1)
        return FakeSession()

    assert send_run_alert(url, PAYLOAD, session_factory=factory) is False
    assert calls == []


def test_send_run_alert_rejects_hostname_resolving_to_private_ip(monkeypatch) -> None:
    def fake_getaddrinfo(*_args: Any, **_kwargs: Any) -> list[Any]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.1.10", 443))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    session = FakeSession()
    ok = send_run_alert("https://hooks.example.com/x", PAYLOAD, session_factory=lambda: session)
    assert ok is False
    assert session.posts == []


def test_send_run_alert_pins_validated_ip_against_dns_rebinding(monkeypatch) -> None:
    answers = ["93.184.216.34"]  # first lookup public, every later lookup private

    def fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[Any]:
        ip = answers.pop(0) if answers else "169.254.169.254"
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    session = FakeSession(204)
    connected: list[str] = []

    def post(url: str, **kwargs: Any) -> FakeResponse:
        resolve = list(getattr(session, "curl_options", {}).get(CurlOpt.RESOLVE, []))
        pinned = [
            entry.split(":", 2)[2]
            for entry in resolve
            if entry.startswith("hooks.example.com:443:")
        ]
        # Fake curl: use the pin when present, otherwise resolve again (gets the rebind IP).
        connected.append(
            pinned[0] if pinned else fake_getaddrinfo("hooks.example.com", 443)[0][4][0]
        )
        return FakeSession.post(session, url, resolve=resolve, **kwargs)

    session.post = post  # type: ignore[method-assign]
    url = "https://hooks.example.com/x"
    assert send_run_alert(url, PAYLOAD, session_factory=lambda: session) is True
    (sent,) = session.posts
    assert sent["resolve"] == ["hooks.example.com:443:93.184.216.34"]
    assert connected == ["93.184.216.34"]
    assert not hasattr(session, "curl_options")


@pytest.mark.parametrize("url", [None, "", "   "])
def test_send_run_alert_without_url_is_noop(url: str | None) -> None:
    session = FakeSession()
    assert send_run_alert(url, PAYLOAD, session_factory=lambda: session) is False
    assert session.posts == []


def test_send_run_alert_never_raises_and_never_logs_url() -> None:
    session = FakeSession(error=RuntimeError(f"connect failed to {WEBHOOK}"))
    with structlog.testing.capture_logs() as logs:
        assert send_run_alert(WEBHOOK, PAYLOAD, session_factory=lambda: session) is False
    assert logs and logs[0]["event"] == "alert_webhook_failed"
    assert "SECRET-TOKEN" not in repr(logs)

    def broken_factory() -> Any:
        raise OSError("no session")

    assert send_run_alert(WEBHOOK, PAYLOAD, session_factory=broken_factory) is False

    with structlog.testing.capture_logs() as logs:
        assert send_run_alert("http://127.0.0.1/SECRET-TOKEN", PAYLOAD) is False
    assert "SECRET-TOKEN" not in repr(logs)


def test_send_run_alert_non_2xx_returns_false() -> None:
    session = FakeSession(500)
    assert send_run_alert(WEBHOOK, PAYLOAD, session_factory=lambda: session) is False
    assert len(session.posts) == 1


def test_build_alert_message_truncates_long_reason() -> None:
    message = build_alert_message({**PAYLOAD, "reason": "x" * 5000})
    assert len(message["reason"]) <= 500
    assert message["reason"].endswith("...")
    assert len(message["content"]) <= MAX_MESSAGE_CHARS


def test_send_run_alert_idn_webhook_is_sent_ascii_and_pinned(monkeypatch) -> None:
    def fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[Any]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    session = FakeSession(204)
    seen: list[list[str]] = []

    def post(url: str, **kwargs: Any) -> FakeResponse:
        resolve = getattr(session, "curl_options", {}).get(CurlOpt.RESOLVE, [])
        seen.append([entry.split(":", 1)[0] for entry in resolve])
        return FakeSession.post(session, url, **kwargs)

    session.post = post  # type: ignore[method-assign]
    url = "https://stra\u00dfe.de/hooks/1?x=\u00e4"
    assert send_run_alert(url, PAYLOAD, session_factory=lambda: session) is True
    (sent,) = session.posts
    assert sent["url"] == "https://strasse.de/hooks/1?x=\u00e4"
    assert sent["url"].split("?")[0].isascii()
    assert seen == [["strasse.de"]]


def test_default_alert_session_ignores_environment_proxies(monkeypatch) -> None:
    from scrape_excel_pipeline.alerts import _default_session

    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")
    session = _default_session()
    try:
        assert session.trust_env is False
    finally:
        session.close()
