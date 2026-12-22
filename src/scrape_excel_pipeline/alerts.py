"""Best-effort run-failure alerts to a Slack/Discord-style JSON webhook.

The webhook URL usually embeds a secret token, so it is never logged. Failures
are logged as a warning with the exception type only and never raised.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Mapping
from typing import Any

import structlog
from curl_cffi import requests as cffi_requests

from scrape_excel_pipeline.core.fetcher import (
    PublicTarget,
    SSRFBlockedError,
    resolve_public_http_url,
    send_pinned,
)

logger = structlog.get_logger(__name__)

ALERT_TIMEOUT_S = 10.0
MAX_MESSAGE_CHARS = 1900  # Discord rejects ``content`` longer than 2000 chars.
MAX_REASON_CHARS = 500
ALERT_FIELDS: tuple[str, ...] = (
    "template",
    "run_id",
    "status",
    "reason",
    "rows_clean",
    "rows_quarantined",
    "pages_fetched",
    "failures",
)


def _default_session() -> Any:
    # trust_env=False: an ambient HTTP(S)_PROXY would bypass the DNS pin.
    return cffi_requests.Session(impersonate="chrome", trust_env=False)


def build_alert_message(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Return the JSON body: the known fields plus ``text``/``content`` for chat webhooks."""
    fields: dict[str, Any] = {key: payload.get(key) for key in ALERT_FIELDS}
    reason = str(fields.get("reason") or "")
    if len(reason) > MAX_REASON_CHARS:
        reason = reason[: MAX_REASON_CHARS - 3] + "..."
    fields["reason"] = reason
    summary = (
        f"Scrape run {fields['status']}: template={fields['template']} "
        f"run_id={fields['run_id']} rows_clean={fields['rows_clean']} "
        f"rows_quarantined={fields['rows_quarantined']} "
        f"pages_fetched={fields['pages_fetched']} failures={fields['failures']}"
    )
    if reason:
        summary += f"\nReason: {reason}"
    summary = summary[:MAX_MESSAGE_CHARS]
    return {**fields, "text": summary, "content": summary}


def send_run_alert(
    webhook_url: str | None,
    payload: Mapping[str, Any],
    *,
    session_factory: Callable[[], Any] | None = None,
    resolve_dns: bool = True,
) -> bool:
    """POST a short run alert. Returns ``True`` on a 2xx response; never raises."""
    if not webhook_url or not str(webhook_url).strip():
        return False
    try:
        target: PublicTarget = resolve_public_http_url(
            str(webhook_url).strip(), resolve_dns=resolve_dns
        )
    except SSRFBlockedError:
        logger.warning("alert_webhook_rejected", reason="non-public or invalid webhook URL")
        return False
    except Exception as exc:
        logger.warning("alert_webhook_rejected", error_type=type(exc).__name__)
        return False

    session: Any = None
    try:
        message = build_alert_message(payload)
        session = (session_factory or _default_session)()
        # Pinned to the validated IPs so a DNS rebind cannot retarget the POST.
        response = send_pinned(
            session,
            "post",
            str(webhook_url).strip(),
            target,
            json=message,
            timeout=ALERT_TIMEOUT_S,
            allow_redirects=False,
        )
        status = int(getattr(response, "status_code", 0) or 0)
    except Exception as exc:
        logger.warning("alert_webhook_failed", error_type=type(exc).__name__)
        return False
    finally:
        if session is not None:
            with contextlib.suppress(Exception):
                session.close()
    if 200 <= status < 300:
        return True
    logger.warning("alert_webhook_failed", status_code=status)
    return False
