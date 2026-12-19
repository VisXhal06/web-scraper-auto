"""Pure adapter for a paginated company-directory JSON API."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from urllib.parse import urljoin

from scrape_excel_pipeline.core.cleaner import canonicalize_external_url, normalize_phone
from scrape_excel_pipeline.models import ParseOutcome, compute_canonical_id


def _first_text(item: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = item.get(key)
        if value not in (None, ""):
            text = str(value).strip()
            if text:
                return text
    return None


def _valid_http_url(value: str | None, base: str) -> str | None:
    if not value:
        return None
    canonical = canonicalize_external_url(urljoin(base, value))
    return canonical or None


def parse(
    body: str,
    url: str,
    fetched_at_utc: datetime,  # noqa: ARG001 - required adapter signature
    content_type: str = "",  # noqa: ARG001
) -> ParseOutcome:
    """Parse ``{"companies": [...], "next_url": ...}`` JSON into raw lead records."""
    if not body or not body.strip():
        return ParseOutcome()
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return ParseOutcome()
    if not isinstance(payload, dict):
        return ParseOutcome()
    companies = payload.get("companies")
    if not isinstance(companies, list):
        return ParseOutcome()
    page_url = canonicalize_external_url(url) or url

    records: list[dict[str, Any]] = []
    for item in companies:
        if not isinstance(item, dict):
            continue
        name = _first_text(item, "name", "company_name", "company")
        if not name:
            continue
        identifier = _first_text(item, "id", "company_id", "cin", "domain")
        profile_url = _valid_http_url(_first_text(item, "profile_url", "url", "source_url"), url)
        source_url = profile_url or page_url
        website = _valid_http_url(_first_text(item, "website", "homepage"), url)
        phone_raw = _first_text(item, "phone", "telephone", "mobile")
        employee_count = item.get("employee_count")
        extra: dict[str, Any] = {
            "company_domain": _first_text(item, "domain", "website_domain"),
            "website": website,
            "phone": phone_raw,
            "phone_e164": normalize_phone(phone_raw, "IN") if phone_raw else None,
            "city": _first_text(item, "city", "locality"),
            "country": _first_text(item, "country"),
            "category": _first_text(item, "category", "industry"),
            "employee_count": employee_count,
            "description": _first_text(item, "description"),
            "listing_url": page_url,
        }
        basis = identifier or website or name
        records.append(
            {
                "canonical_id": compute_canonical_id(identifier or basis, source_url),
                "source_url": source_url,
                "sku_raw": identifier,
                "title_raw": name,
                "posted_raw": _first_text(item, "updated_at", "created_at"),
                "extra": extra,
            }
        )

    next_urls: list[str] = []
    next_raw = payload.get("next_url") or payload.get("next")
    if isinstance(next_raw, str) and next_raw.strip():
        nxt = canonicalize_external_url(urljoin(url, next_raw.strip()))
        if nxt:
            next_urls.append(nxt)
    return ParseOutcome(records=records, next_urls=next_urls)
