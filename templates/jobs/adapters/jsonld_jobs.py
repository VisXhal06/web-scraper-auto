"""Pure JSON-LD JobPosting adapter (handles arrays, @graph, and malformed blocks)."""

from __future__ import annotations

import html
import re
from datetime import datetime
from typing import Any
from urllib.parse import urljoin

from scrape_excel_pipeline.core.cleaner import canonicalize_external_url
from scrape_excel_pipeline.core.structured_data import (
    extract_json_ld,
    find_json_ld_by_type,
)
from scrape_excel_pipeline.models import ParseOutcome, compute_canonical_id

_TAG_RE = re.compile(r"<[^>]+>")
_SPACE_RE = re.compile(r"\s+")


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _plain_text(value: Any, limit: int = 2000) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        value = str(value)
    text = html.unescape(_TAG_RE.sub(" ", value))
    text = _SPACE_RE.sub(" ", text).strip()
    return text[:limit] if text else None


def _organization_name(value: Any) -> str | None:
    if isinstance(value, dict):
        name = value.get("name")
        return str(name).strip() if name not in (None, "") else None
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _location_text(value: Any) -> str | None:
    places = _as_list(value)
    parts: list[str] = []
    for place in places:
        if isinstance(place, str):
            parts.append(place.strip())
            continue
        if not isinstance(place, dict):
            continue
        address = place.get("address")
        if isinstance(address, str):
            parts.append(address.strip())
        elif isinstance(address, dict):
            for key in ("addressLocality", "addressRegion", "addressCountry"):
                item = address.get(key)
                if isinstance(item, dict):
                    item = item.get("name")
                if item:
                    parts.append(str(item).strip())
        elif place.get("name"):
            parts.append(str(place["name"]).strip())
    cleaned = [part for part in parts if part]
    return ", ".join(dict.fromkeys(cleaned)) or None


def _identifier(value: Any) -> str | None:
    if isinstance(value, dict):
        for key in ("value", "name", "@id"):
            if value.get(key) not in (None, ""):
                return str(value[key]).strip()
        return None
    if isinstance(value, list) and value:
        return _identifier(value[0])
    if value not in (None, ""):
        return str(value).strip()
    return None


def _salary(base_salary: Any) -> dict[str, Any]:
    result: dict[str, Any] = {
        "salary_min": None,
        "salary_max": None,
        "salary_currency": None,
        "salary_unit": None,
        "price_raw": None,
    }
    if not isinstance(base_salary, dict):
        return result
    currency = base_salary.get("currency")
    if currency:
        result["salary_currency"] = str(currency).strip().upper()[:3]
    value = base_salary.get("value")
    unit = None
    if isinstance(value, dict):
        unit = value.get("unitText")
        min_value = value.get("minValue")
        max_value = value.get("maxValue")
        scalar = value.get("value")
        if min_value is None and max_value is None and scalar is not None:
            min_value = max_value = scalar
    else:
        min_value = max_value = value
    result["salary_min"] = min_value
    result["salary_max"] = max_value
    result["salary_unit"] = unit
    if result["salary_currency"] and min_value is not None and max_value == min_value:
        result["price_raw"] = f"{result['salary_currency']} {min_value}"
    return result


def parse(
    body: str,
    url: str,
    fetched_at_utc: datetime,  # noqa: ARG001 - required adapter signature
    content_type: str = "",  # noqa: ARG001
) -> ParseOutcome:
    """Extract JobPosting objects from every JSON-LD script block on the page."""
    if not body or not body.strip():
        return ParseOutcome()
    page_url = canonicalize_external_url(url) or url
    postings = find_json_ld_by_type(extract_json_ld(body), "JobPosting")

    records: list[dict[str, Any]] = []
    for posting in postings:
        title = _plain_text(posting.get("title"), limit=500)
        if not title:
            continue
        company = _organization_name(posting.get("hiringOrganization")) or ""
        identifier = _identifier(posting.get("identifier"))
        job_url_raw = posting.get("url") or posting.get("@id") or page_url
        job_url = canonicalize_external_url(urljoin(url, str(job_url_raw))) or page_url
        location = _location_text(posting.get("jobLocation"))
        salary = _salary(posting.get("baseSalary"))
        basis = identifier or posting.get("url") or f"{title}|{company}|{location or ''}"
        canonical_id = compute_canonical_id(str(basis), job_url)
        extra = {
            "company": company,
            "location": location,
            "employment_type": ", ".join(
                str(item) for item in _as_list(posting.get("employmentType"))
            )
            or None,
            "salary_min": salary["salary_min"],
            "salary_max": salary["salary_max"],
            "salary_currency": salary["salary_currency"],
            "salary_unit": salary["salary_unit"],
            "valid_through": posting.get("validThrough"),
            "description": _plain_text(posting.get("description")),
            "listing_url": page_url,
        }
        records.append(
            {
                "canonical_id": canonical_id,
                "source_url": job_url,
                "sku_raw": identifier,
                "title_raw": title,
                "posted_raw": posting.get("datePosted"),
                "price_raw": salary["price_raw"],
                "extra": extra,
            }
        )
    return ParseOutcome(records=records, next_urls=[])
