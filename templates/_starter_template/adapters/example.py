"""Starter adapter skeleton for template __TEMPLATE_NAME__.

Rules for adapters:
- Pure function: no network calls, no filesystem writes, no global mutable state.
- Return raw dicts (title_raw, price_raw, posted_raw, sku_raw, extra={...}) inside
  ParseOutcome; the shared runner/validator cleans and validates them.
- Resolve relative links with urljoin(url, href) and canonicalize_external_url.
- Check structured data first (JSON-LD, __NEXT_DATA__, other <script> JSON); fall
  back to HTML selectors only when the page has none.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from scrape_excel_pipeline.core.structured_data import (
    extract_json_ld,
    find_json_ld_by_type,
)
from scrape_excel_pipeline.models import ParseOutcome


def parse(
    body: str,
    url: str,
    fetched_at_utc: datetime,
    content_type: str = "",
) -> ParseOutcome:
    """Extract listing records and next-page URLs from one fetched page."""
    _ = (fetched_at_utc, content_type)
    records: list[dict[str, Any]] = []

    # 1. Structured data first: schema.org JSON-LD (change the type for your site).
    for item in find_json_ld_by_type(extract_json_ld(body), "Product"):
        offers = item.get("offers")
        offer = offers[0] if isinstance(offers, list) and offers else offers
        price = offer.get("price") if isinstance(offer, dict) else None
        records.append(
            {
                "title_raw": item.get("name"),
                "price_raw": str(price) if price is not None else None,
                "sku_raw": item.get("sku"),
                "source_url": item.get("url") or url,
                "extra": {},
            }
        )
    if records:
        return ParseOutcome(records=records, next_urls=[])

    # 2. Next.js / SPA state (from ...core.structured_data import extract_next_data):
    #   data = extract_next_data(body)
    #   items = data["props"]["pageProps"]["items"] if data else []
    # Other script state: extract_script_json(body, xpath="//script[@type='application/json']")

    # 3. HTML fallback using lxml XPath via the shared helper:
    #   from scrape_excel_pipeline.core.html_doc import parse_html_document
    #   doc = parse_html_document(body)
    #   for card in doc.xpath("//article[contains(@class, 'product')]"):
    #       records.append({"title_raw": ..., "price_raw": ..., "source_url": url, "extra": {}})
    return ParseOutcome(records=records, next_urls=[])
