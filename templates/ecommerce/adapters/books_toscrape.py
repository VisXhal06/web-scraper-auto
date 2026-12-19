"""Pure adapter for books.toscrape.com product listing pages."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import PurePosixPath
from urllib.parse import urljoin, urlsplit

from scrape_excel_pipeline.core.cleaner import canonicalize_external_url
from scrape_excel_pipeline.core.html_doc import parse_html_document
from scrape_excel_pipeline.models import ParseOutcome, compute_canonical_id

_PRODUCT_XPATH = "//article[contains(concat(' ', normalize-space(@class), ' '), ' product_pod ')]"
_RATING_RE = re.compile(r"\b(One|Two|Three|Four|Five)\b")


def _text(node: object, xpath: str) -> str | None:
    matches = node.xpath(xpath)  # type: ignore[attr-defined]
    if not matches:
        return None
    value = matches[0].text_content().strip()
    return value or None


def _sku_from_url(product_url: str, fallback: str) -> str:
    path = PurePosixPath(urlsplit(product_url).path)
    parts = [part for part in path.parts if part not in ("/", "")]
    if not parts:
        return fallback
    if parts[-1].lower() in {"index.html", "index.htm"} and len(parts) >= 2:
        return parts[-2]
    return path.stem or fallback


def parse(
    body: str,
    url: str,
    fetched_at_utc: datetime,  # noqa: ARG001 - required adapter signature
    content_type: str = "",  # noqa: ARG001
) -> ParseOutcome:
    """Extract product cards and the next-page link from one listing page."""
    if not body or not body.strip():
        return ParseOutcome()
    doc = parse_html_document(body)
    page_url = canonicalize_external_url(url) or url
    records: list[dict[str, object]] = []

    for article in doc.xpath(_PRODUCT_XPATH):
        links = article.xpath(".//h3//a[@href]")
        if not links:
            continue
        link = links[0]
        title = (link.get("title") or link.text_content() or "").strip()
        if not title:
            continue
        href = link.get("href") or ""
        product_url = canonicalize_external_url(urljoin(url, href)) or page_url
        sku = _sku_from_url(product_url, title)
        price_raw = _text(article, ".//p[contains(@class, 'price_color')]")
        availability = _text(article, ".//p[contains(@class, 'availability')]")
        rating_class = article.xpath(
            ".//p[contains(concat(' ', normalize-space(@class), ' '), ' star-rating ')]/@class"
        )
        rating = None
        if rating_class:
            match = _RATING_RE.search(str(rating_class[0]))
            if match:
                rating = match.group(1)
        posted_raw = _text(
            article,
            ".//*[contains(concat(' ', normalize-space(@class), ' '), ' posted-date ')]",
        )
        extra: dict[str, object] = {
            "category": "books",
            "availability": availability,
            "rating": rating,
            "listing_url": page_url,
        }
        records.append(
            {
                "canonical_id": compute_canonical_id(sku, product_url),
                "source_url": product_url,
                "sku_raw": sku,
                "title_raw": title,
                "price_raw": price_raw,
                "posted_raw": posted_raw,
                "extra": extra,
            }
        )

    next_urls: list[str] = []
    for href in doc.xpath(
        "//li[contains(concat(' ', normalize-space(@class), ' '), ' next ')]//a/@href"
    ):
        nxt = canonicalize_external_url(urljoin(url, str(href)))
        if nxt and nxt not in next_urls:
            next_urls.append(nxt)
    return ParseOutcome(records=records, next_urls=next_urls)
