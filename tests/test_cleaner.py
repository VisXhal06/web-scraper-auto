"""Deterministic text, price, date, phone, and URL cleaning tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from scrape_excel_pipeline.core.cleaner import (
    NULL_SENTINELS,
    canonicalize_external_url,
    clean_extra_value,
    clean_text,
    normalize_phone,
    parse_date_anchored,
    parse_price_robust,
)


def test_clean_text_mojibake_ligature_entities_and_normalization() -> None:
    assert clean_text("caf\u00c3\u00a9") == "caf\u00e9"
    assert clean_text("\ufb01le") == "file"
    assert clean_text("Tom &amp; Jerry &quot;Show&quot;") == 'Tom & Jerry "Show"'
    assert clean_text("\uff21\uff22\uff23 123") == "ABC 123"
    assert clean_text("  multiple \t\n spaces  ") == "multiple spaces"
    assert (
        clean_text("BOM\ufeff and \u200bzero\u200cwidth\u200e\u200f\u2060") == "BOM and zerowidth"
    )
    assert clean_text(None) is None
    assert clean_text(123) == "123"
    assert clean_text("   ") is None


def test_clean_text_strips_xml_illegal_bytes_but_keeps_zwj() -> None:
    assert clean_text("a\x00b\x07c\x1fd") == "abcd"
    assert clean_text("family \U0001f468\u200d\U0001f469\u200d\U0001f467") == (
        "family \U0001f468\u200d\U0001f469\u200d\U0001f467"
    )
    assert "\u200d" in (clean_text("a\u200db") or "")


@pytest.mark.parametrize("sentinel", sorted(NULL_SENTINELS))
def test_null_sentinels_become_none(sentinel: str) -> None:
    assert clean_text(sentinel) is None
    assert clean_text(f"  {sentinel.upper()}  ") is None


def test_clean_extra_value_recursive() -> None:
    cleaned = clean_extra_value(
        {
            " title ": "  A &amp; B ",
            "nested": {"x": "n/a", "n": float("nan"), "inf": float("inf"), "ok": 3},
            "items": ["\ufeffone", None, "none", float("-inf")],
            "flag": False,
            "count": 4,
        }
    )
    assert cleaned == {
        "title": "A & B",
        "nested": {"x": None, "n": None, "inf": None, "ok": 3},
        "items": ["one", None, None, None],
        "flag": False,
        "count": 4,
    }


@pytest.mark.parametrize(
    ("raw", "amount", "currency"),
    [
        ("\u20b912,34,567.50", Decimal("1234567.50"), "INR"),
        ("\u20b91.45 Cr", Decimal("14500000"), "INR"),
        ("45.5 Lakh", Decimal("4550000"), "INR"),
        ("Rs. 3.2 L", Decimal("320000"), "INR"),
        ("Rs 1.5 crore", Decimal("15000000"), "INR"),
        ("$19.99", Decimal("19.99"), "USD"),
        ("$1,299.99", Decimal("1299.99"), "USD"),
        ("\u00a351.77", Decimal("51.77"), "GBP"),
        ("\u20ac49", Decimal("49"), "EUR"),
        ("US$ 25.00", Decimal("25.00"), "USD"),
        ("INR 2,50,000", Decimal("250000"), "INR"),
        ("1,45,000", Decimal("145000"), "INR"),
        ("INR 2.5 Lakh", Decimal("250000"), "INR"),
        ("\u20b90", Decimal("0"), "INR"),
    ],
)
def test_parse_price_robust(raw: str, amount: Decimal, currency: str) -> None:
    parsed_amount, parsed_currency = parse_price_robust(raw)
    assert parsed_amount == amount
    assert parsed_currency == currency


@pytest.mark.parametrize(
    "raw",
    [
        "2 L",
        "2 l milk",
        "500 ml",
        "12.5k",
        "100 g",
        "Free",
        "Price on request",
        "n/a",
        "",
        None,
        "-$5.00",
        "\u20b9-5",
        "-\u20b95",
        "call for price",
    ],
)
def test_parse_price_rejects_non_prices(raw: object) -> None:
    assert parse_price_robust(raw) == (None, None)


def test_parse_price_default_currency_override() -> None:
    assert parse_price_robust("19.99", default_currency="usd") == (Decimal("19.99"), "USD")
    # Unknown cue falls back to default.
    assert parse_price_robust("19.99", default_currency="GBP") == (Decimal("19.99"), "GBP")


def test_parse_date_anchored_uses_fetched_at() -> None:
    fetched = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    parsed = parse_date_anchored("2 days ago", fetched)
    assert parsed == datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
    assert parsed is not None and parsed.tzinfo is UTC
    # Replaying an old capture stays anchored to that capture time, never "now".
    old_fetched = datetime(2024, 1, 10, 8, 0, tzinfo=UTC)
    assert parse_date_anchored("yesterday", old_fetched) == datetime(2024, 1, 9, 8, 0, tzinfo=UTC)
    assert parse_date_anchored("3 hours ago", fetched) == datetime(2026, 12, 18, 9, 0, tzinfo=UTC)


def test_parse_date_anchored_absolute_and_date_order() -> None:
    fetched = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    assert parse_date_anchored("24th Jun 2016", fetched) == datetime(2016, 6, 24, 0, 0, tzinfo=UTC)
    assert parse_date_anchored("03/04/2026", fetched, "DMY") == datetime(
        2026, 4, 3, 0, 0, tzinfo=UTC
    )
    assert parse_date_anchored("03/04/2026", fetched, "MDY") == datetime(
        2026, 3, 4, 0, 0, tzinfo=UTC
    )
    assert parse_date_anchored("2026-12-10", fetched) == datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    assert parse_date_anchored("not a date", fetched) is None
    assert parse_date_anchored(None, fetched) is None


def test_parse_date_ancor_accepts_aware_datetime_and_naive_fetched() -> None:
    aware = datetime(2026, 1, 1, 5, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    naive_fetched = datetime(2026, 12, 18, 12, 0, tzinfo=UTC).replace(tzinfo=None)
    parsed = parse_date_anchored(aware, naive_fetched)
    assert parsed == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)


def test_normalize_phone_e164() -> None:
    assert normalize_phone("+91 98765 43210") == "+919876543210"
    assert normalize_phone("98765 43210") == "+919876543210"
    assert normalize_phone("(415) 555-2671", "US") == "+14155552671"
    assert normalize_phone("not available") is None
    assert normalize_phone("12345") is None
    assert normalize_phone(None) is None


def test_canonicalize_external_url_strips_tracking_and_normalizes() -> None:
    raw = "HTTPS://Example.COM:443/products/Item/?utm_source=news&b=2&a=1&gclid=xyz&fbclid=q#frag"
    assert canonicalize_external_url(raw) == "https://example.com/products/Item/?a=1&b=2"
    assert canonicalize_external_url("http://example.com") == "http://example.com/"
    assert canonicalize_external_url("http://example.com:8080/x") == "http://example.com:8080/x"
    assert canonicalize_external_url("ftp://example.com/x") == ""
    assert canonicalize_external_url("javascript:alert(1)") == ""
    assert canonicalize_external_url("/relative/path") == ""
    assert canonicalize_external_url(None) == ""
    assert canonicalize_external_url("https://example.com/\ufeffpath\u200b") == (
        "https://example.com/path"
    )
