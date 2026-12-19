"""Row gate, enrichment, fuzzy dedupe, Pandera contract, and recall gate tests."""

from __future__ import annotations

import json
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from scrape_excel_pipeline.core.validator import (
    CLEAN_COLUMN_SCHEMA,
    column_fill_rates,
    decimal_or_none,
    deduplicate_fuzzy,
    evaluate_quality_gate,
    extra_columns,
    ingest_and_quarantine,
    most_common_currency,
    top_null_counts,
    validate_silver_contract,
)
from scrape_excel_pipeline.templates_engine import load_template
from tests.conftest import FIXED_NOW


def _raw(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "source_url": "https://example.com/p/1?utm_source=news",
        "fetched_at_utc": FIXED_NOW,
        "title_raw": "  Widget &amp; Co  ",
        "price_raw": "\u20b91,23,456.50",
        "posted_raw": "2 days ago",
        "sku_raw": " SKU-1 ",
        "extra": {"category": "  Tools ", "rating": "4.5", "meta": {"a": "n/a"}},
    }
    base.update(overrides)
    return base


def test_ingest_cleans_and_preserves_extras() -> None:
    clean_df, quarantine_df = ingest_and_quarantine(
        [_raw()], default_currency="INR", date_order="DMY", adapter_name="demo"
    )
    assert clean_df.height == 1
    assert quarantine_df.height == 0
    row = clean_df.to_dicts()[0]
    assert row["title"] == "Widget & Co"
    assert row["sku"] == "SKU-1"
    assert row["source_url"] == "https://example.com/p/1"
    assert row["adapter_name"] == "demo"
    assert row["price_amount"] == pytest.approx(123456.5)
    assert row["price_currency"] == "INR"
    assert row["price_raw"] == "\u20b91,23,456.50"
    assert row["posted_at_utc"] == FIXED_NOW - timedelta(days=2)
    assert row["fetched_at_utc"] == FIXED_NOW
    assert row["posted_raw"] == "2 days ago"
    assert row["category"] == "Tools"
    assert row["rating"] == "4.5"
    assert row["meta"] == '{"a": null}'
    assert row["canonical_id"] and len(row["canonical_id"]) >= 16


def test_row_gate_quarantines_bad_rows_with_reasons_and_payloads(project_root: Path) -> None:
    ecommerce = load_template(project_root / "templates", "ecommerce")
    good = _raw(price_raw="19.99")  # no currency cue -> default GBP
    bad_no_title = _raw(title_raw="n/a", price_raw="$10")
    bad_no_price = _raw(sku_raw="SKU-NOPRICE", price_raw="call for price", extra={"category": "x"})
    bad_url = _raw(source_url="ftp://example.com/file")
    bad_fetched = _raw(fetched_at_utc=None)

    clean_df, quarantine_df = ingest_and_quarantine(
        [good, bad_no_title, bad_no_price, bad_url, bad_fetched],
        record_model=ecommerce.record_model,
        default_currency="GBP",
    )
    assert clean_df.height == 1
    assert clean_df["title"].to_list() == ["Widget & Co"]
    assert clean_df["price_currency"].to_list() == ["GBP"]  # fallback default
    assert quarantine_df.height == 4

    rows = quarantine_df.to_dicts()
    reasons = [row["error_reason"] for row in rows]
    assert any("title" in reason for reason in reasons)
    assert any("price_amount" in reason or "price_currency" in reason for reason in reasons)
    assert any("source_url" in reason for reason in reasons)
    assert any("fetched_at_utc" in reason for reason in reasons)
    payloads = [json.loads(row["raw_payload"]) for row in rows]
    assert any(payload.get("sku_raw") == "SKU-NOPRICE" for payload in payloads)
    assert all(row["source_url"] for row in rows)


def test_price_raw_none_and_missing_price_are_allowed_on_base_model() -> None:
    clean_df, quarantine_df = ingest_and_quarantine(
        [_raw(price_raw=None, extra={})],
        default_currency="INR",
    )
    assert clean_df.height == 1
    assert quarantine_df.height == 0
    row = clean_df.to_dicts()[0]
    assert row["price_amount"] is None
    assert row["price_currency"] is None
    assert row["price_raw"] is None


def test_dedupe_exact_ids_keeps_newest() -> None:
    older = _raw(fetched_at_utc=FIXED_NOW - timedelta(hours=1), price_raw="$10")
    newer = _raw(fetched_at_utc=FIXED_NOW, price_raw="$12")
    older["canonical_id"] = "same-id"
    newer["canonical_id"] = "same-id"
    clean_df, _ = ingest_and_quarantine([newer, older])
    assert clean_df.height == 2

    deduped = deduplicate_fuzzy(clean_df)
    assert deduped.height == 1
    assert deduped["canonical_id"].to_list() == ["same-id"]
    assert deduped["price_amount"].to_list() == [pytest.approx(12.0)]


def test_dedupe_fuzzy_title_blocks_near_duplicates_and_keeps_unique() -> None:
    older = _raw(
        fetched_at_utc=FIXED_NOW - timedelta(hours=1),
        title_raw="The Great Gatsby",
        sku_raw="A",
        price_raw="10",
    )
    newer = _raw(
        fetched_at_utc=FIXED_NOW,
        title_raw="the great gatsby!!",
        sku_raw="B",
        price_raw="11",
    )
    unique = _raw(title_raw="The Great Divorce", sku_raw="C", price_raw="12")
    clean_df, _ = ingest_and_quarantine([unique, older, newer])
    assert clean_df.height == 3

    deduped = deduplicate_fuzzy(clean_df, threshold=92.0)
    assert deduped.height == 2
    titles = set(deduped["title"].to_list())
    assert "The Great Divorce" in titles
    # Newest duplicate wins.
    winner = deduped.filter(pl.col("sku") == "B")
    assert winner.height == 1

    looser = deduplicate_fuzzy(clean_df, threshold=101.0)
    assert looser.height == 3


def test_dedupe_edge_cases() -> None:
    empty = pl.DataFrame(schema=CLEAN_COLUMN_SCHEMA)
    assert deduplicate_fuzzy(empty).height == 0
    plain = pl.DataFrame({"x": [1, 2]})
    assert deduplicate_fuzzy(plain).equals(plain)


def _valid_df() -> pl.DataFrame:
    clean_df, _ = ingest_and_quarantine(
        [
            _raw(sku_raw="A", price_raw="$10"),
            _raw(sku_raw="B", price_raw="$20", title_raw="Second Item"),
        ]
    )
    return clean_df


def test_validate_silver_contract_passes_valid_frame() -> None:
    df = _valid_df()
    validated = validate_silver_contract(df)
    assert validated.height == 2
    # Custom required extra column passed at min_fill_rate 1.0 works when filled.
    validated_extra = validate_silver_contract(
        df, required_columns=["category", "sku"], min_fill_rate=1.0
    )
    assert validated_extra.height == 2


def test_validate_silver_contract_rejects_empty_and_bad_frames() -> None:
    with pytest.raises(ValueError, match="empty"):
        validate_silver_contract(pl.DataFrame(schema=CLEAN_COLUMN_SCHEMA))

    df = _valid_df()
    with pytest.raises(ValueError, match="Silver contract failed"):
        validate_silver_contract(pl.concat([df, df]))  # duplicate canonical_id

    bad_currency = df.with_columns(pl.lit("usd").alias("price_currency"))
    with pytest.raises(ValueError, match="Silver contract failed"):
        validate_silver_contract(bad_currency)

    negative_price = df.with_columns(pl.lit(-1.0).alias("price_amount"))
    with pytest.raises(ValueError, match="Silver contract failed"):
        validate_silver_contract(negative_price)

    with pytest.raises(ValueError, match="Silver contract failed"):
        validate_silver_contract(df.drop("sku"))
    with pytest.raises(ValueError, match="missing required column"):
        validate_silver_contract(df.drop("category"), required_columns=["category"])


def test_validate_silver_contract_enforces_fill_rate() -> None:
    df = _valid_df().with_columns(
        pl.when(pl.col("sku") == "A")
        .then(pl.lit(None, dtype=pl.Utf8))
        .otherwise(pl.col("sku"))
        .alias("sku")
    )
    with pytest.raises(ValueError, match="fill rate"):
        validate_silver_contract(df, required_columns=["sku"], min_fill_rate=0.99)
    assert validate_silver_contract(df, required_columns=["sku"], min_fill_rate=0.5).height == 2


def test_evaluate_quality_gate() -> None:
    assert evaluate_quality_gate(0, None) == (
        False,
        "Quality gate failed: 0 clean rows (minimum 1)",
    )
    assert evaluate_quality_gate(3, None, min_rows=5)[0] is False
    ok, reason = evaluate_quality_gate(10, None)
    assert ok is True and "no 7-day baseline" in reason

    assert evaluate_quality_gate(75, 100.0, max_drop_pct=0.25)[0] is True  # exactly 25%
    assert evaluate_quality_gate(74, 100.0, max_drop_pct=0.25)[0] is False  # 26%
    assert evaluate_quality_gate(100, 100.0)[0] is True
    assert evaluate_quality_gate(150, 100.0)[0] is True
    assert evaluate_quality_gate(5, 10.0)[0] is False
    assert evaluate_quality_gate(10, 0.0)[0] is True


def test_quality_helpers() -> None:
    df = _valid_df()
    rates = column_fill_rates(df)
    assert rates["title"] == 1.0
    assert "posted_at_utc" in rates
    assert top_null_counts(df)["sku"] == 0
    extras = extra_columns(df)
    assert "category" in extras and "canonical_id" not in extras
    assert most_common_currency(["INR", "USD", "INR", None]) == "INR"
    assert most_common_currency([None, ""]) == ""
    assert decimal_or_none("12.50") == Decimal("12.50")
    assert decimal_or_none("") is None
    assert decimal_or_none(None) is None
