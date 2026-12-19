"""Pydantic row gate, RapidFuzz dedupe, Pandera table contract, quality gate."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

import polars as pl
import structlog
from pydantic import BaseModel, ValidationError
from rapidfuzz import fuzz
from rapidfuzz.utils import default_process

from scrape_excel_pipeline.core.cleaner import (
    canonicalize_external_url,
    clean_extra_value,
    clean_text,
    parse_date_anchored,
    parse_price_robust,
)
from scrape_excel_pipeline.models import (
    CORE_FIELDS,
    RESERVED_RAW_KEYS,
    CleanRecord,
    require_utc,
)

logger = structlog.get_logger(__name__)

CLEAN_COLUMN_SCHEMA: dict[str, Any] = {
    "canonical_id": pl.Utf8,
    "source_url": pl.Utf8,
    "adapter_name": pl.Utf8,
    "sku": pl.Utf8,
    "title": pl.Utf8,
    "price_amount": pl.Float64,
    "price_currency": pl.Utf8,
    "posted_at_utc": pl.Datetime("us", "UTC"),
    "fetched_at_utc": pl.Datetime("us", "UTC"),
    "price_raw": pl.Utf8,
    "posted_raw": pl.Utf8,
}
QUARANTINE_COLUMNS = ("source_url", "error_reason", "raw_payload")
QUARANTINE_SCHEMA: dict[str, Any] = {
    "source_url": pl.Utf8,
    "error_reason": pl.Utf8,
    "raw_payload": pl.Utf8,
}
BASE_REQUIRED_COLUMNS: tuple[str, ...] = (
    "canonical_id",
    "source_url",
    "title",
    "fetched_at_utc",
)


def _extra_to_cell(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    return value


def _extra_dtype(values: Iterable[Any]) -> Any:
    for value in values:
        if value is None:
            continue
        if isinstance(value, bool):
            return pl.Boolean
        if isinstance(value, int):
            return pl.Int64
        if isinstance(value, float):
            return pl.Float64
        if isinstance(value, datetime):
            return pl.Datetime("us", "UTC")
        return pl.Utf8
    return pl.Utf8


def _extra_keys(raw: dict[str, Any], prepared: dict[str, Any]) -> set[str]:
    keys = {k for k in raw if k not in RESERVED_RAW_KEYS and k not in CORE_FIELDS}
    nested = raw.get("extra")
    if isinstance(nested, dict):
        keys.update(nested.keys())
    return {str(k) for k in keys if k not in CORE_FIELDS and k not in RESERVED_RAW_KEYS}


def prepare_raw_record(
    raw: dict[str, Any],
    *,
    default_currency: str = "INR",
    date_order: str = "DMY",
    adapter_name: str = "",
) -> dict[str, Any]:
    """Turn an adapter's raw record into cleaned core fields + flattened extras."""
    data = dict(raw)
    fetched_raw = data.get("fetched_at_utc")
    fetched_at = require_utc(fetched_raw, "fetched_at_utc")
    if fetched_at is None:
        raise ValueError("fetched_at_utc is required")

    source_raw = data.get("source_url")
    canonical_source = canonicalize_external_url(source_raw)
    if not canonical_source:
        raise ValueError("source_url must be an absolute http(s) URL")

    title = clean_text(data.get("title_raw", data.get("title")))
    sku = clean_text(data.get("sku_raw", data.get("sku")))
    price_raw_display = clean_text(data.get("price_raw"))
    price_raw_for_parse = data.get("price_raw", data.get("price"))
    amount, currency = parse_price_robust(price_raw_for_parse, default_currency)

    posted_raw_display = clean_text(data.get("posted_raw"))
    posted_for_parse = data.get("posted_raw", data.get("posted_at_utc"))
    if isinstance(posted_for_parse, datetime):
        posted = require_utc(posted_for_parse, "posted_at_utc")
    else:
        posted = parse_date_anchored(posted_for_parse, fetched_at, date_order)

    prepared: dict[str, Any] = {
        "source_url": canonical_source,
        "adapter_name": str(data.get("adapter_name") or adapter_name or ""),
        "sku": sku,
        "title": title if title is not None else "",
        "price_amount": amount,
        "price_currency": currency,
        "posted_at_utc": posted,
        "fetched_at_utc": fetched_at,
        "price_raw": price_raw_display,
        "posted_raw": posted_raw_display,
    }
    if data.get("canonical_id"):
        prepared["canonical_id"] = data["canonical_id"]

    extra: dict[str, Any] = {}
    nested = data.get("extra")
    if isinstance(nested, dict):
        for key, value in nested.items():
            if key not in CORE_FIELDS and key not in RESERVED_RAW_KEYS:
                extra[str(key)] = clean_extra_value(value)
    for key, value in data.items():
        if key in RESERVED_RAW_KEYS or key in CORE_FIELDS or key == "extra":
            continue
        extra[str(key)] = clean_extra_value(value)
    for key, value in extra.items():
        prepared[key] = value
    return prepared


def _records_to_clean_df(records: list[dict[str, Any]]) -> pl.DataFrame:
    if not records:
        return pl.DataFrame(schema=CLEAN_COLUMN_SCHEMA)
    core_rows: list[dict[str, Any]] = []
    extra_keys: list[str] = []
    seen_extra: set[str] = set()
    for record in records:
        row = dict(record)
        if row.get("price_amount") is not None:
            row["price_amount"] = float(row["price_amount"])
        core_rows.append(row)
        for key in row:
            if key not in CORE_FIELDS and key not in seen_extra:
                seen_extra.add(key)
                extra_keys.append(key)
    schema: dict[str, Any] = dict(CLEAN_COLUMN_SCHEMA)
    for key in extra_keys:
        schema[key] = _extra_dtype(row.get(key) for row in core_rows)
    normalized: list[dict[str, Any]] = []
    for row in core_rows:
        out: dict[str, Any] = {}
        for key in CLEAN_COLUMN_SCHEMA:
            out[key] = row.get(key)
        for key in extra_keys:
            out[key] = _extra_to_cell(row.get(key))
        normalized.append(out)
    return pl.DataFrame(normalized, schema=schema)


def _format_validation_error(exc: ValidationError) -> str:
    parts: list[str] = []
    for error in exc.errors()[:8]:
        location = ".".join(str(item) for item in error.get("loc", ())) or "record"
        parts.append(f"{location}: {error.get('msg', 'invalid')}")
    return "; ".join(parts) or "validation error"


def ingest_and_quarantine(
    raw_rows: Sequence[dict[str, Any]],
    record_model: type[BaseModel] = CleanRecord,
    *,
    default_currency: str = "INR",
    date_order: str = "DMY",
    adapter_name: str = "",
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Validate raw records via Pydantic; valid rows become Silver, bad rows quarantine."""
    valid_records: list[dict[str, Any]] = []
    bad_rows: list[dict[str, Any]] = []
    for raw in raw_rows:
        source_hint = ""
        try:
            if isinstance(raw, dict):
                source_hint = str(raw.get("source_url") or "")
                prepared = prepare_raw_record(
                    raw,
                    default_currency=default_currency,
                    date_order=date_order,
                    adapter_name=adapter_name,
                )
            else:
                prepared = raw
            model = record_model.model_validate(prepared)
            valid_records.append(model.model_dump())
        except ValidationError as exc:
            bad_rows.append(
                {
                    "source_url": source_hint[:2048] if source_hint else None,
                    "error_reason": _format_validation_error(exc)[:2000],
                    "raw_payload": json.dumps(raw, ensure_ascii=False, default=str)[:100_000],
                }
            )
        except Exception as exc:  # cleaning/URL problems are row-level quarantine events
            bad_rows.append(
                {
                    "source_url": source_hint[:2048] if source_hint else None,
                    "error_reason": f"{type(exc).__name__}: {exc}"[:2000],
                    "raw_payload": json.dumps(raw, ensure_ascii=False, default=str)[:100_000],
                }
            )
    clean_df = _records_to_clean_df(valid_records)
    quarantine_df = (
        pl.DataFrame(bad_rows, schema=QUARANTINE_SCHEMA)
        if bad_rows
        else pl.DataFrame(schema=QUARANTINE_SCHEMA)
    )
    return clean_df, quarantine_df


def _dedupe_exact(df: pl.DataFrame) -> pl.DataFrame:
    indexed = df.with_row_index("_dedupe_order")
    if "fetched_at_utc" in df.columns:
        indexed = indexed.sort(
            ["fetched_at_utc", "_dedupe_order"], descending=[True, True], nulls_last=True
        )
    else:
        indexed = indexed.sort("_dedupe_order", descending=True)
    kept = indexed.unique(subset=["canonical_id"], keep="first", maintain_order=True)
    return kept.drop("_dedupe_order")


def deduplicate_fuzzy(df: pl.DataFrame, threshold: float = 92.0) -> pl.DataFrame:
    """Drop exact duplicate ids and near-duplicate titles using RapidFuzz WRatio."""
    if df.is_empty():
        return df
    if "canonical_id" not in df.columns or "title" not in df.columns:
        return df

    indexed = _dedupe_exact(df).with_row_index("_fuzzy_order")
    records = indexed.select(
        ["_fuzzy_order", "canonical_id", "title"]
        + (["fetched_at_utc"] if "fetched_at_utc" in indexed.columns else [])
    ).to_dicts()
    # Newest records win ties; index tie-breaker keeps ordering deterministic.
    if "fetched_at_utc" in indexed.columns:
        records.sort(
            key=lambda r: (
                r.get("fetched_at_utc") is not None,
                r.get("fetched_at_utc"),
                r["_fuzzy_order"],
            ),
            reverse=True,
        )
    else:
        records.sort(key=lambda r: r["_fuzzy_order"], reverse=True)

    kept_titles_by_block: dict[str, list[tuple[str, Any]]] = {}
    keep_orders: list[int] = []
    dropped: list[dict[str, Any]] = []
    for row in records:
        normalized = default_process(str(row.get("title") or ""))
        block = normalized[:3] if normalized else ""
        candidates = kept_titles_by_block.setdefault(block, [])
        duplicate_of: Any = None
        best_score = 0.0
        for kept_title, kept_id in candidates:
            score = float(fuzz.WRatio(normalized, kept_title))
            if score > best_score:
                best_score = score
            if score >= threshold:
                duplicate_of = kept_id
                break
        if duplicate_of is not None:
            dropped.append(
                {
                    "event": "fuzzy_duplicate_blocked",
                    "canonical_id": row["canonical_id"],
                    "duplicate_of": duplicate_of,
                    "score": round(best_score, 2),
                    "threshold": threshold,
                }
            )
            continue
        if 80.0 <= best_score < threshold:
            logger.info(
                "fuzzy_near_duplicate_kept",
                canonical_id=row["canonical_id"],
                score=round(best_score, 2),
                threshold=threshold,
            )
        candidates.append((normalized, row["canonical_id"]))
        keep_orders.append(int(row["_fuzzy_order"]))
    if dropped:
        logger.info("fuzzy_duplicates_blocked_count", count=len(dropped), sample=dropped[:5])
    kept = indexed.filter(pl.col("_fuzzy_order").is_in(keep_orders))
    return (
        kept.drop("_fuzzy_order", "_dedupe_order")
        if "_dedupe_order" in kept.columns
        else kept.drop("_fuzzy_order")
    )


def _build_pandera_schema() -> Any:
    import pandera.polars as pa

    return pa.DataFrameSchema(
        columns={
            "canonical_id": pa.Column(
                pl.Utf8, nullable=False, unique=True, checks=pa.Check.str_length(min_value=1)
            ),
            "source_url": pa.Column(
                pl.Utf8, nullable=False, checks=pa.Check.str_matches(r"^https?://")
            ),
            "adapter_name": pa.Column(pl.Utf8, nullable=False),
            "sku": pa.Column(pl.Utf8, nullable=True),
            "title": pa.Column(pl.Utf8, nullable=False, checks=pa.Check.str_length(min_value=1)),
            "price_amount": pa.Column(pl.Float64, nullable=True, checks=pa.Check.ge(0.0)),
            "price_currency": pa.Column(
                pl.Utf8, nullable=True, checks=pa.Check.str_matches(r"^[A-Z]{3}$")
            ),
            "posted_at_utc": pa.Column(pl.Datetime("us", "UTC"), nullable=True),
            "fetched_at_utc": pa.Column(pl.Datetime("us", "UTC"), nullable=False),
            "price_raw": pa.Column(pl.Utf8, nullable=True),
            "posted_raw": pa.Column(pl.Utf8, nullable=True),
        },
        strict=False,
        coerce=False,
    )


def _fill_rate(df: pl.DataFrame, column: str) -> float:
    if df.height == 0 or column not in df.columns:
        return 0.0
    non_null = int(df.height - df[column].null_count())
    return non_null / df.height


def validate_silver_contract(
    df: pl.DataFrame,
    required_columns: Sequence[str] | None = None,
    min_fill_rate: float = 0.99,
) -> pl.DataFrame:
    """Validate the Silver table with a lazy Pandera contract; raise on violation."""
    if df.height == 0:
        raise ValueError("Silver contract failed: DataFrame is empty")
    schema = _build_pandera_schema()
    try:
        validated = schema.validate(df, lazy=True)
    except Exception as exc:
        raise ValueError(f"Silver contract failed: {exc}") from exc

    required = list(BASE_REQUIRED_COLUMNS)
    if required_columns:
        for column in required_columns:
            if column not in required:
                required.append(column)
    for column in required:
        if column not in validated.columns:
            raise ValueError(f"Silver contract failed: missing required column {column!r}")
        rate = _fill_rate(validated, column)
        if rate < min_fill_rate:
            raise ValueError(
                f"Silver contract failed: fill rate for {column!r} is {rate:.2%} "
                f"(minimum {min_fill_rate:.2%})"
            )
    return validated


def evaluate_quality_gate(
    current_count: int,
    baseline_median: float | None,
    *,
    max_drop_pct: float = 0.25,
    min_rows: int = 1,
) -> tuple[bool, str]:
    """Recall gate: pass unless empty or valid rows drop > max_drop_pct vs baseline."""
    if current_count < max(min_rows, 1):
        return (
            False,
            f"Quality gate failed: {current_count} clean rows (minimum {max(min_rows, 1)})",
        )
    if baseline_median is None or baseline_median <= 0:
        return True, "Quality gate passed: no 7-day baseline yet"
    drop = (baseline_median - current_count) / baseline_median
    if drop > max_drop_pct:
        return (
            False,
            f"Quality gate failed: {current_count} rows is a {drop:.1%} drop vs 7-day median "
            f"{baseline_median:g} (max allowed {max_drop_pct:.0%})",
        )
    return (
        True,
        f"Quality gate passed: {current_count} rows vs baseline {baseline_median:g} "
        f"({drop:+.1%} drop)",
    )


def column_fill_rates(df: pl.DataFrame) -> dict[str, float]:
    """Non-null ratio per column for the Quality_Report sheet."""
    return {column: _fill_rate(df, column) for column in df.columns}


def top_null_counts(df: pl.DataFrame) -> dict[str, int]:
    """Null count per column."""
    return {column: int(df[column].null_count()) for column in df.columns}


def extra_columns(df: pl.DataFrame) -> list[str]:
    return [column for column in df.columns if column not in CORE_FIELDS]


def most_common_currency(values: Iterable[str | None]) -> str:
    counts = Counter(value for value in values if value)
    return counts.most_common(1)[0][0] if counts else ""


def decimal_or_none(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    return Decimal(str(value))
