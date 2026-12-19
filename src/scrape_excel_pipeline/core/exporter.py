"""Gold exports: formula-safe XLSX, CSV/TSV/Parquet/JSON/JSONL/ODS, converter."""

from __future__ import annotations

import contextlib
import io
import json
import math
import os
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import xlsxwriter

from scrape_excel_pipeline.core.cleaner import XML_ILLEGAL_RE
from scrape_excel_pipeline.core.validator import CLEAN_COLUMN_SCHEMA, column_fill_rates
from scrape_excel_pipeline.models import utcnow

EXCEL_MAX_CELL_CHARS = 32_767
EXCEL_MAX_NEWLINES = 253
DANGEROUS_START_CHARS = frozenset("=+-@\t\r\n＝＋－＠")
DDE_OR_FORMULA_RE = re.compile(
    r"(?:\bcmd(?:\.exe)?\b|\bpowershell(?:\.exe)?\b|\bmsexcel\b|\bdde(?:exec|auto)?\b"
    r"|\|\s*['\"]?\s*/[A-Za-z]|\b(?:WEBSERVICE|HYPERLINK)\s*\()",
    re.IGNORECASE,
)
LEADING_IGNORED_CHARS = " \u00a0\u3000\t\r\n"
SUPPORTED_FORMATS: tuple[str, ...] = (
    "xlsx",
    "csv",
    "tsv",
    "parquet",
    "json",
    "jsonl",
    "ods",
)
SUPPORTED_INPUT_SUFFIXES: frozenset[str] = frozenset(
    {".xlsx", ".xls", ".xlsb", ".ods", ".csv", ".tsv", ".parquet", ".json", ".jsonl"}
)

CORE_OUTPUT_SCHEMA: dict[str, Any] = dict(CLEAN_COLUMN_SCHEMA)
METADATA_OUTPUT_SCHEMA: dict[str, Any] = {
    "change_status": pl.Utf8,
    "first_seen_at_utc": pl.Datetime("us", "UTC"),
    "last_seen_at_utc": pl.Datetime("us", "UTC"),
    "miss_count": pl.Int64,
    "is_active": pl.Boolean,
}
CHANGE_LOG_SCHEMA: dict[str, Any] = {
    "canonical_id": pl.Utf8,
    "title": pl.Utf8,
    "change_type": pl.Utf8,
    "field_name": pl.Utf8,
    "old_value": pl.Utf8,
    "new_value": pl.Utf8,
    "detected_at_utc": pl.Datetime("us", "UTC"),
}
QUARANTINE_OUTPUT_SCHEMA: dict[str, Any] = {
    "source_url": pl.Utf8,
    "error_reason": pl.Utf8,
    "raw_payload": pl.Utf8,
    "logged_at_utc": pl.Datetime("us", "UTC"),
}
SUMMARY_COLUMNS = ("kpi", "value", "notes")
QUALITY_COLUMNS = ("metric", "column", "value")


def sanitize_excel_string(value: Any) -> str | None:
    """Neutralize formula/DDE injection, strip illegal XML bytes, and cap Excel limits."""
    if value is None:
        return None
    text = value if isinstance(value, str) else str(value)
    if not text:
        return None
    text = XML_ILLEGAL_RE.sub("", text)
    if not text:
        return None
    stripped = text.lstrip(LEADING_IGNORED_CHARS)
    already_prefixed = stripped.startswith("'")
    first = stripped[:1]
    needs_prefix = first in DANGEROUS_START_CHARS if first else False
    if not needs_prefix and not already_prefixed and DDE_OR_FORMULA_RE.search(text):
        needs_prefix = True
    if needs_prefix:
        text = "'" + text

    newline_count = text.count("\n")
    if newline_count > EXCEL_MAX_NEWLINES:
        parts = text.split("\n")
        text = (
            "\n".join(parts[: EXCEL_MAX_NEWLINES + 1])
            + " "
            + " ".join(parts[EXCEL_MAX_NEWLINES + 1 :])
        )
    if len(text) > EXCEL_MAX_CELL_CHARS:
        text = text[:EXCEL_MAX_CELL_CHARS]
    return text


def _sanitize_dataframe_strings(df: pl.DataFrame) -> pl.DataFrame:
    expressions: list[pl.Expr] = []
    for name, dtype in zip(df.columns, df.dtypes, strict=True):
        if dtype == pl.Utf8 or dtype == pl.String:
            expressions.append(
                pl.col(name)
                .map_elements(sanitize_excel_string, return_dtype=pl.Utf8, skip_nulls=True)
                .alias(name)
            )
    return df.with_columns(expressions) if expressions else df


def _complex_to_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, pl.Series):
        value = value.to_list()
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def prepare_for_excel(df: pl.DataFrame) -> pl.DataFrame:
    """Sanitize all strings, strip UTC tzinfo from datetimes, and stringify complex cells."""
    if df.width == 0:
        return df
    out = _sanitize_dataframe_strings(df)
    expressions: list[pl.Expr] = []
    for name, dtype in zip(out.columns, out.dtypes, strict=True):
        if isinstance(dtype, pl.Datetime):
            if dtype.time_zone is not None:
                expressions.append(
                    pl.col(name).dt.convert_time_zone("UTC").dt.replace_time_zone(None).alias(name)
                )
        elif isinstance(dtype, pl.Decimal):
            expressions.append(pl.col(name).cast(pl.Float64).alias(name))
        elif dtype == pl.Null or isinstance(
            dtype, (pl.List, pl.Struct, pl.Array, pl.Object, pl.Binary)
        ):
            expressions.append(
                pl.col(name)
                .map_elements(_complex_to_text, return_dtype=pl.Utf8, skip_nulls=True)
                .alias(name)
            )
    return out.with_columns(expressions) if expressions else out


def _normalize_columns(df: pl.DataFrame) -> pl.DataFrame:
    seen: dict[str, int] = {}
    new_names: list[str] = []
    for index, name in enumerate(df.columns):
        cleaned = sanitize_excel_string(name) or f"column_{index + 1}"
        cleaned = cleaned.lstrip("'").strip() or f"column_{index + 1}"
        base = cleaned
        count = seen.get(base, 0) + 1
        seen[base] = count
        if count > 1:
            cleaned = f"{base}_{count}"
        new_names.append(cleaned)
    if new_names == list(df.columns):
        return df
    return df.rename(dict(zip(df.columns, new_names, strict=True)))


def _atomic_write_bytes(path: Path, data: bytes) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        with tmp.open("wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise
    return path


def _is_text_column(name: str) -> bool:
    lowered = str(name).casefold()
    if lowered in {
        "canonical_id",
        "sku",
        "id",
        "phone",
        "telephone",
        "mobile",
        "whatsapp",
        "source_url",
        "contact_value",
    }:
        return True
    return lowered.endswith(("_id", "_sku", "_phone")) or lowered.startswith(
        ("phone_", "sku_", "whatsapp_")
    )


def _empty_frame(schema: dict[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


def _frame_from_records(records: Sequence[dict[str, Any]], schema: dict[str, Any]) -> pl.DataFrame:
    if not records:
        return _empty_frame(schema)
    normalized = [{key: record.get(key) for key in schema} for record in records]
    return pl.DataFrame(normalized, schema=schema)


def _as_float(value: Any) -> float:
    return float(value) if value is not None else 0.0


def _row_dtype(values: list[Any]) -> Any:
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


def _extra_cell(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, Decimal):
        return float(value)
    return value


def flatten_clean_items(rows: Sequence[dict[str, Any]]) -> pl.DataFrame:
    """Flatten Silver DB rows (core + extra_attributes JSON) into a clean Gold frame."""
    core_keys = set(CORE_OUTPUT_SCHEMA)
    meta_keys = set(METADATA_OUTPUT_SCHEMA)
    extra_keys: list[str] = []
    seen: set[str] = set()
    for row in rows:
        extra = row.get("extra_attributes") or {}
        if isinstance(extra, str):
            try:
                extra = json.loads(extra)
            except json.JSONDecodeError:
                extra = {}
        if not isinstance(extra, dict):
            continue
        for key in extra:
            if key not in core_keys and key not in meta_keys and key not in seen:
                seen.add(key)
                extra_keys.append(key)

    schema: dict[str, Any] = dict(CORE_OUTPUT_SCHEMA)
    for key in extra_keys:
        values = []
        for row in rows:
            extra = row.get("extra_attributes") or {}
            if isinstance(extra, str):
                try:
                    extra = json.loads(extra)
                except json.JSONDecodeError:
                    extra = {}
            if isinstance(extra, dict):
                values.append(_extra_cell(extra.get(key)))
        schema[key] = _row_dtype(values)
    schema.update(METADATA_OUTPUT_SCHEMA)

    normalized: list[dict[str, Any]] = []
    for row in rows:
        price = row.get("price_amount")
        if price is not None:
            price = float(price) if isinstance(price, Decimal) else float(price)
        out: dict[str, Any] = {
            "canonical_id": row.get("canonical_id"),
            "source_url": row.get("source_url"),
            "adapter_name": row.get("adapter_name"),
            "sku": row.get("sku"),
            "title": row.get("title"),
            "price_amount": price,
            "price_currency": row.get("price_currency"),
            "posted_at_utc": row.get("posted_at_utc"),
            "fetched_at_utc": row.get("fetched_at_utc"),
            "price_raw": row.get("price_raw"),
            "posted_raw": row.get("posted_raw"),
        }
        extra = row.get("extra_attributes") or {}
        if isinstance(extra, str):
            try:
                extra = json.loads(extra)
            except json.JSONDecodeError:
                extra = {}
        for key in extra_keys:
            out[key] = _extra_cell(extra.get(key)) if isinstance(extra, dict) else None
        out.update(
            {
                "change_status": row.get("change_status"),
                "first_seen_at_utc": row.get("first_seen_at_utc"),
                "last_seen_at_utc": row.get("last_seen_at_utc"),
                "miss_count": row.get("miss_count"),
                "is_active": row.get("is_active"),
            }
        )
        normalized.append(out)
    if not normalized:
        return _empty_frame(schema)
    return pl.DataFrame(normalized, schema=schema)


def build_quality_profile(df: pl.DataFrame) -> pl.DataFrame:
    """Tidy quality metrics: row/column counts, duplicates, fill rates, nulls, price stats."""
    rows: list[tuple[str, str, str]] = [
        ("row_count", "", str(df.height)),
        ("column_count", "", str(df.width)),
    ]
    if df.width == 0:
        return pl.DataFrame(rows, schema=list(QUALITY_COLUMNS), orient="row")
    if "canonical_id" in df.columns:
        unique_ids = int(df["canonical_id"].drop_nulls().n_unique())
        duplicates = int(df.height - unique_ids)
        rows.append(("duplicate_canonical_ids", "canonical_id", str(duplicates)))
    if "title" in df.columns:
        unique_titles = int(df["title"].drop_nulls().n_unique())
        rows.append(("duplicate_titles", "title", str(int(df.height - unique_titles))))
    fill_rates = column_fill_rates(df)
    for column in df.columns:
        rows.append(("fill_rate", column, f"{fill_rates.get(column, 0.0):.2%}"))
        rows.append(("null_count", column, str(int(df[column].null_count()))))
    if "price_amount" in df.columns:
        prices = df["price_amount"].cast(pl.Float64, strict=False).drop_nulls()
        if prices.len() > 0:
            rows.append(("price_min", "price_amount", f"{_as_float(prices.min()):.2f}"))
            rows.append(("price_max", "price_amount", f"{_as_float(prices.max()):.2f}"))
            rows.append(("price_mean", "price_amount", f"{_as_float(prices.mean()):.2f}"))
    return pl.DataFrame(rows, schema=list(QUALITY_COLUMNS), orient="row")


def build_summary_kpis(run_counts: dict[str, Any], clean_df: pl.DataFrame) -> pl.DataFrame:
    """Single-run KPI sheet content (kpi, value, notes)."""
    counts = dict(run_counts)
    rows: list[tuple[str, str, str]] = []

    def add(kpi: str, value: Any, notes: str = "") -> None:
        rows.append((kpi, "" if value is None else str(value), notes))

    add("run_id", counts.get("run_id", ""))
    add("template", counts.get("template", counts.get("template_name", "")))
    add("gate_status", counts.get("gate_status", ""))
    add("gate_reason", counts.get("gate_reason", ""))
    add("urls_fetched", counts.get("urls_fetched", 0), "HTTP pages fetched this run")
    add("urls_failed", counts.get("urls_failed", 0), "Permanent/transient failures sent to DLQ")
    add("rows_clean", counts.get("rows_clean", 0), "Validated rows in this run")
    add("rows_new", counts.get("rows_new", 0), "New canonical ids inserted")
    add("rows_updated", counts.get("rows_updated", 0), "Existing rows whose data changed")
    add("rows_unchanged", counts.get("rows_unchanged", 0), "Existing rows with identical hash")
    add("rows_quarantined", counts.get("rows_quarantined", 0), "Rows rejected by Pydantic row gate")
    add("rows_delisted", counts.get("rows_delisted", 0), "Items delisted after N missing runs")
    add("active_silver_rows", clean_df.height, "Active rows in Silver clean_items")
    add("clean_data_columns", clean_df.width, "Columns in Clean_Data sheet")
    baseline = counts.get("baseline_median")
    add(
        "baseline_median",
        "none" if baseline is None else f"{float(baseline):g}",
        "7-day rolling median of successful run row counts",
    )
    if "price_amount" in clean_df.columns and clean_df.height > 0:
        total = clean_df["price_amount"].cast(pl.Float64, strict=False).sum()
        add("inventory_value", f"{float(total or 0.0):.2f}", "Sum of active price_amount values")
    add("generated_at_utc", counts.get("generated_at_utc") or utcnow().astimezone(UTC).isoformat())
    return pl.DataFrame(rows, schema=list(SUMMARY_COLUMNS), orient="row")


def _change_log_frame(records: Sequence[dict[str, Any]]) -> pl.DataFrame:
    return _frame_from_records(records, CHANGE_LOG_SCHEMA)


def _quarantine_output_frame(records: Sequence[dict[str, Any]]) -> pl.DataFrame:
    normalized = [
        {
            "source_url": row.get("source_url"),
            "error_reason": row.get("error_reason"),
            "raw_payload": row.get("raw_payload"),
            "logged_at_utc": row.get("logged_at_utc"),
        }
        for row in records
    ]
    return _frame_from_records(normalized, QUARANTINE_OUTPUT_SCHEMA)


def _write_workbook(sheets: Sequence[tuple[str, pl.DataFrame]], output_path: Path) -> Path:
    """Write one or more frames into an .xlsx with formula-safe cells, atomically."""
    buffer = io.BytesIO()
    workbook = xlsxwriter.Workbook(
        buffer,
        {
            "strings_to_formulas": False,
            "strings_to_urls": False,
            "strings_to_numbers": False,
            "nan_inf_to_errors": True,
            "in_memory": True,
        },
    )
    header_format = workbook.add_format(
        {"bold": True, "bg_color": "#D9E1F2", "border": 1, "text_wrap": False}
    )
    try:
        for sheet_name, frame in sheets:
            prepared = prepare_for_excel(_normalize_columns(frame))
            worksheet = workbook.add_worksheet(sheet_name[:31])
            if prepared.height == 0 or prepared.width == 0:
                for col_idx, col_name in enumerate(prepared.columns):
                    worksheet.write_string(0, col_idx, str(col_name), header_format)
                if prepared.width > 0:
                    worksheet.set_column(0, prepared.width - 1, 22)
                worksheet.freeze_panes(1, 0)
                continue
            column_formats: Any = {col: "@" for col in prepared.columns if _is_text_column(col)}
            prepared.write_excel(
                workbook=workbook,
                worksheet=worksheet,
                position="A1",
                column_formats=column_formats or None,
                autofit=True,
                autofilter=True,
            )
            worksheet.freeze_panes(1, 0)
    finally:
        workbook.close()
    data = buffer.getvalue()
    return _atomic_write_bytes(output_path, data)


def export_gold_workbook(
    clean_df: pl.DataFrame,
    change_log_df: pl.DataFrame,
    summary_df: pl.DataFrame,
    quality_df: pl.DataFrame,
    quarantine_df: pl.DataFrame,
    output_path: Path,
) -> Path:
    """Write the 5-tab Gold workbook atomically with formula-safe text."""
    output = Path(output_path)
    sheets = [
        ("Clean_Data", clean_df),
        ("Change_Log", change_log_df),
        ("Summary_KPIs", summary_df),
        ("Quality_Report", quality_df),
        ("Quarantine_Log", quarantine_df),
    ]
    return _write_workbook(sheets, output)


def _safe_base_name(base_name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(base_name)).strip("._")
    return cleaned or "clean_data"


def _json_ready(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): _json_ready(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_ready(item) for item in value]
    if isinstance(value, (str, int, bool)):
        return value
    return str(value)


def _write_tabular_file(df: pl.DataFrame, fmt: str, output_path: Path) -> Path:
    fmt = fmt.lower().lstrip(".")
    output = Path(output_path)
    if fmt in {"csv", "tsv"}:
        safe_df = _sanitize_dataframe_strings(df)
        separator = "," if fmt == "csv" else "\t"
        text = safe_df.write_csv(separator=separator, quote_style="necessary", line_terminator="\n")
        data = b"\xef\xbb\xbf" + text.encode("utf-8")
        return _atomic_write_bytes(output, data)
    if fmt == "parquet":
        buffer = io.BytesIO()
        df.write_parquet(buffer, compression="zstd")
        return _atomic_write_bytes(output, buffer.getvalue())
    if fmt in {"json", "jsonl"}:
        rows = [_json_ready(row) for row in df.to_dicts()]
        if fmt == "json":
            text = json.dumps(rows, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        else:
            text = "".join(
                json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"
                for row in rows
            )
        return _atomic_write_bytes(output, text.encode("utf-8"))
    if fmt == "ods":
        output.parent.mkdir(parents=True, exist_ok=True)
        tmp = output.with_name(output.name + ".tmp")
        try:
            prepared = prepare_for_excel(df)
            prepared.to_pandas().to_excel(tmp, engine="odf", index=False)
            os.replace(tmp, output)
        except ImportError as exc:  # pragma: no cover - optional extras guard
            tmp.unlink(missing_ok=True)
            raise RuntimeError("ODS export needs optional extras: uv sync --extra ods") from exc
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
        return output
    raise ValueError(f"Unsupported tabular export format: {fmt!r}")


def export_clean_data_formats(
    clean_df: pl.DataFrame,
    output_dir: Path,
    base_name: str,
    formats: Sequence[str],
) -> list[Path]:
    """Export Clean_Data as any combination of xlsx/csv/tsv/parquet/json/jsonl/ods."""
    requested: list[str] = []
    for raw in formats:
        fmt = str(raw).strip().lower().lstrip(".")
        if not fmt:
            continue
        if fmt not in SUPPORTED_FORMATS:
            raise ValueError(
                f"Unsupported format {raw!r}; choose from {', '.join(SUPPORTED_FORMATS)}"
            )
        if fmt not in requested:
            requested.append(fmt)
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_base = _safe_base_name(base_name)
    outputs: list[Path] = []
    for fmt in requested:
        path = out_dir / f"{safe_base}.{fmt}"
        if fmt == "xlsx":
            outputs.append(
                export_gold_workbook(
                    clean_df,
                    _empty_frame(CHANGE_LOG_SCHEMA),
                    build_summary_kpis({"template": "", "gate_status": "export"}, clean_df),
                    build_quality_profile(clean_df),
                    _empty_frame(QUARANTINE_OUTPUT_SCHEMA),
                    path,
                )
            )
        else:
            outputs.append(_write_tabular_file(clean_df, fmt, path))
    return outputs


def export_gold_bundle(
    state_db: Any,
    template_name: str,
    run_id: str,
    run_counts: dict[str, Any],
    gate_status: str,
    output_dir: Path,
    base_name: str,
    formats: Sequence[str],
) -> list[Path]:
    """Persist the full Gold bundle: 5-tab workbook plus requested tabular formats."""
    requested: list[str] = []
    for raw in formats:
        fmt = str(raw).strip().lower().lstrip(".")
        if not fmt:
            continue
        if fmt not in SUPPORTED_FORMATS:
            raise ValueError(
                f"Unsupported format {raw!r}; choose from {', '.join(SUPPORTED_FORMATS)}"
            )
        if fmt not in requested:
            requested.append(fmt)

    clean_df = flatten_clean_items(state_db.fetch_clean_items(active_only=True))
    change_df = _change_log_frame(state_db.fetch_change_history(run_id))
    quarantine_df = _quarantine_output_frame(state_db.fetch_quarantine(run_id))
    counts = dict(run_counts)
    counts.setdefault("run_id", run_id)
    counts.setdefault("template", template_name)
    counts["gate_status"] = gate_status
    summary_df = build_summary_kpis(counts, clean_df)
    quality_df = build_quality_profile(clean_df)

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    safe_base = _safe_base_name(base_name)
    outputs: list[Path] = []
    for fmt in requested:
        path = out_dir / f"{safe_base}.{fmt}"
        if fmt == "xlsx":
            outputs.append(
                export_gold_workbook(
                    clean_df, change_df, summary_df, quality_df, quarantine_df, path
                )
            )
        else:
            outputs.append(_write_tabular_file(clean_df, fmt, path))
    return outputs


def _read_spreadsheet(input_path: Path, sheet_name: int | str) -> pl.DataFrame:
    suffix = input_path.suffix.lower()
    if suffix in {".xlsx", ".xls", ".xlsb", ".ods"}:
        import fastexcel

        reader = fastexcel.read_excel(str(input_path))
        names = list(reader.sheet_names)
        if isinstance(sheet_name, int):
            try:
                selected = names[sheet_name]
            except IndexError as exc:
                raise ValueError(
                    f"Sheet index {sheet_name} out of range for {len(names)} sheets"
                ) from exc
        else:
            if sheet_name not in names:
                raise ValueError(f"Sheet {sheet_name!r} not found; available: {names}")
            selected = sheet_name
        sheet = reader.load_sheet(selected)
        if hasattr(sheet, "to_polars"):
            return sheet.to_polars()
        return pl.from_pandas(sheet.to_pandas())  # pragma: no cover - older fastexcel
    if suffix in {".csv", ".tsv"}:
        return pl.read_csv(
            input_path,
            separator="," if suffix == ".csv" else "\t",
            infer_schema_length=0,
            encoding="utf8-lossy",
        )
    if suffix == ".parquet":
        return pl.read_parquet(input_path)
    if suffix in {".json", ".jsonl"}:
        if suffix == ".jsonl":
            return pl.read_ndjson(input_path)
        raw = json.loads(input_path.read_text(encoding="utf-8-sig"))
        if isinstance(raw, dict):
            raw = [raw]
        if not isinstance(raw, list):
            raise ValueError("JSON input must be an array of objects")
        return pl.DataFrame(raw, infer_schema_length=None) if raw else pl.DataFrame()
    raise ValueError(
        f"Unsupported input file type {suffix!r}; supported: "
        f"{', '.join(sorted(SUPPORTED_INPUT_SUFFIXES))}"
    )


def convert_spreadsheet_file(
    input_path: Path,
    output_format: str,
    output_path: Path | None = None,
    sheet_name: int | str = 0,
) -> Path:
    """Convert xlsx/xls/xlsb/ods/csv/tsv/parquet/json/jsonl into any supported format."""
    source = Path(input_path)
    if not source.is_file():
        raise FileNotFoundError(f"Input file not found: {source}")
    fmt = str(output_format).strip().lower().lstrip(".")
    if fmt not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported output format {output_format!r}; choose from {', '.join(SUPPORTED_FORMATS)}"
        )
    df = _normalize_columns(_read_spreadsheet(source, sheet_name))
    if output_path is None:
        if fmt == source.suffix.lower().lstrip("."):
            target = source.with_name(f"{source.stem}_converted.{fmt}")
        else:
            target = source.with_name(f"{source.stem}.{fmt}")
    else:
        target = Path(output_path)
        if target.resolve() == source.resolve():
            raise ValueError("Output path must differ from input path")
    target.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "xlsx":
        return _write_workbook([("Clean_Data", df)], target)
    return _write_tabular_file(df, fmt, target)
