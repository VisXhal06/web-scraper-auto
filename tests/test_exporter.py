"""Gold exporter tests: multi-format bundles, flattening, KPIs, quality, converter."""

from __future__ import annotations

import json
import zipfile
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from lxml import etree

from scrape_excel_pipeline.core.exporter import (
    CORE_OUTPUT_SCHEMA,
    build_quality_profile,
    build_summary_kpis,
    convert_spreadsheet_file,
    export_clean_data_formats,
    export_gold_bundle,
    export_gold_workbook,
    flatten_clean_items,
)
from scrape_excel_pipeline.storage.state_db import StateDB

FETCHED = datetime(2026, 12, 18, 9, 30, tzinfo=UTC)
POSTED = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
XLSX_SHEETS = [
    "Clean_Data",
    "Change_Log",
    "Summary_KPIs",
    "Quality_Report",
    "Quarantine_Log",
]


def _clean_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "canonical_id": ["id-1", "id-2"],
            "source_url": ["https://example.com/p/1", "https://example.com/p/2"],
            "adapter_name": ["demo", "demo"],
            "sku": ["SKU-1", "SKU-2"],
            "title": ["Widget", "Gadget"],
            "price_amount": [12.5, 25.0],
            "price_currency": ["INR", "INR"],
            "posted_at_utc": [POSTED, None],
            "fetched_at_utc": [FETCHED, FETCHED],
            "price_raw": ["\u20b912.50", "\u20b925.00"],
            "posted_raw": ["2026-12-10", None],
            "category": ["Tools", "Toys"],
        }
    )


def _change_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "canonical_id": ["id-1"],
            "title": ["Widget"],
            "change_type": ["NEW"],
            "field_name": ["record"],
            "old_value": [None],
            "new_value": ["NEW"],
            "detected_at_utc": [FETCHED],
        }
    )


def _quarantine_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "source_url": ["https://example.com/bad"],
            "error_reason": ["title: Field required"],
            "raw_payload": ['{"title_raw": "=1+1"}'],
            "logged_at_utc": [FETCHED],
        }
    )


def _summary_frame() -> pl.DataFrame:
    return build_summary_kpis(
        {
            "run_id": "run-1",
            "template": "demo",
            "gate_status": "passed",
            "urls_fetched": 2,
            "urls_failed": 0,
            "rows_clean": 2,
            "rows_new": 2,
            "baseline_median": None,
        },
        _clean_df(),
    )


def _sheet_names(workbook_xml: bytes) -> list[str]:
    root = etree.fromstring(workbook_xml)
    return [str(sheet.get("name")) for sheet in root.findall("m:sheets/m:sheet", NS)]


def _read_xlsx_sheets(path: Path) -> dict[str, pl.DataFrame]:
    import fastexcel

    reader = fastexcel.read_excel(str(path))
    sheets: dict[str, pl.DataFrame] = {}
    for name in reader.sheet_names:
        sheet = reader.load_sheet(name)
        if hasattr(sheet, "to_polars"):
            sheets[name] = sheet.to_polars()
        else:  # pragma: no cover - older fastexcel
            sheets[name] = pl.from_pandas(sheet.to_pandas())
    return sheets


# ------------------------------------------------------------- flatten & KPIs


def test_flatten_clean_items_handles_extras_json_and_metadata() -> None:
    rows: list[dict[str, Any]] = [
        {
            "canonical_id": "id-1",
            "source_url": "https://example.com/p/1",
            "adapter_name": "demo",
            "sku": "SKU-1",
            "title": "Widget",
            "price_amount": Decimal("12.50"),
            "price_currency": "INR",
            "posted_at_utc": POSTED,
            "fetched_at_utc": FETCHED,
            "price_raw": "\u20b912.50",
            "posted_raw": "2026-12-10",
            "extra_attributes": {
                "category": "Tools",
                "rating": 4,
                "score": 1.5,
                "flags": ["a", "b"],
                "meta": {"k": 1},
                "title": "should not override core",
            },
            "change_status": "NEW",
            "first_seen_at_utc": FETCHED,
            "last_seen_at_utc": FETCHED,
            "miss_count": 0,
            "is_active": True,
        },
        {
            "canonical_id": "id-2",
            "source_url": "https://example.com/p/2",
            "adapter_name": "demo",
            "sku": "SKU-2",
            "title": "Gadget",
            "price_amount": Decimal("25.00"),
            "price_currency": "INR",
            "posted_at_utc": None,
            "fetched_at_utc": FETCHED,
            "price_raw": "\u20b925.00",
            "posted_raw": None,
            "extra_attributes": '{"category": "Toys", "rating": 5, "score": 2.5, "new_extra": "yes"}',
            "change_status": "UNCHANGED",
            "first_seen_at_utc": FETCHED,
            "last_seen_at_utc": FETCHED,
            "miss_count": 1,
            "is_active": True,
        },
        {
            "canonical_id": "id-3",
            "source_url": "https://example.com/p/3",
            "adapter_name": "demo",
            "sku": None,
            "title": "Broken extra",
            "price_amount": None,
            "price_currency": None,
            "posted_at_utc": None,
            "fetched_at_utc": FETCHED,
            "price_raw": None,
            "posted_raw": None,
            "extra_attributes": "{not json",
            "change_status": "NEW",
            "first_seen_at_utc": FETCHED,
            "last_seen_at_utc": FETCHED,
            "miss_count": 0,
            "is_active": False,
        },
    ]
    flat = flatten_clean_items(rows)
    assert flat.height == 3
    assert list(flat.columns[: len(CORE_OUTPUT_SCHEMA)]) == list(CORE_OUTPUT_SCHEMA)
    assert flat.schema["price_amount"] == pl.Float64
    assert flat["price_amount"].to_list() == [12.5, 25.0, None]
    assert flat.schema["rating"] == pl.Int64
    assert flat.schema["score"] == pl.Float64
    assert flat.schema["category"] == pl.Utf8
    assert flat["category"].to_list() == ["Tools", "Toys", None]
    assert flat["flags"].to_list()[0] == '["a", "b"]'
    assert flat["meta"].to_list()[0] == '{"k": 1}'
    assert flat["new_extra"].to_list() == [None, "yes", None]
    assert flat["title"].to_list() == ["Widget", "Gadget", "Broken extra"]
    assert flat["change_status"].to_list() == ["NEW", "UNCHANGED", "NEW"]
    assert flat["miss_count"].to_list() == [0, 1, 0]
    assert flat["is_active"].to_list() == [True, True, False]

    empty = flatten_clean_items([])
    assert empty.height == 0
    assert set(CORE_OUTPUT_SCHEMA) <= set(empty.columns)
    assert {"change_status", "first_seen_at_utc", "is_active"} <= set(empty.columns)


def test_build_summary_kpis() -> None:
    summary = _summary_frame()
    assert summary.columns == ["kpi", "value", "notes"]
    by_kpi = {row["kpi"]: row for row in summary.to_dicts()}
    assert by_kpi["run_id"]["value"] == "run-1"
    assert by_kpi["template"]["value"] == "demo"
    assert by_kpi["gate_status"]["value"] == "passed"
    assert by_kpi["active_silver_rows"]["value"] == "2"
    assert by_kpi["clean_data_columns"]["value"] == str(_clean_df().width)
    assert by_kpi["baseline_median"]["value"] == "none"
    assert by_kpi["inventory_value"]["value"] == "37.50"
    assert by_kpi["generated_at_utc"]["value"]

    with_baseline = build_summary_kpis(
        {"template": "demo", "baseline_median": 50.0, "rows_delisted": 3},
        pl.DataFrame(schema={"a": pl.Utf8}),
    )
    lookup = {row["kpi"]: row for row in with_baseline.to_dicts()}
    assert lookup["baseline_median"]["value"] == "50"
    assert lookup["rows_delisted"]["value"] == "3"
    assert "inventory_value" not in lookup


def test_build_quality_profile() -> None:
    df = _clean_df().with_columns(
        pl.Series("title", ["Widget", "Widget"]),
        pl.Series("canonical_id", ["id-1", "id-1"]),
    )
    profile = build_quality_profile(df)
    assert profile.columns == ["metric", "column", "value"]
    metrics = {(row["metric"], row["column"]): row["value"] for row in profile.to_dicts()}
    assert metrics[("row_count", "")] == "2"
    assert metrics[("column_count", "")] == str(df.width)
    assert metrics[("duplicate_canonical_ids", "canonical_id")] == "1"
    assert metrics[("duplicate_titles", "title")] == "1"
    assert metrics[("fill_rate", "title")] == "100.00%"
    assert metrics[("fill_rate", "posted_at_utc")] == "50.00%"
    assert metrics[("null_count", "posted_at_utc")] == "1"
    assert metrics[("price_min", "price_amount")] == "12.50"
    assert metrics[("price_max", "price_amount")] == "25.00"
    assert metrics[("price_mean", "price_amount")] == "18.75"

    empty = build_quality_profile(pl.DataFrame(schema={"canonical_id": pl.Utf8}))
    empty_metrics = {(row["metric"], row["column"]): row["value"] for row in empty.to_dicts()}
    assert empty_metrics[("row_count", "")] == "0"
    no_cols = build_quality_profile(pl.DataFrame())
    assert no_cols.to_dicts() == [
        {"metric": "row_count", "column": "", "value": "0"},
        {"metric": "column_count", "column": "", "value": "0"},
    ]


# -------------------------------------------------------------------- exports


def test_export_gold_workbook_has_five_tabs_and_empty_sheets(tmp_path: Path) -> None:
    output = tmp_path / "nested" / "gold.xlsx"
    export_gold_workbook(
        _clean_df(),
        _change_df(),
        _summary_frame(),
        build_quality_profile(_clean_df()),
        _quarantine_df(),
        output,
    )
    assert output.is_file()
    with zipfile.ZipFile(output) as archive:
        assert archive.testzip() is None
        names = archive.namelist()
        sheet_files = sorted(
            name
            for name in names
            if name.startswith("xl/worksheets/sheet") and name.endswith(".xml")
        )
        assert len(sheet_files) == 5
        assert _sheet_names(archive.read("xl/workbook.xml")) == XLSX_SHEETS
        for sheet_file in sheet_files:
            root = etree.fromstring(archive.read(sheet_file))
            assert root.findall(".//m:f", NS) == []
        # Quarantine sheet has 4 header cells + 4 data cells.
        quarantine = etree.fromstring(archive.read("xl/worksheets/sheet5.xml"))
        cells = quarantine.findall(".//m:sheetData/m:row/m:c", NS)
        assert len(cells) == 8

    # Empty quarantine frame with schema still exports headers.
    empty_q = pl.DataFrame(
        schema={
            "source_url": pl.Utf8,
            "error_reason": pl.Utf8,
            "raw_payload": pl.Utf8,
            "logged_at_utc": pl.Datetime("us", "UTC"),
        }
    )
    output2 = tmp_path / "gold2.xlsx"
    export_gold_workbook(
        _clean_df(),
        _change_df(),
        _summary_frame(),
        build_quality_profile(_clean_df()),
        empty_q,
        output2,
    )
    readback = _read_xlsx_sheets(output2)
    assert list(readback) == XLSX_SHEETS
    assert readback["Clean_Data"].height == 2
    assert readback["Change_Log"].height == 1
    assert readback["Quarantine_Log"].height == 0
    assert "error_reason" in readback["Quarantine_Log"].columns


def test_export_gold_workbook_zero_column_frames(tmp_path: Path) -> None:
    empty = pl.DataFrame()
    output = tmp_path / "empty.xlsx"
    export_gold_workbook(empty, empty, empty, empty, empty, output)
    with zipfile.ZipFile(output) as archive:
        assert _sheet_names(archive.read("xl/workbook.xml")) == XLSX_SHEETS
    readback = _read_xlsx_sheets(output)
    assert list(readback) == XLSX_SHEETS
    assert all(frame.height == 0 for frame in readback.values())


def test_export_clean_data_formats_all_formats(tmp_path: Path) -> None:
    df = _clean_df()
    formats = ["xlsx", "csv", "tsv", "parquet", "json", "jsonl", "ods"]
    outputs = export_clean_data_formats(df, tmp_path, "my-catalog", formats)
    assert [path.suffix for path in outputs] == [f".{fmt}" for fmt in formats]
    assert all(path.name.startswith("my-catalog.") for path in outputs)

    # CSV + TSV keep BOM and text columns.
    csv_df = pl.read_csv(tmp_path / "my-catalog.csv", encoding="utf8-lossy")
    assert csv_df.height == 2
    assert csv_df["title"].to_list() == ["Widget", "Gadget"]
    tsv_df = pl.read_csv(tmp_path / "my-catalog.tsv", separator="\t")
    assert tsv_df.height == 2

    parquet_df = pl.read_parquet(tmp_path / "my-catalog.parquet")
    assert parquet_df.height == 2
    posted_dtype = parquet_df.schema["posted_at_utc"]
    assert isinstance(posted_dtype, pl.Datetime)
    assert posted_dtype.time_zone == "UTC"
    assert parquet_df["price_amount"].to_list() == [12.5, 25.0]

    json_rows = json.loads((tmp_path / "my-catalog.json").read_text(encoding="utf-8"))
    assert len(json_rows) == 2
    assert json_rows[0]["posted_at_utc"] == "2026-12-10T00:00:00+00:00"
    assert json_rows[0]["fetched_at_utc"] == "2026-12-18T09:30:00+00:00"
    assert json_rows[0]["price_amount"] == 12.5
    assert json_rows[1]["posted_at_utc"] is None

    jsonl_lines = (tmp_path / "my-catalog.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(jsonl_lines) == 2
    assert json.loads(jsonl_lines[0])["title"] == "Widget"
    assert json.loads(jsonl_lines[1])["canonical_id"] == "id-2"

    xlsx = _read_xlsx_sheets(tmp_path / "my-catalog.xlsx")
    assert list(xlsx) == XLSX_SHEETS
    assert xlsx["Clean_Data"].height == 2

    ods = pl.read_excel(tmp_path / "my-catalog.ods")
    assert ods.height == 2
    assert "title" in ods.columns
    assert not list(tmp_path.glob("*.tmp"))


def test_export_clean_data_formats_dedupes_and_validates(tmp_path: Path) -> None:
    df = _clean_df()
    outputs = export_clean_data_formats(df, tmp_path, "x", ["CSV", ".csv", "", " parquet "])
    assert [path.name for path in outputs] == ["x.csv", "x.parquet"]
    with pytest.raises(ValueError, match="Unsupported format"):
        export_clean_data_formats(df, tmp_path, "x", ["html"])
    assert list(tmp_path.iterdir()) and not list(tmp_path.glob("*.tmp"))


def test_export_gold_bundle_from_state_db(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "silver" / "demo.db")
    try:
        db.create_run("run-1", "demo", FETCHED)
        common = {
            "adapter_name": "demo",
            "price_amount": Decimal("1234567.50"),
            "price_currency": "INR",
            "posted_at_utc": POSTED,
            "fetched_at_utc": FETCHED,
            "price_raw": "\u20b912,34,567.50",
            "posted_raw": "2026-12-10",
            "category": "Tools",
        }
        db.upsert_record(
            {
                "canonical_id": "id-1",
                "source_url": "https://example.com/p/1",
                "sku": "SKU-1",
                "title": "Widget",
                **common,
            },
            run_id="run-1",
            adapter_name="demo",
            observed_at_utc=FETCHED,
        )
        db.upsert_record(
            {
                "canonical_id": "id-2",
                "source_url": "https://example.com/p/2",
                "sku": "SKU-2",
                "title": "=1+1",
                **{**common, "price_amount": None, "price_currency": None, "price_raw": None},
            },
            run_id="run-1",
            adapter_name="demo",
            observed_at_utc=FETCHED,
        )
        db.add_quarantine(
            "run-1",
            "https://example.com/bad",
            "title: Field required",
            {"title_raw": "n/a"},
            FETCHED,
        )
        outputs = export_gold_bundle(
            db,
            "demo",
            "run-1",
            {
                "urls_fetched": 3,
                "urls_failed": 0,
                "rows_clean": 2,
                "rows_new": 2,
                "rows_updated": 0,
                "rows_unchanged": 0,
                "rows_quarantined": 1,
                "rows_delisted": 0,
                "baseline_median": 4.0,
                "generated_at_utc": FETCHED.isoformat(),
            },
            "passed",
            tmp_path / "gold",
            "demo_catalog",
            ["xlsx", "csv", "jsonl", "parquet", "json", "tsv", "ods"],
        )
    finally:
        db.close()

    assert [path.name for path in outputs] == [
        "demo_catalog.xlsx",
        "demo_catalog.csv",
        "demo_catalog.jsonl",
        "demo_catalog.parquet",
        "demo_catalog.json",
        "demo_catalog.tsv",
        "demo_catalog.ods",
    ]
    assert all(path.is_file() for path in outputs)

    book = _read_xlsx_sheets(tmp_path / "gold" / "demo_catalog.xlsx")
    assert list(book) == XLSX_SHEETS
    clean = book["Clean_Data"]
    assert clean.height == 2
    assert set(clean.columns) >= {
        "canonical_id",
        "source_url",
        "adapter_name",
        "sku",
        "title",
        "price_amount",
        "price_currency",
        "posted_at_utc",
        "fetched_at_utc",
        "price_raw",
        "posted_raw",
        "category",
        "change_status",
        "first_seen_at_utc",
        "last_seen_at_utc",
        "miss_count",
        "is_active",
    }
    titles = clean["title"].to_list()
    assert "Widget" in titles
    # Formula-looking titles are neutralized in the workbook.
    assert "'=1+1" in titles
    change = book["Change_Log"]
    assert change.height == 2
    assert set(change["change_type"].to_list()) == {"NEW"}
    summary = {row["kpi"]: row["value"] for row in book["Summary_KPIs"].to_dicts()}
    assert summary["run_id"] == "run-1"
    assert summary["rows_clean"] == "2"
    assert summary["rows_quarantined"] == "1"
    assert summary["baseline_median"] == "4"
    assert summary["gate_status"] == "passed"
    assert summary["template"] == "demo"
    assert summary["inventory_value"] == "1234567.50"
    quarantine = book["Quarantine_Log"]
    assert quarantine.height == 1
    assert quarantine["error_reason"].to_list() == ["title: Field required"]
    quality = book["Quality_Report"]
    assert "duplicate_canonical_ids" in quality["metric"].to_list()


def test_export_gold_bundle_rejects_bad_formats_and_empty_formats(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "demo.db")
    try:
        db.create_run("run-1", "demo", FETCHED)
        with pytest.raises(ValueError, match="Unsupported format"):
            export_gold_bundle(db, "demo", "run-1", {}, "passed", tmp_path / "gold", "x", ["pdf"])
        assert (
            export_gold_bundle(db, "demo", "run-1", {}, "passed", tmp_path / "gold", "x", []) == []
        )
    finally:
        db.close()


# ------------------------------------------------------------------- converter


def _source_xlsx(path: Path) -> Path:
    export_gold_workbook(
        _clean_df(),
        _change_df(),
        _summary_frame(),
        build_quality_profile(_clean_df()),
        _quarantine_df(),
        path,
    )
    return path


def test_convert_xlsx_to_every_format_and_sheet_selection(tmp_path: Path) -> None:
    source = _source_xlsx(tmp_path / "central.xlsx")
    for fmt in ("csv", "tsv", "parquet", "json", "jsonl", "ods"):
        target = convert_spreadsheet_file(source, fmt, sheet_name="Clean_Data")
        assert target == tmp_path / f"central.{fmt}"
        assert target.is_file()
    target_csv = tmp_path / "picked.csv"
    assert convert_spreadsheet_file(source, "csv", target_csv, sheet_name=0) == target_csv
    picked = pl.read_csv(target_csv, encoding="utf8-lossy")
    assert picked.height == 2
    assert picked["title"].to_list() == ["Widget", "Gadget"]
    change_csv = convert_spreadsheet_file(
        source, "csv", tmp_path / "change.csv", sheet_name="Change_Log"
    )
    assert pl.read_csv(change_csv, encoding="utf8-lossy").height == 1

    with pytest.raises(ValueError, match="not found"):
        convert_spreadsheet_file(source, "csv", sheet_name="Missing")
    with pytest.raises(ValueError, match="out of range"):
        convert_spreadsheet_file(source, "csv", sheet_name=9)

    same_suffix = convert_spreadsheet_file(source, "xlsx", sheet_name="Clean_Data")
    assert same_suffix == tmp_path / "central_converted.xlsx"
    converted_book = _read_xlsx_sheets(same_suffix)
    assert list(converted_book) == ["Clean_Data"]
    assert converted_book["Clean_Data"].height == 2


def test_convert_roundtrip_csv_jsonl_and_default_paths(tmp_path: Path) -> None:
    df = pl.DataFrame(
        {
            "canonical_id": ["001", "002"],
            "title": ["=1+1", "Safe"],
            "price_amount": [10.5, None],
        }
    )
    csv_path = export_clean_data_formats(df, tmp_path / "out", "items", ["csv"])[0]
    back_to_xlsx = convert_spreadsheet_file(csv_path, "xlsx")
    assert back_to_xlsx == csv_path.with_name("items.xlsx")
    # CSV is read as all-strings so IDs keep their leading zeros.
    read_xlsx = pl.read_excel(back_to_xlsx, sheet_name="Clean_Data")
    assert read_xlsx["canonical_id"].to_list() == ["001", "002"]
    assert read_xlsx["title"].to_list() == ["'=1+1", "Safe"]

    jsonl_src = tmp_path / "rows.jsonl"
    jsonl_src.write_text('{"a": 1, "b": "x"}\n{"a": 2, "b": "y"}\n', encoding="utf-8")
    parquet_out = convert_spreadsheet_file(jsonl_src, "parquet")
    assert parquet_out == tmp_path / "rows.parquet"
    assert pl.read_parquet(parquet_out).to_dicts() == [
        {"a": 1, "b": "x"},
        {"a": 2, "b": "y"},
    ]
    json_out = convert_spreadsheet_file(jsonl_src, "json")
    assert json.loads(json_out.read_text(encoding="utf-8")) == [
        {"a": 1, "b": "x"},
        {"a": 2, "b": "y"},
    ]

    # Single-object JSON and explicit output path.
    single = tmp_path / "single.json"
    single.write_text('{"a": 1, "b": "z"}', encoding="utf-8")
    explicit = tmp_path / "converted.tsv"
    assert convert_spreadsheet_file(single, "tsv", explicit) == explicit
    assert pl.read_csv(explicit, separator="\t").to_dicts() == [{"a": 1, "b": "z"}]

    # Parsing .jsonl source as .json (or vice versa) uses the right reader.
    json_file = tmp_path / "list.json"
    json_file.write_text('[{"a": 1}]', encoding="utf-8")
    assert pl.read_parquet(convert_spreadsheet_file(json_file, "parquet")).height == 1


def test_convert_errors(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        convert_spreadsheet_file(tmp_path / "missing.xlsx", "csv")

    source = _source_xlsx(tmp_path / "central.xlsx")
    with pytest.raises(ValueError, match="Unsupported output format"):
        convert_spreadsheet_file(source, "pdf")
    with pytest.raises(ValueError, match="must differ"):
        convert_spreadsheet_file(source, "xlsx", source)

    unknown = tmp_path / "data.txt"
    unknown.write_text("hello", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported input file type"):
        convert_spreadsheet_file(unknown, "csv")

    bad_json = tmp_path / "bad.json"
    bad_json.write_text('"just a string"', encoding="utf-8")
    with pytest.raises(ValueError, match="array of objects"):
        convert_spreadsheet_file(bad_json, "csv")
    bad_json.write_text("{not json", encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        convert_spreadsheet_file(bad_json, "csv")
