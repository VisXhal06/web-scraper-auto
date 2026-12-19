"""Excel/CSV injection defenses, XML hygiene, Excel limits, and Text-format cells."""

from __future__ import annotations

import io
import zipfile
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from lxml import etree

from scrape_excel_pipeline.core import exporter
from scrape_excel_pipeline.core.exporter import (
    EXCEL_MAX_CELL_CHARS,
    EXCEL_MAX_NEWLINES,
    _atomic_write_bytes,
    _safe_base_name,
    export_clean_data_formats,
    export_gold_workbook,
    prepare_for_excel,
    sanitize_excel_string,
)

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("=1+1", "'=1+1"),
        (" =1+1", "' =1+1"),
        ("\u00a0=1+1", "'\u00a0=1+1"),
        ("\u3000=1+1", "'\u3000=1+1"),
        ("+1+1", "'+1+1"),
        ("-1+1", "'-1+1"),
        ("@SUM(A1:A2)", "'@SUM(A1:A2)"),
        ("\t=1+1", "'\t=1+1"),
        ("\r=1+1", "'\r=1+1"),
        ("\n=1+1", "'\n=1+1"),
        ("\uff1d1+1", "'\uff1d1+1"),
        ("\uff0b1+1", "'\uff0b1+1"),
        ("\uff0d1+1", "'\uff0d1+1"),
        ("\uff201+1", "'\uff201+1"),
        (
            '=HYPERLINK("http://evil.example","click")',
            '\'=HYPERLINK("http://evil.example","click")',
        ),
        (
            'report =WEBSERVICE("http://evil.example")',
            '\'report =WEBSERVICE("http://evil.example")',
        ),
        ("run cmd|' /C calc'!A0", "'run cmd|' /C calc'!A0"),
        ("open powershell -enc x", "'open powershell -enc x"),
        ("dde exec", "'dde exec"),
        ("payload | ' /C calc'!A0", "'payload | ' /C calc'!A0"),
        ("'already prefixed =1+1", "'already prefixed =1+1"),
        (" '+919876543210", " '+919876543210"),
        ("+919876543210", "'+919876543210"),
    ],
)
def test_sanitize_excel_string_neutralizes_formula_vectors(raw: str, expected: str) -> None:
    sanitized = sanitize_excel_string(raw)
    assert sanitized == expected
    # Every dangerous first character after sanitization must be inert.
    assert sanitized is not None
    stripped = sanitized.lstrip(" \u00a0\u3000\t\r\n")
    if stripped and stripped[0] in "=+-@\t\r\n\uff1d\uff0b\uff0d\uff20":
        assert stripped.startswith("'")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Widget", "Widget"),
        ("A=B", "A=B"),
        ("1+1", "1+1"),
        ("email@example.com", "email@example.com"),
        ("Product - blue", "Product - blue"),
        ("=not formula? nothing after equals", "'=not formula? nothing after equals"),
        ("It's fine", "It's fine"),
        ("10:30", "10:30"),
    ],
)
def test_sanitize_excel_string_leaves_safe_text(raw: str, expected: str) -> None:
    assert sanitize_excel_string(raw) == expected


def test_sanitize_non_strings_and_empty() -> None:
    assert sanitize_excel_string(None) is None
    assert sanitize_excel_string("") is None
    assert sanitize_excel_string(123) == "123"
    assert sanitize_excel_string(Decimal("12.50")) == "12.50"
    # XML-illegal control bytes are removed before prefix checks and output.
    assert sanitize_excel_string("a\x00b\x07c\x1fd") == "abcd"
    assert sanitize_excel_string("\x00") is None


def test_sanitize_caps_cell_length_and_newlines() -> None:
    long_text = "x" * (EXCEL_MAX_CELL_CHARS + 500)
    capped = sanitize_excel_string(long_text)
    assert capped is not None and len(capped) == EXCEL_MAX_CELL_CHARS

    formula_long = "=" + "y" * (EXCEL_MAX_CELL_CHARS + 10)
    capped_formula = sanitize_excel_string(formula_long)
    assert capped_formula is not None
    assert len(capped_formula) == EXCEL_MAX_CELL_CHARS
    assert capped_formula.startswith("'=")

    many_lines = "\n".join(f"line-{i}" for i in range(400))
    normalized = sanitize_excel_string(many_lines)
    assert normalized is not None
    assert normalized.count("\n") <= EXCEL_MAX_NEWLINES
    assert "line-0" in normalized and "line-399" in normalized

    exact = "\n".join(str(i) for i in range(EXCEL_MAX_NEWLINES + 1))
    assert sanitize_excel_string(exact) == exact


def test_prepare_for_excel_strips_tz_decimal_and_complex_values() -> None:
    df = pl.DataFrame(
        {
            "when": [datetime(2026, 12, 18, 9, 30, tzinfo=UTC)],
            "price": [Decimal("12.34")],
            "obj": [{"b": 2, "a": 1}],
            "arr": [[1, 2]],
            "title": ["=1+1"],
        }
    )
    prepared = prepare_for_excel(df)
    when_dtype = prepared.schema["when"]
    assert isinstance(when_dtype, pl.Datetime)
    assert when_dtype.time_zone is None
    assert prepared.schema["price"] == pl.Float64
    row = prepared.to_dicts()[0]
    assert row["when"] == datetime(2026, 12, 18, 9, 30)
    assert row["price"] == pytest.approx(12.34)
    assert row["obj"] == '{"a": 1, "b": 2}'
    assert row["arr"] == "[1, 2]"
    assert row["title"] == "'=1+1"

    empty = pl.DataFrame()
    assert prepare_for_excel(empty).width == 0


def _xlsx_parts(data: bytes) -> dict[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


def _styles_map(styles_xml: bytes) -> list[int]:
    root = etree.fromstring(styles_xml)
    return [int(xf.get("numFmtId", "0")) for xf in root.findall("m:cellXfs/m:xf", NS)]


def _shared_strings(shared_xml: bytes) -> list[str]:
    root = etree.fromstring(shared_xml)
    return [
        "".join(t.text or "" for t in si.iter(f"{{{NS['m']}}}t")) for si in root.findall("m:si", NS)
    ]


def test_workbook_formula_safe_and_cells_have_no_formula_elements(tmp_path: Path) -> None:
    df = pl.DataFrame(
        {
            "canonical_id": ["id-1"],
            "source_url": ["https://example.com/p/1"],
            "sku": ["=cmd|' /C calc'!A0"],
            "title": ['=HYPERLINK("http://evil.example","Click")'],
            "price_amount": [1234567.89],
            "phone": ["+919876543210"],
            "posted_at_utc": [datetime(2026, 12, 1, tzinfo=UTC)],
            "notes": ["line1\nline2 " + "z" * 40_000],
        }
    )
    empty = pl.DataFrame()
    output = tmp_path / "gold.xlsx"
    export_gold_workbook(df, empty, empty, empty, empty, output)
    data = output.read_bytes()
    parts = _xlsx_parts(data)

    for name in parts:
        if name.startswith("xl/worksheets/") and name.endswith(".xml"):
            sheet = etree.fromstring(parts[name])
            assert sheet.findall(".//m:f", NS) == [], f"formula element in {name}"
            assert b"<f>" not in parts[name] and b"<f " not in parts[name]

    shared = _shared_strings(parts["xl/sharedStrings.xml"])
    assert '\'=HYPERLINK("http://evil.example","Click")' in shared
    assert "'=cmd|' /C calc'!A0" in shared
    assert "'+919876543210" in shared
    assert any(len(value) == EXCEL_MAX_CELL_CHARS for value in shared)

    # IDs, URLs, SKUs, and phones are styled as Text (@).
    styles = _styles_map(parts["xl/styles.xml"])
    root_ns = etree.fromstring(parts["xl/styles.xml"])
    numfmt_by_id = {
        int(fmt.get("numFmtId")): fmt.get("formatCode")
        for fmt in root_ns.findall("m:numFmts/m:numFmt", NS)
    }
    sheet1 = etree.fromstring(parts["xl/worksheets/sheet1.xml"])
    cells = {c.get("r"): c for c in sheet1.findall(".//m:sheetData/m:row/m:c", NS)}
    for ref in ("A2", "B2", "C2", "F2"):
        style_idx = int(cells[ref].get("s", "0"))
        fmt_id = styles[style_idx]
        assert fmt_id != 0
        assert numfmt_by_id.get(fmt_id) == "@"
        assert cells[ref].get("t") == "s"
    # Numeric price is a real number, not text and not a formula.
    assert cells["E2"].get("t") in (None, "n")
    assert cells["E2"].find("m:v", NS).text == "1234567.89"

    # ZIP is valid and XML parts are well-formed (openable by Excel).
    assert zipfile.ZipFile(io.BytesIO(data)).testzip() is None
    for name, content in parts.items():
        if name.endswith(".xml") or name.endswith(".rels"):
            etree.fromstring(content)

    exported = pl.read_excel(io.BytesIO(data), sheet_name="Clean_Data")
    row = exported.to_dicts()[0]
    assert row["canonical_id"] == "id-1"
    assert row["title"] == '\'=HYPERLINK("http://evil.example","Click")'
    assert len(row["notes"]) == EXCEL_MAX_CELL_CHARS


def test_export_clean_data_formats_sanitizes_csv_and_tsv(tmp_path: Path) -> None:
    df = pl.DataFrame(
        {
            "canonical_id": ["id-1"],
            "title": ["=1+1"],
            "phone": ["+91 98765 43210"],
            "price_amount": [99.5],
        }
    )
    outputs = export_clean_data_formats(df, tmp_path, "../evil_catalog", ["csv", "tsv"])
    assert [path.parent for path in outputs] == [tmp_path, tmp_path]
    assert outputs[0].name == "evil_catalog.csv"
    csv_bytes = outputs[0].read_bytes()
    assert csv_bytes.startswith(b"\xef\xbb\xbf")
    csv_text = csv_bytes.decode("utf-8-sig")
    assert "'=1+1" in csv_text
    assert "'+91 98765 43210" in csv_text
    tsv_text = outputs[1].read_bytes().decode("utf-8-sig")
    assert "\t" in tsv_text and "'=1+1" in tsv_text
    assert not list(tmp_path.glob("*.tmp"))


def test_safe_base_name_neutralizes_traversal() -> None:
    assert _safe_base_name("../../etc/passwd") == "etc_passwd"
    assert _safe_base_name("my catalog / 2026") == "my_catalog_2026"
    assert _safe_base_name("...") == "clean_data"
    assert _safe_base_name("") == "clean_data"
    assert _safe_base_name("valid-name_1.0") == "valid-name_1.0"


def test_unsupported_export_format_raises(tmp_path: Path) -> None:
    df = pl.DataFrame({"a": [1]})
    with pytest.raises(ValueError, match="Unsupported format"):
        export_clean_data_formats(df, tmp_path, "x", ["exe"])


def test_atomic_write_keeps_existing_file_when_replace_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "gold.csv"
    target.write_bytes(b"old-content")

    def boom(src: Any, dst: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(exporter.os, "replace", boom)
    with pytest.raises(OSError, match="disk full"):
        _atomic_write_bytes(target, b"new-content")
    assert target.read_bytes() == b"old-content"
    assert not list(tmp_path.glob("*.tmp"))

    df = pl.DataFrame({"a": ["=1+1"]})
    with pytest.raises(OSError, match="disk full"):
        export_clean_data_formats(df, tmp_path, "gold", ["csv"])
    assert target.read_bytes() == b"old-content"
    assert not list(tmp_path.glob("*.tmp"))
