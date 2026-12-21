"""Score reports: ASCII console table, JSON, Markdown, and a formula-safe Misses workbook.

JSON/Markdown carry metrics, counts and column names only. The Misses workbook
contains reference values (role emails, phones, websites), so it is written under
``data/`` only. Personal or foreign-domain reference emails are never written.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from scrape_excel_pipeline.core.exporter import _atomic_write_bytes, _write_workbook
from scrape_excel_pipeline.scoring.io import ColumnMapping
from scrape_excel_pipeline.scoring.metrics import ScoreResult

MISSES_SHEETS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("Missed_Emails", "missed_emails", ("company", "website", "email")),
    ("Missed_Phones", "missed_phones", ("company", "website", "phone")),
    (
        "Unverified_Values",
        "unverified_values",
        ("company", "website", "field", "our_value", "status"),
    ),
    (
        "Website_Mismatch",
        "website_mismatches",
        ("company", "reference_website", "our_website", "match_method", "match_score"),
    ),
    (
        "Unmatched_Reference",
        "unmatched_reference",
        ("company", "website", "city", "role_emails", "phones"),
    ),
    ("Extra_Companies", "extra_companies", ("company", "website", "emails", "phones", "status")),
)


def _fmt(value: Any) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value * 100:.1f}%"
    return str(value)


def _ascii(text: str) -> str:
    return text.encode("ascii", "replace").decode("ascii")


def console_lines(result: ScoreResult) -> list[str]:
    """ASCII-only summary table (safe on cp1252 consoles)."""
    m = result.metrics
    c = result.counts
    rows: list[tuple[str, str, str]] = [
        ("coverage", _fmt(m["coverage"]), f"{c['matched']}/{c['reference_companies']} matched"),
        (
            "website_accuracy",
            _fmt(m["website_accuracy"]),
            f"{c['website_checked']} checked",
        ),
    ]
    for name in ("email", "phone"):
        data = m[name]
        rows.append(
            (
                f"{name}_f1",
                _fmt(data["f1"]),
                f"P={_fmt(data['precision'])} R={_fmt(data['recall'])} "
                f"tp={data['tp']} fp={data['fp']} fn={data['fn']}",
            )
        )
    rows.extend(
        [
            ("validity", _fmt(m["validity"]), f"{c['our_invalid_values']} invalid values"),
            ("duplicate_rate", _fmt(m["duplicate_rate"]), f"{c['our_duplicate_values']} dups"),
            ("city_agreement", _fmt(m["city_agreement"]), ""),
            ("label_agreement", _fmt(m["label_agreement"]), ""),
            ("extras_unverified", str(c["extras_unverified"]), "our companies not in reference"),
            (
                "personal_emails_excluded",
                str(c["reference_personal_emails_excluded"]),
                "values never shown",
            ),
        ]
    )
    lines = [f"Score: {result.score:.2f} / 100", f"  {'metric':<26}{'value':>10}  detail"]
    lines.extend(f"  {name:<26}{value:>10}  {detail}".rstrip() for name, value, detail in rows)
    lines.append(
        "  weights used: "
        + (", ".join(f"{k}={v:g}" for k, v in result.weights_used.items()) or "none")
    )
    lines.extend(f"  note: {note}" for note in result.notes)
    return [_ascii(line) for line in lines]


def build_report_payload(
    result: ScoreResult,
    *,
    name: str,
    reference_mapping: ColumnMapping,
    output_long_format: bool,
    region: str,
    generated_at: datetime,
) -> dict[str, Any]:
    payload = result.as_dict()
    payload.update(
        {
            "name": name,
            "generated_at_utc": generated_at.astimezone(UTC).replace(microsecond=0).isoformat(),
            "region": region,
            "reference_columns": reference_mapping.fields,
            "reference_unmapped_columns": reference_mapping.unmapped,
            "output_format": "contacts_long" if output_long_format else "wide",
            "misses_rows": {
                key: len(getattr(result.misses, key)) for _sheet, key, _cols in MISSES_SHEETS
            },
        }
    )
    return payload


def render_markdown(payload: dict[str, Any], result: ScoreResult) -> str:
    lines = [
        f"# Score report: {payload['name']}",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Overall score: **{result.score:.2f} / 100**",
        f"- Output format: {payload['output_format']}",
        "",
        "## Metrics",
        "",
        "| metric | value | detail |",
        "|--------|-------|--------|",
    ]
    for row in console_lines(result)[2:]:
        if row.lstrip().startswith(("weights used", "note:")):
            continue
        parts = row.split(None, 2)
        if len(parts) >= 2:
            detail = parts[2] if len(parts) > 2 else ""
            lines.append(f"| {parts[0]} | {parts[1]} | {detail} |")
    lines += ["", "## Composite", "", "| component | value | weight used |", "|---|---|---|"]
    for key, value in result.components.items():
        lines.append(f"| {key} | {_fmt(value)} | {result.weights_used.get(key, 0):g} |")
    lines += ["", "## Counts", ""]
    lines += [f"- {key}: {value}" for key, value in result.counts.items()]
    lines += ["", "## Fill rates", "", "| field | reference | ours |", "|---|---|---|"]
    for key in result.fill_rates["reference"]:
        lines.append(
            f"| {key} | {_fmt(result.fill_rates['reference'][key])} | "
            f"{_fmt(result.fill_rates['ours'][key])} |"
        )
    lines += ["", "## Reference column mapping", ""]
    for field_name, columns in payload["reference_columns"].items():
        lines.append(f"- {field_name}: {', '.join(columns)}")
    unmapped = payload["reference_unmapped_columns"]
    lines.append(f"- unmapped: {', '.join(unmapped) if unmapped else 'none'}")
    if result.notes:
        lines += ["", "## Notes", ""]
        lines += [f"- {note}" for note in result.notes]
    return "\n".join(lines) + "\n"


def _frame(rows: Sequence[dict[str, str]], columns: Sequence[str]) -> pl.DataFrame:
    schema = dict.fromkeys(columns, pl.Utf8)
    if not rows:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame([{col: row.get(col) for col in columns} for row in rows], schema=schema)


def write_misses_workbook(result: ScoreResult, path: Path) -> Path:
    """Formula-safe multi-tab workbook via the shared Excel writer (CWE-1236 rules)."""
    sheets = [
        (sheet, _frame(getattr(result.misses, key), columns))
        for sheet, key, columns in MISSES_SHEETS
    ]
    return _write_workbook(sheets, path)


def safe_report_name(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("._")
    return cleaned[:60] or "reference"


def write_reports(
    result: ScoreResult,
    report_root: Path,
    *,
    name: str,
    reference_mapping: ColumnMapping,
    output_long_format: bool,
    region: str,
    now: datetime | None = None,
) -> Path:
    """Write score.json, score.md and misses.xlsx to ``<root>/<UTC ts>-<name>/``."""
    generated = now or datetime.now(UTC)
    stamp = generated.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir = Path(report_root) / f"{stamp}-{safe_report_name(name)}"
    out_dir.mkdir(parents=True, exist_ok=True)
    payload = build_report_payload(
        result,
        name=name,
        reference_mapping=reference_mapping,
        output_long_format=output_long_format,
        region=region,
        generated_at=generated,
    )
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    _atomic_write_bytes(out_dir / "score.json", text.encode("utf-8"))
    _atomic_write_bytes(out_dir / "score.md", render_markdown(payload, result).encode("utf-8"))
    write_misses_workbook(result, out_dir / "misses.xlsx")
    return out_dir
