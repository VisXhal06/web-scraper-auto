"""Gold export bundle for contact enrichment: 5-tab XLSX + tabular formats."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.core.exporter import (
    SUPPORTED_FORMATS,
    build_quality_profile,
    export_clean_data_formats,
    export_gold_workbook,
)

CONTACT_OUTPUT_SCHEMA: dict[str, Any] = {
    "canonical_id": pl.Utf8,
    "company_name": pl.Utf8,
    "company_domain": pl.Utf8,
    "website_url": pl.Utf8,
    "contact_type": pl.Utf8,
    "contact_value": pl.Utf8,
    "is_primary": pl.Boolean,
    "confidence": pl.Float64,
    "methods": pl.Utf8,
    "source_urls": pl.Utf8,
    "context": pl.Utf8,
    "it_label": pl.Utf8,
    "it_score": pl.Int64,
    "it_evidence": pl.Utf8,
    "source_url": pl.Utf8,
    "fetched_at_utc": pl.Datetime("us", "UTC"),
    "change_status": pl.Utf8,
    "first_seen_at_utc": pl.Datetime("us", "UTC"),
    "last_seen_at_utc": pl.Datetime("us", "UTC"),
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


def _frame(rows: Sequence[dict[str, Any]], schema: dict[str, Any]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=schema)
    normalized = [{key: row.get(key) for key in schema} for row in rows]
    return pl.DataFrame(normalized, schema=schema)


def _clamp(value: Any, limit: int = 2000) -> str:
    text = "" if value is None else str(value)
    return text[:limit]


def build_clean_contacts_frame(contacts: Sequence[dict[str, Any]]) -> pl.DataFrame:
    """Flatten Silver contacts into the Gold Clean_Data frame."""
    rows: list[dict[str, Any]] = []
    for contact in contacts:
        rows.append(
            {
                "canonical_id": contact.get("canonical_id"),
                "company_name": contact.get("company_name"),
                "company_domain": contact.get("company_domain"),
                "website_url": contact.get("website_url"),
                "contact_type": contact.get("contact_type"),
                "contact_value": contact.get("contact_value"),
                "is_primary": bool(contact.get("is_primary")),
                "confidence": float(contact.get("confidence") or 0.0),
                "methods": ", ".join(str(item) for item in contact.get("methods") or []),
                "source_urls": ", ".join(str(item) for item in contact.get("sources") or [])[:4000],
                "context": _clamp(contact.get("context"), 600),
                "it_label": contact.get("it_label"),
                "it_score": int(contact.get("it_score") or 0),
                "it_evidence": "; ".join(str(item) for item in contact.get("it_evidence") or [])[
                    :2000
                ],
                "source_url": contact.get("source_url"),
                "fetched_at_utc": contact.get("fetched_at_utc"),
                "change_status": contact.get("change_status"),
                "first_seen_at_utc": contact.get("first_seen_at_utc"),
                "last_seen_at_utc": contact.get("last_seen_at_utc"),
            }
        )
    return _frame(rows, CONTACT_OUTPUT_SCHEMA)


def build_change_log_frame(records: Sequence[dict[str, Any]]) -> pl.DataFrame:
    rows = [
        {
            "canonical_id": record.get("canonical_id"),
            "title": record.get("company_domain"),
            "change_type": record.get("change_type"),
            "field_name": record.get("field_name"),
            "old_value": record.get("old_value"),
            "new_value": record.get("new_value"),
            "detected_at_utc": record.get("detected_at_utc"),
        }
        for record in records
    ]
    return _frame(rows, CHANGE_LOG_SCHEMA)


def build_quarantine_frame(records: Sequence[dict[str, Any]]) -> pl.DataFrame:
    rows = [
        {
            "source_url": record.get("source_url"),
            "error_reason": record.get("error_reason"),
            "raw_payload": record.get("raw_payload"),
            "logged_at_utc": record.get("logged_at_utc"),
        }
        for record in records
    ]
    return _frame(rows, QUARANTINE_OUTPUT_SCHEMA)


def build_contacts_summary(run_counts: dict[str, Any], clean_df: pl.DataFrame) -> pl.DataFrame:
    """Single-run contact KPI sheet (kpi, value, notes)."""
    counts = dict(run_counts)
    rows: list[tuple[str, str, str]] = []

    def add(name: str, value: Any, notes: str = "") -> None:
        rows.append((name, "" if value is None else str(value), notes))

    add("run_id", counts.get("run_id", ""))
    add("template", counts.get("template", "contacts"))
    add("gate_status", counts.get("gate_status", ""))
    add("gate_reason", counts.get("gate_reason", ""))
    add("companies_total", counts.get("companies_total", 0), "Unique catalog targets")
    add("companies_fetched", counts.get("companies_fetched", 0), "Homepage fetched successfully")
    add("companies_failed", counts.get("companies_failed", 0), "Homepage fetch failed or blocked")
    add(
        "input_rows_skipped",
        counts.get("input_rows_skipped", 0),
        "Missing/invalid/duplicate CSV rows",
    )
    add(
        "rows_beyond_limit",
        counts.get("rows_beyond_limit", 0),
        "Valid CSV rows not crawled because of --limit",
    )
    add("urls_fetched", counts.get("urls_fetched", 0), "Total HTML pages fetched")
    add("urls_failed", counts.get("urls_failed", 0), "Total page fetch failures (DLQ)")
    add("contacts_clean", counts.get("contacts_clean", clean_df.height))
    add("rows_new", counts.get("rows_new", 0), "New contact canonical ids")
    add("rows_updated", counts.get("rows_updated", 0), "Updated contact rows")
    add("rows_unchanged", counts.get("rows_unchanged", 0), "Unchanged contact rows")
    add("rows_quarantined", counts.get("rows_quarantined", 0), "Skipped or rejected records")
    add("rows_delisted", counts.get("rows_delisted", 0), "Delisted contacts this run")
    add(
        "personal_emails_dropped",
        counts.get("personal_emails_dropped", 0),
        "Own-domain non-role emails dropped at the edge (values not stored)",
    )
    add(
        "foreign_domain_emails_dropped",
        counts.get("foreign_domain_emails_dropped", 0),
        "Emails on other domains dropped at the edge (values not stored)",
    )
    add(
        "off_site_contacts_dropped",
        counts.get("off_site_contacts_dropped", 0),
        "Contacts found on pages outside the company site",
    )
    baseline = counts.get("baseline_median")
    add(
        "baseline_median",
        "none" if baseline is None else f"{float(baseline):g}",
        "7-day rolling median of successful contact counts",
    )
    if "contact_type" in clean_df.columns:
        contact_types = clean_df["contact_type"].to_list()
        add(
            "emails_clean",
            contact_types.count("email"),
            "Role/department emails on the company domain",
        )
        add("phones_clean", contact_types.count("phone"), "Validated E.164 phones")
    if "it_label" in clean_df.columns:
        labels = clean_df["it_label"].to_list()
        for label in ("IT_RELEVANT", "UNCERTAIN", "NON_IT"):
            add(f"it_label_{label.lower()}_contacts", labels.count(label), "IT classifier label")
    if "company_domain" in clean_df.columns:
        add(
            "companies_with_contacts",
            int(clean_df["company_domain"].n_unique()),
            "Distinct domains in Clean_Data",
        )
    add("clean_data_columns", clean_df.width, "Columns in Clean_Data sheet")
    add(
        "generated_at_utc",
        counts.get("generated_at_utc") or datetime.now(UTC).replace(microsecond=0).isoformat(),
    )
    return pl.DataFrame(rows, schema=list(SUMMARY_COLUMNS), orient="row")


def build_contacts_quality(clean_df: pl.DataFrame) -> pl.DataFrame:
    """Quality report: generic fill/null metrics plus contact-specific counts."""
    base = build_quality_profile(clean_df)
    extra_rows: list[tuple[str, str, str]] = []
    if "contact_type" in clean_df.columns:
        contact_types = clean_df["contact_type"].to_list()
        extra_rows.append(("email_contacts", "contact_type", str(contact_types.count("email"))))
        extra_rows.append(("phone_contacts", "contact_type", str(contact_types.count("phone"))))
    if "company_domain" in clean_df.columns:
        extra_rows.append(
            (
                "unique_company_domains",
                "company_domain",
                str(int(clean_df["company_domain"].n_unique())),
            )
        )
    if "is_primary" in clean_df.columns:
        primaries = clean_df["is_primary"].to_list()
        extra_rows.append(
            ("primary_contacts", "is_primary", str(sum(1 for item in primaries if item)))
        )
    if not extra_rows:
        return base
    extra = pl.DataFrame(extra_rows, schema=list(QUALITY_COLUMNS), orient="row")
    return pl.concat([base, extra], how="vertical")


def _safe_base_name(base_name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(base_name)).strip("._")
    return cleaned or "contacts_catalog"


def _validate_formats(formats: Sequence[str]) -> list[str]:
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
    return requested


def export_contacts_bundle(
    store: ContactRepository,
    run_id: str,
    run_counts: dict[str, Any],
    gate_status: str,
    output_dir: Path,
    base_name: str,
    formats: Sequence[str],
    *,
    domains: set[str] | None = None,
) -> list[Path]:
    """Export active contacts to the 5-tab workbook and requested tabular formats.

    ``domains`` limits Clean_Data to those company domains (niche runs sharing one
    Silver store); ``None`` exports every active contact.
    """
    requested = _validate_formats(formats)
    contacts = store.fetch_contacts(active_only=True)
    if domains is not None:
        contacts = [row for row in contacts if str(row.get("company_domain")) in domains]
    clean_df = build_clean_contacts_frame(contacts)
    change_df = build_change_log_frame(store.fetch_change_history(run_id))
    quarantine_df = build_quarantine_frame(store.fetch_quarantine(run_id))
    counts = dict(run_counts)
    counts.setdefault("run_id", run_id)
    counts["gate_status"] = gate_status
    summary_df = build_contacts_summary(counts, clean_df)
    quality_df = build_contacts_quality(clean_df)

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
                    change_df,
                    summary_df,
                    quality_df,
                    quarantine_df,
                    path,
                )
            )
        else:
            outputs.extend(export_clean_data_formats(clean_df, out_dir, safe_base, [fmt]))
    return outputs


__all__ = [
    "CHANGE_LOG_SCHEMA",
    "CONTACT_OUTPUT_SCHEMA",
    "QUARANTINE_OUTPUT_SCHEMA",
    "build_change_log_frame",
    "build_clean_contacts_frame",
    "build_contacts_quality",
    "build_contacts_summary",
    "build_quarantine_frame",
    "export_contacts_bundle",
]
