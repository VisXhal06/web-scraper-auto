"""CSV catalog ingestion, URL normalization, and per-domain deduplication."""

from __future__ import annotations

import csv
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scrape_excel_pipeline.contacts.normalize import (
    display_host,
    is_directory_or_social_host,
    normalize_website,
    registrable_root,
    url_host,
)
from scrape_excel_pipeline.core.cleaner import clean_text

REQUIRED_COLUMNS: tuple[str, ...] = ("company_name", "company_website", "website_title")


@dataclass(frozen=True)
class CompanyTarget:
    """One validated, unique company website to crawl."""

    company_name: str
    website_url: str
    domain: str
    root: str
    website_title: str = ""
    row_number: int = 0


@dataclass(frozen=True)
class SkippedRow:
    """One CSV row dropped before fetching, kept for quarantine/audit."""

    row_number: int
    company_name: str
    website_raw: str
    reason: str
    duplicate_of: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_number": self.row_number,
            "company_name": self.company_name,
            "company_website": self.website_raw,
            "reason": self.reason,
            "duplicate_of": self.duplicate_of,
        }


@dataclass
class Catalog:
    """Parsed CSV input with targets and skip accounting."""

    path: Path
    targets: list[CompanyTarget] = field(default_factory=list)
    skipped: list[SkippedRow] = field(default_factory=list)
    total_rows: int = 0
    rows_with_website_raw: int = 0
    limited_rows: int = 0

    @property
    def skip_counts(self) -> dict[str, int]:
        return dict(Counter(row.reason for row in self.skipped))

    @property
    def profile(self) -> dict[str, Any]:
        return {
            "total_rows": self.total_rows,
            "rows_with_website_raw": self.rows_with_website_raw,
            "targets": len(self.targets),
            "skip_counts": self.skip_counts,
            "limited_rows": self.limited_rows,
        }


def load_catalog(csv_path: Path | str, *, limit: int | None = None) -> Catalog:
    """Load the company CSV, normalize websites, and deduplicate by domain.

    Required columns: ``company_name``, ``company_website``, ``website_title``.
    Rows with missing/invalid websites, directory/social links, or duplicate
    domains are recorded as skipped. ``limit`` bounds the number of unique
    targets fetched while still reading and profiling the full CSV.
    """
    path = Path(csv_path)
    if not path.is_file():
        raise FileNotFoundError(f"Input CSV not found: {path}")
    if limit is not None and limit < 1:
        raise ValueError("limit must be >= 1 when provided")

    catalog = Catalog(path=path)
    seen_domains: dict[str, int] = {}

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = [str(name).strip() for name in (reader.fieldnames or [])]
        missing = [column for column in REQUIRED_COLUMNS if column not in fieldnames]
        if missing:
            raise ValueError(
                f"CSV is missing required column(s): {', '.join(missing)}; "
                f"found: {', '.join(fieldnames)}"
            )
        for row_number, raw_row in enumerate(reader, start=2):
            catalog.total_rows += 1
            row = {str(key).strip(): value for key, value in raw_row.items() if key is not None}
            company_name = clean_text(row.get("company_name")) or ""
            raw_website = row.get("company_website")
            website_raw = str(raw_website).strip() if raw_website is not None else ""
            website_title = clean_text(row.get("website_title")) or ""
            if website_raw:
                catalog.rows_with_website_raw += 1
            if not company_name:
                catalog.skipped.append(
                    SkippedRow(row_number, "", website_raw, "missing_company_name")
                )
                continue
            if not website_raw:
                catalog.skipped.append(SkippedRow(row_number, company_name, "", "missing_website"))
                continue
            website_url = normalize_website(website_raw)
            if not website_url:
                catalog.skipped.append(
                    SkippedRow(row_number, company_name, website_raw, "invalid_website")
                )
                continue
            domain = display_host(url_host(website_url))
            if not domain:
                catalog.skipped.append(
                    SkippedRow(row_number, company_name, website_raw, "invalid_website")
                )
                continue
            if is_directory_or_social_host(domain):
                catalog.skipped.append(
                    SkippedRow(row_number, company_name, website_raw, "directory_or_social")
                )
                continue
            root = registrable_root(domain)
            if not root:
                catalog.skipped.append(
                    SkippedRow(row_number, company_name, website_raw, "invalid_website")
                )
                continue
            if domain in seen_domains:
                catalog.skipped.append(
                    SkippedRow(
                        row_number,
                        company_name,
                        website_raw,
                        "duplicate_domain",
                        duplicate_of=seen_domains[domain],
                    )
                )
                continue
            if limit is not None and len(catalog.targets) >= limit:
                catalog.limited_rows += 1
                catalog.skipped.append(SkippedRow(row_number, company_name, website_raw, "limited"))
                continue
            seen_domains[domain] = row_number
            catalog.targets.append(
                CompanyTarget(
                    company_name=company_name,
                    website_url=website_url,
                    domain=domain,
                    root=root,
                    website_title=website_title,
                    row_number=row_number,
                )
            )
    return catalog


__all__ = [
    "Catalog",
    "CompanyTarget",
    "REQUIRED_COLUMNS",
    "SkippedRow",
    "load_catalog",
]
