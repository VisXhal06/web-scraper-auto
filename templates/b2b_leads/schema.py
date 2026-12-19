"""B2B leads template model."""

from __future__ import annotations

from scrape_excel_pipeline.models import CleanRecord


class LeadRecord(CleanRecord):
    """A company lead: core title is the company name; extras hold firmographics."""

    description: str | None = None


RECORD_MODEL = LeadRecord
