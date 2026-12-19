"""Starter record model. Rename and extend fields for your template."""

from __future__ import annotations

from scrape_excel_pipeline.models import CleanRecord


class StarterRecord(CleanRecord):
    """Base record: title is required; price is optional unless overridden."""


RECORD_MODEL = StarterRecord
