"""E-commerce template record model: a product must have a valid price."""

from __future__ import annotations

from decimal import Decimal

from pydantic import Field

from scrape_excel_pipeline.models import CleanRecord


class EcommerceRecord(CleanRecord):
    """Requires a parsed non-negative price amount and ISO currency code."""

    price_amount: Decimal = Field(ge=0)
    price_currency: str = Field(min_length=3, max_length=3)


RECORD_MODEL = EcommerceRecord
