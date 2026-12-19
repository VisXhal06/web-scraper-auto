"""Jobs template model: company required and salary range must be coherent."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from pydantic import Field, field_validator, model_validator

from scrape_excel_pipeline.models import CleanRecord


class JobRecord(CleanRecord):
    company: str = Field(min_length=1)
    salary_min: Decimal | None = None
    salary_max: Decimal | None = None
    salary_currency: str | None = None
    salary_unit: str | None = None

    @field_validator("salary_min", "salary_max", mode="before")
    @classmethod
    def _salary_numeric(cls, value: Any) -> Any:
        if value is None or value == "":
            return None
        return value

    @field_validator("company")
    @classmethod
    def _company_not_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("company must not be blank")
        return cleaned

    @model_validator(mode="after")
    def _salary_range(self) -> JobRecord:
        if (
            self.salary_min is not None
            and self.salary_max is not None
            and self.salary_max < self.salary_min
        ):
            raise ValueError("salary_max must be >= salary_min")
        return self


RECORD_MODEL = JobRecord
