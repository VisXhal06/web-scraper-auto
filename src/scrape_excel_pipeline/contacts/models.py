"""Pydantic v2 row gates for company profiles and contact rows."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_EMAIL_SHAPE_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,24}$")
_PHONE_SHAPE_RE = re.compile(r"^\+\d{8,15}$")


def _require_utc(value: Any, name: str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def canonical_contact_id(domain: str, contact_type: str, value: str) -> str:
    """Deterministic 16-hex Silver primary key for one domain contact."""
    basis = f"{domain.strip().lower()}|{contact_type.strip().lower()}|{value.strip()}"
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]


class ContactRow(BaseModel):
    """Validated Silver contact export row. Invalid rows never reach Silver."""

    model_config = ConfigDict(extra="allow")

    canonical_id: str = Field(min_length=1, max_length=64)
    company_domain: str = Field(min_length=1, max_length=253)
    company_name: str = Field(min_length=1, max_length=500)
    website_url: str = Field(min_length=1, max_length=2048)
    source_url: str = Field(min_length=1, max_length=2048)
    contact_type: Literal["email", "phone"]
    contact_value: str = Field(min_length=3, max_length=320)
    is_primary: bool = False
    confidence: float = Field(ge=0.0, le=1.0)
    methods: list[str] = Field(min_length=1)
    sources: list[str] = Field(min_length=1)
    context: str = ""
    it_label: str = "UNCERTAIN"
    it_score: int = 0
    it_evidence: list[str] = Field(default_factory=list)
    fetched_at_utc: datetime

    @field_validator("company_domain")
    @classmethod
    def _domain_shape(cls, value: str) -> str:
        cleaned = value.strip().lower().rstrip(".")
        if not cleaned or " " in cleaned or "/" in cleaned or ":" in cleaned:
            raise ValueError("company_domain must be a bare hostname")
        return cleaned

    @field_validator("website_url", "source_url")
    @classmethod
    def _url_shape(cls, value: str) -> str:
        cleaned = value.strip()
        if not (cleaned.startswith("https://") or cleaned.startswith("http://")):
            raise ValueError("URL must be absolute http(s)")
        if any(ch.isspace() for ch in cleaned):
            raise ValueError("URL must not contain whitespace")
        return cleaned

    @field_validator("methods", "sources")
    @classmethod
    def _non_empty_strings(cls, values: list[str]) -> list[str]:
        cleaned = [str(item).strip() for item in values if str(item).strip()]
        if not cleaned:
            raise ValueError("list must contain at least one non-empty value")
        return cleaned

    @field_validator("fetched_at_utc", mode="before")
    @classmethod
    def _fetched_utc(cls, value: Any) -> datetime:
        return _require_utc(value, "fetched_at_utc")

    @model_validator(mode="after")
    def _contact_value_shape(self) -> ContactRow:
        if self.contact_type == "email":
            if not _EMAIL_SHAPE_RE.match(self.contact_value):
                raise ValueError("invalid email contact_value")
            local, _, domain = self.contact_value.partition("@")
            if (
                not local
                or not domain
                or local.startswith(".")
                or local.endswith(".")
                or ".." in local
                or self.contact_value != self.contact_value.lower()
            ):
                raise ValueError(
                    "email contact_value must be normalized lowercase without dot issues"
                )
        elif not _PHONE_SHAPE_RE.match(self.contact_value):
            raise ValueError("phone contact_value must be E.164 (+ and 8-15 digits)")
        if not self.canonical_id.strip():
            raise ValueError("canonical_id must not be blank")
        return self


class CompanyRow(BaseModel):
    """Validated Silver company crawl summary."""

    model_config = ConfigDict(extra="allow")

    domain: str = Field(min_length=1, max_length=253)
    company_name: str = Field(min_length=1, max_length=500)
    website_url: str = Field(min_length=1, max_length=2048)
    source_url: str = Field(min_length=1, max_length=2048)
    crawl_status: Literal["fetched", "partial", "failed"]
    pages_fetched: int = Field(ge=0, le=50)
    it_label: str
    it_score: int = 0
    it_evidence: list[str] = Field(default_factory=list)
    primary_email: str | None = None
    primary_phone: str | None = None
    email_count: int = Field(default=0, ge=0)
    phone_count: int = Field(default=0, ge=0)
    fetched_at_utc: datetime

    @field_validator("domain")
    @classmethod
    def _domain_shape(cls, value: str) -> str:
        cleaned = value.strip().lower().rstrip(".")
        if not cleaned or any(ch in cleaned for ch in " /:"):
            raise ValueError("domain must be a bare hostname")
        return cleaned

    @field_validator("website_url", "source_url")
    @classmethod
    def _url_shape(cls, value: str) -> str:
        cleaned = value.strip()
        if not (cleaned.startswith("https://") or cleaned.startswith("http://")):
            raise ValueError("URL must be absolute http(s)")
        return cleaned

    @field_validator("fetched_at_utc", mode="before")
    @classmethod
    def _fetched_utc(cls, value: Any) -> datetime:
        return _require_utc(value, "fetched_at_utc")


def validation_error_summary(exc: Any) -> str:
    """Compact deterministic text for quarantine_log.error_reason."""
    errors = getattr(exc, "errors", None)
    if callable(errors):
        try:
            parts = []
            for item in errors(include_url=False):
                loc = ".".join(str(part) for part in item.get("loc", ()))
                parts.append(f"{loc}: {item.get('msg', 'invalid')}")
            if parts:
                return "; ".join(parts)[:1000]
        except Exception:  # pragma: no cover - defensive formatting
            pass
    return str(exc)[:1000]


__all__ = ["CompanyRow", "ContactRow", "canonical_contact_id", "validation_error_summary"]
