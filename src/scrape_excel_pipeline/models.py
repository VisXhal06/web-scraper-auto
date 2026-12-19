"""Shared data contracts: parse outcome, validated record model, row hashing."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from w3lib.url import canonicalize_url

# Core fields persisted in dedicated SQLite columns. Everything else returned by
# a validated record model is packed into ``extra_attributes`` JSON.
CORE_FIELDS: tuple[str, ...] = (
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
)

# Raw-record keys reserved for the cleaning layer; any other top-level key is
# treated as an extra attribute by adapters that emit flat dicts.
RESERVED_RAW_KEYS: frozenset[str] = frozenset(
    {
        "source_url",
        "fetched_at_utc",
        "adapter_name",
        "title_raw",
        "price_raw",
        "posted_raw",
        "sku_raw",
        "extra",
    }
)


@dataclass(frozen=True)
class ParseOutcome:
    """Pure result of parsing one fetched page: records + optional next-page URLs."""

    records: list[dict[str, Any]] = field(default_factory=list)
    next_urls: list[str] = field(default_factory=list)


def utcnow() -> datetime:
    """Single timezone-aware clock helper used across the pipeline."""
    return datetime.now(UTC)


def compute_canonical_id(sku: str | None, canonical_url: str) -> str:
    """Deterministic 16-hex id from normalized SKU, falling back to the canonical URL."""
    basis = (sku or "").strip() or (canonical_url or "").strip()
    if not basis:
        raise ValueError("Cannot compute canonical_id without sku or source_url")
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]


def require_utc(value: Any, field_name: str = "datetime") -> datetime | None:
    """Validate an aware datetime and normalise it to UTC."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        raise ValueError(f"{field_name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(UTC)


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def split_core_and_extra(record: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Separate core columns from extra attributes."""
    core = {key: record[key] for key in CORE_FIELDS if key in record}
    extra = {key: value for key, value in record.items() if key not in set(CORE_FIELDS)}
    return core, extra


def compute_row_hash(core: dict[str, Any], extra: dict[str, Any]) -> str:
    """Stable SHA-256 over core fields + extra attributes for change detection."""
    payload = {"core": _json_safe(core), "extra": _json_safe(extra)}
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class CleanRecord(BaseModel):
    """Validated Silver row. Extra keys become JSON extra_attributes."""

    model_config = ConfigDict(extra="allow", str_strip_whitespace=False)

    canonical_id: str = Field(default="", min_length=1, max_length=64)
    source_url: str
    adapter_name: str = ""
    sku: str | None = None
    title: str = Field(min_length=1)
    price_amount: Decimal | None = None
    price_currency: str | None = None
    posted_at_utc: datetime | None = None
    fetched_at_utc: datetime
    price_raw: str | None = None
    posted_raw: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _prepare(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        values = dict(data)
        if "source_url" in values and isinstance(values["source_url"], str):
            values["source_url"] = canonicalize_url(values["source_url"].strip())
        if not values.get("canonical_id"):
            values["canonical_id"] = compute_canonical_id(
                values.get("sku") if isinstance(values.get("sku"), str) else None,
                str(values.get("source_url") or ""),
            )
        return values

    @field_validator("source_url")
    @classmethod
    def _source_url_valid(cls, value: str) -> str:
        if not (value.startswith("http://") or value.startswith("https://")):
            raise ValueError("source_url must be an absolute http(s) URL")
        return value

    @field_validator("canonical_id")
    @classmethod
    def _canonical_id_valid(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("canonical_id is required")
        return cleaned

    @field_validator("sku", "price_raw", "posted_raw", mode="before")
    @classmethod
    def _optional_text(cls, value: Any) -> str | None:
        if value is None:
            return None
        text = str(value)
        return text if text != "" else None

    @field_validator("title")
    @classmethod
    def _title_valid(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("title must not be blank")
        return value.strip()

    @field_validator("price_amount", mode="before")
    @classmethod
    def _price_amount_valid(cls, value: Any) -> Decimal | None:
        if value is None or value == "":
            return None
        if isinstance(value, bool):
            raise ValueError("price_amount must be numeric")
        try:
            amount = value if isinstance(value, Decimal) else Decimal(str(value))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError("price_amount must be numeric") from exc
        if not amount.is_finite():
            raise ValueError("price_amount must be finite")
        if amount < 0:
            raise ValueError("price_amount must be non-negative")
        return amount

    @field_validator("price_currency", mode="before")
    @classmethod
    def _currency_valid(cls, value: Any) -> str | None:
        if value is None or value == "":
            return None
        currency = str(value).strip().upper()
        if len(currency) != 3 or not currency.isalpha():
            raise ValueError("price_currency must be a 3-letter ISO-4217 code")
        return currency

    @field_validator("posted_at_utc", "fetched_at_utc", mode="before")
    @classmethod
    def _datetime_valid(cls, value: Any, info: Any) -> datetime | None:
        return require_utc(value, info.field_name)

    @model_validator(mode="after")
    def _price_pair(self) -> CleanRecord:
        if (self.price_amount is None) != (self.price_currency is None):
            raise ValueError("price_amount and price_currency must both be present or both absent")
        return self


def record_to_dict(model: CleanRecord) -> dict[str, Any]:
    """Dump a validated model while keeping Decimal/datetime objects intact."""
    return model.model_dump()
