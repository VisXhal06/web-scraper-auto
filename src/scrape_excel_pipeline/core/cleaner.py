"""Deterministic text, price, date, phone, and URL cleaning (zero LLM calls)."""

from __future__ import annotations

import html
import math
import re
import unicodedata
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import dateparser
import ftfy
import phonenumbers
from price_parser import Price
from w3lib.url import canonicalize_url

# XML 1.0 illegal control bytes crash XlsxWriter/openpyxl or corrupt XLSX XML.
XML_ILLEGAL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
# Invisible formatting code points. Deliberately preserves U+200D ZWJ because it
# carries meaning in emoji sequences and Indic conjuncts.
INVISIBLE_UNICODE_RE = re.compile(r"[\u200b\u200c\u200e\u200f\u2060\ufeff]")
WHITESPACE_RE = re.compile(r"\s+")
NULL_SENTINELS = frozenset({"", "n/a", "na", "null", "none", "-", "--", "tbd", "not available"})

TRACKING_PARAMS = frozenset(
    {
        "gclid",
        "fbclid",
        "msclkid",
        "mc_cid",
        "mc_eid",
        "igshid",
        "yclid",
        "dclid",
        "ref_src",
    }
)

CURRENCY_SYMBOL_MAP = {
    "₹": "INR",
    "rs": "INR",
    "rs.": "INR",
    "inr": "INR",
    "$": "USD",
    "us$": "USD",
    "usd": "USD",
    "€": "EUR",
    "eur": "EUR",
    "£": "GBP",
    "gbp": "GBP",
    "¥": "JPY",
    "jpy": "JPY",
    "a$": "AUD",
    "aud": "AUD",
    "c$": "CAD",
    "cad": "CAD",
    "s$": "SGD",
    "sgd": "SGD",
    "aed": "AED",
    "sar": "SAR",
}

_CUE = r"(?P<cue>US\$|A\$|C\$|S\$|₹|Rs\.?|INR|\$|€|£|¥|AED)"
_SCALE_UNIT = r"(?P<unit>crores?|cr\.?|lakhs?|lacs?|l\b)"
# Branch 1: currency cue + amount + scale (bare "L" allowed only here).
CURRENCY_SCALE_RE = re.compile(
    _CUE + r"\s*(?P<num>\d[\d,]*(?:\.\d+)?)\s*" + _SCALE_UNIT,
    re.IGNORECASE,
)
# Branch 2: bare amount + explicit scale word; "2 L" (litres) never matches.
WORD_SCALE_RE = re.compile(
    r"(?<![\d.])(?P<num>\d[\d,]*(?:\.\d+)?)\s*(?P<unit>crores?|cr\.?|lakhs?|lacs?)\b",
    re.IGNORECASE,
)
VOLUME_OR_UNIT_RE = re.compile(
    r"^\s*\d+(?:[.,]\d+)?\s*(?:l|ml|litres?|liters?|kg|kgs|g|gm|gms|pcs?|pieces?|units?|pack)\b",
    re.IGNORECASE,
)
# "12.5k" or "3M" are abbreviated counts, not catalog prices.
ABBREVIATED_UNIT_RE = re.compile(r"\d\s*[kKmM]\b")
NEGATIVE_PRICE_RE = re.compile(r"^[^\d]{0,8}[-\u2212][^\d]{0,8}\d")
# Strip digit-grouping commas: Indian 2-2-3 ("12,34,567.50") and Western forms.
GROUPING_COMMA_RE = re.compile(r"(?<=\d),(?=\d{2,3}(?:,|\.\d{1,3}\b|\b))")
# "12.5k" is not a price; never feed abbreviated values to price-parser.
_PLAIN_NUMBER_CHECK = re.compile(r"\d")


def clean_text(raw: Any) -> str | None:
    """Repair, normalize, de-invisibilize, and whitespace-collapse one text value."""
    if raw is None:
        return None
    text = raw if isinstance(raw, str) else str(raw)
    if not text:
        return None
    text = ftfy.fix_text(text)
    text = html.unescape(text)
    text = unicodedata.normalize("NFKC", text)
    text = XML_ILLEGAL_RE.sub("", text)
    text = INVISIBLE_UNICODE_RE.sub("", text)
    text = WHITESPACE_RE.sub(" ", text).strip()
    if text.casefold() in NULL_SENTINELS:
        return None
    return text or None


def clean_extra_value(value: Any) -> Any:
    """Recursively clean arbitrary adapter output into JSON-friendly values."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return clean_text(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, item in value.items():
            clean_key = clean_text(key)
            if clean_key is None:
                continue
            cleaned[clean_key] = clean_extra_value(item)
        return cleaned
    if isinstance(value, (list, tuple, set)):
        return [clean_extra_value(item) for item in value]
    return clean_text(value)


def _currency_from_text(cue: str | None, *, default: str | None = None) -> str | None:
    if cue is None:
        return default
    key = WHITESPACE_RE.sub("", str(cue)).casefold().strip(".,")
    if key in CURRENCY_SYMBOL_MAP:
        return CURRENCY_SYMBOL_MAP[key]
    key_with_dot = f"{key}."
    if key_with_dot in CURRENCY_SYMBOL_MAP:
        return CURRENCY_SYMBOL_MAP[key_with_dot]
    code = key.upper()
    if len(code) == 3 and code.isalpha():
        return code
    return default


def _scale_multiplier(unit: str) -> Decimal:
    lowered = unit.casefold()
    if lowered.startswith("cr"):
        return Decimal("10000000")
    return Decimal("100000")


def _strip_grouping_commas(text: str) -> str:
    return GROUPING_COMMA_RE.sub("", text)


def parse_price_robust(
    raw: Any, default_currency: str = "INR"
) -> tuple[Decimal | None, str | None]:
    """Parse Indian/Western price strings into ``(Decimal amount, ISO-4217 code)``."""
    text = clean_text(raw)
    if text is None:
        return None, None
    fallback_currency = (default_currency or "INR").strip().upper()
    if len(fallback_currency) != 3 or not fallback_currency.isalpha():
        fallback_currency = "INR"

    currency_match = CURRENCY_SCALE_RE.search(text)
    if currency_match:
        number = _strip_grouping_commas(currency_match.group("num")).replace(",", "")
        try:
            amount = Decimal(number) * _scale_multiplier(currency_match.group("unit"))
        except InvalidOperation:
            return None, None
        currency = _currency_from_text(currency_match.group("cue"), default=fallback_currency)
        return _finalize_price(amount, currency)

    word_match = WORD_SCALE_RE.search(text)
    if word_match:
        number = _strip_grouping_commas(word_match.group("num")).replace(",", "")
        try:
            amount = Decimal(number) * _scale_multiplier(word_match.group("unit"))
        except InvalidOperation:
            return None, None
        return _finalize_price(amount, fallback_currency)

    if VOLUME_OR_UNIT_RE.match(text) or NEGATIVE_PRICE_RE.match(text):
        return None, None
    if ABBREVIATED_UNIT_RE.search(text):
        return None, None
    if not _PLAIN_NUMBER_CHECK.search(text):
        return None, None

    normalized = _strip_grouping_commas(text)
    price = Price.fromstring(normalized)
    if price.amount is None:
        return None, None
    currency = _currency_from_text(price.currency, default=fallback_currency)
    try:
        amount = price.amount if isinstance(price.amount, Decimal) else Decimal(str(price.amount))
    except InvalidOperation:
        return None, None
    return _finalize_price(amount, currency)


def _finalize_price(amount: Decimal, currency: str | None) -> tuple[Decimal | None, str | None]:
    if not amount.is_finite() or amount < 0:
        return None, None
    return amount, currency


def parse_date_anchored(
    raw: Any, fetched_at_utc: datetime, date_order: str = "DMY"
) -> datetime | None:
    """Parse a date/text relative to ``fetched_at_utc`` and return UTC-aware datetime."""
    text = clean_text(raw)
    if text is None:
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None or raw.utcoffset() is None:
            return raw.replace(tzinfo=UTC)
        return raw.astimezone(UTC)
    base = fetched_at_utc
    if base.tzinfo is None or base.utcoffset() is None:
        base = base.replace(tzinfo=UTC)
    base = base.astimezone(UTC)
    order = date_order.upper() if date_order.upper() in {"DMY", "MDY", "YMD"} else "DMY"
    parsed = dateparser.parse(
        text,
        settings={
            "RELATIVE_BASE": base,
            "TIMEZONE": "UTC",
            "TO_TIMEZONE": "UTC",
            "DATE_ORDER": order,
            "RETURN_AS_TIMEZONE_AWARE": True,
            "PREFER_DAY_OF_MONTH": "first",
        },
    )
    if parsed is None:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def normalize_phone(raw: Any, default_region: str = "IN") -> str | None:
    """Return E.164 phone number or ``None`` when the input is not valid."""
    text = clean_text(raw)
    if text is None:
        return None
    try:
        number = phonenumbers.parse(text, default_region)
    except phonenumbers.NumberParseException:
        return None
    if not phonenumbers.is_valid_number(number):
        return None
    return phonenumbers.format_number(number, phonenumbers.PhoneNumberFormat.E164)


def canonicalize_external_url(url: Any) -> str:
    """Canonicalize an external http(s) URL and strip tracking parameters."""
    if not isinstance(url, str):
        return ""
    text = clean_text(url)
    if not text:
        return ""
    try:
        parts = urlsplit(text)
    except ValueError:
        return ""
    if parts.scheme.lower() not in {"http", "https"} or not parts.netloc:
        return ""
    host = (parts.hostname or "").lower().rstrip(".")
    if not host:
        return ""
    port = parts.port
    if port and not (
        (parts.scheme.lower() == "http" and port == 80)
        or (parts.scheme.lower() == "https" and port == 443)
    ):
        netloc = f"{host}:{port}"
    else:
        netloc = host
    pairs = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        lowered = key.casefold()
        if lowered in TRACKING_PARAMS or lowered.startswith("utm_"):
            continue
        pairs.append((key, value))
    pairs.sort(key=lambda item: (item[0], item[1]))
    query = urlencode(pairs, doseq=True)
    rebuilt = urlunsplit((parts.scheme.lower(), netloc, parts.path or "/", query, ""))
    return canonicalize_url(rebuilt, keep_blank_values=True, keep_fragments=False)
