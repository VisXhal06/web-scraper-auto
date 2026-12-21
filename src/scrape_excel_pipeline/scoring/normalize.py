"""Value normalization for scoring: websites, emails, phones, company names, cells."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any

from scrape_excel_pipeline.contacts.normalize import (
    display_host,
    is_directory_or_social_host,
    normalize_website,
    registrable_root,
    url_host,
)
from scrape_excel_pipeline.contacts.policy import (
    PERSONAL_EMAIL_DROPPED,
    email_drop_reason,
    is_role_local_part,
)
from scrape_excel_pipeline.core.cleaner import clean_text
from scrape_excel_pipeline.core.cleaner import normalize_phone as _normalize_phone

FREE_MAIL_DOMAIN = "free_mail_domain"
# Free-mail / personal mailbox providers (registrable roots). The pipeline keeps only
# emails on the company's own domain, so these are never scored on either side.
# ``zoho.com`` is deliberately absent: businesses host their own mail there.
FREE_MAIL_ROOTS = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "ymail.com",
        "rocketmail.com",
        "outlook.com",
        "hotmail.com",
        "live.com",
        "msn.com",
        "rediffmail.com",
        "icloud.com",
        "me.com",
        "mac.com",
        "protonmail.com",
        "protonmail.ch",
        "proton.me",
        "pm.me",
        "zohomail.com",
        "zohomail.in",
        "aol.com",
    }
)
# Providers with many country variants (yahoo.co.in, hotmail.co.uk, outlook.in, ...).
FREE_MAIL_LABELS = frozenset({"yahoo", "hotmail", "outlook", "live"})

EMAIL_SHAPE_RE = re.compile(r"^[a-z0-9][a-z0-9._%+'-]*@[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}$")
E164_RE = re.compile(r"^\+[1-9]\d{6,14}$")

# Multi-value separators. Websites never split on "/" (it is part of a URL).
_MULTI_SPLIT_RE = re.compile(r"[,;|/\n\r]+")
_WEBSITE_SPLIT_RE = re.compile(r"[,;|\s]+")
_FLOAT_TAIL_RE = re.compile(r"^\+?\d+\.0+$")

# Only legal-entity suffixes are stripped, from the end of the name. Words such as
# "solutions" or "technologies" are kept: in a niche they tell companies apart.
_LEGAL_SUFFIXES: tuple[tuple[str, ...], ...] = (
    ("private", "limited"),
    ("pvt", "limited"),
    ("pvt", "ltd"),
    ("pte", "ltd"),
    ("private", "ltd"),
    ("limited",),
    ("ltd",),
    ("pvt",),
    ("private",),
    ("llp",),
    ("llc",),
    ("inc",),
    ("opc",),
    ("plc",),
    ("gmbh",),
    ("corp",),
)
_NAME_PUNCT_RE = re.compile(r"[^\w\s]+")


def clean_cell(raw: Any) -> str:
    """Clean one cell to text, dropping a single leading ``'`` added by formula-safe exports."""
    if raw is None:
        return ""
    if isinstance(raw, float) and raw.is_integer():
        raw = int(raw)
    text = clean_text(raw) or ""
    if text.startswith("'"):
        text = text[1:].strip()
    return text


def split_values(raw: Any, *, website: bool = False) -> list[str]:
    """Split a multi-value cell on ``, ; | /`` and newlines (websites: not on ``/``)."""
    text = clean_cell(raw) if not isinstance(raw, str) else raw
    if not text:
        return []
    pattern = _WEBSITE_SPLIT_RE if website else _MULTI_SPLIT_RE
    values: list[str] = []
    for part in pattern.split(text):
        cleaned = clean_cell(part)
        if cleaned and cleaned not in values:
            values.append(cleaned)
    return values


def website_root(raw: Any) -> str:
    """Registrable root of a website or bare domain; ``""`` for invalid/social/directory."""
    text = clean_cell(raw)
    if not text or "@" in text:
        return ""
    url = normalize_website(text)
    if not url:
        return ""
    host = display_host(url_host(url))
    if not host or is_directory_or_social_host(host):
        return ""
    return registrable_root(host)


def normalize_email(raw: Any) -> str:
    """Lowercase/strip an email cell (``mailto:``, angle brackets); shape is not checked."""
    text = clean_cell(raw).casefold()
    if text.startswith("mailto:"):
        text = text[len("mailto:") :]
    text = text.split("?", 1)[0]
    return text.strip().strip("<>()[]\"'").rstrip(".")


def is_valid_email(value: str) -> bool:
    return bool(EMAIL_SHAPE_RE.match(value))


def is_free_mail_domain(domain: str) -> bool:
    """True when ``domain``'s registrable root is a free-mail provider."""
    root = registrable_root(domain.strip().casefold().rstrip("."))
    if not root:
        return False
    return root in FREE_MAIL_ROOTS or root.split(".", 1)[0] in FREE_MAIL_LABELS


def email_exclusion_reason(email: str, roots: Iterable[str]) -> str | None:
    """Why a well-formed email is excluded from scoring (``None`` = scorable).

    Free-mail domains first (also without any root to compare against), then the
    contacts PII policy (role mailbox on an own root). Without roots only the
    role-mailbox check applies.
    """
    domain = email.rpartition("@")[2]
    if is_free_mail_domain(domain):
        return FREE_MAIL_DOMAIN
    site_roots = {root for root in roots if root}
    if site_roots:
        return email_drop_reason(email, site_roots)
    local = email.rpartition("@")[0]
    return None if is_role_local_part(local) else PERSONAL_EMAIL_DROPPED


def normalize_phone(raw: Any, region: str = "IN") -> str | None:
    """E.164 via phonenumbers, or ``None`` when the value is not a valid number."""
    text = clean_cell(raw)
    if not text:
        return None
    if _FLOAT_TAIL_RE.match(text):
        text = text.split(".", 1)[0]
    if text.isdigit() and len(text) > 10 and not text.startswith("0"):
        # Spreadsheet cells often lose the "+" of a country code (919876543210).
        plus = _normalize_phone("+" + text, region)
        if plus:
            return plus
    return _normalize_phone(text, region)


def is_valid_e164(value: str) -> bool:
    return bool(E164_RE.match(value)) and _normalize_phone(value, "ZZ") == value


def normalize_company_name(raw: Any) -> str:
    """Lowercase, ``&`` -> ``and``, drop punctuation, strip trailing legal suffixes only."""
    text = clean_cell(raw).casefold().replace("&", " and ")
    text = _NAME_PUNCT_RE.sub(" ", text)
    tokens = text.split()
    changed = True
    while changed and tokens:
        changed = False
        for suffix in _LEGAL_SUFFIXES:
            size = len(suffix)
            if len(tokens) > size and tuple(tokens[-size:]) == suffix:
                tokens = tokens[:-size]
                changed = True
                break
    return " ".join(tokens)


def normalize_label(raw: Any) -> str:
    return " ".join(clean_cell(raw).casefold().replace("_", " ").split())
