"""PII edge policy for contact enrichment (applied before Bronze, Silver, or export).

Lawful basis: legitimate interest in *organisational* B2B contact points that a
company publishes on its own public website. Personal data is dropped at the edge:

- Emails are kept only when the local part is exactly a generic role/department
  mailbox (``info``, ``sales``, ``careers`` ...) AND the email domain's registrable
  root is one of the company's own site roots. Every other own-domain email is
  treated as personal (``personal_email_dropped``); off-domain emails are dropped as
  ``foreign_domain_email_dropped``. Dropped values are only counted, never stored.
- Phones/WhatsApp numbers are kept only when published on the company's own site
  (existing extraction rules: tel/WhatsApp links, data attributes, JSON-LD, and
  context-gated visible text). They are business contact points of the organisation.
- Free-text context windows and archived raw HTML are scrubbed so a dropped email
  cannot leak through a neighbouring kept contact or the Bronze archive.

All functions here are pure: no I/O, no logging, no global mutable state.
"""

from __future__ import annotations

import hashlib
import html as html_lib
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from urllib.parse import unquote

from scrape_excel_pipeline.contacts.extract import (
    _EMAIL_ROLE_PRIORITY,
    _NON_EMAIL_TLDS,
    ContactEvidence,
    PageExtraction,
    _decode_cfemail,
)
from scrape_excel_pipeline.contacts.normalize import display_host, registrable_root, url_host

PERSONAL_EMAIL_DROPPED = "personal_email_dropped"
FOREIGN_DOMAIN_EMAIL_DROPPED = "foreign_domain_email_dropped"
OFF_SITE_SOURCE_DROPPED = "off_site_source_dropped"
EMAIL_REDACTED = "[email-redacted]"

# Exact local parts only: prefix matching would let ``sales.john`` or ``hr.priya``
# through as role mailboxes. Titles of single individuals (ceo, director, founder)
# are deliberately excluded because they identify one natural person.
ROLE_EMAIL_LOCALS: frozenset[str] = frozenset(_EMAIL_ROLE_PRIORITY) | frozenset(
    {
        "enquiries",
        "inquiries",
        "contactus",
        "contact-us",
        "contact_us",
        "help",
        "helpdesk",
        "service",
        "services",
        "customerservice",
        "customer.service",
        "customercare",
        "customer.care",
        "care",
        "feedback",
        "jobs",
        "career",
        "recruitment",
        "hiring",
        "talent",
        "press",
        "media",
        "pr",
        "partners",
        "partnerships",
        "partner",
        "events",
        "training",
        "finance",
        "accounting",
        "invoices",
        "payments",
        "purchase",
        "procurement",
        "orders",
        "bookings",
        "booking",
        "reservations",
        "legal",
        "privacy",
        "compliance",
        "security",
        "webmaster",
        "mail",
        "email",
        "general",
        "reception",
        "frontdesk",
        "projects",
        "salesteam",
        "sales-team",
        "supportteam",
        "support-team",
        "biz",
        "bd",
        "bizdev",
        "export",
        "exports",
        "quotes",
        "quote",
        "rfq",
        "tech",
        "technical",
        "it",
        "ops",
        "operations",
        "management",
        "hrd",
        "humanresources",
        "people",
    }
)

# Escape sequences an address may be written in: %XX, &#NN; / &#xHH; / &name;,
# JavaScript/JSON \uXXXX and \xHH. Redaction is anchored on every "@" form: from
# each one it scans left over local-part units and right over domain units (each
# escape sequence counts as one unit, at most 400 units per side), decodes the
# span, and decides keep/drop on the decoded address. Scanning is bounded per "@",
# so long escape runs in large pages stay linear.
_MAX_UNITS = 400
_AT_FIND_RE = re.compile(
    r"@|%(?:25)*40|&\#0*64(?![0-9]);?|&\#[xX]0*40(?![0-9A-Fa-f]);?|&commat;|\\u0040|\\x40"
    r"|[ \t]{0,5}[\[\(\{][ \t]{0,3}at[ \t]{0,3}[\]\)\}][ \t]{0,5}",
    re.IGNORECASE,
)
_DOMAIN_UNIT_RE = re.compile(
    r"(?:[A-Za-z0-9.\-]"
    r"|%[0-9A-Fa-f]{2}"
    r"|&\#[0-9]{1,7}(?![0-9]);?"
    r"|&\#[xX][0-9A-Fa-f]{1,6}(?![0-9A-Fa-f]);?"
    r"|&[A-Za-z][A-Za-z0-9]{1,31};"
    r"|\\u[0-9A-Fa-f]{4}"
    r"|\\x[0-9A-Fa-f]{2}"
    r"|[ \t]{0,5}[\[\(\{][ \t]{0,3}dot[ \t]{0,3}[\]\)\}][ \t]{0,5})",
    re.IGNORECASE,
)
_ENTITY_TAIL_RE = re.compile(
    r"&(?:\#[0-9]{1,7}|\#[xX][0-9A-Fa-f]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});\Z"
)
_NUMERIC_ENTITY_NO_SEMI_RE = re.compile(r"&\#(?:[0-9]{1,7}|[xX][0-9A-Fa-f]{1,6})\Z")
_LOCAL_LITERALS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._+-'")
_HEX = frozenset("0123456789abcdefABCDEF")
_JS_ESCAPE_RE = re.compile(r"\\u([0-9A-Fa-f]{4})|\\x([0-9A-Fa-f]{2})")
_AT_NORMALIZE_RE = re.compile(r"\s*[\[\(\{]\s*at\s*[\]\)\}]\s*", re.IGNORECASE)
_DOT_NORMALIZE_RE = re.compile(r"\s*[\[\(\{]\s*dot\s*[\]\)\}]\s*", re.IGNORECASE)
_DECODED_EMAIL_RE = re.compile(
    r"[a-z0-9](?:[a-z0-9._+\-']*[a-z0-9])?@(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,24}"
    r"(?![a-z0-9-])"
)


def _local_unit_before(text: str, end: int) -> int:
    """Length of the local-part unit ending at ``end`` (0 when there is none)."""
    if end <= 0:
        return 0
    if end >= 3 and text[end - 3] == "%" and text[end - 2] in _HEX and text[end - 1] in _HEX:
        return 3
    if (
        end >= 6
        and text[end - 6 : end - 4] in ("\\u", "\\U")
        and all(ch in _HEX for ch in text[end - 4 : end])
    ):
        return 6
    if (
        end >= 4
        and text[end - 4 : end - 2] in ("\\x", "\\X")
        and all(ch in _HEX for ch in text[end - 2 : end])
    ):
        return 4
    window = text[max(0, end - 34) : end]
    if window.endswith(";"):
        tail = _ENTITY_TAIL_RE.search(window)
        if tail:
            return len(tail.group(0))
    elif window[-1:] in _HEX or window[-1:].isdigit():
        tail = _NUMERIC_ENTITY_NO_SEMI_RE.search(window[-10:])
        if tail:
            return len(tail.group(0))
    return 1 if text[end - 1] in _LOCAL_LITERALS else 0


def _local_start(text: str, end: int, floor: int) -> int:
    position = end
    for _ in range(_MAX_UNITS):
        if position <= floor:
            break
        size = _local_unit_before(text, position)
        if size == 0 or position - size < floor:
            break
        position -= size
    return position


def _domain_end(text: str, start: int) -> int:
    position = start
    for _ in range(_MAX_UNITS):
        unit = _DOMAIN_UNIT_RE.match(text, position)
        if unit is None or unit.end() == position:
            break
        position = unit.end()
    return position


_CFEMAIL_ATTR_RE = re.compile(r"(data-cfemail\s*=\s*[\"']?)([0-9a-fA-F]+)", re.IGNORECASE)
_CFEMAIL_HREF_RE = re.compile(r"(email-protection#)([0-9a-fA-F]+)", re.IGNORECASE)


@dataclass(frozen=True)
class PolicyResult:
    """Policy-filtered page plus dropped ``(reason, digest)`` keys.

    Digests are truncated SHA-256 hashes used only to count unique drops across
    pages in memory; dropped values themselves are never kept.
    """

    page: PageExtraction
    dropped_keys: frozenset[tuple[str, str]] = field(default_factory=frozenset)

    @property
    def dropped(self) -> Counter[str]:
        """Unique dropped values on this page, counted by reason."""
        return Counter(reason for reason, _ in self.dropped_keys)


def drop_digest(value: str) -> str:
    """One-way digest of a dropped value, for unique counting only."""
    return hashlib.sha256(value.strip().casefold().encode("utf-8")).hexdigest()[:16]


def _roots(site_roots: Iterable[str]) -> frozenset[str]:
    return frozenset(
        root.strip().lower().rstrip(".") for root in site_roots if root and root.strip()
    )


def is_role_local_part(local: str) -> bool:
    """True when ``local`` is exactly a generic role/department mailbox name."""
    return local.strip().casefold() in ROLE_EMAIL_LOCALS


def email_drop_reason(email: str, site_roots: Iterable[str]) -> str | None:
    """Return ``None`` to keep ``email``; otherwise the drop reason.

    Keep only ``<role>@<own registrable root or its subdomain>``.
    """
    candidate = email.strip().casefold()
    local, sep, domain = candidate.rpartition("@")
    if not sep or not local or not domain:
        return FOREIGN_DOMAIN_EMAIL_DROPPED
    if registrable_root(domain.rstrip(".")) not in _roots(site_roots):
        return FOREIGN_DOMAIN_EMAIL_DROPPED
    if not is_role_local_part(local):
        return PERSONAL_EMAIL_DROPPED
    return None


def decode_escapes(text: str) -> str:
    """Decode HTML entities, percent-encoding, and \\uXXXX/\\xHH escapes (nested up to 3x)."""
    decoded = text
    for _ in range(3):
        previous = decoded
        decoded = html_lib.unescape(decoded)
        decoded = unquote(decoded)
        decoded = _JS_ESCAPE_RE.sub(lambda m: chr(int(m.group(1) or m.group(2), 16)), decoded)
        if decoded == previous:
            break
    decoded = _AT_NORMALIZE_RE.sub("@", decoded)
    decoded = _DOT_NORMALIZE_RE.sub(".", decoded)
    return decoded.casefold()


def _decoded_emails(raw: str) -> list[str]:
    return _DECODED_EMAIL_RE.findall(decode_escapes(raw))


def redact_text(text: str, site_roots: Iterable[str]) -> str:
    """Replace every email-like string not allowed by policy with a placeholder.

    Covers plain, ``mailto:``, percent-encoded (``%40``, ``%2E``, ``%6A``), HTML
    entities (``&#64;``, ``&#x40;``, ``&commat;``), JSON/JS escapes (``\\u0040``,
    ``\\x40``), ``[at]``/``(dot)`` obfuscation, and Cloudflare ``data-cfemail`` /
    ``email-protection#`` hex payloads. The keep/drop decision is made on the decoded
    address; allowed role emails stay unchanged.
    """
    if not text:
        return text
    roots = _roots(site_roots)

    def _email_sub(raw: str) -> str:
        emails = [
            email
            for email in _decoded_emails(raw)
            if email.rsplit(".", 1)[-1] not in _NON_EMAIL_TLDS  # e.g. logo@2x.png
        ]
        if all(email_drop_reason(email, roots) is None for email in emails):
            return raw
        return EMAIL_REDACTED

    def _cf_sub(match: re.Match[str]) -> str:
        decoded = _decode_cfemail(match.group(2))
        if decoded and email_drop_reason(decoded, roots) is None:
            return match.group(0)
        return match.group(1)

    redacted = _CFEMAIL_ATTR_RE.sub(_cf_sub, text)
    redacted = _CFEMAIL_HREF_RE.sub(_cf_sub, redacted)
    parts: list[str] = []
    cursor = 0
    for at in _AT_FIND_RE.finditer(redacted):
        if at.start() < cursor:
            continue  # inside a span already handled
        local_start = _local_start(redacted, at.start(), cursor)
        while local_start < at.start() and redacted[local_start] in "'.-+_":
            local_start += 1  # quotes/dots around an address are not part of it
        domain_end = _domain_end(redacted, at.end())
        while domain_end > at.end() and redacted[domain_end - 1] in ".-":
            domain_end -= 1
        if local_start == at.start() or domain_end == at.end():
            continue
        parts.append(redacted[cursor:local_start])
        parts.append(_email_sub(redacted[local_start:domain_end]))
        cursor = domain_end
    parts.append(redacted[cursor:])
    return "".join(parts)


def redact_value(value: str) -> str:
    """Redact every email (any encoding) from a free-text input value such as a CSV cell.

    No site roots are trusted, so every address is redacted. If an ``@`` in any
    encoding survives (an unrecognised address shape), the whole value is replaced.
    """
    if not value:
        return value
    redacted = redact_text(value, ())
    if "@" in decode_escapes(redacted):
        return EMAIL_REDACTED
    return redacted


def _own_source(source_url: str, roots: frozenset[str]) -> bool:
    host = display_host(url_host(source_url))
    return bool(host) and registrable_root(host) in roots


def apply_contact_policy(page: PageExtraction, site_roots: Iterable[str]) -> PolicyResult:
    """Filter one page's extraction to policy-compliant organisational contacts.

    Returns a new ``PageExtraction`` with ``ignored=()`` (rejected candidate values
    are never carried forward) and scrubbed context windows, plus drop counts.
    """
    roots = _roots(site_roots)
    dropped: set[tuple[str, str]] = set()

    for item in page.ignored:
        if item.kind == "email" and item.reason == "off_domain":
            dropped.add((FOREIGN_DOMAIN_EMAIL_DROPPED, drop_digest(item.value)))

    kept_emails: list[ContactEvidence] = []
    for evidence in page.emails:
        if not _own_source(evidence.source_url, roots):
            dropped.add((OFF_SITE_SOURCE_DROPPED, drop_digest(evidence.value)))
            continue
        reason = email_drop_reason(evidence.value, roots)
        if reason is not None:
            dropped.add((reason, drop_digest(evidence.value)))
            continue
        kept_emails.append(replace(evidence, context=redact_text(evidence.context, roots)))

    kept_phones: list[ContactEvidence] = []
    for evidence in page.phones:
        if not _own_source(evidence.source_url, roots):
            dropped.add((OFF_SITE_SOURCE_DROPPED, drop_digest(evidence.value)))
            continue
        kept_phones.append(replace(evidence, context=redact_text(evidence.context, roots)))

    return PolicyResult(
        page=PageExtraction(
            url=page.url,
            emails=tuple(kept_emails),
            phones=tuple(kept_phones),
            ignored=(),
        ),
        dropped_keys=frozenset(dropped),
    )


__all__ = [
    "EMAIL_REDACTED",
    "FOREIGN_DOMAIN_EMAIL_DROPPED",
    "OFF_SITE_SOURCE_DROPPED",
    "PERSONAL_EMAIL_DROPPED",
    "PolicyResult",
    "ROLE_EMAIL_LOCALS",
    "apply_contact_policy",
    "decode_escapes",
    "drop_digest",
    "email_drop_reason",
    "is_role_local_part",
    "redact_text",
    "redact_value",
]
