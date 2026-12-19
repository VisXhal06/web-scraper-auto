"""Deterministic email and phone extraction from fetched HTML.

Safety and accuracy rules:
- Visible text excludes script/style/noscript/template/svg blocks.
- Structured phones/emails come from mailto, tel, WhatsApp, Cloudflare-protected
  hrefs, data attributes, and JSON-LD only; arbitrary script/config JSON is not
  scanned for contact strings.
- Emails must be syntactically valid, non-placeholder, non-automated, and on the
  company's own site root (including subdomains and redirect targets).
- Phones are validated through ``phonenumbers`` with context gates for free
  visible text, placeholder filtering, and JSON-LD ``areaServed`` region hints.
"""

from __future__ import annotations

import html as html_lib
import json
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import phonenumbers
from phonenumbers import PhoneNumberMatcher

from scrape_excel_pipeline.contacts.normalize import is_own_host
from scrape_excel_pipeline.core.cleaner import clean_text
from scrape_excel_pipeline.core.html_doc import parse_html_document

MAX_VISIBLE_TEXT_CHARS = 300_000

_EMAIL_RE = re.compile(
    r"(?<![A-Za-z0-9._%+\-'])[A-Za-z0-9](?:[A-Za-z0-9._%+\-']*[A-Za-z0-9])?"
    r"@(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,24}"
    r"(?![A-Za-z0-9-])"
)
_EMAIL_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_MAILTO_RE = re.compile(r"^mailto:(.*)$", re.IGNORECASE | re.DOTALL)
_CFEMAIL_HREF_RE = re.compile(r"email-protection#([0-9a-fA-F]+)")
_AT_OBFUSCATION_RE = re.compile(r"\s*[\[\(\{]\s*at\s*[\]\)\}]\s*", re.IGNORECASE)
_DOT_OBFUSCATION_RE = re.compile(r"\s*[\[\(\{]\s*dot\s*[\]\)\}]\s*", re.IGNORECASE)
_PERCENT_AT_RE = re.compile(r"(?i)%40")
_PERCENT_DOT_RE = re.compile(r"(?i)%2e")
_TEL_SCHEME_RE = re.compile(r"^(?:tel|callto):", re.IGNORECASE)
_PHONE_EXT_RE = re.compile(r"(?i)\s*(?:;|,|\bx\b|\bext\.?)\s*(?:ext\.?\s*)?\d+\s*$")
_WHITESPACE_RE = re.compile(r"\s+")

_DATA_PHONE_ATTRS = frozenset(
    {"data-phone", "data-tel", "data-telephone", "data-mobile", "data-whatsapp"}
)

_SKIP_TEXT_TAGS = frozenset({"script", "style", "noscript", "template", "svg"})
_HIDDEN_STYLE_RE = re.compile(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)", re.IGNORECASE)
_BLOCK_TAGS = frozenset(
    {
        "address",
        "article",
        "aside",
        "blockquote",
        "br",
        "dd",
        "div",
        "dl",
        "dt",
        "fieldset",
        "figcaption",
        "figure",
        "footer",
        "form",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "header",
        "hr",
        "label",
        "li",
        "main",
        "nav",
        "ol",
        "option",
        "p",
        "pre",
        "section",
        "select",
        "table",
        "td",
        "th",
        "tr",
        "ul",
    }
)

_PLACEHOLDER_LOCALS = frozenset(
    {
        "you",
        "your",
        "yourname",
        "your.name",
        "your-name",
        "your_name",
        "name",
        "email",
        "e-mail",
        "user",
        "username",
        "user.name",
        "test",
        "testing",
        "demo",
        "sample",
        "example",
        "someone",
        "somebody",
        "firstname",
        "lastname",
        "first.last",
        "firstname.lastname",
        "john.doe",
        "johndoe",
        "jane.doe",
        "janedoe",
        "abc",
        "xyz",
    }
)
_PLACEHOLDER_DOMAINS = frozenset(
    {
        "example.com",
        "example.org",
        "example.net",
        "example.edu",
        "example.test",
        "test.com",
        "test.org",
        "test.net",
        "domain.com",
        "yourdomain.com",
        "your-domain.com",
        "yourwebsite.com",
        "your-website.com",
        "website.com",
        "companyname.com",
        "company.com",
        "email.com",
        "sample.com",
        "sentry.io",
        "wixpress.com",
        "sentry.wixpress.com",
    }
)
_NON_EMAIL_TLDS = frozenset(
    {
        "png",
        "jpg",
        "jpeg",
        "gif",
        "svg",
        "webp",
        "css",
        "js",
        "json",
        "html",
        "htm",
        "php",
        "xml",
        "ico",
        "bmp",
        "tiff",
        "woff",
        "woff2",
        "ttf",
        "eot",
        "mp4",
        "mp3",
        "pdf",
        "zip",
    }
)
_AUTOMATED_LOCAL_RE = re.compile(
    r"^(?:no-?reply|do-?not-?reply|donotreply|mailer-daemon|postmaster)$", re.IGNORECASE
)
_PLACEHOLDER_LOCAL_RE = re.compile(
    r"^(?:user\d+|test\d+|demo\d+|sample\d+|your(?:name|email)?\d*)$", re.IGNORECASE
)

_POSITIVE_PHONE_CUE_RE = re.compile(
    r"\b(?:call|phone|phones|telephone|tel|mobile|mob|whatsapp|contact|reach|dial|"
    r"helpline|landline|office|sales|support|enquir(?:y|ies)|inquir(?:y|ies)|booking|"
    r"appointment|appointments|customer\s+care|assistance|talk\s+to\s+us|"
    r"speak\s+to\s+us|get\s+in\s+touch)\b",
    re.IGNORECASE,
)
_NEGATIVE_PHONE_CUE_RE = re.compile(
    r"\b(?:invoice|invoices|order|orders|order\s+id|order\s+no|order\s+number|gst|gstin|"
    r"pan|cin|tan|pin\s*code|pincode|pin|zip|postal|tracking|awb|courier|reference|"
    r"ref\s+no|model|serial|account\s+(?:no|number)|aadhaar|aadhar|ifsc|micr|upi|"
    r"price|amount|rs\.?|inr|usd|discount|offer|copyright|latitude|longitude|rating|"
    r"reviews|followers|likes|views|sq\.?\s*ft|sqft|registration|reg\.?\s*no|"
    r"licen[cs]e|policy|ticket|roll\s+no|employee\s+id|customer\s+id|transaction|utr|"
    r"challan|sku|isbn)\b",
    re.IGNORECASE,
)
_DUMMY_NATIONAL_NUMBERS = frozenset(
    {"1234567890", "0123456789", "9876543210", "123456789", "987654321", "9999999999"}
)

_EMAIL_ROLE_PRIORITY: tuple[str, ...] = (
    "info",
    "contact",
    "sales",
    "hello",
    "support",
    "hr",
    "careers",
    "admin",
    "office",
    "enquiry",
    "enquiries",
    "inquiry",
    "business",
    "team",
    "connect",
    "reach",
    "marketing",
    "billing",
    "accounts",
)

_METHOD_CONFIDENCE: dict[str, float] = {
    "cfemail": 0.97,
    "json_ld": 0.95,
    "mailto_link": 0.93,
    "tel_link": 0.95,
    "whatsapp_link": 0.95,
    "data_attribute": 0.90,
    "visible_text": 0.88,
    "visible_text_obfuscated": 0.86,
    "visible_text_phone_cued": 0.84,
    "visible_text_phone_international": 0.79,
}


@dataclass(frozen=True)
class ContactEvidence:
    """One validated contact candidate found on one page by one method."""

    value: str
    method: str
    source_url: str
    confidence: float
    context: str = ""


@dataclass(frozen=True)
class IgnoredCandidate:
    """A candidate rejected by policy, kept for auditability/tests."""

    value: str
    kind: str
    method: str
    reason: str


@dataclass(frozen=True)
class PageExtraction:
    """Validated candidates found on one fetched page."""

    url: str
    emails: tuple[ContactEvidence, ...] = ()
    phones: tuple[ContactEvidence, ...] = ()
    ignored: tuple[IgnoredCandidate, ...] = ()


@dataclass(frozen=True)
class MergedContact:
    """A unique validated contact merged across pages and methods."""

    value: str
    confidence: float
    methods: tuple[str, ...]
    sources: tuple[str, ...]
    context: str = ""

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "value": self.value,
            "confidence": round(self.confidence, 2),
            "methods": list(self.methods),
            "sources": list(self.sources),
        }
        if self.context:
            payload["context"] = self.context[:200]
        return payload


@dataclass(frozen=True)
class ContactProfile:
    """Merged, ranked contact profile for a site or list of pages."""

    emails: tuple[MergedContact, ...] = ()
    phones: tuple[MergedContact, ...] = ()
    ignored: tuple[IgnoredCandidate, ...] = ()

    @property
    def email_values(self) -> list[str]:
        return [item.value for item in self.emails]

    @property
    def phone_values(self) -> list[str]:
        return [item.value for item in self.phones]

    @property
    def primary_email(self) -> str | None:
        return self.emails[0].value if self.emails else None

    @property
    def primary_phone(self) -> str | None:
        return self.phones[0].value if self.phones else None

    @property
    def whatsapp(self) -> tuple[MergedContact, ...]:
        return tuple(item for item in self.phones if "whatsapp_link" in item.methods)

    @property
    def whatsapp_number(self) -> str | None:
        numbers = self.whatsapp
        return numbers[0].value if numbers else None

    @property
    def has_contacts(self) -> bool:
        return bool(self.emails or self.phones)


# ------------------------------------------------------------------ visible text


def _is_hidden_element(element: Any) -> bool:
    """Detect common CSS/attribute hiding used by honeypots and hidden menus."""
    attrib = getattr(element, "attrib", None)
    if not attrib:
        return False
    if "hidden" in attrib:
        return True
    if str(attrib.get("aria-hidden", "")).strip().lower() == "true":
        return True
    style = attrib.get("style")
    return isinstance(style, str) and bool(_HIDDEN_STYLE_RE.search(style))


def visible_text_from_tree(tree: Any, *, max_chars: int = MAX_VISIBLE_TEXT_CHARS) -> str:
    """Extract visible body text with block separators and no script/style text.

    Inline elements stay adjacent so split-tag emails such as
    ``info@<span>acme</span>.com`` remain intact; block elements add whitespace
    so adjacent paragraphs do not fuse two addresses together. Hidden elements
    (``hidden``, ``aria-hidden="true"``, inline ``display:none``/``visibility:
    hidden``) and scripts/styles are skipped.
    """
    root = tree.find(".//body")
    if root is None:
        root = tree
    parts: list[str] = []
    size = 0

    def walk(element: Any) -> None:
        nonlocal size
        if size >= max_chars:
            return
        tag = element.tag
        if not isinstance(tag, str):
            if element.tail:
                parts.append(element.tail)
                size += len(element.tail)
            return
        lowered = tag.lower()
        if lowered in _SKIP_TEXT_TAGS or _is_hidden_element(element):
            if element.tail:
                parts.append(element.tail)
                size += len(element.tail)
            return
        is_block = lowered in _BLOCK_TAGS
        if is_block:
            parts.append(" ")
        if element.text:
            parts.append(element.text)
            size += len(element.text)
        for child in element:
            walk(child)
            if size >= max_chars:
                break
        if is_block:
            parts.append(" ")
        if element.tail:
            parts.append(element.tail)
            size += len(element.tail)

    walk(root)
    text = clean_text("".join(parts)) or ""
    return text[:max_chars]


def html_title_and_meta(tree: Any) -> tuple[str, str, str]:
    """Return cleaned ``(title, meta_description, headings_text)`` for a parsed page."""
    title_el = tree.find(".//title")
    title = clean_text(title_el.text_content()) if title_el is not None else ""
    description = ""
    for meta in tree.xpath(
        "//meta[translate(@name,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')='description']"
    ):
        content = meta.get("content")
        if content and content.strip():
            description = clean_text(content) or ""
            break
    heading_bits: list[str] = []
    for heading in tree.xpath("//h1|//h2|//h3"):
        cleaned = clean_text(heading.text_content())
        if cleaned:
            heading_bits.append(cleaned)
            if len(heading_bits) >= 20:
                break
    return title or "", description, " ".join(heading_bits)


# --------------------------------------------------------------- email helpers


def _valid_email_shape(email: str) -> bool:
    if len(email) > 254:
        return False
    local, sep, domain = email.rpartition("@")
    if not sep or not local or not domain or len(local) > 64:
        return False
    if local.startswith(".") or local.endswith(".") or ".." in local:
        return False
    labels = domain.split(".")
    if len(labels) < 2:
        return False
    for label in labels:
        if len(label) > 63 or not _EMAIL_LABEL_RE.match(label):
            return False
    tld = labels[-1]
    return not (len(tld) < 2 or not tld.isalpha() or tld in _NON_EMAIL_TLDS)


def _email_rejection_reason(email: str) -> str | None:
    """Return a rejection reason for shape/placeholder/automated-role issues."""
    if not _valid_email_shape(email):
        return "invalid_syntax"
    local, _, domain = email.rpartition("@")
    if local in _PLACEHOLDER_LOCALS or _PLACEHOLDER_LOCAL_RE.match(local):
        return "placeholder_local_part"
    if domain in _PLACEHOLDER_DOMAINS or domain.endswith((".example.com", ".example.org")):
        return "placeholder_domain"
    if _AUTOMATED_LOCAL_RE.match(local):
        return "automated_role"
    if local.startswith("icon@") and domain.endswith((".png", ".jpg", ".jpeg", ".svg")):
        return "asset_filename"
    return None


def _display(email: str) -> str:
    return re.sub(r"\.{2,}", ".", email.strip().strip(".,;:()[]<>\"'")).casefold()


def _append_email(
    out: dict[tuple[str, str], ContactEvidence],
    ignored: list[IgnoredCandidate],
    raw: str,
    *,
    method: str,
    source_url: str,
    site_roots: Iterable[str],
    context: str = "",
) -> None:
    candidate = _display(raw)
    if not candidate:
        return
    reason = _email_rejection_reason(candidate)
    if reason is not None:
        ignored.append(IgnoredCandidate(candidate, "email", method, reason))
        return
    local, _, domain = candidate.rpartition("@")
    if local.startswith(("icon@", "logo@", "banner@")) and domain in _NON_EMAIL_TLDS:
        ignored.append(IgnoredCandidate(candidate, "email", method, "asset_filename"))
        return
    if not is_own_host(domain, site_roots):
        ignored.append(IgnoredCandidate(candidate, "email", method, "off_domain"))
        return
    key = (candidate, method)
    evidence = ContactEvidence(
        value=candidate,
        method=method,
        source_url=source_url,
        confidence=_METHOD_CONFIDENCE.get(method, 0.8),
        context=context[:200],
    )
    previous = out.get(key)
    if previous is None or evidence.confidence > previous.confidence:
        out[key] = evidence


def _decode_cfemail(encoded: str) -> str | None:
    try:
        raw = bytes.fromhex(encoded.strip())
    except ValueError:
        return None
    if len(raw) < 3:
        return None
    key = raw[0]
    try:
        decoded = bytes(byte ^ key for byte in raw[1:]).decode("utf-8", errors="ignore")
    except ValueError:  # pragma: no cover - bytes XOR is total
        return None
    return decoded.strip() or None


# --------------------------------------------------------------- phone helpers


def _is_placeholder_phone(e164: str) -> bool:
    try:
        parsed = phonenumbers.parse(e164, None)
    except phonenumbers.NumberParseException:
        return True
    national = str(parsed.national_number)
    if len(national) >= 7 and (len(set(national)) <= 2 or national in _DUMMY_NATIONAL_NUMBERS):
        return True
    return national.startswith(("000000", "111111")) and national not in {"1123456789"}


def _parse_phone(raw: Any, region: str = "IN") -> tuple[str | None, str | None]:
    """Return ``(E.164, rejection_reason)`` for an explicit phone-ish string."""
    if raw is None or isinstance(raw, bool):
        return None, "invalid_syntax"
    text = clean_text(raw) if not isinstance(raw, (int, float)) else str(int(raw))
    if not text:
        return None, "invalid_syntax"
    text = unquote(html_lib.unescape(text)).strip()
    text = _TEL_SCHEME_RE.sub("", text).strip()
    # Strip URI parameters (;ext=, ;phone-context=) and trailing "ext 123".
    text = text.split(";", 1)[0].strip()
    text = _PHONE_EXT_RE.sub("", text).strip()
    if not text or not re.search(r"\d", text):
        return None, "invalid_syntax"
    try:
        number = phonenumbers.parse(text, region)
    except phonenumbers.NumberParseException:
        return None, "parse_failed"
    if not phonenumbers.is_valid_number(number):
        return None, "invalid_number"
    e164 = phonenumbers.format_number(number, phonenumbers.PhoneNumberFormat.E164)
    if _is_placeholder_phone(e164):
        return None, "placeholder_or_repeated_digits"
    return e164, None


def _append_phone(
    out: dict[tuple[str, str], ContactEvidence],
    ignored: list[IgnoredCandidate],
    candidate: str,
    *,
    method: str,
    source_url: str,
    context: str = "",
    confidence: float | None = None,
) -> None:
    key = (candidate, method)
    evidence = ContactEvidence(
        value=candidate,
        method=method,
        source_url=source_url,
        confidence=confidence if confidence is not None else _METHOD_CONFIDENCE.get(method, 0.8),
        context=context[:200],
    )
    previous = out.get(key)
    if previous is None or evidence.confidence > previous.confidence:
        out[key] = evidence


def _phone_from_whatsapp_href(href: str, region: str = "IN") -> tuple[str | None, str | None]:
    text = html_lib.unescape(href).strip()
    lowered = text.lower()
    raw: str | None = None
    if lowered.startswith("whatsapp:"):
        try:
            parts = urlsplit(text)
        except ValueError:
            return None, "parse_failed"
        query = parse_qs(parts.query)
        if query.get("phone"):
            raw = query["phone"][0]
        else:
            remainder = text.split(":", 1)[1].lstrip("/")
            head = remainder.split("?", 1)[0].split("/", 1)[0]
            if head and head.lower() not in {"send", "message"} and re.search(r"\d", head):
                raw = head
            elif parts.path.strip("/").isdigit():
                raw = parts.path.strip("/")
    else:
        try:
            parts = urlsplit(text)
        except ValueError:
            return None, "parse_failed"
        host = (parts.hostname or "").lower()
        if host == "wa.me" or host.endswith(".wa.me"):
            raw = parts.path.strip("/").split("/", 1)[0]
        elif host == "whatsapp.com" or host.endswith(".whatsapp.com"):
            query = parse_qs(parts.query)
            if query.get("phone"):
                raw = query["phone"][0]
    if not raw:
        return None, "invalid_syntax"
    digits = re.sub(r"[^\d+]", "", unquote(raw))
    if digits.startswith("00"):
        digits = "+" + digits[2:]
    if not digits or not re.search(r"\d", digits):
        return None, "invalid_syntax"
    return _parse_phone(digits, region)


def _jsonld_region(node: dict[str, Any], default_region: str) -> str:
    area = node.get("areaServed")
    candidates: list[Any] = [area] if not isinstance(area, list) else list(area)
    for candidate in candidates:
        code: str | None = None
        if isinstance(candidate, str):
            code = candidate.strip()
        elif isinstance(candidate, dict):
            country = candidate.get("addressCountry")
            if isinstance(country, str):
                code = country.strip()
            elif isinstance(candidate.get("name"), str):
                code = str(candidate["name"]).strip()
        if (
            code
            and len(code) == 2
            and code.isalpha()
            and code.upper() in phonenumbers.SUPPORTED_REGIONS
        ):
            return code.upper()
    return default_region


def _iter_scalar_strings(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, bool) or value is None:
        return
    elif isinstance(value, int):
        yield str(value)
    elif isinstance(value, float):
        if value.is_integer():
            yield str(int(value))
    elif isinstance(value, list):
        for item in value:
            yield from _iter_scalar_strings(item)


def _walk_jsonld(
    node: Any,
    *,
    source_url: str,
    site_roots: set[str],
    emails: dict[tuple[str, str], ContactEvidence],
    phones: dict[tuple[str, str], ContactEvidence],
    ignored: list[IgnoredCandidate],
    default_region: str = "IN",
    parent_region: str | None = None,
) -> None:
    if isinstance(node, list):
        for item in node:
            _walk_jsonld(
                item,
                source_url=source_url,
                site_roots=site_roots,
                emails=emails,
                phones=phones,
                ignored=ignored,
                default_region=default_region,
                parent_region=parent_region,
            )
        return
    if not isinstance(node, dict):
        return
    region = _jsonld_region(node, parent_region or default_region)
    for key, value in node.items():
        lowered = str(key).strip().lower()
        if lowered == "email":
            for raw in _iter_scalar_strings(value):
                for match in _EMAIL_RE.findall(unquote(raw)):
                    _append_email(
                        emails,
                        ignored,
                        match,
                        method="json_ld",
                        source_url=source_url,
                        site_roots=site_roots,
                        context="JSON-LD email",
                    )
        elif lowered in {"telephone", "phone"}:
            for raw in _iter_scalar_strings(value):
                e164, reason = _parse_phone(raw, region)
                if e164 is None:
                    if raw.strip():
                        ignored.append(
                            IgnoredCandidate(
                                raw.strip()[:80], "phone", "json_ld", reason or "invalid"
                            )
                        )
                else:
                    _append_phone(
                        phones,
                        ignored,
                        e164,
                        method="json_ld",
                        source_url=source_url,
                        context=f"JSON-LD telephone (region {region})",
                    )
        elif isinstance(value, (dict, list)):
            _walk_jsonld(
                value,
                source_url=source_url,
                site_roots=site_roots,
                emails=emails,
                phones=phones,
                ignored=ignored,
                default_region=default_region,
                parent_region=region,
            )


# ----------------------------------------------------------------- entrypoint


def extract_contacts_from_html(
    body: str,
    source_url: str,
    site_roots: Iterable[str],
    *,
    default_region: str = "IN",
    max_visible_chars: int = MAX_VISIBLE_TEXT_CHARS,
) -> PageExtraction:
    """Extract validated email/phone evidence from one HTML page."""
    roots = {root.strip().lower().rstrip(".") for root in site_roots if root and root.strip()}
    if not body or not body.strip():
        return PageExtraction(url=source_url)
    try:
        tree = parse_html_document(body)
    except Exception:
        return PageExtraction(url=source_url)

    emails: dict[tuple[str, str], ContactEvidence] = {}
    phones: dict[tuple[str, str], ContactEvidence] = {}
    ignored: list[IgnoredCandidate] = []

    # 1. href-based email, tel, and WhatsApp signals.
    for element in tree.xpath("//*[@href]"):
        raw_href = element.get("href")
        if not raw_href:
            continue
        href = html_lib.unescape(raw_href).strip()
        if not href:
            continue
        mailto_match = _MAILTO_RE.match(href)
        if mailto_match:
            payload = unquote(mailto_match.group(1).split("?", 1)[0])
            for match in _EMAIL_RE.findall(payload):
                _append_email(
                    emails,
                    ignored,
                    match,
                    method="mailto_link",
                    source_url=source_url,
                    site_roots=roots,
                    context="mailto link",
                )
            continue
        lowered_href = href.lower()
        if lowered_href.startswith(("tel:", "callto:")):
            e164, reason = _parse_phone(href, default_region)
            if e164 is None:
                ignored.append(
                    IgnoredCandidate(href[:100], "phone", "tel_link", reason or "invalid")
                )
            else:
                _append_phone(
                    phones,
                    ignored,
                    e164,
                    method="tel_link",
                    source_url=source_url,
                    context="tel link",
                )
            continue
        if (
            lowered_href.startswith("whatsapp:")
            or lowered_href.startswith(("https://wa.me/", "http://wa.me/"))
            or "api.whatsapp.com" in lowered_href
            or "web.whatsapp.com/send" in lowered_href
        ):
            e164, reason = _phone_from_whatsapp_href(href, default_region)
            if e164 is None:
                ignored.append(
                    IgnoredCandidate(href[:100], "phone", "whatsapp_link", reason or "invalid")
                )
            else:
                _append_phone(
                    phones,
                    ignored,
                    e164,
                    method="whatsapp_link",
                    source_url=source_url,
                    context="WhatsApp link",
                )
            continue
        cf_match = _CFEMAIL_HREF_RE.search(href)
        if cf_match:
            decoded = _decode_cfemail(cf_match.group(1))
            if decoded:
                for match in _EMAIL_RE.findall(decoded):
                    _append_email(
                        emails,
                        ignored,
                        match,
                        method="cfemail",
                        source_url=source_url,
                        site_roots=roots,
                        context="Cloudflare email protection",
                    )

    # 2. Cloudflare data attributes.
    for element in tree.xpath("//*[@data-cfemail]"):
        encoded = element.get("data-cfemail") or ""
        decoded = _decode_cfemail(encoded)
        if decoded:
            for match in _EMAIL_RE.findall(decoded):
                _append_email(
                    emails,
                    ignored,
                    match,
                    method="cfemail",
                    source_url=source_url,
                    site_roots=roots,
                    context="Cloudflare data-cfemail",
                )

    # 3. Explicit phone/whatsapp data attributes.
    for element in tree.iter():
        if not isinstance(element.tag, str):
            continue
        for attr_name, attr_value in element.attrib.items():
            lowered_attr = str(attr_name).lower()
            if lowered_attr not in _DATA_PHONE_ATTRS or not attr_value:
                continue
            value = html_lib.unescape(str(attr_value)).strip()
            if value.lower().startswith(
                ("http://", "https://", "whatsapp:", "tel:", "callto:", "mailto:")
            ):
                lowered_value = value.lower()
                if "wa.me" in lowered_value or "whatsapp" in lowered_value:
                    e164, reason = _phone_from_whatsapp_href(value, default_region)
                    if e164:
                        _append_phone(
                            phones,
                            ignored,
                            e164,
                            method="whatsapp_link",
                            source_url=source_url,
                            context=f"{lowered_attr} link",
                        )
                    continue
                if lowered_value.startswith(("tel:", "callto:")):
                    e164, reason = _parse_phone(value, default_region)
                    if e164:
                        _append_phone(
                            phones,
                            ignored,
                            e164,
                            method="data_attribute",
                            source_url=source_url,
                            context=lowered_attr,
                        )
                    continue
            e164, reason = _parse_phone(value, default_region)
            if e164 is None:
                ignored.append(
                    IgnoredCandidate(value[:100], "phone", lowered_attr, reason or "invalid")
                )
            else:
                method = "whatsapp_link" if "whatsapp" in lowered_attr else "data_attribute"
                _append_phone(
                    phones,
                    ignored,
                    e164,
                    method=method,
                    source_url=source_url,
                    context=lowered_attr,
                )

    # 4. JSON-LD structured data (schema.org Organization / LocalBusiness / ContactPoint).
    for script in tree.xpath("//script"):
        script_type = (script.get("type") or "").strip().lower()
        if script_type != "application/ld+json":
            continue
        raw_json = script.text or script.text_content() or ""
        stripped = raw_json.strip()
        if stripped.startswith("<!--") and stripped.endswith("-->"):
            stripped = stripped[4:-3].strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except (json.JSONDecodeError, ValueError, RecursionError):
            # RecursionError: pathologically nested JSON-LD must not fail the batch.
            continue
        try:
            _walk_jsonld(
                payload,
                source_url=source_url,
                site_roots=roots,
                emails=emails,
                phones=phones,
                ignored=ignored,
                default_region=default_region,
            )
        except RecursionError:
            continue

    # 5. Visible text (scripts/styles removed, block separators preserved).
    text = visible_text_from_tree(tree, max_chars=max_visible_chars)
    if text:
        seen_text_emails: set[str] = set()
        for match in _EMAIL_RE.findall(text):
            candidate = _display(match)
            if candidate and candidate not in seen_text_emails:
                seen_text_emails.add(candidate)
                start = text.casefold().find(candidate)
                context = (
                    text[max(0, start - 60) : start + len(candidate) + 60] if start >= 0 else ""
                )
                _append_email(
                    emails,
                    ignored,
                    candidate,
                    method="visible_text",
                    source_url=source_url,
                    site_roots=roots,
                    context=context,
                )
        deobfuscated = _AT_OBFUSCATION_RE.sub("@", text)
        deobfuscated = _DOT_OBFUSCATION_RE.sub(".", deobfuscated)
        deobfuscated = _PERCENT_AT_RE.sub("@", deobfuscated)
        deobfuscated = _PERCENT_DOT_RE.sub(".", deobfuscated)
        if deobfuscated != text:
            seen_deob: set[str] = set()
            for match in _EMAIL_RE.findall(deobfuscated):
                candidate = _display(match)
                if not candidate or candidate in seen_text_emails or candidate in seen_deob:
                    continue
                seen_deob.add(candidate)
                start = deobfuscated.casefold().find(candidate)
                context = (
                    deobfuscated[max(0, start - 60) : start + len(candidate) + 60]
                    if start >= 0
                    else ""
                )
                _append_email(
                    emails,
                    ignored,
                    candidate,
                    method="visible_text_obfuscated",
                    source_url=source_url,
                    site_roots=roots,
                    context=context,
                )

        for match in PhoneNumberMatcher(text, default_region):
            raw_match = match.raw_string.strip()
            start, end = match.start, match.end
            context = text[max(0, start - 100) : min(len(text), end + 100)]
            if _NEGATIVE_PHONE_CUE_RE.search(context):
                ignored.append(
                    IgnoredCandidate(raw_match, "phone", "visible_text", "negative_context")
                )
                continue
            has_positive_cue = bool(_POSITIVE_PHONE_CUE_RE.search(context))
            is_international = raw_match.startswith("+")
            if not has_positive_cue and not is_international:
                ignored.append(
                    IgnoredCandidate(raw_match, "phone", "visible_text", "missing_contact_context")
                )
                continue
            e164 = phonenumbers.format_number(match.number, phonenumbers.PhoneNumberFormat.E164)
            if _is_placeholder_phone(e164):
                ignored.append(
                    IgnoredCandidate(
                        raw_match, "phone", "visible_text", "placeholder_or_repeated_digits"
                    )
                )
                continue
            method = (
                "visible_text_phone_cued"
                if has_positive_cue
                else "visible_text_phone_international"
            )
            confidence = _METHOD_CONFIDENCE[method]
            _append_phone(
                phones,
                ignored,
                e164,
                method=method,
                source_url=source_url,
                context=context[:200],
                confidence=confidence,
            )

    return PageExtraction(
        url=source_url,
        emails=tuple(sorted(emails.values(), key=lambda e: (e.value, e.method))),
        phones=tuple(sorted(phones.values(), key=lambda e: (e.value, e.method))),
        ignored=tuple(sorted(set(ignored), key=lambda i: (i.kind, i.value, i.method, i.reason))),
    )


# ---------------------------------------------------------------------- merging


def _email_role_priority(value: str) -> int:
    local = value.split("@", 1)[0].casefold()
    for index, prefix in enumerate(_EMAIL_ROLE_PRIORITY):
        if local == prefix or local.startswith(
            (prefix + ".", prefix + "-", prefix + "_", prefix + "+")
        ):
            return index
    return len(_EMAIL_ROLE_PRIORITY)


def _phone_method_priority(methods: Sequence[str]) -> int:
    method_set = set(methods)
    if "tel_link" in method_set:
        return 0
    if method_set & {"json_ld", "data_attribute"}:
        return 1
    if "whatsapp_link" in method_set:
        return 2
    return 3


def _merge_evidence(evidence: Sequence[ContactEvidence], *, kind: str) -> tuple[MergedContact, ...]:
    grouped: dict[str, list[ContactEvidence]] = {}
    for item in evidence:
        grouped.setdefault(item.value, []).append(item)
    merged: list[MergedContact] = []
    for value, items in grouped.items():
        sources = tuple(sorted({item.source_url for item in items}))
        method_order = sorted(
            {item.method for item in items},
            key=lambda m: (-_METHOD_CONFIDENCE.get(m, 0.0), m),
        )
        methods = tuple(method_order)
        base = max(item.confidence for item in items)
        confidence = min(0.99, base + 0.02 * (len(sources) - 1) + 0.01 * (len(methods) - 1))
        context = next(
            (
                item.context
                for item in sorted(items, key=lambda i: (-i.confidence, i.source_url, i.method))
                if item.context
            ),
            "",
        )
        merged.append(
            MergedContact(
                value=value,
                confidence=round(confidence, 2),
                methods=methods,
                sources=sources,
                context=context,
            )
        )
    if kind == "email":
        merged.sort(key=lambda c: (-c.confidence, _email_role_priority(c.value), c.value))
    else:
        merged.sort(key=lambda c: (-c.confidence, _phone_method_priority(c.methods), c.value))
    return tuple(merged)


def merge_extractions(extractions: Sequence[PageExtraction]) -> ContactProfile:
    """Merge per-page evidence into a ranked, deduplicated contact profile."""
    email_evidence: list[ContactEvidence] = []
    phone_evidence: list[ContactEvidence] = []
    ignored: list[IgnoredCandidate] = []
    for page in extractions:
        email_evidence.extend(page.emails)
        phone_evidence.extend(page.phones)
        ignored.extend(page.ignored)
    emails = _merge_evidence(email_evidence, kind="email")
    phones = _merge_evidence(phone_evidence, kind="phone")
    unique_ignored = tuple(
        sorted(set(ignored), key=lambda i: (i.kind, i.value, i.method, i.reason))
    )
    return ContactProfile(emails=emails, phones=phones, ignored=unique_ignored)


__all__ = [
    "ContactEvidence",
    "ContactProfile",
    "IgnoredCandidate",
    "MergedContact",
    "PageExtraction",
    "extract_contacts_from_html",
    "html_title_and_meta",
    "merge_extractions",
    "visible_text_from_tree",
]
