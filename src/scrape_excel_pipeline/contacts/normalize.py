"""URL, domain, and directory normalization for the contact enrichment tool."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any
from urllib.parse import urlsplit

from scrape_excel_pipeline.core.cleaner import canonicalize_external_url, clean_text

_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
_OPAQUE_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:(?!\d)")
_HOST_PORT_RE = re.compile(r":\d{1,5}$")

# Country-code second-level labels such as acme.co.in or acme.co.uk. Without
# this list, registrable_root("acme.co.in") would collapse to "co.in" and accept
# every *.co.in email as if it belonged to the company.
_SECOND_LEVEL_LABELS = frozenset(
    {
        "co",
        "com",
        "net",
        "org",
        "gov",
        "gob",
        "mil",
        "edu",
        "ac",
        "nic",
        "res",
        "gen",
        "firm",
        "ind",
        "ltd",
        "plc",
        "ne",
        "or",
        "go",
        "sch",
    }
)
_TWO_LETTER_CCTLDS = frozenset(
    {
        "in",
        "uk",
        "au",
        "nz",
        "za",
        "sg",
        "ae",
        "pk",
        "bd",
        "lk",
        "ca",
        "us",
        "my",
        "ph",
        "ng",
        "ke",
        "il",
        "jp",
        "cn",
        "br",
        "mx",
        "id",
        "tr",
        "vn",
        "th",
        "hk",
        "tw",
        "qa",
        "sa",
        "om",
        "kw",
        "bh",
        "eg",
        "ar",
        "cl",
        "co",
        "pe",
        "ru",
        "ua",
        "pl",
        "de",
        "fr",
        "it",
        "es",
        "nl",
        "be",
        "se",
        "no",
        "fi",
        "dk",
        "ch",
        "at",
        "ie",
        "pt",
        "gr",
        "cz",
        "ro",
    }
)

# Social networks, maps/directories, marketplaces, freelancer and website-builder
# platforms are not official company sites. Rows pointing only at these are
# recorded without fetching rather than scraping a third-party platform.
_DIRECTORY_OR_SOCIAL_DOMAINS = frozenset(
    {
        "facebook.com",
        "fb.com",
        "instagram.com",
        "linkedin.com",
        "twitter.com",
        "x.com",
        "youtube.com",
        "youtu.be",
        "pinterest.com",
        "tiktok.com",
        "threads.net",
        "snapchat.com",
        "reddit.com",
        "whatsapp.com",
        "wa.me",
        "telegram.me",
        "t.me",
        "google.com",
        "google.co.in",
        "google.co.uk",
        "google.com.au",
        "google.de",
        "goo.gl",
        "maps.app.goo.gl",
        "clutch.co",
        "goodfirms.co",
        "designrush.com",
        "sortlist.com",
        "glassdoor.com",
        "indeed.com",
        "naukri.com",
        "justdial.com",
        "indiamart.com",
        "tradeindia.com",
        "sulekha.com",
        "yellowpages.com",
        "yelp.com",
        "crunchbase.com",
        "g2.com",
        "capterra.com",
        "producthunt.com",
        "upwork.com",
        "fiverr.com",
        "freelancer.com",
        "github.com",
        "medium.com",
        "blogspot.com",
        "wordpress.com",
        "wixsite.com",
        "godaddysites.com",
        "weebly.com",
        "squarespace.com",
        "linktr.ee",
        "bit.ly",
        "angi.com",
        "houzz.com",
        "tripadvisor.com",
        "tripadvisor.in",
        "zomato.com",
        "swiggy.com",
        "practo.com",
        "99acres.com",
        "magicbricks.com",
        "housing.com",
        "olx.in",
        "amazon.com",
        "amazon.in",
        "flipkart.com",
        "glassdoor.co.in",
        "ambitionbox.com",
        "wikipedia.org",
        "quora.com",
        "tracxn.com",
        "zaubacorp.com",
        "tofler.in",
    }
)


def url_host(url: str) -> str:
    """Return the lowercase hostname without a trailing dot, or ``""``."""
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").strip().lower().rstrip(".")
    except ValueError:
        return ""
    return host


def display_host(host: str) -> str:
    """Strip common ``www`` prefixes for display, grouping, and comparisons."""
    lowered = host.strip().lower().rstrip(".")
    if lowered.startswith("www."):
        return lowered[4:]
    return lowered


def normalize_website(raw: Any) -> str:
    """Normalize a CSV website cell to a canonical public http(s) URL.

    Syntactic validation only. DNS/private-IP/redirect safety is enforced later by
    ``core.fetcher`` on every request hop.
    """
    if raw is None:
        return ""
    text = clean_text(raw)
    if not text or len(text) > 2048:
        return ""
    text = text.strip().strip("\"'")

    if text.startswith("//"):
        text = "https:" + text
    if _SCHEME_RE.match(text):
        scheme = text.split("://", 1)[0].lower()
        if scheme not in {"http", "https"}:
            return ""
    else:
        if _OPAQUE_SCHEME_RE.match(text):
            return ""
        text = "https://" + text.lstrip("/")

    try:
        parts = urlsplit(text)
        _ = parts.port
    except ValueError:
        return ""
    if parts.username is not None or parts.password is not None:
        return ""
    if not parts.hostname:
        return ""

    try:
        canonical = canonicalize_external_url(text)
    except ValueError:
        return ""
    if not canonical:
        return ""
    host = url_host(canonical)
    if not host or any(ch.isspace() for ch in host):
        return ""
    if host in {"localhost"} or host.endswith((".localhost", ".local", ".internal", ".home.arpa")):
        return ""
    if "." not in host and ":" not in host:
        return ""
    # URL with a bare trailing colon or malformed port after canonicalization.
    if _HOST_PORT_RE.search(host):
        return ""
    return canonical


def registrable_root(host: str) -> str:
    """Best-effort registrable domain without an external PSL dependency.

    Handles common multi-label public suffixes (``acme.co.in`` -> ``acme.co.in``)
    and otherwise keeps the last two labels (``mail.acme.com`` -> ``acme.com``).
    """
    cleaned = host.strip().lower().rstrip(".")
    if not cleaned or ":" in cleaned or cleaned.replace(".", "").isdigit():
        return cleaned
    labels = [label for label in cleaned.split(".") if label]
    if len(labels) < 2:
        return cleaned
    if len(labels) >= 3 and labels[-2] in _SECOND_LEVEL_LABELS and labels[-1] in _TWO_LETTER_CCTLDS:
        return ".".join(labels[-3:])
    return ".".join(labels[-2:])


def roots_for_hosts(hosts: Iterable[str]) -> set[str]:
    """Return non-empty registrable roots for a collection of hostnames."""
    roots: set[str] = set()
    for host in hosts:
        root = registrable_root(host)
        if root:
            roots.add(root)
    return roots


def is_own_host(host: str, site_roots: Iterable[str]) -> bool:
    """True when ``host`` equals or is a subdomain of any registered site root."""
    cleaned = host.strip().lower().rstrip(".")
    if not cleaned:
        return False
    for raw_root in site_roots:
        root = raw_root.strip().lower().rstrip(".")
        if root and (cleaned == root or cleaned.endswith("." + root)):
            return True
    return False


def is_directory_or_social_host(host: str) -> bool:
    """Return True for social, maps, directory, marketplace, and builder hosts."""
    cleaned = display_host(host)
    if not cleaned:
        return False
    return any(
        cleaned == blocked or cleaned.endswith("." + blocked)
        for blocked in _DIRECTORY_OR_SOCIAL_DOMAINS
    )


def is_directory_or_social_url(url: str) -> bool:
    """Convenience wrapper around :func:`is_directory_or_social_host`."""
    return is_directory_or_social_host(url_host(url))
