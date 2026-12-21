"""Pure search-result -> company catalog conversion for niche discovery.

Each result URL is reduced to its registrable root domain. Directory, social,
marketplace, job-board, listing and media hosts are dropped, the rest is deduplicated
by root (best rank wins), capped, and written as a catalog CSV that
``contacts.catalog.load_catalog`` reads directly.
"""

from __future__ import annotations

import csv
import os
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from scrape_excel_pipeline.contacts.catalog import REQUIRED_COLUMNS
from scrape_excel_pipeline.contacts.normalize import (
    display_host,
    is_directory_or_social_host,
    normalize_website,
    registrable_root,
    url_host,
)
from scrape_excel_pipeline.contacts.policy import redact_value
from scrape_excel_pipeline.core.cleaner import clean_text
from scrape_excel_pipeline.core.exporter import sanitize_excel_string
from scrape_excel_pipeline.discovery.search import SearchResult, is_public_result_url

CATALOG_COLUMNS: tuple[str, ...] = (
    *REQUIRED_COLUMNS,
    "niche",
    "query",
    "rank",
    "source_url",
)

# Search-result noise that is not a company's own site: listicles, review and
# ranking portals, B2B data brokers, job boards, search engines and news media.
# Shared social/directory hosts live in contacts/normalize.py.
_DISCOVERY_DENY_DOMAINS = frozenset(
    {
        "themanifest.com",
        "techbehemoths.com",
        "topdevelopers.co",
        "softwaresuggest.com",
        "selectedfirms.co",
        "builtin.com",
        "f6s.com",
        "zoominfo.com",
        "dnb.com",
        "owler.com",
        "rocketreach.co",
        "apollo.io",
        "pitchbook.com",
        "wellfound.com",
        "angel.co",
        "instahyre.com",
        "foundit.in",
        "shine.com",
        "internshala.com",
        "apna.co",
        "timesjobs.com",
        "monsterindia.com",
        "cutshort.io",
        "trustpilot.com",
        "mouthshut.com",
        "exportersindia.com",
        "yellowpages.in",
        "grotal.com",
        "asklaila.com",
        "bing.com",
        "duckduckgo.com",
        "yahoo.com",
        "indiatimes.com",
        "ndtv.com",
        "thehindu.com",
        "hindustantimes.com",
        "livemint.com",
        "business-standard.com",
        "moneycontrol.com",
        "yourstory.com",
        "inc42.com",
        "forbes.com",
        "slideshare.net",
        "scribd.com",
        "issuu.com",
        "behance.net",
        "dribbble.com",
        "stackoverflow.com",
    }
)

DROP_INVALID_URL = "invalid_url"
DROP_DIRECTORY_OR_SOCIAL = "directory_or_social"
DROP_LISTING_OR_MEDIA = "listing_or_media"
DROP_DUPLICATE_DOMAIN = "duplicate_domain"
DROP_OVER_LIMIT = "over_limit"

_TITLE_SEPARATOR_RE = re.compile(r"\s+(?:\||-|\u2013|\u2014|::|\u00b7|\u2022)\s+")
_NON_ALNUM_RE = re.compile(r"[^0-9a-z]+")
_GENERIC_SEGMENTS = frozenset(
    {
        "home",
        "homepage",
        "home page",
        "welcome",
        "index",
        "official site",
        "official website",
        "contact",
        "contact us",
        "about",
        "about us",
    }
)
MAX_NAME_CHARS = 200


@dataclass(frozen=True)
class Candidate:
    """One company website discovered by search."""

    company_name: str
    website_url: str
    domain: str
    root: str
    website_title: str
    rank: int
    query: str
    source_url: str

    def to_row(self, niche: str) -> dict[str, str]:
        return {
            "company_name": _safe_cell(self.company_name),
            "company_website": _safe_cell(self.website_url),
            "website_title": _safe_cell(self.website_title),
            "niche": _safe_cell(niche),
            "query": _safe_cell(self.query),
            "rank": _safe_cell(str(self.rank)),
            "source_url": _safe_cell(self.source_url),
        }


@dataclass
class CandidateSet:
    candidates: list[Candidate] = field(default_factory=list)
    dropped: Counter[str] = field(default_factory=Counter)
    results_seen: int = 0


def _safe_cell(value: str) -> str:
    """Redact emails, then apply the shared CWE-1236 rule (prefix ``'``, never strip)."""
    return sanitize_excel_string(redact_value(value or "")) or ""


def _alnum(value: str) -> str:
    return _NON_ALNUM_RE.sub("", value.lower())


def result_root(url: str) -> str:
    """Registrable root of a result URL, or ``""`` when the URL is unusable."""
    normalized = normalize_website(url)
    host = display_host(url_host(normalized)) if normalized else ""
    return registrable_root(host) if host else ""


def result_host(url: str) -> str:
    """Display host of a valid result URL (``""`` otherwise); used for host-only logging."""
    if not is_public_result_url(url):
        return ""
    normalized = normalize_website(url)
    return display_host(url_host(normalized)) if normalized else ""


def guess_company_name(title: str, profile_name: str, root: str) -> str:
    """Prefer Brave's ``profile.name``; else the title segment naming the site; else the root."""
    label = _alnum(root.split(".", 1)[0]) if root else ""
    profile = clean_text(profile_name) or ""
    if profile and not ("." in profile and " " not in profile):
        return profile[:MAX_NAME_CHARS]
    text = clean_text(title) or ""
    segments = [
        segment.strip()
        for segment in _TITLE_SEPARATOR_RE.split(text)
        if segment.strip() and segment.strip().lower() not in _GENERIC_SEGMENTS
    ]
    if segments:
        if len(segments) == 1:
            return segments[0][:MAX_NAME_CHARS]
        if label:
            for segment in segments:
                compact = _alnum(segment)
                if compact and (compact in label or label in compact):
                    return segment[:MAX_NAME_CHARS]
        return min(segments, key=len)[:MAX_NAME_CHARS]
    if label:
        return root.split(".", 1)[0].replace("-", " ").title()
    return root


def _classify(url: str) -> tuple[str, str, str]:
    """Return ``(reason, homepage, root)``; ``reason`` is empty when usable."""
    if not is_public_result_url(url):
        return DROP_INVALID_URL, "", ""
    normalized = normalize_website(url)
    if not normalized:
        return DROP_INVALID_URL, "", ""
    host = url_host(normalized)
    domain = display_host(host)
    if not domain:
        return DROP_INVALID_URL, "", ""
    if is_directory_or_social_host(domain):
        return DROP_DIRECTORY_OR_SOCIAL, "", ""
    if any(domain == d or domain.endswith("." + d) for d in _DISCOVERY_DENY_DOMAINS):
        return DROP_LISTING_OR_MEDIA, "", ""
    root = registrable_root(domain)
    if not root:
        return DROP_INVALID_URL, "", ""
    scheme = urlsplit(normalized).scheme or "https"
    # Keep the result's own host when it is the site itself (apex or www); for other
    # subdomains (blog., careers.) start at the registrable root's homepage.
    homepage_host = host if domain == root else root
    return "", f"{scheme}://{homepage_host}/", root


def classify_result_url(url: str) -> str:
    """Per-result drop reason (``""`` when the URL is a usable company site).

    Cross-result reasons (duplicate domain, over limit) are decided later by
    :func:`build_candidates`.
    """
    return _classify(url)[0]


def build_candidates(results: Iterable[SearchResult], *, limit: int) -> CandidateSet:
    """Filter, dedupe by root (best rank wins), name, and cap search results."""
    if limit < 1:
        raise ValueError("limit must be >= 1")
    out = CandidateSet()
    best: dict[str, tuple[int, int, Candidate]] = {}
    for order, result in enumerate(results):
        out.results_seen += 1
        reason, homepage, root = _classify(result.url)
        if reason:
            out.dropped[reason] += 1
            continue
        candidate = Candidate(
            company_name=guess_company_name(result.title, result.profile_name, root),
            website_url=homepage,
            domain=display_host(url_host(homepage)),
            root=root,
            website_title=result.title,
            rank=result.rank,
            query=result.query,
            source_url=result.url,
        )
        previous = best.get(root)
        if previous is None:
            best[root] = (result.rank, order, candidate)
            continue
        out.dropped[DROP_DUPLICATE_DOMAIN] += 1
        if result.rank < previous[0]:
            best[root] = (result.rank, previous[1], candidate)
    ordered = sorted(best.values(), key=lambda item: (item[0], item[1]))
    out.candidates = [item[2] for item in ordered[:limit]]
    if len(ordered) > limit:
        out.dropped[DROP_OVER_LIMIT] += len(ordered) - limit
    return out


def write_catalog_csv(candidates: Iterable[Candidate], niche: str, path: Path) -> Path:
    """Write the catalog CSV (UTF-8 with BOM) atomically via ``.tmp`` + ``os.replace``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    with tmp.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(CATALOG_COLUMNS))
        writer.writeheader()
        for candidate in candidates:
            writer.writerow(candidate.to_row(niche))
    os.replace(tmp, target)
    return target


__all__ = [
    "CATALOG_COLUMNS",
    "Candidate",
    "CandidateSet",
    "build_candidates",
    "classify_result_url",
    "guess_company_name",
    "result_host",
    "result_root",
    "write_catalog_csv",
]
