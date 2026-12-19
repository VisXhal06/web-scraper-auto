"""URL frontier: seed generation, discovery filtering, max-pages caps, sitemap parsing."""

from __future__ import annotations

import html
import re
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Sequence
from urllib.parse import quote_plus, urlsplit

from scrape_excel_pipeline.core.cleaner import canonicalize_external_url
from scrape_excel_pipeline.storage.state_db import QueuedURL, StateDB
from scrape_excel_pipeline.templates_engine import SourceConfig, Template

LOC_RE = re.compile(r"<loc>\s*(.*?)\s*</loc>", re.IGNORECASE | re.DOTALL)


def host_allowed(url: str, allowlist: Sequence[str]) -> bool:
    """Return True when the URL host equals or is a subdomain of an allowlisted domain."""
    if not allowlist:
        return False
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower().rstrip(".")
    except ValueError:
        return False
    if not host or parts.scheme.lower() not in {"http", "https"}:
        return False
    for raw in allowlist:
        domain = str(raw).strip().lower().rstrip(".")
        if domain.startswith("*."):
            domain = domain[2:]
        elif domain.startswith("."):
            domain = domain[1:]
        if not domain:
            continue
        if host == domain or host.endswith("." + domain):
            return True
    return False


def build_seed_urls(source: SourceConfig, keywords: Sequence[str] = ()) -> list[str]:
    """Build initial URLs from start_urls and a search URL template + keywords."""
    urls: list[str] = []

    def _add(candidate: str) -> None:
        canonical = canonicalize_external_url(candidate)
        if canonical and canonical not in urls:
            urls.append(canonical)

    for start in source.start_urls:
        _add(start)

    template = source.search_url_template
    if template:
        cleaned_keywords = [str(k).strip() for k in keywords if str(k).strip()]
        has_keyword_slot = "{keyword}" in template
        has_page_slot = "{page}" in template
        if has_keyword_slot:
            for keyword in cleaned_keywords:
                candidate = template.replace("{keyword}", quote_plus(keyword))
                if has_page_slot:
                    candidate = candidate.replace("{page}", "1")
                _add(candidate)
        else:
            # Templates without a keyword slot (e.g. page-number pagination) need one seed set.
            candidate = template.replace("{page}", "1") if has_page_slot else template
            _add(candidate)
    return urls


def parse_sitemap_urls(xml_text: str, include_patterns: Sequence[str] = ()) -> list[str]:
    """Extract <loc> URLs from a sitemap or sitemap index, filtered by regex patterns."""
    raw_locs: list[str] = []
    try:
        root = ET.fromstring(xml_text.strip())
        for element in root.iter():
            tag = element.tag.rsplit("}", 1)[-1].lower()
            if tag == "loc" and element.text:
                raw_locs.append(element.text.strip())
    except ET.ParseError:
        raw_locs = [html.unescape(match.strip()) for match in LOC_RE.findall(xml_text)]
    urls: list[str] = []
    for loc in raw_locs:
        if not loc.startswith(("http://", "https://")):
            continue
        if include_patterns and not any(re.search(pattern, loc) for pattern in include_patterns):
            continue
        canonical = canonicalize_external_url(loc)
        if canonical and canonical not in urls:
            urls.append(canonical)
    return urls


class Frontier:
    """Run-scoped queue controller backed by ``StateDB.url_queue``."""

    def __init__(
        self,
        state_db: StateDB,
        template: Template,
        keywords: Sequence[str],
        run_id: str,
        max_pages_override: int | None = None,
        *,
        default_max_pages: int = 5,
    ) -> None:
        self.db = state_db
        self.template = template
        self.keywords = [str(k).strip() for k in keywords if str(k).strip()]
        self.run_id = run_id
        self.max_pages_override = max_pages_override
        self.default_max_pages = max(1, int(default_max_pages))
        self._source_map: dict[str, SourceConfig] = {s.name: s for s in template.sources}
        self._enqueued_counts: dict[str, int] = {s.name: 0 for s in template.sources}

    def max_pages_for(self, source_name: str) -> int:
        if self.max_pages_override is not None:
            return max(1, int(self.max_pages_override))
        source = self._source_map.get(source_name)
        if source is not None and source.max_pages is not None:
            return max(1, int(source.max_pages))
        return self.default_max_pages

    def seed(self, sources: Sequence[SourceConfig]) -> int:
        """Enqueue seed URLs for selected sources (bounded by each source's max_pages)."""
        enqueued = 0
        for source in sources:
            cap = self.max_pages_for(source.name)
            for url in build_seed_urls(source, self.keywords):
                if self._enqueued_counts.get(source.name, 0) >= cap:
                    break
                if source.domain_allowlist and not host_allowed(url, source.domain_allowlist):
                    continue
                if self.db.enqueue_url(
                    url,
                    adapter_name=source.name,
                    keyword=None,
                    page_number=1,
                    run_id=self.run_id,
                ):
                    self._enqueued_counts[source.name] = (
                        self._enqueued_counts.get(source.name, 0) + 1
                    )
                    enqueued += 1
        return enqueued

    def next_pending(self) -> QueuedURL | None:
        return self.db.pop_pending(self.run_id)

    def enqueue_discovery(
        self, urls: Iterable[str], source: SourceConfig, current_page: int
    ) -> int:
        """Enqueue validated next-page links from ``current_page`` within host/cap rules."""
        cap = self.max_pages_for(source.name)
        enqueued = 0
        if current_page >= cap:
            return 0
        for raw_url in urls:
            if self._enqueued_counts.get(source.name, 0) >= cap:
                break
            canonical = canonicalize_external_url(raw_url)
            if not canonical:
                continue
            if not host_allowed(canonical, source.domain_allowlist):
                continue
            if self.db.enqueue_url(
                canonical,
                adapter_name=source.name,
                keyword=None,
                page_number=current_page + 1,
                run_id=self.run_id,
            ):
                self._enqueued_counts[source.name] = self._enqueued_counts.get(source.name, 0) + 1
                enqueued += 1
        return enqueued
