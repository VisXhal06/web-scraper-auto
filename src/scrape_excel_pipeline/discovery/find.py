"""``scrape-tool find``: niche -> web search -> company catalog -> contacts pipeline.

Flow: build queries from the niche (+ location, or explicit ``--query`` overrides),
fetch a budgeted number of search pages (a minimized per-result record is archived to
Bronze under ``discovery``; snippets and profiles never are), turn results into a
deduplicated company catalog CSV under ``data/discovery/<slug>/``, then run the
contacts pipeline on it against the niche's own Silver store
(``contacts_<slug>.db`` / ``.duckdb``) with ``full_run=False``. The base contacts
store is never touched. Gold goes to ``data/gold/contacts/<slug>/<slug>.<fmt>``.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import structlog

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts.policy import redact_value
from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.contacts.runner import (
    TEMPLATE_NAME,
    ContactsRunner,
    ContactsRunOptions,
    ContactsRunSummary,
)
from scrape_excel_pipeline.contacts.storage_duckdb import read_lock_file
from scrape_excel_pipeline.discovery.candidates import (
    build_candidates,
    classify_result_url,
    result_host,
    result_root,
    write_catalog_csv,
)
from scrape_excel_pipeline.discovery.search import (
    BRAVE_MAX_OFFSET,
    SERPER_MAX_OFFSET,
    SearchBudgetExhausted,
    SearchPage,
    SearchProvider,
    SearchRateLimited,
    SearchResult,
    make_search_provider,
    validate_query,
)
from scrape_excel_pipeline.models import utcnow
from scrape_excel_pipeline.storage.bronze import BronzeArchive
from scrape_excel_pipeline.storage.sqlite_ops import RunLockedError, lease_is_live, read_run_lease

logger = structlog.get_logger(__name__)

DISCOVERY_NAME = "discovery"
DEFAULT_LIMIT = 30
MAX_LIMIT = 500
DEFAULT_PAGES = 3
MAX_PAGES = 10
_SLUG_RE = re.compile(r"[^a-z0-9]+")
MAX_SLUG_CHARS = 60
_BACKENDS = ("sqlite", "duckdb")


@dataclass
class FindOptions:
    niche: str
    location: str | None = None
    queries: list[str] = field(default_factory=list)
    limit: int = DEFAULT_LIMIT
    pages: int = DEFAULT_PAGES
    country: str = "IN"
    formats: list[str] | None = None
    backend: str | None = None
    offline_search_dir: Path | None = None
    offline_fixtures_dir: Path | None = None
    dry_run: bool = False
    run_id: str | None = None


@dataclass
class FindSummary:
    niche: str
    slug: str
    status: str = "running"
    queries: list[str] = field(default_factory=list)
    requests_used: int = 0
    budget_exhausted: bool = False
    # Brave answered 429 / QUOTA_LIMITED and search stopped early.
    rate_limited: bool = False
    results_seen: int = 0
    candidates_kept: int = 0
    dropped: dict[str, int] = field(default_factory=dict)
    catalog_path: Path | None = None
    contacts: ContactsRunSummary | None = None

    @property
    def outputs(self) -> list[Path]:
        return list(self.contacts.outputs) if self.contacts else []

    @property
    def companies_crawled(self) -> int:
        return self.contacts.companies_fetched if self.contacts else 0

    @property
    def contacts_kept(self) -> int:
        return self.contacts.contacts_clean if self.contacts else 0

    @property
    def personal_emails_dropped(self) -> int:
        return self.contacts.personal_emails_dropped if self.contacts else 0


def niche_slug(niche: str, location: str | None = None) -> str:
    """Filesystem-safe lowercase slug such as ``it-companies-ahmedabad``."""
    text = f"{niche} {location or ''}".lower()
    slug = _SLUG_RE.sub("-", text).strip("-")[:MAX_SLUG_CHARS].strip("-")
    return slug or "niche"


def store_name_for(slug: str) -> str:
    """Per-niche Silver store name: ``contacts_<slug>`` (``.db`` or ``.duckdb``)."""
    return f"{TEMPLATE_NAME}_{slug}"


def discovery_run_label(
    slug: str,
    queries: list[str],
    location: str | None,
    country: str,
    limit: int,
    pages: int,
) -> str:
    """Recall-gate label ``contacts:<slug>:<hash>`` of the discovery parameters.

    Only runs with the same sorted queries, location, country, limit and pages share a
    baseline, so ``--limit 100`` followed by ``--limit 5`` never trips the gate.
    """
    params = {
        "queries": sorted(queries),
        "location": " ".join((location or "").split()).casefold(),
        "country": (country or "").strip().upper(),
        "limit": int(limit),
        "pages": int(pages),
    }
    blob = json.dumps(params, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(blob.encode("utf-8")).hexdigest()[:10]
    return f"{TEMPLATE_NAME}:{slug}:{digest}"


def build_queries(niche: str, location: str | None, overrides: list[str] | None) -> list[str]:
    """Explicit ``--query`` values win; otherwise ``"<niche> <location>"``."""
    raw = [q for q in (overrides or []) if q and q.strip()]
    if not raw:
        raw = [f"{niche} {location}" if location and location.strip() else niche]
    queries: list[str] = []
    for query in raw:
        cleaned = validate_query(query)
        if cleaned not in queries:
            queries.append(cleaned)
    return queries


def _bronze_result(rank: int, url: str, title: str) -> dict[str, Any]:
    """Minimized result: kept sites keep URL + title; dropped ones keep the host only."""
    reason = classify_result_url(url)
    if reason:
        return {
            "rank": rank,
            "host": result_host(url),
            "kept": False,
            "drop_reason": reason,
        }
    return {
        "rank": rank,
        "url": redact_value(url),
        "title": redact_value(title),
        "kept": True,
        "drop_reason": None,
    }


def _bronze_record(page: SearchPage, run_id: str, niche: str) -> dict[str, Any]:
    """Minimized search page for Bronze.

    Never archives the raw payload: descriptions, extra snippets, profiles and every
    other field can carry names and phone numbers of people. No request headers (so
    no key) either.
    """
    return {
        "run_id": run_id,
        "template": DISCOVERY_NAME,
        "provider": page.provider,
        "niche": niche,
        "query": page.query,
        "offset": page.offset,
        "status_code": page.status_code,
        "fetched_at_utc": page.fetched_at_utc,
        "more_results_available": page.more_results_available,
        "result_count": len(page.results),
        "pii_redacted": True,
        "results": [_bronze_result(r.rank, r.url, r.title) for r in page.results],
    }


class NicheFinder:
    """Run niche discovery with injectable search provider, fetcher, store, and clock."""

    def __init__(
        self,
        settings: Settings,
        *,
        provider: SearchProvider | None = None,
        fetcher: Any | None = None,
        store: ContactRepository | None = None,
        now_fn: Callable[[], datetime] = utcnow,
        session_factory: Callable[[], Any] | None = None,
    ) -> None:
        self.settings = settings
        self._provider = provider
        self._fetcher = fetcher
        self._store = store
        self._now_fn = now_fn
        self._session_factory = session_factory

    def _read_store_lease(self, backend: str, name: str) -> dict[str, str] | None:
        """Current lease of the niche store without taking it or creating the file."""
        if self._store is not None:
            return self._store.read_run_lock()
        if backend == "duckdb":
            return read_lock_file(self.settings.duckdb_dir / f"{name}.duckdb")
        path = self.settings.sqlite_dir / f"{name}.db"
        if not path.is_file():
            return None
        try:
            conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                has_meta = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'"
                ).fetchone()
                return read_run_lease(conn) if has_meta is not None else None
            finally:
                conn.close()
        except sqlite3.DatabaseError as exc:
            # Advisory only: the runner's real acquisition stays the guarantee.
            logger.warning("find_lock_precheck_failed", store=name, error=str(exc))
            return None

    def _check_store_unlocked(self, backend: str, name: str) -> None:
        """Refuse early (before billed search) when another run holds a live lock."""
        lease = self._read_store_lease(backend, name)
        if not lease_is_live(lease, self._now_fn()):
            return
        assert lease is not None
        raise RunLockedError(
            f"Contacts store {name} ({backend}) is locked by run {lease.get('run_id')!r} "
            f"({lease.get('owner', 'unknown owner')}) until {lease.get('expires_at_utc')}; "
            "another run is in progress. No search requests were made. Wait for it to "
            f"finish, then inspect it with: scrape-tool db unlock --store {name} "
            f"--backend {backend} (add --force only if that process is dead)."
        )

    def _search(
        self,
        provider: SearchProvider,
        queries: list[str],
        budget: int,
        bronze: BronzeArchive,
        run_id: str,
        summary: FindSummary,
    ) -> list[SearchResult]:
        """Round-robin pages across queries until the budget or the results run out."""
        results: list[SearchResult] = []
        seen_roots: set[str] = set()
        active = list(queries)
        offset = 0
        max_offset = max(BRAVE_MAX_OFFSET, SERPER_MAX_OFFSET)
        while active and offset <= max_offset and provider.requests_used < budget:
            still_active: list[str] = []
            for query in active:
                if provider.requests_used >= budget:
                    break
                try:
                    page = provider.search_page(query, offset)
                except SearchBudgetExhausted:
                    summary.budget_exhausted = True
                    return results
                except SearchRateLimited as exc:
                    summary.rate_limited = True
                    logger.warning("find_search_rate_limited", error=str(exc))
                    return results
                bronze.append(
                    _bronze_record(page, run_id, summary.niche), page.fetched_at_utc.date()
                )
                page_roots = {root for r in page.results if (root := result_root(r.url))}
                new_roots = page_roots - seen_roots
                seen_roots |= page_roots
                results.extend(page.results)
                if page.results and new_roots and page.more_results_available:
                    still_active.append(query)
            active = still_active
            offset += 1
        if active and provider.requests_used >= budget:
            summary.budget_exhausted = True
        return results

    def run(self, options: FindOptions) -> FindSummary:
        niche = " ".join((options.niche or "").split())
        if not niche:
            raise ValueError("Niche is empty")
        if not 1 <= options.pages <= MAX_PAGES:
            raise ValueError(f"pages must be between 1 and {MAX_PAGES}")
        if not 1 <= options.limit <= MAX_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_LIMIT}")
        queries = build_queries(niche, options.location, options.queries)
        slug = niche_slug(niche, options.location)
        started = self._now_fn()
        stamp = started.strftime("%Y%m%dT%H%M%SZ")
        run_id = options.run_id or f"find-{slug[:30]}-{stamp}-{uuid.uuid4().hex[:6]}"
        summary = FindSummary(niche=niche, slug=slug, queries=queries)
        backend = (options.backend or self.settings.contacts_backend).strip().lower()
        if backend not in _BACKENDS:
            raise ValueError(
                f"Unsupported contacts storage backend {backend!r}; "
                f"choose from: {', '.join(_BACKENDS)}"
            )
        if not options.dry_run:
            # A dry run never touches the store, so only real runs check the lock.
            self._check_store_unlocked(backend, store_name_for(slug))

        provider = self._provider or make_search_provider(
            self.settings,
            max_requests=options.pages,
            country=options.country,
            offline_dir=options.offline_search_dir,
            session_factory=self._session_factory,
            now_fn=self._now_fn,
        )
        bronze = BronzeArchive(self.settings.bronze_dir, DISCOVERY_NAME)
        try:
            results = self._search(provider, queries, options.pages, bronze, run_id, summary)
        finally:
            summary.requests_used = provider.requests_used
            if self._provider is None:
                provider.close()

        built = build_candidates(results, limit=options.limit)
        summary.results_seen = built.results_seen
        summary.candidates_kept = len(built.candidates)
        summary.dropped = dict(sorted(built.dropped.items()))
        catalog_path = self.settings.data_dir / DISCOVERY_NAME / slug / f"{stamp}-catalog.csv"
        summary.catalog_path = write_catalog_csv(built.candidates, niche, catalog_path)
        logger.info(
            "find_search_complete",
            niche=niche,
            queries=len(queries),
            requests_used=summary.requests_used,
            results=summary.results_seen,
            candidates=summary.candidates_kept,
            dropped=summary.dropped,
        )
        if not built.candidates:
            summary.status = "rate_limited" if summary.rate_limited else "no_candidates"
            return summary
        if options.dry_run:
            summary.status = "dry_run"
            return summary

        contacts = ContactsRunner(
            self.settings, fetcher=self._fetcher, store=self._store, now_fn=self._now_fn
        ).run(
            ContactsRunOptions(
                catalog_path=summary.catalog_path,
                limit=None,
                formats=options.formats,
                offline_dir=options.offline_fixtures_dir,
                run_id=run_id,
                base_name=slug,
                backend=options.backend,
                full_run=False,
                run_label=discovery_run_label(
                    slug, queries, options.location, options.country, options.limit, options.pages
                ),
                output_dir=self.settings.gold_dir / TEMPLATE_NAME / slug,
                scope_export_to_catalog=True,
                store_name=store_name_for(slug),
            )
        )
        summary.contacts = contacts
        summary.status = contacts.status
        if contacts.status == "success":
            bronze.prune(self.settings.bronze_retention_days, today=self._now_fn().date())
        return summary


__all__ = [
    "DEFAULT_LIMIT",
    "DEFAULT_PAGES",
    "FindOptions",
    "FindSummary",
    "MAX_PAGES",
    "NicheFinder",
    "build_queries",
    "discovery_run_label",
    "niche_slug",
    "store_name_for",
]
