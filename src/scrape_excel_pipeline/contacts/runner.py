"""Contacts orchestration: catalog -> fetch -> PII policy -> Bronze -> Silver -> Gold.

Per company: fetch the homepage plus up to ``max_extra_pages`` same-site
contact/about pages through the shared fetcher (SSRF guard, robots.txt, pacing,
retries, soft-block detection), extract contacts, apply the PII edge policy,
archive redacted HTML to Bronze, classify IT relevance, validate rows, and
UPSERT into the contacts Silver store (SQLite by default, optional DuckDB via
``--backend duckdb`` / ``CONTACTS_BACKEND``). Gold files are only written when
the recall gate passes.
"""

from __future__ import annotations

import contextlib
import re
import uuid
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import structlog
from pydantic import ValidationError

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts.catalog import CompanyTarget, load_catalog
from scrape_excel_pipeline.contacts.classifier import classify_site_pages, classify_site_text
from scrape_excel_pipeline.contacts.export import export_contacts_bundle
from scrape_excel_pipeline.contacts.extract import (
    ContactProfile,
    MergedContact,
    PageExtraction,
    extract_contacts_from_html,
    merge_extractions,
)
from scrape_excel_pipeline.contacts.models import (
    CompanyRow,
    ContactRow,
    canonical_contact_id,
    validation_error_summary,
)
from scrape_excel_pipeline.contacts.normalize import (
    display_host,
    is_directory_or_social_host,
    registrable_root,
    url_host,
)
from scrape_excel_pipeline.contacts.policy import (
    FOREIGN_DOMAIN_EMAIL_DROPPED,
    OFF_SITE_SOURCE_DROPPED,
    PERSONAL_EMAIL_DROPPED,
    apply_contact_policy,
    redact_text,
    redact_value,
)
from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.contacts.storage_duckdb import DuckDBContactStore
from scrape_excel_pipeline.core.cleaner import canonicalize_external_url, clean_text
from scrape_excel_pipeline.core.exporter import SUPPORTED_FORMATS
from scrape_excel_pipeline.core.fetcher import (
    FetchError,
    FetchResult,
    FixtureFetcher,
    PoliteFetcher,
    load_fixture_manifest,
)
from scrape_excel_pipeline.core.html_doc import parse_html_document
from scrape_excel_pipeline.core.validator import evaluate_quality_gate
from scrape_excel_pipeline.models import utcnow
from scrape_excel_pipeline.storage.bronze import BronzeArchive

logger = structlog.get_logger(__name__)

TEMPLATE_NAME = "contacts"
DEFAULT_BASE_NAME = "contacts_catalog"
DEFAULT_MAX_EXTRA_PAGES = 3
MAX_DROP_PCT = 0.25
DELIST_AFTER_MISSES = 2
# Silver store file stem: lowercase letters, digits, ``_`` and ``-`` (no path parts).
STORE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,99}$")

# Lower rank = fetched first.
_LINK_KEYWORDS: tuple[tuple[int, re.Pattern[str]], ...] = (
    (0, re.compile(r"contact|reach[-_ ]?us|get[-_ ]?in[-_ ]?touch", re.IGNORECASE)),
    (1, re.compile(r"about|who[-_ ]?we[-_ ]?are|company", re.IGNORECASE)),
    (2, re.compile(r"enquir|inquir|support|locations?|offices?", re.IGNORECASE)),
)
# Team/people pages list named individuals (often with personal mobiles) and are
# out of scope for organisational contacts, so they are never crawled even when a
# positive keyword also matches (``/about/team``, ``/company/leadership``).
_PEOPLE_PAGE_RE = re.compile(
    r"team|people|leadership|staff|members?\b|profiles?|founders?|directors?|"
    r"management|board|author|employees?|our[-_ ]?experts",
    re.IGNORECASE,
)
_SKIP_EXTENSIONS = (
    ".pdf",
    ".jpg",
    ".jpeg",
    ".png",
    ".gif",
    ".svg",
    ".webp",
    ".zip",
    ".doc",
    ".docx",
    ".xls",
    ".xlsx",
    ".ppt",
    ".pptx",
    ".mp4",
    ".mp3",
)


@dataclass(frozen=True)
class LinkDiscovery:
    """Capped, deterministic same-site contact/about links from one page."""

    urls: tuple[str, ...]
    capped: bool


def discover_contact_links(
    body: str,
    base_url: str,
    site_roots: Sequence[str] | set[str],
    *,
    max_links: int = DEFAULT_MAX_EXTRA_PAGES,
) -> LinkDiscovery:
    """Return up to ``max_links`` same-site contact/about URLs ranked by keyword.

    Only http(s) anchors whose host shares a site root are considered; fragments
    and tracking parameters are stripped. Order is (keyword rank, URL).
    ``capped`` is True when more candidates existed than were returned.
    """
    roots = {root.strip().lower() for root in site_roots if root}
    if not body or not body.strip() or max_links < 1:
        return LinkDiscovery((), False)
    try:
        tree = parse_html_document(body)
    except Exception:
        return LinkDiscovery((), False)
    base_canonical = canonicalize_external_url(base_url)
    ranked: dict[str, int] = {}
    for anchor in tree.xpath("//a[@href]"):
        href = (anchor.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        absolute = canonicalize_external_url(urljoin(base_url, href))
        if not absolute or absolute == base_canonical:
            continue
        if redact_value(absolute) != absolute:
            continue  # never fetch, log, or archive URLs that carry an email address
        host = display_host(url_host(absolute))
        if not host or registrable_root(host) not in roots:
            continue
        path = urlsplit(absolute).path.lower()
        if path.endswith(_SKIP_EXTENSIONS):
            continue
        text = clean_text(anchor.text_content()) or ""
        haystack = f"{path} {text}"
        if _PEOPLE_PAGE_RE.search(haystack):
            continue
        rank = next((r for r, pattern in _LINK_KEYWORDS if pattern.search(haystack)), None)
        if rank is None:
            continue
        previous = ranked.get(absolute)
        if previous is None or rank < previous:
            ranked[absolute] = rank
    ordered = sorted(ranked.items(), key=lambda item: (item[1], item[0]))
    selected = tuple(url for url, _ in ordered[:max_links])
    return LinkDiscovery(selected, len(ordered) > max_links)


@dataclass
class ContactsRunOptions:
    catalog_path: Path
    limit: int | None = None
    formats: list[str] | None = None
    offline_dir: Path | None = None
    dry_run: bool = False
    run_id: str | None = None
    max_extra_pages: int = DEFAULT_MAX_EXTRA_PAGES
    base_name: str = DEFAULT_BASE_NAME
    backend: str | None = None
    # False keeps companies absent from this catalog active (used by niche discovery
    # runs so one niche never delists companies discovered by another).
    full_run: bool = True
    # Runs-table label for the recall-gate baseline (default ``contacts``). Niche runs
    # use ``contacts:<slug>`` so one niche is never gated against another's volume.
    run_label: str | None = None
    # Gold output directory (default ``<gold_dir>/contacts``).
    output_dir: Path | None = None
    # True exports only contacts of this catalog's companies, not every active row
    # in the Silver store.
    scope_export_to_catalog: bool = False
    # Silver store file stem (default ``contacts`` -> ``contacts.db``/``contacts.duckdb``).
    # Niche discovery uses ``contacts_<slug>`` so niches never share or touch the base
    # store (no cross-delisting, no niche rows in base Gold).
    store_name: str | None = None


@dataclass
class ContactsRunSummary:
    run_id: str
    status: str
    companies_total: int = 0
    companies_fetched: int = 0
    companies_failed: int = 0
    input_rows_skipped: int = 0
    rows_beyond_limit: int = 0
    urls_fetched: int = 0
    urls_failed: int = 0
    contacts_clean: int = 0
    rows_new: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    rows_quarantined: int = 0
    rows_delisted: int = 0
    policy_drops: dict[str, int] = field(default_factory=dict)
    gate_reason: str = ""
    baseline_median: float | None = None
    outputs: list[Path] = field(default_factory=list)

    @property
    def personal_emails_dropped(self) -> int:
        return int(self.policy_drops.get(PERSONAL_EMAIL_DROPPED, 0))


@dataclass
class _CompanyCrawl:
    target: CompanyTarget
    homepage: FetchResult | None = None
    bodies: list[str] = field(default_factory=list)
    pages: list[PageExtraction] = field(default_factory=list)
    pages_fetched: int = 0
    pages_failed: int = 0
    capped: bool = False

    @property
    def completed(self) -> bool:
        return self.homepage is not None and self.pages_failed == 0 and not self.capped


def _redacted_skip_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Strip email addresses (any encoding) from user-supplied CSV cells before quarantine."""
    return {
        key: redact_value(value) if isinstance(value, str) else value
        for key, value in payload.items()
    }


def _as_utc(value: datetime, name: str = "now") -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _contact_row(
    crawl: _CompanyCrawl,
    contact: MergedContact,
    *,
    contact_type: str,
    is_primary: bool,
    classification: dict[str, Any],
    fetched_at: datetime,
) -> dict[str, Any]:
    target = crawl.target
    return {
        "canonical_id": canonical_contact_id(target.domain, contact_type, contact.value),
        "company_domain": target.domain,
        "company_name": target.company_name,
        "website_url": target.website_url,
        "source_url": contact.sources[0] if contact.sources else target.website_url,
        "contact_type": contact_type,
        "contact_value": contact.value,
        "is_primary": is_primary,
        "confidence": contact.confidence,
        "methods": list(contact.methods),
        "sources": list(contact.sources),
        "context": contact.context[:200],
        "it_label": classification["it_label"],
        "it_score": classification["it_score"],
        "it_evidence": classification["it_evidence"],
        "fetched_at_utc": fetched_at,
    }


def apply_store_retention(
    store: ContactRepository, settings: Settings, now_utc: datetime
) -> dict[str, int]:
    """Apply the configured Silver retention settings to one contacts store."""
    return store.apply_retention(
        now_utc=now_utc,
        dead_letter_days=settings.dead_letter_retention_days,
        change_history_days=settings.change_history_retention_days,
        quarantine_days=settings.quarantine_retention_days,
        delisted_days=settings.delisted_retention_days,
        runs_days=settings.runs_retention_days,
    )


class ContactsRunner:
    """Run the contacts enrichment pipeline with injectable fetcher, store, and clock."""

    def __init__(
        self,
        settings: Settings,
        *,
        fetcher: Any | None = None,
        store: ContactRepository | None = None,
        now_fn: Callable[[], datetime] = utcnow,
    ) -> None:
        self.settings = settings
        self._injected_fetcher = fetcher
        self._injected_store = store
        self._now_fn = now_fn

    def _now(self) -> datetime:
        return _as_utc(self._now_fn(), "now_fn result")

    def _resolve_formats(self, options: ContactsRunOptions) -> list[str]:
        raw_formats = options.formats or list(self.settings.default_formats)
        allowed = set(self.settings.available_formats)
        formats: list[str] = []
        for raw in raw_formats:
            fmt = str(raw).strip().lower().lstrip(".")
            if not fmt:
                continue
            if fmt not in SUPPORTED_FORMATS or fmt not in allowed:
                raise ValueError(
                    f"Unsupported or disabled format {raw!r}; available: "
                    f"{', '.join(sorted(allowed))}"
                )
            if fmt not in formats:
                formats.append(fmt)
        if not formats:
            raise ValueError("At least one output format is required")
        return formats

    def _make_fetcher(self, options: ContactsRunOptions) -> tuple[Any, bool]:
        if self._injected_fetcher is not None:
            return self._injected_fetcher, False
        if options.offline_dir is not None:
            manifest = load_fixture_manifest(Path(options.offline_dir))
            return FixtureFetcher(manifest, now_fn=self._now_fn), True
        fetcher = PoliteFetcher(
            impersonate=self.settings.impersonate,
            min_delay_s=self.settings.min_delay_s,
            user_agent_token=self.settings.user_agent_token,
            now_fn=self._now_fn,
        )
        return fetcher, True

    # ------------------------------------------------------------------ crawl
    def _fetch_page(
        self,
        fetcher: Any,
        url: str,
        *,
        crawl: _CompanyCrawl,
        page_kind: str,
        roots: set[str],
        store: ContactRepository,
        bronze: BronzeArchive,
        run_id: str,
        counts: Counter[str],
        drops: set[tuple[str, str, str]],
    ) -> FetchResult | None:
        safe_url = redact_value(url)
        try:
            result: FetchResult = fetcher.fetch(url)
        except FetchError as exc:
            counts["urls_failed"] += 1
            crawl.pages_failed += 1
            error = redact_value(str(exc))
            store.add_dead_letter(safe_url, exc.status_code, error, self._now(), run_id=run_id)
            logger.warning(
                "contacts_fetch_failed",
                url=safe_url,
                domain=crawl.target.domain,
                status_code=exc.status_code,
                error=error,
            )
            return None
        final_host = display_host(url_host(result.url))
        if not final_host or is_directory_or_social_host(final_host):
            # A redirect onto a social/directory/builder host must not widen the
            # company's site roots (e.g. every *.wixsite.com tenant).
            counts["urls_failed"] += 1
            crawl.pages_failed += 1
            store.add_dead_letter(
                safe_url,
                result.status_code,
                f"redirected_to_directory_or_social: {redact_value(result.url)}",
                self._now(),
                run_id=run_id,
            )
            logger.warning(
                "contacts_redirect_rejected",
                url=safe_url,
                final_url=redact_value(result.url),
                domain=crawl.target.domain,
            )
            return None
        page_roots = roots | {registrable_root(final_host)}
        try:
            extraction = extract_contacts_from_html(result.body, result.url, page_roots)
            filtered = apply_contact_policy(extraction, page_roots)
            archived_body = redact_text(result.body, page_roots)
        except Exception as exc:
            # One malformed page must not fail the whole batch.
            counts["urls_failed"] += 1
            crawl.pages_failed += 1
            store.add_dead_letter(
                safe_url,
                result.status_code,
                f"parse_error: {type(exc).__name__}",
                self._now(),
                run_id=run_id,
            )
            logger.warning(
                "contacts_parse_failed",
                url=safe_url,
                domain=crawl.target.domain,
                error=type(exc).__name__,
            )
            return None
        counts["urls_fetched"] += 1
        crawl.pages_fetched += 1
        roots.update(page_roots)
        drops.update(
            (crawl.target.domain, reason, digest) for reason, digest in filtered.dropped_keys
        )
        crawl.pages.append(filtered.page)
        crawl.bodies.append(result.body)
        fetched_at = _as_utc(result.fetched_at_utc, "fetched_at_utc")
        bronze.append(
            {
                "run_id": run_id,
                "template": TEMPLATE_NAME,
                "company_domain": crawl.target.domain,
                "page_kind": page_kind,
                "url": safe_url,
                "final_url": redact_value(result.url),
                "status_code": result.status_code,
                "fetched_at_utc": fetched_at,
                "content_type": result.content_type,
                "pii_redacted": True,
                "body": archived_body,
            },
            fetched_at.date(),
        )
        return result

    def _crawl_company(
        self,
        fetcher: Any,
        target: CompanyTarget,
        options: ContactsRunOptions,
        **kwargs: Any,
    ) -> _CompanyCrawl:
        crawl = _CompanyCrawl(target=target)
        roots: set[str] = {target.root}
        homepage = self._fetch_page(
            fetcher, target.website_url, crawl=crawl, page_kind="home", roots=roots, **kwargs
        )
        if homepage is None:
            return crawl
        crawl.homepage = homepage
        discovery = discover_contact_links(
            homepage.body, homepage.url, roots, max_links=max(0, options.max_extra_pages)
        )
        crawl.capped = discovery.capped
        for url in discovery.urls:
            self._fetch_page(fetcher, url, crawl=crawl, page_kind="contact", roots=roots, **kwargs)
        return crawl

    # -------------------------------------------------------------------- run
    def _resolve_backend(self, options: ContactsRunOptions) -> str:
        backend = (options.backend or self.settings.contacts_backend).strip().lower()
        valid = ("sqlite", "duckdb")
        if backend not in valid:
            raise ValueError(
                f"Unsupported contacts storage backend {backend!r}; choose from: {', '.join(valid)}"
            )
        return backend

    @staticmethod
    def _store_name(options: ContactsRunOptions) -> str:
        name = options.store_name or TEMPLATE_NAME
        if not STORE_NAME_RE.match(name):
            raise ValueError(f"Invalid contacts store name {name!r}")
        return name

    def _open_store(self, backend: str, name: str = TEMPLATE_NAME) -> ContactRepository:
        backup_dir = self.settings.backup_dir
        if backend == "duckdb":
            return DuckDBContactStore(
                self.settings.duckdb_dir / f"{name}.duckdb", backup_dir=backup_dir
            )
        return ContactStore(self.settings.sqlite_dir / f"{name}.db", backup_dir=backup_dir)

    def run(self, options: ContactsRunOptions) -> ContactsRunSummary:
        """Execute one contacts run. Gate failures return ``aborted_gate`` with no Silver/Gold."""
        started = self._now()
        backend = self._resolve_backend(options)
        formats = self._resolve_formats(options)
        store_name = self._store_name(options)
        catalog = load_catalog(options.catalog_path, limit=options.limit)

        owns_store = self._injected_store is None
        store: ContactRepository = (
            self._injected_store
            if self._injected_store is not None
            else self._open_store(backend, store_name)
        )
        fetcher, owns_fetcher = self._make_fetcher(options)
        run_id = options.run_id or (
            f"{TEMPLATE_NAME}-{started.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
        )
        summary = ContactsRunSummary(run_id=run_id, status="running")
        counts: Counter[str] = Counter()
        # (domain, reason, digest) of dropped values: in-memory unique counting only.
        drop_keys: set[tuple[str, str, str]] = set()
        run_created = False
        lock_held = False
        try:
            if store.fetch_run(run_id) is not None:
                raise ValueError(f"run_id {run_id!r} already exists")
            # One run at a time per store, taken before the runs row exists. A
            # refused run (RunLockedError) writes nothing and is not a failed run.
            store.acquire_run_lock(
                run_id, now_utc=started, ttl_hours=self.settings.run_lock_ttl_hours
            )
            lock_held = True
            run_label = options.run_label or TEMPLATE_NAME
            baseline = store.get_run_baseline(
                run_label, days=7, exclude_run_id=run_id, now_utc=started
            )
            summary.baseline_median = baseline
            store.create_run(
                run_id,
                run_label,
                started,
                config={
                    "catalog": str(options.catalog_path),
                    "limit": options.limit,
                    "formats": formats,
                    "offline": options.offline_dir is not None,
                    "max_extra_pages": options.max_extra_pages,
                    "backend": backend,
                    "store": store_name,
                    "full_run": options.full_run,
                },
            )
            run_created = True
            bronze = BronzeArchive(self.settings.bronze_dir, TEMPLATE_NAME)

            def _heartbeat() -> None:
                # Renew the lease so a run longer than RUN_LOCK_TTL_HOURS is never
                # taken over mid-run; RunLockedError here means it was lost: abort.
                store.renew_run_lock(
                    run_id, now_utc=self._now(), ttl_hours=self.settings.run_lock_ttl_hours
                )

            crawls: list[_CompanyCrawl] = []
            for target in catalog.targets:
                _heartbeat()
                crawls.append(
                    self._crawl_company(
                        fetcher,
                        target,
                        options,
                        store=store,
                        bronze=bronze,
                        run_id=run_id,
                        counts=counts,
                        drops=drop_keys,
                    )
                )

            company_rows: list[dict[str, Any]] = []
            contact_rows: list[dict[str, Any]] = []
            # Rows beyond --limit are counted (rows_beyond_limit), not quarantined.
            input_skipped = [row for row in catalog.skipped if row.reason != "limited"]
            quarantine: list[tuple[str | None, str, dict[str, Any]]] = [
                (None, f"catalog_skipped: {row.reason}", _redacted_skip_payload(row.to_dict()))
                for row in input_skipped
            ]
            for crawl in crawls:
                if crawl.homepage is None:
                    continue
                self._build_rows(crawl, company_rows, contact_rows, quarantine)

            summary.companies_total = len(catalog.targets)
            summary.companies_fetched = sum(1 for c in crawls if c.homepage is not None)
            summary.companies_failed = summary.companies_total - summary.companies_fetched
            summary.input_rows_skipped = len(input_skipped)
            summary.rows_beyond_limit = catalog.limited_rows
            summary.urls_fetched = counts["urls_fetched"]
            summary.urls_failed = counts["urls_failed"]
            summary.contacts_clean = len(contact_rows)
            summary.rows_quarantined = len(quarantine)
            drops = Counter(reason for _, reason, _ in drop_keys)
            summary.policy_drops = dict(sorted(drops.items()))

            gate_ok, gate_reason = evaluate_quality_gate(
                len(contact_rows), baseline, max_drop_pct=MAX_DROP_PCT, min_rows=1
            )
            summary.gate_reason = gate_reason

            def _finish(status: str) -> None:
                store.finish_run(
                    run_id,
                    status,
                    self._now(),
                    companies_total=summary.companies_total,
                    companies_fetched=summary.companies_fetched,
                    companies_failed=summary.companies_failed,
                    contacts_clean=summary.contacts_clean,
                    rows_new=summary.rows_new,
                    rows_updated=summary.rows_updated,
                    rows_unchanged=summary.rows_unchanged,
                    rows_quarantined=summary.rows_quarantined,
                    rows_delisted=summary.rows_delisted,
                    gate_reason=summary.gate_reason,
                )

            if not gate_ok:
                summary.status = "aborted_gate"
                _finish("aborted_gate")
                logger.warning("contacts_run_aborted_gate", run_id=run_id, reason=gate_reason)
                return summary
            if options.dry_run:
                summary.status = "dry_run"
                summary.gate_reason = f"Dry run: {gate_reason}"
                _finish("dry_run")
                return summary

            _heartbeat()  # last ownership check before any Silver write
            observed = self._now()
            applied = store.apply_run_results(run_id, observed, company_rows, contact_rows)
            summary.rows_new = applied["rows_new"]
            summary.rows_updated = applied["rows_updated"]
            summary.rows_unchanged = applied["rows_unchanged"]
            for source_url, reason, payload in quarantine:
                store.add_quarantine(run_id, source_url, reason, payload, observed)

            misses = store.apply_misses(
                run_id,
                observed_contact_ids={str(row["canonical_id"]) for row in contact_rows},
                completed_domains={c.target.domain for c in crawls if c.completed},
                all_domains={t.domain for t in catalog.targets},
                full_run=options.full_run and options.limit is None,
                delist_after_misses=DELIST_AFTER_MISSES,
                now_utc=observed,
            )
            summary.rows_delisted = misses["contacts_delisted"]

            finished = self._now()
            run_counts: dict[str, Any] = {
                "run_id": run_id,
                "template": TEMPLATE_NAME,
                "gate_reason": gate_reason,
                "companies_total": summary.companies_total,
                "companies_fetched": summary.companies_fetched,
                "companies_failed": summary.companies_failed,
                "input_rows_skipped": summary.input_rows_skipped,
                "rows_beyond_limit": summary.rows_beyond_limit,
                "urls_fetched": summary.urls_fetched,
                "urls_failed": summary.urls_failed,
                "contacts_clean": summary.contacts_clean,
                "rows_new": summary.rows_new,
                "rows_updated": summary.rows_updated,
                "rows_unchanged": summary.rows_unchanged,
                "rows_quarantined": summary.rows_quarantined,
                "rows_delisted": summary.rows_delisted,
                "personal_emails_dropped": drops[PERSONAL_EMAIL_DROPPED],
                "foreign_domain_emails_dropped": drops[FOREIGN_DOMAIN_EMAIL_DROPPED],
                "off_site_contacts_dropped": drops[OFF_SITE_SOURCE_DROPPED],
                "baseline_median": baseline,
                "generated_at_utc": finished.replace(microsecond=0).isoformat(),
            }
            summary.outputs = export_contacts_bundle(
                store,
                run_id,
                run_counts,
                "passed",
                options.output_dir or (self.settings.gold_dir / TEMPLATE_NAME),
                options.base_name,
                formats,
                domains=(
                    {t.domain for t in catalog.targets} if options.scope_export_to_catalog else None
                ),
            )
            summary.status = "success"
            _finish("success")
            bronze.prune(self.settings.bronze_retention_days, today=finished.date())
            try:
                apply_store_retention(store, self.settings, finished)
            except Exception:
                # The run already succeeded and Gold is written; retention retries next run.
                logger.exception("contacts_retention_failed", run_id=run_id)
            logger.info(
                "contacts_run_success",
                run_id=run_id,
                contacts_clean=summary.contacts_clean,
                personal_emails_dropped=summary.personal_emails_dropped,
                outputs=[str(path) for path in summary.outputs],
            )
            return summary
        except Exception as exc:
            if run_created:
                try:
                    store.finish_run(
                        run_id,
                        "failed",
                        self._now(),
                        companies_total=summary.companies_total,
                        gate_reason=f"{type(exc).__name__}: {exc}"[:2000],
                    )
                except Exception:
                    logger.exception("contacts_finish_run_failed", run_id=run_id)
            raise
        finally:
            if lock_held:
                try:
                    store.release_run_lock(run_id)
                except Exception:
                    logger.exception("contacts_run_lock_release_failed", run_id=run_id)
            if owns_fetcher:
                with contextlib.suppress(Exception):
                    fetcher.close()
            if owns_store:
                store.close()

    def _build_rows(
        self,
        crawl: _CompanyCrawl,
        company_rows: list[dict[str, Any]],
        contact_rows: list[dict[str, Any]],
        quarantine: list[tuple[str | None, str, dict[str, Any]]],
    ) -> None:
        assert crawl.homepage is not None
        target = crawl.target
        fetched_at = _as_utc(crawl.homepage.fetched_at_utc, "fetched_at_utc")
        profile: ContactProfile = merge_extractions(crawl.pages)
        try:
            classification = classify_site_pages(crawl.bodies).to_dict()
        except Exception:
            # Classification is advisory; a pathological page must not fail the batch.
            classification = classify_site_text("").to_dict()

        candidates: list[dict[str, Any]] = []
        for contact_type, items in (("email", profile.emails), ("phone", profile.phones)):
            for index, contact in enumerate(items):
                candidates.append(
                    _contact_row(
                        crawl,
                        contact,
                        contact_type=contact_type,
                        is_primary=index == 0,
                        classification=classification,
                        fetched_at=fetched_at,
                    )
                )

        company = {
            "domain": target.domain,
            "company_name": target.company_name,
            "website_url": target.website_url,
            "source_url": crawl.homepage.url,
            "crawl_status": "fetched" if crawl.pages_failed == 0 else "partial",
            "pages_fetched": crawl.pages_fetched,
            "it_label": classification["it_label"],
            "it_score": classification["it_score"],
            "it_evidence": classification["it_evidence"],
            "primary_email": profile.primary_email,
            "primary_phone": profile.primary_phone,
            "email_count": len(profile.emails),
            "phone_count": len(profile.phones),
            "fetched_at_utc": fetched_at,
        }
        try:
            CompanyRow.model_validate(company)
        except ValidationError as exc:
            reason = validation_error_summary(exc)
            quarantine.append((crawl.homepage.url, f"company_invalid: {reason}", company))
            # Contacts reference companies(domain); without a valid company row
            # they cannot be stored, so they are quarantined with it.
            for row in candidates:
                quarantine.append((row["source_url"], f"company_invalid: {reason}", row))
            return
        valid_contacts: list[dict[str, Any]] = []
        for row in candidates:
            try:
                ContactRow.model_validate(row)
            except ValidationError as exc:
                quarantine.append((row["source_url"], validation_error_summary(exc), row))
                continue
            valid_contacts.append(row)
        company_rows.append(company)
        contact_rows.extend(valid_contacts)


__all__ = [
    "STORE_NAME_RE",
    "TEMPLATE_NAME",
    "ContactsRunOptions",
    "ContactsRunSummary",
    "ContactsRunner",
    "LinkDiscovery",
    "apply_store_retention",
    "discover_contact_links",
]
