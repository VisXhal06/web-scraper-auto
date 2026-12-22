"""Pipeline orchestration: fetch -> Bronze -> clean/validate -> Silver -> Gold."""

from __future__ import annotations

import contextlib
import json
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

from scrape_excel_pipeline.alerts import send_run_alert
from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.core.exporter import (
    SUPPORTED_FORMATS,
    export_gold_bundle,
)
from scrape_excel_pipeline.core.fetcher import (
    FetchError,
    FixtureFetcher,
    PoliteFetcher,
    load_fixture_manifest,
)
from scrape_excel_pipeline.core.frontier import Frontier
from scrape_excel_pipeline.core.validator import (
    deduplicate_fuzzy,
    evaluate_quality_gate,
    ingest_and_quarantine,
    validate_silver_contract,
)
from scrape_excel_pipeline.models import utcnow
from scrape_excel_pipeline.storage.bronze import BronzeArchive
from scrape_excel_pipeline.storage.state_db import StateDB
from scrape_excel_pipeline.templates_engine import (
    SourceConfig,
    Template,
    load_adapter,
    load_template,
)

logger = structlog.get_logger(__name__)

AlertSender = Callable[[str, dict[str, Any]], bool]
_NO_ALERT_STATUSES = frozenset({"success", "dry_run"})


@dataclass
class RunOptions:
    template: str
    keywords: list[str] = field(default_factory=list)
    sources: list[str] | None = None
    formats: list[str] | None = None
    max_pages: int | None = None
    offline_dir: Path | None = None
    dry_run: bool = False
    run_id: str | None = None


@dataclass
class RunSummary:
    run_id: str
    template: str
    status: str
    urls_fetched: int = 0
    urls_failed: int = 0
    rows_clean: int = 0
    rows_new: int = 0
    rows_updated: int = 0
    rows_unchanged: int = 0
    rows_quarantined: int = 0
    rows_delisted: int = 0
    gate_reason: str = ""
    outputs: list[Path] = field(default_factory=list)
    baseline_median: float | None = None


def _as_utc(value: datetime, name: str = "now") -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _record_matches_keywords(record: dict[str, Any], keywords: list[str]) -> bool:
    if not keywords:
        return True
    haystack_parts = [
        str(record.get("title_raw") or record.get("title") or ""),
        str(record.get("category") or ""),
        str(record.get("description") or ""),
        str(record.get("company") or ""),
    ]
    extra = record.get("extra")
    if isinstance(extra, dict):
        haystack_parts.append(json.dumps(extra, ensure_ascii=False, default=str))
    haystack = " ".join(haystack_parts).casefold()
    for keyword in keywords:
        lowered = keyword.casefold().strip()
        if not lowered:
            continue
        if lowered in haystack:
            return True
        tokens = [token for token in lowered.split() if token]
        if tokens and all(token in haystack for token in tokens):
            return True
    return False


class PipelineRunner:
    """Run one template end-to-end with injectable clock, fetcher, and state DB."""

    def __init__(
        self,
        settings: Settings,
        *,
        state_db: StateDB | None = None,
        fetcher: Any | None = None,
        now_fn: Callable[[], datetime] = utcnow,
        alert_sender: AlertSender = send_run_alert,
    ) -> None:
        self.settings = settings
        self._injected_db = state_db
        self._injected_fetcher = fetcher
        self._now_fn = now_fn
        self._alert_sender = alert_sender

    def _now(self) -> datetime:
        return _as_utc(self._now_fn(), "now_fn result")

    def _resolve_formats(self, options: RunOptions) -> list[str]:
        raw_formats = options.formats or list(self.settings.default_formats)
        if isinstance(raw_formats, str):
            raw_formats = [raw_formats]
        formats: list[str] = []
        allowed = set(self.settings.available_formats)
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

    def _select_sources(self, template: Template, names: list[str] | None) -> list[SourceConfig]:
        if names:
            selected: list[SourceConfig] = []
            for name in names:
                source = template.source(name)
                if not source.enabled:
                    raise ValueError(f"Source {name!r} is disabled in template {template.name!r}")
                selected.append(source)
        else:
            selected = list(template.enabled_sources)
        if not selected:
            raise ValueError(f"No enabled sources configured for template {template.name!r}")
        return selected

    def _make_fetcher(self, options: RunOptions) -> tuple[Any, bool]:
        if self._injected_fetcher is not None:
            return self._injected_fetcher, False
        if options.offline_dir is not None:
            directory = Path(options.offline_dir)
            manifest = load_fixture_manifest(directory)
            return FixtureFetcher(manifest, now_fn=self._now_fn), True
        fetcher = PoliteFetcher(
            impersonate=self.settings.impersonate,
            min_delay_s=self.settings.min_delay_s,
            user_agent_token=self.settings.user_agent_token,
            now_fn=self._now_fn,
        )
        return fetcher, True

    def _maybe_alert(
        self,
        *,
        template: str,
        run_id: str,
        status: str,
        reason: str,
        counts: dict[str, int],
    ) -> None:
        """Send a failure alert when a webhook is configured; never raises."""
        webhook = self.settings.alert_webhook_url
        if not webhook or status in _NO_ALERT_STATUSES:
            return
        payload: dict[str, Any] = {
            "template": template,
            "run_id": run_id,
            "status": status,
            "reason": reason,
            "rows_clean": counts.get("rows_clean", 0),
            "rows_quarantined": counts.get("rows_quarantined", 0),
            "pages_fetched": counts.get("urls_fetched", 0),
            "failures": counts.get("urls_failed", 0),
        }
        try:
            sent = bool(self._alert_sender(webhook, payload))
        except Exception as exc:
            logger.warning("run_alert_failed", run_id=run_id, error_type=type(exc).__name__)
            return
        if not sent:
            logger.warning("run_alert_not_delivered", run_id=run_id)

    def run(self, options: RunOptions) -> RunSummary:
        """Execute the full pipeline. Gate failures return ``aborted_gate`` without Silver/Gold writes."""
        started = self._now()
        template = load_template(self.settings.templates_dir, options.template, self.settings)
        selected_sources = self._select_sources(template, options.sources)
        formats = self._resolve_formats(options)
        keywords = [str(k).strip() for k in (options.keywords or []) if str(k).strip()]

        owns_db = self._injected_db is None
        db = (
            self._injected_db
            if self._injected_db is not None
            else StateDB(
                self.settings.sqlite_dir / f"{template.name}.db",
                backup_dir=self.settings.backup_dir,
                recover_on_open=False,
            )
        )
        fetcher, owns_fetcher = self._make_fetcher(options)
        run_id = options.run_id or (
            f"{template.name}-{started.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
        )
        if db.conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
            if owns_fetcher:
                fetcher.close()
            if owns_db:
                db.close()
            raise ValueError(f"run_id {run_id!r} already exists")

        # One run at a time per template DB. Acquired before the runs row exists,
        # and before stale `processing` rows are recovered, so a refused second
        # run never touches the live run's queue. Refusal is not a failed run:
        # no runs row and no alert.
        try:
            db.acquire_run_lock(run_id, now_utc=started, ttl_hours=self.settings.run_lock_ttl_hours)
        except Exception:
            if owns_fetcher:
                with contextlib.suppress(Exception):
                    fetcher.close()
            if owns_db:
                db.close()
            raise
        db.recover_stale_processing(now_utc=started)

        summary = RunSummary(run_id=run_id, template=template.name, status="running")
        counts: dict[str, int] = {
            "urls_fetched": 0,
            "urls_failed": 0,
            "rows_clean": 0,
            "rows_new": 0,
            "rows_updated": 0,
            "rows_unchanged": 0,
            "rows_quarantined": 0,
            "rows_delisted": 0,
        }
        run_created = False
        try:
            baseline = db.get_run_baseline(
                template.name, days=7, exclude_run_id=run_id, now_utc=started
            )
            summary.baseline_median = baseline
            db.create_run(
                run_id,
                template.name,
                started,
                config={
                    "keywords": keywords,
                    "sources": [s.name for s in selected_sources],
                    "formats": formats,
                    "max_pages": options.max_pages,
                    "offline": options.offline_dir is not None,
                },
            )
            run_created = True
            frontier = Frontier(
                db,
                template,
                keywords,
                run_id,
                max_pages_override=options.max_pages,
                default_max_pages=self.settings.max_pages,
            )
            frontier.seed(selected_sources)
            bronze = BronzeArchive(self.settings.bronze_dir, template.name)
            adapters: dict[str, Callable[..., Any]] = {
                source.name: load_adapter(source.adapter_path(template.dir))
                for source in selected_sources
            }

            source_pages: Counter[str] = Counter()
            source_failed: set[str] = set()
            source_capped: set[str] = set()
            raw_records: list[dict[str, Any]] = []

            def _heartbeat() -> None:
                # Renew the lease so a run longer than RUN_LOCK_TTL_HOURS is never
                # taken over mid-run; RunLockedError here means it was lost: abort.
                db.renew_run_lock(
                    run_id, now_utc=self._now(), ttl_hours=self.settings.run_lock_ttl_hours
                )

            while True:
                _heartbeat()
                queued = frontier.next_pending()
                if queued is None:
                    break
                source_name = queued.adapter_name
                try:
                    source = template.source(source_name)
                except KeyError:
                    db.mark_queue_failed(queued.url_hash, now_utc=self._now())
                    continue
                cap = frontier.max_pages_for(source.name)
                if source_pages[source.name] >= cap or queued.page_number > cap:
                    source_capped.add(source.name)
                    db.mark_queue_done(queued.url_hash, now_utc=self._now())
                    continue

                try:
                    result = fetcher.fetch(queued.url)
                except FetchError as exc:
                    counts["urls_failed"] += 1
                    source_failed.add(source.name)
                    db.mark_queue_failed(queued.url_hash, now_utc=self._now())
                    db.add_dead_letter(
                        queued.url,
                        exc.status_code,
                        str(exc),
                        self._now(),
                        adapter_name=source.name,
                        run_id=run_id,
                    )
                    logger.warning(
                        "fetch_failed",
                        url=queued.url,
                        source=source.name,
                        status_code=exc.status_code,
                        error=str(exc),
                    )
                    continue

                source_pages[source.name] += 1
                counts["urls_fetched"] += 1
                fetched_date = _as_utc(result.fetched_at_utc, "fetched_at_utc").date()
                bronze.append(
                    {
                        "run_id": run_id,
                        "template": template.name,
                        "adapter_name": source.name,
                        "url": queued.url,
                        "final_url": result.url,
                        "status_code": result.status_code,
                        "fetched_at_utc": result.fetched_at_utc,
                        "content_type": result.content_type,
                        "page_number": queued.page_number,
                        "body": result.body,
                    },
                    fetched_date,
                )
                try:
                    outcome = adapters[source.name](
                        result.body, result.url, result.fetched_at_utc, result.content_type
                    )
                except Exception as exc:
                    counts["urls_failed"] += 1
                    source_failed.add(source.name)
                    db.mark_queue_failed(queued.url_hash, now_utc=self._now())
                    db.add_dead_letter(
                        queued.url,
                        result.status_code,
                        f"ParseError: {type(exc).__name__}: {exc}",
                        self._now(),
                        adapter_name=source.name,
                        run_id=run_id,
                    )
                    logger.warning(
                        "parse_failed", url=queued.url, source=source.name, error=str(exc)
                    )
                    continue

                for record in outcome.records:
                    if not isinstance(record, dict):
                        continue
                    raw = dict(record)
                    raw.setdefault("fetched_at_utc", result.fetched_at_utc)
                    raw.setdefault("source_url", result.url)
                    raw.setdefault("adapter_name", source.name)
                    if (
                        source.filter_by_keyword
                        and keywords
                        and not _record_matches_keywords(raw, keywords)
                    ):
                        continue
                    raw_records.append(raw)

                if outcome.next_urls:
                    frontier.enqueue_discovery(outcome.next_urls, source, queued.page_number)
                db.mark_queue_done(queued.url_hash, now_utc=self._now())

            for name in source_failed:
                source_capped.add(name)
            completed_sources = [
                source
                for source in selected_sources
                if source_pages[source.name] > 0
                and source.name not in source_failed
                and source_pages[source.name] < frontier.max_pages_for(source.name)
            ]

            clean_df, quarantine_df = ingest_and_quarantine(
                raw_records,
                record_model=template.record_model,
                default_currency=template.currency,
                date_order=template.date_order,
            )
            clean_df = deduplicate_fuzzy(clean_df, threshold=template.dedupe_threshold)
            counts["rows_clean"] = clean_df.height
            counts["rows_quarantined"] = quarantine_df.height

            recall_ok, gate_reason = evaluate_quality_gate(
                clean_df.height,
                baseline,
                max_drop_pct=template.max_row_drop_pct,
                min_rows=1,
            )
            validated_df = clean_df
            if recall_ok:
                try:
                    validated_df = validate_silver_contract(
                        clean_df,
                        required_columns=None,
                        min_fill_rate=template.min_fill_rate,
                    )
                except ValueError as exc:
                    recall_ok = False
                    gate_reason = str(exc)
            gate_passed = recall_ok

            def _apply_counts(target: RunSummary) -> None:
                target.urls_fetched = counts["urls_fetched"]
                target.urls_failed = counts["urls_failed"]
                target.rows_clean = counts["rows_clean"]
                target.rows_new = counts["rows_new"]
                target.rows_updated = counts["rows_updated"]
                target.rows_unchanged = counts["rows_unchanged"]
                target.rows_quarantined = counts["rows_quarantined"]
                target.rows_delisted = counts["rows_delisted"]
                target.gate_reason = gate_reason
                target.baseline_median = baseline

            def _finish(status: str, finished_at: datetime, reason: str) -> None:
                db.finish_run(
                    run_id,
                    status,
                    finished_at,
                    urls_fetched=counts["urls_fetched"],
                    urls_failed=counts["urls_failed"],
                    rows_clean=counts["rows_clean"],
                    rows_quarantined=counts["rows_quarantined"],
                    gate_reason=reason,
                )

            if not gate_passed:
                _finish("aborted_gate", self._now(), gate_reason)
                summary.status = "aborted_gate"
                _apply_counts(summary)
                logger.warning(
                    "run_aborted_gate",
                    run_id=run_id,
                    template=template.name,
                    reason=gate_reason,
                    rows_clean=clean_df.height,
                )
                self._maybe_alert(
                    template=template.name,
                    run_id=run_id,
                    status="aborted_gate",
                    reason=gate_reason,
                    counts=counts,
                )
                return summary

            if options.dry_run:
                _finish("dry_run", self._now(), gate_reason)
                summary.status = "dry_run"
                _apply_counts(summary)
                summary.gate_reason = f"Dry run: {gate_reason}"
                return summary

            _heartbeat()  # last ownership check before any Silver write
            for record in validated_df.to_dicts():
                observed = record.get("fetched_at_utc") or self._now()
                if not isinstance(observed, datetime):
                    observed = self._now()
                status = db.upsert_record(
                    record,
                    run_id=run_id,
                    adapter_name=str(record.get("adapter_name") or ""),
                    observed_at_utc=observed,
                )
                if status == "NEW":
                    counts["rows_new"] += 1
                elif status == "UPDATED":
                    counts["rows_updated"] += 1
                else:
                    counts["rows_unchanged"] += 1

            quarantine_logged_at = self._now()
            for row in quarantine_df.to_dicts():
                db.add_quarantine(
                    run_id,
                    row.get("source_url"),
                    str(row.get("error_reason") or "validation error"),
                    str(row.get("raw_payload") or "{}"),
                    quarantine_logged_at,
                )

            delist_now = self._now()
            for source in completed_sources:
                delisted, _missing = db.mark_missing_delisted(
                    run_id=run_id,
                    adapter_name=source.name,
                    run_started_utc=started,
                    delist_after_misses=template.delist_after_misses,
                    now_utc=delist_now,
                )
                counts["rows_delisted"] += delisted

            finished = self._now()
            run_counts = {
                "run_id": run_id,
                "template": template.name,
                "started_at_utc": started.isoformat(),
                "urls_fetched": counts["urls_fetched"],
                "urls_failed": counts["urls_failed"],
                "rows_clean": counts["rows_clean"],
                "rows_new": counts["rows_new"],
                "rows_updated": counts["rows_updated"],
                "rows_unchanged": counts["rows_unchanged"],
                "rows_quarantined": counts["rows_quarantined"],
                "rows_delisted": counts["rows_delisted"],
                "baseline_median": baseline,
                "generated_at_utc": finished.isoformat(),
            }
            output_dir = self.settings.gold_dir / template.name
            base_name = template.output_base_name or self.settings.base_name
            outputs = export_gold_bundle(
                db,
                template.name,
                run_id,
                run_counts,
                "passed",
                output_dir,
                base_name,
                formats,
            )
            _finish("success", finished, gate_reason)

            bronze.prune(self.settings.bronze_retention_days, today=finished.date())
            db.prune_queue(self.settings.queue_retention_days, finished)
            db.prune_dead_letters(self.settings.dead_letter_retention_days, finished)
            db.prune_change_history(self.settings.change_history_retention_days, finished)
            # Quarantine before runs: quarantine_log.run_id is a FK to runs.
            db.prune_quarantine(self.settings.quarantine_retention_days, finished)
            db.prune_delisted(self.settings.delisted_retention_days, finished)
            db.prune_runs(self.settings.runs_retention_days, finished)
            db.vacuum_if_due(finished)

            summary.status = "success"
            _apply_counts(summary)
            summary.outputs = outputs
            logger.info(
                "run_success",
                run_id=run_id,
                template=template.name,
                rows_clean=counts["rows_clean"],
                rows_new=counts["rows_new"],
                rows_updated=counts["rows_updated"],
                rows_unchanged=counts["rows_unchanged"],
                rows_delisted=counts["rows_delisted"],
                outputs=[str(p) for p in outputs],
            )
            return summary
        except Exception as exc:
            if run_created:
                try:
                    db.finish_run(
                        run_id,
                        "failed",
                        self._now(),
                        urls_fetched=counts["urls_fetched"],
                        urls_failed=counts["urls_failed"],
                        rows_clean=counts["rows_clean"],
                        rows_quarantined=counts["rows_quarantined"],
                        gate_reason=f"{type(exc).__name__}: {exc}"[:2000],
                    )
                except Exception:
                    logger.exception("finish_run_failed", run_id=run_id)
            self._maybe_alert(
                template=template.name,
                run_id=run_id,
                status="failed",
                reason=f"{type(exc).__name__}: {exc}",
                counts=counts,
            )
            raise
        finally:
            try:
                db.release_run_lock(run_id)
            except Exception:
                logger.exception("run_lock_release_failed", run_id=run_id)
            if owns_fetcher:
                with contextlib.suppress(Exception):
                    fetcher.close()
            if owns_db:
                db.close()
