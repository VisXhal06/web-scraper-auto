"""Silver stores for company contact enrichment runs.

``ContactStore`` is the default SQLite backend: WAL mode, foreign keys, busy
timeout, STRICT tables, deterministic IDs, row-hash UPSERTs, per-field change
history, quarantine logging, and dead-letter records for failed fetches.
``_ContactStoreBase`` holds the shared business logic reused by the optional
DuckDB backend (``storage_duckdb.DuckDBContactStore``).
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import statistics
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

from scrape_excel_pipeline.storage.sqlite_ops import (
    Migration,
    MigrationResult,
    acquire_run_lease,
    apply_migrations,
    read_run_lease,
    release_run_lease,
    renew_run_lease,
    sql_migration,
)

# Schema version 1: the contacts schema as it shipped before migrations existed.
# FROZEN: never edit this text, because migration 1 must stay identical for stores
# already at v1+. Add every schema change as a new, additive migration below.
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    template_name TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT,
    status TEXT NOT NULL CHECK (
        status IN ('running', 'success', 'aborted_gate', 'dry_run', 'failed')
    ),
    companies_total INTEGER NOT NULL DEFAULT 0,
    companies_fetched INTEGER NOT NULL DEFAULT 0,
    companies_failed INTEGER NOT NULL DEFAULT 0,
    contacts_clean INTEGER NOT NULL DEFAULT 0,
    rows_new INTEGER NOT NULL DEFAULT 0,
    rows_updated INTEGER NOT NULL DEFAULT 0,
    rows_unchanged INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    rows_delisted INTEGER NOT NULL DEFAULT 0,
    gate_reason TEXT,
    config_json TEXT NOT NULL DEFAULT '{}'
) STRICT;

CREATE TABLE IF NOT EXISTS companies (
    domain TEXT PRIMARY KEY,
    company_name TEXT NOT NULL,
    website_url TEXT NOT NULL,
    source_url TEXT NOT NULL,
    crawl_status TEXT NOT NULL CHECK (crawl_status IN ('fetched', 'partial', 'failed')),
    pages_fetched INTEGER NOT NULL DEFAULT 0,
    it_label TEXT NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json TEXT NOT NULL DEFAULT '[]',
    primary_email TEXT,
    primary_phone TEXT,
    email_count INTEGER NOT NULL DEFAULT 0,
    phone_count INTEGER NOT NULL DEFAULT 0,
    row_hash TEXT NOT NULL,
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    last_run_id TEXT,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc TEXT NOT NULL,
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS contacts (
    canonical_id TEXT PRIMARY KEY,
    company_domain TEXT NOT NULL,
    company_name TEXT NOT NULL,
    website_url TEXT NOT NULL,
    source_url TEXT NOT NULL,
    contact_type TEXT NOT NULL CHECK (contact_type IN ('email', 'phone')),
    contact_value TEXT NOT NULL,
    is_primary INTEGER NOT NULL CHECK (is_primary IN (0, 1)),
    confidence REAL NOT NULL,
    methods_json TEXT NOT NULL,
    sources_json TEXT NOT NULL,
    context TEXT,
    it_label TEXT NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json TEXT NOT NULL DEFAULT '[]',
    fetched_at_utc TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    change_status TEXT NOT NULL CHECK (
        change_status IN ('NEW', 'UPDATED', 'UNCHANGED', 'DELISTED')
    ),
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    last_run_id TEXT,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc TEXT NOT NULL,
    FOREIGN KEY (company_domain) REFERENCES companies(domain),
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_contacts_domain ON contacts(company_domain, is_active);

CREATE TABLE IF NOT EXISTS change_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_id TEXT NOT NULL,
    company_domain TEXT NOT NULL,
    run_id TEXT,
    change_type TEXT NOT NULL,
    field_name TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    detected_at_utc TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_contact_history_run ON change_history(run_id);

CREATE TABLE IF NOT EXISTS quarantine_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_url TEXT,
    error_reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    logged_at_utc TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    url_hash TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    http_status INTEGER,
    error_message TEXT NOT NULL,
    failed_at_utc TEXT NOT NULL,
    run_id TEXT,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;
"""

MIGRATIONS: tuple[Migration, ...] = (sql_migration(1, "baseline_schema", SCHEMA_SQL),)
SCHEMA_VERSION = MIGRATIONS[-1].version

# Retention deletes runs only when no row still points at them (every run_id
# column in the contacts schema is a foreign key to runs, except DuckDB's
# companies.last_run_id). Protected like StateDB.prune_runs: unfinished runs,
# successful runs inside the recall-baseline window, and the latest success.
_PRUNE_RUNS_SQL = (
    "DELETE FROM runs WHERE finished_at_utc IS NOT NULL AND finished_at_utc < ? "
    "AND NOT (status='success' AND finished_at_utc >= ?) "
    "AND run_id NOT IN (SELECT run_id FROM runs WHERE status='success' "
    "AND finished_at_utc IS NOT NULL ORDER BY finished_at_utc DESC LIMIT 1) "
    "AND NOT EXISTS (SELECT 1 FROM contacts x WHERE x.last_run_id = runs.run_id) "
    "AND NOT EXISTS (SELECT 1 FROM companies x WHERE x.last_run_id = runs.run_id) "
    "AND NOT EXISTS (SELECT 1 FROM change_history x WHERE x.run_id = runs.run_id) "
    "AND NOT EXISTS (SELECT 1 FROM quarantine_log x WHERE x.run_id = runs.run_id) "
    "AND NOT EXISTS (SELECT 1 FROM dead_letter_queue x WHERE x.run_id = runs.run_id)"
)
_DELISTED_COMPANIES_WHERE = (
    "is_active=0 AND last_seen_at_utc < ? AND NOT EXISTS "
    "(SELECT 1 FROM contacts k WHERE k.company_domain = companies.domain)"
)


def _ensure_utc(value: datetime, name: str = "datetime") -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _iso(value: datetime) -> str:
    return _ensure_utc(value).isoformat(timespec="microseconds")


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    if isinstance(value, (set, tuple)):
        return list(value)
    return str(value)


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, datetime):
        return _ensure_utc(value).isoformat()
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    return str(value)


def _dumps(value: Any) -> str:
    return json.dumps(_jsonable(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _url_hash(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:32]


def _row_hash(payload: dict[str, Any]) -> str:
    encoded = json.dumps(
        _jsonable(payload), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _display(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, str):
        return value[:10_000]
    if isinstance(value, (int, float)):
        return str(value)
    return _dumps(value)[:10_000]


def _normalize_company(row: dict[str, Any]) -> dict[str, Any]:
    domain = str(row.get("domain") or "").strip().lower().rstrip(".")
    if not domain:
        raise ValueError("company domain is required")
    evidence = row.get("it_evidence") or []
    if isinstance(evidence, str):
        evidence = [evidence]
    return {
        "domain": domain,
        "company_name": str(row.get("company_name") or "").strip(),
        "website_url": str(row.get("website_url") or "").strip(),
        "source_url": str(row.get("source_url") or "").strip(),
        "crawl_status": str(row.get("crawl_status") or "failed"),
        "pages_fetched": int(row.get("pages_fetched") or 0),
        "it_label": str(row.get("it_label") or "UNCERTAIN"),
        "it_score": int(row.get("it_score") or 0),
        "it_evidence": [str(item) for item in evidence],
        "primary_email": row.get("primary_email") or None,
        "primary_phone": row.get("primary_phone") or None,
        "email_count": int(row.get("email_count") or 0),
        "phone_count": int(row.get("phone_count") or 0),
    }


def _normalize_contact(row: dict[str, Any]) -> dict[str, Any]:
    canonical_id = str(row.get("canonical_id") or "").strip()
    if not canonical_id:
        raise ValueError("contact canonical_id is required")
    fetched = row.get("fetched_at_utc")
    if isinstance(fetched, str):
        fetched_dt = _parse_dt(fetched)
    elif isinstance(fetched, datetime):
        fetched_dt = _ensure_utc(fetched, "fetched_at_utc")
    else:
        fetched_dt = None
    if fetched_dt is None:
        raise ValueError("contact fetched_at_utc is required")
    it_evidence = row.get("it_evidence") or []
    if isinstance(it_evidence, str):
        it_evidence = [it_evidence]
    return {
        "canonical_id": canonical_id,
        "company_domain": str(row.get("company_domain") or "").strip().lower().rstrip("."),
        "company_name": str(row.get("company_name") or "").strip(),
        "website_url": str(row.get("website_url") or "").strip(),
        "source_url": str(row.get("source_url") or "").strip(),
        "contact_type": str(row.get("contact_type") or "").strip().lower(),
        "contact_value": str(row.get("contact_value") or "").strip(),
        "is_primary": bool(row.get("is_primary")),
        "confidence": float(row.get("confidence") or 0.0),
        "methods": [str(item) for item in (row.get("methods") or [])],
        "sources": [str(item) for item in (row.get("sources") or [])],
        "context": str(row.get("context") or ""),
        "it_label": str(row.get("it_label") or "UNCERTAIN"),
        "it_score": int(row.get("it_score") or 0),
        "it_evidence": [str(item) for item in it_evidence],
        "fetched_at_utc": fetched_dt,
    }


_COMPANY_HASH_FIELDS = (
    "company_name",
    "website_url",
    "source_url",
    "crawl_status",
    "pages_fetched",
    "it_label",
    "it_score",
    "it_evidence",
    "primary_email",
    "primary_phone",
    "email_count",
    "phone_count",
)

_CONTACT_HASH_FIELDS = (
    "company_domain",
    "company_name",
    "website_url",
    "source_url",
    "contact_type",
    "contact_value",
    "is_primary",
    "confidence",
    "methods",
    "sources",
    "context",
    "it_label",
    "it_score",
    "it_evidence",
)


class _ContactStoreBase(ABC):
    """Shared schema, UPSERT, history, misses/delisting, and read logic."""

    db_path: Path

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @abstractmethod
    def initialize(self) -> None: ...

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def _exec(self, sql: str, params: Sequence[Any] = ()) -> None: ...

    @abstractmethod
    def _one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None: ...

    @abstractmethod
    def _all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]: ...

    @abstractmethod
    def _tx(self) -> AbstractContextManager[None]: ...

    @abstractmethod
    def _count(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Run a DELETE/UPDATE and return the number of affected rows."""

    @abstractmethod
    def _vacuum(self) -> None: ...

    # ------------------------------------------------------------- run lock
    @abstractmethod
    def acquire_run_lock(
        self,
        run_id: str,
        *,
        now_utc: datetime,
        ttl_hours: float,
        owner: str | None = None,
    ) -> dict[str, str]:
        """Take the one-run-per-store lease; raises ``RunLockedError`` if held."""

    @abstractmethod
    def renew_run_lock(self, run_id: str, *, now_utc: datetime, ttl_hours: float) -> datetime:
        """Heartbeat: extend the lease; raises ``RunLockedError`` once it is lost."""

    @abstractmethod
    def release_run_lock(self, run_id: str) -> bool:
        """Release the lease only when ``run_id`` still owns it."""

    @abstractmethod
    def read_run_lock(self) -> dict[str, str] | None:
        """The current lease (live or expired), or None."""

    # ------------------------------------------------------------ retention
    def apply_retention(
        self,
        *,
        now_utc: datetime,
        dead_letter_days: int,
        change_history_days: int,
        quarantine_days: int,
        delisted_days: int,
        runs_days: int,
        baseline_days: int = 7,
        vacuum_days: int = 7,
    ) -> dict[str, int]:
        """Prune aged rows like ``StateDB`` does after a successful run.

        Each step commits on its own (DuckDB checks foreign keys against the
        committed state, so children must be gone before their parents).
        Order: dead letters, history, quarantine, delisted contacts (plus their
        history), delisted companies without contacts (plus their history), runs.
        """
        now = _ensure_utc(now_utc, "now_utc")

        def cutoff(days: int) -> str:
            return _iso(now - timedelta(days=days))

        counts: dict[str, int] = {}
        with self._tx():
            counts["dead_letters"] = self._count(
                "DELETE FROM dead_letter_queue WHERE failed_at_utc < ?",
                (cutoff(dead_letter_days),),
            )
        with self._tx():
            counts["change_history"] = self._count(
                "DELETE FROM change_history WHERE detected_at_utc < ?",
                (cutoff(change_history_days),),
            )
        with self._tx():
            counts["quarantine"] = self._count(
                "DELETE FROM quarantine_log WHERE logged_at_utc < ?", (cutoff(quarantine_days),)
            )
        delisted_cut = cutoff(delisted_days)
        with self._tx():
            self._count(
                "DELETE FROM change_history WHERE canonical_id IN (SELECT canonical_id "
                "FROM contacts WHERE is_active=0 AND last_seen_at_utc < ?)",
                (delisted_cut,),
            )
            counts["delisted_contacts"] = self._count(
                "DELETE FROM contacts WHERE is_active=0 AND last_seen_at_utc < ?",
                (delisted_cut,),
            )
        with self._tx():
            self._count(
                "DELETE FROM change_history WHERE canonical_id IN (SELECT domain "
                f"FROM companies WHERE {_DELISTED_COMPANIES_WHERE})",
                (delisted_cut,),
            )
            counts["delisted_companies"] = self._count(
                f"DELETE FROM companies WHERE {_DELISTED_COMPANIES_WHERE}", (delisted_cut,)
            )
        with self._tx():
            counts["runs"] = self._count(
                _PRUNE_RUNS_SQL, (cutoff(runs_days), cutoff(baseline_days))
            )
        counts["vacuumed"] = int(self.vacuum_if_due(now, days=vacuum_days))
        return counts

    def vacuum_if_due(self, now_utc: datetime, days: int = 7) -> bool:
        """Compact the store when ``days`` have passed since the last compaction."""
        now = _ensure_utc(now_utc, "now_utc")
        row = self._one("SELECT value FROM meta WHERE key='last_vacuum_at_utc'")
        if row is not None:
            last = _parse_dt(str(row["value"]))
            if last is not None and now - last < timedelta(days=days):
                return False
        self._vacuum()
        self._exec(
            "INSERT INTO meta (key, value) VALUES ('last_vacuum_at_utc', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (_iso(now),),
        )
        return True

    # ------------------------------------------------------------------ runs
    def create_run(
        self,
        run_id: str,
        template_name: str,
        started_at_utc: datetime,
        config: dict[str, Any] | None = None,
    ) -> None:
        self._exec(
            "INSERT INTO runs (run_id, template_name, started_at_utc, status, config_json) "
            "VALUES (?, ?, ?, 'running', ?)",
            (run_id, template_name, _iso(started_at_utc), _dumps(config or {})),
        )

    def finish_run(
        self,
        run_id: str,
        status: str,
        finished_at_utc: datetime,
        *,
        companies_total: int = 0,
        companies_fetched: int = 0,
        companies_failed: int = 0,
        contacts_clean: int = 0,
        rows_new: int = 0,
        rows_updated: int = 0,
        rows_unchanged: int = 0,
        rows_quarantined: int = 0,
        rows_delisted: int = 0,
        gate_reason: str | None = None,
    ) -> None:
        self._exec(
            "UPDATE runs SET finished_at_utc=?, status=?, companies_total=?, "
            "companies_fetched=?, companies_failed=?, contacts_clean=?, rows_new=?, "
            "rows_updated=?, rows_unchanged=?, rows_quarantined=?, rows_delisted=?, "
            "gate_reason=? WHERE run_id=?",
            (
                _iso(finished_at_utc),
                status,
                int(companies_total),
                int(companies_fetched),
                int(companies_failed),
                int(contacts_clean),
                int(rows_new),
                int(rows_updated),
                int(rows_unchanged),
                int(rows_quarantined),
                int(rows_delisted),
                gate_reason,
                run_id,
            ),
        )

    # --------------------------------------------------------------- logging
    def add_quarantine(
        self,
        run_id: str,
        source_url: str | None,
        error_reason: str,
        raw_payload: dict[str, Any] | str,
        logged_at_utc: datetime,
    ) -> None:
        payload = (
            raw_payload
            if isinstance(raw_payload, str)
            else json.dumps(_jsonable(raw_payload), ensure_ascii=False, default=_json_default)
        )
        self._exec(
            "INSERT INTO quarantine_log (run_id, source_url, error_reason, raw_payload, "
            "logged_at_utc) VALUES (?, ?, ?, ?, ?)",
            (run_id, source_url, error_reason[:2000], payload[:100_000], _iso(logged_at_utc)),
        )

    def add_dead_letter(
        self,
        url: str,
        http_status: int | None,
        error_message: str,
        failed_at_utc: datetime,
        *,
        run_id: str | None = None,
    ) -> None:
        self._exec(
            "INSERT INTO dead_letter_queue (url_hash, url, http_status, error_message, "
            "failed_at_utc, run_id) VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(url_hash) DO UPDATE SET url=excluded.url, "
            "http_status=excluded.http_status, error_message=excluded.error_message, "
            "failed_at_utc=excluded.failed_at_utc, run_id=excluded.run_id",
            (
                _url_hash(url),
                url,
                int(http_status) if http_status is not None else None,
                error_message[:4000],
                _iso(failed_at_utc),
                run_id,
            ),
        )

    # ---------------------------------------------------------------- upserts
    def _insert_history(
        self,
        canonical_id: str,
        company_domain: str,
        run_id: str | None,
        change_type: str,
        field_name: str,
        old_value: str | None,
        new_value: str | None,
        detected_iso: str,
    ) -> None:
        self._exec(
            "INSERT INTO change_history (canonical_id, company_domain, run_id, change_type, "
            "field_name, old_value, new_value, detected_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                canonical_id,
                company_domain,
                run_id,
                change_type,
                field_name,
                old_value,
                new_value,
                detected_iso,
            ),
        )

    def _upsert_company(self, row: dict[str, Any], run_id: str | None, observed_iso: str) -> str:
        payload = _normalize_company(row)
        hash_core = {key: payload[key] for key in _COMPANY_HASH_FIELDS}
        new_hash = _row_hash(hash_core)
        evidence_json = _dumps(payload["it_evidence"])
        domain = payload["domain"]
        existing = self._one("SELECT * FROM companies WHERE domain=?", (domain,))
        if existing is None:
            self._exec(
                "INSERT INTO companies (domain, company_name, website_url, source_url, "
                "crawl_status, pages_fetched, it_label, it_score, it_evidence_json, "
                "primary_email, primary_phone, email_count, phone_count, row_hash, "
                "first_seen_at_utc, last_seen_at_utc, last_run_id, miss_count, is_active, "
                "updated_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, ?)",
                (
                    payload["domain"],
                    payload["company_name"],
                    payload["website_url"],
                    payload["source_url"],
                    payload["crawl_status"],
                    payload["pages_fetched"],
                    payload["it_label"],
                    payload["it_score"],
                    evidence_json,
                    payload["primary_email"],
                    payload["primary_phone"],
                    payload["email_count"],
                    payload["phone_count"],
                    new_hash,
                    observed_iso,
                    observed_iso,
                    run_id,
                    observed_iso,
                ),
            )
            return "NEW"
        if str(existing["row_hash"]) == new_hash:
            self._exec(
                "UPDATE companies SET last_seen_at_utc=?, last_run_id=?, miss_count=0, "
                "is_active=1, updated_at_utc=? WHERE domain=?",
                (observed_iso, run_id, observed_iso, domain),
            )
            return "UNCHANGED"
        changed_fields: list[tuple[str, Any, Any]] = []
        for field in _COMPANY_HASH_FIELDS:
            old_value = existing[f"{field}_json"] if field == "it_evidence" else existing[field]
            if field == "it_evidence":
                try:
                    old_value = json.loads(str(old_value))
                except json.JSONDecodeError:
                    old_value = []
            if _display(old_value) != _display(payload[field]):
                changed_fields.append((field, old_value, payload[field]))
        self._exec(
            "UPDATE companies SET company_name=?, website_url=?, source_url=?, crawl_status=?, "
            "pages_fetched=?, it_label=?, it_score=?, it_evidence_json=?, primary_email=?, "
            "primary_phone=?, email_count=?, phone_count=?, row_hash=?, last_seen_at_utc=?, "
            "last_run_id=?, miss_count=0, is_active=1, updated_at_utc=? WHERE domain=?",
            (
                payload["company_name"],
                payload["website_url"],
                payload["source_url"],
                payload["crawl_status"],
                payload["pages_fetched"],
                payload["it_label"],
                payload["it_score"],
                evidence_json,
                payload["primary_email"],
                payload["primary_phone"],
                payload["email_count"],
                payload["phone_count"],
                new_hash,
                observed_iso,
                run_id,
                observed_iso,
                domain,
            ),
        )
        for field, old_value, new_value in changed_fields:
            self._insert_history(
                domain,
                domain,
                run_id,
                "UPDATED",
                field,
                _display(old_value),
                _display(new_value),
                observed_iso,
            )
        if not int(existing["is_active"]):
            self._insert_history(
                domain, domain, run_id, "UPDATED", "is_active", "0", "1", observed_iso
            )
        return "UPDATED"

    def _upsert_contact(self, row: dict[str, Any], run_id: str | None, observed_iso: str) -> str:
        payload = _normalize_contact(row)
        hash_core = {key: payload[key] for key in _CONTACT_HASH_FIELDS}
        new_hash = _row_hash(hash_core)
        methods_json = _dumps(payload["methods"])
        sources_json = _dumps(payload["sources"])
        evidence_json = _dumps(payload["it_evidence"])
        canonical_id = payload["canonical_id"]
        fetched_iso = _iso(payload["fetched_at_utc"])
        existing = self._one("SELECT * FROM contacts WHERE canonical_id=?", (canonical_id,))
        if existing is None:
            self._exec(
                "INSERT INTO contacts (canonical_id, company_domain, company_name, website_url, "
                "source_url, contact_type, contact_value, is_primary, confidence, methods_json, "
                "sources_json, context, it_label, it_score, it_evidence_json, fetched_at_utc, "
                "row_hash, change_status, first_seen_at_utc, last_seen_at_utc, last_run_id, "
                "miss_count, is_active, updated_at_utc) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'NEW', ?, ?, ?, 0, 1, ?)",
                (
                    canonical_id,
                    payload["company_domain"],
                    payload["company_name"],
                    payload["website_url"],
                    payload["source_url"],
                    payload["contact_type"],
                    payload["contact_value"],
                    1 if payload["is_primary"] else 0,
                    payload["confidence"],
                    methods_json,
                    sources_json,
                    payload["context"] or None,
                    payload["it_label"],
                    payload["it_score"],
                    evidence_json,
                    fetched_iso,
                    new_hash,
                    observed_iso,
                    observed_iso,
                    run_id,
                    observed_iso,
                ),
            )
            return "NEW"
        if str(existing["row_hash"]) == new_hash:
            self._exec(
                "UPDATE contacts SET fetched_at_utc=?, change_status='UNCHANGED', "
                "last_seen_at_utc=?, last_run_id=?, miss_count=0, is_active=1, "
                "updated_at_utc=? WHERE canonical_id=?",
                (fetched_iso, observed_iso, run_id, observed_iso, canonical_id),
            )
            return "UNCHANGED"
        column_by_field = {
            "company_domain": "company_domain",
            "company_name": "company_name",
            "website_url": "website_url",
            "source_url": "source_url",
            "contact_type": "contact_type",
            "contact_value": "contact_value",
            "is_primary": "is_primary",
            "confidence": "confidence",
            "methods": "methods_json",
            "sources": "sources_json",
            "context": "context",
            "it_label": "it_label",
            "it_score": "it_score",
            "it_evidence": "it_evidence_json",
        }
        changed_fields: list[tuple[str, Any, Any]] = []
        for field in _CONTACT_HASH_FIELDS:
            column = column_by_field[field]
            old_value: Any = existing[column]
            if field == "is_primary":
                old_value = bool(old_value)
            elif field in {"methods", "sources", "it_evidence"}:
                try:
                    old_value = json.loads(str(old_value))
                except json.JSONDecodeError:
                    old_value = []
            if _display(old_value) != _display(payload[field]):
                changed_fields.append((field, old_value, payload[field]))
        self._exec(
            "UPDATE contacts SET company_domain=?, company_name=?, website_url=?, source_url=?, "
            "contact_type=?, contact_value=?, is_primary=?, confidence=?, methods_json=?, "
            "sources_json=?, context=?, it_label=?, it_score=?, it_evidence_json=?, "
            "fetched_at_utc=?, row_hash=?, change_status='UPDATED', last_seen_at_utc=?, "
            "last_run_id=?, miss_count=0, is_active=1, updated_at_utc=? WHERE canonical_id=?",
            (
                payload["company_domain"],
                payload["company_name"],
                payload["website_url"],
                payload["source_url"],
                payload["contact_type"],
                payload["contact_value"],
                1 if payload["is_primary"] else 0,
                payload["confidence"],
                methods_json,
                sources_json,
                payload["context"] or None,
                payload["it_label"],
                payload["it_score"],
                evidence_json,
                fetched_iso,
                new_hash,
                observed_iso,
                run_id,
                observed_iso,
                canonical_id,
            ),
        )
        for field, old_value, new_value in changed_fields:
            self._insert_history(
                canonical_id,
                payload["company_domain"],
                run_id,
                "UPDATED",
                field,
                _display(old_value),
                _display(new_value),
                observed_iso,
            )
        if not int(existing["is_active"]):
            self._insert_history(
                canonical_id,
                payload["company_domain"],
                run_id,
                "UPDATED",
                "is_active",
                "0",
                "1",
                observed_iso,
            )
        return "UPDATED"

    def upsert_company(
        self, row: dict[str, Any], *, run_id: str | None, observed_at_utc: datetime
    ) -> str:
        observed = _iso(observed_at_utc)
        with self._tx():
            return self._upsert_company(row, run_id, observed)

    def upsert_contact(
        self, row: dict[str, Any], *, run_id: str | None, observed_at_utc: datetime
    ) -> str:
        observed = _iso(observed_at_utc)
        with self._tx():
            return self._upsert_contact(row, run_id, observed)

    def apply_run_results(
        self,
        run_id: str,
        observed_at_utc: datetime,
        companies: Sequence[dict[str, Any]],
        contacts: Sequence[dict[str, Any]],
    ) -> dict[str, int]:
        """Atomically UPSERT all validated company/contact rows for one run."""
        observed = _iso(observed_at_utc)
        counts = {
            "companies_new": 0,
            "companies_updated": 0,
            "companies_unchanged": 0,
            "rows_new": 0,
            "rows_updated": 0,
            "rows_unchanged": 0,
        }
        with self._tx():
            for row in companies:
                status = self._upsert_company(row, run_id, observed)
                counts[f"companies_{status.lower()}"] += 1
            for row in contacts:
                status = self._upsert_contact(row, run_id, observed)
                counts[f"rows_{status.lower()}"] += 1
        return counts

    def apply_misses(
        self,
        run_id: str,
        *,
        observed_contact_ids: set[str],
        completed_domains: set[str],
        all_domains: set[str],
        full_run: bool,
        delist_after_misses: int = 2,
        now_utc: datetime,
    ) -> dict[str, int]:
        """Increment misses for absent rows on completed/catalog-removed sites only.

        Contacts on sites whose crawl was capped or failed are left untouched.
        Missing contacts on completed sites and companies removed from a full CSV
        are delisted after ``delist_after_misses`` consecutive misses.
        """
        threshold = max(1, int(delist_after_misses))
        now_iso = _iso(now_utc)
        counts = {
            "contacts_marked_missing": 0,
            "contacts_delisted": 0,
            "companies_marked_missing": 0,
            "companies_delisted": 0,
        }
        with self._tx():
            rows = self._all(
                "SELECT canonical_id, company_domain, miss_count FROM contacts "
                "WHERE is_active=1 ORDER BY canonical_id ASC"
            )
            for row in rows:
                canonical_id = str(row["canonical_id"])
                if canonical_id in observed_contact_ids:
                    continue
                domain = str(row["company_domain"])
                eligible = domain in completed_domains or (full_run and domain not in all_domains)
                if not eligible:
                    continue
                misses = int(row["miss_count"]) + 1
                counts["contacts_marked_missing"] += 1
                if misses >= threshold:
                    counts["contacts_delisted"] += 1
                    self._exec(
                        "UPDATE contacts SET miss_count=?, is_active=0, change_status='DELISTED', "
                        "updated_at_utc=? WHERE canonical_id=?",
                        (misses, now_iso, canonical_id),
                    )
                    self._insert_history(
                        canonical_id,
                        domain,
                        run_id,
                        "DELISTED",
                        "record",
                        "active",
                        "DELISTED",
                        now_iso,
                    )
                else:
                    self._exec(
                        "UPDATE contacts SET miss_count=?, updated_at_utc=? WHERE canonical_id=?",
                        (misses, now_iso, canonical_id),
                    )
            if full_run:
                company_rows = self._all(
                    "SELECT domain, miss_count FROM companies WHERE is_active=1 ORDER BY domain ASC"
                )
                for row in company_rows:
                    domain = str(row["domain"])
                    if domain in all_domains:
                        continue
                    misses = int(row["miss_count"]) + 1
                    counts["companies_marked_missing"] += 1
                    if misses >= threshold:
                        counts["companies_delisted"] += 1
                        self._exec(
                            "UPDATE companies SET miss_count=?, is_active=0, updated_at_utc=? "
                            "WHERE domain=?",
                            (misses, now_iso, domain),
                        )
                        self._insert_history(
                            domain,
                            domain,
                            run_id,
                            "DELISTED",
                            "record",
                            "active",
                            "DELISTED",
                            now_iso,
                        )
                    else:
                        self._exec(
                            "UPDATE companies SET miss_count=?, updated_at_utc=? WHERE domain=?",
                            (misses, now_iso, domain),
                        )
        return counts

    # ----------------------------------------------------------------- reads
    def get_run_baseline(
        self,
        template_name: str,
        days: int = 7,
        exclude_run_id: str | None = None,
        *,
        now_utc: datetime | None = None,
    ) -> float | None:
        now = now_utc or datetime.now(UTC)
        now = _ensure_utc(now, "now_utc")
        cutoff = _iso(now - timedelta(days=days))
        sql = (
            "SELECT contacts_clean FROM runs WHERE template_name=? AND status='success' "
            "AND finished_at_utc IS NOT NULL AND finished_at_utc >= ?"
        )
        params: list[Any] = [template_name, cutoff]
        if exclude_run_id is not None:
            sql += " AND run_id != ?"
            params.append(exclude_run_id)
        rows = self._all(sql, params)
        values = [int(row["contacts_clean"]) for row in rows if int(row["contacts_clean"]) > 0]
        return float(statistics.median(values)) if values else None

    def _contact_dict(self, row: dict[str, Any]) -> dict[str, Any]:
        def load_list(column: str) -> list[str]:
            try:
                loaded = json.loads(str(row[column] or "[]"))
            except json.JSONDecodeError:
                return []
            return [str(item) for item in loaded] if isinstance(loaded, list) else []

        return {
            "canonical_id": row["canonical_id"],
            "company_domain": row["company_domain"],
            "company_name": row["company_name"],
            "website_url": row["website_url"],
            "source_url": row["source_url"],
            "contact_type": row["contact_type"],
            "contact_value": row["contact_value"],
            "is_primary": bool(row["is_primary"]),
            "confidence": float(row["confidence"]),
            "methods": load_list("methods_json"),
            "sources": load_list("sources_json"),
            "context": row["context"] or "",
            "it_label": row["it_label"],
            "it_score": int(row["it_score"]),
            "it_evidence": load_list("it_evidence_json"),
            "fetched_at_utc": _parse_dt(row["fetched_at_utc"]),
            "change_status": row["change_status"],
            "first_seen_at_utc": _parse_dt(row["first_seen_at_utc"]),
            "last_seen_at_utc": _parse_dt(row["last_seen_at_utc"]),
            "miss_count": int(row["miss_count"]),
            "is_active": bool(row["is_active"]),
        }

    def fetch_contacts(self, active_only: bool = True) -> list[dict[str, Any]]:
        where = "WHERE is_active=1" if active_only else ""
        rows = self._all(
            "SELECT * FROM contacts "
            f"{where} "
            "ORDER BY company_domain ASC, "
            "CASE contact_type WHEN 'email' THEN 0 ELSE 1 END, "
            "is_primary DESC, confidence DESC, contact_value ASC"
        )
        return [self._contact_dict(row) for row in rows]

    def fetch_companies(self, active_only: bool = True) -> list[dict[str, Any]]:
        where = "WHERE is_active=1" if active_only else ""
        rows = self._all(f"SELECT * FROM companies {where} ORDER BY domain ASC")
        output: list[dict[str, Any]] = []
        for row in rows:
            try:
                evidence = json.loads(str(row["it_evidence_json"] or "[]"))
            except json.JSONDecodeError:
                evidence = []
            output.append(
                {
                    "domain": row["domain"],
                    "company_name": row["company_name"],
                    "website_url": row["website_url"],
                    "source_url": row["source_url"],
                    "crawl_status": row["crawl_status"],
                    "pages_fetched": int(row["pages_fetched"]),
                    "it_label": row["it_label"],
                    "it_score": int(row["it_score"]),
                    "it_evidence": evidence if isinstance(evidence, list) else [],
                    "primary_email": row["primary_email"],
                    "primary_phone": row["primary_phone"],
                    "email_count": int(row["email_count"]),
                    "phone_count": int(row["phone_count"]),
                    "first_seen_at_utc": _parse_dt(row["first_seen_at_utc"]),
                    "last_seen_at_utc": _parse_dt(row["last_seen_at_utc"]),
                    "miss_count": int(row["miss_count"]),
                    "is_active": bool(row["is_active"]),
                }
            )
        return output

    def fetch_change_history(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id is None:
            rows = self._all("SELECT * FROM change_history ORDER BY id ASC")
        else:
            rows = self._all(
                "SELECT * FROM change_history WHERE run_id=? ORDER BY id ASC", (run_id,)
            )
        return [
            {
                "canonical_id": row["canonical_id"],
                "company_domain": row["company_domain"],
                "run_id": row["run_id"],
                "change_type": row["change_type"],
                "field_name": row["field_name"],
                "old_value": row["old_value"],
                "new_value": row["new_value"],
                "detected_at_utc": _parse_dt(row["detected_at_utc"]),
            }
            for row in rows
        ]

    def fetch_quarantine(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id is None:
            rows = self._all("SELECT * FROM quarantine_log ORDER BY id ASC")
        else:
            rows = self._all(
                "SELECT * FROM quarantine_log WHERE run_id=? ORDER BY id ASC", (run_id,)
            )
        return [
            {
                "run_id": row["run_id"],
                "source_url": row["source_url"],
                "error_reason": row["error_reason"],
                "raw_payload": row["raw_payload"],
                "logged_at_utc": _parse_dt(row["logged_at_utc"]),
            }
            for row in rows
        ]

    def fetch_dead_letters(self) -> list[dict[str, Any]]:
        rows = self._all("SELECT * FROM dead_letter_queue ORDER BY failed_at_utc ASC, url ASC")
        return [
            {
                "url": row["url"],
                "http_status": row["http_status"],
                "error_message": row["error_message"],
                "failed_at_utc": _parse_dt(row["failed_at_utc"]),
                "run_id": row["run_id"],
            }
            for row in rows
        ]

    def fetch_run(self, run_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM runs WHERE run_id=?", (run_id,))
        if row is None:
            return None
        return {
            "run_id": row["run_id"],
            "template_name": row["template_name"],
            "started_at_utc": _parse_dt(row["started_at_utc"]),
            "finished_at_utc": _parse_dt(row["finished_at_utc"]),
            "status": row["status"],
            "companies_total": int(row["companies_total"]),
            "companies_fetched": int(row["companies_fetched"]),
            "companies_failed": int(row["companies_failed"]),
            "contacts_clean": int(row["contacts_clean"]),
            "rows_new": int(row["rows_new"]),
            "rows_updated": int(row["rows_updated"]),
            "rows_unchanged": int(row["rows_unchanged"]),
            "rows_quarantined": int(row["rows_quarantined"]),
            "rows_delisted": int(row["rows_delisted"]),
            "gate_reason": row["gate_reason"],
        }


class ContactStore(_ContactStoreBase):
    """One SQLite database per contacts template."""

    def __init__(self, db_path: Path | str, *, backup_dir: Path | str | None = None) -> None:
        """Open (and migrate) one contacts store.

        ``backup_dir`` receives a pre-migration backup when an existing store is
        upgraded; it defaults to ``<db_dir>/../backups`` (``data/backups``).
        """
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.backup_dir = (
            Path(backup_dir) if backup_dir is not None else self.db_path.parent.parent / "backups"
        )
        self.migration_result: MigrationResult | None = None
        self.conn: sqlite3.Connection = sqlite3.connect(str(self.db_path), isolation_level=None)
        try:
            self.conn.row_factory = sqlite3.Row
            self.conn.execute("PRAGMA busy_timeout=5000")
            self.conn.execute("PRAGMA foreign_keys=ON")
            # WAL is set inside initialize(), after the version check, so a
            # too-new store is never written to.
            self.initialize()
            self.conn.execute("PRAGMA synchronous=NORMAL")
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        with suppress(sqlite3.Error):
            self.conn.close()

    @contextmanager
    def _tx(self) -> Iterator[None]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    def initialize(self) -> None:
        """Apply pending migrations (``SchemaTooNewError`` before any write), then PRAGMAs."""
        self.migration_result = apply_migrations(
            self.conn,
            MIGRATIONS,
            db_label=str(self.db_path),
            backup_dir=self.backup_dir,
        )
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA journal_mode=WAL")

    @property
    def schema_version(self) -> int:
        return int(self.conn.execute("PRAGMA user_version").fetchone()[0])

    def acquire_run_lock(
        self,
        run_id: str,
        *,
        now_utc: datetime,
        ttl_hours: float,
        owner: str | None = None,
    ) -> dict[str, str]:
        return acquire_run_lease(
            self.conn,
            run_id,
            now=_ensure_utc(now_utc, "now_utc"),
            ttl=timedelta(hours=float(ttl_hours)),
            owner=owner,
            db_label=f"Contacts store {self.db_path.name}",
        )

    def renew_run_lock(self, run_id: str, *, now_utc: datetime, ttl_hours: float) -> datetime:
        return renew_run_lease(
            self.conn,
            run_id,
            now=_ensure_utc(now_utc, "now_utc"),
            ttl=timedelta(hours=float(ttl_hours)),
            db_label=f"Contacts store {self.db_path.name}",
        )

    def release_run_lock(self, run_id: str) -> bool:
        return release_run_lease(self.conn, run_id)

    def read_run_lock(self) -> dict[str, str] | None:
        return read_run_lease(self.conn)

    def _count(self, sql: str, params: Sequence[Any] = ()) -> int:
        return int(self.conn.execute(sql, params).rowcount or 0)

    def _vacuum(self) -> None:
        self.conn.execute("VACUUM")

    def _exec(self, sql: str, params: Sequence[Any] = ()) -> None:
        self.conn.execute(sql, params)

    def _one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        row = self.conn.execute(sql, params).fetchone()
        if row is None:
            return None
        return dict(row)

    def _all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        return [dict(row) for row in self.conn.execute(sql, params)]


__all__ = ["MIGRATIONS", "SCHEMA_SQL", "SCHEMA_VERSION", "ContactStore", "_ensure_utc"]
