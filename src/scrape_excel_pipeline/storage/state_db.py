"""Per-template SQLite Silver store: WAL, STRICT tables, UPSERT change tracking."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import statistics
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from scrape_excel_pipeline.models import CORE_FIELDS, compute_row_hash, utcnow
from scrape_excel_pipeline.storage.sqlite_ops import (
    Migration,
    MigrationResult,
    acquire_run_lease,
    apply_migrations,
    lease_is_live,
    read_run_lease,
    release_run_lease,
    renew_run_lease,
    sql_migration,
)

_META_KEYS_IGNORED = {
    "extra_attributes",
    "row_hash",
    "first_seen_at_utc",
    "last_seen_at_utc",
    "change_status",
    "miss_count",
    "is_active",
    "updated_at_utc",
    "last_run_id",
}

# Schema version 1: the original (pre-migration) schema. FROZEN: never edit this
# text, because migration 1 must stay identical for databases already at v1+.
# Add every schema change as a new, additive migration in MIGRATIONS below.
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
    status TEXT NOT NULL,
    urls_fetched INTEGER NOT NULL DEFAULT 0,
    urls_failed INTEGER NOT NULL DEFAULT 0,
    rows_clean INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    gate_reason TEXT,
    config_json TEXT NOT NULL DEFAULT '{}'
) STRICT;

CREATE TABLE IF NOT EXISTS url_queue (
    url_hash TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    adapter_name TEXT NOT NULL,
    keyword TEXT,
    page_number INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    run_id TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    completed_at_utc TEXT,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_url_queue_status ON url_queue(status, created_at_utc);

CREATE TABLE IF NOT EXISTS clean_items (
    canonical_id TEXT PRIMARY KEY,
    source_url TEXT NOT NULL,
    adapter_name TEXT NOT NULL,
    sku TEXT,
    title TEXT NOT NULL,
    price_amount TEXT,
    price_currency TEXT,
    posted_at_utc TEXT,
    fetched_at_utc TEXT NOT NULL,
    price_raw TEXT,
    posted_raw TEXT,
    extra_attributes TEXT NOT NULL DEFAULT '{}',
    row_hash TEXT NOT NULL,
    change_status TEXT NOT NULL
        CHECK (change_status IN ('NEW', 'UPDATED', 'UNCHANGED', 'DELISTED')),
    first_seen_at_utc TEXT NOT NULL,
    last_seen_at_utc TEXT NOT NULL,
    last_run_id TEXT,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc TEXT NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_clean_items_adapter ON clean_items(adapter_name, is_active);

CREATE TABLE IF NOT EXISTS change_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_id TEXT NOT NULL,
    run_id TEXT,
    change_type TEXT NOT NULL,
    field_name TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    detected_at_utc TEXT NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_change_history_run ON change_history(run_id);

CREATE TABLE IF NOT EXISTS quarantine_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_url TEXT,
    error_reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    logged_at_utc TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_quarantine_run ON quarantine_log(run_id);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    url_hash TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    http_status INTEGER,
    error_message TEXT NOT NULL,
    failed_at_utc TEXT NOT NULL,
    adapter_name TEXT,
    run_id TEXT
) STRICT;
"""

_V2_DEAD_LETTER_COUNTS = """
ALTER TABLE dead_letter_queue ADD COLUMN failure_count INTEGER NOT NULL DEFAULT 1;
ALTER TABLE dead_letter_queue ADD COLUMN first_failed_at_utc TEXT;
UPDATE dead_letter_queue SET first_failed_at_utc = failed_at_utc
    WHERE first_failed_at_utc IS NULL;
"""

_V3_RETENTION_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_change_history_canonical ON change_history(canonical_id);
CREATE INDEX IF NOT EXISTS idx_change_history_detected ON change_history(detected_at_utc);
CREATE INDEX IF NOT EXISTS idx_quarantine_logged ON quarantine_log(logged_at_utc);
CREATE INDEX IF NOT EXISTS idx_clean_items_active_seen ON clean_items(is_active, last_seen_at_utc);
"""

MIGRATIONS: tuple[Migration, ...] = (
    sql_migration(1, "baseline_schema", SCHEMA_SQL),
    sql_migration(2, "dead_letter_failure_count", _V2_DEAD_LETTER_COUNTS),
    sql_migration(3, "retention_indexes", _V3_RETENTION_INDEXES),
)
SCHEMA_VERSION = MIGRATIONS[-1].version


def url_hash(url: str) -> str:
    """Stable SHA-256 primary key for a queued URL."""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:32]


def _ensure_utc(value: datetime, name: str = "datetime") -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _iso(value: datetime) -> str:
    return _ensure_utc(value).isoformat(timespec="microseconds")


def _iso_opt(value: datetime | None) -> str | None:
    return _iso(value) if value is not None else None


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _decimal_text(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError("price_amount cannot be boolean")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid price_amount: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError("price_amount must be finite")
    return format(dec, "f")


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, (set, tuple)):
        return list(value)
    return str(value)


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    return str(value)


def _flatten_extra(prefix: str, value: Any, out: dict[str, Any]) -> None:
    if isinstance(value, dict) and value and prefix != "extra":
        for key, item in value.items():
            _flatten_extra(f"{prefix}.{key}", item, out)
    else:
        out[prefix] = value


def _display(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if isinstance(value, float):
        return repr(value)
    return str(value)


@dataclass(frozen=True)
class QueuedURL:
    url_hash: str
    url: str
    adapter_name: str
    keyword: str | None
    page_number: int
    status: str
    run_id: str | None
    attempts: int
    created_at_utc: datetime | None
    updated_at_utc: datetime | None
    completed_at_utc: datetime | None


class StateDB:
    """SQLite state store for one template (queue, clean items, history, logs)."""

    def __init__(
        self,
        db_path: Path | str,
        *,
        backup_dir: Path | str | None = None,
        recover_on_open: bool = True,
    ) -> None:
        """Open (and migrate) one template DB.

        ``backup_dir`` receives a pre-migration backup when an existing DB is
        upgraded; it defaults to ``<db_dir>/../backups`` (``data/backups``).
        ``recover_on_open=False`` lets the runner reset stale ``processing``
        rows only after it holds the run lock. Default opens also skip the
        reset while another run holds a live lock, so its in-flight rows stay.
        """
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.backup_dir = (
            Path(backup_dir) if backup_dir is not None else self.db_path.parent.parent / "backups"
        )
        self.migration_result: MigrationResult | None = None
        self.conn = sqlite3.connect(str(self.db_path), isolation_level=None)
        try:
            self.conn.row_factory = sqlite3.Row
            self.conn.execute("PRAGMA busy_timeout=5000")
            self.conn.execute("PRAGMA foreign_keys=ON")
            self.initialize()
            self.conn.execute("PRAGMA synchronous=NORMAL")
            if recover_on_open and not lease_is_live(read_run_lease(self.conn), utcnow()):
                self.recover_stale_processing()
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> StateDB:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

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

    def initialize(self) -> MigrationResult:
        """Apply pending schema migrations, then ensure PRAGMAs are active.

        The version check runs before any write, so a too-new database raises
        ``SchemaTooNewError`` and is left untouched.
        """
        self.migration_result = apply_migrations(
            self.conn,
            MIGRATIONS,
            db_label=str(self.db_path),
            backup_dir=self.backup_dir,
        )
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA journal_mode=WAL")
        return self.migration_result

    @property
    def schema_version(self) -> int:
        return int(self.conn.execute("PRAGMA user_version").fetchone()[0])

    # ------------------------------------------------------------- run lock
    def acquire_run_lock(
        self,
        run_id: str,
        *,
        now_utc: datetime,
        ttl_hours: float,
        owner: str | None = None,
    ) -> dict[str, str]:
        """Take the one-run-per-template lease; raises ``RunLockedError`` if held."""
        return acquire_run_lease(
            self.conn,
            run_id,
            now=_ensure_utc(now_utc, "now_utc"),
            ttl=timedelta(hours=float(ttl_hours)),
            owner=owner,
            db_label=f"Template database {self.db_path.name}",
        )

    def renew_run_lock(self, run_id: str, *, now_utc: datetime, ttl_hours: float) -> datetime:
        """Heartbeat; raises ``RunLockedError`` when ``run_id`` no longer owns the lease."""
        return renew_run_lease(
            self.conn,
            run_id,
            now=_ensure_utc(now_utc, "now_utc"),
            ttl=timedelta(hours=float(ttl_hours)),
            db_label=f"Template database {self.db_path.name}",
        )

    def release_run_lock(self, run_id: str) -> bool:
        """Release the lease only when ``run_id`` still owns it."""
        return release_run_lease(self.conn, run_id)

    # ------------------------------------------------------------------ runs
    def recover_stale_processing(self, now_utc: datetime | None = None) -> int:
        """Reset queue rows left in ``processing`` by a crashed/closed run."""
        now = _iso(now_utc or utcnow())
        cursor = self.conn.execute(
            "UPDATE url_queue SET status='pending', run_id=NULL, updated_at_utc=? "
            "WHERE status='processing'",
            (now,),
        )
        return int(cursor.rowcount or 0)

    def create_run(
        self,
        run_id: str,
        template_name: str,
        started_at_utc: datetime,
        config: dict[str, Any] | None = None,
    ) -> None:
        self.conn.execute(
            "INSERT INTO runs (run_id, template_name, started_at_utc, status, config_json) "
            "VALUES (?, ?, ?, 'running', ?)",
            (
                run_id,
                template_name,
                _iso(started_at_utc),
                json.dumps(_jsonable(config or {}), ensure_ascii=False, sort_keys=True),
            ),
        )

    def finish_run(
        self,
        run_id: str,
        status: str,
        finished_at_utc: datetime,
        *,
        urls_fetched: int = 0,
        urls_failed: int = 0,
        rows_clean: int = 0,
        rows_quarantined: int = 0,
        gate_reason: str | None = None,
    ) -> None:
        self.conn.execute(
            "UPDATE runs SET finished_at_utc=?, status=?, urls_fetched=?, urls_failed=?, "
            "rows_clean=?, rows_quarantined=?, gate_reason=? WHERE run_id=?",
            (
                _iso(finished_at_utc),
                status,
                int(urls_fetched),
                int(urls_failed),
                int(rows_clean),
                int(rows_quarantined),
                gate_reason,
                run_id,
            ),
        )

    # ------------------------------------------------------------- url queue
    def enqueue_url(
        self,
        url: str,
        adapter_name: str,
        keyword: str | None = None,
        page_number: int = 1,
        run_id: str | None = None,
        *,
        now_utc: datetime | None = None,
    ) -> bool:
        """Insert a pending URL, or re-arm a previously completed URL for a new run."""
        digest = url_hash(url)
        now = _iso(now_utc or utcnow())
        row = self.conn.execute(
            "SELECT status, run_id FROM url_queue WHERE url_hash=?", (digest,)
        ).fetchone()
        if row is None:
            self.conn.execute(
                "INSERT INTO url_queue (url_hash, url, adapter_name, keyword, page_number, "
                "status, run_id, attempts, created_at_utc, updated_at_utc) "
                "VALUES (?, ?, ?, ?, ?, 'pending', ?, 0, ?, ?)",
                (digest, url, adapter_name, keyword, int(page_number), run_id, now, now),
            )
            return True
        if row["status"] in ("done", "failed"):
            if run_id is not None and row["run_id"] == run_id:
                return False
            self.conn.execute(
                "UPDATE url_queue SET url=?, adapter_name=?, keyword=?, page_number=?, "
                "status='pending', run_id=?, attempts=0, created_at_utc=?, updated_at_utc=?, "
                "completed_at_utc=NULL WHERE url_hash=?",
                (url, adapter_name, keyword, int(page_number), run_id, now, now, digest),
            )
            return True
        return False

    def _row_to_queued(self, row: sqlite3.Row) -> QueuedURL:
        return QueuedURL(
            url_hash=row["url_hash"],
            url=row["url"],
            adapter_name=row["adapter_name"],
            keyword=row["keyword"],
            page_number=int(row["page_number"]),
            status=row["status"],
            run_id=row["run_id"],
            attempts=int(row["attempts"]),
            created_at_utc=_parse_dt(row["created_at_utc"]),
            updated_at_utc=_parse_dt(row["updated_at_utc"]),
            completed_at_utc=_parse_dt(row["completed_at_utc"]),
        )

    def pop_pending(self, run_id: str, *, now_utc: datetime | None = None) -> QueuedURL | None:
        now = _iso(now_utc or utcnow())
        with self._tx():
            row = self.conn.execute(
                "SELECT * FROM url_queue WHERE status='pending' "
                "ORDER BY created_at_utc ASC, rowid ASC LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            self.conn.execute(
                "UPDATE url_queue SET status='processing', run_id=?, attempts=attempts+1, "
                "updated_at_utc=? WHERE url_hash=?",
                (run_id, now, row["url_hash"]),
            )
            updated = self.conn.execute(
                "SELECT * FROM url_queue WHERE url_hash=?", (row["url_hash"],)
            ).fetchone()
        return self._row_to_queued(updated)

    def mark_queue_done(self, url_hash: str, *, now_utc: datetime | None = None) -> None:
        now = _iso(now_utc or utcnow())
        self.conn.execute(
            "UPDATE url_queue SET status='done', updated_at_utc=?, completed_at_utc=? "
            "WHERE url_hash=?",
            (now, now, url_hash),
        )

    def mark_queue_failed(self, url_hash: str, *, now_utc: datetime | None = None) -> None:
        now = _iso(now_utc or utcnow())
        self.conn.execute(
            "UPDATE url_queue SET status='failed', updated_at_utc=?, completed_at_utc=NULL "
            "WHERE url_hash=?",
            (now, url_hash),
        )

    # --------------------------------------------------------------- dead letter
    def add_dead_letter(
        self,
        url: str,
        http_status: int | None,
        error_message: str,
        failed_at_utc: datetime,
        *,
        adapter_name: str | None = None,
        run_id: str | None = None,
    ) -> None:
        """Record a failed URL; repeats bump ``failure_count`` and keep the first failure time."""
        failed_iso = _iso(failed_at_utc)
        self.conn.execute(
            "INSERT INTO dead_letter_queue (url_hash, url, http_status, error_message, "
            "failed_at_utc, adapter_name, run_id, failure_count, first_failed_at_utc) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?) "
            "ON CONFLICT(url_hash) DO UPDATE SET url=excluded.url, "
            "http_status=excluded.http_status, error_message=excluded.error_message, "
            "failed_at_utc=excluded.failed_at_utc, adapter_name=excluded.adapter_name, "
            "run_id=excluded.run_id, "
            "failure_count=dead_letter_queue.failure_count + 1, "
            "first_failed_at_utc=COALESCE(dead_letter_queue.first_failed_at_utc, "
            "excluded.first_failed_at_utc)",
            (
                url_hash(url),
                url,
                int(http_status) if http_status is not None else None,
                error_message[:4000],
                failed_iso,
                adapter_name,
                run_id,
                failed_iso,
            ),
        )

    def fetch_dead_letters(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT * FROM dead_letter_queue ORDER BY failed_at_utc ASC, url_hash ASC"
        ).fetchall()
        return [
            {
                "url": row["url"],
                "http_status": row["http_status"],
                "error_message": row["error_message"],
                "failed_at_utc": _parse_dt(row["failed_at_utc"]),
                "first_failed_at_utc": _parse_dt(row["first_failed_at_utc"]),
                "failure_count": int(row["failure_count"]),
                "adapter_name": row["adapter_name"],
                "run_id": row["run_id"],
            }
            for row in rows
        ]

    # ---------------------------------------------------------------- quarantine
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
            else json.dumps(
                _jsonable(raw_payload), ensure_ascii=False, sort_keys=True, default=_json_default
            )
        )
        self.conn.execute(
            "INSERT INTO quarantine_log (run_id, source_url, error_reason, raw_payload, "
            "logged_at_utc) VALUES (?, ?, ?, ?, ?)",
            (run_id, source_url, error_reason[:2000], payload, _iso(logged_at_utc)),
        )

    # ------------------------------------------------------------- clean items
    def _normalize_record(
        self, record: dict[str, Any], adapter_name: str
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        """Return (hash_core, stored_core, extra) with canonical text values."""
        extra: dict[str, Any] = {}
        raw_extra = record.get("extra_attributes")
        if isinstance(raw_extra, str) and raw_extra.strip():
            try:
                loaded = json.loads(raw_extra)
                if isinstance(loaded, dict):
                    extra.update(loaded)
            except json.JSONDecodeError:
                pass
        elif isinstance(raw_extra, dict):
            extra.update(raw_extra)
        for key, value in record.items():
            if key in CORE_FIELDS or key in _META_KEYS_IGNORED:
                continue
            extra[key] = value
        extra = _jsonable(extra)

        canonical_id = str(record.get("canonical_id") or "").strip()
        if not canonical_id:
            raise ValueError("canonical_id is required for upsert")
        source_url = str(record.get("source_url") or "").strip()
        if not source_url:
            raise ValueError("source_url is required for upsert")
        fetched = record.get("fetched_at_utc")
        if isinstance(fetched, str):
            fetched_dt = _parse_dt(fetched)
        elif isinstance(fetched, datetime):
            fetched_dt = _ensure_utc(fetched)
        else:
            fetched_dt = None
        if fetched_dt is None:
            raise ValueError("fetched_at_utc is required for upsert")
        posted = record.get("posted_at_utc")
        if isinstance(posted, str):
            posted_dt = _parse_dt(posted)
        elif isinstance(posted, datetime):
            posted_dt = _ensure_utc(posted)
        else:
            posted_dt = None

        stored_core: dict[str, Any] = {
            "canonical_id": canonical_id,
            "source_url": source_url,
            "adapter_name": adapter_name,
            "sku": _none_if_empty(record.get("sku")),
            "title": str(record.get("title") or "").strip(),
            "price_amount": _decimal_text(record.get("price_amount")),
            "price_currency": (
                str(record["price_currency"]).strip().upper()
                if record.get("price_currency") not in (None, "")
                else None
            ),
            "posted_at_utc": _iso_opt(posted_dt),
            "fetched_at_utc": _iso(fetched_dt),
            "price_raw": _none_if_empty(record.get("price_raw")),
            "posted_raw": _none_if_empty(record.get("posted_raw")),
        }
        # fetched_at_utc is the observation clock, not content; excluding it keeps
        # re-scrapes of unchanged items UNCHANGED even when the clock advances.
        hash_core = dict(stored_core)
        hash_core.pop("canonical_id", None)
        hash_core.pop("fetched_at_utc", None)
        return hash_core, stored_core, extra

    def upsert_record(
        self,
        record: dict[str, Any],
        *,
        run_id: str | None,
        adapter_name: str,
        observed_at_utc: datetime,
    ) -> str:
        """Insert/update one clean item; returns NEW, UPDATED, or UNCHANGED."""
        observed = _ensure_utc(observed_at_utc, "observed_at_utc")
        observed_iso = _iso(observed)
        core, stored, extra = self._normalize_record(record, adapter_name)
        extra_json = json.dumps(extra, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        new_hash = compute_row_hash(core, extra)
        canonical_id = stored["canonical_id"]
        changed_fields: list[tuple[str, Any, Any]] = []

        with self._tx():
            existing = self.conn.execute(
                "SELECT * FROM clean_items WHERE canonical_id=?", (canonical_id,)
            ).fetchone()
            if existing is None:
                self.conn.execute(
                    "INSERT INTO clean_items (canonical_id, source_url, adapter_name, sku, title, "
                    "price_amount, price_currency, posted_at_utc, fetched_at_utc, price_raw, "
                    "posted_raw, extra_attributes, row_hash, change_status, first_seen_at_utc, "
                    "last_seen_at_utc, last_run_id, miss_count, is_active, updated_at_utc) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'NEW', ?, ?, ?, 0, 1, ?)",
                    (
                        stored["canonical_id"],
                        stored["source_url"],
                        stored["adapter_name"],
                        stored["sku"],
                        stored["title"],
                        stored["price_amount"],
                        stored["price_currency"],
                        stored["posted_at_utc"],
                        stored["fetched_at_utc"],
                        stored["price_raw"],
                        stored["posted_raw"],
                        extra_json,
                        new_hash,
                        observed_iso,
                        observed_iso,
                        run_id,
                        observed_iso,
                    ),
                )
                self._insert_history(
                    canonical_id, run_id, "NEW", "record", None, "NEW", observed_iso
                )
                return "NEW"

            was_inactive = int(existing["is_active"]) == 0
            if existing["row_hash"] == new_hash and not was_inactive:
                self.conn.execute(
                    "UPDATE clean_items SET last_seen_at_utc=?, last_run_id=?, miss_count=0, "
                    "is_active=1, change_status='UNCHANGED', updated_at_utc=? WHERE canonical_id=?",
                    (observed_iso, run_id, observed_iso, canonical_id),
                )
                return "UNCHANGED"

            if existing["row_hash"] == new_hash and was_inactive:
                changed_fields.append(("is_active", 0, 1))
                change_type = "UPDATED"
            else:
                old_extra_raw = existing["extra_attributes"]
                old_extra = json.loads(old_extra_raw) if old_extra_raw else {}
                for field in CORE_FIELDS:
                    if field in ("canonical_id", "fetched_at_utc"):
                        continue
                    old_value = existing[field]
                    new_value = stored[field]
                    if old_value != new_value:
                        changed_fields.append((field, old_value, new_value))
                flat_old: dict[str, Any] = {}
                flat_new: dict[str, Any] = {}
                for key, value in old_extra.items():
                    _flatten_extra(f"extra.{key}", value, flat_old)
                for key, value in extra.items():
                    _flatten_extra(f"extra.{key}", value, flat_new)
                for key in sorted(set(flat_old) | set(flat_new)):
                    old_value = flat_old.get(key)
                    new_value = flat_new.get(key)
                    if _display(old_value) != _display(new_value):
                        changed_fields.append((key, old_value, new_value))
                change_type = "UPDATED"
                if was_inactive:
                    changed_fields.append(("is_active", 0, 1))

            self.conn.execute(
                "UPDATE clean_items SET source_url=?, adapter_name=?, sku=?, title=?, "
                "price_amount=?, price_currency=?, posted_at_utc=?, fetched_at_utc=?, "
                "price_raw=?, posted_raw=?, extra_attributes=?, row_hash=?, change_status=?, "
                "last_seen_at_utc=?, last_run_id=?, miss_count=0, is_active=1, updated_at_utc=? "
                "WHERE canonical_id=?",
                (
                    stored["source_url"],
                    stored["adapter_name"],
                    stored["sku"],
                    stored["title"],
                    stored["price_amount"],
                    stored["price_currency"],
                    stored["posted_at_utc"],
                    stored["fetched_at_utc"],
                    stored["price_raw"],
                    stored["posted_raw"],
                    extra_json,
                    new_hash,
                    change_type,
                    observed_iso,
                    run_id,
                    observed_iso,
                    canonical_id,
                ),
            )
            for field, old_value, new_value in changed_fields:
                self._insert_history(
                    canonical_id,
                    run_id,
                    change_type,
                    field,
                    _display(old_value),
                    _display(new_value),
                    observed_iso,
                )
        return change_type

    def _insert_history(
        self,
        canonical_id: str,
        run_id: str | None,
        change_type: str,
        field_name: str,
        old_value: str | None,
        new_value: str | None,
        detected_at_iso: str,
    ) -> None:
        self.conn.execute(
            "INSERT INTO change_history (canonical_id, run_id, change_type, field_name, "
            "old_value, new_value, detected_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (canonical_id, run_id, change_type, field_name, old_value, new_value, detected_at_iso),
        )

    def mark_missing_delisted(
        self,
        *,
        run_id: str | None,
        adapter_name: str,
        run_started_utc: datetime,
        delist_after_misses: int,
        now_utc: datetime,
    ) -> tuple[int, int]:
        """Increment misses for active items of a fully crawled adapter; delist at threshold.

        Returns ``(newly_delisted, marked_missing)``.
        """
        started_iso = _iso(run_started_utc)
        now_iso = _iso(now_utc)
        threshold = max(1, int(delist_after_misses))
        marked_missing = 0
        newly_delisted = 0
        with self._tx():
            rows = self.conn.execute(
                "SELECT canonical_id, miss_count FROM clean_items "
                "WHERE adapter_name=? AND is_active=1 AND last_seen_at_utc < ?",
                (adapter_name, started_iso),
            ).fetchall()
            for row in rows:
                marked_missing += 1
                misses = int(row["miss_count"]) + 1
                if misses >= threshold:
                    newly_delisted += 1
                    self.conn.execute(
                        "UPDATE clean_items SET miss_count=?, is_active=0, "
                        "change_status='DELISTED', updated_at_utc=? WHERE canonical_id=?",
                        (misses, now_iso, row["canonical_id"]),
                    )
                    self._insert_history(
                        row["canonical_id"],
                        run_id,
                        "DELISTED",
                        "record",
                        "active",
                        "DELISTED",
                        now_iso,
                    )
                else:
                    self.conn.execute(
                        "UPDATE clean_items SET miss_count=?, updated_at_utc=? "
                        "WHERE canonical_id=?",
                        (misses, now_iso, row["canonical_id"]),
                    )
        return newly_delisted, marked_missing

    # ------------------------------------------------------------------ reads
    def get_run_baseline(
        self,
        template_name: str,
        days: int = 7,
        exclude_run_id: str | None = None,
        *,
        now_utc: datetime | None = None,
    ) -> float | None:
        now = _ensure_utc(now_utc or utcnow(), "now_utc")
        cutoff = _iso(now - timedelta(days=days))
        sql = (
            "SELECT rows_clean FROM runs WHERE template_name=? AND status='success' "
            "AND finished_at_utc IS NOT NULL AND finished_at_utc >= ?"
        )
        params: list[Any] = [template_name, cutoff]
        if exclude_run_id is not None:
            sql += " AND run_id != ?"
            params.append(exclude_run_id)
        rows = self.conn.execute(sql, params).fetchall()
        counts = [int(row["rows_clean"]) for row in rows]
        if not counts:
            return None
        return float(statistics.median(counts))

    def _row_to_clean_item(self, row: sqlite3.Row) -> dict[str, Any]:
        price_text = row["price_amount"]
        price_amount: Decimal | None = None
        if price_text is not None:
            try:
                price_amount = Decimal(price_text)
            except InvalidOperation:
                price_amount = None
        extra_raw = row["extra_attributes"]
        try:
            extra = json.loads(extra_raw) if extra_raw else {}
            if not isinstance(extra, dict):
                extra = {}
        except json.JSONDecodeError:
            extra = {}
        item: dict[str, Any] = {
            "canonical_id": row["canonical_id"],
            "source_url": row["source_url"],
            "adapter_name": row["adapter_name"],
            "sku": row["sku"],
            "title": row["title"],
            "price_amount": price_amount,
            "price_currency": row["price_currency"],
            "posted_at_utc": _parse_dt(row["posted_at_utc"]),
            "fetched_at_utc": _parse_dt(row["fetched_at_utc"]),
            "price_raw": row["price_raw"],
            "posted_raw": row["posted_raw"],
            "extra_attributes": extra,
            "row_hash": row["row_hash"],
            "change_status": row["change_status"],
            "first_seen_at_utc": _parse_dt(row["first_seen_at_utc"]),
            "last_seen_at_utc": _parse_dt(row["last_seen_at_utc"]),
            "miss_count": int(row["miss_count"]),
            "is_active": bool(row["is_active"]),
        }
        return item

    def fetch_clean_items(self, active_only: bool = True) -> list[dict[str, Any]]:
        sql = "SELECT * FROM clean_items"
        if active_only:
            sql += " WHERE is_active=1"
        sql += " ORDER BY title COLLATE NOCASE ASC, canonical_id ASC"
        rows = self.conn.execute(sql).fetchall()
        return [self._row_to_clean_item(row) for row in rows]

    def fetch_quarantine(self, run_id: str | None = None) -> list[dict[str, Any]]:
        if run_id is None:
            rows = self.conn.execute("SELECT * FROM quarantine_log ORDER BY id ASC").fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM quarantine_log WHERE run_id=? ORDER BY id ASC", (run_id,)
            ).fetchall()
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

    def fetch_change_history(self, run_id: str | None = None) -> list[dict[str, Any]]:
        base_sql = (
            "SELECT h.id, h.canonical_id, h.run_id, h.change_type, h.field_name, "
            "h.old_value, h.new_value, h.detected_at_utc, c.title "
            "FROM change_history h LEFT JOIN clean_items c ON c.canonical_id = h.canonical_id "
        )
        if run_id is None:
            rows = self.conn.execute(base_sql + "ORDER BY h.id ASC").fetchall()
        else:
            rows = self.conn.execute(
                base_sql + "WHERE h.run_id=? ORDER BY h.id ASC", (run_id,)
            ).fetchall()
        return [
            {
                "canonical_id": row["canonical_id"],
                "title": row["title"],
                "change_type": row["change_type"],
                "field_name": row["field_name"],
                "old_value": row["old_value"],
                "new_value": row["new_value"],
                "detected_at_utc": _parse_dt(row["detected_at_utc"]),
            }
            for row in rows
        ]

    # --------------------------------------------------------------- cleanup
    def prune_queue(self, days: int, now_utc: datetime) -> int:
        cutoff = _iso(_ensure_utc(now_utc, "now_utc") - timedelta(days=days))
        cursor = self.conn.execute(
            "DELETE FROM url_queue WHERE status='done' AND completed_at_utc IS NOT NULL "
            "AND completed_at_utc < ?",
            (cutoff,),
        )
        return int(cursor.rowcount or 0)

    def prune_dead_letters(self, days: int, now_utc: datetime) -> int:
        cutoff = _iso(_ensure_utc(now_utc, "now_utc") - timedelta(days=days))
        cursor = self.conn.execute(
            "DELETE FROM dead_letter_queue WHERE failed_at_utc < ?", (cutoff,)
        )
        return int(cursor.rowcount or 0)

    def prune_change_history(self, days: int, now_utc: datetime) -> int:
        """Delete change_history rows detected before ``now - days``."""
        cutoff = _iso(_ensure_utc(now_utc, "now_utc") - timedelta(days=days))
        cursor = self.conn.execute(
            "DELETE FROM change_history WHERE detected_at_utc < ?", (cutoff,)
        )
        return int(cursor.rowcount or 0)

    def prune_quarantine(self, days: int, now_utc: datetime) -> int:
        """Delete quarantine_log rows logged before ``now - days``."""
        cutoff = _iso(_ensure_utc(now_utc, "now_utc") - timedelta(days=days))
        cursor = self.conn.execute("DELETE FROM quarantine_log WHERE logged_at_utc < ?", (cutoff,))
        return int(cursor.rowcount or 0)

    def prune_delisted(self, days: int, now_utc: datetime) -> int:
        """Delete delisted items last seen before ``now - days`` plus their history."""
        cutoff = _iso(_ensure_utc(now_utc, "now_utc") - timedelta(days=days))
        with self._tx():
            self.conn.execute(
                "DELETE FROM change_history WHERE canonical_id IN ("
                "SELECT canonical_id FROM clean_items WHERE is_active=0 AND last_seen_at_utc < ?)",
                (cutoff,),
            )
            cursor = self.conn.execute(
                "DELETE FROM clean_items WHERE is_active=0 AND last_seen_at_utc < ?", (cutoff,)
            )
        return int(cursor.rowcount or 0)

    def prune_runs(self, days: int, now_utc: datetime, *, baseline_days: int = 7) -> int:
        """Delete finished runs older than ``now - days`` that nothing still needs.

        Always kept: successful runs finished inside the recall-baseline window
        (``baseline_days``, matching :meth:`get_run_baseline`), the most recent
        successful run, unfinished runs, and runs still referenced by the
        ``url_queue`` / ``quarantine_log`` foreign keys (prune those first).
        ``change_history.run_id`` and ``dead_letter_queue.run_id`` are plain
        text columns, not foreign keys, so they may outlive their run row.
        """
        now = _ensure_utc(now_utc, "now_utc")
        cutoff = _iso(now - timedelta(days=days))
        keep_cutoff = _iso(now - timedelta(days=baseline_days))
        cursor = self.conn.execute(
            "DELETE FROM runs WHERE finished_at_utc IS NOT NULL AND finished_at_utc < ? "
            "AND NOT (status='success' AND finished_at_utc >= ?) "
            "AND run_id NOT IN (SELECT run_id FROM runs WHERE status='success' "
            "AND finished_at_utc IS NOT NULL ORDER BY finished_at_utc DESC LIMIT 1) "
            "AND NOT EXISTS (SELECT 1 FROM url_queue q WHERE q.run_id = runs.run_id) "
            "AND NOT EXISTS (SELECT 1 FROM quarantine_log l WHERE l.run_id = runs.run_id)",
            (cutoff, keep_cutoff),
        )
        return int(cursor.rowcount or 0)

    def vacuum_if_due(self, now_utc: datetime, days: int = 7) -> bool:
        now = _ensure_utc(now_utc, "now_utc")
        row = self.conn.execute("SELECT value FROM meta WHERE key='last_vacuum_at_utc'").fetchone()
        if row is not None:
            last = _parse_dt(row["value"])
            if last is not None and now - last < timedelta(days=days):
                return False
        self.conn.execute("VACUUM")
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES ('last_vacuum_at_utc', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (_iso(now),),
        )
        return True


def _none_if_empty(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text != "" else None
