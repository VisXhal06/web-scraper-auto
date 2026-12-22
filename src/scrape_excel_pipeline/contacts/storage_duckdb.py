"""DuckDB Silver store for company contact enrichment runs.

Optional backend selectable with ``--backend duckdb`` or
``CONTACTS_BACKEND=duckdb``. Mirrors the SQLite store's tables, constraints,
row-hash UPSERTs, change history, misses/delisting, quarantine log, and
dead-letter queue so fetch outputs match the default SQLite backend.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import structlog

from scrape_excel_pipeline.contacts.storage import _ContactStoreBase, _ensure_utc
from scrape_excel_pipeline.storage.sqlite_ops import (
    DEFAULT_BACKUP_KEEP,
    HealthReport,
    MigrationResult,
    RunLockedError,
    SchemaTooNewError,
    backup_name,
    default_lock_owner,
    lease_is_live,
    prune_backups,
)

logger = structlog.get_logger(__name__)

SCHEMA_VERSION_KEY = "schema_version"
BACKUP_SUFFIX = ".duckdb"
LOCK_SUFFIX = ".lock"
_EXPECTED_TABLES = (
    "meta",
    "runs",
    "companies",
    "contacts",
    "change_history",
    "quarantine_log",
    "dead_letter_queue",
)

DUCKDB_SCHEMA_SQL = """
CREATE SEQUENCE IF NOT EXISTS change_history_id_seq START 1;
CREATE SEQUENCE IF NOT EXISTS quarantine_log_id_seq START 1;

CREATE TABLE IF NOT EXISTS meta (
    key VARCHAR PRIMARY KEY,
    value VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id VARCHAR PRIMARY KEY,
    template_name VARCHAR NOT NULL,
    started_at_utc VARCHAR NOT NULL,
    finished_at_utc VARCHAR,
    status VARCHAR NOT NULL CHECK (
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
    gate_reason VARCHAR,
    config_json VARCHAR NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS companies (
    domain VARCHAR PRIMARY KEY,
    company_name VARCHAR NOT NULL,
    website_url VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    crawl_status VARCHAR NOT NULL CHECK (crawl_status IN ('fetched', 'partial', 'failed')),
    pages_fetched INTEGER NOT NULL DEFAULT 0,
    it_label VARCHAR NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json VARCHAR NOT NULL DEFAULT '[]',
    primary_email VARCHAR,
    primary_phone VARCHAR,
    email_count INTEGER NOT NULL DEFAULT 0,
    phone_count INTEGER NOT NULL DEFAULT 0,
    row_hash VARCHAR NOT NULL,
    first_seen_at_utc VARCHAR NOT NULL,
    last_seen_at_utc VARCHAR NOT NULL,
    last_run_id VARCHAR,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc VARCHAR NOT NULL
    -- No FK on last_run_id: DuckDB 2.x rejects UPDATE of a foreign-key column on a
    -- table that is itself referenced by a foreign key (contacts.company_domain),
    -- which would break every re-upsert of a company with existing contacts.
);

CREATE TABLE IF NOT EXISTS contacts (
    canonical_id VARCHAR PRIMARY KEY,
    company_domain VARCHAR NOT NULL,
    company_name VARCHAR NOT NULL,
    website_url VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    contact_type VARCHAR NOT NULL CHECK (contact_type IN ('email', 'phone')),
    contact_value VARCHAR NOT NULL,
    is_primary INTEGER NOT NULL CHECK (is_primary IN (0, 1)),
    confidence DOUBLE NOT NULL,
    methods_json VARCHAR NOT NULL,
    sources_json VARCHAR NOT NULL,
    context VARCHAR,
    it_label VARCHAR NOT NULL,
    it_score INTEGER NOT NULL DEFAULT 0,
    it_evidence_json VARCHAR NOT NULL DEFAULT '[]',
    fetched_at_utc VARCHAR NOT NULL,
    row_hash VARCHAR NOT NULL,
    change_status VARCHAR NOT NULL CHECK (
        change_status IN ('NEW', 'UPDATED', 'UNCHANGED', 'DELISTED')
    ),
    first_seen_at_utc VARCHAR NOT NULL,
    last_seen_at_utc VARCHAR NOT NULL,
    last_run_id VARCHAR,
    miss_count INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (company_domain) REFERENCES companies(domain),
    FOREIGN KEY (last_run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_contacts_domain ON contacts(company_domain, is_active);

CREATE TABLE IF NOT EXISTS change_history (
    id BIGINT PRIMARY KEY DEFAULT nextval('change_history_id_seq'),
    canonical_id VARCHAR NOT NULL,
    company_domain VARCHAR NOT NULL,
    run_id VARCHAR,
    change_type VARCHAR NOT NULL,
    field_name VARCHAR NOT NULL,
    old_value VARCHAR,
    new_value VARCHAR,
    detected_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE INDEX IF NOT EXISTS idx_contact_history_run ON change_history(run_id);

CREATE TABLE IF NOT EXISTS quarantine_log (
    id BIGINT PRIMARY KEY DEFAULT nextval('quarantine_log_id_seq'),
    run_id VARCHAR NOT NULL,
    source_url VARCHAR,
    error_reason VARCHAR NOT NULL,
    raw_payload VARCHAR NOT NULL,
    logged_at_utc VARCHAR NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    url_hash VARCHAR PRIMARY KEY,
    url VARCHAR NOT NULL,
    http_status INTEGER,
    error_message VARCHAR NOT NULL,
    failed_at_utc VARCHAR NOT NULL,
    run_id VARCHAR,
    FOREIGN KEY (run_id) REFERENCES runs(run_id)
);
"""


@dataclass(frozen=True)
class DuckDBMigration:
    """One additive DuckDB schema step (statements separated by ``;``)."""

    version: int
    name: str
    sql: str


# Version 1 is the DuckDB schema as it shipped before migrations existed. FROZEN:
# add schema changes as new, additive versions; never edit a shipped one.
MIGRATIONS: tuple[DuckDBMigration, ...] = (
    DuckDBMigration(1, "baseline_schema", DUCKDB_SCHEMA_SQL),
)
SCHEMA_VERSION = MIGRATIONS[-1].version


def _statements(sql: str) -> list[str]:
    return [part.strip() for part in sql.split(";") if part.strip()]


def _main_tables(conn: Any) -> set[str]:
    rows = conn.execute(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = current_database() AND schema_name = 'main'"
    ).fetchall()
    return {str(row[0]) for row in rows}


def get_schema_version(conn: Any) -> int:
    """Schema version stored in ``meta.schema_version`` (0 for legacy/empty stores)."""
    if "meta" not in _main_tables(conn):
        return 0
    row = conn.execute("SELECT value FROM meta WHERE key = ?", [SCHEMA_VERSION_KEY]).fetchone()
    return int(row[0]) if row is not None else 0


def _copy_database(conn: Any, source_db: str, dest: Path) -> Path:
    """``COPY FROM DATABASE`` into a fresh file at ``dest`` via ``.tmp`` + ``os.replace``.

    DuckDB keeps its file exclusively open on Windows, so a plain file copy of an
    open store fails; this copies tables, constraints and sequence positions.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".tmp")
    for leftover in (tmp, tmp.with_name(tmp.name + ".wal")):
        leftover.unlink(missing_ok=True)
    quoted = '"' + source_db.replace('"', '""') + '"'
    conn.execute("ATTACH ? AS scrape_backup_target", [str(tmp)])
    try:
        conn.execute(f"COPY FROM DATABASE {quoted} TO scrape_backup_target")
    finally:
        conn.execute("DETACH scrape_backup_target")
    os.replace(tmp, dest)
    return dest


def backup_duckdb_file(src: Path | str, dest: Path | str) -> Path:
    """Consistent copy of a closed (or read-only shareable) DuckDB store file."""
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ? AS scrape_backup_source (READ_ONLY)", [str(src)])
        try:
            return _copy_database(conn, "scrape_backup_source", Path(dest))
        finally:
            conn.execute("DETACH scrape_backup_source")
    finally:
        conn.close()


def apply_duckdb_migrations(
    conn: Any,
    migrations: Sequence[DuckDBMigration],
    *,
    db_path: Path,
    backup_dir: Path | None = None,
    backup_keep: int = DEFAULT_BACKUP_KEEP,
    now: datetime | None = None,
) -> MigrationResult:
    """Bring a DuckDB store to the newest version, like ``sqlite_ops.apply_migrations``.

    A too-new store raises ``SchemaTooNewError`` before any write. A non-empty
    store is copied to ``<backup_dir>/<stem>-pre-v<target>-<ts>.duckdb`` first.
    Each migration and its version bump commit in one transaction.
    """
    label = str(db_path)
    ordered = sorted(migrations, key=lambda m: m.version)
    versions = [m.version for m in ordered]
    if len(set(versions)) != len(versions) or any(v < 1 for v in versions):
        raise ValueError("Migration versions must be unique positive integers")
    target = versions[-1] if versions else 0
    current = get_schema_version(conn)
    if current > target:
        raise SchemaTooNewError(
            f"{label}: database schema version {current} is newer than the latest "
            f"known version {target}; upgrade scrape-tool before opening it"
        )
    pending = [m for m in ordered if m.version > current]
    if not pending:
        return MigrationResult(db_label=label, from_version=current, to_version=current)

    backup_path: Path | None = None
    if backup_dir is not None and _main_tables(conn):
        name = backup_name(db_path.stem, now, pre_version=target, suffix=BACKUP_SUFFIX)
        db_name = str(conn.execute("SELECT current_database()").fetchone()[0])
        backup_path = _copy_database(conn, db_name, Path(backup_dir) / name)
        prune_backups(Path(backup_dir), db_path.stem, backup_keep, suffix=BACKUP_SUFFIX)
        logger.info("db_backup_before_migration", db=label, backup=str(backup_path))

    applied: list[str] = []
    for migration in pending:
        conn.begin()
        try:
            for statement in _statements(migration.sql):
                conn.execute(statement)
            conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) "
                "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                [SCHEMA_VERSION_KEY, str(migration.version)],
            )
        except BaseException:
            conn.rollback()
            raise
        conn.commit()
        applied.append(f"{migration.version}:{migration.name}")
        logger.info("db_migration_applied", db=label, version=migration.version)
    return MigrationResult(
        db_label=label,
        from_version=current,
        to_version=pending[-1].version,
        applied=tuple(applied),
        backup_path=backup_path,
    )


# ------------------------------------------------------------- run lock file
# DuckDB lets only one process open a store read-write, so a second process
# cannot even reach a lease stored inside the database. The run lease therefore
# lives in ``<store>.duckdb.lock`` next to the file (same JSON as the SQLite
# lease). It is created atomically (hard link of a fully written temp file) and
# checked before any write; DuckDB's own file lock stays the hard guarantee.
def lock_path_for(db_path: Path | str) -> Path:
    path = Path(db_path)
    return path.with_name(path.name + LOCK_SUFFIX)


def read_lock_file(db_path: Path | str) -> dict[str, str] | None:
    """The lease in the lock file, ``{}`` when unreadable, None when absent."""
    path = lock_path_for(db_path)
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError:
        return {}
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return {str(k): str(v) for k, v in value.items()} if isinstance(value, dict) else {}


def _link_lock(path: Path, payload: str) -> bool:
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_text(payload, encoding="utf-8")
    try:
        os.link(tmp, path)
        return True
    except FileExistsError:
        return False
    finally:
        tmp.unlink(missing_ok=True)


def acquire_lock_file(
    db_path: Path | str,
    run_id: str,
    *,
    now: datetime,
    ttl: timedelta,
    owner: str | None = None,
    take_over_other_process: bool = False,
) -> dict[str, str]:
    """Create the lock file; raise ``RunLockedError`` while another run holds it live.

    ``take_over_other_process=True`` is only for a caller that already holds the
    store's read-write DuckDB connection: DuckDB lets one process at a time open
    a file read-write, so a live-looking lease written by a *different* process
    is left over from a crash and is taken over with a warning. A live lease
    owned by this process is still refused, because a second read-write
    connection inside one process succeeds and may belong to a running run.
    """
    path = lock_path_for(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    now_utc = _ensure_utc(now, "now")
    lease = {
        "run_id": run_id,
        "acquired_at_utc": now_utc.isoformat(timespec="microseconds"),
        "expires_at_utc": (now_utc + ttl).isoformat(timespec="microseconds"),
        "owner": owner or default_lock_owner(),
    }
    payload = json.dumps(lease, sort_keys=True)
    for _ in range(2):
        if _link_lock(path, payload):
            return lease
        current = read_lock_file(db_path)
        if current is None:
            continue
        if current.get("run_id") == run_id:
            path.write_text(payload, encoding="utf-8")
            return lease
        live = lease_is_live(current, now_utc)
        if live and take_over_other_process and current.get("owner") != default_lock_owner():
            logger.warning(
                "run_lock_stale_file_taken_over",
                db=str(db_path),
                reason="read-write DuckDB open succeeded, so no other process holds the store",
                previous_run_id=current.get("run_id"),
                previous_owner=current.get("owner"),
                previous_expires_at_utc=current.get("expires_at_utc"),
                run_id=run_id,
            )
            path.unlink(missing_ok=True)
            continue
        if live:
            raise RunLockedError(
                f"Contacts store {Path(db_path).name} is locked by run "
                f"{current.get('run_id')!r} ({current.get('owner', 'unknown owner')}) until "
                f"{current.get('expires_at_utc')}; another run is in progress. "
                "Wait for it to finish (or for the lock to expire) and retry."
            )
        logger.warning(
            "run_lock_taken_over",
            db=str(db_path),
            previous_run_id=current.get("run_id"),
            previous_expires_at_utc=current.get("expires_at_utc"),
            run_id=run_id,
        )
        path.unlink(missing_ok=True)
    raise RunLockedError(
        f"Contacts store {Path(db_path).name}: another run took the lock at the same time; retry."
    )


def renew_lock_file(db_path: Path | str, run_id: str, *, now: datetime, ttl: timedelta) -> datetime:
    """Heartbeat: rewrite the lock file's expiry while ``run_id`` still owns it.

    Raises ``RunLockedError`` when the file is gone or names another run (for
    example after ``db unlock --force``). The rewrite is atomic (temp file plus
    ``os.replace``); a failed rewrite only logs a warning, since the run still
    holds DuckDB's own file lock.
    """
    current = read_lock_file(db_path)
    if not current or current.get("run_id") != run_id:
        holder = (current or {}).get("run_id")
        raise RunLockedError(
            f"Contacts store {Path(db_path).name}: run {run_id!r} lost its run lock "
            f"(now {'held by run ' + repr(holder) if holder else 'released'}); "
            "aborting so two runs never write at once."
        )
    expires = _ensure_utc(now, "now") + ttl
    lease = {**current, "expires_at_utc": expires.isoformat(timespec="microseconds")}
    path = lock_path_for(db_path)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        tmp.write_text(json.dumps(lease, sort_keys=True), encoding="utf-8")
        os.replace(tmp, path)
    except OSError as exc:
        logger.warning("run_lock_renew_write_failed", db=str(db_path), error=str(exc))
        tmp.unlink(missing_ok=True)
    return expires


def release_lock_file(db_path: Path | str, run_id: str) -> bool:
    """Delete the lock file only if ``run_id`` still owns it."""
    current = read_lock_file(db_path)
    if not current or current.get("run_id") != run_id:
        return False
    lock_path_for(db_path).unlink(missing_ok=True)
    return True


def clear_lock_file(db_path: Path | str) -> bool:
    """Remove the lock file unconditionally (operator ``db unlock``)."""
    path = lock_path_for(db_path)
    existed = path.exists()
    path.unlink(missing_ok=True)
    return existed


def _is_lock_conflict(exc: BaseException) -> bool:
    text = str(exc).lower()
    return "lock" in text or "used by another process" in text


def check_duckdb_store(path: Path | str, *, expected_version: int | None = None) -> HealthReport:
    """Read-only health check: opens, reads the schema version, counts every table."""
    db_path = Path(path)
    if not db_path.is_file():
        return HealthReport(
            path=db_path,
            ok=False,
            problems=(f"database file not found: {db_path}",),
            user_version=None,
            size_bytes=0,
        )
    problems: list[str] = []
    version: int | None = None
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
    except duckdb.Error as exc:
        reason = "in use by another process" if _is_lock_conflict(exc) else "cannot open"
        problems.append(f"duckdb {reason}: {str(exc).splitlines()[0]}")
    else:
        try:
            version = get_schema_version(conn)
            tables = _main_tables(conn)
            for table in _EXPECTED_TABLES:
                if table not in tables:
                    problems.append(f"missing table: {table}")
                else:
                    conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()
            if expected_version is not None and version != expected_version:
                problems.append(
                    f"schema version {version} does not match expected {expected_version}"
                )
        except duckdb.Error as exc:
            problems.append(f"duckdb error: {str(exc).splitlines()[0]}")
        finally:
            conn.close()
    return HealthReport(
        path=db_path,
        ok=not problems,
        problems=tuple(problems),
        user_version=version,
        size_bytes=db_path.stat().st_size,
        integrity="n/a (duckdb)" if not problems else None,
    )


class DuckDBContactStore(_ContactStoreBase):
    """One DuckDB database file per contacts store."""

    def __init__(self, db_path: Path | str, *, backup_dir: Path | str | None = None) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.backup_dir = (
            Path(backup_dir) if backup_dir is not None else self.db_path.parent.parent / "backups"
        )
        self.migration_result: MigrationResult | None = None
        try:
            self.conn: Any = duckdb.connect(str(self.db_path))
        except duckdb.IOException as exc:
            if _is_lock_conflict(exc):
                raise RunLockedError(
                    f"Contacts store {self.db_path.name} is open in another process "
                    "(DuckDB allows one writer process per file); wait for it to finish "
                    f"and retry. ({str(exc).splitlines()[0]})"
                ) from exc
            raise
        try:
            self.initialize()
        except BaseException:
            with suppress(duckdb.Error):
                self.conn.close()
            raise

    def initialize(self) -> None:
        self.migration_result = apply_duckdb_migrations(
            self.conn,
            MIGRATIONS,
            db_path=self.db_path,
            backup_dir=self.backup_dir,
            now=datetime.now(UTC),
        )

    @property
    def schema_version(self) -> int:
        return get_schema_version(self.conn)

    def close(self) -> None:
        with suppress(duckdb.Error):
            self.conn.close()

    # ------------------------------------------------------------- run lock
    def acquire_run_lock(
        self,
        run_id: str,
        *,
        now_utc: datetime,
        ttl_hours: float,
        owner: str | None = None,
    ) -> dict[str, str]:
        return acquire_lock_file(
            self.db_path,
            run_id,
            now=now_utc,
            ttl=timedelta(hours=float(ttl_hours)),
            owner=owner,
            # self.conn is open read-write, which proves no other process holds
            # the store; a foreign live-looking lock file is a crash leftover.
            take_over_other_process=True,
        )

    def renew_run_lock(self, run_id: str, *, now_utc: datetime, ttl_hours: float) -> datetime:
        return renew_lock_file(
            self.db_path, run_id, now=now_utc, ttl=timedelta(hours=float(ttl_hours))
        )

    def release_run_lock(self, run_id: str) -> bool:
        return release_lock_file(self.db_path, run_id)

    def read_run_lock(self) -> dict[str, str] | None:
        return read_lock_file(self.db_path)

    @contextmanager
    def _tx(self) -> Iterator[None]:
        self.conn.begin()
        try:
            yield
        except Exception:
            self.conn.rollback()
            raise
        else:
            self.conn.commit()

    def _count(self, sql: str, params: Sequence[Any] = ()) -> int:
        cur = self.conn.execute(sql, list(params)) if params else self.conn.execute(sql)
        row = cur.fetchone()
        return int(row[0]) if row is not None and row[0] is not None else 0

    def _vacuum(self) -> None:
        # DuckDB's VACUUM does not reclaim space; CHECKPOINT folds the WAL into the file.
        self.conn.execute("CHECKPOINT")

    def _exec(self, sql: str, params: Sequence[Any] = ()) -> None:
        if params:
            self.conn.execute(sql, list(params))
        else:
            self.conn.execute(sql)

    def _one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        cur = self.conn.execute(sql, list(params)) if params else self.conn.execute(sql)
        if cur.description is None:
            return None
        row = cur.fetchone()
        if row is None:
            return None
        columns = [str(column[0]) for column in cur.description]
        return dict(zip(columns, row, strict=True))

    def _all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        cur = self.conn.execute(sql, list(params)) if params else self.conn.execute(sql)
        if cur.description is None:
            return []
        columns = [str(column[0]) for column in cur.description]
        return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]


__all__ = [
    "DUCKDB_SCHEMA_SQL",
    "MIGRATIONS",
    "SCHEMA_VERSION",
    "DuckDBContactStore",
    "DuckDBMigration",
    "acquire_lock_file",
    "apply_duckdb_migrations",
    "backup_duckdb_file",
    "check_duckdb_store",
    "clear_lock_file",
    "get_schema_version",
    "lock_path_for",
    "read_lock_file",
    "release_lock_file",
    "renew_lock_file",
]
