"""Shared SQLite operations: schema migrations, backups, health checks, run leases.

These helpers are store-agnostic so every per-template Silver DB (``StateDB``)
and the contacts store can reuse them.

Migration rules
---------------
* The schema version lives in ``PRAGMA user_version``. A database created
  before migrations existed reports version 0.
* Migrations are additive only: ``CREATE TABLE/INDEX IF NOT EXISTS``,
  ``ALTER TABLE ... ADD COLUMN``, and backfilling ``UPDATE`` statements. Never
  drop or rename tables/columns and never edit a migration that has shipped;
  add a new, higher version instead.
* Each pending migration runs inside its own ``BEGIN IMMEDIATE ... COMMIT`` and
  bumps ``user_version`` in the same transaction, so a failure rolls back both
  the DDL and the version.
* A database whose version is newer than the code knows about raises
  :class:`SchemaTooNewError` before anything is written.
"""

from __future__ import annotations

import json
import os
import re
import socket
import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import structlog

logger = structlog.get_logger(__name__)

DEFAULT_BACKUP_KEEP = 5
_BACKUP_TS_FORMAT = "%Y%m%dT%H%M%S%fZ"
_BACKUP_NAME_RE = re.compile(
    r"^(?P<stem>.+?)-(?:pre-v\d+-)?(?P<ts>\d{8}T\d{12}Z)(?P<suffix>\.[a-z]+)$"
)
RUN_LOCK_KEY = "run_lock"


class SchemaTooNewError(RuntimeError):
    """The database was written by a newer version of this tool."""


class RunLockedError(RuntimeError):
    """Another live run holds the lease for this database."""


@dataclass(frozen=True)
class Migration:
    """One additive schema step. ``apply`` runs inside an open transaction."""

    version: int
    name: str
    apply: Callable[[sqlite3.Connection], None]


@dataclass(frozen=True)
class MigrationResult:
    db_label: str
    from_version: int
    to_version: int
    applied: tuple[str, ...] = ()
    backup_path: Path | None = None


@dataclass(frozen=True)
class HealthReport:
    path: Path
    ok: bool
    problems: tuple[str, ...]
    user_version: int | None
    size_bytes: int
    integrity: str | None = None
    foreign_key_violations: int = 0
    wal_checkpoint: tuple[int, int, int] | None = None


def _utc(value: datetime | None) -> datetime:
    now = value or datetime.now(UTC)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(UTC)


def execute_statements(conn: sqlite3.Connection, sql: str) -> None:
    """Run a multi-statement SQL script statement by statement.

    ``Connection.executescript`` may COMMIT an open transaction first, which
    would break the per-migration transaction, so statements are split with
    :func:`sqlite3.complete_statement` and executed one at a time.
    """
    buffer = ""
    for line in sql.splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            statement = buffer.strip()
            buffer = ""
            if statement and statement != ";":
                conn.execute(statement)
    if buffer.strip():
        raise ValueError(f"Incomplete SQL statement: {buffer.strip()[:80]!r}")


def sql_migration(version: int, name: str, sql: str) -> Migration:
    """Build a :class:`Migration` from a static SQL script."""

    def _apply(conn: sqlite3.Connection) -> None:
        execute_statements(conn, sql)

    return Migration(version=version, name=name, apply=_apply)


def get_user_version(conn: sqlite3.Connection) -> int:
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _has_tables(conn: sqlite3.Connection) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1"
    ).fetchone()
    return row is not None


def _main_db_file(conn: sqlite3.Connection) -> Path | None:
    for row in conn.execute("PRAGMA database_list").fetchall():
        if row[1] == "main" and row[2]:
            return Path(row[2])
    return None


def backup_database(conn: sqlite3.Connection, dest_path: Path | str) -> Path:
    """Write a consistent copy of ``conn``'s main database with the backup API.

    The copy is written to ``<dest>.tmp`` and moved into place with
    ``os.replace`` so a crash never leaves a half-written backup.
    """
    dest = Path(dest_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".tmp")
    if tmp.exists():
        tmp.unlink()
    target = sqlite3.connect(str(tmp))
    try:
        conn.backup(target)
    finally:
        target.close()
    os.replace(tmp, dest)
    return dest


def backup_name(
    stem: str,
    now: datetime | None = None,
    *,
    pre_version: int | None = None,
    suffix: str = ".db",
) -> str:
    ts = _utc(now).strftime(_BACKUP_TS_FORMAT)
    marker = f"pre-v{pre_version}-" if pre_version is not None else ""
    return f"{stem}-{marker}{ts}{suffix}"


def list_backups(backup_dir: Path, stem: str, *, suffix: str = ".db") -> list[Path]:
    """Backups for ``stem`` (plain and pre-migration), oldest first by name timestamp.

    ``suffix`` keeps SQLite (``.db``) and DuckDB (``.duckdb``) backups of the same
    store name apart.
    """
    if not backup_dir.is_dir():
        return []
    found: list[tuple[str, str, Path]] = []
    for path in backup_dir.glob(f"{stem}-*{suffix}"):
        match = _BACKUP_NAME_RE.match(path.name)
        if match and match.group("stem") == stem and match.group("suffix") == suffix:
            found.append((match.group("ts"), path.name, path))
    found.sort()
    return [item[2] for item in found]


def prune_backups(
    backup_dir: Path, stem: str, keep: int = DEFAULT_BACKUP_KEEP, *, suffix: str = ".db"
) -> list[Path]:
    """Delete all but the newest ``keep`` backups for ``stem``; returns removed paths."""
    keep = max(0, int(keep))
    backups = list_backups(backup_dir, stem, suffix=suffix)
    doomed = backups[: max(0, len(backups) - keep)]
    for path in doomed:
        path.unlink(missing_ok=True)
    return doomed


def apply_migrations(
    conn: sqlite3.Connection,
    migrations: Sequence[Migration],
    *,
    db_label: str,
    backup_dir: Path | None = None,
    backup_keep: int = DEFAULT_BACKUP_KEEP,
    now: datetime | None = None,
) -> MigrationResult:
    """Bring ``conn`` up to the highest migration version.

    ``conn`` must be in autocommit mode (``isolation_level=None``). When
    ``backup_dir`` is given and the file already holds tables, a backup named
    ``<stem>-pre-v<target>-<UTC ts>.db`` is written before the first change.
    """
    ordered = sorted(migrations, key=lambda m: m.version)
    versions = [m.version for m in ordered]
    if len(set(versions)) != len(versions) or any(v < 1 for v in versions):
        raise ValueError("Migration versions must be unique positive integers")
    target = versions[-1] if versions else 0
    current = get_user_version(conn)
    if current > target:
        raise SchemaTooNewError(
            f"{db_label}: database schema version {current} is newer than the latest "
            f"known version {target}; upgrade scrape-tool before opening it"
        )
    pending = [m for m in ordered if m.version > current]
    if not pending:
        return MigrationResult(db_label=db_label, from_version=current, to_version=current)

    backup_path: Path | None = None
    db_file = _main_db_file(conn)
    if backup_dir is not None and db_file is not None and _has_tables(conn):
        dest = Path(backup_dir) / backup_name(db_file.stem, now, pre_version=target)
        backup_path = backup_database(conn, dest)
        prune_backups(Path(backup_dir), db_file.stem, backup_keep)
        logger.info("db_backup_before_migration", db=db_label, backup=str(backup_path))

    applied: list[str] = []
    for migration in pending:
        conn.execute("BEGIN IMMEDIATE")
        try:
            migration.apply(conn)
            conn.execute(f"PRAGMA user_version = {int(migration.version)}")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
        applied.append(f"{migration.version}:{migration.name}")
        logger.info("db_migration_applied", db=db_label, version=migration.version)
    return MigrationResult(
        db_label=db_label,
        from_version=current,
        to_version=pending[-1].version,
        applied=tuple(applied),
        backup_path=backup_path,
    )


def check_database(path: Path | str, *, expected_version: int | None = None) -> HealthReport:
    """Integrity, foreign-key, WAL-checkpoint, and version checks for one DB file.

    Never creates a missing file. ``wal_checkpoint(TRUNCATE)`` folds the WAL
    into the main file so a copied ``.db`` is self-contained.
    """
    db_path = Path(path)
    problems: list[str] = []
    if not db_path.is_file():
        return HealthReport(
            path=db_path,
            ok=False,
            problems=(f"database file not found: {db_path}",),
            user_version=None,
            size_bytes=0,
        )
    integrity: str | None = None
    fk_violations = 0
    checkpoint: tuple[int, int, int] | None = None
    version: int | None = None
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=rw", uri=True)
        conn.execute("PRAGMA busy_timeout=5000")
        version = get_user_version(conn)
        rows = conn.execute("PRAGMA integrity_check").fetchall()
        messages = [str(row[0]) for row in rows]
        integrity = "ok" if messages == ["ok"] else "; ".join(messages[:20])
        if integrity != "ok":
            problems.append(f"integrity_check failed: {integrity}")
        fk_rows = conn.execute("PRAGMA foreign_key_check").fetchall()
        fk_violations = len(fk_rows)
        if fk_violations:
            tables = sorted({str(row[0]) for row in fk_rows})
            problems.append(
                f"foreign_key_check: {fk_violations} violation(s) in {', '.join(tables)}"
            )
        cp = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        checkpoint = (int(cp[0]), int(cp[1]), int(cp[2]))
        if checkpoint[0] != 0:
            problems.append("wal_checkpoint(TRUNCATE) was blocked by another connection")
        if expected_version is not None and version != expected_version:
            problems.append(f"schema version {version} does not match expected {expected_version}")
    except sqlite3.DatabaseError as exc:
        problems.append(f"sqlite error: {exc}")
    finally:
        if conn is not None:
            conn.close()
    return HealthReport(
        path=db_path,
        ok=not problems,
        problems=tuple(problems),
        user_version=version,
        size_bytes=db_path.stat().st_size,
        integrity=integrity,
        foreign_key_violations=fk_violations,
        wal_checkpoint=checkpoint,
    )


# ------------------------------------------------------------------ run lease
def default_lock_owner() -> str:
    return f"{socket.gethostname()}/{os.getpid()}"


def _read_lease(conn: sqlite3.Connection, key: str) -> dict[str, str] | None:
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    if row is None:
        return None
    try:
        value = json.loads(row[0])
    except (TypeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _lease_expiry(lease: dict[str, str]) -> datetime | None:
    raw = lease.get("expires_at_utc")
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(str(raw))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def lease_is_live(lease: dict[str, str] | None, now: datetime) -> bool:
    """True when ``lease`` exists and has not expired at ``now``."""
    if not lease:
        return False
    expires = _lease_expiry(lease)
    return expires is not None and expires > _utc(now)


def acquire_run_lease(
    conn: sqlite3.Connection,
    run_id: str,
    *,
    now: datetime,
    ttl: timedelta,
    owner: str | None = None,
    db_label: str = "database",
    key: str = RUN_LOCK_KEY,
) -> dict[str, str]:
    """Take the single-run lease stored in ``meta`` (requires a ``meta`` table).

    Raises :class:`RunLockedError` when another run holds a live lease. An
    expired or unreadable lease is taken over with a warning.
    """
    now_utc = _utc(now)
    lease = {
        "run_id": run_id,
        "acquired_at_utc": now_utc.isoformat(timespec="microseconds"),
        "expires_at_utc": (now_utc + ttl).isoformat(timespec="microseconds"),
        "owner": owner or default_lock_owner(),
    }
    conn.execute("BEGIN IMMEDIATE")
    try:
        current = _read_lease(conn, key)
        if current is not None and current.get("run_id") != run_id:
            expires = _lease_expiry(current)
            if expires is not None and expires > now_utc:
                raise RunLockedError(
                    f"{db_label} is locked by run {current.get('run_id')!r} "
                    f"({current.get('owner', 'unknown owner')}) until "
                    f"{expires.isoformat(timespec='seconds')}; another run is in progress. "
                    "Wait for it to finish (or for the lock to expire) and retry."
                )
            logger.warning(
                "run_lock_taken_over",
                db=db_label,
                previous_run_id=current.get("run_id"),
                previous_expires_at_utc=current.get("expires_at_utc"),
                run_id=run_id,
            )
        conn.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(lease, sort_keys=True)),
        )
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")
    return lease


def renew_run_lease(
    conn: sqlite3.Connection,
    run_id: str,
    *,
    now: datetime,
    ttl: timedelta,
    db_label: str = "database",
    key: str = RUN_LOCK_KEY,
) -> datetime:
    """Heartbeat: push the lease expiry to ``now + ttl`` only while ``run_id`` owns it.

    One guarded ``UPDATE`` (cheap enough to call once per page or company). When
    the lease is gone or owned by another run (taken over after expiry, or cleared
    with ``db unlock --force``) raises :class:`RunLockedError` so the caller aborts
    before writing anything else. Returns the new expiry.
    """
    expires = _utc(now) + ttl
    cursor = conn.execute(
        "UPDATE meta SET value = json_set(value, '$.expires_at_utc', ?) "
        "WHERE key = ? AND json_valid(value) AND json_extract(value, '$.run_id') = ?",
        (expires.isoformat(timespec="microseconds"), key, run_id),
    )
    if cursor.rowcount != 1:
        current = _read_lease(conn, key)
        holder = (current or {}).get("run_id")
        raise RunLockedError(
            f"{db_label}: run {run_id!r} lost its run lock "
            f"(now {'held by run ' + repr(holder) if holder else 'released'}); "
            "aborting so two runs never write at once."
        )
    return expires


def release_run_lease(conn: sqlite3.Connection, run_id: str, *, key: str = RUN_LOCK_KEY) -> bool:
    """Delete the lease only if ``run_id`` still owns it; returns True when released."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        current = _read_lease(conn, key)
        released = current is not None and current.get("run_id") == run_id
        if released:
            conn.execute("DELETE FROM meta WHERE key=?", (key,))
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")
    return released


def read_run_lease(conn: sqlite3.Connection, *, key: str = RUN_LOCK_KEY) -> dict[str, str] | None:
    return _read_lease(conn, key)


__all__ = [
    "DEFAULT_BACKUP_KEEP",
    "RUN_LOCK_KEY",
    "HealthReport",
    "Migration",
    "MigrationResult",
    "RunLockedError",
    "SchemaTooNewError",
    "acquire_run_lease",
    "apply_migrations",
    "backup_database",
    "backup_name",
    "check_database",
    "default_lock_owner",
    "execute_statements",
    "get_user_version",
    "lease_is_live",
    "list_backups",
    "prune_backups",
    "read_run_lease",
    "release_run_lease",
    "renew_run_lease",
    "sql_migration",
]
