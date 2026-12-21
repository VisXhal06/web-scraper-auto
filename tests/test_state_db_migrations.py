"""Schema migration runner tests: fresh, legacy v0 upgrade, too-new, rollback, backups."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from scrape_excel_pipeline.storage.sqlite_ops import (
    Migration,
    SchemaTooNewError,
    apply_migrations,
    backup_database,
    get_user_version,
    list_backups,
    prune_backups,
    sql_migration,
)
from scrape_excel_pipeline.storage.state_db import MIGRATIONS, SCHEMA_VERSION, StateDB, url_hash

NOW = datetime(2026, 12, 18, 9, 30, 0, tzinfo=UTC)

# The schema exactly as it shipped before migrations existed (user_version 0).
# Frozen here on purpose: it must never follow later edits to state_db.py.
LEGACY_V0_SCHEMA_SQL = """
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

_TABLES = (
    "meta",
    "runs",
    "url_queue",
    "clean_items",
    "change_history",
    "quarantine_log",
    "dead_letter_queue",
)
T0 = "2026-12-01T00:00:00.000000+00:00"
T1 = "2026-12-01T00:05:00.000000+00:00"


def _build_legacy_v0(path: Path) -> dict[str, list[tuple[object, ...]]]:
    """Create a pre-migration DB (user_version 0) with sample rows in every table."""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(LEGACY_V0_SCHEMA_SQL)
    conn.execute("INSERT INTO meta VALUES ('last_vacuum_at_utc', ?)", (T0,))
    conn.execute(
        "INSERT INTO runs (run_id, template_name, started_at_utc, finished_at_utc, status, "
        "rows_clean) VALUES ('run-1', 'demo', ?, ?, 'success', 1)",
        (T0, T1),
    )
    conn.execute(
        "INSERT INTO url_queue (url_hash, url, adapter_name, status, run_id, created_at_utc, "
        "updated_at_utc, completed_at_utc) VALUES ('h1', 'https://example.com/1', 'demo', "
        "'done', 'run-1', ?, ?, ?)",
        (T0, T1, T1),
    )
    conn.execute(
        "INSERT INTO clean_items (canonical_id, source_url, adapter_name, title, fetched_at_utc, "
        "row_hash, change_status, first_seen_at_utc, last_seen_at_utc, last_run_id, "
        "updated_at_utc) VALUES ('item-1', 'https://example.com/1', 'demo', 'Widget', ?, "
        "'hash', 'NEW', ?, ?, 'run-1', ?)",
        (T0, T0, T0, T0),
    )
    conn.execute(
        "INSERT INTO change_history (canonical_id, run_id, change_type, field_name, new_value, "
        "detected_at_utc) VALUES ('item-1', 'run-1', 'NEW', 'record', 'NEW', ?)",
        (T0,),
    )
    conn.execute(
        "INSERT INTO quarantine_log (run_id, source_url, error_reason, raw_payload, "
        "logged_at_utc) VALUES ('run-1', 'https://example.com/2', 'bad', '{}', ?)",
        (T0,),
    )
    conn.execute(
        "INSERT INTO dead_letter_queue (url_hash, url, http_status, error_message, "
        "failed_at_utc, adapter_name, run_id) VALUES (?, 'https://example.com/9', 404, "
        "'gone', ?, 'demo', 'run-1')",
        (url_hash("https://example.com/9"), T1),
    )
    conn.commit()
    snapshot = {
        table: conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall() for table in _TABLES
    }
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 0
    conn.close()
    return snapshot


def _columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()]


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}


def test_migrations_are_ordered_and_schema_version_is_latest() -> None:
    versions = [m.version for m in MIGRATIONS]
    assert versions == sorted(versions) == list(range(1, len(versions) + 1))
    assert SCHEMA_VERSION == versions[-1] == 3


def test_fresh_db_reaches_latest_version_without_backup(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    with StateDB(db_path) as db:
        assert db.schema_version == SCHEMA_VERSION
        assert db.migration_result is not None
        assert db.migration_result.from_version == 0
        assert db.migration_result.to_version == SCHEMA_VERSION
        assert db.migration_result.backup_path is None
        assert {"failure_count", "first_failed_at_utc"} <= set(
            _columns(db.conn, "dead_letter_queue")
        )
        assert {
            "idx_change_history_canonical",
            "idx_change_history_detected",
            "idx_quarantine_logged",
            "idx_clean_items_active_seen",
        } <= _indexes(db.conn)
        assert str(db.conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
    assert not (tmp_path / "backups").exists()


def test_legacy_v0_db_upgrades_and_keeps_every_row(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    before = _build_legacy_v0(db_path)

    with StateDB(db_path, recover_on_open=False) as db:
        result = db.migration_result
        assert result is not None
        assert (result.from_version, result.to_version) == (0, SCHEMA_VERSION)
        assert len(result.applied) == SCHEMA_VERSION
        for table in _TABLES:
            if table == "dead_letter_queue":
                continue
            rows = [tuple(row) for row in db.conn.execute(f"SELECT * FROM {table} ORDER BY 1")]
            assert rows == before[table], table
        dlq = db.conn.execute(
            "SELECT url_hash, url, http_status, error_message, failed_at_utc, adapter_name, "
            "run_id, failure_count, first_failed_at_utc FROM dead_letter_queue"
        ).fetchall()
        assert [tuple(row) for row in dlq] == [(*before["dead_letter_queue"][0], 1, T1)]
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_reopening_is_a_noop(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    _build_legacy_v0(db_path)
    StateDB(db_path).close()
    backups_after_first = list_backups(tmp_path / "backups", "demo")
    assert len(backups_after_first) == 1

    with StateDB(db_path) as db:
        result = db.migration_result
        assert result is not None
        assert result.from_version == result.to_version == SCHEMA_VERSION
        assert result.applied == ()
        assert result.backup_path is None
    assert list_backups(tmp_path / "backups", "demo") == backups_after_first


def test_too_new_db_raises_and_is_untouched(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    db_path.parent.mkdir(parents=True)
    conn = sqlite3.connect(str(db_path))
    conn.executescript(LEGACY_V0_SCHEMA_SQL)
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    conn.commit()
    conn.close()
    original = db_path.read_bytes()

    with pytest.raises(SchemaTooNewError, match="newer than the latest known version"):
        StateDB(db_path)

    assert db_path.read_bytes() == original
    assert not (tmp_path / "backups").exists()


def test_failing_migration_rolls_back_and_keeps_version(tmp_path: Path) -> None:
    conn = sqlite3.connect(str(tmp_path / "x.db"), isolation_level=None)

    def _boom(c: sqlite3.Connection) -> None:
        c.execute("CREATE TABLE half_done (id INTEGER) STRICT")
        c.execute("ALTER TABLE base ADD COLUMN extra TEXT")
        raise RuntimeError("migration exploded")

    migrations = [
        sql_migration(1, "base", "CREATE TABLE base (id INTEGER PRIMARY KEY) STRICT;"),
        Migration(2, "boom", _boom),
    ]
    with pytest.raises(RuntimeError, match="migration exploded"):
        apply_migrations(conn, migrations, db_label="x")

    assert get_user_version(conn) == 1
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "base" in tables
    assert "half_done" not in tables
    assert _columns(conn, "base") == ["id"]
    assert not conn.in_transaction
    conn.close()


def test_backup_created_before_upgrading_non_empty_db(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    before = _build_legacy_v0(db_path)
    with StateDB(db_path, recover_on_open=False) as db:
        result = db.migration_result
        assert result is not None and result.backup_path is not None
        backup = result.backup_path
    assert backup.parent == tmp_path / "backups"
    assert backup.name.startswith(f"demo-pre-v{SCHEMA_VERSION}-")
    copy = sqlite3.connect(str(backup))
    try:
        assert copy.execute("PRAGMA user_version").fetchone()[0] == 0
        assert copy.execute("SELECT * FROM clean_items").fetchall() == before["clean_items"]
        assert "failure_count" not in _columns(copy, "dead_letter_queue")
    finally:
        copy.close()


def test_backup_dir_is_configurable(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    _build_legacy_v0(db_path)
    custom = tmp_path / "elsewhere"
    with StateDB(db_path, backup_dir=custom) as db:
        assert db.migration_result is not None
        assert db.migration_result.backup_path is not None
        assert db.migration_result.backup_path.parent == custom


def test_prune_backups_keeps_newest_per_stem(tmp_path: Path) -> None:
    backups = tmp_path / "backups"
    src = sqlite3.connect(":memory:")
    src.execute("CREATE TABLE t (x INTEGER)")
    for idx in range(7):
        ts = (NOW + timedelta(minutes=idx)).strftime("%Y%m%dT%H%M%S%fZ")
        backup_database(src, backups / f"demo-{ts}.db")
    backup_database(src, backups / "other-20261218T093000000000Z.db")
    src.close()

    removed = prune_backups(backups, "demo", keep=5)
    assert len(removed) == 2
    remaining = list_backups(backups, "demo")
    assert len(remaining) == 5
    assert (
        remaining[0].name == f"demo-{(NOW + timedelta(minutes=2)).strftime('%Y%m%dT%H%M%S%fZ')}.db"
    )
    assert len(list_backups(backups, "other")) == 1


# ------------------------------------------------------------- D5 dead letters
def test_dead_letter_upsert_counts_failures_and_keeps_first_time(tmp_path: Path) -> None:
    with StateDB(tmp_path / "silver" / "demo.db") as db:
        url = "https://example.com/broken"
        db.add_dead_letter(url, 500, "server error", NOW, adapter_name="demo", run_id="r1")
        db.add_dead_letter(
            url, 404, "gone", NOW + timedelta(days=1), adapter_name="demo", run_id="r2"
        )
        db.add_dead_letter(
            url, 410, "really gone", NOW + timedelta(days=2), adapter_name="demo", run_id="r3"
        )
        rows = db.fetch_dead_letters()
    assert len(rows) == 1
    row = rows[0]
    assert row["failure_count"] == 3
    assert row["first_failed_at_utc"] == NOW
    assert row["failed_at_utc"] == NOW + timedelta(days=2)
    assert (row["http_status"], row["error_message"], row["run_id"]) == (
        410,
        "really gone",
        "r3",
    )


def test_dead_letter_upsert_on_upgraded_legacy_row(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    _build_legacy_v0(db_path)
    with StateDB(db_path) as db:
        later = datetime(2026, 12, 5, tzinfo=UTC)
        db.add_dead_letter("https://example.com/9", 404, "still gone", later)
        row = db.fetch_dead_letters()[0]
    assert row["failure_count"] == 2
    assert row["first_failed_at_utc"] == datetime.fromisoformat(T1)
    assert row["failed_at_utc"] == later
