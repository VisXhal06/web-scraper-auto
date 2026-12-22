"""Contacts store hardening: migrations, run lock, retention, and `db` maintenance commands."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest
import structlog
import structlog.testing
from typer.testing import CliRunner

from scrape_excel_pipeline.cli import app
from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.contacts.runner import ContactsRunner, ContactsRunOptions
from scrape_excel_pipeline.contacts.storage import (
    SCHEMA_VERSION,
    ContactStore,
    _ContactStoreBase,
)
from scrape_excel_pipeline.contacts.storage_duckdb import (
    SCHEMA_VERSION as DUCKDB_SCHEMA_VERSION,
)
from scrape_excel_pipeline.contacts.storage_duckdb import (
    DuckDBContactStore,
    acquire_lock_file,
    lock_path_for,
    read_lock_file,
)
from scrape_excel_pipeline.core.fetcher import FixtureFetcher, load_fixture_manifest
from scrape_excel_pipeline.storage.sqlite_ops import (
    RunLockedError,
    SchemaTooNewError,
    list_backups,
)
from scrape_excel_pipeline.storage.state_db import StateDB
from tests.test_contacts_duckdb_storage import _company, _contact

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG = REPO_ROOT / "config" / "targets.yaml"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contacts"
CATALOG = FIXTURES / "companies.catalog.txt"
NOW = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
OLD = NOW - timedelta(days=200)
RECENT = NOW - timedelta(days=1)
cli = CliRunner()


def _open(backend: str, path: Path, **kwargs: Any) -> _ContactStoreBase:
    if backend == "duckdb":
        return DuckDBContactStore(path, **kwargs)
    return ContactStore(path, **kwargs)


def _store_path(root: Path, name: str, backend: str) -> Path:
    if backend == "duckdb":
        return root / "duckdb" / f"{name}.duckdb"
    return root / "silver" / f"{name}.db"


def _populate(store: ContactRepository, run_id: str = "r1", at: datetime = NOW) -> None:
    store.create_run(run_id, "contacts", at)
    store.apply_run_results(
        run_id,
        at,
        [_company("alpha.test")],
        [_contact("alpha.test", "info@alpha.test", fetched_at_utc=at)],
    )
    store.add_quarantine(run_id, None, "catalog_skipped: missing_website", {"a": 1}, at)
    store.finish_run(run_id, "success", at + timedelta(minutes=5), contacts_clean=1)


# ------------------------------------------------------------------ migrations
LEGACY_DIR = Path(__file__).resolve().parent / "fixtures" / "contacts_legacy"
_LEGACY_TABLES = ("meta", "runs", "companies", "contacts", "change_history", "quarantine_log")


def _legacy_rows(conn: Any) -> None:
    """One row per table, written with raw SQL against the frozen v0 schema."""
    ts = OLD.isoformat(timespec="microseconds")
    cid = _contact("alpha.test", "info@alpha.test")["canonical_id"]
    statements: list[tuple[str, list[Any]]] = [
        ("INSERT INTO meta (key, value) VALUES ('last_vacuum_at_utc', ?)", [ts]),
        (
            "INSERT INTO runs (run_id, template_name, started_at_utc, finished_at_utc, status, "
            "contacts_clean) VALUES ('legacy-run', 'contacts', ?, ?, 'success', 1)",
            [ts, ts],
        ),
        (
            "INSERT INTO companies (domain, company_name, website_url, source_url, crawl_status, "
            "it_label, row_hash, first_seen_at_utc, last_seen_at_utc, last_run_id, "
            "updated_at_utc) VALUES ('alpha.test', 'Alpha Soft', 'https://alpha.test/', "
            "'https://alpha.test/', 'fetched', 'IT_RELEVANT', 'h', ?, ?, 'legacy-run', ?)",
            [ts, ts, ts],
        ),
        (
            "INSERT INTO contacts (canonical_id, company_domain, company_name, website_url, "
            "source_url, contact_type, contact_value, is_primary, confidence, methods_json, "
            "sources_json, it_label, fetched_at_utc, row_hash, change_status, "
            "first_seen_at_utc, last_seen_at_utc, last_run_id, updated_at_utc) VALUES "
            "(?, 'alpha.test', 'Alpha Soft', 'https://alpha.test/', 'https://alpha.test/c', "
            "'email', 'info@alpha.test', 1, 0.9, '[]', '[]', 'IT_RELEVANT', ?, 'h', 'NEW', "
            "?, ?, 'legacy-run', ?)",
            [cid, ts, ts, ts, ts],
        ),
        (
            "INSERT INTO change_history (canonical_id, company_domain, run_id, change_type, "
            "field_name, old_value, new_value, detected_at_utc) VALUES "
            "('alpha.test', 'alpha.test', 'legacy-run', 'UPDATED', 'it_score', '1', '2', ?)",
            [ts],
        ),
        (
            "INSERT INTO quarantine_log (run_id, error_reason, raw_payload, logged_at_utc) "
            "VALUES ('legacy-run', 'invalid', '{}', ?)",
            [ts],
        ),
    ]
    for sql, params in statements:
        conn.execute(sql, params)


def _snapshot(conn: Any) -> dict[str, list[tuple[Any, ...]]]:
    return {
        table: [
            tuple(row)
            for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
            if not (table == "meta" and row[0] in {"schema_version", "run_lock"})
        ]
        for table in _LEGACY_TABLES
    }


def _build_legacy_sqlite(path: Path) -> dict[str, list[tuple[Any, ...]]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript((LEGACY_DIR / "v0_sqlite.sql").read_text(encoding="utf-8"))
        _legacy_rows(conn)
        conn.commit()
        assert int(conn.execute("PRAGMA user_version").fetchone()[0]) == 0
        return _snapshot(conn)
    finally:
        conn.close()


def _build_legacy_duckdb(path: Path) -> dict[str, list[tuple[Any, ...]]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(path))
    try:
        sql = (LEGACY_DIR / "v0_duckdb.sql").read_text(encoding="utf-8")
        for statement in sql.split(";"):
            if statement.strip():
                conn.execute(statement)
        _legacy_rows(conn)
        return _snapshot(conn)
    finally:
        conn.close()


def test_sqlite_legacy_store_upgrades_with_backup(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "contacts_it.db"
    before = _build_legacy_sqlite(db_path)

    with ContactStore(db_path, backup_dir=tmp_path / "backups") as store:
        result = store.migration_result
        assert result is not None
        assert (result.from_version, result.to_version) == (0, SCHEMA_VERSION)
        assert result.applied[0] == "1:baseline_schema"
        assert result.backup_path is not None and result.backup_path.is_file()
        assert store.schema_version == SCHEMA_VERSION
        assert _snapshot(store.conn) == before
        assert [c["contact_value"] for c in store.fetch_contacts()] == ["info@alpha.test"]
    assert list_backups(tmp_path / "backups", "contacts_it") == [result.backup_path]
    backup = sqlite3.connect(result.backup_path)
    try:
        assert int(backup.execute("PRAGMA user_version").fetchone()[0]) == 0
        assert _snapshot(backup) == before
    finally:
        backup.close()

    # Reopening an up-to-date store is a no-op without another backup.
    with ContactStore(db_path, backup_dir=tmp_path / "backups") as store:
        assert store.migration_result is not None
        assert store.migration_result.applied == ()
    assert len(list_backups(tmp_path / "backups", "contacts_it")) == 1


def test_sqlite_fresh_store_has_no_backup(tmp_path: Path) -> None:
    with ContactStore(tmp_path / "silver" / "contacts.db") as store:
        assert store.schema_version == SCHEMA_VERSION
        assert store.migration_result is not None
        assert store.migration_result.backup_path is None
    assert not (tmp_path / "backups").exists()


def test_sqlite_too_new_store_is_refused_untouched(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "contacts.db"
    with ContactStore(db_path) as store:
        _populate(store)
    raw = sqlite3.connect(db_path)
    raw.execute("PRAGMA user_version = 99")
    raw.close()
    before = db_path.read_bytes()
    with pytest.raises(SchemaTooNewError, match="newer than the latest"):
        ContactStore(db_path)
    assert db_path.read_bytes() == before


def test_duckdb_legacy_store_upgrades_with_backup(tmp_path: Path) -> None:
    db_path = tmp_path / "duckdb" / "contacts.duckdb"
    before = _build_legacy_duckdb(db_path)

    with DuckDBContactStore(db_path, backup_dir=tmp_path / "backups") as store:
        result = store.migration_result
        assert result is not None
        assert (result.from_version, result.to_version) == (0, DUCKDB_SCHEMA_VERSION)
        assert result.applied[0] == "1:baseline_schema"
        assert store.schema_version == DUCKDB_SCHEMA_VERSION
        assert _snapshot(store.conn) == before
        assert [c["contact_value"] for c in store.fetch_contacts()] == ["info@alpha.test"]
        backup = result.backup_path
    assert backup is not None and backup.suffix == ".duckdb"
    assert list_backups(tmp_path / "backups", "contacts", suffix=".duckdb") == [backup]
    assert list_backups(tmp_path / "backups", "contacts") == []
    copy = duckdb.connect(str(backup), read_only=True)
    try:
        assert _snapshot(copy) == before
        assert copy.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone() is None
    finally:
        copy.close()


def test_duckdb_too_new_store_is_refused(tmp_path: Path) -> None:
    db_path = tmp_path / "duckdb" / "contacts.duckdb"
    with DuckDBContactStore(db_path) as store:
        _populate(store)
    raw = duckdb.connect(str(db_path))
    raw.execute("UPDATE meta SET value = '99' WHERE key = 'schema_version'")
    raw.close()
    with pytest.raises(SchemaTooNewError, match="newer than the latest"):
        DuckDBContactStore(db_path)
    raw = duckdb.connect(str(db_path), read_only=True)
    try:
        assert raw.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone() == (
            "99",
        )
    finally:
        raw.close()


# -------------------------------------------------------------------- run lock
@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_store_lock_refuses_second_run_and_releases_by_owner(tmp_path: Path, backend: str) -> None:
    with _open(backend, _store_path(tmp_path, "contacts", backend)) as store:
        lease = store.acquire_run_lock("run-a", now_utc=NOW, ttl_hours=6, owner="host/1")
        assert lease["owner"] == "host/1"
        store.acquire_run_lock("run-a", now_utc=NOW, ttl_hours=6)  # idempotent
        with pytest.raises(RunLockedError, match="run-a"):
            store.acquire_run_lock("run-b", now_utc=NOW + timedelta(hours=1), ttl_hours=6)
        assert store.release_run_lock("run-b") is False
        assert store.release_run_lock("run-a") is True
        assert store.read_run_lock() is None
        # An expired lease is taken over.
        store.acquire_run_lock("run-c", now_utc=NOW, ttl_hours=1)
        store.acquire_run_lock("run-d", now_utc=NOW + timedelta(hours=2), ttl_hours=1)
        assert (store.read_run_lock() or {}).get("run_id") == "run-d"


def _runner_run(settings: Settings, clock: Any, run_id: str, **kwargs: Any) -> Any:
    fetcher = FixtureFetcher(load_fixture_manifest(FIXTURES), now_fn=clock)
    return ContactsRunner(settings, fetcher=fetcher, now_fn=clock).run(
        ContactsRunOptions(catalog_path=CATALOG, formats=["csv"], run_id=run_id, **kwargs)
    )


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_runner_lock_conflict_on_same_niche_store_only(
    make_settings: Any, clock: Any, backend: str
) -> None:
    settings: Settings = make_settings(contacts_backend=backend)
    locked = _store_path(settings.data_dir, "contacts_alpha", backend)
    if backend == "duckdb":
        # Owned by this process: a live in-process run (a lock file from another
        # process is a crash leftover and is taken over; see the takeover tests).
        acquire_lock_file(locked, "live-run", now=clock.now, ttl=timedelta(hours=6))
    else:
        with ContactStore(locked) as holder:
            holder.acquire_run_lock("live-run", now_utc=clock.now, ttl_hours=6, owner="ci/1")

    with pytest.raises(RunLockedError, match="live-run"):
        _runner_run(settings, clock, "second", store_name="contacts_alpha")
    with _open(backend, locked) as store:
        assert store.fetch_run("second") is None  # refused run wrote nothing
        assert (store.read_run_lock() or {}).get("run_id") == "live-run"

    # A different niche store is independent and runs while contacts_alpha is locked.
    summary = _runner_run(settings, clock, "other-niche", store_name="contacts_beta")
    assert summary.status == "success"
    with _open(backend, _store_path(settings.data_dir, "contacts_beta", backend)) as store:
        assert store.read_run_lock() is None  # released in finally
        assert (store.fetch_run("other-niche") or {}).get("status") == "success"


def test_runner_releases_lock_after_failure(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()

    class Boom(FixtureFetcher):
        def fetch(self, *args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("boom")

    runner = ContactsRunner(
        settings, fetcher=Boom(load_fixture_manifest(FIXTURES), now_fn=clock), now_fn=clock
    )
    with pytest.raises(RuntimeError, match="boom"):
        runner.run(ContactsRunOptions(catalog_path=CATALOG, formats=["csv"], run_id="r-fail"))
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        assert store.read_run_lock() is None
        assert (store.fetch_run("r-fail") or {}).get("status") == "failed"


# ------------------------------------------------------------------- retention
def _seed_retention(store: _ContactStoreBase) -> None:
    store.create_run("old-fail", "contacts", OLD)
    store.finish_run("old-fail", "failed", OLD + timedelta(minutes=1))

    store.create_run("old-ref", "contacts", OLD)
    store.apply_run_results(
        "old-ref",
        OLD,
        [_company("alpha.test"), _company("gamma.test")],
        [
            _contact("alpha.test", "info@alpha.test", fetched_at_utc=OLD),
            _contact("gamma.test", "info@gamma.test", fetched_at_utc=OLD),
        ],
    )
    # A field change at OLD writes an UPDATED history row that ages out.
    store.apply_run_results("old-ref", OLD, [_company("alpha.test", it_score=11)], [])
    store.add_quarantine("old-ref", None, "invalid", {"x": 1}, OLD)
    store.add_dead_letter("https://dead.test/", 404, "HTTP 404", OLD, run_id="old-ref")
    store.finish_run("old-ref", "success", OLD + timedelta(minutes=5), contacts_clean=2)

    store.create_run("recent", "contacts", RECENT)
    store.apply_run_results(
        "recent",
        RECENT,
        [_company("alpha.test", it_score=10)],
        [_contact("alpha.test", "info@alpha.test", fetched_at_utc=RECENT)],
    )
    store.add_quarantine("recent", None, "invalid", {"x": 2}, RECENT)
    store.add_dead_letter("https://other.test/", None, "network", RECENT, run_id="recent")
    # gamma was delisted long ago (last seen at OLD) with a recent DELISTED history row.
    gamma_id = _contact("gamma.test", "info@gamma.test")["canonical_id"]
    with store._tx():
        store._exec(
            "UPDATE contacts SET is_active=0, change_status='DELISTED', last_run_id='recent' "
            "WHERE company_domain='gamma.test'"
        )
        store._exec(
            "UPDATE companies SET is_active=0, last_run_id='recent' WHERE domain='gamma.test'"
        )
    for canonical_id in (gamma_id, "gamma.test"):
        store._exec(
            "INSERT INTO change_history (canonical_id, company_domain, run_id, change_type, "
            "field_name, old_value, new_value, detected_at_utc) "
            "VALUES (?, 'gamma.test', 'recent', 'DELISTED', 'record', 'active', 'DELISTED', ?)",
            (canonical_id, RECENT.isoformat(timespec="microseconds")),
        )
    store.finish_run("recent", "success", RECENT + timedelta(minutes=5), contacts_clean=1)


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_retention_prunes_like_state_db(tmp_path: Path, backend: str) -> None:
    with _open(backend, _store_path(tmp_path, "contacts_it", backend)) as store:
        _seed_retention(store)
        counts = store.apply_retention(
            now_utc=NOW,
            dead_letter_days=30,
            change_history_days=180,
            quarantine_days=30,
            delisted_days=90,
            runs_days=90,
        )
        assert counts["dead_letters"] == 1
        assert counts["quarantine"] == 1
        assert counts["change_history"] >= 1
        assert counts["delisted_contacts"] == 1
        assert counts["delisted_companies"] == 1
        assert counts["runs"] == 2
        assert counts["vacuumed"] == 1

        assert [c["company_domain"] for c in store.fetch_contacts(active_only=False)] == [
            "alpha.test"
        ]
        assert [c["domain"] for c in store.fetch_companies(active_only=False)] == ["alpha.test"]
        history = store.fetch_change_history()
        assert history and all(row["company_domain"] == "alpha.test" for row in history)
        assert store.fetch_run("recent") is not None
        assert store.fetch_run("old-ref") is None and store.fetch_run("old-fail") is None
        assert [row["url"] for row in store.fetch_dead_letters()] == ["https://other.test/"]
        assert len(store.fetch_quarantine()) == 1

        again = store.apply_retention(
            now_utc=NOW,
            dead_letter_days=30,
            change_history_days=180,
            quarantine_days=30,
            delisted_days=90,
            runs_days=90,
        )
        assert sum(again.values()) == 0  # idempotent; vacuum not due again


def test_runner_applies_retention_after_success(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    db_path = settings.sqlite_dir / "contacts.db"
    with ContactStore(db_path) as store:
        store.create_run("ancient", "contacts", clock.now - timedelta(days=400))
        store.finish_run("ancient", "failed", clock.now - timedelta(days=400))
        store.add_dead_letter(
            "https://dead.test/", 404, "HTTP 404", clock.now - timedelta(days=400)
        )
    assert _runner_run(settings, clock, "fresh").status == "success"
    with ContactStore(db_path) as store:
        assert store.fetch_run("ancient") is None
        assert all(row["url"] != "https://dead.test/" for row in store.fetch_dead_letters())


# ------------------------------------------------------------------------- CLI
@pytest.fixture
def data_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    for key in (
        "SQLITE_DIR",
        "BRONZE_DIR",
        "GOLD_DIR",
        "TEMPLATES_DIR",
        "BACKUP_DIR",
        "DUCKDB_DIR",
        "CONTACTS_BACKEND",
    ):
        monkeypatch.delenv(key, raising=False)
    data = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data))
    monkeypatch.setenv("CONFIG_PATH", str(CONFIG))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    return data


def _seed_store(data_dir: Path, name: str, backend: str) -> Path:
    path = _store_path(data_dir, name, backend)
    with _open(backend, path) as store:
        _populate(store)
        # Contacts history records UPDATED/DELISTED changes (not NEW inserts).
        store.apply_run_results("r1", NOW, [_company("alpha.test", it_score=10)], [])
    return path


def _invoke(*args: str) -> Any:
    return cli.invoke(app, ["db", *args])


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_db_commands_with_store(data_dir: Path, backend: str) -> None:
    name = "contacts_it-firms"
    _seed_store(data_dir, name, backend)
    version = DUCKDB_SCHEMA_VERSION if backend == "duckdb" else SCHEMA_VERSION

    result = _invoke("check", "--store", name)
    assert result.exit_code == 0, result.output
    assert "database check OK" in result.output
    assert f"schema_version={version}" in result.output

    result = _invoke("stats", "--store", name)
    assert result.exit_code == 0, result.output
    assert "contacts: active=1 delisted=0" in result.output
    assert "companies: active=1 delisted=0" in result.output
    assert "run_lock: none" in result.output
    assert "r1" in result.output

    result = _invoke("history", "--store", name, "--id", "alpha.test")
    assert result.exit_code == 0, result.output
    assert "UPDATED" in result.output and "it_score: '9' -> '10'" in result.output
    assert "(run r1)" in result.output

    result = _invoke("backup", "--store", name, "--keep", "2")
    assert result.exit_code == 0, result.output
    suffix = ".duckdb" if backend == "duckdb" else ".db"
    assert len(list_backups(data_dir / "backups", name, suffix=suffix)) == 1

    result = _invoke("migrate", "--store", name)
    assert result.exit_code == 0, result.output
    assert f"already at version {version}" in result.output


def test_db_migrate_store_upgrades_legacy_sqlite(data_dir: Path) -> None:
    _build_legacy_sqlite(data_dir / "silver" / "contacts.db")
    result = _invoke("migrate", "--store", "contacts")
    assert result.exit_code == 0, result.output
    assert f"migrated schema v0 -> v{SCHEMA_VERSION}" in result.output
    assert "pre-migration backup:" in result.output


def test_db_check_store_too_new_fails(data_dir: Path) -> None:
    path = _seed_store(data_dir, "contacts", "sqlite")
    raw = sqlite3.connect(path)
    raw.execute("PRAGMA user_version = 99")
    raw.close()
    result = _invoke("check", "--store", "contacts")
    assert result.exit_code == 1
    assert "does not match expected" in result.output
    result = _invoke("migrate", "--store", "contacts")
    assert result.exit_code == 1
    assert "newer than the latest" in result.output


@pytest.mark.parametrize(
    "bad",
    [
        "../contacts",
        "contacts/../ecommerce",
        "..\\contacts",
        "contacts_../x",
        "ecommerce",
        "Contacts",
    ],
)
def test_db_store_name_rejected(data_dir: Path, bad: str) -> None:
    _seed_store(data_dir, "contacts", "sqlite")
    result = _invoke("check", "--store", bad)
    assert result.exit_code == 1
    assert "invalid store name" in result.output


def test_db_store_target_errors(data_dir: Path) -> None:
    result = _invoke("check", "--store", "contacts_missing")
    assert result.exit_code == 1 and "no database for store" in result.output
    result = _invoke("check")
    assert result.exit_code == 1 and "exactly one of" in result.output
    result = _invoke("check", "-t", "ecommerce", "--store", "contacts")
    assert result.exit_code == 1 and "exactly one of" in result.output
    _seed_store(data_dir, "contacts", "sqlite")
    _seed_store(data_dir, "contacts", "duckdb")
    result = _invoke("check", "--store", "contacts")
    assert result.exit_code == 1 and "pass --backend" in result.output
    result = _invoke("check", "--store", "contacts", "--backend", "duckdb")
    assert result.exit_code == 0, result.output


def test_db_list_shows_every_kind(data_dir: Path) -> None:
    with StateDB(data_dir / "silver" / "ecommerce.db") as db:
        db.create_run("t1", "ecommerce", NOW)
    _seed_store(data_dir, "contacts", "sqlite")
    _seed_store(data_dir, "contacts_it", "duckdb")
    result = _invoke("list")
    assert result.exit_code == 0, result.output
    lines = {line.split()[2]: line.split() for line in result.output.splitlines()[1:]}
    assert lines["ecommerce"][:2] == ["template", "sqlite"]
    assert lines["contacts"][:2] == ["contacts", "sqlite"]
    assert lines["contacts_it"][:2] == ["niche", "duckdb"]
    assert lines["contacts"][5] == str(SCHEMA_VERSION)
    assert lines["contacts_it"][5] == str(DUCKDB_SCHEMA_VERSION)
    assert lines["contacts"][6].startswith(NOW.date().isoformat())
    assert lines["ecommerce"][6].startswith(NOW.date().isoformat())


def test_db_list_empty(data_dir: Path) -> None:
    result = _invoke("list")
    assert result.exit_code == 0
    assert "No Silver databases" in result.output


# ---------------------------------------------------------------------- unlock
def _seed_lease(data_dir: Path, kind: str, *, live: bool) -> list[str]:
    """Seed a live or expired lease; returns the CLI target args."""
    acquired = datetime.now(UTC) - (timedelta(0) if live else timedelta(hours=10))
    if kind == "template":
        with StateDB(data_dir / "silver" / "ecommerce.db") as db:
            db.acquire_run_lock("held-run", now_utc=acquired, ttl_hours=6, owner="ci/42")
        return ["-t", "ecommerce"]
    if kind == "duckdb":
        path = _seed_store(data_dir, "contacts_it", "duckdb")
        acquire_lock_file(path, "held-run", now=acquired, ttl=timedelta(hours=6), owner="ci/42")
        return ["--store", "contacts_it"]
    path = _seed_store(data_dir, "contacts_it", "sqlite")
    with ContactStore(path) as store:
        store.acquire_run_lock("held-run", now_utc=acquired, ttl_hours=6, owner="ci/42")
    return ["--store", "contacts_it"]


def _lease_after(data_dir: Path, kind: str) -> dict[str, str] | None:
    if kind == "template":
        with StateDB(data_dir / "silver" / "ecommerce.db", recover_on_open=False) as db:
            row = db.conn.execute("SELECT value FROM meta WHERE key='run_lock'").fetchone()
        return json.loads(row[0]) if row else None
    if kind == "duckdb":
        return read_lock_file(data_dir / "duckdb" / "contacts_it.duckdb")
    with ContactStore(data_dir / "silver" / "contacts_it.db") as store:
        return store.read_run_lock()


@pytest.mark.parametrize("kind", ["template", "sqlite", "duckdb"])
def test_unlock_refuses_live_lease_without_force(data_dir: Path, kind: str) -> None:
    target = _seed_lease(data_dir, kind, live=True)
    result = _invoke("unlock", *target)
    assert result.exit_code == 1
    assert "run=held-run" in result.output and "owner=ci/42" in result.output
    assert "LIVE" in result.output and "refusing" in result.output
    assert (_lease_after(data_dir, kind) or {}).get("run_id") == "held-run"


@pytest.mark.parametrize("kind", ["template", "sqlite", "duckdb"])
def test_unlock_force_clears_live_lease(data_dir: Path, kind: str) -> None:
    target = _seed_lease(data_dir, kind, live=True)
    result = _invoke("unlock", *target, "--force")
    assert result.exit_code == 0, result.output
    assert "forcibly cleared a LIVE run lock" in result.output
    assert _lease_after(data_dir, kind) is None


@pytest.mark.parametrize("kind", ["template", "sqlite", "duckdb"])
def test_unlock_clears_expired_lease(data_dir: Path, kind: str) -> None:
    target = _seed_lease(data_dir, kind, live=False)
    result = _invoke("unlock", *target)
    assert result.exit_code == 0, result.output
    assert "expired" in result.output and "cleared expired run lock" in result.output
    assert _lease_after(data_dir, kind) is None
    if kind == "duckdb":
        assert not lock_path_for(data_dir / "duckdb" / "contacts_it.duckdb").exists()


def test_unlock_without_lease(data_dir: Path) -> None:
    _seed_store(data_dir, "contacts", "sqlite")
    result = _invoke("unlock", "--store", "contacts")
    assert result.exit_code == 0
    assert "no run lock held" in result.output


# ----------------------------------------------------------------------- prune
def test_prune_covers_contacts_stores_and_skips_locked(data_dir: Path) -> None:
    for name, backend in (("contacts", "sqlite"), ("contacts_it", "duckdb")):
        with _open(backend, _store_path(data_dir, name, backend)) as store:
            store.create_run("ancient", "contacts", datetime.now(UTC) - timedelta(days=400))
            store.finish_run("ancient", "failed", datetime.now(UTC) - timedelta(days=400))
    locked = _seed_store(data_dir, "contacts_busy", "sqlite")
    with ContactStore(locked) as store:
        store.acquire_run_lock("held", now_utc=datetime.now(UTC), ttl_hours=6)

    result = cli.invoke(app, ["prune"])
    assert result.exit_code == 0, result.output
    assert "contacts [sqlite]: dlq=0" in result.output and "runs=1" in result.output
    assert "contacts_it [duckdb]:" in result.output
    assert "contacts_busy [sqlite]: skipped" in result.output
    for name, backend in (("contacts", "sqlite"), ("contacts_it", "duckdb")):
        with _open(backend, _store_path(data_dir, name, backend)) as store:
            assert store.fetch_run("ancient") is None


def test_contacts_cli_exits_1_when_store_locked(data_dir: Path) -> None:
    with ContactStore(data_dir / "silver" / "contacts.db") as store:
        store.acquire_run_lock("held", now_utc=datetime.now(UTC), ttl_hours=6, owner="ci/9")
    result = cli.invoke(
        app,
        ["contacts", "--catalog", str(CATALOG), "--offline-fixtures", str(FIXTURES)],
    )
    assert result.exit_code == 1
    assert "locked by run 'held'" in result.output


# ---------------------------------------------------- lease heartbeat / takeover
@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_store_renew_lock_extends_expiry_and_detects_loss(tmp_path: Path, backend: str) -> None:
    with _open(backend, _store_path(tmp_path, "contacts", backend)) as store:
        store.acquire_run_lock("run-a", now_utc=NOW, ttl_hours=1)
        later = NOW + timedelta(minutes=50)
        expires = store.renew_run_lock("run-a", now_utc=later, ttl_hours=1)
        assert expires == later + timedelta(hours=1)
        lease = store.read_run_lock() or {}
        assert lease["run_id"] == "run-a"
        assert lease["expires_at_utc"] == expires.isoformat(timespec="microseconds")
        with pytest.raises(RunLockedError, match="lost its run lock"):
            store.renew_run_lock("run-b", now_utc=later, ttl_hours=1)
        assert store.release_run_lock("run-a") is True
        with pytest.raises(RunLockedError, match="released"):
            store.renew_run_lock("run-a", now_utc=later, ttl_hours=1)


def test_duckdb_store_takes_over_lock_file_left_by_crashed_process(tmp_path: Path) -> None:
    path = _store_path(tmp_path, "contacts", "duckdb")
    live_now = datetime.now(UTC)
    acquire_lock_file(
        path, "crashed-run", now=live_now, ttl=timedelta(hours=6), owner="otherhost/4242"
    )
    with structlog.testing.capture_logs() as logs, DuckDBContactStore(path) as store:
        store.acquire_run_lock("new-run", now_utc=live_now, ttl_hours=6)
        assert (store.read_run_lock() or {}).get("run_id") == "new-run"
        assert store.release_run_lock("new-run") is True
    events = [entry for entry in logs if entry["event"] == "run_lock_stale_file_taken_over"]
    assert len(events) == 1
    assert events[0]["previous_run_id"] == "crashed-run"
    assert events[0]["log_level"] == "warning"


def test_duckdb_store_refuses_live_lock_file_of_this_process(tmp_path: Path) -> None:
    path = _store_path(tmp_path, "contacts", "duckdb")
    with DuckDBContactStore(path) as holder:
        holder.acquire_run_lock("in-process-run", now_utc=NOW, ttl_hours=6)
        # A second read-write connection inside one process succeeds, so the
        # lease (owned by this process) must still be honoured.
        with (
            DuckDBContactStore(path) as second,
            pytest.raises(RunLockedError, match="in-process-run"),
        ):
            second.acquire_run_lock("other", now_utc=NOW, ttl_hours=6)
        assert (holder.read_run_lock() or {}).get("run_id") == "in-process-run"


def test_runner_takes_over_stale_duckdb_lock_file(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings(contacts_backend="duckdb")
    path = _store_path(settings.data_dir, "contacts", "duckdb")
    acquire_lock_file(path, "crashed", now=clock.now, ttl=timedelta(hours=6), owner="ci/99")
    summary = _runner_run(settings, clock, "after-crash")
    assert summary.status == "success"
    assert read_lock_file(path) is None


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_contacts_runner_aborts_when_lease_is_lost(
    make_settings: Any, clock: Any, backend: str
) -> None:
    settings: Settings = make_settings(contacts_backend=backend)
    path = _store_path(settings.data_dir, "contacts", backend)

    class Stealing(FixtureFetcher):
        def fetch(self, url: str) -> Any:
            stolen = {
                "run_id": "thief",
                "owner": "ci/7",
                "acquired_at_utc": clock.now.isoformat(),
                "expires_at_utc": (clock.now + timedelta(hours=6)).isoformat(),
            }
            if backend == "duckdb":
                lock_path_for(path).write_text(json.dumps(stolen), encoding="utf-8")
            else:
                conn = sqlite3.connect(str(path), isolation_level=None)
                try:
                    conn.execute(
                        "UPDATE meta SET value=? WHERE key='run_lock'", (json.dumps(stolen),)
                    )
                finally:
                    conn.close()
            return super().fetch(url)

    runner = ContactsRunner(
        settings, fetcher=Stealing(load_fixture_manifest(FIXTURES), now_fn=clock), now_fn=clock
    )
    with pytest.raises(RunLockedError, match="lost its run lock"):
        runner.run(ContactsRunOptions(catalog_path=CATALOG, formats=["csv"], run_id="victim"))
    with _open(backend, path) as store:
        assert (store.read_run_lock() or {}).get("run_id") == "thief"  # not released
        assert (store.fetch_run("victim") or {}).get("status") == "failed"
        assert store.fetch_contacts(active_only=False) == []  # no Silver writes


def test_prune_holds_store_lease_during_retention(
    data_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from scrape_excel_pipeline import cli as cli_module

    _seed_store(data_dir, "contacts", "sqlite")
    seen: list[dict[str, str] | None] = []
    original = cli_module.apply_store_retention

    def spy(store: Any, settings: Any, now: datetime) -> dict[str, Any]:
        seen.append(store.read_run_lock())
        # A run starting mid-prune is refused instead of colliding with VACUUM.
        with (
            ContactStore(data_dir / "silver" / "contacts.db") as other,
            pytest.raises(RunLockedError),
        ):
            other.acquire_run_lock("racing-run", now_utc=now, ttl_hours=6)
        return original(store, settings, now)

    monkeypatch.setattr(cli_module, "apply_store_retention", spy)
    result = cli.invoke(app, ["prune"])
    assert result.exit_code == 0, result.output
    assert len(seen) == 1 and (seen[0] or {}).get("run_id", "").startswith("prune-")
    with ContactStore(data_dir / "silver" / "contacts.db") as store:
        assert store.read_run_lock() is None  # released after prune


def test_contacts_store_targets_skip_template_named_like_a_store(
    data_dir: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    templates = tmp_path / "templates"
    (templates / "contacts_x").mkdir(parents=True)
    (templates / "contacts_x" / "template.yaml").write_text("name: contacts_x\n", "utf-8")
    monkeypatch.setenv("TEMPLATES_DIR", str(templates))
    template_db = data_dir / "silver" / "contacts_x.db"
    with StateDB(template_db):
        pass
    _seed_store(data_dir, "contacts_y", "sqlite")

    result = cli.invoke(app, ["prune"])
    assert result.exit_code == 0, result.output
    assert "contacts_x: bronze=" in result.output  # pruned as a template
    assert "contacts_x [sqlite]" not in result.output  # never opened as a contacts store
    assert "contacts_y [sqlite]:" in result.output
    conn = sqlite3.connect(str(template_db))
    try:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master")}
    finally:
        conn.close()
    assert "clean_items" in tables and "contacts" not in tables
