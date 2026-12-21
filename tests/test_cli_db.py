"""`scrape-tool db` operator commands: check, stats, history, backup, migrate."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from typer.testing import CliRunner

from scrape_excel_pipeline.cli import app
from scrape_excel_pipeline.storage.sqlite_ops import list_backups
from scrape_excel_pipeline.storage.state_db import SCHEMA_VERSION, StateDB
from tests.test_state_db_migrations import _build_legacy_v0

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG = REPO_ROOT / "config" / "targets.yaml"
NOW = datetime(2026, 12, 18, 9, 30, 0, tzinfo=UTC)
runner = CliRunner()


@pytest.fixture(autouse=True)
def data_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    for key in ("SQLITE_DIR", "BRONZE_DIR", "GOLD_DIR", "TEMPLATES_DIR", "BACKUP_DIR"):
        monkeypatch.delenv(key, raising=False)
    data = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data))
    monkeypatch.setenv("CONFIG_PATH", str(CONFIG))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    return data


def _seed(data_dir: Path, items: int = 3, title_pad: int = 0) -> Path:
    db_path = data_dir / "silver" / "ecommerce.db"
    with StateDB(db_path) as db:
        db.create_run("run-1", "ecommerce", NOW)
        for idx in range(items):
            db.upsert_record(
                {
                    "canonical_id": f"item-{idx}",
                    "source_url": f"https://example.com/{idx}",
                    "title": f"Item {idx} " + "x" * title_pad,
                    "price_amount": "10.00",
                    "fetched_at_utc": NOW,
                },
                run_id="run-1",
                adapter_name="books",
                observed_at_utc=NOW,
            )
        db.upsert_record(
            {
                "canonical_id": "item-0",
                "source_url": "https://example.com/0",
                "title": "Item 0 " + "x" * title_pad,
                "price_amount": "12.50",
                "fetched_at_utc": NOW + timedelta(days=1),
            },
            run_id="run-1",
            adapter_name="books",
            observed_at_utc=NOW + timedelta(days=1),
        )
        db.conn.execute("UPDATE clean_items SET is_active=0 WHERE canonical_id='item-2'")
        db.finish_run("run-1", "success", NOW + timedelta(minutes=5), rows_clean=items)
    return db_path


def test_db_check_ok(data_dir: Path) -> None:
    _seed(data_dir)
    result = runner.invoke(app, ["db", "check", "--template", "ecommerce"])
    assert result.exit_code == 0, result.output
    assert "database check OK" in result.output
    assert f"schema_version={SCHEMA_VERSION}" in result.output
    assert "integrity=ok" in result.output


def test_db_check_corrupted_file_exits_1(data_dir: Path) -> None:
    db_path = _seed(data_dir, items=400, title_pad=200)
    for suffix in ("-wal", "-shm"):
        assert not db_path.with_name(db_path.name + suffix).exists()
    conn = sqlite3.connect(str(db_path))
    page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
    page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
    conn.close()
    assert page_count > 10
    data = bytearray(db_path.read_bytes())
    middle = page_count // 2
    start = middle * page_size
    data[start : start + page_size] = b"\xa5" * page_size
    db_path.write_bytes(bytes(data))

    result = runner.invoke(app, ["db", "check", "--template", "ecommerce"])
    assert result.exit_code == 1, result.output
    assert "PROBLEM:" in result.output
    assert "database check FAILED" in result.output


def test_db_check_missing_db_and_unknown_template(data_dir: Path) -> None:
    missing = runner.invoke(app, ["db", "check", "--template", "ecommerce"])
    assert missing.exit_code == 1
    assert "no database for template" in missing.output
    assert not (data_dir / "silver" / "ecommerce.db").exists()

    for bad in ("../ecommerce", "contacts", "nope"):
        result = runner.invoke(app, ["db", "check", "--template", bad])
        assert result.exit_code == 1
        assert "unknown template" in result.output


def test_db_check_reports_schema_version_mismatch(data_dir: Path) -> None:
    db_path = _seed(data_dir)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA user_version = 1")
    conn.commit()
    conn.close()
    result = runner.invoke(app, ["db", "check", "--template", "ecommerce"])
    assert result.exit_code == 1
    assert f"does not match expected {SCHEMA_VERSION}" in result.output


def test_db_stats_is_read_only_and_reports_counts(data_dir: Path) -> None:
    db_path = _seed(data_dir)
    before = db_path.read_bytes()
    result = runner.invoke(app, ["db", "stats", "--template", "ecommerce"])
    assert result.exit_code == 0, result.output
    assert f"Schema version: {SCHEMA_VERSION}" in result.output
    assert "clean_items: active=2 delisted=1" in result.output
    assert "change_history" in result.output
    assert "run_lock: none" in result.output
    assert "run-1" in result.output and "success" in result.output
    assert db_path.read_bytes() == before


def test_db_history_lists_changes_in_time_order(data_dir: Path) -> None:
    db_path = _seed(data_dir)
    before = db_path.read_bytes()
    result = runner.invoke(app, ["db", "history", "--template", "ecommerce", "--id", "item-0"])
    assert result.exit_code == 0, result.output
    lines = [line for line in result.output.splitlines() if "  NEW" in line or "UPDATED" in line]
    assert len(lines) == 2
    assert "NEW" in lines[0]
    assert "price_amount: '10.00' -> '12.50'" in lines[1]
    assert db_path.read_bytes() == before

    none = runner.invoke(app, ["db", "history", "--template", "ecommerce", "--id", "missing"])
    assert none.exit_code == 0
    assert "No change history" in none.output


def test_db_backup_writes_copy_and_prunes(data_dir: Path) -> None:
    _seed(data_dir)
    backups = data_dir / "backups"
    for _ in range(3):
        result = runner.invoke(app, ["db", "backup", "--template", "ecommerce", "--keep", "2"])
        assert result.exit_code == 0, result.output
        assert "Backup written:" in result.output
    kept = list_backups(backups, "ecommerce")
    assert len(kept) == 2
    copy = sqlite3.connect(str(kept[-1]))
    try:
        assert copy.execute("SELECT COUNT(*) FROM clean_items").fetchone()[0] == 3
        assert copy.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        copy.close()


def test_db_migrate_upgrades_legacy_and_is_idempotent(data_dir: Path) -> None:
    db_path = data_dir / "silver" / "ecommerce.db"
    _build_legacy_v0(db_path)
    result = runner.invoke(app, ["db", "migrate", "--template", "ecommerce"])
    assert result.exit_code == 0, result.output
    assert f"migrated schema v0 -> v{SCHEMA_VERSION}" in result.output
    assert "pre-migration backup:" in result.output
    assert len(list_backups(data_dir / "backups", "ecommerce")) == 1

    again = runner.invoke(app, ["db", "migrate", "--template", "ecommerce"])
    assert again.exit_code == 0
    assert "nothing to do" in again.output


def test_db_migrate_refuses_too_new(data_dir: Path) -> None:
    db_path = _seed(data_dir)
    conn = sqlite3.connect(str(db_path))
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 5}")
    conn.commit()
    conn.close()
    result = runner.invoke(app, ["db", "migrate", "--template", "ecommerce"])
    assert result.exit_code == 1
    assert "newer than the latest known version" in result.output
