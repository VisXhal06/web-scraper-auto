"""Retention for tables that grow forever: history, quarantine, delisted items, runs."""

from __future__ import annotations

import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions
from scrape_excel_pipeline.storage.state_db import StateDB

NOW = datetime(2026, 12, 18, 9, 30, 0, tzinfo=UTC)
FIXTURES = Path(__file__).resolve().parent / "fixtures"


def _db(tmp_path: Path) -> StateDB:
    return StateDB(tmp_path / "silver" / "demo.db")


def _item(canonical_id: str, observed: datetime) -> dict[str, Any]:
    return {
        "canonical_id": canonical_id,
        "source_url": f"https://example.com/{canonical_id}",
        "title": f"Item {canonical_id}",
        "fetched_at_utc": observed,
    }


def _run(db: StateDB, run_id: str, finished: datetime, status: str = "success", rows: int = 10):
    db.create_run(run_id, "demo", finished - timedelta(minutes=5))
    db.finish_run(run_id, status, finished, rows_clean=rows)


def _run_ids(db: StateDB) -> set[str]:
    return {row[0] for row in db.conn.execute("SELECT run_id FROM runs")}


def test_prune_change_history_by_detected_time(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        db.upsert_record(
            _item("old", NOW - timedelta(days=200)),
            run_id=None,
            adapter_name="demo",
            observed_at_utc=NOW - timedelta(days=200),
        )
        db.upsert_record(
            _item("new", NOW - timedelta(days=10)),
            run_id=None,
            adapter_name="demo",
            observed_at_utc=NOW - timedelta(days=10),
        )
        assert db.prune_change_history(180, NOW) == 1
        remaining = [row["canonical_id"] for row in db.fetch_change_history()]
        assert remaining == ["new"]
        # Items themselves are untouched; only their history aged out.
        assert {item["canonical_id"] for item in db.fetch_clean_items()} == {"old", "new"}


def test_prune_quarantine_by_logged_time(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _run(db, "r1", NOW - timedelta(days=40))
        db.add_quarantine("r1", None, "old", {}, NOW - timedelta(days=40))
        db.add_quarantine("r1", None, "fresh", {}, NOW - timedelta(days=1))
        assert db.prune_quarantine(30, NOW) == 1
        assert [row["error_reason"] for row in db.fetch_quarantine()] == ["fresh"]


def test_prune_delisted_removes_old_inactive_items_and_their_history(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        old_seen = NOW - timedelta(days=120)
        for cid in ("gone-old", "gone-recent", "active-old"):
            db.upsert_record(
                _item(cid, old_seen), run_id=None, adapter_name="demo", observed_at_utc=old_seen
            )
        db.conn.execute(
            "UPDATE clean_items SET is_active=0, change_status='DELISTED' "
            "WHERE canonical_id IN ('gone-old', 'gone-recent')"
        )
        db.conn.execute(
            "UPDATE clean_items SET last_seen_at_utc=? WHERE canonical_id='gone-recent'",
            ((NOW - timedelta(days=10)).isoformat(),),
        )
        assert db.prune_delisted(90, NOW) == 1
        ids = {item["canonical_id"] for item in db.fetch_clean_items(active_only=False)}
        assert ids == {"gone-recent", "active-old"}
        history_ids = {row["canonical_id"] for row in db.fetch_change_history()}
        assert "gone-old" not in history_ids
        assert history_ids == {"gone-recent", "active-old"}


def test_prune_runs_keeps_baseline_latest_success_and_fk_referenced(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _run(db, "old-fail", NOW - timedelta(days=100), status="failed")
        _run(db, "old-success-a", NOW - timedelta(days=99), rows=5)
        _run(db, "old-success-latest", NOW - timedelta(days=95), rows=7)
        _run(db, "old-gate", NOW - timedelta(days=94), status="aborted_gate")
        _run(db, "old-with-quarantine", NOW - timedelta(days=98), status="failed")
        db.add_quarantine("old-with-quarantine", None, "bad", {}, NOW - timedelta(days=98))
        _run(db, "old-with-queue", NOW - timedelta(days=97), status="failed")
        db.enqueue_url("https://example.com/q", "demo", run_id="old-with-queue")
        db.create_run("old-unfinished", "demo", NOW - timedelta(days=96))

        removed = db.prune_runs(90, NOW)

        assert removed == 3
        assert _run_ids(db) == {
            "old-success-latest",
            "old-with-quarantine",
            "old-with-queue",
            "old-unfinished",
        }
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_prune_runs_never_breaks_recall_baseline(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _run(db, "s-8d", NOW - timedelta(days=8), rows=100)
        _run(db, "s-3d", NOW - timedelta(days=3), rows=40)
        _run(db, "s-2d", NOW - timedelta(days=2), rows=50)
        _run(db, "s-1d", NOW - timedelta(days=1), rows=60)
        _run(db, "f-2d", NOW - timedelta(days=2), status="failed", rows=0)
        before = db.get_run_baseline("demo", now_utc=NOW)
        assert before == 50.0

        # Aggressive retention (1 day) still keeps every success in the 7-day window.
        db.prune_runs(1, NOW)

        assert _run_ids(db) == {"s-3d", "s-2d", "s-1d"}
        assert db.get_run_baseline("demo", now_utc=NOW) == before


def test_prune_runs_keeps_most_recent_success_outside_window(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _run(db, "s-old", NOW - timedelta(days=200), rows=10)
        _run(db, "s-older", NOW - timedelta(days=300), rows=10)
        db.prune_runs(90, NOW)
        assert _run_ids(db) == {"s-old"}


def test_runner_prunes_after_success_only(make_settings: Any, clock: Any, tmp_path: Path) -> None:
    settings: Settings = make_settings()
    db_path = settings.sqlite_dir / "ecommerce.db"
    ancient = clock.now - timedelta(days=400)
    with StateDB(db_path) as db:
        db.create_run("ancient", "ecommerce", ancient)
        db.finish_run("ancient", "failed", ancient)
        db.add_quarantine("ancient", None, "old reject", {}, ancient)
        db.upsert_record(
            _item("delisted-long-ago", ancient),
            run_id=None,
            adapter_name="books",
            observed_at_utc=ancient,
        )
        db.conn.execute("UPDATE clean_items SET is_active=0, change_status='DELISTED'")

    empty = tmp_path / "empty-books"
    shutil.copytree(FIXTURES / "books", empty)
    (empty / "page-1.html").write_text("<html><body></body></html>", encoding="utf-8")
    aborted = PipelineRunner(settings, now_fn=clock).run(
        RunOptions(template="ecommerce", offline_dir=empty, run_id="r-gate")
    )
    assert aborted.status == "aborted_gate"
    with StateDB(db_path) as db:
        assert "ancient" in _run_ids(db)
        assert len(db.fetch_quarantine()) == 1
        assert len(db.fetch_clean_items(active_only=False)) == 1

    clock.advance(minutes=5)
    ok = PipelineRunner(settings, now_fn=clock).run(
        RunOptions(template="ecommerce", offline_dir=FIXTURES / "books", run_id="r-ok")
    )
    assert ok.status == "success"
    with StateDB(db_path) as db:
        assert "ancient" not in _run_ids(db)
        assert db.fetch_quarantine() == []
        ids = {item["canonical_id"] for item in db.fetch_clean_items(active_only=False)}
        assert "delisted-long-ago" not in ids
        history_ids = {row["canonical_id"] for row in db.fetch_change_history()}
        assert "delisted-long-ago" not in history_ids
        assert db.conn.execute("PRAGMA foreign_key_check").fetchall() == []
