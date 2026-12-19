"""SQLite Silver store tests: schema, UPSERT lifecycle, queue, delist, pruning."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from scrape_excel_pipeline.storage.state_db import StateDB

NOW = datetime(2026, 12, 18, 9, 30, 0, tzinfo=UTC)


def _db(tmp_path: Path) -> StateDB:
    return StateDB(tmp_path / "silver" / "demo.db")


def _record(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "canonical_id": "item-001",
        "source_url": "https://example.com/item-1",
        "adapter_name": "demo",
        "sku": "SKU-1",
        "title": "Widget",
        "price_amount": Decimal("12.00"),
        "price_currency": "INR",
        "posted_at_utc": datetime(2026, 12, 1, tzinfo=UTC),
        "fetched_at_utc": NOW,
        "price_raw": "\u20b912.00",
        "posted_raw": "2026-12-01",
        "category": "Tools",
        "rating": "4.5",
    }
    base.update(overrides)
    return base


def _seed_run(db: StateDB, run_id: str = "run-1", started: datetime = NOW) -> None:
    db.create_run(run_id, "demo", started)


def test_wal_strict_and_schema_tables(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        mode = db.conn.execute("PRAGMA journal_mode").fetchone()[0]
        assert str(mode).lower() == "wal"
        assert db.conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert db.conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        tables = {
            row[0]
            for row in db.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "runs",
            "url_queue",
            "clean_items",
            "change_history",
            "quarantine_log",
            "dead_letter_queue",
            "meta",
        } <= tables
        strict = {
            row[0]
            for row in db.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND sql LIKE '%STRICT%'"
            ).fetchall()
        }
        assert {"runs", "url_queue", "clean_items", "change_history"} <= strict

    # Re-opening an existing database is idempotent.
    reopened = _db(tmp_path)
    assert reopened.conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    reopened.close()


def test_upsert_new_unchanged_updated_and_history(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _seed_run(db)
        assert (
            db.upsert_record(_record(), run_id="run-1", adapter_name="demo", observed_at_utc=NOW)
            == "NEW"
        )
        items = db.fetch_clean_items()
        assert len(items) == 1
        item = items[0]
        # Prices are stored as Decimal text in SQLite and parsed back to Decimal.
        raw_price = db.conn.execute(
            "SELECT price_amount FROM clean_items WHERE canonical_id='item-001'"
        ).fetchone()[0]
        assert raw_price == "12.00"
        assert item["price_amount"] == Decimal("12.00")
        assert item["extra_attributes"] == {"category": "Tools", "rating": "4.5"}
        assert item["is_active"] is True
        assert item["first_seen_at_utc"] == NOW
        history = db.fetch_change_history("run-1")
        assert history == [
            {
                "canonical_id": "item-001",
                "title": "Widget",
                "change_type": "NEW",
                "field_name": "record",
                "old_value": None,
                "new_value": "NEW",
                "detected_at_utc": NOW,
            }
        ]

        later = NOW + timedelta(days=1)
        # Identical content, later clock/fetched_at -> UNCHANGED (fetched_at not hashed).
        unchanged = _record(fetched_at_utc=later, price_raw="\u20b912.00")
        assert (
            db.upsert_record(unchanged, run_id="run-1", adapter_name="demo", observed_at_utc=later)
            == "UNCHANGED"
        )
        assert db.fetch_change_history("run-1") == history  # no new history rows
        item = db.fetch_clean_items()[0]
        assert item["change_status"] == "UNCHANGED"
        assert item["first_seen_at_utc"] == NOW
        assert item["last_seen_at_utc"] == later

        # Changed price + extra -> UPDATED with field-level diffs.
        changed = _record(
            fetched_at_utc=later,
            price_amount=Decimal("10.50"),
            price_raw="\u20b910.50",
            rating="4.0",
        )
        assert (
            db.upsert_record(changed, run_id="run-1", adapter_name="demo", observed_at_utc=later)
            == "UPDATED"
        )
        assert db.fetch_clean_items()[0]["price_amount"] == Decimal("10.50")
        diffs = {
            (row["field_name"], row["old_value"], row["new_value"])
            for row in db.fetch_change_history("run-1")
            if row["change_type"] == "UPDATED"
        }
        assert ("price_amount", "12.00", "10.50") in diffs
        assert ("price_raw", "\u20b912.00", "\u20b910.50") in diffs
        assert ("extra.rating", "4.5", "4.0") in diffs
        assert all(name != "fetched_at_utc" for name, _, _ in diffs)
        assert len(db.fetch_change_history("run-1")) == 1 + 3


def test_upsert_ignores_volatile_fields_for_hash(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _seed_run(db)
        db.upsert_record(_record(), run_id="run-1", adapter_name="demo", observed_at_utc=NOW)
        # Change only observation time and posted date representation? fetched_at only.
        assert (
            db.upsert_record(
                _record(fetched_at_utc=NOW + timedelta(hours=2)),
                run_id="run-1",
                adapter_name="demo",
                observed_at_utc=NOW + timedelta(hours=2),
            )
            == "UNCHANGED"
        )


def test_upsert_validates_fields(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        with pytest.raises(ValueError, match="canonical_id"):
            db.upsert_record(
                _record(canonical_id=""), run_id=None, adapter_name="demo", observed_at_utc=NOW
            )
        with pytest.raises(ValueError, match="source_url"):
            db.upsert_record(
                _record(source_url=""), run_id=None, adapter_name="demo", observed_at_utc=NOW
            )
        with pytest.raises(ValueError, match="fetched_at_utc"):
            db.upsert_record(
                _record(fetched_at_utc=None), run_id=None, adapter_name="demo", observed_at_utc=NOW
            )
        with pytest.raises(ValueError, match="price_amount"):
            db.upsert_record(
                _record(price_amount="not-a-number"),
                run_id=None,
                adapter_name="demo",
                observed_at_utc=NOW,
            )


def test_queue_lifecycle_and_crash_recovery(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    with StateDB(db_path) as db:
        _seed_run(db)
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-1")
        assert not db.enqueue_url("https://example.com/a", "demo", run_id="run-1")  # pending dup
        queued = db.pop_pending("run-1", now_utc=NOW)
        assert queued is not None
        assert queued.url == "https://example.com/a"
        assert queued.status == "processing"
        assert queued.attempts == 1
        assert db.pop_pending("run-1", now_utc=NOW) is None
        db.mark_queue_done(queued.url_hash, now_utc=NOW)
        row = db.conn.execute(
            "SELECT status, completed_at_utc FROM url_queue WHERE url_hash=?", (queued.url_hash,)
        ).fetchone()
        assert row["status"] == "done"
        assert row["completed_at_utc"] is not None
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-1") is False

    # Re-open: a done URL is re-armed for the new run; a processing row left by a
    # crash is reset to pending with no run_id so the next run can pick it up.
    with StateDB(db_path) as db:
        db.create_run("run-2", "demo", NOW)
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-2") is True
        assert db.enqueue_url("https://example.com/b", "demo", run_id="run-2") is True
        first = db.pop_pending("run-2", now_utc=NOW)
        assert first is not None

    with StateDB(db_path) as db:
        rows = {
            row["url"]: row
            for row in db.conn.execute(
                "SELECT url, status, run_id, attempts FROM url_queue"
            ).fetchall()
        }
        assert rows["https://example.com/a"]["status"] == "pending"
        assert rows["https://example.com/a"]["run_id"] is None
        assert rows["https://example.com/b"]["status"] == "pending"
        assert rows["https://example.com/b"]["run_id"] == "run-2"
        # A pending row without run_id is still picked up; mark it failed -> parked.
        recovered = db.pop_pending("run-2", now_utc=NOW)
        assert recovered is not None and recovered.run_id == "run-2"
        db.mark_queue_failed(recovered.url_hash, now_utc=NOW)
        assert db.enqueue_url(recovered.url, "demo", run_id="run-2") is False
        db.create_run("run-3", "demo", NOW)
        assert db.enqueue_url(recovered.url, "demo", run_id="run-3") is True
        row = db.conn.execute(
            "SELECT status, run_id FROM url_queue WHERE url=?", (recovered.url,)
        ).fetchone()
        assert row["status"] == "pending" and row["run_id"] == "run-3"


def test_queue_rearm_and_foreign_keys(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        db.create_run("run-1", "demo", NOW)
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-1")
        popped = db.pop_pending("run-1", now_utc=NOW)
        assert popped is not None
        db.mark_queue_done(popped.url_hash, now_utc=NOW)
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-1") is False
        db.create_run("run-2", "demo", NOW)
        assert db.enqueue_url("https://example.com/a", "demo", run_id="run-2") is True
        row = db.conn.execute(
            "SELECT status, run_id, attempts, completed_at_utc FROM url_queue"
        ).fetchone()
        assert row["status"] == "pending" and row["run_id"] == "run-2"
        assert row["attempts"] == 0 and row["completed_at_utc"] is None
        with pytest.raises(sqlite3.IntegrityError):
            db.enqueue_url("https://example.com/b", "demo", run_id="missing-run")


def test_recover_stale_processing_direct(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _seed_run(db)
        db.enqueue_url("https://example.com/x", "demo", run_id="run-1")
        first = db.pop_pending("run-1")
        assert first is not None
        assert db.recover_stale_processing() == 1
        row = db.conn.execute(
            "SELECT status, run_id FROM url_queue WHERE url_hash=?", (first.url_hash,)
        ).fetchone()
        assert row["status"] == "pending"
        assert row["run_id"] is None
        assert db.recover_stale_processing() == 0


def test_delist_after_misses(tmp_path: Path) -> None:
    run1_start = NOW - timedelta(hours=3)
    seen_old = NOW - timedelta(hours=2)
    run2_start = NOW - timedelta(hours=1)
    seen_new = NOW - timedelta(minutes=30)
    with _db(tmp_path) as db:
        _seed_run(db, "run-1", started=run1_start)
        for cid, adapter in (("a", "demo"), ("b", "demo"), ("c", "other")):
            db.upsert_record(
                _record(
                    canonical_id=cid,
                    adapter_name=adapter,
                    source_url=f"https://example.com/{cid}",
                    fetched_at_utc=seen_old,
                ),
                run_id="run-1",
                adapter_name=adapter,
                observed_at_utc=seen_old,
            )
        # Item b is seen again in run 2; a and c are missing in adapter demo.
        db.create_run("run-2", "demo", run2_start)
        assert (
            db.upsert_record(
                _record(
                    canonical_id="b", source_url="https://example.com/b", fetched_at_utc=seen_new
                ),
                run_id="run-2",
                adapter_name="demo",
                observed_at_utc=seen_new,
            )
            == "UNCHANGED"
        )
        delisted, marked = db.mark_missing_delisted(
            run_id="run-2",
            adapter_name="demo",
            run_started_utc=run2_start,
            delist_after_misses=2,
            now_utc=NOW,
        )
        assert (delisted, marked) == (0, 1)  # only a (c belongs to another adapter)
        items = {item["canonical_id"]: item for item in db.fetch_clean_items()}
        assert items["a"]["miss_count"] == 1 and items["a"]["is_active"] is True
        assert items["b"]["miss_count"] == 0
        assert "c" in items

        # Second miss delists 'a' once; b also starts its miss counter here.
        run3_start = NOW + timedelta(hours=1)
        db.create_run("run-3", "demo", run3_start)
        delisted, marked = db.mark_missing_delisted(
            run_id="run-3",
            adapter_name="demo",
            run_started_utc=run3_start,
            delist_after_misses=2,
            now_utc=NOW + timedelta(hours=2),
        )
        assert (delisted, marked) == (1, 2)
        active = {item["canonical_id"] for item in db.fetch_clean_items(active_only=True)}
        assert active == {"b", "c"}
        all_items = {item["canonical_id"]: item for item in db.fetch_clean_items(active_only=False)}
        assert all_items["a"]["is_active"] is False
        assert all_items["a"]["change_status"] == "DELISTED"
        history = db.fetch_change_history("run-3")
        assert any(row["change_type"] == "DELISTED" for row in history)

        # Reappearing item is revived as UPDATED and active again.
        db.create_run("run-4", "demo", NOW + timedelta(hours=5))
        status = db.upsert_record(
            _record(
                canonical_id="a",
                source_url="https://example.com/a",
                fetched_at_utc=NOW + timedelta(hours=6),
            ),
            run_id="run-4",
            adapter_name="demo",
            observed_at_utc=NOW + timedelta(hours=6),
        )
        assert status == "UPDATED"
        revived = {item["canonical_id"]: item for item in db.fetch_clean_items(active_only=True)}[
            "a"
        ]
        assert revived["is_active"] is True
        assert revived["miss_count"] == 0


def test_baseline_median_excludes_non_success_and_old_runs(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        assert db.get_run_baseline("demo", now_utc=NOW) is None
        rows = [
            ("r1", "success", NOW - timedelta(days=1), 10, "demo"),
            ("r2", "success", NOW - timedelta(days=2), 30, "demo"),
            ("r3", "aborted_gate", NOW - timedelta(days=1), 1, "demo"),
            ("r4", "failed", NOW - timedelta(days=1), 2, "demo"),
            ("r5", "success", NOW - timedelta(days=9), 500, "demo"),
            ("r6", "success", NOW - timedelta(days=1), 999, "other"),
        ]
        for run_id, status, finished, count, tpl in rows:
            db.create_run(run_id, tpl, finished - timedelta(hours=1))
            db.finish_run(run_id, status, finished, rows_clean=count)
        # Only r1 (10) and r2 (30) qualify -> median 20.
        assert db.get_run_baseline("demo", now_utc=NOW) == 20.0
        assert db.get_run_baseline("demo", exclude_run_id="r2", now_utc=NOW) == 10.0
        assert db.get_run_baseline("nope", now_utc=NOW) is None


def test_quarantine_and_dead_letter_and_pruning(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        _seed_run(db, "run-1", started=NOW)
        db.add_quarantine(
            "run-1",
            "https://example.com/bad",
            "title: Field required",
            {"raw": "payload"},
            NOW,
        )
        db.add_quarantine("run-1", None, "plain reason", '{"already":"json"}', NOW)
        quarantined = db.fetch_quarantine("run-1")
        assert len(quarantined) == 2
        assert quarantined[0]["error_reason"] == "title: Field required"
        assert quarantined[0]["raw_payload"] == '{"raw": "payload"}'
        assert quarantined[1]["raw_payload"] == '{"already":"json"}'
        assert db.fetch_quarantine("other-run") == []

        # Dead letters upsert by URL and expose run/adapter metadata.
        db.add_dead_letter(
            "https://example.com/dead",
            404,
            "HTTP 404",
            NOW,
            adapter_name="demo",
            run_id="run-1",
        )
        db.add_dead_letter(
            "https://example.com/dead",
            403,
            "HTTP 403",
            NOW + timedelta(days=1),
            adapter_name="demo",
            run_id="run-1",
        )
        row = db.conn.execute("SELECT * FROM dead_letter_queue").fetchone()
        assert row["http_status"] == 403
        assert row["error_message"] == "HTTP 403"

        # Queue pruning only removes old completed rows.
        db.enqueue_url("https://example.com/old", "demo", run_id="run-1")
        old = db.pop_pending("run-1", now_utc=NOW - timedelta(days=20))
        assert old is not None
        db.mark_queue_done(old.url_hash, now_utc=NOW - timedelta(days=20))
        db.enqueue_url("https://example.com/new", "demo", run_id="run-1")
        new = db.pop_pending("run-1", now_utc=NOW)
        assert new is not None
        db.mark_queue_done(new.url_hash, now_utc=NOW)
        removed = db.prune_queue(14, NOW)
        assert removed == 1
        remaining = db.conn.execute("SELECT url FROM url_queue").fetchall()
        assert [row[0] for row in remaining] == ["https://example.com/new"]

        dlq_removed = db.prune_dead_letters(30, NOW + timedelta(days=1))
        assert dlq_removed == 0  # failed 1 day ago
        dlq_removed = db.prune_dead_letters(30, NOW + timedelta(days=40))
        assert dlq_removed == 1
        assert db.conn.execute("SELECT COUNT(*) FROM dead_letter_queue").fetchone()[0] == 0


def test_vacuum_if_due(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        assert db.vacuum_if_due(NOW) is True
        assert db.vacuum_if_due(NOW + timedelta(days=1)) is False
        assert db.vacuum_if_due(NOW + timedelta(days=7, seconds=1)) is True
        assert db.vacuum_if_due(NOW + timedelta(days=8)) is False


def test_decimal_text_roundtrip_preserves_scale(tmp_path: Path) -> None:
    with _db(tmp_path) as db:
        stored = db._normalize_record(_record(price_amount=Decimal("10.50")), "demo")[1]
        assert stored["price_amount"] == "10.50"
        stored2 = db._normalize_record(_record(price_amount=Decimal("10.500")), "demo")[1]
        assert stored2["price_amount"] == "10.500"
