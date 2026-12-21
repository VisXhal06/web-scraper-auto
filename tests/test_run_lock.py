"""One run at a time per template: lease in meta, refusal, takeover, release."""

from __future__ import annotations

import json
import shutil
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions
from scrape_excel_pipeline.models import utcnow
from scrape_excel_pipeline.storage.sqlite_ops import RunLockedError
from scrape_excel_pipeline.storage.state_db import StateDB

FIXTURES = Path(__file__).resolve().parent / "fixtures"
BOOKS_PAGE_1 = "https://books.toscrape.com/catalogue/page-1.html"


def _lease(db_path: Path) -> dict[str, Any] | None:
    with StateDB(db_path, recover_on_open=False) as db:
        row = db.conn.execute("SELECT value FROM meta WHERE key='run_lock'").fetchone()
    return json.loads(row["value"]) if row is not None else None


def _options(run_id: str, offline_dir: Path = FIXTURES / "books") -> RunOptions:
    return RunOptions(template="ecommerce", offline_dir=offline_dir, run_id=run_id)


def test_lease_contents_and_owner_only_release(tmp_path: Path, clock: Any) -> None:
    with StateDB(tmp_path / "silver" / "demo.db") as db:
        lease = db.acquire_run_lock("run-a", now_utc=clock.now, ttl_hours=6, owner="host/1")
        assert lease["run_id"] == "run-a"
        assert lease["owner"] == "host/1"
        stored = json.loads(
            db.conn.execute("SELECT value FROM meta WHERE key='run_lock'").fetchone()[0]
        )
        assert stored == lease
        assert stored["expires_at_utc"] == (clock.now + timedelta(hours=6)).isoformat(
            timespec="microseconds"
        )
        # Re-acquiring with the same run_id is allowed (idempotent).
        db.acquire_run_lock("run-a", now_utc=clock.now, ttl_hours=6)
        assert db.release_run_lock("run-b") is False
        assert db.conn.execute("SELECT 1 FROM meta WHERE key='run_lock'").fetchone()
        assert db.release_run_lock("run-a") is True
        assert db.conn.execute("SELECT 1 FROM meta WHERE key='run_lock'").fetchone() is None


def test_second_runner_on_same_db_is_refused(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    db_path = settings.sqlite_dir / "ecommerce.db"
    with StateDB(db_path) as other:
        other.acquire_run_lock("run-live", now_utc=clock.now, ttl_hours=6, owner="ci/42")
        other.create_run("run-live", "ecommerce", clock.now)
        other.enqueue_url(BOOKS_PAGE_1, "books", run_id="run-live")
        assert other.pop_pending("run-live", now_utc=clock.now) is not None

    clock.advance(minutes=10)
    with pytest.raises(RunLockedError, match="run-live") as excinfo:
        PipelineRunner(settings, now_fn=clock).run(_options("run-second"))
    assert "another run is in progress" in str(excinfo.value)

    lease = _lease(db_path)
    assert lease is not None and lease["run_id"] == "run-live"
    with StateDB(db_path, recover_on_open=False) as db:
        runs = {row[0] for row in db.conn.execute("SELECT run_id FROM runs")}
        assert runs == {"run-live"}
        # The refused run must not reset the live run's in-flight queue rows.
        status = db.conn.execute("SELECT status, run_id FROM url_queue").fetchone()
        assert tuple(status) == ("processing", "run-live")


def test_expired_lock_is_taken_over(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings(run_lock_ttl_hours=6.0)
    db_path = settings.sqlite_dir / "ecommerce.db"
    with StateDB(db_path) as other:
        other.acquire_run_lock("run-dead", now_utc=clock.now, ttl_hours=6)

    clock.advance(hours=6, seconds=1)
    summary = PipelineRunner(settings, now_fn=clock).run(_options("run-new"))
    assert summary.status == "success"
    assert _lease(db_path) is None


def test_lock_released_after_success(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = PipelineRunner(settings, now_fn=clock).run(_options("run-ok"))
    assert summary.status == "success"
    assert _lease(settings.sqlite_dir / "ecommerce.db") is None


def test_lock_released_after_aborted_gate(make_settings: Any, clock: Any, tmp_path: Path) -> None:
    settings: Settings = make_settings()
    empty = tmp_path / "empty-books"
    shutil.copytree(FIXTURES / "books", empty)
    (empty / "page-1.html").write_text("<html><body></body></html>", encoding="utf-8")
    summary = PipelineRunner(settings, now_fn=clock).run(_options("run-gate", empty))
    assert summary.status == "aborted_gate"
    assert _lease(settings.sqlite_dir / "ecommerce.db") is None


class _ExplodingFetcher:
    def fetch(self, url: str) -> Any:
        raise RuntimeError("fetcher exploded")

    def close(self) -> None:
        return None


def test_lock_released_after_exception(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    runner = PipelineRunner(settings, fetcher=_ExplodingFetcher(), now_fn=clock)
    with pytest.raises(RuntimeError, match="fetcher exploded"):
        runner.run(RunOptions(template="ecommerce", run_id="run-boom"))
    db_path = settings.sqlite_dir / "ecommerce.db"
    assert _lease(db_path) is None
    with StateDB(db_path) as db:
        status = db.conn.execute("SELECT status FROM runs WHERE run_id='run-boom'").fetchone()
    assert status[0] == "failed"

    # The next run is not blocked.
    clock.advance(minutes=1)
    assert PipelineRunner(settings, now_fn=clock).run(_options("run-next")).status == "success"


def test_default_open_skips_recovery_while_lock_is_live(tmp_path: Path) -> None:
    db_path = tmp_path / "silver" / "demo.db"
    real_now = utcnow()
    with StateDB(db_path) as live:
        live.acquire_run_lock("run-live", now_utc=real_now, ttl_hours=1)
        live.create_run("run-live", "demo", real_now)
        live.enqueue_url("https://example.com/a", "demo", run_id="run-live")
        assert live.pop_pending("run-live", now_utc=real_now) is not None
        # A second opener (e.g. `scrape-tool prune`) must not steal in-flight rows.
        with StateDB(db_path) as other:
            row = other.conn.execute("SELECT status FROM url_queue").fetchone()
            assert row[0] == "processing"
        live.release_run_lock("run-live")
    with StateDB(db_path) as after:
        row = after.conn.execute("SELECT status FROM url_queue").fetchone()
        assert row[0] == "pending"
