"""Shared offline fixtures for the test suite."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scrape_excel_pipeline import config as config_module
from scrape_excel_pipeline.config import Settings, load_settings

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXED_NOW = datetime(2026, 12, 18, 9, 30, 45, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _no_ambient_alert_webhook(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a developer's ALERT_WEBHOOK_URL (env or .env) out of every offline test."""
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "")


@pytest.fixture(autouse=True)
def _no_ambient_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a developer's local .env out of tests that isolate settings via env vars.

    Tests that exercise .env loading opt back in explicitly (see tests/test_config.py).
    """
    monkeypatch.setattr(config_module, "load_dotenv", lambda *args, **kwargs: False)


@pytest.fixture(scope="session")
def project_root() -> Path:
    return REPO_ROOT


@pytest.fixture
def make_settings(tmp_path: Path, project_root: Path) -> Callable[..., Settings]:
    """Build isolated Settings pointing data dirs at tmp_path."""

    def _make(**overrides: Any) -> Settings:
        base = load_settings(project_root)
        data_dir = tmp_path / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        isolated = replace(
            base,
            data_dir=data_dir,
            sqlite_dir=data_dir / "silver",
            bronze_dir=data_dir / "bronze",
            gold_dir=data_dir / "gold",
            backup_dir=data_dir / "backups",
            duckdb_dir=data_dir / "duckdb",
            contacts_backend="sqlite",
            min_delay_s=0.0,
        )
        return replace(isolated, **overrides) if overrides else isolated

    return _make


class Clock:
    """Mutable injected UTC clock."""

    def __init__(self, now: datetime = FIXED_NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs: float) -> datetime:
        self.now = self.now + timedelta(**kwargs)
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()
