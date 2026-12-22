"""Runtime settings loaded from ``config/targets.yaml`` and optional ``.env``."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

DEFAULT_AVAILABLE_FORMATS: tuple[str, ...] = (
    "xlsx",
    "csv",
    "tsv",
    "parquet",
    "json",
    "jsonl",
    "ods",
)
DEFAULT_FORMATS: tuple[str, ...] = ("xlsx", "csv")


@dataclass(frozen=True)
class Settings:
    """Immutable runtime configuration shared by every template."""

    project_root: Path
    data_dir: Path
    config_path: Path
    templates_dir: Path
    sqlite_dir: Path
    bronze_dir: Path
    gold_dir: Path
    backup_dir: Path
    duckdb_dir: Path
    env: str
    log_level: str
    bronze_retention_days: int
    queue_retention_days: int
    dead_letter_retention_days: int
    change_history_retention_days: int
    quarantine_retention_days: int
    delisted_retention_days: int
    runs_retention_days: int
    run_lock_ttl_hours: float
    contacts_backend: str
    default_timezone: str
    default_formats: tuple[str, ...]
    available_formats: tuple[str, ...]
    default_template: str
    base_name: str
    max_pages: int
    min_delay_s: float
    impersonate: str
    user_agent_token: str
    alert_webhook_url: str | None = field(default=None, repr=False)
    search_provider: str = "serper"
    search_api_key: str | None = field(default=None, repr=False)


def load_yaml(path: Path) -> dict[str, Any]:
    """Load a YAML mapping; missing or empty files return an empty dict."""
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    return data if isinstance(data, dict) else {}


def _resolve_under(root: Path, value: str | Path) -> Path:
    path = Path(value)
    return path if path.is_absolute() else (root / path)


def _env_str(name: str, default: str) -> str:
    raw = os.environ.get(name)
    return raw.strip() if raw and raw.strip() else default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_optional_str(name: str) -> str | None:
    raw = os.environ.get(name)
    return raw.strip() if raw and raw.strip() else None


def _string_tuple(value: Any, fallback: tuple[str, ...]) -> tuple[str, ...]:
    if isinstance(value, (list, tuple)):
        items = tuple(str(item).strip().lower() for item in value if str(item).strip())
        if items:
            return items
    return fallback


def load_settings(project_root: Path | None = None) -> Settings:
    """Build :class:`Settings` from YAML, environment variables, and defaults."""
    root = (project_root or Path.cwd()).resolve()
    load_dotenv(root / ".env", override=False)

    config_path = _resolve_under(root, _env_str("CONFIG_PATH", "config/targets.yaml"))
    targets = load_yaml(config_path)
    export_cfg = targets.get("export") or {}
    limits_cfg = targets.get("limits") or {}
    contacts_cfg = targets.get("contacts") or {}

    available = _string_tuple(export_cfg.get("available_formats"), DEFAULT_AVAILABLE_FORMATS)
    defaults = _string_tuple(export_cfg.get("default_formats"), DEFAULT_FORMATS)
    defaults = tuple(fmt for fmt in defaults if fmt in available) or DEFAULT_FORMATS

    data_dir = _resolve_under(root, _env_str("DATA_DIR", "data"))
    sqlite_dir = _resolve_under(root, _env_str("SQLITE_DIR", str(data_dir / "silver")))
    bronze_dir = _resolve_under(root, _env_str("BRONZE_DIR", str(data_dir / "bronze")))
    gold_dir = _resolve_under(root, _env_str("GOLD_DIR", str(data_dir / "gold")))
    backup_dir = _resolve_under(root, _env_str("BACKUP_DIR", str(data_dir / "backups")))
    duckdb_dir = _resolve_under(root, _env_str("DUCKDB_DIR", str(data_dir / "duckdb")))
    contacts_backend = (
        _env_str("CONTACTS_BACKEND", str(contacts_cfg.get("backend") or "sqlite")).strip().lower()
    )
    search_provider = (
        _env_str("SEARCH_PROVIDER", str(contacts_cfg.get("search_provider") or "serper"))
        .strip()
        .lower()
    )

    return Settings(
        project_root=root,
        data_dir=data_dir,
        config_path=config_path,
        templates_dir=_resolve_under(root, _env_str("TEMPLATES_DIR", "templates")),
        sqlite_dir=sqlite_dir,
        bronze_dir=bronze_dir,
        gold_dir=gold_dir,
        backup_dir=backup_dir,
        duckdb_dir=duckdb_dir,
        env=_env_str("APP_ENV", "development"),
        log_level=_env_str("LOG_LEVEL", "INFO").upper(),
        bronze_retention_days=_env_int(
            "BRONZE_RETENTION_DAYS", int(limits_cfg.get("bronze_retention_days", 7))
        ),
        queue_retention_days=_env_int(
            "QUEUE_RETENTION_DAYS", int(limits_cfg.get("queue_retention_days", 14))
        ),
        dead_letter_retention_days=_env_int(
            "DEAD_LETTER_RETENTION_DAYS", int(limits_cfg.get("dead_letter_retention_days", 30))
        ),
        change_history_retention_days=_env_int(
            "CHANGE_HISTORY_RETENTION_DAYS",
            int(limits_cfg.get("change_history_retention_days", 180)),
        ),
        quarantine_retention_days=_env_int(
            "QUARANTINE_RETENTION_DAYS", int(limits_cfg.get("quarantine_retention_days", 30))
        ),
        delisted_retention_days=_env_int(
            "DELISTED_RETENTION_DAYS", int(limits_cfg.get("delisted_retention_days", 90))
        ),
        runs_retention_days=_env_int(
            "RUNS_RETENTION_DAYS", int(limits_cfg.get("runs_retention_days", 90))
        ),
        run_lock_ttl_hours=_env_float(
            "RUN_LOCK_TTL_HOURS", float(limits_cfg.get("run_lock_ttl_hours", 6))
        ),
        contacts_backend=contacts_backend,
        default_timezone=_env_str(
            "DEFAULT_TIMEZONE", str(limits_cfg.get("timezone", "Asia/Kolkata"))
        ),
        default_formats=defaults,
        available_formats=available,
        default_template=str(targets.get("default_template", "ecommerce")),
        base_name=str(export_cfg.get("base_name", "central_catalog")),
        max_pages=_env_int("MAX_PAGES", int(limits_cfg.get("max_pages", 5))),
        min_delay_s=_env_float("MIN_DELAY_S", float(limits_cfg.get("min_delay_s", 1.5))),
        impersonate=_env_str("IMPERSONATE", str(limits_cfg.get("impersonate", "chrome"))),
        user_agent_token=_env_str(
            "USER_AGENT_TOKEN", str(limits_cfg.get("user_agent_token", "DataCatalogBot"))
        ),
        alert_webhook_url=_env_optional_str("ALERT_WEBHOOK_URL"),
        search_provider=search_provider,
        search_api_key=_env_optional_str("SEARCH_API_KEY"),
    )
