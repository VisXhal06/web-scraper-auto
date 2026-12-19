"""Settings loading from YAML, environment variables, and .env."""

from __future__ import annotations

from pathlib import Path

from scrape_excel_pipeline.config import load_settings, load_yaml

_ENV_KEYS = (
    "APP_ENV",
    "LOG_LEVEL",
    "DATA_DIR",
    "SQLITE_DIR",
    "BRONZE_DIR",
    "GOLD_DIR",
    "BRONZE_RETENTION_DAYS",
    "QUEUE_RETENTION_DAYS",
    "DEAD_LETTER_RETENTION_DAYS",
    "DEFAULT_TIMEZONE",
    "MAX_PAGES",
    "MIN_DELAY_S",
    "IMPERSONATE",
    "USER_AGENT_TOKEN",
    "CONFIG_PATH",
    "TEMPLATES_DIR",
    "ALERT_WEBHOOK_URL",
)


def _clear_env(monkeypatch) -> None:
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_defaults_come_from_repo_targets_yaml(project_root: Path, monkeypatch) -> None:
    _clear_env(monkeypatch)
    settings = load_settings(project_root)
    assert settings.default_template == "ecommerce"
    assert settings.default_formats == ("xlsx", "csv")
    assert settings.available_formats == ("xlsx", "csv", "tsv", "parquet", "json", "jsonl", "ods")
    assert settings.default_timezone == "Asia/Kolkata"
    assert settings.base_name == "central_catalog"
    assert settings.max_pages == 5
    assert settings.min_delay_s == 1.5
    assert settings.impersonate == "chrome"
    assert settings.user_agent_token == "DataCatalogBot"
    assert settings.bronze_retention_days == 7
    assert settings.queue_retention_days == 14
    assert settings.dead_letter_retention_days == 30
    assert settings.sqlite_dir == project_root.resolve() / "data" / "silver"
    assert settings.config_path == project_root.resolve() / "config" / "targets.yaml"
    assert settings.alert_webhook_url is None


def test_env_overrides_yaml(project_root: Path, tmp_path: Path, monkeypatch) -> None:
    _clear_env(monkeypatch)
    data_dir = tmp_path / "custom_data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("SQLITE_DIR", "db/silver")
    monkeypatch.setenv("BRONZE_RETENTION_DAYS", "3")
    monkeypatch.setenv("QUEUE_RETENTION_DAYS", "not-an-int")
    monkeypatch.setenv("LOG_LEVEL", "debug")
    monkeypatch.setenv("MIN_DELAY_S", "0.25")
    monkeypatch.setenv("MAX_PAGES", "2")

    settings = load_settings(project_root)
    assert settings.data_dir == data_dir
    assert settings.sqlite_dir == project_root.resolve() / "db" / "silver"
    assert settings.bronze_dir == data_dir / "bronze"
    assert settings.gold_dir == data_dir / "gold"
    assert settings.bronze_retention_days == 3
    assert settings.queue_retention_days == 14  # invalid int falls back to YAML
    assert settings.log_level == "DEBUG"
    assert settings.min_delay_s == 0.25
    assert settings.max_pages == 2


def test_project_yaml_and_dotenv(tmp_path: Path, monkeypatch) -> None:
    _clear_env(monkeypatch)
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "targets.yaml").write_text(
        """
default_template: custom
keyword_groups:
  custom: ["alpha", "beta"]
export:
  available_formats: ["xlsx", "csv", "parquet"]
  default_formats: ["csv", "ods", "parquet"]
  base_name: my_catalog
limits:
  max_pages: 4
  min_delay_s: 2.0
  bronze_retention_days: 10
  queue_retention_days: 11
  dead_letter_retention_days: 12
  timezone: Asia/Kolkata
  impersonate: safari
  user_agent_token: MyBot
""",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text("MAX_PAGES=9\nAPP_ENV=production\n", encoding="utf-8")

    settings = load_settings(tmp_path)
    assert settings.default_template == "custom"
    assert settings.available_formats == ("xlsx", "csv", "parquet")
    assert settings.default_formats == ("csv", "parquet")  # ods is not available
    assert settings.base_name == "my_catalog"
    assert settings.max_pages == 9  # .env overrides YAML
    assert settings.env == "production"
    assert settings.min_delay_s == 2.0
    assert settings.bronze_retention_days == 10
    assert settings.queue_retention_days == 11
    assert settings.dead_letter_retention_days == 12
    assert settings.impersonate == "safari"
    assert settings.user_agent_token == "MyBot"


def test_env_beats_dotenv(tmp_path: Path, monkeypatch) -> None:
    _clear_env(monkeypatch)
    (tmp_path / ".env").write_text("MAX_PAGES=9\n", encoding="utf-8")
    monkeypatch.setenv("MAX_PAGES", "3")
    assert load_settings(tmp_path).max_pages == 3


def test_missing_yaml_returns_empty_dict(tmp_path: Path) -> None:
    assert load_yaml(tmp_path / "missing.yaml") == {}
    empty = tmp_path / "empty.yaml"
    empty.write_text("", encoding="utf-8")
    assert load_yaml(empty) == {}
    scalar = tmp_path / "scalar.yaml"
    scalar.write_text("- just\n- a list\n", encoding="utf-8")
    assert load_yaml(scalar) == {}


def test_alert_webhook_url_from_env_and_blank_means_none(
    project_root: Path, tmp_path: Path, monkeypatch
) -> None:
    _clear_env(monkeypatch)
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "  https://hooks.example.com/abc  ")
    assert load_settings(project_root).alert_webhook_url == "https://hooks.example.com/abc"
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "   ")
    assert load_settings(project_root).alert_webhook_url is None
    monkeypatch.delenv("ALERT_WEBHOOK_URL")
    (tmp_path / ".env").write_text(
        "ALERT_WEBHOOK_URL=https://hooks.example.com/env\n", encoding="utf-8"
    )
    assert load_settings(tmp_path).alert_webhook_url == "https://hooks.example.com/env"
