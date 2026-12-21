"""CLI tests via Typer CliRunner: run, convert, templates, prune, select."""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import pytest
from typer.testing import CliRunner

from scrape_excel_pipeline import cli
from scrape_excel_pipeline.cli import app
from scrape_excel_pipeline.storage.state_db import StateDB

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
CONFIG = REPO_ROOT / "config" / "targets.yaml"
runner = CliRunner()


@pytest.fixture(autouse=True)
def _cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    for key in ("SQLITE_DIR", "BRONZE_DIR", "GOLD_DIR", "TEMPLATES_DIR"):
        monkeypatch.delenv(key, raising=False)
    data_dir = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("CONFIG_PATH", str(CONFIG))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    return data_dir


class _FakePrompt:
    def __init__(self, answer: Any) -> None:
        self._answer = answer

    def ask(self) -> Any:
        return self._answer


def _patch_questionary(
    monkeypatch: pytest.MonkeyPatch,
    *,
    template: str,
    keyword_groups: list[str],
    extra_keywords: str,
    sites: list[str],
    formats: list[str],
    confirm: bool,
) -> None:
    select_answers: Iterator[str] = iter([template])
    checkbox_answers: Iterator[list[str]] = iter([keyword_groups, sites, formats])
    text_answers: Iterator[str] = iter([extra_keywords])
    confirm_answers: Iterator[bool] = iter([confirm])
    monkeypatch.setattr(
        cli.questionary, "select", lambda *a, **k: _FakePrompt(next(select_answers))
    )
    monkeypatch.setattr(
        cli.questionary, "checkbox", lambda *a, **k: _FakePrompt(next(checkbox_answers))
    )
    monkeypatch.setattr(cli.questionary, "text", lambda *a, **k: _FakePrompt(next(text_answers)))
    monkeypatch.setattr(
        cli.questionary, "confirm", lambda *a, **k: _FakePrompt(next(confirm_answers))
    )


def test_list_templates_lists_non_starter_templates() -> None:
    result = runner.invoke(app, ["list-templates"])
    assert result.exit_code == 0
    lines = result.stdout.splitlines()
    found = {parts[0]: parts[1:] for parts in (line.split("\t") for line in lines)}
    assert {"ecommerce", "jobs", "b2b_leads"} <= set(found)
    assert "_starter_template" not in found
    assert found["ecommerce"] == ["E-commerce Product Catalog", "sources=1"]
    assert found["jobs"] == ["Job Listings (JSON-LD)", "sources=1"]
    assert "INVALID" not in result.output


def test_run_offline_books_creates_gold_and_reports_summary(_cli_env: Path) -> None:
    args = ["run", "-t", "ecommerce", "--offline-dir", str(FIXTURES / "books")]
    result = runner.invoke(app, args)
    assert result.exit_code == 0, result.output
    assert "[ecommerce] -> success" in result.output
    assert (
        "fetched=2 failed=0 clean=40 new=40 updated=0 unchanged=0 "
        "quarantined=0 delisted=0" in result.output
    )
    assert "output:" in result.output
    gold = _cli_env / "gold" / "ecommerce"
    assert (gold / "ecommerce_catalog.xlsx").is_file()
    assert (gold / "ecommerce_catalog.csv").is_file()
    assert (_cli_env / "silver" / "ecommerce.db").is_file()
    assert list((_cli_env / "bronze" / "ecommerce").glob("dt=*/raw.jsonl.gz"))

    again = runner.invoke(app, args)
    assert again.exit_code == 0, again.output
    assert "clean=40 new=0 updated=0 unchanged=40 quarantined=0 delisted=0" in again.output


def test_run_honors_formats_flag(_cli_env: Path) -> None:
    result = runner.invoke(
        app,
        [
            "run",
            "-t",
            "ecommerce",
            "--offline-dir",
            str(FIXTURES / "books"),
            "-f",
            "xlsx,jsonl",
        ],
    )
    assert result.exit_code == 0, result.output
    gold = _cli_env / "gold" / "ecommerce"
    assert sorted(path.name for path in gold.iterdir()) == [
        "ecommerce_catalog.jsonl",
        "ecommerce_catalog.xlsx",
    ]


def test_run_invalid_format_exits_nonzero(_cli_env: Path) -> None:
    result = runner.invoke(
        app,
        [
            "run",
            "-t",
            "ecommerce",
            "--offline-dir",
            str(FIXTURES / "books"),
            "-f",
            "pdf",
        ],
    )
    assert result.exit_code == 1
    assert "Error:" in result.output
    assert "Unsupported or disabled format" in result.output
    assert not (_cli_env / "gold").exists()


def test_run_aborted_gate_exits_nonzero_and_preserves_gold(_cli_env: Path, tmp_path: Path) -> None:
    fixtures = tmp_path / "books-fixtures"
    shutil.copytree(FIXTURES / "books", fixtures)
    args = ["run", "-t", "ecommerce", "--offline-dir", str(fixtures)]
    first = runner.invoke(app, args)
    assert first.exit_code == 0, first.output
    xlsx = _cli_env / "gold" / "ecommerce" / "ecommerce_catalog.xlsx"
    before = xlsx.read_bytes()

    cards = "".join(
        '<article class="product_pod">'
        f'<h3><a href="catalogue/{slug}/index.html" title="{title}">{title}</a></h3>'
        f'<p class="price_color">\u00a3{20 + idx}.00</p>'
        "</article>"
        for idx, (slug, title) in enumerate((("alpha", "Alpha Widget"), ("bravo", "Bravo Widget")))
    )
    (fixtures / "page-1.html").write_text(f"<html><body>{cards}</body></html>", encoding="utf-8")
    second = runner.invoke(app, args)
    assert second.exit_code == 1
    assert "-> aborted_gate" in second.output
    assert "gate: Quality gate failed" in second.output
    assert xlsx.read_bytes() == before
    with StateDB(_cli_env / "silver" / "ecommerce.db") as db:
        statuses = [
            row["status"] for row in db.conn.execute("SELECT status FROM runs ORDER BY rowid")
        ]
        assert statuses == ["success", "aborted_gate"]


def test_convert_roundtrip_and_errors(_cli_env: Path, tmp_path: Path) -> None:
    run = runner.invoke(app, ["run", "-t", "ecommerce", "--offline-dir", str(FIXTURES / "books")])
    assert run.exit_code == 0, run.output
    csv_path = _cli_env / "gold" / "ecommerce" / "ecommerce_catalog.csv"

    xlsx_path = tmp_path / "converted.xlsx"
    result = runner.invoke(app, ["convert", str(csv_path), "-f", "xlsx", "-o", str(xlsx_path)])
    assert result.exit_code == 0, result.output
    assert f"Converted: {xlsx_path}" in result.stdout
    reader = fastexcel.read_excel(str(xlsx_path))
    assert reader.sheet_names == ["Clean_Data"]
    frame = reader.load_sheet("Clean_Data").to_polars()
    assert frame.height == 40
    assert "title" in frame.columns
    assert "price_amount" in frame.columns

    parquet_path = tmp_path / "roundtrip.parquet"
    result2 = runner.invoke(
        app, ["convert", str(xlsx_path), "-f", "parquet", "-o", str(parquet_path)]
    )
    assert result2.exit_code == 0, result2.output
    assert pl.read_parquet(parquet_path).height == 40

    bad_format = runner.invoke(app, ["convert", str(csv_path), "-f", "pdf"])
    assert bad_format.exit_code == 1
    assert "unsupported format" in bad_format.output

    missing = runner.invoke(app, ["convert", str(tmp_path / "nope.csv"), "-f", "json"])
    assert missing.exit_code == 1
    assert "Error:" in missing.output


def test_new_template_scaffolds_and_lists(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    templates = tmp_path / "templates"
    shutil.copytree(
        REPO_ROOT / "templates",
        templates,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
    )
    monkeypatch.setenv("TEMPLATES_DIR", str(templates))

    result = runner.invoke(app, ["new-template", "my_new_vertical"])
    assert result.exit_code == 0, result.output
    assert "Created template:" in result.stdout
    target = templates / "my_new_vertical"
    assert (target / "template.yaml").is_file()
    assert (target / "schema.py").is_file()
    assert (target / "adapters" / "example.py").is_file()
    yaml_text = (target / "template.yaml").read_text(encoding="utf-8")
    assert "name: my_new_vertical" in yaml_text
    assert "title: My New Vertical" in yaml_text
    assert "__TEMPLATE_NAME__" not in yaml_text
    adapter_text = (target / "adapters" / "example.py").read_text(encoding="utf-8")
    assert "my_new_vertical" in adapter_text

    listed = runner.invoke(app, ["list-templates"])
    assert listed.exit_code == 0
    assert "my_new_vertical" in listed.stdout
    assert "My New Vertical" in listed.stdout

    duplicate = runner.invoke(app, ["new-template", "my_new_vertical"])
    assert duplicate.exit_code == 1
    assert "already exists" in duplicate.output

    invalid = runner.invoke(app, ["new-template", "Bad-Name!"])
    assert invalid.exit_code == 1
    assert "Error:" in invalid.output


def test_prune_command_reports_counts(_cli_env: Path) -> None:
    run = runner.invoke(app, ["run", "-t", "ecommerce", "--offline-dir", str(FIXTURES / "books")])
    assert run.exit_code == 0, run.output
    result = runner.invoke(app, ["prune", "-t", "ecommerce"])
    assert result.exit_code == 0, result.output
    assert (
        "ecommerce: bronze=0 queue=0 dlq=0 history=0 quarantine=0 delisted=0 runs=0 vacuum=no"
        in result.output
    )


def test_select_runs_pipeline_with_chosen_options(
    monkeypatch: pytest.MonkeyPatch, _cli_env: Path
) -> None:
    _patch_questionary(
        monkeypatch,
        template="ecommerce",
        keyword_groups=["fiction"],
        extra_keywords="",
        sites=[],
        formats=["xlsx"],
        confirm=True,
    )
    result = runner.invoke(app, ["select", "--offline-dir", str(FIXTURES / "books")])
    assert result.exit_code == 0, result.output
    assert "-> success" in result.output
    gold = _cli_env / "gold" / "ecommerce"
    assert sorted(path.name for path in gold.iterdir()) == ["ecommerce_catalog.xlsx"]
    with StateDB(_cli_env / "silver" / "ecommerce.db") as db:
        row = db.conn.execute("SELECT config_json, status FROM runs").fetchone()
        assert row["status"] == "success"
        config = json.loads(row["config_json"])
        assert config["keywords"] == ["fiction"]
        assert config["sources"] == ["books"]
        assert config["formats"] == ["xlsx"]


def test_select_cancel_exits_without_running(
    monkeypatch: pytest.MonkeyPatch, _cli_env: Path
) -> None:
    _patch_questionary(
        monkeypatch,
        template="ecommerce",
        keyword_groups=[],
        extra_keywords="widget, gadget",
        sites=["books"],
        formats=["csv"],
        confirm=False,
    )
    result = runner.invoke(app, ["select", "--offline-dir", str(FIXTURES / "books")])
    assert result.exit_code == 0, result.output
    assert "Cancelled." in result.output
    assert not (_cli_env / "silver").exists()
    assert not (_cli_env / "gold").exists()
