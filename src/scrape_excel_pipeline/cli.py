"""Typer CLI: run, contacts, select, convert, new-template, list-templates, prune."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import questionary
import structlog
import typer

from scrape_excel_pipeline.config import Settings, load_settings
from scrape_excel_pipeline.contacts.runner import ContactsRunner, ContactsRunOptions
from scrape_excel_pipeline.core.exporter import (
    SUPPORTED_FORMATS,
    convert_spreadsheet_file,
)
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions, RunSummary
from scrape_excel_pipeline.storage.bronze import BronzeArchive
from scrape_excel_pipeline.storage.state_db import StateDB
from scrape_excel_pipeline.templates_engine import (
    get_keyword_groups,
    list_templates,
    load_template,
    scaffold_template,
)

app = typer.Typer(
    name="scrape-tool",
    help="Zero-cost scraping -> clean/validate -> SQLite -> formula-safe Excel pipeline.",
    add_completion=False,
    no_args_is_help=True,
)


def _split_csv(value: str | None) -> list[str]:
    if not value:
        return []
    return [part.strip() for part in str(value).split(",") if part.strip()]


def _load_settings(config: Path | None = None) -> Settings:
    root = Path.cwd()
    if config is None:
        return load_settings(root)
    cfg = config if config.is_absolute() else (root / config)
    previous = os.environ.get("CONFIG_PATH")
    os.environ["CONFIG_PATH"] = str(cfg)
    try:
        return load_settings(root)
    finally:
        if previous is None:
            os.environ.pop("CONFIG_PATH", None)
        else:
            os.environ["CONFIG_PATH"] = previous


def _configure_logging(level: str) -> None:
    import logging

    numeric = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(level=numeric, format="%(message)s")
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(numeric),
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.dev.ConsoleRenderer(colors=False),
        ],
    )


def _echo_summary(summary: RunSummary) -> None:
    typer.echo(f"Run {summary.run_id} [{summary.template}] -> {summary.status}")
    typer.echo(
        f"  fetched={summary.urls_fetched} failed={summary.urls_failed} clean={summary.rows_clean} new={summary.rows_new} updated={summary.rows_updated} unchanged={summary.rows_unchanged} "
        f"quarantined={summary.rows_quarantined} delisted={summary.rows_delisted}"
    )
    if summary.gate_reason:
        typer.echo(f"  gate: {summary.gate_reason}")
    for path in summary.outputs:
        typer.echo(f"  output: {path}")


def _execute(options: RunOptions, settings: Settings) -> RunSummary:
    _configure_logging(settings.log_level)
    runner = PipelineRunner(settings)
    try:
        summary = runner.run(options)
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    _echo_summary(summary)
    if summary.status == "aborted_gate":
        raise typer.Exit(code=1)
    return summary


@app.command("list-templates")
def list_templates_cmd() -> None:
    """List available templates under templates/."""
    settings = _load_settings()
    names = list_templates(settings.templates_dir)
    if not names:
        typer.echo("No templates found.")
        raise typer.Exit(code=0)
    for name in names:
        try:
            template = load_template(settings.templates_dir, name, settings)
            typer.echo(f"{name}\t{template.title}\tsources={len(template.enabled_sources)}")
        except Exception as exc:  # pragma: no cover - invalid user templates
            typer.echo(f"{name}\tINVALID: {exc}")
    raise typer.Exit(code=0)


@app.command("run")
def run_cmd(
    template: str = typer.Option("ecommerce", "-t", "--template", help="Template name."),
    keywords: str | None = typer.Option(None, "-k", "--keywords", help="Comma-separated keywords."),
    sites: str | None = typer.Option(
        None, "-s", "--sites", help="Comma-separated source names (default: all enabled)."
    ),
    formats: str | None = typer.Option(
        None,
        "-f",
        "--formats",
        help="Comma-separated formats: xlsx,csv,tsv,parquet,json,jsonl,ods.",
    ),
    max_pages: int | None = typer.Option(
        None, "--max-pages", min=1, help="Override max pages per source."
    ),
    offline_dir: Path | None = typer.Option(
        None, "--offline-dir", help="Run against fixture directory + manifest instead of live HTTP."
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Fetch/clean/gate without writing Silver or Gold files."
    ),
    config: Path | None = typer.Option(None, "--config", help="Path to targets.yaml."),
) -> None:
    """Run a full scrape -> clean -> validate -> SQLite -> Gold export pipeline."""
    settings = _load_settings(config)
    options = RunOptions(
        template=template,
        keywords=_split_csv(keywords),
        sources=_split_csv(sites) or None,
        formats=_split_csv(formats) or None,
        max_pages=max_pages,
        offline_dir=offline_dir.resolve() if offline_dir else None,
        dry_run=dry_run,
    )
    _execute(options, settings)


@app.command("contacts")
def contacts_cmd(
    catalog: Path = typer.Option(
        ...,
        "--catalog",
        help="Company CSV with company_name, company_website, website_title columns.",
    ),
    limit: int | None = typer.Option(
        None, "--limit", min=1, help="Max unique companies to crawl (default: all)."
    ),
    formats: str | None = typer.Option(
        None,
        "-f",
        "--formats",
        help="Comma-separated formats: xlsx,csv,tsv,parquet,json,jsonl,ods.",
    ),
    offline_fixtures: Path | None = typer.Option(
        None,
        "--offline-fixtures",
        help="Run against fixture directory + manifest instead of live HTTP.",
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Fetch/extract/gate without writing Silver or Gold files."
    ),
    config: Path | None = typer.Option(None, "--config", help="Path to targets.yaml."),
) -> None:
    """Enrich a company CSV with published organisational emails/phones (PII-filtered)."""
    try:
        settings = _load_settings(config)
        _configure_logging(settings.log_level)
        options = ContactsRunOptions(
            catalog_path=catalog.resolve(),
            limit=limit,
            formats=_split_csv(formats) or None,
            offline_dir=offline_fixtures.resolve() if offline_fixtures else None,
            dry_run=dry_run,
        )
        summary = ContactsRunner(settings).run(options)
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"Run {summary.run_id} [contacts] -> {summary.status}")
    typer.echo(
        f"  companies={summary.companies_total} fetched={summary.companies_fetched} "
        f"failed={summary.companies_failed} skipped_rows={summary.input_rows_skipped} "
        f"pages={summary.urls_fetched} page_failures={summary.urls_failed}"
    )
    typer.echo(
        f"  contacts={summary.contacts_clean} new={summary.rows_new} "
        f"updated={summary.rows_updated} unchanged={summary.rows_unchanged} "
        f"quarantined={summary.rows_quarantined} delisted={summary.rows_delisted} "
        f"personal_emails_dropped={summary.personal_emails_dropped}"
    )
    if summary.gate_reason:
        typer.echo(f"  gate: {summary.gate_reason}")
    for path in summary.outputs:
        typer.echo(f"  output: {path}")
    if summary.status not in {"success", "dry_run"}:
        raise typer.Exit(code=1)


@app.command("select")
def select_cmd(
    offline_dir: Path | None = typer.Option(None, "--offline-dir", help="Fixture directory."),
    max_pages: int | None = typer.Option(None, "--max-pages", min=1),
    dry_run: bool = typer.Option(False, "--dry-run"),
    config: Path | None = typer.Option(None, "--config"),
) -> None:
    """Interactively choose template, keyword groups, sites, and formats."""
    try:
        settings = _load_settings(config)
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    names = list_templates(settings.templates_dir)
    if not names:
        typer.echo("No templates found. Run `scrape-tool new-template <name>` first.", err=True)
        raise typer.Exit(code=1)
    template_name = questionary.select("Template", choices=names).ask()
    if not template_name:
        raise typer.Exit(code=1)
    template = load_template(settings.templates_dir, str(template_name), settings)

    groups = get_keyword_groups(settings.config_path)
    template_groups = sorted(groups.get(str(template_name), []))
    selected_keywords: list[str] = []
    if template_groups:
        chosen_groups = questionary.checkbox(
            "Keyword groups (space to select)", choices=template_groups
        ).ask()
        if chosen_groups is None:
            raise typer.Exit(code=1)
        selected_keywords.extend(str(item) for item in chosen_groups)
    extra_raw = questionary.text("Extra keywords (comma separated, optional)").ask()
    if extra_raw is None:
        raise typer.Exit(code=1)
    selected_keywords.extend(_split_csv(str(extra_raw)))

    source_names = [source.name for source in template.enabled_sources]
    chosen_sites = questionary.checkbox(
        "Sites (leave empty = all enabled)", choices=source_names
    ).ask()
    if chosen_sites is None:
        raise typer.Exit(code=1)
    sites = [str(item) for item in chosen_sites] or None

    defaults = [fmt for fmt in settings.default_formats if fmt in settings.available_formats]
    chosen_formats = questionary.checkbox(
        "Output formats",
        choices=[
            questionary.Choice(fmt, checked=fmt in defaults) for fmt in settings.available_formats
        ],
    ).ask()
    if not chosen_formats:
        raise typer.Exit(code=1)
    confirmed = questionary.confirm("Run pipeline now?", default=True).ask()
    if not confirmed:
        typer.echo("Cancelled.")
        raise typer.Exit(code=0)

    options = RunOptions(
        template=str(template_name),
        keywords=selected_keywords,
        sources=sites,
        formats=[str(item) for item in chosen_formats],
        max_pages=max_pages,
        offline_dir=offline_dir.resolve() if offline_dir else None,
        dry_run=dry_run,
    )
    _execute(options, settings)


@app.command("convert")
def convert_cmd(
    input_path: Path = typer.Argument(
        ..., help="Input .xlsx/.xls/.xlsb/.ods/.csv/.tsv/.parquet/.json/.jsonl"
    ),
    output_format: str = typer.Option(
        ..., "-f", "--format", help="Output format: xlsx,csv,tsv,parquet,json,jsonl,ods."
    ),
    output_path: Path | None = typer.Option(None, "-o", "--output", help="Output file path."),
    sheet_name: str = typer.Option(
        "0", "--sheet", help="Sheet name or 0-based index for Excel inputs."
    ),
) -> None:
    """Convert an existing spreadsheet/data file into any supported format."""
    fmt = output_format.strip().lower().lstrip(".")
    if fmt not in SUPPORTED_FORMATS:
        typer.echo(
            f"Error: unsupported format {output_format!r}; choose from {', '.join(SUPPORTED_FORMATS)}",
            err=True,
        )
        raise typer.Exit(code=1)
    sheet: int | str = int(sheet_name) if sheet_name.strip().lstrip("-").isdigit() else sheet_name
    try:
        result = convert_spreadsheet_file(
            input_path, fmt, output_path=output_path, sheet_name=sheet
        )
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"Converted: {result}")


@app.command("new-template")
def new_template_cmd(
    name: str = typer.Argument(..., help="New template folder name (lowercase, underscores)."),
) -> None:
    """Scaffold templates/<name> from templates/_starter_template."""
    settings = _load_settings()
    try:
        target = scaffold_template(settings.templates_dir, name)
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"Created template: {target}")
    typer.echo(
        "Next: edit template.yaml, schema.py, adapters/, then add offline fixtures and tests."
    )


@app.command("prune")
def prune_cmd(
    template: str | None = typer.Option(None, "-t", "--template", help="Prune only this template."),
    bronze_days: int | None = typer.Option(None, "--bronze-days", min=0),
    queue_days: int | None = typer.Option(None, "--queue-days", min=0),
    dlq_days: int | None = typer.Option(None, "--dlq-days", min=0),
) -> None:
    """Prune old Bronze partitions, completed queue rows, and dead letters; vacuum if due."""
    settings = _load_settings()
    now = datetime.now(UTC)
    names = [template] if template else list_templates(settings.templates_dir)
    b_days = settings.bronze_retention_days if bronze_days is None else bronze_days
    q_days = settings.queue_retention_days if queue_days is None else queue_days
    d_days = settings.dead_letter_retention_days if dlq_days is None else dlq_days
    for name in names:
        removed = BronzeArchive(settings.bronze_dir, name).prune(b_days, today=now.date())
        db_path = settings.sqlite_dir / f"{name}.db"
        queue_removed = dlq_removed = 0
        vacuumed = False
        if db_path.exists():
            with StateDB(db_path) as db:
                queue_removed = db.prune_queue(q_days, now)
                dlq_removed = db.prune_dead_letters(d_days, now)
                vacuumed = db.vacuum_if_due(now)
        typer.echo(
            f"{name}: bronze={len(removed)} queue={queue_removed} dlq={dlq_removed} "
            f"vacuum={'yes' if vacuumed else 'no'}"
        )


if __name__ == "__main__":  # pragma: no cover
    app()
