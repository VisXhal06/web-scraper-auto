"""Typer CLI: run, contacts, select, convert, new-template, list-templates, prune, db."""

from __future__ import annotations

import os
import sqlite3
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
from scrape_excel_pipeline.storage.sqlite_ops import (
    DEFAULT_BACKUP_KEEP,
    SchemaTooNewError,
    backup_database,
    backup_name,
    check_database,
    prune_backups,
    read_run_lease,
)
from scrape_excel_pipeline.storage.state_db import SCHEMA_VERSION, StateDB
from scrape_excel_pipeline.templates_engine import (
    TEMPLATE_NAME_RE,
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
    backend: str | None = typer.Option(
        None, "--backend", help="Storage backend: sqlite (default) or duckdb."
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
            backend=backend,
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


@app.command("find")
def find_cmd(
    niche: str = typer.Argument(..., help='Niche to search, e.g. "IT companies".'),
    location: str | None = typer.Option(
        None, "--location", help="Appended to the search query, e.g. Ahmedabad."
    ),
    query: list[str] = typer.Option(
        [], "--query", help="Explicit search query (repeatable); replaces niche + location."
    ),
    limit: int = typer.Option(30, "--limit", min=1, max=500, help="Max company websites to crawl."),
    pages: int = typer.Option(
        3, "--pages", min=1, max=10, help="Total search API requests for this run (billed)."
    ),
    country: str = typer.Option("IN", "--country", help="2-letter search country code."),
    formats: str | None = typer.Option(
        None,
        "-f",
        "--formats",
        help="Comma-separated formats: xlsx,csv,tsv,parquet,json,jsonl,ods.",
    ),
    backend: str | None = typer.Option(
        None, "--backend", help="Storage backend: sqlite (default) or duckdb."
    ),
    offline_search_fixtures: Path | None = typer.Option(
        None,
        "--offline-search-fixtures",
        help="Serve saved search JSON from this directory instead of the search API.",
    ),
    offline_fixtures: Path | None = typer.Option(
        None,
        "--offline-fixtures",
        help="Serve company pages from DIR/manifest.json instead of live HTTP.",
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Search and write the catalog only; no crawl."
    ),
    config: Path | None = typer.Option(None, "--config", help="Path to targets.yaml."),
) -> None:
    """Find company websites for a niche via search, then extract their published contacts."""
    from scrape_excel_pipeline.discovery.find import FindOptions, NicheFinder
    from scrape_excel_pipeline.discovery.search import RATE_LIMITED_MESSAGE

    try:
        settings = _load_settings(config)
        _configure_logging(settings.log_level)
        summary = NicheFinder(settings).run(
            FindOptions(
                niche=niche,
                location=location,
                queries=list(query),
                limit=limit,
                pages=pages,
                country=country,
                formats=_split_csv(formats) or None,
                backend=backend,
                offline_search_dir=(
                    offline_search_fixtures.resolve() if offline_search_fixtures else None
                ),
                offline_fixtures_dir=offline_fixtures.resolve() if offline_fixtures else None,
                dry_run=dry_run,
            )
        )
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"Find [{summary.slug}] -> {summary.status}")
    typer.echo(
        f"  queries={len(summary.queries)} requests_used={summary.requests_used} "
        f"results={summary.results_seen} candidates={summary.candidates_kept}"
        + (" budget_exhausted=yes" if summary.budget_exhausted else "")
        + (" rate_limited=yes" if summary.rate_limited else "")
    )
    if summary.dropped:
        dropped = " ".join(f"{reason}={count}" for reason, count in summary.dropped.items())
        typer.echo(f"  dropped: {dropped}")
    typer.echo(f"  catalog: {summary.catalog_path}")
    contacts = summary.contacts
    if contacts is not None:
        typer.echo(
            f"  run={contacts.run_id} companies={contacts.companies_total} "
            f"crawled={contacts.companies_fetched} failed={contacts.companies_failed} "
            f"contacts={contacts.contacts_clean} "
            f"personal_emails_dropped={contacts.personal_emails_dropped}"
        )
        if contacts.gate_reason:
            typer.echo(f"  gate: {contacts.gate_reason}")
    if summary.status == "rate_limited":
        typer.echo(f"  {RATE_LIMITED_MESSAGE}", err=True)
    elif summary.rate_limited:
        typer.echo(f"  search stopped early: {RATE_LIMITED_MESSAGE}", err=True)
    if summary.status == "no_candidates":
        typer.echo("  no usable company websites in the search results", err=True)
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
    """Prune Bronze, queue, dead letters, history, quarantine, delisted items, runs; vacuum if due.

    History/quarantine/delisted/runs use the configured retention settings.
    """
    settings = _load_settings()
    now = datetime.now(UTC)
    names = [template] if template else list_templates(settings.templates_dir)
    b_days = settings.bronze_retention_days if bronze_days is None else bronze_days
    q_days = settings.queue_retention_days if queue_days is None else queue_days
    d_days = settings.dead_letter_retention_days if dlq_days is None else dlq_days
    for name in names:
        removed = BronzeArchive(settings.bronze_dir, name).prune(b_days, today=now.date())
        db_path = settings.sqlite_dir / f"{name}.db"
        queue_removed = dlq_removed = history_removed = 0
        quarantine_removed = delisted_removed = runs_removed = 0
        vacuumed = False
        if db_path.exists():
            with StateDB(db_path, backup_dir=settings.backup_dir) as db:
                queue_removed = db.prune_queue(q_days, now)
                dlq_removed = db.prune_dead_letters(d_days, now)
                history_removed = db.prune_change_history(
                    settings.change_history_retention_days, now
                )
                quarantine_removed = db.prune_quarantine(settings.quarantine_retention_days, now)
                delisted_removed = db.prune_delisted(settings.delisted_retention_days, now)
                runs_removed = db.prune_runs(settings.runs_retention_days, now)
                vacuumed = db.vacuum_if_due(now)
        typer.echo(
            f"{name}: bronze={len(removed)} queue={queue_removed} dlq={dlq_removed} "
            f"history={history_removed} quarantine={quarantine_removed} "
            f"delisted={delisted_removed} runs={runs_removed} "
            f"vacuum={'yes' if vacuumed else 'no'}"
        )


# ---------------------------------------------------------------- db sub-app
db_app = typer.Typer(
    help="Inspect and maintain per-template Silver SQLite databases (data/silver/<template>.db).",
    no_args_is_help=True,
)
app.add_typer(db_app, name="db")

_TEMPLATE_OPT = typer.Option(..., "-t", "--template", help="Template name.")


def _template_db_path(settings: Settings, template: str) -> Path:
    """Resolve an existing template DB; rejects unknown names (and path tricks)."""
    if not TEMPLATE_NAME_RE.match(template) or template not in list_templates(
        settings.templates_dir
    ):
        typer.echo(f"Error: unknown template {template!r}", err=True)
        raise typer.Exit(code=1)
    path = settings.sqlite_dir / f"{template}.db"
    if not path.is_file():
        typer.echo(f"Error: no database for template {template!r} at {path}", err=True)
        raise typer.Exit(code=1)
    return path


def _connect_read_only(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _fmt_size(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{int(size)} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{num_bytes} B"  # pragma: no cover


@db_app.command("check")
def db_check_cmd(template: str = _TEMPLATE_OPT) -> None:
    """Integrity, foreign-key, WAL checkpoint, and schema-version check (exit 1 on any problem)."""
    settings = _load_settings()
    path = _template_db_path(settings, template)
    report = check_database(path, expected_version=SCHEMA_VERSION)
    typer.echo(
        f"{template}: {path} size={_fmt_size(report.size_bytes)} "
        f"schema_version={report.user_version} integrity={report.integrity or 'n/a'}"
    )
    if not report.ok:
        for problem in report.problems:
            typer.echo(f"  PROBLEM: {problem}", err=True)
        typer.echo(f"{template}: database check FAILED", err=True)
        raise typer.Exit(code=1)
    typer.echo(f"{template}: database check OK")


@db_app.command("stats")
def db_stats_cmd(template: str = _TEMPLATE_OPT) -> None:
    """Row counts, active vs delisted items, size, schema version, last 5 runs (read-only)."""
    settings = _load_settings()
    path = _template_db_path(settings, template)
    wal = path.with_name(path.name + "-wal")
    size = path.stat().st_size + (wal.stat().st_size if wal.is_file() else 0)
    conn = _connect_read_only(path)
    try:
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        tables = [
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        typer.echo(f"Database: {path}")
        typer.echo(f"Size: {_fmt_size(size)}  Schema version: {version} (code: {SCHEMA_VERSION})")
        typer.echo("")
        typer.echo(f"{'table':<20} {'rows':>10}")
        for table in tables:
            count = int(conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
            typer.echo(f"{table:<20} {count:>10}")
        if "clean_items" in tables:
            active, delisted = conn.execute(
                "SELECT COALESCE(SUM(is_active=1), 0), COALESCE(SUM(is_active=0), 0) "
                "FROM clean_items"
            ).fetchone()
            typer.echo("")
            typer.echo(f"clean_items: active={int(active)} delisted={int(delisted)}")
        if "meta" in tables:
            lease = read_run_lease(conn)
            if lease is None:
                typer.echo("run_lock: none")
            else:
                typer.echo(
                    f"run_lock: run={lease.get('run_id')} owner={lease.get('owner')} "
                    f"expires={lease.get('expires_at_utc')}"
                )
        if "runs" in tables:
            typer.echo("")
            typer.echo("Last 5 runs:")
            typer.echo(f"{'run_id':<44} {'status':<13} {'rows':>6}  started_at_utc")
            for row in conn.execute(
                "SELECT run_id, status, rows_clean, started_at_utc FROM runs "
                "ORDER BY started_at_utc DESC, run_id DESC LIMIT 5"
            ):
                typer.echo(
                    f"{row['run_id']:<44} {row['status']:<13} {int(row['rows_clean']):>6}  "
                    f"{row['started_at_utc']}"
                )
    except sqlite3.DatabaseError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        conn.close()


@db_app.command("history")
def db_history_cmd(
    template: str = _TEMPLATE_OPT,
    canonical_id: str = typer.Option(..., "--id", help="canonical_id of the item."),
) -> None:
    """Show one item's change_history rows in time order (read-only)."""
    settings = _load_settings()
    path = _template_db_path(settings, template)
    conn = _connect_read_only(path)
    try:
        rows = conn.execute(
            "SELECT detected_at_utc, run_id, change_type, field_name, old_value, new_value "
            "FROM change_history WHERE canonical_id=? ORDER BY detected_at_utc ASC, id ASC",
            (canonical_id,),
        ).fetchall()
    except sqlite3.DatabaseError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        conn.close()
    if not rows:
        typer.echo(f"No change history for {canonical_id!r} in {template}.")
        return
    typer.echo(f"Change history for {canonical_id!r} ({len(rows)} rows):")
    for row in rows:
        typer.echo(
            f"{row['detected_at_utc']}  {row['change_type']:<9} {row['field_name']}: "
            f"{row['old_value']!r} -> {row['new_value']!r}  (run {row['run_id']})"
        )


@db_app.command("backup")
def db_backup_cmd(
    template: str = _TEMPLATE_OPT,
    keep: int = typer.Option(
        DEFAULT_BACKUP_KEEP, "--keep", min=1, help="Backups to keep for this template."
    ),
) -> None:
    """Consistent copy via the SQLite backup API into the backup dir; prune to --keep."""
    settings = _load_settings()
    path = _template_db_path(settings, template)
    dest = settings.backup_dir / backup_name(template, datetime.now(UTC))
    conn = _connect_read_only(path)
    try:
        written = backup_database(conn, dest)
    except sqlite3.DatabaseError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        conn.close()
    removed = prune_backups(settings.backup_dir, template, keep)
    typer.echo(f"Backup written: {written}")
    typer.echo(f"Pruned {len(removed)} old backup(s); keeping {keep}.")


@db_app.command("migrate")
def db_migrate_cmd(template: str = _TEMPLATE_OPT) -> None:
    """Apply pending schema migrations now (they also run automatically on open)."""
    settings = _load_settings()
    path = _template_db_path(settings, template)
    try:
        with StateDB(path, backup_dir=settings.backup_dir, recover_on_open=False) as db:
            result = db.migration_result
    except (SchemaTooNewError, sqlite3.DatabaseError) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    if result is None:  # pragma: no cover - StateDB always records a result
        raise typer.Exit(code=1)
    if not result.applied:
        typer.echo(f"{template}: schema already at version {result.to_version}; nothing to do.")
        return
    typer.echo(f"{template}: migrated schema v{result.from_version} -> v{result.to_version}")
    for step in result.applied:
        typer.echo(f"  applied {step}")
    if result.backup_path is not None:
        typer.echo(f"  pre-migration backup: {result.backup_path}")


@app.command("score")
def score_cmd(
    reference: Path = typer.Option(
        ..., "--reference", help="Reference CSV/XLSX of known-good companies (keep under data/)."
    ),
    output: Path = typer.Option(
        ..., "--output", help="Our contacts Gold CSV/XLSX (or any wide company table)."
    ),
    mapping: list[str] = typer.Option(
        [], "--map", help="Reference column override ref_col=field (repeatable)."
    ),
    region: str = typer.Option("IN", "--region", help="Default phone region (ISO code)."),
    weights: list[str] = typer.Option(
        [], "--weights", help="Weight override key=value (repeatable or comma-separated)."
    ),
    min_score: float | None = typer.Option(
        None, "--min-score", min=0, max=100, help="Exit 1 when the score is below this."
    ),
    report_dir: Path | None = typer.Option(
        None, "--report-dir", help="Report root (default: <DATA_DIR>/scores)."
    ),
) -> None:
    """Score our output against a reference file; write JSON/Markdown/Misses reports."""
    from scrape_excel_pipeline.scoring.io import parse_map_overrides
    from scrape_excel_pipeline.scoring.metrics import parse_weights
    from scrape_excel_pipeline.scoring.report import console_lines
    from scrape_excel_pipeline.scoring.runner import run_score

    try:
        root = report_dir if report_dir is not None else _load_settings().data_dir / "scores"
        run = run_score(
            reference,
            output,
            overrides=parse_map_overrides(mapping),
            region=region,
            weights=parse_weights(weights),
            report_root=root,
        )
    except Exception as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    for line in console_lines(run.result):
        typer.echo(line)
    if run.unmapped_columns:
        unmapped = ", ".join(run.unmapped_columns).encode("ascii", "replace").decode("ascii")
        typer.echo(f"  unmapped reference columns: {unmapped}")
    typer.echo(f"  reports: {run.report_dir}")
    if min_score is not None and run.result.score < min_score:
        typer.echo(f"Score {run.result.score:.2f} is below --min-score {min_score:g}", err=True)
        raise typer.Exit(code=1)


if __name__ == "__main__":  # pragma: no cover
    app()
