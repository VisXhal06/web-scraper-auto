"""Typer CLI: run, contacts, select, convert, new-template, list-templates, prune, db."""

from __future__ import annotations

import os
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NoReturn

import duckdb
import questionary
import structlog
import typer

from scrape_excel_pipeline.config import Settings, load_settings
from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.contacts.runner import (
    STORE_NAME_RE,
    ContactsRunner,
    ContactsRunOptions,
    apply_store_retention,
)
from scrape_excel_pipeline.contacts.runner import TEMPLATE_NAME as CONTACTS_STORE
from scrape_excel_pipeline.contacts.storage import SCHEMA_VERSION as CONTACTS_SCHEMA_VERSION
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.contacts.storage_duckdb import SCHEMA_VERSION as DUCKDB_SCHEMA_VERSION
from scrape_excel_pipeline.contacts.storage_duckdb import (
    DuckDBContactStore,
    backup_duckdb_file,
    check_duckdb_store,
    clear_lock_file,
    read_lock_file,
)
from scrape_excel_pipeline.contacts.storage_duckdb import (
    get_schema_version as duckdb_schema_version,
)
from scrape_excel_pipeline.core.exporter import (
    SUPPORTED_FORMATS,
    convert_spreadsheet_file,
)
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions, RunSummary
from scrape_excel_pipeline.storage.bronze import BronzeArchive
from scrape_excel_pipeline.storage.sqlite_ops import (
    DEFAULT_BACKUP_KEEP,
    RUN_LOCK_KEY,
    MigrationResult,
    RunLockedError,
    SchemaTooNewError,
    backup_database,
    backup_name,
    check_database,
    lease_is_live,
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

logger = structlog.get_logger(__name__)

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
    from scrape_excel_pipeline.discovery.search import rate_limited_message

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
        typer.echo(f"  {rate_limited_message(settings.search_provider)}", err=True)
    elif summary.rate_limited:
        typer.echo(
            f"  search stopped early: {rate_limited_message(settings.search_provider)}",
            err=True,
        )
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

    History/quarantine/delisted/runs use the configured retention settings. Without
    -t, every contacts store (contacts, contacts_<slug>; SQLite and DuckDB) is
    pruned too while holding that store's run lock, so a run cannot start
    mid-prune (VACUUM); a store whose lock is held by a live run is skipped.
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
    if template is not None:
        return
    failed = False
    prune_run_id = f"prune-{now.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    for target in _contacts_store_targets(settings):
        label = f"{target.name} [{target.backend}]"
        try:
            store = _open_contacts_store(target, settings)
            try:
                # Hold the store's run lease for the whole prune: a contacts/find
                # run starting now is refused instead of colliding with VACUUM.
                store.acquire_run_lock(
                    prune_run_id, now_utc=now, ttl_hours=settings.run_lock_ttl_hours
                )
                try:
                    counts = apply_store_retention(store, settings, now)
                finally:
                    store.release_run_lock(prune_run_id)
            finally:
                store.close()
        except RunLockedError as exc:
            typer.echo(f"{label}: skipped ({exc})")
            continue
        except (SchemaTooNewError, sqlite3.DatabaseError, duckdb.Error) as exc:
            typer.echo(f"{label}: Error: {exc}", err=True)
            failed = True
            continue
        typer.echo(
            f"{label}: dlq={counts['dead_letters']} history={counts['change_history']} "
            f"quarantine={counts['quarantine']} delisted={counts['delisted_contacts']} "
            f"companies_delisted={counts['delisted_companies']} runs={counts['runs']} "
            f"vacuum={'yes' if counts['vacuumed'] else 'no'}"
        )
    if failed:
        raise typer.Exit(code=1)


# ---------------------------------------------------------------- db sub-app
db_app = typer.Typer(
    help=(
        "Inspect and maintain Silver databases: per-template SQLite DBs (-t) and "
        "contacts stores (--store contacts | contacts_<slug>, SQLite or DuckDB)."
    ),
    no_args_is_help=True,
)
app.add_typer(db_app, name="db")

_TEMPLATE_OPT = typer.Option(None, "-t", "--template", help="Template name.")
_STORE_OPT = typer.Option(
    None, "--store", help="Contacts store instead of a template: contacts or contacts_<slug>."
)
_BACKEND_OPT = typer.Option(
    None,
    "--backend",
    help="With --store: sqlite or duckdb (needed only when both files exist).",
)
_STORE_BACKENDS = ("sqlite", "duckdb")


@dataclass(frozen=True)
class _DbTarget:
    kind: str  # template | contacts | niche
    name: str
    path: Path
    backend: str  # sqlite | duckdb

    @property
    def is_contacts(self) -> bool:
        return self.kind in {"contacts", "niche"}

    @property
    def code_version(self) -> int:
        if self.backend == "duckdb":
            return DUCKDB_SCHEMA_VERSION
        return CONTACTS_SCHEMA_VERSION if self.is_contacts else SCHEMA_VERSION


def _fail(message: str) -> NoReturn:
    typer.echo(f"Error: {message}", err=True)
    raise typer.Exit(code=1)


def _store_kind(name: str) -> str | None:
    """``contacts`` / ``niche`` for valid contacts store names, else None."""
    if not STORE_NAME_RE.match(name):
        return None
    if name == CONTACTS_STORE:
        return "contacts"
    return "niche" if name.startswith(f"{CONTACTS_STORE}_") else None


def _store_paths(settings: Settings, name: str) -> dict[str, Path]:
    return {
        "sqlite": settings.sqlite_dir / f"{name}.db",
        "duckdb": settings.duckdb_dir / f"{name}.duckdb",
    }


def _template_db_path(settings: Settings, template: str) -> Path:
    """Resolve an existing template DB; rejects unknown names (and path tricks)."""
    if not TEMPLATE_NAME_RE.match(template) or template not in list_templates(
        settings.templates_dir
    ):
        _fail(f"unknown template {template!r}")
    path = settings.sqlite_dir / f"{template}.db"
    if not path.is_file():
        _fail(f"no database for template {template!r} at {path}")
    return path


def _resolve_target(
    settings: Settings, template: str | None, store: str | None, backend: str | None
) -> _DbTarget:
    """Exactly one of -t/--store; store names are validated and must already exist."""
    if (template is None) == (store is None):
        _fail("pass exactly one of -t/--template or --store")
    if template is not None:
        if backend is not None:
            _fail("--backend applies only to --store")
        return _DbTarget("template", template, _template_db_path(settings, template), "sqlite")
    assert store is not None
    kind = _store_kind(store)
    if kind is None:
        _fail(
            f"invalid store name {store!r}; expected 'contacts' or 'contacts_<slug>' "
            "(lowercase letters, digits, '_' and '-')"
        )
    paths = _store_paths(settings, store)
    if backend is not None:
        chosen = backend.strip().lower()
        if chosen not in _STORE_BACKENDS:
            _fail(f"unsupported backend {backend!r}; choose sqlite or duckdb")
        if not paths[chosen].is_file():
            _fail(f"no {chosen} database for store {store!r} at {paths[chosen]}")
        return _DbTarget(kind, store, paths[chosen], chosen)
    existing = [name for name in _STORE_BACKENDS if paths[name].is_file()]
    if not existing:
        _fail(
            f"no database for store {store!r} (looked for {paths['sqlite']} and {paths['duckdb']})"
        )
    if len(existing) > 1:
        _fail(f"store {store!r} exists for both sqlite and duckdb; pass --backend")
    return _DbTarget(kind, store, paths[existing[0]], existing[0])


def _contacts_store_targets(settings: Settings) -> list[_DbTarget]:
    """Every contacts/niche store file under SQLITE_DIR and DUCKDB_DIR.

    A SQLite file whose stem is a template name (for example a template called
    ``contacts_x``) is that template's DB, not a contacts store, as in ``db list``.
    """
    templates = set(list_templates(settings.templates_dir))
    found: list[_DbTarget] = []
    for backend, folder, suffix in (
        ("sqlite", settings.sqlite_dir, ".db"),
        ("duckdb", settings.duckdb_dir, ".duckdb"),
    ):
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob(f"*{suffix}")):
            if backend == "sqlite" and path.stem in templates:
                continue
            kind = _store_kind(path.stem)
            if kind is not None and path.is_file():
                found.append(_DbTarget(kind, path.stem, path, backend))
    return found


def _open_contacts_store(target: _DbTarget, settings: Settings) -> ContactRepository:
    if target.backend == "duckdb":
        return DuckDBContactStore(target.path, backup_dir=settings.backup_dir)
    return ContactStore(target.path, backup_dir=settings.backup_dir)


def _connect_read_only(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _connect_target_read_only(target: _DbTarget) -> Any:
    """Read-only connection (sqlite3 or duckdb); rows support index access."""
    if target.backend == "duckdb":
        try:
            return duckdb.connect(str(target.path), read_only=True)
        except duckdb.Error as exc:
            _fail(f"cannot open {target.path} read-only: {str(exc).splitlines()[0]}")
    return _connect_read_only(target.path)


def _table_names(conn: Any, target: _DbTarget) -> list[str]:
    if target.backend == "duckdb":
        sql = (
            "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database() "
            "AND schema_name = 'main' ORDER BY table_name"
        )
    else:
        sql = (
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
    return [str(row[0]) for row in conn.execute(sql).fetchall()]


def _schema_version(conn: Any, target: _DbTarget) -> int:
    if target.backend == "duckdb":
        return duckdb_schema_version(conn)
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _file_size(path: Path) -> int:
    wal = path.with_name(path.name + ("-wal" if path.suffix == ".db" else ".wal"))
    return path.stat().st_size + (wal.stat().st_size if wal.is_file() else 0)


def _fmt_size(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{int(size)} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{num_bytes} B"  # pragma: no cover


def _read_target_lease(conn: Any, target: _DbTarget, tables: list[str]) -> dict[str, str] | None:
    if target.backend == "duckdb":
        return read_lock_file(target.path)
    return read_run_lease(conn) if "meta" in tables else None


_DB_ERRORS = (sqlite3.DatabaseError, duckdb.Error)


@db_app.command("check")
def db_check_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
) -> None:
    """Integrity, foreign-key, WAL checkpoint, and schema-version check (exit 1 on any problem).

    DuckDB stores get a read-only open, a row count of every table, and the
    schema-version check (DuckDB has no integrity_check/foreign_key_check pragma).
    """
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    if target.backend == "duckdb":
        report = check_duckdb_store(target.path, expected_version=target.code_version)
    else:
        report = check_database(target.path, expected_version=target.code_version)
    label = target.name
    typer.echo(
        f"{label}: {target.path} size={_fmt_size(report.size_bytes)} "
        f"schema_version={report.user_version} integrity={report.integrity or 'n/a'}"
    )
    if not report.ok:
        for problem in report.problems:
            typer.echo(f"  PROBLEM: {problem}", err=True)
        typer.echo(f"{label}: database check FAILED", err=True)
        raise typer.Exit(code=1)
    typer.echo(f"{label}: database check OK")


@db_app.command("stats")
def db_stats_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
) -> None:
    """Row counts, active vs delisted rows, size, schema version, run lock, last 5 runs."""
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    size = _file_size(target.path)
    conn = _connect_target_read_only(target)
    try:
        version = _schema_version(conn, target)
        tables = _table_names(conn, target)
        typer.echo(f"Database: {target.path}")
        typer.echo(
            f"Size: {_fmt_size(size)}  Schema version: {version} (code: {target.code_version})"
        )
        typer.echo("")
        typer.echo(f"{'table':<20} {'rows':>10}")
        for table in tables:
            count = int(conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
            typer.echo(f"{table:<20} {count:>10}")
        item_tables = ("contacts", "companies") if target.is_contacts else ("clean_items",)
        present = [table for table in item_tables if table in tables]
        if present:
            typer.echo("")
        for table in present:
            active, delisted = conn.execute(
                "SELECT COALESCE(SUM(CASE WHEN is_active=1 THEN 1 ELSE 0 END), 0), "
                "COALESCE(SUM(CASE WHEN is_active=0 THEN 1 ELSE 0 END), 0) "
                f'FROM "{table}"'
            ).fetchone()
            typer.echo(f"{table}: active={int(active)} delisted={int(delisted)}")
        if "meta" in tables:
            lease = _read_target_lease(conn, target, tables)
            if lease is None:
                typer.echo("run_lock: none")
            else:
                typer.echo(
                    f"run_lock: run={lease.get('run_id')} owner={lease.get('owner')} "
                    f"expires={lease.get('expires_at_utc')}"
                )
        if "runs" in tables:
            rows_col = "contacts_clean" if target.is_contacts else "rows_clean"
            typer.echo("")
            typer.echo("Last 5 runs:")
            typer.echo(f"{'run_id':<44} {'status':<13} {'rows':>6}  started_at_utc")
            for row in conn.execute(
                f"SELECT run_id, status, {rows_col}, started_at_utc FROM runs "
                "ORDER BY started_at_utc DESC, run_id DESC LIMIT 5"
            ).fetchall():
                typer.echo(f"{row[0]:<44} {row[1]:<13} {int(row[2]):>6}  {row[3]}")
    except _DB_ERRORS as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        conn.close()


@db_app.command("history")
def db_history_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
    canonical_id: str = typer.Option(
        ..., "--id", help="canonical_id of the item (contacts: contact id or company domain)."
    ),
) -> None:
    """Show one item's change_history rows in time order (read-only)."""
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    conn = _connect_target_read_only(target)
    try:
        rows = conn.execute(
            "SELECT detected_at_utc, run_id, change_type, field_name, old_value, new_value "
            "FROM change_history WHERE canonical_id=? ORDER BY detected_at_utc ASC, id ASC",
            (canonical_id,),
        ).fetchall()
    except _DB_ERRORS as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    finally:
        conn.close()
    if not rows:
        typer.echo(f"No change history for {canonical_id!r} in {target.name}.")
        return
    typer.echo(f"Change history for {canonical_id!r} ({len(rows)} rows):")
    for row in rows:
        typer.echo(f"{row[0]}  {row[2]:<9} {row[3]}: {row[4]!r} -> {row[5]!r}  (run {row[1]})")


@db_app.command("backup")
def db_backup_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
    keep: int = typer.Option(
        DEFAULT_BACKUP_KEEP, "--keep", min=1, help="Backups to keep for this database."
    ),
) -> None:
    """Consistent copy into the backup dir (SQLite backup API / DuckDB COPY FROM DATABASE)."""
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    now = datetime.now(UTC)
    suffix = ".duckdb" if target.backend == "duckdb" else ".db"
    dest = settings.backup_dir / backup_name(target.name, now, suffix=suffix)
    try:
        if target.backend == "duckdb":
            written = backup_duckdb_file(target.path, dest)
        else:
            conn = _connect_read_only(target.path)
            try:
                written = backup_database(conn, dest)
            finally:
                conn.close()
    except _DB_ERRORS as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    removed = prune_backups(settings.backup_dir, target.name, keep, suffix=suffix)
    typer.echo(f"Backup written: {written}")
    typer.echo(f"Pruned {len(removed)} old backup(s); keeping {keep}.")


@db_app.command("migrate")
def db_migrate_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
) -> None:
    """Apply pending schema migrations now (they also run automatically on open)."""
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    result: MigrationResult | None
    try:
        if target.is_contacts:
            opened = _open_contacts_store(target, settings)
            result = getattr(opened, "migration_result", None)
            opened.close()
        else:
            with StateDB(target.path, backup_dir=settings.backup_dir, recover_on_open=False) as db:
                result = db.migration_result
    except (SchemaTooNewError, RunLockedError, *_DB_ERRORS) as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    if result is None:  # pragma: no cover - every store records a result
        raise typer.Exit(code=1)
    label = target.name
    if not result.applied:
        typer.echo(f"{label}: schema already at version {result.to_version}; nothing to do.")
        return
    typer.echo(f"{label}: migrated schema v{result.from_version} -> v{result.to_version}")
    for step in result.applied:
        typer.echo(f"  applied {step}")
    if result.backup_path is not None:
        typer.echo(f"  pre-migration backup: {result.backup_path}")


def _describe_db(target: _DbTarget) -> tuple[str, str]:
    """(schema version, last run start) for ``db list``; never raises."""
    try:
        if target.backend == "duckdb":
            conn: Any = duckdb.connect(str(target.path), read_only=True)
        else:
            conn = _connect_read_only(target.path)
    except _DB_ERRORS as exc:
        busy = "lock" in str(exc).lower() or "another process" in str(exc).lower()
        return ("busy" if busy else "error"), "-"
    try:
        version = str(_schema_version(conn, target))
        last = "-"
        if "runs" in _table_names(conn, target):
            row = conn.execute("SELECT MAX(started_at_utc) FROM runs").fetchone()
            last = str(row[0]) if row is not None and row[0] is not None else "-"
        return version, last
    except _DB_ERRORS:
        return "error", "-"
    finally:
        conn.close()


@db_app.command("list")
def db_list_cmd() -> None:
    """Every Silver DB under SQLITE_DIR and DUCKDB_DIR: kind, backend, size, schema, last run."""
    settings = _load_settings()
    templates = set(list_templates(settings.templates_dir))
    targets: list[_DbTarget] = []
    for backend, folder, suffix in (
        ("sqlite", settings.sqlite_dir, ".db"),
        ("duckdb", settings.duckdb_dir, ".duckdb"),
    ):
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob(f"*{suffix}")):
            if not path.is_file():
                continue
            stem = path.stem
            if backend == "sqlite" and stem in templates:
                kind = "template"
            else:
                kind = _store_kind(stem) or "other"
            targets.append(_DbTarget(kind, stem, path, backend))
    if not targets:
        typer.echo(f"No Silver databases under {settings.sqlite_dir} or {settings.duckdb_dir}.")
        return
    typer.echo(f"{'kind':<9} {'backend':<7} {'name':<32} {'size':>10} {'schema':>6}  last_run_utc")
    for target in targets:
        version, last = _describe_db(target)
        typer.echo(
            f"{target.kind:<9} {target.backend:<7} {target.name:<32} "
            f"{_fmt_size(_file_size(target.path)):>10} {version:>6}  {last}"
        )


def _echo_lease(lease: dict[str, str], live: bool) -> None:
    typer.echo(
        f"run_lock: run={lease.get('run_id')} acquired={lease.get('acquired_at_utc')} "
        f"expires={lease.get('expires_at_utc')} owner={lease.get('owner')} "
        f"({'LIVE' if live else 'expired'})"
    )


@db_app.command("unlock")
def db_unlock_cmd(
    template: str | None = _TEMPLATE_OPT,
    store: str | None = _STORE_OPT,
    backend: str | None = _BACKEND_OPT,
    force: bool = typer.Option(
        False, "--force", help="Also clear a live, unexpired lock (only if that run is dead)."
    ),
) -> None:
    """Show the run lock; clear it when expired, or with --force when still live."""
    settings = _load_settings()
    target = _resolve_target(settings, template, store, backend)
    now = datetime.now(UTC)
    label = target.name
    live = False
    if target.backend == "duckdb":
        lease = read_lock_file(target.path)
        if lease is None:
            typer.echo(f"{label}: no run lock held.")
            return
        live = lease_is_live(lease, now)
        _echo_lease(lease, live)
        if live and not force:
            _fail(
                f"{label}: the lock is live; refusing to clear it. Wait for the run to finish "
                "or, if that process is dead, rerun with --force."
            )
        clear_lock_file(target.path)
    else:
        try:
            conn = sqlite3.connect(
                f"{target.path.resolve().as_uri()}?mode=rw", uri=True, isolation_level=None
            )
        except sqlite3.DatabaseError as exc:
            _fail(str(exc))
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            has_meta = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'"
            ).fetchone()
            sqlite_lease: dict[str, str] | None = None
            if has_meta is not None:
                conn.execute("BEGIN IMMEDIATE")
                sqlite_lease = read_run_lease(conn)
                if sqlite_lease is not None:
                    live = lease_is_live(sqlite_lease, now)
                    _echo_lease(sqlite_lease, live)
                if sqlite_lease is None or (live and not force):
                    conn.execute("ROLLBACK")
                else:
                    conn.execute("DELETE FROM meta WHERE key=?", (RUN_LOCK_KEY,))
                    conn.execute("COMMIT")
        except sqlite3.DatabaseError as exc:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            conn.close()
            _fail(str(exc))
        conn.close()
        if sqlite_lease is None:
            typer.echo(f"{label}: no run lock held.")
            return
        if live and not force:
            _fail(
                f"{label}: the lock is live; refusing to clear it. Wait for the run to finish "
                "or, if that process is dead, rerun with --force."
            )
    if live:
        logger.warning("run_lock_force_cleared", db=str(target.path))
        typer.echo(
            f"WARNING: {label}: forcibly cleared a LIVE run lock. If that run is still "
            "running, two runs can now write to this database.",
            err=True,
        )
    else:
        typer.echo(f"{label}: cleared expired run lock.")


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
