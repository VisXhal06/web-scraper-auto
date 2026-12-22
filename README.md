# Scrape Excel Pipeline

Zero-cost automated web scraping -> deterministic cleaning and validation -> per-template SQLite -> DuckDB/Polars -> formula-safe Excel and multi-format delivery.

> **New teammate? Start with [docs/10_team_onboarding.md](docs/10_team_onboarding.md)** (setup, branch workflow, task recipes, troubleshooting).

- Runtime cost: **Rs 0**. The pipeline is deterministic Python with **0 LLM calls**; OpenCode/free models are build-time maintenance tools only.
- Python 3.13 managed by `uv`. HTTP uses `curl_cffi` with Chrome impersonation, `lxml.html` for HTML, `protego` for robots.txt.
- Storage: per-template SQLite Silver DB (WAL + STRICT), optional DuckDB backend for the contacts pipeline, compressed Bronze snapshots, atomic Gold exports.

## Quick start

```powershell
# Install runtime + dev tools (offline tests)
uv sync

# Optional extras
uv sync --extra ods   # ODS export/convert
uv sync --extra ui    # Streamlit selector UI

# Inspect templates
uv run scrape-tool list-templates

# Run a fully offline demo (no network) for every built-in template
uv run scrape-tool run -t ecommerce --offline-dir tests\fixtures\books --formats xlsx,csv
uv run scrape-tool run -t jobs      --offline-dir tests\fixtures\jobs  --formats xlsx,csv,parquet
uv run scrape-tool run -t b2b_leads --offline-dir tests\fixtures\leads --formats xlsx,csv

# Contact enrichment demo (offline)
uv run scrape-tool contacts --catalog tests\fixtures\contacts\companies.catalog.txt --offline-fixtures tests\fixtures\contacts --formats xlsx,csv
```

Gold outputs are written to `data/gold/<template>/`:

- `data/gold/ecommerce/ecommerce_catalog.xlsx` (5 tabs) and `.csv`
- `data/gold/jobs/jobs_catalog.xlsx`, `.csv`, `.parquet`
- `data/gold/b2b_leads/b2b_leads_catalog.xlsx`, `.csv`
- `data/gold/contacts/contacts_catalog.xlsx` (5 tabs) and `.csv`

Live runs use the same command without `--offline-dir`:

```powershell
uv run scrape-tool run -t ecommerce --max-pages 2 --formats xlsx,csv
```

`jobs` and `b2b_leads` currently point at placeholder `*.example.test` domains, so they only produce rows in offline fixture mode until a real target is configured.

### CLI reference

| Command | Purpose |
| --- | --- |
| `scrape-tool run` | Fetch -> Bronze -> clean/validate -> Silver SQLite -> Gold export. Flags: `-t/--template`, `-k/--keywords`, `-s/--sites`, `-f/--formats`, `--max-pages`, `--offline-dir`, `--dry-run`, `--config` |
| `scrape-tool contacts` | Enrich a company CSV with own-site organisational emails/phones. Flags: `--catalog`, `--limit`, `-f/--formats`, `--offline-fixtures`, `--dry-run`, `--backend sqlite\|duckdb`, `--config` |
| `scrape-tool find NICHE` | Search the web for a niche via Serper (default, 2,500 free queries) or Brave Search API (key in `.env` as `SEARCH_API_KEY`), build a company catalog, then run the contacts pipeline into `data/gold/contacts/<slug>/`. Flags: `--location`, `--query` (repeatable), `--limit 30`, `--pages 3` (search requests, max 10), `--country IN`, `-f/--formats`, `--backend`, `--offline-search-fixtures`, `--offline-fixtures`, `--dry-run`, `--config` |
| `scrape-tool select` | Interactive questionary picker for template, keyword groups, keywords, sites, formats, confirm |
| `scrape-tool convert` | Convert `.xlsx/.xls/.xlsb/.ods/.csv/.tsv/.parquet/.json/.jsonl` to any supported output format; `--sheet`, `-o/--output` |
| `scrape-tool new-template <name>` | Scaffold `templates/<name>/` from `_starter_template` |
| `scrape-tool list-templates` | List valid templates and enabled source counts |
| `scrape-tool prune` | Prune Bronze partitions, completed queue rows, dead letters, old change history, quarantine, delisted items, and runs; VACUUM if due. Without `-t` it also prunes every contacts store (`contacts`, `contacts_<slug>`), skipping locked ones. Optional `-t`, `--bronze-days`, `--queue-days`, `--dlq-days` |
| `scrape-tool db list` | Read-only: every Silver DB (templates, `contacts`, niche `contacts_<slug>`; SQLite and DuckDB) with kind, size, schema version, last run |
| `scrape-tool db check -t X` | Silver DB health check: integrity, foreign keys, WAL checkpoint, schema version; exit 1 on any problem |
| `scrape-tool db stats -t X` | Read-only: row counts, active vs delisted, size, schema version, run lock, last 5 runs |
| `scrape-tool db history -t X --id ID` | Read-only: one item's change history in time order |
| `scrape-tool db backup -t X [--keep 5]` | Consistent copy to `data/backups/<name>-<UTC ts>.db` (`.duckdb` for DuckDB stores), keep the newest N |
| `scrape-tool db migrate -t X` | Apply pending schema migrations now and print from/to versions |
| `scrape-tool db unlock -t X [--force]` | Show the run lock; clear it when expired, or when live only with `--force` |
| `--store NAME` | Use instead of `-t X` on any `db` command above to target a contacts store (`contacts` or `contacts_<slug>`); add `--backend sqlite\|duckdb` only if both files exist |

Optional local UI:

```powershell
uv sync --extra ui
uv run streamlit run app.py
```

## Architecture

```text
templates/<name>/            one folder per vertical: template.yaml, schema.py, adapters/*.py
config/targets.yaml          global keyword groups, formats, limits, defaults
src/scrape_excel_pipeline/
  cli.py                     Typer CLI (run, select, convert, new-template, list-templates, prune, db)
  config.py                  Settings from targets.yaml, .env, env vars
  models.py                  ParseOutcome, CleanRecord (Pydantic v2, extra="allow"), canonical_id/row_hash
  templates_engine.py        template loading, adapter importing, scaffolding
  core/
    fetcher.py               PoliteFetcher (curl_cffi, SSRF, robots, pacing, retries) + FixtureFetcher
    frontier.py              seed URLs, allowlists, sitemap parsing, per-source page caps
    html_doc.py              BOM/XML-safe lxml HTML parser (shared by adapters)
    cleaner.py               ftfy/NFKC text, Decimal prices, anchored dates, E.164 phones, URLs
    validator.py             Pydantic row gate/quarantine, RapidFuzz dedupe, Pandera contract, recall gate
    runner.py                PipelineRunner orchestration and gate-abort semantics
    exporter.py              XlsxWriter 5-tab workbook, CSV/TSV/JSON/JSONL/Parquet/ODS, converter
  contacts/                  company CSV -> own-site contacts, PII edge policy, SQLite/DuckDB, Gold
    catalog.py               CSV ingestion, URL normalization, domain dedupe
    extract.py               deterministic email/phone extraction with provenance
    classifier.py            transparent weighted IT-relevance classifier
    policy.py                role-mailbox PII policy and encoded-email redaction
    runner.py                ContactsRunner orchestration, crawl bounds, recall gate
    repository.py            ContactRepository protocol shared by storage backends
    storage.py               shared store logic + default SQLite schema/UPSERT/history/delisting
    storage_duckdb.py        optional DuckDB backend (same schema semantics, --backend duckdb)
    export.py                5-tab Gold workbook and tabular bundle
  storage/
    state_db.py              per-template SQLite schema + migrations, UPSERT, queue, history, retention, run lock, VACUUM
    sqlite_ops.py            shared SQLite helpers: migration runner, backups, health check, run lease
    bronze.py                gzip JSONL Bronze append/read/prune
tests/                       fully offline tests + saved HTML/JSON fixtures
docs/                        reference guides 01-10 (see below)
```

Data layout:

| Layer | Location | Retention |
| --- | --- | --- |
| Bronze | `data/bronze/<template>/dt=YYYY-MM-DD/raw.jsonl.gz` | `BRONZE_RETENTION_DAYS` (7), pruned only after a successful run |
| Silver | `data/silver/<template>.db` | Long-lived; queue 14 d, dead letters 30 d, quarantine 30 d, delisted items 90 d, runs 90 d (recall baseline always kept), change history 180 d, weekly VACUUM |
| Contacts Silver | `data/silver/contacts*.db` or `data/duckdb/contacts*.duckdb` (`--backend duckdb`) | Long-lived; versioned, one run at a time per store, same retention as template DBs after each successful run (dead letters/quarantine 30 d, delisted 90 d, runs 90 d, history 180 d) |
| Backups | `data/backups/<template>-*.db` | Pre-migration and `db backup` copies; newest 5 per template |
| Gold | `data/gold/<template>/<base>.<ext>` | Latest validated snapshot; written atomically and untouched on failed/aborted runs |

Raw HTML/JSON is never stored in SQLite. Each template owns one SQLite file so jobs, leads, and ecommerce never contend or share schema migrations. All tables are `STRICT`; connections set `journal_mode=WAL`, `foreign_keys=ON`, `busy_timeout=5000`. Clean rows are UPSERTed on `canonical_id`; per-field changes append to `change_history`; invalid rows go to `quarantine_log`; permanent failures go to `dead_letter_queue`. The schema is versioned with `PRAGMA user_version` and upgraded by additive migrations on open (backup first). Only one run per template can hold the run lock at a time. The `contacts` pipeline keeps SQLite as its default and also offers a DuckDB backend (`data/duckdb/contacts.duckdb`) with the same tables and semantics, selected with `--backend duckdb` or `CONTACTS_BACKEND=duckdb`. See [docs/01_database_architecture.md](docs/01_database_architecture.md).

### Runtime flow

1. **Fetch**: validate every URL and redirect hop as public HTTP/HTTPS with DNS resolution; enforce robots.txt (`protego`, 24 h cache, fail closed on errors/401/403/5xx, allow 404); per-domain randomized pacing (default 1.5 s floor); retry only transient errors (network/timeout/429/5xx/soft-block) with backoff and `Retry-After` capped at 120 s; permanent errors and SSRF/robots denials go straight to the dead-letter queue. HTTP 200 soft-block pages are detected in the first 8 KB.
2. **Bronze**: append raw pages and metadata to gzip JSONL.
3. **Parse**: adapters are pure functions `parse(body, url, fetched_at_utc, content_type) -> ParseOutcome(records, next_urls)`. JSON-LD/JSON is preferred over HTML selectors; HTML uses `core/html_doc.py::parse_html_document`. `selectolax` was removed because it is blocked by Application Control.
4. **Clean & validate**: `ftfy.fix_text` -> `html.unescape` -> NFKC -> strip XML-illegal control bytes -> strip invisible Unicode (keeping ZWJ `U+200D`) -> collapse whitespace -> null sentinels to `None`. Prices use `Decimal` with Indian 2-2-3 grouping and Lakh/Crore scaling; dates use `dateparser` anchored to `fetched_at_utc` in UTC; phones normalize to E.164. The Pydantic row gate sends invalid rows to quarantine. RapidFuzz `WRatio` dedupe (threshold 92, blocking key = first 3 normalized title chars). Pandera lazy contract (`lazy=True`) plus 99% fill-rate floor.
5. **Recall gate**: abort when clean rows are empty or drop > 25% versus the 7-day median baseline of successful runs (only when a baseline exists). An exact 25% drop passes. On `aborted_gate`, Silver and Gold are not modified; previous Gold files remain byte-identical.
6. **Silver & Gold**: UPSERT valid rows, append history/quarantine, delist only for sources whose crawl completed (at least one page, no failures, below page cap) after `delist_after_misses` consecutive misses. Export Gold atomically.

### Built-in templates

| Template | Source | Fixture | Defaults | Keyword filter |
| --- | --- | --- | --- | --- |
| `ecommerce` | books.toscrape.com HTML catalog | `tests/fixtures/books` | GBP, DMY, max_pages 3, output `ecommerce_catalog` | off |
| `jobs` | JSON-LD `JobPosting` HTML | `tests/fixtures/jobs` | USD, MDY, max_pages 2, output `jobs_catalog` | on |
| `b2b_leads` | Directory JSON API | `tests/fixtures/leads` | INR, DMY, max_pages 3, output `b2b_leads_catalog` | on |
| `_starter_template` | Example scaffold for `new-template` | - | INR, DMY | off |

Add a template in six steps:

1. `uv run scrape-tool new-template real_estate`
2. Recon: look for JSON/JSON-LD/hidden API endpoints before HTML selectors; never scrape behind logins/paywalls; drop PII at the edge.
3. Edit `template.yaml`, `schema.py`, `adapters/<site>.py`.
4. Save one real page and a `manifest.json` (exact URL -> file) into `tests/fixtures/<name>/`; add adapter/runner tests.
5. Run offline `uv run scrape-tool run -t real_estate --offline-dir tests\fixtures\<name>`, then a small live run.
6. Inspect all five workbook tabs and run the full gate list.

See [docs/02_templates_and_scraping.md](docs/02_templates_and_scraping.md).

### Company contact enrichment

`scrape-tool contacts` reads a CSV with `company_name`, `company_website`, and
`website_title`, normalizes and deduplicates websites by domain, and crawls each
company's own public site for organisational contact points:

- Role/department emails only, on the company's own registrable root. Personal
  and foreign-domain addresses are dropped before Bronze, Silver, logs, or
  export; only unique counts are kept.
- Validated E.164 phone and WhatsApp numbers, with negative-context gates for
  invoice, GST, order, and similar numbers.
- A transparent `IT_RELEVANT` / `NON_IT` / `UNCERTAIN` label with matched
  evidence, using boundary-aware weighted cues rather than substring matching.

The crawler uses the same `PoliteFetcher` as the templates: SSRF validation on
every hop, fail-closed robots.txt, per-domain pacing, transient-only retries,
and soft-block detection. It fetches the homepage plus at most 3 same-site
contact/about pages, skips team and profile pages, and rejects redirects onto
social or directory hosts.

Outputs go to `data/silver/contacts.db` (default SQLite) or
`data/duckdb/contacts.duckdb` when `--backend duckdb` or
`CONTACTS_BACKEND=duckdb` is selected, plus
`data/gold/contacts/contacts_catalog.{xlsx,csv,...}`. The workbook has the same
five formula-safe tabs. A recall gate prevents a run from overwriting previous
Gold files when clean contacts are empty or drop more than 25% below the 7-day
median. Both backends share the same schema, UPSERT, history, and delisting
semantics; see [docs/06_contacts_and_pii.md](docs/06_contacts_and_pii.md) for
backend selection and DuckDB limitations.

See [docs/06_contacts_and_pii.md](docs/06_contacts_and_pii.md) for the full PII
policy, CSV rules, and CLI reference.

### Niche discovery

`scrape-tool find "IT companies" --location Ahmedabad` searches the web with a
search API, keeps company websites (directories, social, job boards,
listings and media are dropped; duplicates collapse by root domain), writes the
catalog to `data/discovery/<slug>/`, and runs the contacts pipeline on it. Gold
files land in `data/gold/contacts/<slug>/` and only hold that niche's companies.
Each niche has its own Silver store (`data/silver/contacts_<slug>.db`), so niche
and base `contacts` runs never delist or export each other's companies. Put the key in `.env` as
`SEARCH_API_KEY` (never in YAML or prompts). `SEARCH_PROVIDER=serper` (default)
includes 2,500 free Google queries without a card; `SEARCH_PROVIDER=brave` bills
$5 per 1,000 requests with $5 free credit monthly. A default run uses at most 3
requests (`--pages`). Use `--dry-run` to review the catalog before crawling. See
[docs/06_contacts_and_pii.md](docs/06_contacts_and_pii.md#niche-discovery-scrape-tool-find).

## Excel and export safety

Gold `.xlsx` workbooks are written with XlsxWriter using `strings_to_formulas=False`, `strings_to_urls=False`, `strings_to_numbers=False`, `nan_inf_to_errors=True`, and five tabs: `Clean_Data`, `Change_Log`, `Summary_KPIs`, `Quality_Report`, `Quarantine_Log`.

- Every string cell is sanitized for OWASP CWE-1236: leading `=`, `+`, `-`, `@`, tab, CR, LF, and full-width variants are prefixed with `'`; DDE/HYPERLINK/WEBSERVICE patterns are also neutralized.
- XML 1.0 illegal bytes are stripped; cells are capped at 32,767 characters and 253 newlines.
- IDs, SKUs, source URLs, and phone columns are written with Excel Text format `@` to avoid 15-digit truncation and leading-zero loss.
- UTC timezone info is stripped from datetimes before export.
- Writes go to `.tmp` then `os.replace()`; `.xls` is never written.

Other formats: `.csv` (UTF-8 BOM, `Clean_Data`), `.tsv` (UTF-8 BOM), `.parquet` (zstd), `.json`, `.jsonl`, and optional `.ods` (`uv sync --extra ods`). `scrape-tool convert` reads `.xlsx/.xls/.xlsb/.ods/.csv/.tsv/.parquet/.json/.jsonl` and writes any supported format. See [docs/04_export_and_conversion.md](docs/04_export_and_conversion.md).

## Automation and team workflow

- `.github/workflows/ci.yml`: on every pull request and on pushes to `main`/`development`, runs `uv sync --frozen --extra ods`, `ruff check`, `ruff format --check`, `mypy src tests`, and offline `pytest --record-mode=none`. Permissions: `contents: read`.
- `.github/workflows/daily_scrape.yml`: daily 06:00 Asia/Kolkata schedule plus manual `workflow_dispatch` inputs (`template` - currently `ecommerce` only, `keyword_group`, `custom_keywords`, `formats`); runs the same gates, restores Silver state, runs the live scrape, uploads Silver state (30 days) and Gold artifacts (14 days). No LLM/paid calls in CI.
- Silver persistence: `data/silver/<template>.db` is carried between runs as the `silver-<template>` artifact. Before the scrape, the workflow scans the last 20 successful runs on the same branch and downloads the newest one (empty DB on first run). After the scrape, `scrape-tool db check` verifies integrity, foreign keys, and schema version and checkpoints the WAL. The DB is uploaded only if both `scrape-tool run` (nonzero on `aborted_gate` or errors) and `db check` succeeded. This keeps the recall baseline, `Change_Log`, and delisting working in production.
- Alerts: set the `ALERT_WEBHOOK_URL` repository secret; the scrape step receives it as env `ALERT_WEBHOOK_URL`.
- `AGENTS.md`: shared rules for uv gates, pure adapters, compliance, data quality, Excel safety, and repo hygiene.
- `opencode.jsonc`: OpenCode V2 config pinned to `opencode/deepseek-v4.1-flash-free`; denies reads of `.env`/`*.env.*` while allowing `.env.example`; Playwright MCP disabled by default, Context7 MCP enabled.
- `.opencode/agents/reviewer.md`: read-only `@reviewer` subagent for security, compliance, data-quality, and test review before PRs into `development`.
- `.env.example`: documents optional variables; pipeline works with an empty `.env`. Only the blank example is committed; `.env`, `data/`, databases, and generated outputs are gitignored.

See [docs/05_opencode_team_and_env.md](docs/05_opencode_team_and_env.md).

## Quality gates

Run after every code change (and before any PR):

```powershell
uv run ruff check .
uv run ruff format --check .
uv run python -m mypy src tests
uv run python -m pytest --record-mode=none
```

`python -m` is used locally because Windows Application Control blocks the `pytest.exe`/`mypy.exe` launchers; `ci.yml` runs the same gates on Linux. All tests are strictly offline (saved fixtures and fake transports; never live network). `@reviewer` review is required before merging to `development`; after human review, merge to `main`.

## Documentation

- [docs/01_database_architecture.md](docs/01_database_architecture.md) - per-template SQLite schema, WAL/STRICT setup, hybrid JSON extras, row_hash change detection, retention/VACUUM, DuckDB bridge.
- [docs/02_templates_and_scraping.md](docs/02_templates_and_scraping.md) - template pack layout, adapter contract, URL frontier, PoliteFetcher SSRF/robots/pacing/retries, keyword filtering, fixtures.
- [docs/03_cleaning_and_validation.md](docs/03_cleaning_and_validation.md) - deterministic cleaning, Decimal prices, anchored dates, Pydantic quarantine, RapidFuzz dedupe, Pandera contract, recall gate.
- [docs/04_export_and_conversion.md](docs/04_export_and_conversion.md) - five-tab workbook, OWASP CWE-1236 defenses, format matrix, converter, atomic writes.
- [docs/05_opencode_team_and_env.md](docs/05_opencode_team_and_env.md) - operating rhythm, OpenCode V2 config, `.env` rules, free GitHub Actions automation, Streamlit UI.
- [docs/06_contacts_and_pii.md](docs/06_contacts_and_pii.md) - company CSV enrichment, crawl bounds, role-mailbox PII policy, encoded-email redaction, `find` niche discovery (Serper/Brave Search), CLI.
- [docs/07_script_audit_and_scores.md](docs/07_script_audit_and_scores.md) - audit of the two downloaded scripts, benchmark evidence, scoring rubric, and replacement mapping.
- [docs/08_runbook_commands.md](docs/08_runbook_commands.md) - copy-paste PowerShell runbook for this PC: niche catalog, dry run, live contacts runs, clean-data formats, re-run semantics, new niches, maintenance.
- [docs/09_scoring.md](docs/09_scoring.md) - `scrape-tool score`: grade a Gold export against a reference CSV, read the misses workbook, and run the extraction redesign loop.
- [docs/10_team_onboarding.md](docs/10_team_onboarding.md) - start here as a new teammate: day-1 setup, branch/PR workflow, step-by-step task recipes, routines, hard rules, troubleshooting table, glossary.

## Challenges and key decisions

- **Zero-cost, deterministic runtime**: all extraction/cleaning/validation is rule-based Python; no LLM calls, no paid APIs, works with an empty `.env`.
- **Application Control removed `selectolax`**: replaced with `lxml.html` plus a shared `parse_html_document` helper that strips BOM/XML declarations to prevent currency-glyph mojibake. Pure-Python mypy keeps the toolchain portable.
- **SSRF + compliance by default**: every URL and redirect hop is DNS-validated for public HTTP(S) only; robots failures are fail-closed; pacing and transient-only retries prevent hammering sites; soft blocks are detected before parsing.
- **Never lose yesterday's data**: gate aborts happen before Silver/Gold writes; all exports are atomic; delisting only runs for completed sources (never capped or failed crawls).
- **Real-world messy data**: Indian Lakh/Crore prices, grouped commas, mojibake, invisible characters (keeping ZWJ), null sentinels, relative dates, and E.164 phones are handled deterministically and covered by offline tests.
- **Spreadsheet security**: formula/DDE injection sanitization, text-formatted IDs, XML control-byte stripping, cell length/newline caps, and XlsxWriter conversion flags disabled.
- **Offline-first testing and CI**: fake transports and saved fixtures exercise the full Bronze -> Silver -> Gold path and failure modes without touching the network.
- **OpenCode V2 config**: permissions are an ordered rule list (last match wins) and agents are Markdown with YAML frontmatter; these were verified against current OpenCode docs before writing `opencode.jsonc` and `.opencode/agents/reviewer.md`.
