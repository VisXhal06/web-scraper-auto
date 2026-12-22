# 08 - Runbook: Run the Scraper and Get Clean Data

Copy-paste PowerShell commands for this PC. Run everything from the project
root `D:\webscrapingtool`. On this machine Application Control blocks the
`scrape-tool.exe` launcher, so every command uses
`uv run python -m scrape_excel_pipeline.cli` instead. On Linux/CI the same
commands work with `uv run scrape-tool`.

New teammate? Read [10_team_onboarding.md](10_team_onboarding.md) first for
setup, the branch/PR workflow, task recipes and troubleshooting. This runbook
holds the owner's PC-specific paths and long-running contacts commands.

## 1. One-time setup

```powershell
Set-Location D:\webscrapingtool
uv sync --extra ods
```

Environment file: `D:\webscrapingtool\.env` (gitignored). If it is missing:

```powershell
Copy-Item D:\webscrapingtool\.env.example D:\webscrapingtool\.env
```

The pipeline works with an empty `.env` (deterministic Python, 0 LLM calls,
Rs 0). Useful contacts keys:

| Key in `.env` | Value |
| --- | --- |
| `CONTACTS_BACKEND` | `sqlite` (default) or `duckdb` |
| `SQLITE_DIR` | `data/silver` |
| `DUCKDB_DIR` | `data/duckdb` |
| `GOLD_DIR` | `data/gold` |
| `BRONZE_DIR` | `data/bronze` |
| `ALERT_WEBHOOK_URL` | blank (optional failure alerts) |
| `SEARCH_PROVIDER` | `serper` (default; 2,500 free queries, no card) or `brave` |
| `SEARCH_API_KEY` | your Serper or Brave API key (only in `.env`; needed by `find`) |

## 2. Path map on this PC

| Item | Path |
| --- | --- |
| Project root | `D:\webscrapingtool` |
| Source company CSV | `C:\Users\Vishal\Downloads\Email_Data.Company_Websites.csv` |
| IT niche catalog (generated) | `D:\webscrapingtool\data\niche_it.csv` |
| Silver SQLite DB | `D:\webscrapingtool\data\silver\contacts.db` |
| Silver DuckDB DB | `D:\webscrapingtool\data\duckdb\contacts.duckdb` |
| Gold workbook (5 tabs) | `D:\webscrapingtool\data\gold\contacts\contacts_catalog.xlsx` |
| Gold clean data (tabular) | `D:\webscrapingtool\data\gold\contacts\contacts_catalog.csv` / `.parquet` |
| Bronze raw archive | `D:\webscrapingtool\data\bronze\contacts\dt=YYYY-MM-DD\raw.jsonl.gz` |

Source CSV columns: `company_name`, `company_website`, `website_title`.

## 3. Clean start (optional)

Removes old demo/fixture rows and generated outputs so the live run starts with
an empty DB. Only run this when you want to reset contacts history.

```powershell
Remove-Item D:\webscrapingtool\data\silver\contacts.db* -ErrorAction SilentlyContinue
Remove-Item D:\webscrapingtool\data\duckdb\contacts.duckdb* -ErrorAction SilentlyContinue
Remove-Item D:\webscrapingtool\data\gold\contacts\* -ErrorAction SilentlyContinue
Remove-Item D:\webscrapingtool\data\bronze\contacts -Recurse -Force -ErrorAction SilentlyContinue
```

## 4. Build the IT niche catalog

The niche is defined by which rows are in the catalog CSV. Run this whenever
you want to rebuild the IT list from the master CSV:

```powershell
$src = "C:\Users\Vishal\Downloads\Email_Data.Company_Websites.csv"
$rx = 'software|information technology|\bit\b services|\bit\b solutions|\bsaas\b|\bcloud\b|\bdevops\b|web development|app development|\bai\b|artificial intelligence|data engineering'
Import-Csv $src | Where-Object { $_.company_name -match $rx -or $_.website_title -match $rx } | Select-Object company_name, company_website, website_title | Export-Csv -Path "D:\webscrapingtool\data\niche_it.csv" -NoTypeInformation -Encoding utf8
(Import-Csv "D:\webscrapingtool\data\niche_it.csv").Count
```

Expected count: about 1,888 rows (1,816 unique websites). Duplicate domains,
invalid URLs, and social/directory hosts are skipped and logged to the
quarantine tab.

## 5. Dry run (no clean data written)

Fetches and extracts for a small sample, runs the recall gate, writes no
contact rows to Silver and no Gold files.

```powershell
uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --limit 10 --formats csv --dry-run
```

## 6. First live run (25 companies)

```powershell
uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --limit 25 --formats xlsx,csv,parquet
```

Open `D:\webscrapingtool\data\gold\contacts\contacts_catalog.xlsx` and review:

- `Clean_Data` - clean, active contacts (role emails, phones, WhatsApp, IT label, evidence, change status)
- `Change_Log` - old/new value per field for this run
- `Summary_KPIs` - run counters
- `Quality_Report` - fill rates / profile
- `Quarantine_Log` - skipped catalog rows and rejected rows

## 7. Full run (whenever you want fresh data)

SQLite (default; DB `D:\webscrapingtool\data\silver\contacts.db`):

```powershell
uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --formats xlsx,csv,parquet
```

DuckDB (DB `D:\webscrapingtool\data\duckdb\contacts.duckdb`):

```powershell
uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --formats xlsx,csv,parquet --backend duckdb
```

Run the same command again on a later day against the same catalog and DB to
detect new and changed contacts. Keep the DB between runs. Expect several hours
for about 1,800 domains (1.5 s pacing floor per request per domain, up to 4
pages per company).

### Clean data formats

Set with `-f` / `--formats` (comma-separated; default `xlsx,csv`):

| Format | Content |
| --- | --- |
| `xlsx` | 5-tab formula-safe workbook (only format with all 5 tabs) |
| `csv`, `tsv` | Clean_Data only, UTF-8 BOM |
| `parquet` | Clean_Data only, best for analytics |
| `json`, `jsonl` | Clean_Data only |
| `ods` | Clean_Data only, requires `uv sync --extra ods` |

All outputs are written atomically to
`D:\webscrapingtool\data\gold\contacts\contacts_catalog.<ext>`.

Convert an existing workbook or table to another format:

```powershell
uv run python -m scrape_excel_pipeline.cli convert D:\webscrapingtool\data\gold\contacts\contacts_catalog.xlsx -f parquet -o D:\webscrapingtool\data\gold\contacts\clean_contacts.parquet --sheet Clean_Data
```

## 8. Inspect the clean data in the DB

SQLite:

```powershell
uv run python -c "import sqlite3; c=sqlite3.connect(r'D:\webscrapingtool\data\silver\contacts.db'); print(c.execute('select it_label, count(*) from companies where is_active=1 group by 1').fetchall()); print(c.execute('select change_status, count(*) from contacts where is_active=1 group by 1').fetchall()); print(c.execute('select company_domain, contact_type, contact_value, it_label from contacts where is_active=1 limit 20').fetchall())"
```

DuckDB:

```powershell
uv run python -c "import duckdb; c=duckdb.connect(r'D:\webscrapingtool\data\duckdb\contacts.duckdb', read_only=True); print(c.execute('select it_label, count(*) from companies where is_active=1 group by 1').fetchall()); print(c.execute('select change_status, count(*) from contacts where is_active=1 group by 1').fetchall())"
```

Silver tables in both backends: `companies`, `contacts`, `runs`,
`change_history`, `quarantine_log`, `dead_letter_queue`.

## 9. What a re-run does

| Situation | Result |
| --- | --- |
| Same contact found again | `UNCHANGED`, `last_seen_at_utc` refreshed |
| New contact published on a company site | `NEW` |
| Existing contact fields changed | `UPDATED`, old/new in `Change_Log` |
| Contact missing from a fully completed crawl | miss 1 keeps it active; miss 2 delists it (`DELISTED`) |
| Company crawl failed or was page-capped | existing rows untouched (no misses) |
| Company removed from the CSV on a full run | delisted after 2 consecutive misses |
| Run with `--limit` | partial run; never delists companies removed from CSV |
| Clean contacts empty, or drop > 25% vs 7-day median | `aborted_gate`, exit 1, Silver untouched, previous Gold byte-identical |

PII policy applies before storage: only generic role emails on the company's own
domain and published business phones/WhatsApp numbers are kept. Personal emails
are dropped and only counted (`personal_emails_dropped`), never stored.

## 10. Add another niche (separate DB and Gold)

Build the catalog (example: healthcare, about 39 rows / 36 websites):

```powershell
$src = "C:\Users\Vishal\Downloads\Email_Data.Company_Websites.csv"
$rx = 'health|hospital|clinic|medical|pharma|diagnostic|dental|ayurved'
Import-Csv $src | Where-Object { $_.company_name -match $rx -or $_.website_title -match $rx } | Select-Object company_name, company_website, website_title | Export-Csv -Path "D:\webscrapingtool\data\niche_healthcare.csv" -NoTypeInformation -Encoding utf8
(Import-Csv "D:\webscrapingtool\data\niche_healthcare.csv").Count
```

Run with its own folders (SQLite):

```powershell
$env:SQLITE_DIR = "D:\webscrapingtool\data\silver_healthcare"; $env:GOLD_DIR = "D:\webscrapingtool\data\gold_healthcare"; uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_healthcare.csv --formats xlsx,csv; Remove-Item Env:SQLITE_DIR, Env:GOLD_DIR
```

Run with its own folders (DuckDB):

```powershell
$env:DUCKDB_DIR = "D:\webscrapingtool\data\duckdb_healthcare"; $env:GOLD_DIR = "D:\webscrapingtool\data\gold_healthcare"; uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_healthcare.csv --formats xlsx,csv --backend duckdb; Remove-Item Env:DUCKDB_DIR, Env:GOLD_DIR
```

Warning: never run a niche subset CSV (without `--limit`) against the shared
`data\silver\contacts.db` that holds other niches. A full run treats companies
missing from the CSV as removed and delists their contacts after 2 runs. Use
one master CSV per DB, or give each niche its own `SQLITE_DIR`/`GOLD_DIR` (and
`DUCKDB_DIR` for DuckDB).

To grow one niche, append new companies (same 3 columns) to its CSV and re-run
the same command. Duplicate domains are skipped automatically.

### 10a. Find a niche from the internet (`find`)

One command: web search -> company catalog -> contacts crawl -> clean
CSV/XLSX. Needs `SEARCH_API_KEY` in `.env` plus `SEARCH_PROVIDER=serper`
(default; 2,500 free Google queries, no card) or `brave` (paid plan, $5 per
1,000 requests with $5 free credit monthly). Each search page is one request;
`--pages` (default 3, max 10) is the total budget per run.

```powershell
# Review what search finds first (no crawl, no Silver/Gold)
uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --dry-run
# Full run
uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --limit 30 --formats xlsx,csv
```

- Catalog: `D:\webscrapingtool\data\discovery\it-companies-ahmedabad\<UTC ts>-catalog.csv`
- Gold: `D:\webscrapingtool\data\gold\contacts\it-companies-ahmedabad\it-companies-ahmedabad.{xlsx,csv}`
- Silver: the niche's own `D:\webscrapingtool\data\silver\contacts_it-companies-ahmedabad.db`
  (`data\duckdb\contacts_<slug>.duckdb` with `--backend duckdb`). The base
  `contacts.db` is never touched, and each niche is gated only against earlier runs
  with the same queries, location, country, `--limit` and `--pages`.
- Exit 1 with "Serper rate limited (or free queries exhausted); try later" (or
  the Brave equivalent): wait and re-run.
- Exit 1 with "... is locked by run ..." before any search request: another run
  is using that niche store, so no search request was made. Wait, or see
  section 12 (`db unlock`).

## 11. Template scraper runs (non-contacts)

```powershell
# Offline demo (no network)
uv run python -m scrape_excel_pipeline.cli run -t ecommerce --offline-dir D:\webscrapingtool\tests\fixtures\books --formats xlsx,csv

# Live template run
uv run python -m scrape_excel_pipeline.cli run -t ecommerce --max-pages 2 --formats xlsx,csv

# List templates and pick interactively
uv run python -m scrape_excel_pipeline.cli list-templates
uv run python -m scrape_excel_pipeline.cli select
```

Gold output: `D:\webscrapingtool\data\gold\<template>\<base>.<ext>`.
Silver: `D:\webscrapingtool\data\silver\<template>.db`.
Only `ecommerce` has a real target site; `jobs` and `b2b_leads` point at
placeholder domains and work in offline fixture mode until configured.

## 12. Maintenance and safety

```powershell
# Template SQLite health, stats, history, backup, migrations
uv run python -m scrape_excel_pipeline.cli db check -t ecommerce
uv run python -m scrape_excel_pipeline.cli db stats -t ecommerce
uv run python -m scrape_excel_pipeline.cli db history -t ecommerce --id SOME_CANONICAL_ID
uv run python -m scrape_excel_pipeline.cli db backup -t ecommerce --keep 5
uv run python -m scrape_excel_pipeline.cli db migrate -t ecommerce

# Contacts and niche stores (SQLite or DuckDB): same commands with --store
uv run python -m scrape_excel_pipeline.cli db list
uv run python -m scrape_excel_pipeline.cli db check --store contacts
uv run python -m scrape_excel_pipeline.cli db backup --store contacts_it-companies --keep 5
uv run python -m scrape_excel_pipeline.cli db unlock --store contacts_it-companies

# Retention pruning: one template, or (no -t) every template and contacts store
uv run python -m scrape_excel_pipeline.cli prune -t ecommerce
uv run python -m scrape_excel_pipeline.cli prune
```

- Backups of contacts stores: use `db backup --store NAME` (works for DuckDB
  too); do not copy an open `.duckdb` file.
- A run refused with "locked by run ..." means another run holds that store. If
  that process is dead, `db unlock` clears an expired lock, or a live one with
  `--force`.
- Never commit `.env`, `data/`, `*.db`, `*.xlsx`, or `*.csv`; they are
  gitignored. Only `.env.example` is committed.
- If a run prints `aborted_gate`, inspect the reason, fix the input/crawl, and
  re-run. Previous Gold files are still intact.

## 13. Quick cheat sheet

| Goal | Command |
| --- | --- |
| Install | `uv sync --extra ods` |
| Build IT catalog | Section 4 PowerShell block |
| Dry run 10 | `uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --limit 10 --formats csv --dry-run` |
| First live batch | `uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --limit 25 --formats xlsx,csv,parquet` |
| Full refresh (SQLite) | `uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --formats xlsx,csv,parquet` |
| Full refresh (DuckDB) | `uv run python -m scrape_excel_pipeline.cli contacts --catalog D:\webscrapingtool\data\niche_it.csv --formats xlsx,csv,parquet --backend duckdb` |
| Find a niche (dry run) | `uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --dry-run` |
| Find a niche (full) | `uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --formats xlsx,csv` |
| Run tests | `uv run python -m pytest --record-mode=none` |
