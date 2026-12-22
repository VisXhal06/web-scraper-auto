# 05. OpenCode Team, Environment, and Zero-Cost Operations

The runtime makes **zero LLM calls** and costs Rs 0. OpenCode, free models, and
MCP servers are build-time and repair-time tools only. Daily scraping, cleaning,
validation, storage, and export are deterministic Python.

## 1. Human + agent operating rhythm

| Cadence | Who | Action |
| --- | --- | --- |
| Daily (automated) | GitHub Actions cron at 06:00 Asia/Kolkata | Runs ruff/mypy/offline pytest gates, restores the Silver DB artifact, live scrape for selected template/keywords/formats, uploads Silver state (30 days) and Gold artifacts (14 days) |
| Every PR / push to `main`, `development` | GitHub Actions `ci.yml` | Runs ruff check, ruff format check, mypy, offline pytest |
| Daily (human) | Operator | Downloads artifacts, scans `Summary_KPIs` and `Quality_Report`, checks `Quarantine_Log` and failed-run alerts |
| Weekly | Operator + agent | Reviews blocked URLs / dead letters (`failure_count` shows repeat offenders), near-duplicate logs, template fill rates; runs `scrape-tool db stats -t <template>` to watch table growth and the run lock; prunes old retention data when needed |
| Before a schema change / risky repair | Operator | `scrape-tool db backup -t <template>`, then `db migrate` and `db check` |
| Repair / new site | Builder + `@reviewer` | Capture one fixture page + manifest, write pure adapter + Pydantic model, add offline tests, run gates, review, PR into `development` |

The reviewer agent (`.opencode/agents/reviewer.md`) is read-only: edit and
shell permissions are denied. Use it before opening or merging a PR for the
security, compliance, data-quality, and test checklist.

## 2. OpenCode V2 configuration (`opencode.jsonc`)

- `$schema`: `https://opencode.ai/config.json`.
- `model`: `opencode/deepseek-v4.1-flash-free` (pinned in one place; swapping
  free providers is a one-line edit).
- `permissions`: ordered rule list where the last matching rule wins:
  - deny `read` on `*.env`
  - deny `read` on `*.env.*`
  - allow `read` on `*.env.example`

  This keeps secrets out of hosted model prompts while letting contributors
  open the safe template.
- `mcp.servers`:
  - `playwright`: local `npx -y @playwright/mcp@latest`, `disabled: true` by
    default to save prompt tokens. Enable only for initial DOM/API
    reconnaissance of a new site, then disable again.
  - `context7`: remote `https://mcp.context7.com/mcp` for up-to-date library
    documentation during repairs.

When a new template or adapter is built, the builder follows `AGENTS.md`:
look for JSON-LD or hidden JSON endpoints before HTML selectors, use
`parse_html_document` for HTML, keep adapters pure, add fixtures, and run all
gates.

## 3. Shared repository rules (`AGENTS.md`)

Short, always-loaded rules cover:

- Gates after every change: `uv run ruff check .`,
  `uv run ruff format --check .`, `uv run python -m mypy src tests`,
  `uv run python -m pytest --record-mode=none`. The `python -m` form is used
  because Windows Application Control blocks the `pytest.exe`/`mypy.exe`
  launchers; on Linux CI the plain `uv run mypy` / `uv run pytest` forms work.
- Runtime contract: zero LLM calls, one folder per template, pure adapters,
  `parse_html_document` instead of removed `selectolax`.
- Fetching/compliance: `curl_cffi`, SSRF validation on every URL and redirect
  hop, `protego` robots with 24 h cache and fail-closed behavior, pacing,
  transient-only retries, 120 s Retry-After cap, soft-block detection, no
  logins/paywalls, PII drop at edge.
- Data/Excel safety: Bronze gzip JSONL retention, per-template Silver SQLite
  WAL/STRICT, cleaning order, Pydantic quarantine, RapidFuzz dedupe, Pandera
  contract, recall gate, completed-source-only delisting, XlsxWriter safety
  flags, OWASP CWE-1236 prefixing, Text `@` ID columns, atomic writes, five
  tabs.
- Repo hygiene: never commit `.env`, `data/`, `*.db`, `*.xlsx`, `*.csv`, or
  generated artifacts; only `.env.example` with blank values is tracked.
  Update docs when behavior, flags, schema, or workflows change. PRs go to
  `development`, reviewed by `@reviewer` and a human, then merge to `main`.

## 4. Environment and secrets (`.env.example`)

Copy `.env.example` to `.env` locally. The pipeline is fully functional with an
empty `.env`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_ENV`, `LOG_LEVEL` | `development`, `INFO` | Logging/context |
| `DATA_DIR` | `data` | Root for generated data |
| `SQLITE_DIR` | `data/silver` | Per-template SQLite databases |
| `DUCKDB_DIR` | `data/duckdb` | Optional DuckDB contacts database directory (`contacts.duckdb`) |
| `CONTACTS_BACKEND` | `sqlite` | Contacts Silver backend: `sqlite` or `duckdb` |
| `BRONZE_DIR` | `data/bronze` | Gzip JSONL raw snapshots |
| `GOLD_DIR` | `data/gold` | Exported workbooks/data files |
| `BACKUP_DIR` | `data/backups` | Pre-migration and `scrape-tool db backup` copies |
| `BRONZE_RETENTION_DAYS` | `7` | Raw snapshot retention |
| `QUEUE_RETENTION_DAYS` | `14` | Completed queue row retention |
| `DEAD_LETTER_RETENTION_DAYS` | `30` | Failed URL retention |
| `CHANGE_HISTORY_RETENTION_DAYS` | `180` | Per-field change log retention |
| `QUARANTINE_RETENTION_DAYS` | `30` | Rejected-row log retention |
| `DELISTED_RETENTION_DAYS` | `90` | Delisted item retention (with their history) |
| `RUNS_RETENTION_DAYS` | `90` | Run audit retention (recall baseline always kept) |
| `RUN_LOCK_TTL_HOURS` | `6` | A run lock older than this is taken over |
| `DEFAULT_TIMEZONE` | `Asia/Kolkata` | Display/log context; storage is UTC |
| `MAX_PAGES` | `5` | Global default page cap |
| `MIN_DELAY_S` | `1.5` | Per-domain pacing floor |
| `IMPERSONATE` | `chrome` | `curl_cffi` browser profile |
| `USER_AGENT_TOKEN` | `DataCatalogBot` | robots.txt user-agent token |
| `GEMINI_API_KEY`, `OPENROUTER_API_KEY` | blank | Optional build-time only |
| `OLLAMA_BASE_URL` | `http://127.0.0.1:11434` | Optional local build-time |
| `ALERT_WEBHOOK_URL` | blank | Optional failure notification; in CI set the `ALERT_WEBHOOK_URL` repository secret |
| `PROXY_URL` | blank | Reserved; not used in zero-cost path |

Rules:

- Only `.env.example` with blank secret values is committed. `.gitignore`
  excludes `.env`, `.env.*` (except the example), `data/`, databases, and
  generated spreadsheet/data artifacts.
- `opencode.jsonc` denies reads of real env files; reviewer never reads
  secrets.
- GitHub Actions uses Repository Secrets/variables only; never echo secrets in
  logs or prompts. Required repository secrets: none (the pipeline runs with an
  empty `.env` and zero-cost defaults). Optional: `ALERT_WEBHOOK_URL` for
  failure notifications.
- Removed dependency: `selectolax` is blocked by Application Control on the
  target machine and has been removed from `pyproject.toml`/`uv.lock`; HTML is
  parsed with `lxml.html` via `core/html_doc.py::parse_html_document`.

## 5. Free automation (GitHub Actions)

`.github/workflows/ci.yml` (code gates):

- Triggers: every `pull_request`, and `push` to `main` and `development`.
- Permissions: `contents: read`; job timeout 20 minutes.
- Steps: checkout, `astral-sh/setup-uv@v6` with Python 3.13 and cache,
  `uv sync --frozen --extra ods`, then `ruff check .`,
  `ruff format --check .`, `mypy src tests`, `pytest --record-mode=none`
  (all via `uv run --no-sync`, fully offline).

`.github/workflows/daily_scrape.yml` (live scrape):

- Triggers: schedule `cron: "0 6 * * *"` with `timezone: "Asia/Kolkata"`, and
  `workflow_dispatch` inputs: `template` (choice; currently `ecommerce` only,
  because `jobs` and `b2b_leads` point at placeholder `*.example.test`
  domains), `keyword_group`, `custom_keywords`, `formats` (choice; default
  `xlsx,csv`). The template is computed once as job env `TEMPLATE`
  (scheduled runs use `ecommerce`).
- Permissions: `contents: read`, `actions: read` (to list previous runs and
  download artifacts); concurrency group `daily-scrape` without cancelling
  in-progress runs; job timeout 45 minutes.
- Steps: checkout, setup-uv, `uv sync --frozen --extra ods`, the same four
  gates as `ci.yml`, resolve keywords from `config/targets.yaml` (custom
  keywords override groups; unknown groups fail fast), restore Silver state,
  live `scrape-tool run --template ... --keywords ... --formats ...`, upload
  Silver state, and upload `data/gold/<template>/` as
  `gold-<template>-<run_id>` (`retention-days: 14`,
  `if-no-files-found: error`).
- No LLM or paid API calls run in CI.

Silver state persistence (GitHub Actions artifacts, not `actions/cache`, which
can be evicted):

1. Restore: `gh run list --workflow daily_scrape.yml --status success
   --branch <current branch> --limit 20` lists recent successful runs; the
   step tries `gh run download <id> --name silver-<template> --dir
   data/silver` newest-first and stops at the first hit. If none exists
   (first run, or all expired) the run continues with an empty Silver DB.
2. Run: `scrape-tool run` exits nonzero on `aborted_gate` and on any pipeline
   error (the run is recorded as `failed`).
3. Check: `scrape-tool db check --template "$TEMPLATE"` (step id `dbcheck`)
   runs integrity and foreign-key checks, checkpoints the WAL into the `.db`,
   and verifies the schema version. It exits nonzero on any problem.
4. Save: only when both the scrape step and `dbcheck` succeeded,
   `data/silver/<template>.db*` is uploaded as `silver-<template>` with
   `retention-days: 30`.

This keeps the 7-day recall baseline, `change_history`/`Change_Log`, and
delisting after `delist_after_misses` working across scheduled runs. If no
run succeeds for 30 days the artifact expires and the next run starts from an
empty Silver DB (no baseline, so the recall drop check is skipped once).

Alerts: add the repository secret `ALERT_WEBHOOK_URL` (Settings -> Secrets
and variables -> Actions). The scrape step receives it as env
`ALERT_WEBHOOK_URL`; leave it unset to disable alerts.

Local equivalents:

```powershell
uv run scrape-tool run -t ecommerce --offline-dir tests\fixtures\books --formats xlsx,csv
uv run scrape-tool run -t ecommerce --max-pages 2 --formats xlsx,csv
uv run scrape-tool prune
uv run scrape-tool db check -t ecommerce
uv run scrape-tool db stats -t ecommerce
uv run scrape-tool db history -t ecommerce --id <canonical_id>
uv run scrape-tool db backup -t ecommerce --keep 5
uv run scrape-tool db migrate -t ecommerce
```

## 6. Optional Streamlit UI (`app.py`)

`app.py` is a thin local wrapper around `load_settings`, `list_templates`,
`get_keyword_groups`, and `PipelineRunner`:

```powershell
uv sync --extra ui
uv run streamlit run app.py
```

It lets the operator pick template, keyword groups, extra keywords, sources,
formats, optional page cap, offline fixture mode, and dry-run, then displays
run metrics and download buttons for generated outputs. It makes no network
calls beyond the pipeline itself and no LLM calls. The CLI remains the
authoritative automation surface.

## 7. CI and review checklist

Before merging any change:

1. `uv run ruff check .` and `uv run ruff format --check .` pass.
2. `uv run python -m mypy src tests` passes.
3. `uv run python -m pytest --record-mode=none` passes offline.
   `ci.yml` re-runs steps 1-3 on every PR.
4. Optional (not a CI gate; CI installs with `uv sync --frozen`): after
   changing dependencies in `pyproject.toml`, run `uv lock --check`.
5. `@reviewer` reports no blocking findings on Excel safety, SSRF/robots
   compliance, data quality gates, or missing tests.
6. Docs (`README.md`, `docs/01..10`) are updated when CLI flags, schema,
   templates, formats, or workflow inputs change.
