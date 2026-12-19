# Automated Web Scraping -> Clean Centralized Excel Pipeline: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a zero-cost, fully automated web scraping pipeline that fetches public pages politely, archives raw Bronze data, cleans/validates/deduplicates rows into a per-template SQLite Silver store, and atomically exports a formula-safe multi-sheet `.xlsx` (plus `.csv`, `.tsv`, `.parquet`, `.json`, `.jsonl`, optional `.ods`) and converts existing spreadsheets.

**Architecture:** Template-driven Medallion engine. `templates/<name>/` owns config (`template.yaml`), schema (`schema.py`), and site adapters (`adapters/*.py`). The shared core (`src/scrape_excel_pipeline/`) owns polite fetching, frontier/queue, raw Bronze archive, deterministic cleaning, Pydantic/Pandera validation, SQLite UPSERT + change tracking, DuckDB/Polars/XlsxWriter Gold export, and the CLI/selector.

**Tech Stack:** Python 3.12+ (3.13 target), uv, curl_cffi, selectolax, protego, tenacity, ftfy, price-parser, dateparser, phonenumbers, w3lib, Pydantic v2, Pandera, RapidFuzz, SQLite (WAL + STRICT), DuckDB, Polars, XlsxWriter, Typer, Questionary, PyYAML, structlog, pytest, pytest-recording, ruff, mypy, fastexcel (calamine reads).

**Spec:** `docs/reference/gemini_session_transcript.txt` (session blueprint: 2-day ₹0 build plan, DB docs, export rules, workflow, human roles, `.env` rules).

## Global Constraints

- Target runtime cost ₹0: no paid APIs, proxies, or hosted DB; runtime LLM calls = 0 (deterministic Python only). AI (OpenCode) is build/repair-time only.
- Python `>=3.12`; package name `scrape_excel_pipeline`; CLI `scrape-tool` (Typer app at `scrape_excel_pipeline.cli:app`).
- `curl_cffi` for HTTP (pin the lowest safe version resolved from PyPI; never plain `requests`/`httpx` for fetching).
- `selectolax.lexbor.LexborHTMLParser` (or `lxml`) for HTML parsing; parsers must be pure functions `(body, url, fetched_at_utc, content_type) -> ParseOutcome` with zero network calls.
- SSRF guard on every requested URL (initial + each redirect): only public `http`/`https` hosts; reject `localhost`, private/loopback/link-local/reserved IPs, DNS-resolved non-global IPs.
- RFC 9309 robots via protego with <=24h cache; conservative deny if robots fetch fails/401/403; per-domain randomized pacing floor >= 1.5s (configurable, tests use 0); Retry-After honored (capped 120s).
- Retries only on transient errors (network, timeout, 429, 5xx, soft-block). Permanent (400/401/403/404/410) -> DLQ immediately. HTTP 200 soft-block detection (`cf-turnstile`, `just a moment...`, `verify you are human`, `access denied`, `enable javascript and cookies`, `captcha`) on first 8 KB.
- Bronze: append-only gzip JSONL `data/bronze/<template>/dt=YYYY-MM-DD/raw.jsonl.gz`; auto-prune folders older than `BRONZE_RETENTION_DAYS` (default 7) only after a successful run; never store raw HTML in SQLite; never commit `data/`, `*.db`, `*.xlsx`, `*.csv` to Git.
- Silver: per-template SQLite `data/silver/<template>.db`, `PRAGMA journal_mode=WAL; foreign_keys=ON; busy_timeout=5000`, STRICT tables: `runs`, `url_queue`, `clean_items`, `change_history`, `quarantine_log`, `dead_letter_queue`, plus internal `meta`. UPSERT keyed by `canonical_id`; `row_hash` change detection with statuses `NEW`/`UPDATED`/`UNCHANGED`/`DELISTED`; `extra_attributes` JSON holds variable fields; completed queue rows pruned after 14 days; weekly `VACUUM`.
- Cleaning: `ftfy.fix_text` -> `html.unescape` -> `unicodedata.normalize("NFKC")` -> strip XML-illegal control bytes `[\x00-\x08\x0b\x0c\x0e-\x1f]` -> strip invisible Unicode `[\u200b\u200c\u200e\u200f\u2060\ufeff]` (keep ZWJ `\u200d`) -> collapse whitespace -> null sentinels (`""`, `n/a`, `na`, `null`, `none`, `-`, `--`, `tbd`, `not available`) to `None`.
- Prices: `Decimal` only; `price-parser` + Indian 2-2-3 commas and Lakh/Crore scaling (bare `L` only with explicit INR currency cue); store `price_amount`, ISO-4217 `price_currency`, `price_raw`.
- Dates: `dateparser` with `DATE_ORDER`, `TIMEZONE`/`TO_TIMEZONE` UTC, aware result, and `RELATIVE_BASE=fetched_at_utc`; always timezone-aware UTC in storage.
- Pydantic v2 record gate (`extra="allow"`; bad rows -> `quarantine_log` with structured reason + raw payload JSON). Pandera lazy table contract + recall gate: abort Gold overwrite when valid row count drops >25% vs 7-day rolling median baseline (only when a baseline exists); never overwrite yesterday's workbook on failure.
- Gold: atomic write to `*.tmp` then `os.replace()`. `.xlsx` via Polars `write_excel` + XlsxWriter with `strings_to_formulas=False`, `strings_to_urls=False`, `strings_to_numbers=False`, `nan_inf_to_errors=True`; sanitize all string cells (OWASP CWE-1236 prefixes `= + - @ \t \r \n ＝ ＋ － ＠`; DDE/`WEBSERVICE(`/`HYPERLINK(` guard; cap 32,767 chars and 253 line feeds); IDs/SKUs/phones written as Text `"@"`; UTC datetimes stripped of tzinfo before Excel. Tabs: `Clean_Data`, `Change_Log`, `Summary_KPIs`, `Quality_Report`, `Quarantine_Log`.
- CSV/TSV exports: `utf-8-sig` BOM + OWASP prefix escaping. Parquet: zstd. JSON/JSONL supported. Convert reads `.xlsx`/`.xls`/`.xlsb`/`.csv`/`.tsv`/`.parquet`/`.json`/`.jsonl` and writes any supported target.
- CSV/TSV; no hardcoded secrets; `.env` gitignored and denied to OpenCode; `.env.example` committed with empty values; optional deps `ods` and `ui` documented.
- All tests strictly offline (`pytest --record-mode=none`); fetch tests inject fake sessions/clocks; end-to-end demo runs from bundled fixtures under `tests/fixtures/books/`.

## Review Focus

- Formula-injection strings that start with a dangerous prefix only after whitespace (`" =1+1"`) and full-width variants `＝1+1`; CSV re-opening must keep them literal.
- Row-count recall gate when baseline exists vs first run; aborted run must leave yesterday's `.xlsx` bytes unchanged and must not mutate `clean_items`.
- `DELISTED` logic must skip sources that hit `max_pages` cap or had fetch failures (no false delisting from partial crawls).
- Excel timezone-aware datetimes, leading-zero SKUs (`004812`), and >15-digit IDs must round-trip as text without corruption; illegal control bytes must not crash XlsxWriter.
- SSRF redirect hop to a private IP and robots.txt 403/fetch-failure must be refused, not fetched.
- `RELATIVE_BASE` anchoring: replaying an old Bronze snapshot must not shift relative dates ("2 days ago") to today.
- SQLite crash recovery: `processing` queue rows reset to `pending` on DB open; re-running never duplicates rows (UPSERT idempotent).

---

### Task 1: Project scaffolding, settings, template loader

**Files:** `pyproject.toml`, `.gitignore`, `.env.example`, `config/targets.yaml`, `src/scrape_excel_pipeline/__init__.py`, `config.py`, `models.py`, `templates_engine.py`; tests `tests/test_config.py`, `tests/test_templates_engine.py`.

**Interfaces (Produces):**
- `config.Settings` (frozen dataclass: `project_root`, `data_dir`, `config_path`, `templates_dir`, `sqlite_dir`, `bronze_dir`, `gold_dir`, `env`, `log_level`, `bronze_retention_days`, `queue_retention_days`, `dead_letter_retention_days`, `default_timezone`, `default_formats`, `available_formats`, `max_pages`, `min_delay_s`, `impersonate`, `user_agent_token`); `config.load_settings(project_root: Path | None = None) -> Settings`; `config.load_yaml(path: Path) -> dict`.
- `models.ParseOutcome(records: list[dict], next_urls: list[str])`; `models.CleanRecord` (Pydantic v2, `extra="allow"`; core fields `canonical_id`, `source_url`, `adapter_name`, `sku`, `title`, `price_amount: Decimal|None`, `price_currency: str|None`, `posted_at_utc: datetime|None`, `fetched_at_utc: datetime`, `price_raw`, `posted_raw`; validators canonicalize URL, require UTC-aware datetimes, price amount/currency both-or-none); `models.CORE_FIELDS`, `models.RESERVED_RAW_KEYS`; `models.compute_canonical_id(sku, canonical_url) -> str`; `models.compute_row_hash(core: dict, extra: dict) -> str`; `models.split_core_and_extra(record: dict) -> tuple[dict, dict]`.
- `templates_engine.SourceConfig(name, adapter, enabled, start_urls, search_url_template, domain_allowlist, max_pages, filter_by_keyword, use_sitemap)`; `templates_engine.Template(name, title, description, dir, schema_path, sources, record_model, currency, date_order, dedupe_threshold, delist_after_misses, min_fill_rate, max_row_drop_pct, output_base_name)`; `list_templates(templates_dir, include_starter=False) -> list[str]`; `load_template(templates_dir, name, settings=None) -> Template`; `load_adapter(adapter_path: Path) -> Callable`; `scaffold_template(templates_dir: Path, name: str) -> Path`; `get_keyword_groups(config_path) -> dict[str, list[str]]`.

**Tests:** settings load from env/targets.yaml; loading `ecommerce` template resolves model + sources; scaffold copies `_starter_template` with renamed files and rejects duplicates.

---

### Task 2: Deterministic cleaning module

**Files:** `src/scrape_excel_pipeline/core/cleaner.py`; tests `tests/test_cleaner.py`.

**Interfaces (Produces):** `clean_text(raw) -> str|None`; `clean_extra_value(value) -> Any` (recursive strings/lists/dicts, NaN/Inf floats -> `None`); `parse_price_robust(raw, default_currency="INR") -> tuple[Decimal|None, str|None]`; `parse_date_anchored(raw, fetched_at_utc, date_order="DMY") -> datetime|None`; `normalize_phone(raw, default_region="IN") -> str|None`; `canonicalize_external_url(url) -> str`. Constants `XML_ILLEGAL_RE`, `INVISIBLE_UNICODE_RE`, `NULL_SENTINELS`.

**Tests:** mojibake/ligature/entity/NFKC/BOM/invisible/ZWJ-preserved/control-byte/null-sentinel; prices `₹12,34,567.50`, `₹1.45 Cr`, `45.5 Lakh`, `Rs. 3.2 L`, plain `$19.99`, `2 L` volume NOT lakh; date anchoring with fetched_at in the past; phone E.164; URL canonicalization strips tracking.

---

### Task 3: Validation, fuzzy dedupe, quality gate

**Files:** `src/scrape_excel_pipeline/core/validator.py`; tests `tests/test_validator.py`.

**Interfaces (Produces):** `ingest_and_quarantine(raw_rows, record_model=CleanRecord, *, default_currency="INR", date_order="DMY", adapter_name="") -> tuple[pl.DataFrame, pl.DataFrame]`; `deduplicate_fuzzy(df, threshold=92.0) -> pl.DataFrame`; `validate_silver_contract(df, required_columns=None, min_fill_rate=0.99) -> pl.DataFrame`; `evaluate_quality_gate(current_count, baseline_median, *, max_drop_pct=0.25, min_rows=1) -> tuple[bool, str]`.

**Tests:** valid rows pass, bad rows carry error reasons + raw payload JSON; extra fields preserved in silver; exact canonical dedupe keeps newest; fuzzy near-duplicate titles blocked; empty aborts; baseline drop >25% fails, <=25% passes, no baseline passes; Pandera contract rejects duplicate IDs and low fill-rate.

---

### Task 4: SQLite state store + Bronze archive

**Files:** `src/scrape_excel_pipeline/storage/state_db.py`, `src/scrape_excel_pipeline/storage/bronze.py`, `src/scrape_excel_pipeline/storage/__init__.py`; tests `tests/test_state_db.py`, `tests/test_bronze.py`.

**Interfaces (Produces):**
- `StateDB(db_path: Path)` context manager with `initialize()`, `recover_stale_processing()`, `create_run(...)`, `finish_run(...)`, `enqueue_url(url, adapter_name, keyword=None, page_number=1, run_id=None) -> bool`, `pop_pending(run_id) -> QueuedURL|None`, `mark_queue_done(url_hash)`, `mark_queue_failed(url_hash)`, `add_dead_letter(url, http_status, error_message, failed_at_utc)`, `add_quarantine(run_id, source_url, error_reason, raw_payload: dict, logged_at_utc)`, `upsert_record(record: dict, *, run_id, adapter_name, observed_at_utc) -> str` (NEW/UPDATED/UNCHANGED), `mark_missing_delisted(*, run_id, adapter_name, run_started_utc, delist_after_misses, now_utc) -> tuple[int,int]`, `get_run_baseline(template_name, days=7, exclude_run_id=None) -> float|None`, `fetch_clean_items(active_only=True) -> list[dict]`, `fetch_quarantine(run_id) -> list[dict]`, `fetch_change_history(run_id) -> list[dict]`, `prune_queue(days, now)`, `prune_dead_letters(days, now)`, `vacuum_if_due(now, days=7) -> bool`.
- `BronzeArchive(bronze_root: Path, template_name: str)` with `append(record: dict, run_date: date) -> Path`, `prune(keep_days: int, today: date | None = None) -> list[Path]`, `read_records(path: Path) -> Iterator[dict]`, `latest_bronze_records(template_root) -> list[dict]`.

**Tests:** WAL + STRICT enabled; 2nd `upsert_record` identical -> UNCHANGED, changed price -> UPDATED + change_history row `price_amount 12.0->10.5`, new -> NEW; delist after N misses only; pending->processing->done; restart recovery resets processing; baseline median excludes non-success; Bronze append/read roundtrip, prune deletes only old `dt=` dirs; prune queue respects age; vacuum_if_due returns True once then False.

---

### Task 5: Polite fetcher + URL frontier + off-line fixture fetcher

**Files:** `src/scrape_excel_pipeline/core/fetcher.py`, `src/scrape_excel_pipeline/core/frontier.py`; tests `tests/test_fetcher.py`, `tests/test_frontier.py`.

**Interfaces (Produces):** `fetcher.FetchResult(url, status_code, fetched_at_utc, body, content_type)`; `TransientFetchError`, `PermanentFetchError`; `validate_public_http_url(url) -> tuple[origin, netloc]`; `PoliteFetcher(impersonate="chrome", min_delay_s=1.5, timeout_s=20, max_attempts=4, user_agent_token="DataCatalogBot", session=None, sleep=time.sleep, monotonic=time.monotonic, retry_wait=None, resolve_dns=True, now_fn=utcnow)` with `.fetch(url) -> FetchResult`, `.close()`, context manager; `FixtureFetcher(manifest: dict[str, Path], now_fn=utcnow)` with `.fetch(url)` and `.close()`; `load_fixture_manifest(dir: Path) -> dict[str, Path]`; `frontier.url_hash(url) -> str`; `frontier.build_seed_urls(source, keywords) -> list[str]`; `frontier.parse_sitemap_urls(xml_text, include_patterns=()) -> list[str]`; `frontier.host_allowed(url, allowlist) -> bool`; `frontier.Frontier(state_db, template, keywords, run_id, max_pages_override=None)` with `seed(sources) -> int`, `next_pending() -> QueuedURL|None`, `enqueue_discovery(urls, source, current_page) -> int`.

**Tests:** SSRF blocks localhost/127.0.0.1/169.254.169.254/private IP and redirect to private IP; robots disallow blocks, 403 disallow-all, failure disallow-all; 429 raises transient and honors Retry-After; 403/404 permanent; 5xx retried then success; soft-block 200 raises transient; pacing sleeps injected; seed URLs from search template + keywords; sitemap parsing filters; host allowlist rejects external honeypot.

---

### Task 6: Multi-format Gold exporter + converter + quality profile

**Files:** `src/scrape_excel_pipeline/core/exporter.py`; tests `tests/test_exporter.py`, `tests/test_security_excel.py`.

**Interfaces (Produces):** `sanitize_excel_string(val) -> str|None`; `prepare_for_excel(df) -> pl.DataFrame`; `build_quality_profile(df) -> pl.DataFrame`; `flatten_clean_items(rows: list[dict]) -> pl.DataFrame`; `export_gold_workbook(clean_df, change_log_df, summary_df, quality_df, quarantine_df, output_path: Path) -> Path`; `export_clean_data_formats(clean_df, output_dir, base_name, formats: Sequence[str]) -> list[Path]`; `export_gold_bundle(state_db, template_name, run_id, run_counts, gate_status, output_dir, base_name, formats) -> list[Path]`; `convert_spreadsheet_file(input_path, output_format, output_path=None, sheet_name=0) -> Path`.

**Tests:** formula strings (`=1+1`, `" +SUM(A1)"`, `@x`, `-2+3`, full-width `＝1+1`, DDE payload) are stored as literal text and never `f` formulas (inspect XLSX XML with zipfile); leading-zero SKU and 20-digit ID remain text; tz-aware datetime does not crash; 32,768 char / 300 newline cell truncated; workbook has 5 tabs; atomic tmp replaced; CSV has BOM; parquet/json roundtrip; convert xlsx->csv and csv->xlsx.

---

### Task 7: Templates and adapters (ecommerce books demo, jobs JSON-LD, starter)

**Files:** `templates/ecommerce/{template.yaml,schema.py,adapters/__init__.py,adapters/books_toscrape.py}`, `templates/jobs/{template.yaml,schema.py,adapters/__init__.py,adapters/jsonld_jobs.py}`, `templates/_starter_template/...`; tests `tests/test_adapters.py`.

**Interfaces (Produces):** adapter `parse(body: str, url: str, fetched_at_utc: datetime, content_type: str = "") -> ParseOutcome`; ecommerce `RECORD_MODEL = EcommerceRecord` (requires price); jobs `RECORD_MODEL = JobRecord` (requires `company`, `salary_max >= salary_min`, price optional); `books_toscrape.parse` parses `article.product_pod` (title, price, availability/rating extras, relative "x days ago" fixture dates) and next page URL from `li.next a`; `jsonld_jobs.parse` extracts `JobPosting` JSON-LD items into raw records + `next_urls` empty.

**Tests:** real saved fixtures produce expected records; missing-price row still emitted with `price_raw=None` and quarantined in validator; next URL computed correctly; jobs sal min/max validation.

---

### Task 8: Pipeline runner (orchestration, Bronze, clean, gate, upsert, delist, export, cleanup)

**Files:** `src/scrape_excel_pipeline/core/runner.py`, `src/scrape_excel_pipeline/core/__init__.py`; tests `tests/test_runner_offline.py`.

**Interfaces (Produces):** `RunOptions(template: str, keywords: list[str]=[], sources: list[str]|None=None, formats: list[str]|None=None, max_pages: int|None=None, offline_dir: Path|None=None, dry_run: bool=False, run_id: str|None=None)`; `RunSummary(run_id, template, status, urls_fetched, urls_failed, rows_clean, rows_new, rows_updated, rows_unchanged, rows_quarantined, rows_delisted, gate_reason, outputs: list[Path])`; `PipelineRunner(settings: Settings, *, state_db: StateDB|None=None, fetcher=None, now_fn=utcnow).run(options: RunOptions) -> RunSummary`.

Flow: load template -> selected sources -> seed queue -> fetch (Bronze append) -> pure parse -> optional keyword filter -> enqueue next pages within max_pages/host allowlist -> clean+validate -> fuzzy dedupe -> quality gate (contract + recall) -> [if pass] mark quarantine, upsert clean, delist only completed sources, export bundle, finish run success, prune Bronze/queue/DLQ, vacuum if due -> [if fail] finish `aborted_gate`, no Silver/Gold change.

**Tests (offline fixtures):** full fixture run creates DB, Bronze `.jsonl.gz`, 5-tab xlsx + csv; second run same fixtures is idempotent (all UNCHANGED); changed price fixture -> UPDATED + Change_Log row; recall gate aborts when fixture drops rows >25% and previous xlsx bytes unchanged; delisting skipped when page cap hit; crashed processing recovered.

---

### Task 9: CLI selector, converter command, new-template, optional Streamlit UI

**Files:** `src/scrape_excel_pipeline/cli.py`, `app.py`; tests `tests/test_cli.py`.

**Interfaces (Produces):** Typer `app` commands `run`, `select`, `convert`, `new-template`, `list-templates`, `prune`. `run` flags `-t/--template`, `-k/--keywords` (comma list), `-s/--sites`, `-f/--formats`, `--max-pages`, `--offline-dir`, `--config`. `select` uses questionary checkboxes for template, keyword groups, keywords, extra keywords, sites, formats, confirm. Optional `app.py` Streamlit selector reading templates + keyword groups, calling `PipelineRunner`, and download buttons.

**Tests:** Typer `CliRunner` for `list-templates`, `run --offline-dir tests/fixtures/books`, `convert` roundtrip, `new-template` scaffold, invalid format exits non-zero; `run` aborted gate exit code non-zero.

---

### Task 10: OpenCode governance, docs, CI workflow, README

**Files:** `AGENTS.md`, `opencode.jsonc`, `.opencode/agents/reviewer.md`, `.github/workflows/daily_scrape.yml`, `README.md`, `docs/01_database_architecture.md` ... `docs/05_opencode_team_and_env.md`, `.gitignore`, `.env.example`.

**Content:** shared root rules (uv run only, security/Excel/offline-test rules), OpenCode v2 config with free model, Playwright MCP (disabled by default after recon) + Context7 MCP, `.env` read deny, read-only reviewer subagent; daily workflow with `workflow_dispatch` inputs (template, keywords, formats), `timezone: Asia/Kolkata`, `timeout-minutes: 45`, offline pytest, artifact upload retention 14; five docs files matching conversation blueprint; README quick start + demo commands + team workflow + challenges.

**Verification:** `uv run ruff check .`, `uv run mypy src tests`, `uv run pytest --record-mode=none`, live CLI offline demo producing `.xlsx`, inspect the generated workbook tabs and formula-safety.
