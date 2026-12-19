# 01. Database Architecture & Storage Guide

This repository uses a small Medallion architecture with three layers and one
SQLite database per template. The runtime is deterministic, costs zero, and
needs no server or paid service.

| Layer | Location | Contents | Retention |
| --- | --- | --- | --- |
| Bronze | `data/bronze/<template>/dt=YYYY-MM-DD/raw.jsonl.gz` | Append-only raw HTTP bodies plus fetch metadata | `BRONZE_RETENTION_DAYS` (default 7), pruned only after a successful run |
| Silver | `data/silver/<template>.db` | Clean structured rows, crawl queue, change history, quarantine, dead letters, run audit | Long-lived; completed queue rows 14 days, DLQ 30 days, weekly `VACUUM` |
| Gold | `data/gold/<template>/` | Latest validated `.xlsx` workbook and requested tabular formats | Overwritten atomically on success; untouched on failure |

## 1. Why one SQLite file per template

Each template (`ecommerce`, `jobs`, `b2b_leads`, any template added with
`scrape-tool new-template`) owns `data/silver/<template>.db`.

- Jobs never contend with leads for write locks or schema changes.
- A recall-gate abort for one template cannot touch another template's data.
- Deleting or rebuilding one vertical is a single-file operation.
- All templates share the same table contract, so the engine is identical.

Raw HTML is never stored in SQLite. It lives only in compressed Bronze JSONL
with a short retention window.

## 2. Connection setup and crash recovery

`storage/state_db.py::StateDB` opens each connection and executes:

```sql
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;
```

`StateDB.__init__` then calls `initialize()` (schema creation) and
`recover_stale_processing()`. The recovery statement resets any queue row left
in `status = 'processing'` by a crashed process back to `pending` and clears
its `run_id`, so the next run can re-fetch it safely. Re-processing is
idempotent because Silver rows are UPSERTed on `canonical_id`.

`initialize()` runs `PRAGMA journal_mode=WAL` again after schema creation so
the mode survives fresh files and migrations. All write methods are wrapped in
short transactions (`BEGIN IMMEDIATE` / commit / rollback).

## 3. STRICT table schema

Every table is declared `STRICT`. Timestamps are ISO-8601 UTC strings with
microseconds. `price_amount` is stored as decimal text so `Decimal` values
round-trip exactly through SQLite.

### `runs`

| Column | Type | Notes |
| --- | --- | --- |
| `run_id` | TEXT PK | `<template>-<UTC timestamp>-<short uuid>` or caller supplied |
| `template_name` | TEXT | |
| `started_at_utc`, `finished_at_utc` | TEXT | `finished_at_utc` is set on completion |
| `status` | TEXT | `running`, `success`, `dry_run`, `aborted_gate`, `failed` |
| `urls_fetched`, `urls_failed` | INTEGER | |
| `rows_clean`, `rows_quarantined` | INTEGER | clean rows after dedupe; invalid rows |
| `gate_reason` | TEXT | Human-readable contract/recall gate message |
| `config_json` | TEXT | Keywords, sources, formats, page cap, offline flag |

`runs` doubles as the audit trail and the recall-gate baseline source. The
7-day baseline is the median `rows_clean` of previous `status='success'` runs
for the same template inside a 7-day window, excluding the current `run_id`.

### `url_queue`

| Column | Type | Notes |
| --- | --- | --- |
| `url_hash` | TEXT PK | First 32 hex chars of SHA-256 of the URL |
| `url` | TEXT | Normalized absolute URL |
| `adapter_name` | TEXT | Source that owns the URL |
| `keyword` | TEXT | Reserved for keyword-scoped seeds |
| `page_number` | INTEGER | 1-based frontier depth |
| `status` | TEXT | `pending`, `processing`, `done`, `failed` |
| `run_id` | TEXT FK -> `runs(run_id)` | Last run that processed the URL |
| `attempts` | INTEGER | Incremented each time the row is popped |
| `created_at_utc`, `updated_at_utc`, `completed_at_utc` | TEXT | |

The frontier enqueues seeds and discovered pages once per `url_hash`.
`pop_pending` atomically moves a row from `pending` to `processing`.
`mark_queue_done` / `mark_queue_failed` finalize it. Completed rows older than
`QUEUE_RETENTION_DAYS` (default 14) are pruned after a successful run.

### `clean_items`

| Column | Type | Notes |
| --- | --- | --- |
| `canonical_id` | TEXT PK | Deterministic id from SKU or canonical URL |
| `source_url`, `adapter_name`, `title` | TEXT | Required core fields |
| `sku` | TEXT | Optional stable business key |
| `price_amount` | TEXT | Decimal text, nullable; exported as numeric |
| `price_currency` | TEXT | ISO-4217 code, nullable |
| `posted_at_utc`, `fetched_at_utc` | TEXT | UTC timestamps |
| `price_raw`, `posted_raw` | TEXT | Original strings for audit |
| `extra_attributes` | TEXT | JSON object of template/site-specific fields |
| `row_hash` | TEXT | SHA-256 of business fields used for change detection |
| `change_status` | TEXT | `NEW`, `UPDATED`, `UNCHANGED`, `DELISTED` |
| `first_seen_at_utc`, `last_seen_at_utc` | TEXT | Observation window |
| `last_run_id` | TEXT | Last run that saw or delisted the row |
| `miss_count` | INTEGER | Consecutive completed-run misses |
| `is_active` | INTEGER | `1` = live, `0` = delisted |
| `updated_at_utc` | TEXT | Last mutation time |

Index: `idx_clean_items_adapter(adapter_name, is_active)`.

### `change_history`

`id` (autoincrement), `canonical_id`, `run_id`, `change_type`, `field_name`,
`old_value`, `new_value`, `detected_at_utc`. Indexed by `run_id`.

A row is appended when a record is first inserted (`NEW`), when a tracked field
actually changes (`UPDATED`), and when a record is delisted (`DELISTED`).
Unchanged observations do not write history. The current `Change_Log` sheet
shows entries for the current run.

### `quarantine_log`

`id` (autoincrement), `run_id` FK -> `runs(run_id)`, `source_url`,
`error_reason`, `raw_payload`, `logged_at_utc`. Indexed by `run_id`.

Rows rejected by the Pydantic gate are logged with a readable reason (first
errors, capped) and the raw payload JSON (capped). They never enter
`clean_items`.

### `dead_letter_queue`

`url_hash` PK, `url`, `http_status`, `error_message`, `failed_at_utc`,
`adapter_name`, `run_id`.

Permanent failures (4xx other than 429, SSRF/robots denials, parse errors) and
transient failures that exhausted retries land here. Entries older than
`DEAD_LETTER_RETENTION_DAYS` (default 30) are pruned after a successful run.

### `meta`

Key/value store. Currently records `last_vacuum_at_utc` for the 7-day `VACUUM`
cadence.

## 4. Hybrid schema: core columns + JSON extras

Core fields that every template shares live in typed columns. Anything else the
adapter emits is cleaned recursively and stored in `extra_attributes` as a JSON
object. At export time `flatten_clean_items` parses that JSON and expands its
keys into columns without letting extras overwrite core columns.

Examples of extras: availability, star rating, company, location, salary range,
phone in E.164, employee count.

## 5. UPSERT and change detection

For each validated clean row, the runner calls `StateDB.upsert_record`:

1. **New `canonical_id`**: INSERT with `change_status='NEW'`, `miss_count=0`,
   `is_active=1`, and `first_seen_at_utc = last_seen_at_utc = fetched_at_utc`.
   A `change_history` row (`NEW`, field `record`) is appended.
2. **Existing id, different `row_hash`**: UPDATE the row, set
   `change_status='UPDATED'`, refresh `last_seen_at_utc`, reset `miss_count=0`,
   and append one `change_history` row per changed core/extra field.
   For example, a price change from 51.77 to 99.99 produces `UPDATED` entries
   for `price_amount` and `price_raw`. A previously delisted row that reappears
   is reactivated and logs `is_active` 0 -> 1.
3. **Existing id, same `row_hash` (and active)**: refresh `last_seen_at_utc` and
   `last_run_id`, set `change_status='UNCHANGED'`; no history rows.
4. **Delisting**: only for sources that completed the crawl (at least one page
   fetched, no failures, and pages fetched below the `max_pages` cap).
   `mark_missing_delisted` increments `miss_count` for active rows of that
   adapter whose `last_seen_at_utc` is older than the current run start. When
   `miss_count >= delist_after_misses` (default 2), the row gets
   `is_active=0`, `change_status='DELISTED'`, and a `DELISTED / record` history
   entry. Sources stopped by `max_pages` or fetch failures are excluded, so a
   capped crawl can never falsely delist rows.

## 6. Retention and maintenance

After a successful run the runner performs:

- Bronze partition prune older than `BRONZE_RETENTION_DAYS`.
- Completed queue prune older than `QUEUE_RETENTION_DAYS`.
- Dead-letter prune older than `DEAD_LETTER_RETENTION_DAYS`.
- `vacuum_if_due`: `VACUUM` and update `meta.last_vacuum_at_utc` when at least
  7 days have passed since the previous vacuum.

`scrape-tool prune [-t TEMPLATE] [--bronze-days N] [--queue-days N]
[--dlq-days N]` runs the same maintenance manually.

Gate-aborted runs do not prune and do not modify `clean_items`,
`change_history`, or `quarantine_log`. Bronze may already contain the raw pages
fetched during that aborted run, which is useful for repair.

## 7. Bridging SQLite to Polars and DuckDB

The runtime path reads Silver through `StateDB.fetch_clean_items`, flattens to
Polars, profiles with Polars expressions, and writes Gold with XlsxWriter. The
`duckdb` dependency is installed for ad-hoc analysis without touching the hot
path. Example read-only bridge:

```sql
ATTACH 'data/silver/jobs.db' AS scrape_db (TYPE SQLITE, READ_ONLY);
SELECT count(*) FROM scrape_db.clean_items WHERE is_active = 1;
SUMMARIZE scrape_db.clean_items;
```

In Python: `duckdb.connect()` then `con.execute("ATTACH ... (TYPE SQLITE,
READ_ONLY)")`, `.fetchdf()` / `.pl()` for analysis. Use read-only mode so
analytics can never corrupt crawl state.

## 8. Files and modules

- `src/scrape_excel_pipeline/storage/state_db.py`: schema, UPSERT, change
  history, queue, baseline, prune, vacuum, crash recovery.
- `src/scrape_excel_pipeline/storage/bronze.py`: gzip JSONL append/read/prune.
- `src/scrape_excel_pipeline/models.py`: `CleanRecord`, canonical id and
  `row_hash` computation.
- Tests: `tests/test_state_db.py`, `tests/test_bronze.py`,
  `tests/test_runner_offline.py`.
