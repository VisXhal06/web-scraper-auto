# 01. Database Architecture & Storage Guide

This repository uses a small Medallion architecture with three layers and one
SQLite database per template. The runtime is deterministic, costs zero, and
needs no server or paid service.

| Layer | Location | Contents | Retention |
| --- | --- | --- | --- |
| Bronze | `data/bronze/<template>/dt=YYYY-MM-DD/raw.jsonl.gz` | Append-only raw HTTP bodies plus fetch metadata | `BRONZE_RETENTION_DAYS` (default 7), pruned only after a successful run |
| Silver | `data/silver/<template>.db` | Clean structured rows, crawl queue, change history, quarantine, dead letters, run audit | Long-lived; per-table retention (section 6), weekly `VACUUM` |
| Backups | `data/backups/<name>-*.db` (`.duckdb` for DuckDB stores) | Pre-migration and `scrape-tool db backup` copies of templates and contacts stores | Newest 5 per name and backend |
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

`StateDB.__init__` then calls `initialize()`, which applies pending schema
migrations (section 9) before anything else is written, and then
`recover_stale_processing()`. The recovery statement resets any queue row left
in `status = 'processing'` by a crashed process back to `pending` and clears
its `run_id`, so the next run can re-fetch it safely. Re-processing is
idempotent because Silver rows are UPSERTed on `canonical_id`.

Recovery is skipped while another run holds a live run lock (section 11), so
opening the DB from `scrape-tool prune` or a second process cannot steal the
in-flight rows of a running scrape. `PipelineRunner` opens the DB with
`recover_on_open=False` and recovers only after it has taken the lock.

`initialize()` sets `PRAGMA journal_mode=WAL` after the migrations so the mode
survives fresh files and upgrades. All write methods are wrapped in short
transactions (`BEGIN IMMEDIATE` / commit / rollback).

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
`adapter_name`, `run_id`, `failure_count` (schema v2, default 1),
`first_failed_at_utc` (schema v2).

A repeat failure of the same URL UPSERTs the row: `failure_count` is
incremented, `first_failed_at_utc` keeps the first failure time, and the last
error, HTTP status, `failed_at_utc`, adapter, and run are overwritten. Rows
that existed before v2 are backfilled with `failure_count = 1` and
`first_failed_at_utc = failed_at_utc`.

Permanent failures (4xx other than 429, SSRF/robots denials, parse errors) and
transient failures that exhausted retries land here. Entries older than
`DEAD_LETTER_RETENTION_DAYS` (default 30) are pruned after a successful run.

### `meta`

Key/value store. Records `last_vacuum_at_utc` for the 7-day `VACUUM`
cadence and `run_lock` while a run is in progress (section 11).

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

Because CI restores the Silver DB from the previous run, each DB lives for a
long time. Every table that grows without bound has a retention rule. The
runner applies them only after a **successful** run, in this order:

| What | Setting (`limits:` in `config/targets.yaml` / env) | Default | Rule |
| --- | --- | --- | --- |
| Bronze partitions | `bronze_retention_days` / `BRONZE_RETENTION_DAYS` | 7 | Delete `dt=` folders older than N days |
| `url_queue` | `queue_retention_days` / `QUEUE_RETENTION_DAYS` | 14 | Delete `done` rows completed more than N days ago |
| `dead_letter_queue` | `dead_letter_retention_days` / `DEAD_LETTER_RETENTION_DAYS` | 30 | Delete rows whose last failure is older than N days |
| `change_history` | `change_history_retention_days` / `CHANGE_HISTORY_RETENTION_DAYS` | 180 | Delete rows with `detected_at_utc` older than N days |
| `quarantine_log` | `quarantine_retention_days` / `QUARANTINE_RETENTION_DAYS` | 30 | Delete rows with `logged_at_utc` older than N days |
| Delisted `clean_items` | `delisted_retention_days` / `DELISTED_RETENTION_DAYS` | 90 | Delete `is_active = 0` items last seen more than N days ago, plus all their `change_history` rows |
| `runs` | `runs_retention_days` / `RUNS_RETENTION_DAYS` | 90 | Delete finished runs older than N days, except the protected ones below |

`prune_runs` never deletes:

- successful runs finished inside the 7-day recall-baseline window (the same
  filter `get_run_baseline` uses), even when the retention is shorter;
- the most recent successful run;
- unfinished runs (`finished_at_utc IS NULL`);
- runs still referenced by the `url_queue.run_id` or `quarantine_log.run_id`
  foreign keys. Quarantine is pruned before runs so its references are freed
  first. `change_history.run_id` and `dead_letter_queue.run_id` are plain text,
  not foreign keys, so they may outlive their run row.

Finally `vacuum_if_due` runs `VACUUM` and updates `meta.last_vacuum_at_utc`
when at least 7 days have passed since the previous vacuum.

`scrape-tool prune [-t TEMPLATE] [--bronze-days N] [--queue-days N]
[--dlq-days N]` runs the same maintenance manually; history, quarantine,
delisted, and runs use the configured settings.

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

The contacts pipeline (`scrape-tool contacts`) additionally offers a native
DuckDB storage backend selected with `--backend duckdb` or
`CONTACTS_BACKEND=duckdb` (default stays SQLite). Its Silver file is
`data/duckdb/contacts.duckdb` (`DUCKDB_DIR`), with the same tables, constraints,
UPSERT/history/delisting semantics, and fetch results as the SQLite contacts
store; see [docs/06_contacts_and_pii.md](06_contacts_and_pii.md) for details
and DuckDB limitations. The template pipeline (`scrape-tool run`) and its
per-template SQLite DBs are unchanged.

## 8. Files and modules

- `src/scrape_excel_pipeline/storage/state_db.py`: schema, `MIGRATIONS`,
  `SCHEMA_VERSION`, UPSERT, change history, queue, baseline, retention, run
  lock, vacuum, crash recovery.
- `src/scrape_excel_pipeline/storage/sqlite_ops.py`: store-agnostic helpers
  (migration runner, backup API, backup pruning, health check, run lease)
  shared with the contacts store.
- `src/scrape_excel_pipeline/storage/bronze.py`: gzip JSONL append/read/prune.
- `src/scrape_excel_pipeline/models.py`: `CleanRecord`, canonical id and
  `row_hash` computation.
- `src/scrape_excel_pipeline/contacts/storage.py` and `storage_duckdb.py`:
  contacts stores with their own `MIGRATIONS`, run lock and retention
  (section 13).
- Tests: `tests/test_state_db.py`, `tests/test_state_db_migrations.py`,
  `tests/test_state_db_retention.py`, `tests/test_run_lock.py`,
  `tests/test_cli_db.py`, `tests/test_contacts_db_maintenance.py`,
  `tests/test_bronze.py`, `tests/test_runner_offline.py`.

## 9. Schema migrations

The schema version is stored in `PRAGMA user_version`. A DB created before
migrations existed has version 0 but already holds every table.
`storage/sqlite_ops.py::apply_migrations` runs on every open:

1. Read `user_version`. If it is higher than the newest known version, raise
   `SchemaTooNewError` before writing anything (the file stays byte-identical).
   This happens when an older checkout opens a DB written by newer code.
2. If migrations are pending and the file already has tables, write a backup
   with the SQLite backup API to
   `data/backups/<stem>-pre-v<target>-<UTC timestamp>.db` (`BACKUP_DIR`
   overrides the folder) and keep the newest 5 backups for that stem.
3. Apply each pending migration in order, each inside its own
   `BEGIN IMMEDIATE ... COMMIT`, and set `user_version` in the same
   transaction. A failure rolls back that step and leaves the version unchanged.

Current versions (`SCHEMA_VERSION = 3`):

| Version | Name | Change |
| --- | --- | --- |
| 1 | `baseline_schema` | The original schema (`SCHEMA_SQL`) with `CREATE ... IF NOT EXISTS`, so it is safe on fresh and pre-migration DBs |
| 2 | `dead_letter_failure_count` | `dead_letter_queue.failure_count INTEGER NOT NULL DEFAULT 1`, `first_failed_at_utc TEXT`; backfills `first_failed_at_utc = failed_at_utc` |
| 3 | `retention_indexes` | Indexes `change_history(canonical_id)`, `change_history(detected_at_utc)`, `quarantine_log(logged_at_utc)`, `clean_items(is_active, last_seen_at_utc)` |

### How to add a migration

1. Never edit `SCHEMA_SQL` or an existing migration. Shipped DBs already ran
   them, so an edit would never reach them and would make fresh and upgraded
   DBs differ.
2. Write the change as **additive** SQL: `CREATE TABLE/INDEX IF NOT EXISTS`,
   `ALTER TABLE ... ADD COLUMN` (with a `DEFAULT` when `NOT NULL`), and
   backfilling `UPDATE`s. Do not drop or rename tables or columns: an older
   checkout reading the DB would break, and the change cannot be rolled back
   by restoring code alone.
3. Add a module constant (for example `_V4_...`) in `state_db.py` and append
   `sql_migration(4, "short_name", _V4_...)` to `MIGRATIONS`. `SCHEMA_VERSION`
   follows automatically. For logic that SQL cannot express, use
   `Migration(4, "name", apply_fn)`. `apply_fn(conn)` runs inside the
   transaction and must not commit.
4. Update the code that reads or writes the new column.
5. Add tests to `tests/test_state_db_migrations.py`: a fresh DB reaches the new
   version, and the frozen v0 legacy DB upgrades with every row kept and the
   backfill correct. Update the version assertion.
6. Update the table above and the column docs in section 3.
7. Locally, run `scrape-tool db migrate -t <template>` on a copy of a real DB,
   then `scrape-tool db check -t <template>`.

CI applies the migration automatically on the first scheduled run after merge
(the restored DB is upgraded on open). The pre-migration backup stays on the
runner only, so download the previous `silver-<template>` artifact first if you
want an offline copy.

## 10. Health check

`scrape-tool db check -t <template>` calls
`sqlite_ops.check_database(path, expected_version=SCHEMA_VERSION)`:

- `PRAGMA integrity_check` must return `ok`;
- `PRAGMA foreign_key_check` must return no rows;
- `PRAGMA wal_checkpoint(TRUNCATE)` folds the WAL into the main file and must
  not be blocked;
- `user_version` must equal the code's `SCHEMA_VERSION`;
- a missing file, a "malformed" or "not a database" error is a problem, not a
  crash.

It exits 1 and prints every problem. In `daily_scrape.yml` the step
`dbcheck` runs after the scrape, and the Silver artifact is uploaded only when
both `steps.scrape.outcome` and `steps.dbcheck.outcome` are `success`, so a
damaged DB never replaces the last good one.

## 11. Run lock (one run at a time per template)

`PipelineRunner.run` takes a lease in `meta` (`key = 'run_lock'`) inside
`BEGIN IMMEDIATE` before it creates the `runs` row. The value is JSON:
`{run_id, acquired_at_utc, expires_at_utc, owner}`, where owner is
`<host>/<pid>`.

- A live lease held by another `run_id` raises `RunLockedError`. The CLI exits
  1 with the holder and expiry, and the Streamlit UI shows a warning. No `runs`
  row is written and no alert is sent.
- A lease past `expires_at_utc` (TTL `run_lock_ttl_hours` /
  `RUN_LOCK_TTL_HOURS`, default 6) is taken over with a `run_lock_taken_over`
  warning log. This covers a process that was killed hard.
- Heartbeat: the runner renews the lease (`expires_at_utc = now + TTL`) at the
  top of every page-loop iteration and once more right before the Silver
  writes. Renewal is one guarded `UPDATE` (`sqlite_ops.renew_run_lease`) that
  only matches while this `run_id` still owns the lease, so a run longer than
  the TTL is never taken over while it is alive. If the lease is gone or owned
  by another run (taken over, or cleared with `db unlock --force`), renewal
  raises `RunLockedError`: the run stops before writing Silver or Gold, is
  marked `failed`, and leaves the other run's lease alone.
- The lease is released in `finally` (success, `aborted_gate`, `dry_run`, or
  exception), and only if this run still owns it.

`scrape-tool db stats` shows the current holder. A hard-killed local run blocks
new runs of that template until the TTL expires, or until an operator runs
`scrape-tool db unlock` (section 12).

## 12. Operator commands (`scrape-tool db`)

| Command | Writes? | What it does |
| --- | --- | --- |
| `db check -t X` | WAL checkpoint only | Health check above; exit 1 on any problem |
| `db stats -t X` | No (read-only) | Row count per table, active vs delisted items, file size (db + WAL), schema version, run lock, last 5 runs (id, status, rows) |
| `db history -t X --id CANONICAL_ID` | No (read-only) | That item's `change_history` rows in time order |
| `db backup -t X [--keep 5]` | Backup dir only | Consistent copy via the SQLite backup API to `data/backups/<template>-<UTC ts>.db`, then keep the newest N |
| `db migrate -t X` | Yes | Apply pending migrations now and print `vN -> vM` (otherwise they run on the next open) |
| `db list` | No (read-only) | Every Silver DB under `SQLITE_DIR` and `DUCKDB_DIR`: kind (`template`, `contacts`, `niche`, `other`), backend, size, schema version, last run start (`busy` when a DuckDB file is open elsewhere) |
| `db unlock -t X [--force]` | `meta.run_lock` / lock file only | Show the run lock (run, acquired, expires, owner host/pid). An expired lock is cleared; a live lock is refused (exit 1) unless `--force`, which clears it and logs a `run_lock_force_cleared` warning |

Every command except `list` takes exactly one target:

- `-t X`: an existing template under `templates/` with an existing DB file.
- `--store NAME`: a contacts store, `contacts` (base) or `contacts_<slug>`
  (niche from `scrape-tool find`). The name must match `^[a-z0-9][a-z0-9_-]{0,99}$`
  (no path parts, so `../x` is rejected) and the file must exist as
  `SQLITE_DIR/NAME.db` or `DUCKDB_DIR/NAME.duckdb`. When both exist, add
  `--backend sqlite|duckdb`.

The commands never create an empty DB. `history --store` looks up
`change_history.canonical_id`: a contact id, or a company domain for company
rows. Contacts history holds `UPDATED` and `DELISTED` entries (inserts are not
logged).

Use `--force` only when the holder process is known to be dead (for example
`db stats` shows an owner `host/pid` that no longer exists). Clearing a live
lock lets two runs write to the same DB.

## 13. Contacts and niche stores

The contacts stores (`contacts`, `contacts_<slug>`) have the same safety net as
template DBs:

- **Migrations.** SQLite stores use `PRAGMA user_version` through
  `sqlite_ops.apply_migrations` (`contacts/storage.py::MIGRATIONS`). DuckDB has
  no `user_version`, so the version lives in `meta.schema_version`
  (`storage_duckdb.py::MIGRATIONS`, applied by `apply_duckdb_migrations`; each
  step and its version bump commit in one transaction). In both, version 1 is
  the schema as it shipped before migrations, frozen with `IF NOT EXISTS`, so a
  legacy store (version 0) upgrades in place. A non-empty store is backed up
  first (`data/backups/<name>-pre-v1-<ts>.db` or `.duckdb`; DuckDB copies use
  `COPY FROM DATABASE`, because Windows does not allow copying an open DuckDB
  file). A too-new store raises `SchemaTooNewError` before any write.
- **Run lock.** `ContactsRunner` takes the lock before it writes the `runs` row
  and releases it in `finally`, with the same TTL (`run_lock_ttl_hours`). A
  second run on the same store fails with `RunLockedError` (CLI exit 1); different
  niche stores never block each other. The runner renews the lock before each
  company and right before the Silver writes (`renew_run_lock`, the same
  heartbeat as section 11); a lost lock aborts the run with `RunLockedError`.
  - SQLite: the `meta.run_lock` lease, exactly as in section 11.
  - DuckDB: a lock file `NAME.duckdb.lock` next to the DB with the same JSON.
    DuckDB lets only one process open a file read-write, so a second process
    could never read a lease stored inside the DB; the file is created
    atomically and checked before the DB is written. If another process has the
    DuckDB file open, the open itself fails and is reported as
    `RunLockedError` too. Because the store is opened read-write before the
    lock is taken, a successful open proves no other process holds it: a
    live-looking lock file written by a different `host/pid` is a crash
    leftover and is taken over with a `run_lock_stale_file_taken_over` warning.
    A live lock file owned by this same process is still refused (a second
    read-write connection inside one process succeeds). Renewal rewrites the
    file atomically (temp file plus `os.replace`).
  - The `find` pre-check (before any search request) only reads the lock file
    and does not open the store, so a live-looking file left by a crash still
    blocks `find` until it expires; the message names `scrape-tool db unlock`.
    `scrape-tool contacts` on that store takes it over as above.
- **Retention** after a successful run (`apply_store_retention`), using the
  settings from section 6: dead letters, change history, quarantine, delisted
  contacts (and their history), delisted companies with no contacts left (and
  their history), then runs. `runs` are kept while any `contacts`,
  `companies`, `change_history`, `quarantine_log` or `dead_letter_queue` row
  still references them, plus the same baseline/latest-success protection as
  `prune_runs`. Weekly compaction: `VACUUM` (SQLite) or `CHECKPOINT` (DuckDB).
- **Health check.** `db check --store` runs `check_database` for SQLite. For
  DuckDB it opens the file read-only, counts every expected table and checks
  `meta.schema_version` (DuckDB has no integrity or foreign-key check pragma).
- **Prune.** `scrape-tool prune` without `-t` also prunes every contacts store
  it finds. It holds that store's run lock (`prune-<ts>` run id) for the whole
  retention and `VACUUM`/`CHECKPOINT`, so a run that starts mid-prune is
  refused instead of colliding with it; a store whose lock is live (or whose
  DuckDB file is open elsewhere) is skipped with a message. A SQLite file whose
  name is also a template name (for example a template `contacts_x`) is that
  template's DB and is never treated as a contacts store, as in `db list`.

Current contacts schema versions: SQLite 1 (`baseline_schema`), DuckDB 1
(`baseline_schema`). Add contacts migrations the same way as section 9, in
`contacts/storage.py` or `contacts/storage_duckdb.py`, with tests in
`tests/test_contacts_db_maintenance.py`.
