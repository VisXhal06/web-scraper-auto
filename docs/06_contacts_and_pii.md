# 06 - Company contacts enrichment and PII policy

## What it does

`scrape-tool contacts` reads a CSV of companies. For each unique company website it collects
the organisational contact points that the company publishes on its own public site:

- generic role or department emails
- phone numbers
- WhatsApp numbers

It also labels each site as `IT_RELEVANT`, `NON_IT` or `UNCERTAIN`, using transparent
weighted keyword cues.

Pipeline (`src/scrape_excel_pipeline/contacts/runner.py`):

1. `catalog.load_catalog` normalises each URL, deduplicates by domain, and skips invalid,
   social and directory rows.
2. Fetch pages with the shared `core.fetcher.PoliteFetcher`. It applies the SSRF guard on
   every hop, robots.txt, per-domain pacing, retries and soft-block detection.
   - Each company gets its homepage plus at most 3 same-site contact, about or enquiry pages.
   - Those pages are ranked by keyword and then sorted by URL.
   - Team, people, leadership and profile pages are never crawled, even when a positive
     keyword also matches.
   - A redirect to a social, directory or site-builder host counts as a page failure (dead
     letter) and does not widen the company's site roots.
3. `extract.extract_contacts_from_html` reads contacts from mailto/tel/WhatsApp links,
   Cloudflare `cfemail`, data attributes, JSON-LD, and visible text with context gates.
4. `policy.apply_contact_policy` drops PII at the edge (see below).
5. The raw HTML is redacted with `policy.redact_text` and then appended to Bronze at
   `data/bronze/contacts/dt=YYYY-MM-DD/raw.jsonl.gz`.
6. `merge_extractions` merges the contacts. The classifier labels the site. Pydantic
   `ContactRow` and `CompanyRow` validate every row; invalid rows go to `quarantine_log`.
7. The recall gate runs. It aborts when there are no clean contacts, or when the count
   drops more than 25% below the 7-day median.
   - If the gate aborts, nothing is written to Silver or Gold.
   - Fetch failures go to `dead_letter_queue`.
   - A page that fails extraction, for example pathologically nested JSON-LD, goes to
     `dead_letter_queue` as `parse_error: <ExceptionType>`. The rest of the batch continues.
8. Silver UPSERT into the selected store: `data/silver/contacts.db` by default (SQLite),
   or `data/duckdb/contacts.duckdb` when the DuckDB backend is selected. Both use
   `row_hash` and `change_history`.
9. Delisting runs after 2 consecutive misses. It only applies to companies whose crawl
   completed: homepage fetched, no page failures, link list not capped.
10. Gold export to `data/gold/contacts/contacts_catalog.{xlsx,csv,...}`. The workbook has
    5 tabs and is formula-safe.
11. Bronze partitions are pruned only after a successful run.

Runtime cost is zero: deterministic Python only, no LLM calls.

## Input CSV

UTF-8 (a BOM is fine) with a header row. Required columns:

| column            | meaning                                          |
|-------------------|--------------------------------------------------|
| `company_name`    | Display name (required, cleaned)                 |
| `company_website` | Homepage URL or bare domain, e.g. `acme.co.in`    |
| `website_title`   | Free-text title, kept for reference              |

The following rows are skipped and logged to `quarantine_log` with a `catalog_skipped:`
reason. The `duplicate_of` field holds the CSV row number of the first row with that domain.

- `missing_company_name`
- `missing_website`
- `invalid_website`
- `directory_or_social` (Facebook, LinkedIn, JustDial, IndiaMART and similar)
- `duplicate_domain`

Valid rows beyond `--limit` are not quarantined. They are counted as `rows_beyond_limit`
in the run summary and the `Summary_KPIs` tab.

## PII policy and lawful basis

**Lawful basis.** The lawful basis is legitimate interest in published B2B organisational
contact points:

- Only logged-out, public pages are fetched. The tool never goes behind logins or paywalls.
- robots.txt is respected. Fetching fails closed when robots.txt returns 401/403/5xx, a
  network error or a malformed file. A 404 means there are no restrictions.
- Personal data is dropped at the edge, before Bronze, Silver, logs or export.

**Email rules** (`contacts/policy.py`, pure functions). An email is kept only when both of
these hold:

- Its local part is *exactly* a generic role or department mailbox from `ROLE_EMAIL_LOCALS`.
  - Examples: `info`, `contact`, `sales`, `support`, `hr`, `careers`, `hello`,
    `enquiry`/`enquiries`, `inquiry`, `office`, `admin`, `business`, `marketing`,
    `billing`, `accounts`, `team`.
  - Matching is exact, so `sales.john@` is not a role mailbox.
  - Titles that identify one person (`ceo`, `director`, `founder`) are excluded.
- Its domain's registrable root is the company's own site root. Subdomains count, and so
  do redirect targets.

Any other own-domain address is treated as personal and dropped with reason
`personal_email_dropped`. Examples: `firstname@`, `firstname.lastname@`, `f.lastname@`,
`john123@`.

Off-domain addresses, such as `gmail.com` or a partner's domain, are dropped as
`foreign_domain_email_dropped`.

Dropped values are only counted, never stored:

- The counts are unique per company, computed in memory with one-way digests.
- They appear in the run summary, the CLI output and the `Summary_KPIs` tab.
- The values never appear in quarantine, logs, Bronze, Silver or Gold.

**Context and Bronze scrubbing.** Context windows on kept contacts and archived HTML are
scrubbed by `redact_text`. Any email not allowed by the policy becomes `[email-redacted]`.
This covers:

- plain and `mailto:` addresses
- percent-encoding, including nested forms (`%40`, `%2E`, `%6A`, `%2540`)
- HTML entities (`&#64;`, `&#x40;`, `&#46;`, `&commat;`, `&period;`)
- JSON/JavaScript escapes (`\u0040`, `\x40`), as found in JSON-LD and inline scripts
- `(at)`/`[dot]` obfuscation
- Cloudflare `cfemail` hex payloads

Each escape sequence counts as one character, so the whole encoded address is replaced.
The keep/drop decision is made on the decoded address.

User-supplied CSV cells logged to `quarantine_log` have every email replaced, in any
encoding, because no domain is trusted for CSV input. Discovered links whose URL carries
an email are never fetched, and URLs written to the dead letter queue, logs and Bronze are
redacted the same way.

Redaction is best-effort pattern matching. Anything that is not a recognisable email form
stays in the archived HTML, for example a person's name as plain text.

**Phones and WhatsApp.** A number is kept only when it was published on the company's own
site through one of these existing extraction rules:

- `tel:` or WhatsApp links
- phone data attributes
- JSON-LD `telephone`
- visible text that passes the positive/negative context gates

Numbers found on pages outside the company's site root are dropped as
`off_site_source_dropped`. Kept numbers are treated as the organisation's published
business contact points. There is no separate mobile-versus-person heuristic.

**Retention.**

- Bronze partitions are deleted after `BRONZE_RETENTION_DAYS` (default 7), only after a
  successful run.
- Silver rows that disappear from a completed crawl are delisted after 2 consecutive misses.
- In a full run (no `--limit`), companies removed from the CSV are delisted after 2 misses.

## Storage backends

`scrape-tool contacts` supports two storage backends. SQLite stays the default.

| backend | file | selection |
|---------|------|-----------|
| `sqlite` (default) | `data/silver/contacts.db` | default, `--backend sqlite`, `CONTACTS_BACKEND=sqlite` |
| `duckdb` (optional) | `data/duckdb/contacts.duckdb` | `--backend duckdb`, `CONTACTS_BACKEND=duckdb`, or `contacts.backend: "duckdb"` in `config/targets.yaml` |

The file locations honour `SQLITE_DIR` and `DUCKDB_DIR` (both default under
`DATA_DIR`). `--backend` overrides `CONTACTS_BACKEND`, which overrides the YAML
setting. An unknown backend name fails the run with exit code 1 before any
store is opened. The chosen backend is recorded in the run config.

Both backends implement the same repository contract
(`contacts/repository.py::ContactRepository`) and share all business logic in
`contacts/storage.py::_ContactStoreBase`: identical tables, columns, primary
keys, CHECK constraints, indexes, `row_hash` UPSERTs, per-field change history,
quarantine log, dead-letter upsert, misses/delisting rules, baseline median, and
deterministic fetch ordering. They can be compared side by side in tests
(`tests/test_contacts_duckdb_storage.py`).

DuckDB backend notes and limitations:

- **Embedded single-writer lock.** DuckDB locks the database file to one writer
  process. Do not run two contacts writers (or a writer and a read-write
  analytics session) on the same file at once. Close the store before reopening
  the file in another process.
- **No WAL/PRAGMA pragmas.** DuckDB has its own storage format and does not
  expose SQLite's WAL, `PRAGMA`, or `STRICT` table options. All rows keep the
  same validation through PRIMARY KEY, CHECK, and FOREIGN KEY constraints. One
  fidelity difference: DuckDB 2.x rejects an UPDATE that touches a foreign-key
  column on a table that is itself referenced by another foreign key. To keep
  company re-upserts working once contacts exist, the DuckDB `companies` table
  keeps `last_run_id` as a plain column without the `runs(run_id)` foreign key;
  `contacts.company_domain -> companies.domain` and the other run foreign keys
  remain enforced.
- **Backups.** Copy `data/duckdb/contacts.duckdb` only after the store is
  closed, or use `EXPORT DATABASE 'backup_dir'` from a DuckDB session when the
  file must stay open. The SQLite `scrape-tool db ...` commands apply only to
  per-template SQLite files.
- **Analytics.** Read-only inspection can run while no writer is active:
  `duckdb.connect('data/duckdb/contacts.duckdb', read_only=True)`. SQLite
  contact Silver DBs can also be attached read-only in DuckDB.
- **Parity with SQLite semantics.** Retention/pruning is not implemented for
  either contacts store yet; the `scrape-tool prune` and `scrape-tool db`
  commands target the template SQLite databases only.

## CLI

```powershell
uv run scrape-tool contacts --catalog companies.csv
uv run scrape-tool contacts --catalog companies.csv --limit 50 --formats xlsx,csv
uv run scrape-tool contacts --catalog companies.csv --backend duckdb
uv run scrape-tool contacts --catalog tests/fixtures/contacts/companies.catalog.txt `
    --offline-fixtures tests/fixtures/contacts --dry-run
```

| flag                       | meaning                                                         |
|----------------------------|-----------------------------------------------------------------|
| `--catalog PATH`           | Input CSV (required)                                            |
| `--limit N`                | Crawl at most N unique companies; disables catalog-removal delist |
| `--formats a,b`            | xlsx,csv,tsv,parquet,json,jsonl,ods (default from config)       |
| `--offline-fixtures DIR`   | Serve pages from `DIR/manifest.json` instead of live HTTP       |
| `--dry-run`                | Fetch, extract and gate, without Silver or Gold writes          |
| `--backend sqlite\|duckdb` | Storage backend (default `sqlite`, or `CONTACTS_BACKEND`)       |
| `--config PATH`            | Alternate `targets.yaml`                                        |

The exit code is 0 on `success` or `dry_run`. It is 1 on a gate abort, invalid input, or
any other error.
