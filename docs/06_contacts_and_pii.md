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
11. Bronze partitions and aged Silver rows (retention below) are pruned only after a
    successful run.

The whole run holds the store's run lock (taken before the `runs` row is written,
renewed before each company and before the Silver writes, released in
`finally`), so two runs never write the same store at once. A run longer than
`RUN_LOCK_TTL_HOURS` keeps its lock; if the lock is lost anyway (for example
`db unlock --force`), the run aborts with `RunLockedError` before writing Silver.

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
- After every successful run, each store (base and every niche store, SQLite or DuckDB)
  applies the Silver retention settings: dead letters 30 d, quarantine 30 d, change
  history 180 d, delisted contacts and companies 90 d (with their history), runs 90 d
  (runs still referenced by any row, recent successful runs and the latest success are
  kept). `scrape-tool prune` applies the same rules on demand to every store it finds.
  Details: [docs/01 section 13](01_database_architecture.md).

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
- **Backups.** `scrape-tool db backup --store contacts` (or `contacts_<slug>`)
  writes `data/backups/<name>-<UTC ts>.duckdb` with `COPY FROM DATABASE`. It needs
  no writer to be active; a plain file copy of an open DuckDB file fails on Windows.
- **Run lock.** DuckDB stores use a lock file `<name>.duckdb.lock` next to the DB
  instead of the `meta` lease, because a second process cannot open the DuckDB
  file at all while a run has it open. Once a run (or `prune`) has the store
  open read-write, a live-looking lock file from another `host/pid` can only be
  a crash leftover, so it is taken over with a `run_lock_stale_file_taken_over`
  warning instead of blocking for up to 6 hours. `scrape-tool db unlock --store
  <name>` shows and clears it (see below).
- **Analytics.** Read-only inspection can run while no writer is active:
  `duckdb.connect('data/duckdb/contacts.duckdb', read_only=True)`. SQLite
  contact Silver DBs can also be attached read-only in DuckDB.
- **Schema version.** Stored in `meta.schema_version` (DuckDB has no
  `user_version`); upgrades and the too-new refusal work like SQLite.

## Store maintenance and locks

Every contacts store (`contacts` and each `contacts_<slug>`, SQLite or DuckDB) is
versioned, locked per run, pruned and checkable like a template DB:

```powershell
uv run scrape-tool db list
uv run scrape-tool db check --store contacts_it-companies
uv run scrape-tool db stats --store contacts
uv run scrape-tool db history --store contacts --id acme.co.in
uv run scrape-tool db backup --store contacts --keep 5
uv run scrape-tool db migrate --store contacts
uv run scrape-tool db unlock --store contacts_it-companies
uv run scrape-tool db unlock --store contacts_it-companies --force
```

- Add `--backend sqlite|duckdb` only when both `NAME.db` and `NAME.duckdb` exist.
- A run that finds the store locked exits 1 with the holder's run id, owner
  (`host/pid`) and expiry, and writes nothing. A SQLite lock left by a killed
  process expires after `RUN_LOCK_TTL_HOURS` (default 6); a DuckDB lock file
  left by a killed process is taken over by the next `contacts` run or `prune`.
  `db unlock` clears an expired lock at once; a live lock only with `--force`,
  which you should use only when the owner process is gone.
- Runs renew their lock as they go (heartbeat), so a long run is never taken
  over while alive.
- `scrape-tool prune` holds each store's lock while it prunes and vacuums; a
  store locked by a live run is skipped.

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

## Niche discovery: `scrape-tool find`

`scrape-tool find "<niche>"` goes from the internet to a clean CSV/XLSX in one
command. It searches the web for company websites, writes them to a catalog CSV,
and runs the contacts pipeline above on that catalog. The same crawl, PII policy,
validation, Silver and Gold rules apply.

Flow (`src/scrape_excel_pipeline/discovery/`):

1. `find.build_queries` builds the queries. The default is `"<niche> <location>"`.
   Repeated `--query` values replace it. Each query must be 1-600 characters and
   at most 75 words.
2. `search.make_search_provider` builds the configured client from
   `SEARCH_PROVIDER` (or `contacts.search_provider`, default `serper`):
   - **Serper** (`SerperSearchClient`, default):
     `POST https://google.serper.dev/search` with JSON body `q`,
     `gl` (`--country`, default `IN`, lowercased), `hl=en`, `num=20` and `page`
     (one-based, offset + 1). Headers: `X-API-KEY`, `Content-Type: application/json`,
     `Accept: application/json`, `Accept-Encoding: gzip`. Reads `organic[]`
     (`title`, `link`, `snippet`). Serper has no "more results" flag, so another
     page is requested while a full page of 20 linked results is returned and the
     page limit (10) is not reached. The free tier includes 2,500 queries with no
     card required.
   - **Brave** (`BraveSearchClient`, `SEARCH_PROVIDER=brave`):
     `GET https://api.search.brave.com/res/v1/web/search` with query params `q`,
     `count=20`, `offset` (page index 0-9), `country`, `search_lang=en`,
     `safesearch=moderate`, `result_filter=web`. Headers: `X-Subscription-Token`,
     `Accept: application/json`, `Accept-Encoding: gzip`. Reads `web.results[]`
     (`title`, `url`, `description`, `profile.name`) and
     `query.more_results_available`.
   - Both clients validate and DNS-pin the endpoint, send the key only in a
     request header, pace requests at least 1 s apart, and count every request
     (including retries) against the `--pages` budget.
3. Paging stops when the first of these happens:
   - the request budget (`--pages`) is used up
   - `more_results_available` is false (Brave) or fewer than 20 linked results
     are returned (Serper)
   - a page adds no new domains
4. When several queries are given, pages are fetched round-robin, so each query gets
   its first page before any query gets a second one.
5. A **minimized** record per search page is archived to Bronze at
   `data/bronze/discovery/dt=YYYY-MM-DD/raw.jsonl.gz`. The raw search payload is
   never archived, because descriptions/snippets, `extra_snippets` and `profile`
   blocks can carry people's names and phone numbers.
   - Per page: `run_id`, `provider`, `niche`, `query`, `offset`, `status_code`,
     `fetched_at_utc` (request time), `more_results_available`, `result_count`.
   - Per result, a kept company site: `{rank, url, title, kept: true,
     drop_reason: null}`, with emails redacted.
   - Per result, a dropped site (social, directory, listing/media, invalid):
     `{rank, host, kept: false, drop_reason}`. Only the host is kept, never the
     full URL or title, so `linkedin.com/in/<person>` leaves no person path.
   - Request headers are not archived, so the key never reaches Bronze.
6. `candidates.build_candidates` turns the results into catalog rows:
   - Result URLs must be `http`/`https` with a valid DNS hostname (letters, digits,
     hyphens, dots; IDNA allowed) and no userinfo. Anything else (`javascript:`,
     `=1+2.acme.com`, `=HYPERLINK(...)`) is skipped when the search payload is
     parsed, so it never reaches Bronze, the catalog or the drop counts.
   - Each result URL is reduced to its registrable root domain.
   - Social, directory, marketplace, job-board, listing and media hosts are dropped.
   - Rows are deduplicated by root, and the best rank wins.
   - The list is capped at `--limit`.
   - The company name comes from Brave's `profile.name` when present. Serper has
     no profile block, so its title is used. If that is missing, the title segment
     that matches the domain is used, with ` | `, ` - `, ` :: ` and dashes treated
     as separators. The last fallback is the domain label.
   - The homepage is `scheme://host/`. Any subdomain other than `www`, such as
     `blog.` or `careers.`, starts at the root domain instead.
7. The catalog is written to `data/discovery/<niche-slug>/<UTC ts>-catalog.csv`:
   - columns `company_name`, `company_website`, `website_title`, `niche`, `query`,
     `rank`, `source_url`
   - UTF-8 with a BOM
   - emails redacted, then every cell goes through the shared CWE-1236 sanitizer
     (`core/exporter.py::sanitize_excel_string`): formula leads and DDE/HYPERLINK
     patterns get a `'` prefix. Nothing is stripped.
8. The contacts pipeline runs on the catalog with these settings:
   - **Its own Silver store** (`ContactsRunOptions.store_name = contacts_<slug>`):
     `data/silver/contacts_<slug>.db`, or `data/duckdb/contacts_<slug>.duckdb`
     with `--backend duckdb`. The base `contacts.db` used by `scrape-tool contacts`
     is never opened by `find`, so a full base run cannot delist niche companies and
     base Gold never contains niche contacts. Two niches never share a store.
   - **`full_run=False`.** Companies missing from a later, smaller search of the
     same niche are not delisted.
   - **A recall-gate baseline per discovery parameters**
     (`runs.template_name = contacts:<slug>:<hash>`). `<hash>` is the first 10 hex
     chars of SHA-256 over the sorted queries, location, country, `--limit` and
     `--pages`. Only runs with identical parameters are compared, so
     `--limit 100` followed by `--limit 5` is never gated, while a repeat of the
     same command still aborts on a > 25% drop.
   - **Gold scoped to this catalog's companies.** Gold is written to
     `data/gold/contacts/<slug>/<slug>.{xlsx,csv,...}`.
9. Each niche store has its own run lock, so two `find` runs for the same niche
   are refused (exit 1, "locked by run ..."), while different niches run in
   parallel. Retention runs per niche store after each successful run, and
   `scrape-tool prune` covers every niche store. Inspect or repair one with
   `scrape-tool db list`, then `db check|stats|history|backup|migrate|unlock
   --store contacts_<slug>`. CI does not persist niche stores.

Deny list:

- **Shared** (`contacts/normalize.py`, also used by `scrape-tool contacts`):
  - Social: Facebook, Instagram, LinkedIn, YouTube, X/Twitter, Reddit and similar.
  - Maps: Google Maps / Google hosts.
  - Directories and listing sites: JustDial, IndiaMART, TradeIndia, Sulekha,
    Clutch, GoodFirms, Yelp, Crunchbase.
  - Job boards and company-review sites: Glassdoor (`.com`, `.co.in`), Indeed,
    Naukri, AmbitionBox.
  - Wikipedia, Quora, Medium.
  - Company-data sites: Tracxn, ZaubaCorp, Tofler.
  - Site builders: Wix, Blogspot, WordPress.com and similar.
  - Marketplaces.
- **Discovery only** (`discovery/candidates.py`):
  - Ranking and listicle portals: The Manifest, TechBehemoths, TopDevelopers.
  - B2B data brokers: ZoomInfo, D&B, Owler, Apollo.
  - Job boards: foundit, Shine, Instahyre, Internshala.
  - Search engines.
  - News media: Indiatimes, NDTV, Mint, Moneycontrol, YourStory.
  - Document and portfolio hosts.

Drop reasons appear in the summary: `invalid_url`, `directory_or_social`,
`listing_or_media`, `duplicate_domain` and `over_limit`.

### Key, cost and errors

- **Where the key lives.** Put the key in `.env` as `SEARCH_API_KEY`, or in a GitHub
  Repository Secret for CI. Never put it in `config/targets.yaml`, prompts or logs.
- **How the key is protected.** The client never logs or echoes the key. The key is
  not in `repr(Settings)` or `repr(client)`, not in exception messages, and not in
  Bronze.
- **Provider.** `SEARCH_PROVIDER` (or `contacts.search_provider`, default
  `serper`) must be `serper` or `brave`. Other values fail with "not supported
  yet".
- **Cost.** Serper includes 2,500 free Google queries per account with no card;
  Brave bills $5 per 1,000 requests and includes $5 of free credit each month.
  Every page is one request, and so is every rate-limit retry.
  - `--pages` is the total request budget for the run: default 3, hard maximum 10.
  - A default run uses at most 3 requests (free on Serper).
- **Errors.**
  - `429` (and `5xx`): retried up to 3 attempts. `Retry-After` is honoured when
    present, capped at 120 s. Requests are paced at least 1 s apart. The budget is
    checked **before** sleeping: when no request is left for a retry, search stops
    at once without waiting.
  - `429 QUOTA_LIMITED` on Brave fails at once. Any 429 that ends the search sets
    the `rate_limited` status when no candidates were found: the CLI prints
    "Serper rate limited (or free queries exhausted); try later" (or the Brave
    equivalent) and exits 1. With partial results the crawl continues and the CLI
    warns that search stopped early.
  - `401`/`403` fail at once with an actionable message (the key is scrubbed).
    Brave's `422 SUBSCRIPTION_TOKEN_INVALID` and `404 SUBSCRIPTION_NOT_FOUND` also
    fail at once with an actionable message.
  - Missing key: without a key and without `--offline-search-fixtures`, the command
    stops with "Set SEARCH_API_KEY in .env (API key for SEARCH_PROVIDER)".

### `find` CLI

```powershell
uv run scrape-tool find "IT companies" --location Ahmedabad
uv run scrape-tool find "IT companies" --location Ahmedabad --dry-run
uv run scrape-tool find "dental clinics" --query "dental clinic Pune" --query "dentist Pune" --pages 4 --limit 40
uv run scrape-tool find "IT companies" --location Ahmedabad `
    --offline-search-fixtures tests/fixtures/discovery --offline-fixtures tests/fixtures/contacts
```

| flag | meaning |
|------|---------|
| `NICHE` | Niche text, e.g. `"IT companies"` (required) |
| `--location TEXT` | Appended to the niche query |
| `--query TEXT` | Explicit query; repeatable; replaces niche + location |
| `--limit N` | Max company websites to crawl (default 30, max 500) |
| `--pages N` | Total search requests this run (default 3, max 10) |
| `--country CC` | 2-letter search country (default `IN`) |
| `-f/--formats a,b` | Gold formats (default from config) |
| `--backend sqlite\|duckdb` | Contacts storage backend |
| `--offline-search-fixtures DIR` | Read saved Brave or Serper JSON instead of calling the API |
| `--offline-fixtures DIR` | Serve company pages from `DIR/manifest.json` |
| `--dry-run` | Search and write the catalog only; no crawl, Silver or Gold |
| `--config PATH` | Alternate `targets.yaml` |

The exit code is 0 on `success` or `dry_run`. It is 1 in these cases:

- the search returns no usable websites (`no_candidates`)
- the search API rate limited or exhausted its quota before any candidate was
  found (`rate_limited`)
- the gate aborts
- another run holds the niche store's run lock. A real (non-dry) run checks this
  before any search request, so no search request is spent and no catalog or
  Bronze is written. The message names `scrape-tool db unlock --store <name>`.
  An expired lock does not block. This pre-check only reads the lock file, so a
  DuckDB lock file left by a crash still blocks `find` until it expires or is
  cleared with `db unlock` (opening the store read-write just to check would
  race with a starting run).
- a search API error occurs
- any other error occurs

The offline search fixture directory holds saved Brave (`web.results[]`) or
Serper (`organic[]`) responses:

- `manifest.json` can map `"<query>|<offset>"` to a file name.
- Without a manifest entry, `page-<offset>.json` is used.
- A missing page counts as the end of the results.
