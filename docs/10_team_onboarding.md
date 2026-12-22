# 10 - Team onboarding: setup, workflow, recipes, troubleshooting

Start here if you are new to this repo. This guide gets you from a fresh
machine to a merged pull request. Every command below was checked against the
real CLI (`--help`). The other docs go deeper:

- [08_runbook_commands.md](08_runbook_commands.md): the owner's PowerShell
  runbook for live contacts runs on the main PC (paths, catalog building,
  re-run semantics).
- [AGENTS.md](../AGENTS.md): the rules every human and AI agent must follow.

Command forms used in this guide:

| Where | How to call the CLI | How to run the gates |
| --- | --- | --- |
| Windows PowerShell (Application Control on) | `uv run python -m scrape_excel_pipeline.cli <cmd>` | `uv run python -m pytest ...`, `uv run python -m mypy ...` |
| Linux / macOS / CI | `uv run scrape-tool <cmd>` (the `python -m` form also works) | `uv run python -m pytest ...` (plain `uv run pytest` also works) |

Application Control on the Windows PC blocks the `.exe` launchers
(`pytest.exe`, `mypy.exe`, `scrape-tool.exe`), so always use the `python -m`
form there. On Linux/macOS, also swap `\` for `/` in paths and `Copy-Item` for
`cp`.

## 1. What this tool does

1. It finds company websites for a niche (Serper or Brave Search), or reads a company
   CSV, or scrapes a configured site through a template.
2. It fetches pages politely: SSRF checks, robots.txt, pacing, retries.
3. It cleans and validates every row (Pydantic, dedupe, Pandera, recall gate).
4. It stores history in a per-template or per-niche Silver database.
5. It exports formula-safe Gold files (5-tab xlsx, csv, parquet, ...). It can
   also score a Gold file against a reference CSV. Runtime cost: 0 LLM calls.

```text
  find NICHE ----> search (Serper/Brave) ----> catalog CSV (data/discovery/<slug>/)
                                                    |
  contacts --catalog CSV ---------------------------+
                                                    v
  run -t TEMPLATE ---> polite fetch (SSRF, robots, pacing, retries, soft-block)
                                                    |
                                                    v
                          Bronze  data/bronze/<name>/dt=YYYY-MM-DD/raw.jsonl.gz
                                                    |
                                                    v
                    parse -> clean -> validate (quarantine, dedupe, contract)
                                                    |
                                          recall gate (abort = no writes)
                                                    |
                                                    v
          Silver  data/silver/<template>.db | contacts.db | contacts_<slug>.db
                  (or data/duckdb/*.duckdb with --backend duckdb)
                                                    |
                                                    v
          Gold    data/gold/<template>/... | data/gold/contacts/<slug>/<slug>.xlsx/.csv
                                                    |
                                                    v
          score --reference data/reference/<name>.csv --output <gold file>
                  -> data/scores/<UTC ts>-<name>/ score.json, score.md, misses.xlsx
```

## 2. Day-1 setup checklist

Tick each box in order.

- [ ] **Install git.** See https://git-scm.com/downloads. Check it with
  `git --version`.
- [ ] **Install uv.** See https://docs.astral.sh/uv/getting-started/installation/.
  Check it with `uv --version`. uv installs Python 3.13 for you.
- [ ] **Install OpenCode.** Follow the official OpenCode install docs.
  [05_opencode_team_and_env.md](05_opencode_team_and_env.md) covers how this
  repo configures it: `opencode.jsonc`, the free pinned model, the `.env` read
  deny rules, and the read-only `@reviewer` agent. It has no install command,
  and this guide does not invent one.
- [ ] **Clone the repo.** Ask the owner for the repository URL and for access.

  ```powershell
  git clone <repo-url> webscrapingtool
  Set-Location webscrapingtool
  git checkout development
  ```

- [ ] **Install dependencies, exactly like CI.**

  ```powershell
  uv sync --frozen --extra ods
  ```

  If you also want the Streamlit UI, list both extras. A plain
  `uv sync --extra ui` would remove the `ods` extra.

  ```powershell
  uv sync --frozen --extra ods --extra ui
  ```

- [ ] **Create your `.env`.**

  ```powershell
  Copy-Item .env.example .env
  ```

  The pipeline works with an empty `.env`. Fill only what you use:

  | Key | Needed for | Notes |
  | --- | --- | --- |
  | `SEARCH_API_KEY` | `find` (live search) | Serper (default) or Brave API key. Ask the owner; do not create a second account. |
  | `SEARCH_PROVIDER` | `find` | Leave as `serper` (default, 2,500 free queries) or set `brave`. |
  | `ALERT_WEBHOOK_URL` | optional failure alerts | Discord/Telegram webhook. |

  Never commit `.env`. Never paste a key into chat, an issue, a PR, a log, or
  an AI prompt. `opencode.jsonc` already stops OpenCode from reading `.env`.

- [ ] **Run the gates.** These are the four gates from [AGENTS.md](../AGENTS.md),
  the same ones CI runs on every PR. All must pass on a clean checkout. Tests are
  offline.

  ```powershell
  uv run ruff check .
  uv run ruff format --check .
  uv run python -m mypy src tests
  uv run python -m pytest --record-mode=none
  ```

  Optional extra (not a gate; CI does not run it, it installs with
  `uv sync --frozen`): after changing `pyproject.toml` dependencies, run
  `uv lock --check` to confirm `uv.lock` is up to date.

- [ ] **Smoke-test the CLI.**

  ```powershell
  uv run python -m scrape_excel_pipeline.cli list-templates
  ```

  Expected: `b2b_leads`, `ecommerce` and `jobs`, each with `sources=1`.

- [ ] **Run one offline demo.** It needs no network and no key.

  ```powershell
  uv run python -m scrape_excel_pipeline.cli run -t ecommerce --offline-dir tests\fixtures\books --formats xlsx,csv
  ```

  Expected: `-> success`, `clean=40`, and two `output:` lines under
  `data\gold\ecommerce\`.

## 3. Branch workflow

| Branch | Purpose | Who writes to it |
| --- | --- | --- |
| `main` | Released, reviewed code | Only by PR from `development` (owner merges) |
| `development` | Integration branch; CI runs on every push | Only by PR from feature branches |
| `feat/<name>`, `fix/<name>`, `docs/<name>` | One small change each | You |

Never push to `main` or `development` directly.

```powershell
# 1. Start from the latest development
git checkout development
git pull origin development
git checkout -b feat/<short-name>

# 2. Work, then run the four gates from section 2

# 3. Review what you are about to commit (no data/, .env, *.csv, *.xlsx, *.db)
git status
git diff

# 4. Commit with a conventional message
git add <the files you changed>
git commit -m "feat(contacts): short description of the change"

# 5. Push and open a PR into development
git push -u origin feat/<short-name>
gh pr create --base development --title "feat(contacts): short description" --body "What, why, how tested"
```

If you do not use the GitHub CLI (`gh`), open the PR in the GitHub web UI and
set the base branch to `development`.

Before you ask for a merge:

1. In OpenCode, ask the read-only reviewer to check your branch, for example:
   `@reviewer review the diff of this branch against development`. Fix every
   blocking finding.
2. CI (`.github/workflows/ci.yml`) must be green.
3. The other person approves. The owner reviews the friend's PRs, and the
   friend reviews the owner's PRs.
4. After the merge, clean up:

   ```powershell
   git checkout development
   git pull origin development
   git branch -d feat/<short-name>
   ```

Releases: the owner opens a PR from `development` into `main` after both
people agree.

## 4. Task recipes

### a) Find a niche (search -> contacts -> Gold)

Needs `SEARCH_API_KEY` in `.env` with `SEARCH_PROVIDER=serper` (default; 2,500
free queries, no card) or `brave` (paid). Each search page is one request
(`--pages`, default 3, max 10, is the whole budget for the run).

1. Practise offline first (no key, no cost):

   ```powershell
   uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --offline-search-fixtures tests\fixtures\discovery --offline-fixtures tests\fixtures\contacts --formats xlsx,csv
   ```

   Expected: `Find [it-companies-ahmedabad] -> success`, then `candidates=4`
   and `contacts=8`.
2. Live dry run. This searches and writes the catalog only; there is no crawl
   and no Silver or Gold.

   ```powershell
   uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --dry-run
   ```

   Check the output:
   - `requests_used` is the number of search requests.
   - `candidates` is the number of company sites kept.
   - The `dropped:` reasons are `directory_or_social`, `listing_or_media`,
     `duplicate_domain`, `over_limit` and `invalid_url`.
   - Open the CSV on the `catalog:` line and delete anything that is not a
     company website before you continue.
3. Real run:

   ```powershell
   uv run python -m scrape_excel_pipeline.cli find "IT companies" --location Ahmedabad --limit 30 --formats xlsx,csv
   ```

   Use `--query "..."` (repeatable) to replace niche + location with exact
   queries.
4. Where the output lands (for slug `it-companies-ahmedabad`):
   - Catalog: `data\discovery\it-companies-ahmedabad\<UTC ts>-catalog.csv`
   - Silver: `data\silver\contacts_it-companies-ahmedabad.db`. With
     `--backend duckdb` it is `data\duckdb\contacts_it-companies-ahmedabad.duckdb`.
     The niche gets its own store; the base `contacts` store is never touched.
   - Gold: `data\gold\contacts\it-companies-ahmedabad\it-companies-ahmedabad.xlsx` and `.csv`
5. Read the workbook:
   - `Summary_KPIs`: run counters. Compare them with the console line
     `companies=... crawled=... failed=... contacts=... personal_emails_dropped=...`.
     A high `failed` count usually means robots denials, soft blocks or dead
     sites; see section 7.
   - `Quarantine_Log`: rows that were rejected or skipped (bad URLs, duplicate
     domains, rows that failed validation), each with its reason. Triage them
     weekly (section 5).
   - `Clean_Data`: one row per contact. It holds only role mailboxes (`info@`,
     `sales@`, ...) on the company's own domain, plus business phones.
6. Exit codes: 0 on `success`/`dry_run`. 1 on `no_candidates`, `rate_limited`,
   a gate abort, a locked store, or any error. A real (non-dry) run checks the
   niche store's lock before any search request. If another run holds the lock,
   `find` stops at once and costs nothing.

More detail is in
[06_contacts_and_pii.md](06_contacts_and_pii.md#niche-discovery-scrape-tool-find).

### b) Score against a reference CSV

1. Put the reference file under `data\reference\<name>.csv` (or `.xlsx`). `data\`
   is gitignored. Never commit a reference file, and never copy its rows into
   tests or docs.
2. Run:

   ```powershell
   uv run python -m scrape_excel_pipeline.cli score --reference data\reference\<name>.csv --output data\gold\contacts\<slug>\<slug>.csv
   ```

   Optional flags:
   - `--map "Firm Name=company"` (repeatable) when a column is not
     auto-mapped.
   - `--region IN` sets the default phone region.
   - `--weights coverage=40,email_f1=25` overrides the weights.
   - `--min-score 60` exits 1 below that score.
   - `--report-dir DIR` writes the reports somewhere else.
3. The console prints `Score: NN.NN / 100`, a metric table (coverage,
   website_accuracy, email_f1, phone_f1, validity, duplicate_rate, ...), and
   `notes`. A note such as "phone_f1 excluded" means the reference has no
   values for that field, so the weights were renormalized.
4. The reports are in `data\scores\<UTC ts>-<name>\`:
   - `score.md`: a human summary. `score.json` has the same content for
     tools. Neither holds reference values.
   - `misses.xlsx`: **contains reference values**. Keep it under `data\`; never
     commit or share it. Tabs:
     - `Unmatched_Reference`: discovery or catalog gaps.
     - `Missed_Emails` and `Missed_Phones`: extractor gaps on pages we did
       fetch.
     - `Website_Mismatch` and `Extra_Companies`: wrong or missing website.
     - `Unverified_Values`
5. Redesign loop:
   1. Run.
   2. Score.
   3. Pick the biggest miss category.
   4. Turn it into an anonymized fixture plus a failing test (recipe e).
   5. Fix and run the gates.
   6. Re-run and re-score.
   7. Keep the change only if the score goes up and nothing else regresses.

Full rules: [09_scoring.md](09_scoring.md).

### c) Run a template, the interactive selector, and the Streamlit app

```powershell
# Offline (fixtures, no network)
uv run python -m scrape_excel_pipeline.cli run -t ecommerce --offline-dir tests\fixtures\books --formats xlsx,csv

# Live, small page cap first
uv run python -m scrape_excel_pipeline.cli run -t ecommerce --max-pages 2 --formats xlsx,csv

# Dry run: fetch/clean/gate without writing Silver or Gold
uv run python -m scrape_excel_pipeline.cli run -t ecommerce --max-pages 2 --dry-run
```

Check the summary line, e.g.
`fetched=2 failed=0 clean=40 new=40 updated=0 unchanged=0 quarantined=0 delisted=0`
and `gate: Quality gate passed ...`. The outputs are
`data\gold\ecommerce\ecommerce_catalog.xlsx` and `.csv`, and Silver is
`data\silver\ecommerce.db`. Other flags: `-k/--keywords`, `-s/--sites`,
`--config`.

Only `ecommerce` has a real target. `jobs` and `b2b_leads` point at placeholder
`*.example.test` domains and only work with `--offline-dir`
(`tests\fixtures\jobs`, `tests\fixtures\leads`).

The interactive picker chooses template, keyword groups, sites, formats and a
confirm step. It accepts `--offline-dir`, `--max-pages` and `--dry-run`:

```powershell
uv run python -m scrape_excel_pipeline.cli select --offline-dir tests\fixtures\books --dry-run
```

Streamlit UI (local only; needs the `ui` extra from section 2):

```powershell
uv run python -m streamlit run app.py
```

### d) Add a new template

The example name used below is `real_estate`, with a placeholder site
`listings.example.test`.

1. Make a branch: `git checkout -b feat/template-real-estate` (from
   `development`).
2. Scaffold it:

   ```powershell
   uv run python -m scrape_excel_pipeline.cli new-template real_estate
   ```

   This creates `templates\real_estate\` (`template.yaml`, `schema.py`,
   `adapters\example.py`, `README.md`).
3. Do recon in OpenCode Plan mode (read-only; switch agents in the OpenCode
   TUI). Ask it to look, in this order, for:
   - hidden JSON/API endpoints
   - JSON-LD
   - `<script>` state such as `__NEXT_DATA__`
   - HTML selectors, only as a last resort

   Also have it check robots.txt and confirm there is no login or paywall.
   Playwright MCP is disabled by default: enable it only for this recon, then
   disable it again ([05](05_opencode_team_and_env.md)).
4. Configure:
   - `template.yaml`: sources, allowlist, `max_pages`, currency, date order.
   - `schema.py`: required fields.
   - `adapters\<site>.py`: a pure `parse(body, url, fetched_at_utc, content_type)
     -> ParseOutcome`. It must not touch the network, files or the clock. Use
     `core/html_doc.py::parse_html_document` for HTML.
   - Add the template to `keyword_groups` in `config\targets.yaml`.
5. Fixtures: save one or two real listing pages into
   `tests\fixtures\real_estate\`. Add a `manifest.json` that maps each exact
   URL to its file (copy the shape of `tests\fixtures\books\manifest.json`).
   Strip any personal data from the saved pages.
6. Tests: add adapter tests in `tests\test_adapters.py` (follow the books tests)
   and an offline run.

   ```powershell
   uv run python -m pytest tests\test_adapters.py --record-mode=none -q
   uv run python -m scrape_excel_pipeline.cli run -t real_estate --offline-dir tests\fixtures\real_estate --formats xlsx,csv
   ```

7. Open the Gold workbook and inspect all five tabs. Then do one small live run
   with `--max-pages 1`.
8. Run the four gates, update the docs (README template table,
   [02](02_templates_and_scraping.md)), commit, push, run `@reviewer`, and open
   a PR into `development`.

Details: [02_templates_and_scraping.md](02_templates_and_scraping.md#adding-a-template).

### e) Fix a broken site or selector

Symptoms of a broken site:

- `clean=0`
- a gate abort ("drop vs 7-day median")
- `failed` jumps
- one field suddenly empty in `Quality_Report`

1. Find the failing URL. It is in the console warning, in `dead_letter_queue`
   (`db stats` shows counts), or in `Quarantine_Log`.
2. Save the page as a fixture. Open it in a normal browser, use View Page
   Source, and save it as `.html` under the template's fixture folder
   (`tests\fixtures\<name>\`). Contacts pages go under
   `tests\fixtures\contacts\`. Replace the company names, domains, emails and
   phones with synthetic `*.test` values, and keep the markup shape. Add the URL
   to that folder's `manifest.json`.
3. Write a failing test first. Add a test that parses the new fixture and
   asserts the expected fields, then run only that test:

   ```powershell
   uv run python -m pytest tests\test_adapters.py -k <test_name> --record-mode=none -q
   ```

4. Fix the adapter (or `contacts\extract.py` for contacts) until it passes.
   Prefer JSON-LD or script JSON over brittle CSS/XPath.
5. Re-run the offline run for that template, then all four gates. Then do one
   small live run (`--max-pages 1`).
6. Open a PR with the fixture, test and fix together.

Never "fix" a robots denial, a login wall or a captcha by working around it. See
section 6.

### f) Database maintenance

Every `db` command takes either `-t <template>` or `--store contacts` /
`--store contacts_<slug>`. Add `--backend sqlite|duckdb` only when both a
`.db` and a `.duckdb` file exist for that store.

| Command | When to use it |
| --- | --- |
| `db list` | See every Silver DB with kind, backend, size, schema version, last run. Start here. |
| `db stats -t ecommerce` / `--store contacts_<slug>` | Row counts, active vs delisted, run lock holder, last 5 runs. Weekly, or when numbers look odd. |
| `db check -t ecommerce` | Integrity, foreign keys, WAL checkpoint, schema version. Exit 1 on a problem. After a crash, before a backup you rely on. |
| `db backup -t ecommerce --keep 5` | Consistent copy into `data\backups\`. Before risky changes or a migration. Never copy an open `.duckdb` by hand. |
| `db migrate -t ecommerce` | Apply pending schema migrations now (they also run on open). After pulling code that bumps the schema. |
| `db history -t ecommerce --id <canonical_id>` | One item's field-by-field change history. When a value changed and you need to know when. |
| `db unlock --store contacts_<slug>` | Show the run lock. Clears it only when expired. Add `--force` only if you are sure the owning process is dead. |
| `prune` / `prune -t ecommerce` | Retention cleanup (Bronze, queue, dead letters, history, quarantine, delisted, runs) and VACUUM when due. Without `-t` it also prunes every contacts store and skips locked ones. Flags: `--bronze-days`, `--queue-days`, `--dlq-days`. |

```powershell
uv run python -m scrape_excel_pipeline.cli db list
uv run python -m scrape_excel_pipeline.cli db stats --store contacts_it-companies-ahmedabad
uv run python -m scrape_excel_pipeline.cli db check -t ecommerce
uv run python -m scrape_excel_pipeline.cli db backup --store contacts --keep 5
uv run python -m scrape_excel_pipeline.cli db migrate -t ecommerce
uv run python -m scrape_excel_pipeline.cli db history -t ecommerce --id <canonical_id>
uv run python -m scrape_excel_pipeline.cli db unlock --store contacts_it-companies-ahmedabad
uv run python -m scrape_excel_pipeline.cli prune
```

More: [01_database_architecture.md](01_database_architecture.md) sections 9-13,
[08_runbook_commands.md](08_runbook_commands.md) section 12.

### g) Convert formats

```powershell
# One sheet of a workbook to parquet
uv run python -m scrape_excel_pipeline.cli convert data\gold\ecommerce\ecommerce_catalog.xlsx -f parquet -o data\gold\ecommerce\clean.parquet --sheet Clean_Data

# CSV to JSONL next to the input (same name, new extension)
uv run python -m scrape_excel_pipeline.cli convert data\gold\ecommerce\ecommerce_catalog.csv -f jsonl
```

- Inputs: `.xlsx .xls .xlsb .ods .csv .tsv .parquet .json .jsonl`.
- Outputs: `xlsx, csv, tsv, parquet, json, jsonl, ods`. `ods` needs the `ods`
  extra.
- The command prints `Converted: <path>`. See
  [04_export_and_conversion.md](04_export_and_conversion.md).

## 5. Who does what

| Area | Owner | Friend |
| --- | --- | --- |
| Repo admin, secrets (`SEARCH_API_KEY`, `ALERT_WEBHOOK_URL` repo secret), search API quota | Yes | No |
| Merges into `development`; releases `development` -> `main` | Yes | Approves owner's PRs |
| Live `find` / `contacts` runs on the main PC ([08](08_runbook_commands.md)) | Yes | On request, with the owner's key |
| New templates, selector fixes, fixtures, tests | Shared | Yes |
| Quarantine triage, spot checks | Shared (alternate weeks) | Shared |

Routines:

- **Daily (0-5 min)**
  - Check that the latest `ci.yml` and `daily_scrape.yml` runs are green in
    GitHub Actions.
  - Read any alert.
  - If a run aborted, follow the on-alert routine below.
- **Weekly**
  - Spot-check 10 random `Clean_Data` rows against the live site. Is the value
    still there and correct?
  - Triage `Quarantine_Log`. For each reason with many rows, decide: a bad
    input row (ignore), a site change (recipe e), or a rule that is too strict
    (open an issue).
  - Run `db stats` for growth and stuck locks, review the dead letters, and run
    `prune`.
- **On alert / failed run**
  1. Read the console or Actions log for `gate:` and `Error:` lines.
  2. Match the symptom in section 7.
  3. If code must change, use recipe e on a `fix/<name>` branch.
  4. Do not re-run with workarounds that bypass the gates.

## 6. Rules that must never be broken

Full list: [AGENTS.md](../AGENTS.md).

1. No scraping behind logins or paywalls, and no captcha or soft-block bypass.
2. No personal emails or personal data. Keep only organisational role
   mailboxes and business phones. PII is dropped at the edge
   ([06](06_contacts_and_pii.md)).
3. Never commit `.env`, `data/`, `*.db`, `*.csv`, `*.xlsx` or other generated
   artifacts. Never put keys in prompts, logs, issues or PRs.
4. Tests are offline only: use saved fixtures and fake transports, never the
   live network. Fixtures use synthetic `*.test` / `example.test` data.
5. Respect robots.txt and pacing. Do not lower `MIN_DELAY_S` for live runs.
6. Every PR into `development` gets `@reviewer` plus a human approval. Nobody
   pushes to `main`.
7. Runtime makes 0 LLM calls. AI tools are for building, not for running the
   pipeline.

## 7. Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `uv run pytest`, `uv run mypy` or `uv run scrape-tool` fails with an Application Control / policy block error | Windows Application Control blocks the launchers | Use `uv run python -m pytest ...`, `uv run python -m mypy ...`, `uv run python -m scrape_excel_pipeline.cli ...` |
| `Error: Set SEARCH_API_KEY in .env (API key for SEARCH_PROVIDER)` | `find` without a key and without `--offline-search-fixtures` | Add the key to `.env` (ask the owner), or practise offline with `--offline-search-fixtures tests\fixtures\discovery` |
| `Serper rate limited (or free queries exhausted); try later`, status `rate_limited`, or `rate_limited=yes` | Serper answered 429 (after 3 attempts) or the 2,500 free queries are used up | Wait and re-run. Check usage in the Serper dashboard. Use a lower `--pages`. Do not loop retries. Brave's equivalent message is "Brave rate limited (or quota exhausted); try later". |
| `... is locked by run '<id>' (<host/pid>) until <time>` (RunLockedError, exit 1) | Another run holds that Silver store or template DB. `find` reports it before any search request. | Wait for the other run. Then `db unlock --store <name>` (or `-t <template>`) shows the lock and clears it if expired. Use `--force` only if the owning process is dead. |
| `-> aborted_gate` with `gate: Quality gate failed: N rows is a X% drop vs 7-day median M (max allowed 25%)`, or `N clean rows (minimum 1)` | Recall gate: far fewer clean rows than the 7-day baseline. Silver and Gold were not written, and the old Gold is intact. | Check `failed` (robots, soft blocks, network), whether the site changed markup (recipe e), whether `--limit`/`--pages`/queries changed, and `Quarantine_Log` reasons. Fix the cause, then re-run. Never lower the gate. |
| `Blocked by robots.txt for <url>` in dead letters / failed count up | The site's robots.txt disallows our user agent, or robots could not be read (fail closed) | Respect it. Drop the source or URL. Do not work around it. |
| `Soft block detected for <url>`, captcha, "just a moment", "verify you are human" | Anti-bot page on HTTP 200; retried, then dead-lettered | Do not bypass. Reduce frequency or `--max-pages`, try later, or drop the source. |
| `database schema version N is newer than the latest known version M; upgrade scrape-tool before opening it` (SchemaTooNewError) | Your code is older than the DB (someone ran newer code on it) | `git checkout development`, `git pull origin development`, `uv sync --frozen --extra ods`, then retry. Never edit `user_version` by hand. |
| `warning: in the working copy of '...', CRLF will be replaced by LF` (or the reverse) | Editor saved CRLF; `.gitattributes` pins LF (`*.ps1`/`.bat`/`.cmd` are CRLF) | Harmless; git normalises on commit. Set your editor to LF for this repo. |
| Daily scrape fails in "Restore Silver state from last successful run" | GitHub API/artifact download error. The step fails closed on purpose, so an empty DB never overwrites the baseline. | Re-run the failed job in Actions. Check that the workflow still has `actions: read`. If no artifact exists (first run, or more than 30 days without success), the log says "starting with an empty Silver DB", which is expected. |
| `no_candidates`, "no usable company websites in the search results" | Every search result was a directory, social, listing or media site, or a duplicate | Use more specific `--query` values (e.g. "software company Pune"), check the `dropped:` counts, and try `--dry-run` first. |

## 8. Glossary

| Term | Meaning |
| --- | --- |
| Bronze | Raw fetched pages/search results as gzip JSONL under `data/bronze/<name>/dt=YYYY-MM-DD/`. Append-only, kept 7 days. Never in SQLite. |
| Silver | The long-lived database per template (`data/silver/<template>.db`) or per contacts store. Holds clean rows plus history, quarantine and dead letters. |
| Gold | The exported deliverable files (`data/gold/...`): 5-tab xlsx plus csv/parquet/etc. Written atomically; untouched when a run fails or aborts. |
| canonical_id | Stable key for one item (product, job, lead, contact, company domain). Rows are UPSERTed on it. |
| row_hash | Hash of a row's content. If it changes, the row is `UPDATED` and per-field changes go to `change_history` (`Change_Log` tab). |
| Quarantine | Rows that failed validation (`quarantine_log`, `Quarantine_Log` tab). They never reach Silver clean tables or Gold data. |
| Dead letter | A URL that failed permanently (4xx, robots deny, SSRF block, or retries exhausted). Stored in `dead_letter_queue` and not retried in that run. |
| Recall gate | Safety check that aborts a run (`aborted_gate`) when clean rows are empty or drop more than 25% versus the 7-day median of successful runs. |
| Delist | Marking an item inactive after it is missing from `delist_after_misses` (2) consecutive completed crawls. Capped or failed crawls never delist. |
| Niche store | The separate contacts Silver DB per `find` niche: `contacts_<slug>.db` (or `.duckdb`). Niches never delist or export each other's rows. |
| Slug | Lowercase, dash-joined niche + location, e.g. `it-companies-ahmedabad`. Used in folder and store names. |
