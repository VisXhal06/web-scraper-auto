# 07 - Audit of the downloaded contact scripts and scores

## Scope

This audit covers two downloaded files and the supplied company CSV:

| Item | Path |
| --- | --- |
| Email/phone scraper | `C:\Users\Vishal\Downloads\test.py` |
| Google Maps scraper + IT classifier | `C:\Users\Vishal\Downloads\company_website_scraper.py` |
| Input catalog | `C:\Users\Vishal\Downloads\Email_Data.Company_Websites.csv` |

**Safety note.** Neither script was executed unmodified.

- `test.py` creates a `MongoClient` at import time and can drop collections.
- Both scripts fetch live sites without robots.txt, SSRF checks, or polite pacing.
- The audit loaded the functions with an AST-based loader and stubbed `pymongo` and
  `playwright`.
- Live CSV sampling used the project `PoliteFetcher`, not the downloaded scripts.

The scores below measure the extraction/classification logic and the code as a
production component. They are not a legal compliance certification.

## Scoring model

| Dimension | Points | What it measures |
| --- | ---: | --- |
| Accuracy | 50 | Measured F1 for contact extraction, or balanced accuracy for the IT classifier, on controlled synthetic benchmarks |
| URL/domain correctness | 10 | Targeted helper micro-benchmarks for URL normalization, host boundaries, directory detection, and ID extraction |
| Safety and compliance | 25 | SSRF validation, robots.txt, pacing/concurrency, import-time side effects, domain trust, and destructive writes |
| Reliability and operability | 10 | Retry/error isolation, idempotency, state safety, gates, and quarantine |
| Maintainability | 5 | Structure, typing, tests, and configuration hygiene |
| **Total** | **100** | |

Safety is scored as a gate: a missing control earns zero for that control, even
when the rest of the code is useful. Accuracy is measured only on the saved
benchmark cases described below, not on the full 3,581-row catalog.

## 1. `test.py` - email and phone scraper

### What it does

- Fetches a company homepage and up to six pages per site.
- Extracts emails from `mailto:` links, visible text, and some obfuscated forms.
- Extracts phones from `tel:` links, WhatsApp links, JSON-LD, and visible text.
- Writes results directly to MongoDB collections.
- Uses 20 worker threads, a 0.3 s delay, and optional Playwright fallback.

### Extraction benchmark

The benchmark used 20 labeled email cases and 24 labeled phone cases with
controlled HTML. Cases include plain links, JSON-LD, WhatsApp, obfuscated
addresses, entity-encoded addresses, invalid syntax, third-party addresses,
invoice numbers, and GST text.

| Contact type | TP | FP | FN | Precision | Recall | F1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Email | 17 | 2 | 1 | 0.895 | 0.944 | 0.919 |
| Phone | 19 | 2 | 3 | 0.905 | 0.864 | 0.884 |

Mean F1: `(0.919 + 0.884) / 2 = 0.9015`, so the accuracy dimension earns
`50 * 0.9015 = 45.08` points. In plain terms, extraction accuracy is about
90/100 on this benchmark.

### Observed extraction failures

| Case | Expected | Observed | Impact |
| --- | --- | --- | --- |
| E12 | Reject third-party `webmaster@otherdomain.com` | Accepted | Off-domain email stored as a company contact |
| E16 | Reject invalid `foo.@acme.com` | Accepted | Invalid syntax stored |
| E17 | Accept `mailto:info&#64;acme.com` | Missed | Entity-encoded address lost |
| P05 | Accept `whatsapp://send?phone=...` | Missed | WhatsApp number lost |
| P15 | Read both numbers in a JSON-LD `telephone` array | Only the first number found | Second number lost |
| P20 | Read a numeric JSON phone value | Missed | Number lost |
| P17 | Reject an invoice/GST string | Produced `+912024123456` | False positive |
| P19 | Reject `Invoice No: 8123456789` | Produced `+918123456789` | False positive |

### URL and link helper checks

All four targeted checks failed:

| Check | Observed |
| --- | --- |
| Uppercase scheme | `normalize_url('HTTPS://Example.com/Contact')` returns `https://HTTPS://Example.com/Contact` |
| `www` handling | `http://www.Example.com/about` keeps `www` in the domain |
| Non-HTTP scheme | `ftp://...` becomes `https://ftp://...` |
| Host boundary | `othercompany.com/careers` is classified as a `career` page for `company.com` |

The URL dimension is scored `2/10`: a small floor for the basic trimming and
prefixing that does work, not a measured pass rate.

### Safety and compliance findings

| Finding | Evidence |
| --- | --- |
| Import-time database mutation | Top-level `MongoClient`; optional collection `drop()` |
| Aggressive concurrency | `WORKERS = 20` |
| Short delay | `DELAY = 0.3` s |
| Plain HTTP client | `requests`, not `curl_cffi` with a polite policy |
| Insecure TLS fallback | `ALLOW_INSECURE_SSL_FALLBACK = True` |
| No SSRF validation | No private-IP, localhost, or redirect-hop checks |
| No robots.txt | No robots fetch or enforcement |
| Third-party mailto accepted | `KEEP_MAILTO_ANY_DOMAIN = True` |
| Redirect domains trusted as own | A redirect can widen the accepted email domain |
| Unbounded side effects | Direct Mongo updates, no gate or quarantine |

Safety scores `0/25`: none of the five control groups (SSRF, robots, polite
pacing/concurrency, safe import, domain trust) is present.

### Score

| Dimension | Score | Evidence |
| --- | ---: | --- |
| Accuracy | 45.08 / 50 | Mean F1 0.9015 on 44 labeled cases |
| URL/domain correctness | 2 / 10 | Four targeted checks failed |
| Safety and compliance | 0 / 25 | No SSRF, robots, pacing, or safe import |
| Reliability and operability | 5 / 10 | Some retry/error isolation; no idempotency, gate, or quarantine |
| Maintainability | 3 / 5 | Readable extraction functions; no tests, hard-coded config, import side effects |
| **Total** | **55.08 / 100** | Rounded: **55/100** |

**Interpretation.** The email and phone logic is the strongest part of the
downloaded set, but it is not safe to run as a batch job. It is useful as a
reference for extraction edge cases, not as a production component.

## 2. `company_website_scraper.py` - Maps scraper and IT classifier

### What it does

- Runs 928 unique Google Maps queries (29 keywords x 32 locations) through
  Playwright.
- Scrolls results with a 900 ms pause, up to 120 scroll rounds, and 12 default
  workers.
- Extracts website URLs and place IDs from Maps results.
- Classifies a company website as IT-relevant using substring keyword lists.
- Writes results to MongoDB.

### Classifier benchmark

The benchmark used 24 labeled synthetic company pages: 12 IT-relevant and 12
non-IT. The labels include IT services, SaaS, geospatial, workspace software,
hospital software, AI/LLM wording, product engineering, and vertical businesses
that merely mention software.

Confusion matrix:

| | Predicted IT | Predicted non-IT |
| --- | ---: | ---: |
| Actual IT | 7 (TP) | 5 (FN) |
| Actual non-IT | 3 (FP) | 9 (TN) |

| Metric | Value |
| --- | ---: |
| Precision | 0.700 |
| Recall | 0.583 |
| Specificity | 0.750 |
| Accuracy | 0.667 |
| F1 | 0.636 |
| Balanced accuracy | 0.667 |

Balanced accuracy is `(0.583 + 0.750) / 2 = 0.6665`, so the accuracy dimension
earns `50 * 0.6665 = 33.33` points. In plain terms, classifier accuracy is about
67/100 on this benchmark.

### Observed classifier failures

| Case | Problem | Observed |
| --- | --- | --- |
| IT07 | Geospatial company | `spa` substring inside `geospatial` causes `REJECTED` |
| IT08 | Workspace product | `spa` substring causes `REJECTED` |
| IT09 | Hospital software vendor | `hospital` and `clinic` cause `REJECTED` |
| IT10 | AI / large-language wording | `PENDING` instead of IT |
| IT11 | Product engineering, Django, React | `PENDING` instead of IT |
| NI09 | Cafe mentioning CRM software | False positive |
| NI11 | Hotel blog mentioning custom software development | False positive |
| NI12 | Boutique mentioning data analytics | False positive |

### URL, directory, and ID helper checks

| Check | Observed |
| --- | --- |
| Uppercase scheme | `clean_website('HTTP://WWW.Example.com/Path')` returns `https://http://...` |
| Userinfo and port | `user:pass@example.com:8443` becomes domain `user` |
| Non-HTTP schemes | `javascript:` and `ftp:` mishandled |
| Directory detection | `is_directory('designrush.com')` is `False` |
| Country domain detection | `is_directory('google.co.in')` is `False` |
| Maps ID extraction | Misses `maps.google.com/?cid=123456789` and plain place URLs |
| Empty website plus Facebook domain | Stays `PENDING` with "No official company website available" |

The URL dimension is scored `2/10`: all targeted checks failed, with a small
floor for basic cleaning.

### Configuration and safety findings

| Finding | Evidence |
| --- | --- |
| Duplicate configuration | Effective values are `SCROLL_PAUSE_MS=900`, `MAX_SCROLL_STALLS=6`, `MAX_SCROLL_ROUNDS=120` |
| Large query surface | 928 unique Maps queries |
| Aggressive scrolling | 900 ms pause, up to 120 rounds |
| High concurrency | 12 default workers |
| Plain HTTP client | `requests` with SSL fallback |
| No SSRF validation | No private-IP, localhost, or redirect-hop checks |
| No robots.txt | Maps and company sites are fetched without robots enforcement |
| No polite pacing | Fixed short delays, many parallel workers |
| Bulk database writes | Direct Mongo updates, no gate or quarantine |
| No tests | No offline fixtures or assertions for the classifier or helpers |

Safety scores `0/25`: none of the five control groups is present.

### Score

| Dimension | Score | Evidence |
| --- | ---: | --- |
| Accuracy | 33.33 / 50 | Balanced accuracy 0.667 on 24 labeled pages |
| URL/domain correctness | 2 / 10 | Seven targeted checks failed |
| Safety and compliance | 0 / 25 | No SSRF, robots, pacing, or safe import |
| Reliability and operability | 3 / 10 | Some error handling; duplicate config, no gate, no state model |
| Maintainability | 2 / 5 | Monolithic, no tests, brittle substring rules |
| **Total** | **40.33 / 100** | Rounded: **40/100** |

**Interpretation.** The classifier is not reliable enough to decide whether a
company is an IT company. Substring matching produces both false negatives
(`geospatial`, `workspace`, `hospital software`) and false positives (vertical
businesses that mention software). The Maps scraping layer is also too
aggressive and too broad to run as-is.

## 3. CSV profile and live sample

### Catalog profile

The supplied CSV has:

| Property | Value |
| --- | ---: |
| Rows | 3,581 |
| Rows with a website | 3,321 |
| Unique hosts | 3,276 |
| Rows without a website | 260 |
| Site rows without a title | 222 |
| Duplicate-host rows | 90 across 45 hosts |
| Duplicate company names | 12 |
| Obvious directory/social rows | 1 |
| HTTPS / HTTP schemes | 2,520 / 801 |
| Titles with HTML-special characters | 1,237 |
| Longest title | 309 characters |

This profile explains why URL normalization, deduplication, and safe CSV
handling matter as much as extraction.

### Polite live sample

The live sample used 20 evenly spaced rows with unique hosts. Each domain was
fetched through the project `PoliteFetcher` with at most two pages, a 0.8 s
minimum delay, a 10 s timeout, and one attempt. It did not use the downloaded
scripts.

| Result | Count | Detail |
| --- | ---: | --- |
| Domains fetched | 13 / 20 | 25 pages total |
| Robots-blocked | 5 | `codeepsilon.com`, `godrejinfotech.com`, `illionsoft.com`, `techindiainfo.com`, `vrinsoft.com` |
| HTTP 466 | 1 | `shahtechnologies.in` |
| HTTP 404 | 1 | `wipraworldwide.com` |
| Classifier result | 12 IT, 1 PENDING, 0 non-IT | `fortune4.in` was `PENDING` |
| Emails found by `test.py` logic | 19 across 12 domains | No manual verification |
| Phones found by `test.py` logic | 28 across 12 domains | No manual verification |

Examples from the sample:

- `7scripttechnologies.com`: 2 emails, 3 phones.
- `gsteckno.com`: 4 emails, 1 phone.
- `cmexpertise.com`: 1 email, 7 phones, including international JSON-LD numbers
  (`+46762xxxxxx`, `+61438xxxxxx`, `+16477xxxxxx`, `+966566xxxxxx`; masked so
  scraped numbers never enter git history).
- `syndelltech.com`: accepted both `hello@syndelltech.com` and the off-domain
  `hello@syndell.com`.
- `viitorcloud.com`: 2 emails, 1 phone.
- `keentechnologies.in`: 1 email, 3 phones.

The sample is small, IT-heavy, and not manually labeled. It measures coverage
and surfaces real failure modes; it is not a ground-truth accuracy estimate for
the full CSV.

## 4. Replacement implementation

The replacement lives in `src/scrape_excel_pipeline/contacts/` and runs as:

```powershell
uv run scrape-tool contacts --catalog companies.csv --formats xlsx,csv
```

| Downloaded behavior | Replacement behavior |
| --- | --- |
| Import-time Mongo mutation | No database writes until the recall gate passes; transactional SQLite |
| 20/12 workers and 0.3-0.9 s delays | Sequential fetches with per-domain randomized pacing (default 1.5 s floor) |
| No SSRF checks | Every URL and redirect hop is DNS-validated as public HTTP(S) |
| No robots.txt | `protego` robots cache, fail closed on errors/401/403/5xx |
| Any-domain `mailto` accepted | Role/department emails only, own registrable root only; off-domain values dropped and counted |
| Invoice/GST phone false positives | Negative-context gates, placeholder filtering, `phonenumbers` validation |
| Substring IT classifier | Boundary-aware weighted cues with provider and vertical-business logic |
| 928 Google Maps queries | CSV-driven direct company sites only; no Maps scraping |
| Direct Mongo updates | Pydantic row gates, SQLite quarantine, dead-letter queue, change history, recall gate |
| Unsafe workbook writes | Formula-safe 5-tab `.xlsx` plus CSV/TSV/Parquet/JSON/JSONL/ODS |
| No tests | 95 contacts tests inside a 393-test offline suite |

Key properties:

- Zero LLM calls at runtime; deterministic Python only.
- The homepage plus at most 3 same-site contact/about pages per company.
- Team, people, leadership, and profile pages are skipped.
- Redirects to social, directory, or site-builder hosts are rejected.
- Emails are reduced to exact role mailboxes on the company's own root.
- Personal and foreign-domain emails are dropped before Bronze, Silver, logs,
  or export; only unique counts and one-way digests are kept.
- Archived HTML is redacted with the same policy.
- Silver lives in `data/silver/contacts.db`; Gold is written to
  `data/gold/contacts/contacts_catalog.{xlsx,csv,...}`.
- Gold is written only after the recall gate passes; aborted runs leave prior
  Gold files byte-identical.

## 5. Verification

Run from the repository root on 2026-12-19:

| Gate | Result |
| --- | --- |
| `uv lock --check` | Resolved 93 packages; lock is current |
| `uv run ruff check .` | All checks passed |
| `uv run ruff format --check .` | 64 files already formatted |
| `uv run python -m mypy src tests` | Success: no issues found in 51 source files |
| `uv run python -m pytest --record-mode=none` | 393 passed |

The contacts tests cover catalog normalization and deduplication, email/phone
extraction edge cases, PII policy and redaction, bounded link discovery,
redirect rejection, SQLite lifecycle and change history, delisting, recall-gate
abort behavior, formula-injection neutralization, all export formats, and the
CLI.

## 6. Limitations

- The 44 contact cases and 24 classifier pages are controlled synthetic
  benchmarks, not a random sample of the 3,581-row CSV.
- The live sample covers 20 domains and 25 pages; it was not manually verified
  contact by contact.
- The classifier labels were designed for this audit and were not independently
  adjudicated.
- The audit did not test the downloaded scripts against live sites, by design.
- The scores describe code quality and measured accuracy. They do not replace a
  legal review of scraping, database, or PII obligations.
