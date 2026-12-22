# 02. Templates, Frontier, and Polite Scraping

This guide describes how a template is packaged, how URLs are discovered and
crawled, and which compliance and SSRF guards wrap every network request.

## 1. Template pack layout

One vertical lives in `templates/<name>/`:

```text
templates/<name>/
  template.yaml          # metadata, record model, defaults, sources
  schema.py              # Pydantic v2 record model + RECORD_MODEL alias
  adapters/
    __init__.py
    example.py           # pure parse(...) function(s)
```

Shared engine code stays in `src/scrape_excel_pipeline/`. Templates never call
the network and never write files.

### `template.yaml`

Top-level keys:

| Key | Meaning |
| --- | --- |
| `name`, `title`, `description` | Identity shown in the CLI and Streamlit UI |
| `schema`, `record_model` | Python file and attribute holding the Pydantic model class |
| `currency` | Default ISO-4217 currency when a price has no currency cue |
| `date_order` | `DMY`, `MDY`, or `YMD` for `dateparser` |
| `dedupe_threshold` | RapidFuzz `WRatio` threshold (default 92.0) |
| `delist_after_misses` | Consecutive completed-run misses before delisting (default 2) |
| `min_fill_rate` | Required non-null ratio for contract columns (default 0.99) |
| `max_row_drop_pct` | Recall-gate maximum drop vs 7-day median (default 0.25) |
| `output_base_name` | Gold file base name, e.g. `ecommerce_catalog` |

Under `sources:` each source name maps to:

| Key | Meaning |
| --- | --- |
| `adapter` | Dotted module under `adapters/`, e.g. `adapters.books_toscrape` |
| `enabled` | Whether the source is selected by default |
| `start_urls` | Seed pages |
| `search_url_template` | Optional URL with `{page}` and/or `{keyword}` placeholders |
| `domain_allowlist` | Allowed hostnames; subdomains are allowed, wildcard prefix `*.` is stripped, scheme must be `http`/`https` |
| `max_pages` | Per-source page cap for a run |
| `filter_by_keyword` | Apply keyword filtering to records from this source |
| `use_sitemap` | Config flag for sitemap-based discovery; `parse_sitemap_urls` helper is available and tested |

### Record models

`schema.py` subclasses `scrape_excel_pipeline.models.CleanRecord`
(Pydantic v2, `extra="allow"`). Core fields cover `canonical_id`, `source_url`,
`adapter_name`, `sku`, `title`, `price_amount` (Decimal), `price_currency`,
`posted_at_utc`, `fetched_at_utc`, `price_raw`, `posted_raw`. All other keys
become extra attributes.

- `ecommerce` requires a parsed price (`price_amount` and `price_currency`
  must appear together).
- `jobs` requires `company` and checks that `salary_max >= salary_min` when both
  are present.
- `b2b_leads` stores website, phone E.164, city, country, category, headcount,
  and description as extras.

### Built-in templates

| Template | Source and fixture | Defaults | Keyword filter |
| --- | --- | --- | --- |
| `ecommerce` | `books.toscrape.com` HTML catalog (`tests/fixtures/books`) | GBP, DMY, `max_pages: 3`, output `ecommerce_catalog` | Off |
| `jobs` | JSON-LD `JobPosting` HTML (`tests/fixtures/jobs`) | USD, MDY, `max_pages: 2`, output `jobs_catalog` | On |
| `b2b_leads` | Directory JSON API (`tests/fixtures/leads`) | INR, DMY, `max_pages: 3`, output `b2b_leads_catalog` | On |
| `_starter_template` | Example adapter with `https://example.com/catalog` | INR, DMY, `max_pages: 2` | Off |

### Adding a template

1. `uv run scrape-tool new-template real_estate` copies `_starter_template`
   into `templates/real_estate/` with names and titles substituted.
2. Do reconnaissance first: look for hidden JSON/GraphQL endpoints, JSON-LD, or
   embedded state before writing HTML selectors. Never scrape behind logins or
   paywalls. Keep only commercial fields; scrub personal PII at the edge.
3. Edit `template.yaml`, `schema.py`, and `adapters/<site>.py`.
4. Capture one real listing page into `tests/fixtures/<name>/` plus a
   `manifest.json` mapping exact URLs to files. Add adapter and runner tests.
5. Run offline: `uv run scrape-tool run -t real_estate --offline-dir
   tests/fixtures/<name>`, then do a live run with a small `--max-pages`.
6. Regenerate Gold, inspect all five tabs, and run the full gates.

## 2. Adapter contract

Every adapter is a pure function:

```python
def parse(body: str, url: str, fetched_at_utc: datetime, content_type: str = "") -> ParseOutcome:
    return ParseOutcome(records=[...], next_urls=[...])
```

Rules:

- No network calls, no file I/O, no global mutable state, no clock reads.
  `fetched_at_utc` is injected so parsing is deterministic and fixture replay
  is time-anchored.
- `records` are raw dictionaries with display strings such as `title_raw`,
  `price_raw`, `posted_raw`, `sku_raw`, plus site extras. The runner fills
  `fetched_at_utc`, `source_url`, and `adapter_name` when missing.
- `next_urls` contains discovered listing/detail pages to enqueue for the next
  page depth.
- HTML parsing uses `core/html_doc.py::parse_html_document(body)`. It strips a
  UTF-8 BOM and a leading XML declaration, then calls `lxml.html.fromstring`
  on a Unicode string. This prevents lxml from mis-decoding currency glyphs
  (for example a pound sign becoming mojibake) when a page has no meta charset.
- Prefer JSON/JSON-LD when present. `jsonld_jobs` reads
  `script[type="application/ld+json"]`; `directory_json` reads the API JSON.
- Check structured data before writing HTML selectors. The pure helpers live in
  `core/structured_data.py` (lxml only; no network):
  - `extract_json_ld(tree_or_html)` returns every JSON-LD object in document
    order. It flattens top-level arrays and `@graph` members, skips invalid
    blocks, and retries entity-encoded blocks (`&quot;`) after `html.unescape`.
  - `find_json_ld_by_type(items, "JobPosting")` matches `@type` given as a
    string or list (case-insensitive, `https://schema.org/` prefix allowed) and
    recurses into `@graph`, `itemListElement`, and `item`.
  - `extract_next_data(html)` returns the `script#__NEXT_DATA__` payload dict.
  - `extract_script_json(html, script_id)` or
    `extract_script_json(html, xpath="//script[...]")` parses other embedded
    JSON state. XPath only; CSS selectors are not supported.
  The starter template adapter shows the order: JSON-LD, then script state,
  then HTML.

Adapter loading (`templates_engine.load_adapter`) supports sibling imports
inside an `adapters` package. Modules are cached in `sys.modules` by path; a
failed import is removed from the cache.

## 3. URL frontier and pagination

`core/frontier.py`:

- `build_seed_urls(source, keywords)` starts with `start_urls`, then applies
  `search_url_template`. If the template contains `{keyword}`, one URL per
  keyword is generated (with `{page}` set to 1). Otherwise one URL is generated
  with `{page}` set to 1. URLs are canonicalized and deduplicated; the leads
  start URL and `?page={page}` seed collapse into one seed.
- `host_allowed(url, allowlist)` requires `http`/`https` and exact host or
  subdomain match. Empty allowlists reject everything.
- `Frontier.seed` enqueues seed URLs up to each source's page cap
  (`--max-pages` override, else source `max_pages`, else global default 5).
  Seed URLs are allowlist-checked when a `domain_allowlist` is set.
- `StateDB.enqueue_url` inserts new URLs as `pending`. A `done` or `failed` URL
  re-armed by a later run is reset to `pending` with `attempts=0`, so daily
  runs refresh seeds while duplicate seeds within the same run are ignored
  (`url_hash` is the primary key). Rows stuck in `processing` from a crashed
  process are reset to `pending` when `StateDB` opens.
- `Frontier.next_pending` atomically pops the next pending URL for the run and
  marks it `processing` (incrementing `attempts`).
- `Frontier.enqueue_discovery` accepts adapter `next_urls`, canonicalizes and
  allowlist-checks each one, ignores them once `current_page >= cap`, and
  never exceeds the source cap.
- `parse_sitemap_urls(xml_text, include_patterns)` extracts `<loc>` entries
  from sitemap XML (with a regex fallback for malformed/namespace variants) and
  filters by regex patterns.

The runner also stops processing a queued page if its `page_number` exceeds the
source cap and marks the row `done`. A source is considered **completed** for
delisting only when it fetched at least one page, had no fetch/parse failures,
and fetched fewer pages than its cap. Capped or failed crawls never delist rows.

## 4. Polite fetcher (`PoliteFetcher`)

Default settings: Chrome impersonation via `curl_cffi`, 20 s timeout, 4
attempts, 1.5 s minimum delay, user-agent token `DataCatalogBot`, 24 h robots
cache.

### SSRF guard on every URL and redirect

`validate_public_http_url(url, resolve_dns=True)` runs before the initial fetch
and again on every redirect target:

- Rejects empty URLs, whitespace/backslash characters, credentials (`user:pass@`),
  non-`http`/`https` schemes, missing hosts, and invalid ports.
- Rejects `localhost`, `*.localhost`, `*.local`, `*.internal`, `*.home.arpa`.
- Rejects IP literals that are not global unicast: private, loopback,
  link-local, multicast, reserved, unspecified, and IPv4-mapped private IPv6.
- Resolves DNS for hostnames and rejects the request if **any** resolved
  address is non-public. DNS failures are blocked.
- Only `http` and `https` are accepted; redirects that fail validation raise
  `PermanentFetchError` and are never followed.

### DNS pinning (DNS rebinding defense)

A host could answer DNS with a public IP for the check and a private IP (for
example `169.254.169.254`) when curl connects. To stop this, every live request
connects only to the IPs the SSRF check just validated:

- `resolve_public_http_url(url)` runs the same checks and returns a
  `PublicTarget` (host, port, and the validated public IPs).
  `validate_public_http_url` still returns `(origin, netloc)` for older callers.
- `send_pinned(session, method, url, target, ...)` sets libcurl
  `CURLOPT_RESOLVE` (`host:port:ip[,ip]`, IPv6 in brackets such as
  `host:443:[2001:db8::1]`) for that one request only. The URL, `Host` header,
  TLS SNI, and certificate check still use the hostname. The URL sent to curl
  always has its host rebuilt from the validated ASCII (punycode) host
  (`PublicTarget.ascii_url`), so curl never does its own IDN conversion
  (libidn2 can map a Unicode host differently from Python's `idna` codec) and
  the URL, `Host` header, cookie domain and `CURLOPT_RESOLVE` key always match.
  Path, query and fragment are unchanged.
- Pinned paths: page fetches, each redirect hop, `robots.txt` and each robots
  redirect hop, run-failure alert webhooks, and the search API clients (Serper and
  Brave). Each request is validated and pinned again; a resolution is never reused
  across requests.
- No pin is needed for IP-literal URLs.
- Proxies: every curl_cffi `Session` is built with `trust_env=False`, so
  `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` environment variables are
  ignored. A proxy resolves the host itself and would bypass the pin.
  `PROXY_URL` in `.env.example` is reserved and not wired into any request
  path today; any future explicit proxy must be passed per session on purpose.

### `robots.txt` (RFC 9309) via `protego`

- Fetched once per origin and cached for 24 hours (`ROBOTS_TTL_S`).
- `200`: parse with `protego`. Empty body allows all. Parse errors fail closed
  (deny all).
- `401` or `403`: deny all. `404`/`410` and other 4xx: no crawl restrictions.
- Redirects (`301, 302, 303, 307, 308`) on `/robots.txt` are followed manually
  for up to 5 hops (RFC 9309), so `http -> https` and `www -> apex` setups work.
  Each `Location` is resolved against the current URL and SSRF-validated. An
  unsafe hop, a redirect without `Location`, or more than 5 hops means deny all.
  The status rules here then apply to the final response, and the resulting
  rules are cached under the original origin.
- Other `3xx`, `429`, `5xx`, network errors, or other unexpected statuses: deny
  all (fail closed).
- Rule check: `parser.can_fetch(url, user_agent_token)`. Disallowed URLs raise
  `PermanentFetchError(status_code=403)` and go to the dead-letter queue; they
  are not fetched.

### Pacing, retries, and permanent failures

- Pacing is per host (`netloc`). Before each request (including each redirect
  hop) the fetcher waits until `min_delay_s + jitter(0, min_delay_s)` has
  elapsed since the previous request to that host. `min_delay_s` defaults to
  1.5 s live and is set to 0 in offline tests.
- **Transient** (`TransientFetchError`, retried up to `max_attempts`): network
  errors, timeouts, HTTP 429, HTTP 5xx, soft-block detection. Wait time honors
  `Retry-After` (seconds or HTTP date, capped at 120 seconds); otherwise
  exponential backoff `min(30, 2^(attempt-1))` plus 0-0.5 s jitter.
- **Permanent** (`PermanentFetchError`, no retries): HTTP 400/401/403/404/410
  and all other 4xx, unexpected non-2xx/3xx statuses, missing redirect
  `Location`, SSRF blocks, robots denials, and more than 5 redirects.
- On terminal failure the runner records the URL in `dead_letter_queue`, marks
  the queue row `failed`, increments `urls_failed`, and excludes that source
  from delisting for the run.
- Adapters that raise on a fetched page are also treated as failed URLs:
  `ParseError` goes to the dead-letter queue and the row is marked failed.

### Redirects

Redirects (`301, 302, 303, 307, 308`) are followed manually up to
`MAX_REDIRECTS = 5`. Each hop is SSRF-validated, robots-checked, and paced.
The final `FetchResult` records the final URL, status, fetch timestamp, body,
and content type. Bronze stores both the queued URL and the final URL.

### HTTP 200 soft-block detection

The first 8 KB of a 2xx response body is lowercased and scanned for:
`cf-turnstile`, `just a moment...`/`just a moment`, `verify you are human`,
`access denied`, `enable javascript and cookies`, `captcha`. A match raises a
transient error so the request is retried with backoff and eventually
dead-lettered instead of feeding a challenge page to an adapter.

## 5. Offline fixtures (`FixtureFetcher`)

`FixtureFetcher` serves saved files keyed by exact URL from a manifest:

```json
{
  "https://leads.example.test/api/companies?page=1": "page-1.json",
  "https://leads.example.test/api/companies?page=2": "page-2.json"
}
```

Manifest formats: `manifest.json` (object or list of `{url, file}`),
`manifest.yaml`, `manifest.yml`, or `fixtures.json` inside the fixture
directory. Missing URLs or missing files raise a permanent 404 error. Missing
manifest or fixture directory raises `FileNotFoundError`. `--offline-dir`
switches `PipelineRunner` to this fetcher, so the entire Bronze -> Silver ->
Gold flow can be tested and demonstrated without network access.

## 6. Keyword filtering

Two mechanisms exist:

1. **URL-level**: if `search_url_template` contains `{keyword}`, each keyword
   generates a seed URL.
2. **Record-level**: after parsing, if the source has `filter_by_keyword: true`
   and keywords were supplied, the runner keeps a record only when it matches.
   Matching is case-insensitive over title, category, description, company, and
   the JSON of `extra`; a keyword matches as a substring or when every token
   appears in the haystack. Multiple keywords are OR-ed.

The `ecommerce` template disables keyword filtering (the books demo feeds all
products). `jobs` and `b2b_leads` enable it. With no keywords, all records pass.

## 7. Tests

`tests/test_fetcher.py` covers SSRF, robots allow/deny/fail-closed, retries,
Retry-After, soft blocks, pacing, redirects, and DLQ classification using fake
sessions. `tests/test_frontier.py` covers seeding, caps, allowlists, sitemap
parsing, and URL canonicalization. `tests/test_adapters.py` runs every adapter
against saved fixtures. All are offline.
