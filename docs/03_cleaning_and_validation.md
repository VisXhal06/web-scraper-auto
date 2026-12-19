# 03. Cleaning, Validation, and Quality Gates

Every transformation is deterministic Python with **zero LLM calls**. The same
input bytes, timestamps, currency default, and date order always produce the
same Silver rows. The pipeline runs in this order:

1. Parse adapter raw record -> cleaned core fields + flattened extras
   (`prepare_raw_record`).
2. Pydantic v2 row gate (`record_model.model_validate`); invalid rows go to
   `quarantine_log`, never to Silver.
3. Deduplicate exact ids and near-duplicate titles (`deduplicate_fuzzy`).
4. Recall gate against the 7-day median (`evaluate_quality_gate`).
5. Pandera lazy table contract plus required-column fill-rate floor
   (`validate_silver_contract`).
6. Only if all gates pass: UPSERT Silver and export Gold. Otherwise the run is
   recorded as `aborted_gate` and Silver/Gold are left untouched.

All functions live in `core/cleaner.py` and `core/validator.py` and are pure
except for structured logging in the fuzzy dedupe helper.

## 1. Text cleaning order

`clean_text(raw)` applies these steps in this exact order:

1. Return `None` for `None` or empty input; coerce non-strings with `str()`.
2. `ftfy.fix_text` repairs mojibake and broken encodings.
3. `html.unescape` converts HTML entities such as `&amp;` and `&#163;`.
4. `unicodedata.normalize("NFKC", ...)` unifies compatibility characters.
5. Strip XML 1.0 illegal control bytes (`0x00-0x08`, `0x0B`, `0x0C`,
   `0x0E-0x1F`) that would later crash or corrupt Excel XML.
6. Strip invisible Unicode: `U+200B`, `U+200C`, `U+200E`, `U+200F`, `U+2060`,
   `U+FEFF`. **`U+200D` ZWJ is deliberately preserved** because it carries
   meaning in emoji sequences and Indic conjuncts.
7. Collapse all whitespace runs to one space and strip ends.
8. Case-insensitively map null sentinels to `None`: empty string, `n/a`, `na`,
   `null`, `none`, `-`, `--`, `tbd`, `not available`.

`clean_extra_value(value)` recursively applies `clean_text` to dictionary keys
and string values, preserves booleans and ints, drops non-finite floats and
non-finite `Decimal`, normalizes datetimes to UTC-aware (naive values are
treated as UTC), and keeps lists as cleaned lists.

`prepare_raw_record` maps adapter keys (`title_raw` or `title`, `sku_raw` or
`sku`, `price_raw` or `price`, `posted_raw` or `posted_at_utc`) into core
fields and flattens all remaining keys, plus any nested `extra` mapping, into
extra attributes. Extra keys never overwrite core fields.

## 2. Robust price parsing (`Decimal`)

`parse_price_robust(raw, default_currency)` returns `(Decimal amount, ISO-4217)`
or `(None, None)`. Currency defaults come from the template (for example GBP for
`ecommerce`, USD for `jobs`, INR for `b2b_leads`).

Supported input shapes:

- Indian scale phrases with a currency cue: `INR 1,23,456` (or Rupee sign /
  `Rs.`), `Rs. 12.5 Lakh`,
  `INR 2.5 Crore`, `3 lac`, `1.2 cr`. Grouping commas are stripped with a
  regex that understands both Indian 2-2-3 (`12,34,567.50`) and Western
  grouping. Lakh/Lac multiplies by `100000`; Crore/Cr multiplies by `10000000`.
- Bare scale words such as `12.5 lakh` or `2 crore` (uses the default
  currency). A standalone `L` is accepted only after a currency cue so that
  `2 L` (litres) is never interpreted as a price.
- Fallback to `price-parser` (`Price.fromstring`) for ordinary currency
  strings such as `GBP 51.77`, `$19.99`, or `1,234.50`.

Rejected as non-prices (returns `None, None`):

- Volume/unit quantities: values followed by `l`, `ml`, `litres`, `kg`, `g`,
  `pcs`, `units`, `pack`, and similar units.
- Abbreviated counts such as `12.5k` or `3M`.
- Negative prices (leading minus, Unicode minus U+2212, or parentheses form).
- Non-finite or negative results after scaling.

Currency cue mapping recognizes the rupee sign (`U+20B9`), `Rs`, `INR`,
`$`/`US$`/`USD`, the euro sign (`U+20AC`)/`EUR`,
the pound sign (`U+00A3`)/`GBP`, the yen sign (`U+00A5`)/`JPY`, `A$`/`AUD`, `C$`/`CAD`, `S$`/`SGD`, `AED`, `SAR`; any
other 3-letter cue is upper-cased. The parser never uses floats, so precision
is preserved until Gold export.

## 3. Dates anchored to the fetch time

`parse_date_anchored(raw, fetched_at_utc, date_order)` runs `dateparser` with:

- `RELATIVE_BASE = fetched_at_utc` so phrases such as "2 days ago" resolve
  relative to the fetch time, not the machine clock.
- `TIMEZONE = UTC`, `TO_TIMEZONE = UTC`, `RETURN_AS_TIMEZONE_AWARE = True`.
- `DATE_ORDER` from the template (`DMY`, `MDY`, or `YMD`; unknown values fall
  back to `DMY`).
- `PREFER_DAY_OF_MONTH = "first"`.

Naive `datetime` inputs are treated as UTC; aware datetimes are converted to
UTC. Unparseable text returns `None`.

## 4. Phone and URL normalization

- `normalize_phone(raw, default_region="IN")` cleans the text, parses with
  `phonenumbers`, requires `is_valid_number`, and returns E.164 (for example
  `+919876543210`) or `None`.
- `canonicalize_external_url(url)` accepts only `http`/`https` with a host,
  lowercases the host, removes default ports, drops tracking parameters
  (`utm_*`, `gclid`, `fbclid`, `msclkid`, `mc_cid`, `mc_eid`, `igshid`,
  `yclid`, `dclid`, `ref_src`), sorts remaining query pairs, and applies
  `w3lib.url.canonicalize_url` without fragments. Invalid or non-http(s) input
  returns an empty string, which fails row validation.

## 5. Pydantic v2 row gate and quarantine

`models.CleanRecord` uses `ConfigDict(extra="allow")` so template-specific
extra fields survive validation. Constraints include:

- `source_url` must start with `http://` or `https://` (canonicalized in the
  model validator).
- `title` must be non-blank; `canonical_id` is generated deterministically as
  the first 16 hex chars of SHA-256 of normalized SKU, falling back to the
  canonical source URL.
- `price_amount` must be a finite non-negative `Decimal`.
- `price_amount` and `price_currency` must both be present or both absent.
- `price_currency` must be a 3-letter alphabetic code, upper-cased.
- `posted_at_utc` and `fetched_at_utc` must be timezone-aware; `fetched_at_utc`
  is required.

Template models extend this base:

- `ecommerce`: requires `price_amount` and `price_currency`.
- `jobs`: requires `company`; `salary_max >= salary_min` when both are given.
- `b2b_leads`: core record plus lead extras (website, E.164 phone, city,
  country, category, headcount, description).

`ingest_and_quarantine` validates each record individually. A `ValidationError`
or any cleaning/URL exception records a quarantine row with `source_url`,
a readable `error_reason` (first errors joined, capped at 2000 chars), and a
JSON `raw_payload` (capped at 100,000 chars). Quarantine rows are persisted to
`quarantine_log` by `run_id` only when the run passes the gates; aborted-gate
runs never write them. Valid rows become a Polars DataFrame with the core
schema plus typed extra columns.

## 6. Deduplication (`RapidFuzz`)

`deduplicate_fuzzy(df, threshold=92.0)`:

1. Drops exact duplicate `canonical_id` rows, keeping the newest by
   `fetched_at_utc` (ties broken deterministically by input order).
2. Normalizes titles with RapidFuzz `default_process`.
3. Uses a blocking key of the **first 3 normalized title characters** so only
   plausible candidates are compared.
4. Sorts newest-first so newer listings win; compares with
   `fuzz.WRatio`; drops a row when score `>= threshold` (default `92.0`,
   configurable per template via `dedupe_threshold`).
5. Logs blocked duplicates (`fuzzy_duplicate_blocked`) and near-duplicates in
   the 80..threshold band (`fuzzy_near_duplicate_kept`) for review.

The kept rows retain original ordering metadata minus temporary columns.

## 7. Pandera table contract

`validate_silver_contract(df, required_columns=None, min_fill_rate=0.99)`:

- Empty frames fail immediately.
- Builds a `pandera.polars.DataFrameSchema` with `strict=False` and
  `coerce=False` and runs `schema.validate(df, lazy=True)` to report all
  violations at once.
- Column rules: `canonical_id` non-null, unique, length >= 1; `source_url`
  non-null and matching `^https?://`; `adapter_name` non-null; `title`
  non-null, length >= 1; `price_amount` nullable float >= 0; `price_currency`
  nullable and matching `^[A-Z]{3}$`; `posted_at_utc` nullable UTC datetime;
  `fetched_at_utc` non-null UTC datetime.
- Required columns are `canonical_id`, `source_url`, `title`,
  `fetched_at_utc`, plus any template-provided extra required columns. Each
  must have a non-null ratio of at least `min_fill_rate` (default `0.99`).
- Any failure raises `ValueError("Silver contract failed: ...")`, which the
  runner converts into an `aborted_gate` run.

## 8. Recall gate (7-day baseline)

`StateDB.get_run_baseline` computes the median `rows_clean` of successful runs
for the same template whose `finished_at_utc` falls in the last 7 days,
excluding the current run. If no baseline exists, `baseline_median` is `None`.

`evaluate_quality_gate(current_count, baseline_median, max_drop_pct=0.25,
min_rows=1)`:

- Always fails when clean rows are `0` (empty output).
- With no baseline, passes with "no 7-day baseline yet".
- Otherwise computes `drop = (baseline - current) / baseline` and fails only
  when `drop > 0.25` (template override `max_row_drop_pct`). An exact 25% drop
  passes; a drop larger than 25% aborts.

Abort behavior: before any Silver mutation or Gold write, the runner records
the run as `aborted_gate` with the reason, logs the event, and returns. Existing
`clean_items`, change history, quarantine rows, and previous Gold files remain
byte-identical. Bronze retains the fetched pages from the aborted run for
diagnosis. `--dry-run` runs all fetch/clean/gate steps and records `dry_run`
without writing Silver or Gold.

## 9. Tests

- `tests/test_cleaner.py`: text order, ZWJ preservation, price edge cases
  (Indian grouping, Lakh/Crore, volume rejection, negatives), anchored dates,
  E.164 phones, URL canonicalization.
- `tests/test_validator.py`: Pydantic gate, quarantine output, fuzzy dedupe,
  Pandera contract, fill-rate floor, `evaluate_quality_gate` boundaries.
- `tests/test_runner_offline.py`: gate abort leaves Gold byte-identical;
  exact 25% drop passes; zero rows aborts; quarantine and change history paths.

All tests are offline and run with `pytest --record-mode=none`.
