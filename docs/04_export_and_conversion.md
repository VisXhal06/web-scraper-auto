# 04. Export, Excel Safety, and Conversion

Gold outputs are snapshots of the active Silver catalog (`is_active = 1`) for a
template. They are written only after the recall and contract gates pass, and
every write is atomic: data goes to `<file>.tmp`, is flushed/fsynced, then
swapped with `os.replace()`. A failed export never corrupts yesterday's file.

## 1. Gold workbook (`.xlsx`)

Filename defaults to `<output_base_name>.xlsx` under
`data/gold/<template>/` (`ecommerce_catalog.xlsx`, `jobs_catalog.xlsx`,
`b2b_leads_catalog.xlsx`; custom templates fall back to
`export.base_name` from `config/targets.yaml`).

Five tabs, always in this order:

| Sheet | Content |
| --- | --- |
| `Clean_Data` | Active validated rows: canonical id, source URL, adapter, SKU, title, price, currency, posted/fetched timestamps, raw price/date strings, flattened extra attributes, and Silver metadata (`change_status`, `first_seen_at_utc`, `last_seen_at_utc`, `miss_count`, `is_active`) |
| `Change_Log` | Field-level history rows recorded for this `run_id` (new records, changed fields, delistings) |
| `Summary_KPIs` | Run id, template, gate status/reason, URL counts, row counts, active Silver rows, column count, baseline median, inventory value, generation timestamp |
| `Quality_Report` | Row/column counts, duplicate id/title counts, per-column fill rate and null count, price min/max/mean when present |
| `Quarantine_Log` | Rows rejected by the Pydantic gate in this run: source URL, error reason, raw payload, logged timestamp |

Header rows are bold with light fill, columns autofit, autofilters enabled, and
panes frozen at row 1.

### XlsxWriter safety configuration

`_write_workbook` opens XlsxWriter with:

```python
{
    "strings_to_formulas": False,
    "strings_to_urls": False,
    "strings_to_numbers": False,
    "nan_inf_to_errors": True,
    "in_memory": True,
}
```

No cell string is ever interpreted as a formula, hyperlink, or number.

### OWASP CWE-1236 sanitization

`sanitize_excel_string` is applied to **every string column on every sheet**
before writing (and column headers are normalized separately):

- Strips XML 1.0 illegal control bytes.
- Prefixes a single quote `'` when the first non-ignored character is one of
  `=`, `+`, `-`, `@`, tab, CR, LF, or their full-width variants
  (`U+FF1D`, `U+FF0B`, `U+FF0D`, `U+FF20`). Leading spaces/non-breaking/full-width spaces and
  line breaks are ignored while checking.
- Also prefixes `'` when the text contains DDE/formula patterns such as
  `cmd`, `cmd.exe`, `powershell`, `msexcel`, `dde`/`ddeexec`, pipe-prefixed
  executable paths (`| /...`), `WEBSERVICE(`, or `HYPERLINK(` even without a
  dangerous leading character.
- Does not double-prefix text already starting with `'`.
- Collapses content beyond 253 newlines and caps total cell length at 32,767
  characters, Excel's hard limits.

### Type and timezone handling

- `prepare_for_excel` strips the UTC timezone from datetime columns after
  converting them to UTC, avoiding timezone-aware datetime write failures.
- `Decimal` values are cast to float for Excel; prices in `Clean_Data` are
  numeric. `price_amount` stays nullable.
- Complex Polars types (List/Struct/Array/Object/Binary) are JSON-stringified
  or stringified before write.
- ID-like columns (`canonical_id`, `sku`, `source_url`, `id`, `phone`,
  `telephone`, `mobile`, `whatsapp`, plus names ending in `_id`, `_sku`,
  `_phone` or starting with `phone_`, `sku_`, `whatsapp_`) are written with
  the Text number format `@`, preventing 15-digit truncation and leading-zero
  loss. Flat extra columns are preserved as columns unless they collide with
  core or metadata names.
- Legacy `.xls` is never written; `.xlsx` only.

## 2. Tabular formats

Requested formats are resolved against `export.available_formats` in
`config/targets.yaml`, defaulting to `["xlsx", "csv"]`. Unsupported or disabled
formats fail fast with `ValueError`. Each format is written to
`data/gold/<template>/<base>.<ext>`.

| Format | Behavior |
| --- | --- |
| `xlsx` | Five-tab workbook described above |
| `csv` | `Clean_Data` only, UTF-8 with BOM (`utf-8-sig`), comma separator, `\n` line endings |
| `tsv` | `Clean_Data` only, UTF-8 with BOM, tab separator |
| `parquet` | `Clean_Data` only, Zstandard compression |
| `json` | JSON array, pretty-printed with 2-space indent, UTC ISO timestamps, no NaN/Infinity |
| `jsonl` | One compact JSON object per line, UTC ISO timestamps |
| `ods` | Optional extra (`uv sync --extra ods`); `Clean_Data` only written through pandas/odfpy to `.tmp` then `os.replace` |

CSV/TSV/ODS export only `Clean_Data`; the five-tab workbook is `.xlsx`-only.
CSV/TSV string cells also pass through `sanitize_excel_string` so a downstream
spreadsheet opened from CSV is protected. JSON/JSONL preserve cleaned values
(not Excel-prefixed text).

## 3. Converting existing files (`scrape-tool convert`)

`core/exporter.py::convert_spreadsheet_file(input_path, output_format,
output_path=None, sheet_name=0)`:

- Inputs: `.xlsx`, `.xls`, `.xlsb`, `.ods` (read via `fastexcel`/calamine),
  `.csv`, `.tsv`, `.parquet`, `.json`, `.jsonl`.
- Excel-like inputs select a sheet by 0-based index (default `0`) or by exact
  sheet name; missing sheet or index raises a clear `ValueError`.
- CSV/TSV inputs are read as UTF-8 (lossy) with string inference disabled so
  IDs are not converted to numbers.
- JSON input must be an array of objects (or one object).
- Output formats: `xlsx`, `csv`, `tsv`, `parquet`, `json`, `jsonl`, `ods`.
  Output path defaults next to the input; converting to the same suffix adds
  `_converted`; output path must differ from input path.
- Converting to `xlsx` writes a single `Clean_Data` tab with the same
  formula-safe XlsxWriter settings. Converting to other formats uses the same
  tabular writers above.

Examples:

```powershell
uv run scrape-tool convert data\gold\jobs\jobs_catalog.xlsx -f parquet
uv run scrape-tool convert legacy.xls -f xlsx --sheet Sheet1 -o out\legacy.xlsx
uv run scrape-tool run -t jobs --offline-dir tests\fixtures\jobs -f xlsx,csv,parquet
```

## 4. Failure behavior

- All writers use `_atomic_write_bytes`: temporary file in the same directory,
  fsync, `os.replace`, and cleanup of the temp file on error.
- Missing optional ODS extras raises `RuntimeError("ODS export needs optional
  extras: uv sync --extra ods")`.
- Gate-aborted runs produce no Gold files and leave previous files untouched.
- `dry_run` runs never write Gold.

## 5. Tests

`tests/test_exporter.py`, `tests/test_security_excel.py`, and
`tests/test_cli.py` cover the five tabs, formula/DDE sanitization, full-width
characters, text-format ID columns, timezone stripping, length/newline caps,
CSV BOM, parquet/JSON round-trips, converter sheet selection and errors, and
atomic failure behavior. All are offline.
