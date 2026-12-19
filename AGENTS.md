# AGENTS.md - persistent project rules (keep short, loaded every turn)

## Gates (run after every code change)

```powershell
uv run ruff check .
uv run ruff format --check .
uv run python -m mypy src tests
uv run python -m pytest --record-mode=none
```

- `python -m` is used because Windows Application Control blocks the `pytest.exe`/`mypy.exe` launchers; CI (`.github/workflows/ci.yml`, Linux) runs the same gates on every PR and on pushes to `main`/`development`.
- Use `uv run` (or `uv run --no-sync` when the venv is already prepared). Never bare `pip`.
- All tests are strictly offline. Add saved fixtures or synthetic HTML/JSON; never call the live network from tests.
- Use the `@reviewer` subagent (`.opencode/agents/reviewer.md`) before opening or merging a PR. Reviewer is read-only.

## Runtime contract

- Runtime cost is zero: deterministic Python only, 0 LLM calls. OpenCode/models are build-time tools.
- One template = `templates/<name>/` (`template.yaml`, `schema.py`, `adapters/*.py`) owning its config, record model, and pure parsers. Shared engine lives in `src/scrape_excel_pipeline/`.
- Adapters are pure functions: `parse(body, url, fetched_at_utc, content_type) -> ParseOutcome(records, next_urls)`. No network, no file writes, no global mutable state.
- Parse HTML with `core/html_doc.py::parse_html_document` (strips BOM/XML declaration and avoids lxml mis-decoding currency glyphs). `selectolax` was removed because it is blocked by Application Control; do not reintroduce it.
- Look for hidden JSON endpoints, JSON-LD, or `<script>` state before HTML parsing.

## Fetching and compliance

- Use `curl_cffi` (`curl_cffi>=0.15.0`, Chrome impersonation) for live HTTP; no plain `requests`/`httpx`.
- Validate every initial URL and every redirect hop through `core/fetcher.py::validate_public_http_url`: `http`/`https` only, public DNS-resolved IPs only (reject localhost, private, loopback, link-local, reserved).
- Enforce `robots.txt` with `protego` (24 h cache). Fail closed on 401/403/network/5xx/malformed robots; allow 4xx like 404.
- Per-domain randomized pacing (default floor 1.5 s). Retry only transient errors (network, timeout, 429, 5xx, soft-block) with backoff; honor `Retry-After` capped at 120 s. Permanent 400/401/403/404/410 and SSRF/robots denials go straight to `dead_letter_queue`.
- Detect HTTP 200 soft blocks in the first 8 KB (`cf-turnstile`, `just a moment`, `verify you are human`, `access denied`, `enable javascript and cookies`, `captcha`).
- Never scrape behind logins or paywalls. Drop personal PII at the edge unless there is a documented lawful basis.

## Data, SQLite, and Excel safety

- Bronze: append-only gzip JSONL under `data/bronze/<template>/dt=YYYY-MM-DD/raw.jsonl.gz`, never in SQLite. Prune partitions older than `BRONZE_RETENTION_DAYS` (7) only after a successful run.
- Silver: per-template SQLite `data/silver/<template>.db`, `journal_mode=WAL`, `foreign_keys=ON`, `busy_timeout=5000`, STRICT tables. UPSERT on `canonical_id`, tracked by `row_hash`; per-field changes go to `change_history`. `StateDB` resets stale `processing` queue rows to `pending` on open.
- CI persists `data/silver/<template>.db` between scheduled runs as the `silver-<template>` artifact; it is uploaded only after a successful run.
- Cleaning order: `ftfy.fix_text` -> `html.unescape` -> NFKC -> strip XML-illegal control bytes -> strip invisible Unicode (keep ZWJ `U+200D`) -> collapse whitespace -> null sentinels to `None`. Prices use `Decimal` (Indian 2-2-3 grouping, Lakh/Crore); dates use `dateparser` anchored to `fetched_at_utc` in UTC; phones normalize to E.164.
- Pydantic v2 row gate (`extra="allow"`); invalid rows go to `quarantine_log`, never Silver. RapidFuzz `WRatio` near-duplicate defense (threshold 92, first-3 normalized title chars blocking key). Pandera lazy contract (`lazy=True`) plus 99% fill-rate floor.
- Recall gate: abort when clean rows are empty or drop > 25% versus the 7-day rolling median baseline (only when a baseline exists). On `aborted_gate`, do not write Silver/Gold; previous Gold files must stay byte-identical.
- Delist rows only for sources that completed (`0 < pages < max_pages` and no failures), never for capped or failed crawls. Delist after `delist_after_misses` consecutive missed runs.
- Gold `.xlsx` must use XlsxWriter with `strings_to_formulas=False`, `strings_to_urls=False`, `strings_to_numbers=False`, `nan_inf_to_errors=True`. Sanitize all string cells for OWASP CWE-1236 (`=`, `+`, `-`, `@`, tab, CR, LF, full-width variants, plus DDE/HYPERLINK/WEBSERVICE patterns) by prefixing `'`; strip XML-illegal bytes; cap 32,767 chars and 253 newlines; write IDs/SKUs/phones as Text `@`; strip UTC tzinfo before Excel export; never write `.xls`; write via `.tmp` + `os.replace()`.
- Workbook tabs: `Clean_Data`, `Change_Log`, `Summary_KPIs`, `Quality_Report`, `Quarantine_Log`. CSV/TSV include a UTF-8 BOM (`utf-8-sig`). Also support parquet, json, jsonl, and optional ods.

## Security and repo hygiene

- Never commit `.env`, `data/`, `*.db`, `*.xlsx`, `*.csv`, or generated artifacts. Only `.env.example` with blank values is committed.
- `opencode.jsonc` denies reads of `.env` / `*.env.*`; `AGENTS.md` and `opencode.jsonc` are shared with the team. Keep secrets out of prompts and logs; GitHub Actions uses Repository Secrets only.
- Update docs (`README.md`, `docs/01..05`) when behavior, CLI flags, schema, or workflows change. Commit plan: small PRs into `development`, reviewed by `@reviewer` plus a human, then merge to `main`.
