# __TEMPLATE_TITLE__ template

Scaffolded by `scrape-tool new-template <name>`.

1. Edit `template.yaml`: title, currency, date_order, sources, allowlist, max_pages.
2. Edit `schema.py`: `RECORD_MODEL` requires fields such as price/company/salary range.
3. Replace `adapters/example.py` (or add more adapters) with pure `parse(body, url, fetched_at_utc, content_type) -> ParseOutcome` functions.
4. Capture real pages into `tests/fixtures/<name>/` and add a `manifest.json` mapping URLs to saved files.
5. Add a template entry under `keyword_groups` in `config/targets.yaml`.
6. Verify offline: `uv run scrape-tool run -t <name> --offline-dir tests/fixtures/<name>`.
