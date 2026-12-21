"""Optional local Streamlit selector UI.

Install and run:
    uv sync --extra ui
    uv run streamlit run app.py

The UI is a thin wrapper around ``PipelineRunner``; it adds no new runtime
dependencies to the core pipeline and makes 0 LLM calls.
"""

from __future__ import annotations

from pathlib import Path

import streamlit as st

from scrape_excel_pipeline.config import load_settings
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions
from scrape_excel_pipeline.storage.sqlite_ops import RunLockedError
from scrape_excel_pipeline.templates_engine import (
    get_keyword_groups,
    list_templates,
    load_template,
)

OFFLINE_FIXTURES: dict[str, str] = {
    "ecommerce": "tests/fixtures/books",
    "jobs": "tests/fixtures/jobs",
    "b2b_leads": "tests/fixtures/leads",
}

MIME_TYPES: dict[str, str] = {
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "csv": "text/csv",
    "tsv": "text/tab-separated-values",
    "parquet": "application/vnd.apache.parquet",
    "json": "application/json",
    "jsonl": "application/x-ndjson",
    "ods": "application/vnd.oasis.opendocument.spreadsheet",
}


def _source_offline_dir(root: Path, template_name: str) -> Path | None:
    relative = OFFLINE_FIXTURES.get(template_name)
    if relative is None:
        return None
    candidate = root / relative
    return candidate if candidate.is_dir() else None


def main() -> None:
    st.set_page_config(page_title="Scrape Excel Pipeline", layout="centered")
    st.title("Scrape Excel Pipeline - Keyword Selector")
    st.caption(
        "Pick a template, keywords, sources, and formats. Runs are deterministic, "
        "zero-cost, and make 0 LLM calls."
    )

    root = Path.cwd()
    try:
        settings = load_settings(root)
    except Exception as exc:  # pragma: no cover - configuration error UI
        st.error(f"Could not load settings: {exc}")
        return

    template_names = list_templates(settings.templates_dir)
    if not template_names:
        st.error("No templates found. Run `uv run scrape-tool new-template <name>` first.")
        return

    template_name = st.selectbox("Template", template_names)
    try:
        template = load_template(settings.templates_dir, template_name, settings)
    except Exception as exc:  # pragma: no cover - invalid user template
        st.error(f"Could not load template {template_name!r}: {exc}")
        return

    st.subheader(template.title)
    if template.description:
        st.write(template.description)

    keyword_groups = get_keyword_groups(settings.config_path).get(template_name, [])
    selected_groups = st.multiselect(
        "Keyword groups from config/targets.yaml",
        options=keyword_groups,
        default=[],
        help="Filtering applies only to sources that set filter_by_keyword: true.",
    )
    extra_keywords = st.text_input("Extra keywords (comma separated, optional)")

    enabled_sources = [source.name for source in template.enabled_sources]
    filter_sources = [s.name for s in template.enabled_sources if s.filter_by_keyword]
    if filter_sources:
        st.caption(f"Keyword filter active for: {', '.join(filter_sources)}")
    else:
        st.caption("No enabled source uses keyword filtering for this template.")
    selected_sources = st.multiselect(
        "Target sources (empty = all enabled)",
        options=enabled_sources,
        default=enabled_sources,
    )

    available_formats = list(settings.available_formats)
    default_formats = [fmt for fmt in settings.default_formats if fmt in available_formats]
    selected_formats = st.multiselect(
        "Export formats",
        options=available_formats,
        default=default_formats,
    )

    max_pages = int(
        st.number_input(
            "Max pages per source (0 = template/default limit)",
            min_value=0,
            value=0,
            step=1,
        )
    )
    offline = st.checkbox(
        "Offline fixture mode (no network; uses tests/fixtures/<template>)",
        value=False,
    )
    dry_run = st.checkbox(
        "Dry run (fetch, clean, and gate only; no Silver/Gold writes)",
        value=False,
    )

    if st.button("Run pipeline", type="primary"):
        if not selected_formats:
            st.error("Pick at least one export format.")
            return
        keywords = list(
            dict.fromkeys(
                [
                    *selected_groups,
                    *[part.strip() for part in extra_keywords.split(",") if part.strip()],
                ]
            )
        )
        offline_dir: Path | None = None
        if offline:
            offline_dir = _source_offline_dir(root, template_name)
            if offline_dir is None:
                fixture_key = OFFLINE_FIXTURES.get(template_name, "tests/fixtures")
                st.error(f"No offline fixtures found for {template_name!r} ({fixture_key}).")
                return

        options = RunOptions(
            template=template_name,
            keywords=keywords,
            sources=selected_sources or None,
            formats=selected_formats,
            max_pages=max_pages if max_pages > 0 else None,
            offline_dir=offline_dir.resolve() if offline_dir is not None else None,
            dry_run=dry_run,
        )
        with st.spinner("Running pipeline..."):
            try:
                summary = PipelineRunner(settings).run(options)
            except RunLockedError as exc:
                st.warning(
                    f"Another run for {template_name!r} is already in progress, so this run "
                    "was not started. Wait for it to finish and try again.\n\n"
                    f"Details: {exc}"
                )
                return
            except Exception as exc:
                st.error(f"Run failed: {exc}")
                return

        st.markdown(f"**Run `{summary.run_id}`** -> `{summary.status}`")
        if summary.gate_reason:
            st.write(f"Gate: {summary.gate_reason}")

        cols = st.columns(4)
        cols[0].metric("Fetched", summary.urls_fetched, delta=None)
        cols[1].metric("Clean rows", summary.rows_clean)
        cols[2].metric("New", summary.rows_new)
        cols[3].metric("Updated", summary.rows_updated)
        cols = st.columns(4)
        cols[0].metric("Unchanged", summary.rows_unchanged)
        cols[1].metric("Quarantined", summary.rows_quarantined)
        cols[2].metric("Delisted", summary.rows_delisted)
        cols[3].metric("Failed URLs", summary.urls_failed)

        if summary.status == "aborted_gate":
            st.warning(
                "Quality gate aborted the run. Previous Gold files were left untouched; "
                "inspect the Bronze snapshot and Quarantine/reason before re-running."
            )
        elif summary.status == "dry_run":
            st.info("Dry run complete. No Silver or Gold files were written.")
        elif not summary.outputs:
            st.info("Run completed without output files.")

        if summary.outputs:
            st.subheader("Downloads")
            for path in summary.outputs:
                fmt = path.suffix.lower().lstrip(".")
                st.download_button(
                    label=f"Download {path.name}",
                    data=path.read_bytes(),
                    file_name=path.name,
                    mime=MIME_TYPES.get(fmt, "application/octet-stream"),
                    key=f"download-{path.name}",
                )


if __name__ == "__main__":
    main()
