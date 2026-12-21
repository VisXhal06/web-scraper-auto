"""End-to-end scoring: load both files, match companies, compute metrics, write reports."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from scrape_excel_pipeline.scoring.io import load_output, load_reference
from scrape_excel_pipeline.scoring.match import match_companies
from scrape_excel_pipeline.scoring.metrics import ScoreResult, compute_score
from scrape_excel_pipeline.scoring.report import write_reports


@dataclass(frozen=True)
class ScoreRun:
    result: ScoreResult
    report_dir: Path | None
    unmapped_columns: list[str]
    mapped_columns: dict[str, list[str]]


def run_score(
    reference_path: Path,
    output_path: Path,
    *,
    overrides: Mapping[str, str] | None = None,
    region: str = "IN",
    weights: Mapping[str, float] | None = None,
    report_root: Path | None = None,
    now: datetime | None = None,
) -> ScoreRun:
    region = region.strip().upper() or "IN"
    reference = load_reference(Path(reference_path), overrides, region)
    ours = load_output(Path(output_path), region)
    pairs = match_companies(reference.companies, ours.companies)
    result = compute_score(reference.companies, ours.companies, pairs, weights)
    report_dir = None
    if report_root is not None:
        report_dir = write_reports(
            result,
            report_root,
            name=Path(reference_path).stem,
            reference_mapping=reference.mapping,
            output_long_format=ours.long_format,
            region=region,
            now=now,
        )
    return ScoreRun(
        result=result,
        report_dir=report_dir,
        unmapped_columns=list(reference.mapping.unmapped),
        mapped_columns=dict(reference.mapping.fields),
    )
