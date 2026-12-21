"""`scrape-tool score` via Typer CliRunner: reports, exit codes, PII and formula safety."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import fastexcel
import pytest
from typer.testing import CliRunner

from scrape_excel_pipeline.cli import app
from tests.test_score import (
    FOREIGN_EMAIL,
    PERFECT_CONTACTS,
    PERSONAL_EMAIL,
    REFERENCE_ROWS,
    reference_file,
    write_csv,
    write_output,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner()
INJECTION = '=HYPERLINK("http://evil.test","click")'


@pytest.fixture(autouse=True)
def _cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    data_dir = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("CONFIG_PATH", str(REPO_ROOT / "config" / "targets.yaml"))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    return data_dir


def _score(*args: str) -> tuple[int, str]:
    result = runner.invoke(app, ["score", *args])
    return result.exit_code, result.output


def _report_dir(root: Path) -> Path:
    [only] = [path for path in root.iterdir() if path.is_dir()]
    return only


def _xlsx_text(path: Path) -> str:
    with zipfile.ZipFile(path) as archive:
        return "".join(
            archive.read(name).decode("utf-8")
            for name in archive.namelist()
            if name.endswith(".xml")
        )


def test_score_perfect_writes_reports(tmp_path: Path) -> None:
    reports = tmp_path / "reports"
    code, output = _score(
        "--reference",
        str(reference_file(tmp_path)),
        "--output",
        str(write_output(tmp_path, PERFECT_CONTACTS)),
        "--report-dir",
        str(reports),
        "--min-score",
        "100",
    )
    assert code == 0, output
    assert "Score: 100.00 / 100" in output
    assert "unmapped reference columns: Contact Person" in output
    out_dir = _report_dir(reports)
    assert out_dir.name.endswith("-reference") and ":" not in out_dir.name
    payload = json.loads((out_dir / "score.json").read_text(encoding="utf-8"))
    assert payload["score"] == 100.0
    assert payload["counts"]["reference_personal_emails_excluded"] == 1
    assert payload["reference_unmapped_columns"] == ["Contact Person"]
    assert (out_dir / "score.md").read_text(encoding="utf-8").startswith("# Score report")
    assert (out_dir / "misses.xlsx").is_file()


def test_score_default_report_dir_under_data_dir(tmp_path: Path, _cli_env: Path) -> None:
    code, output = _score(
        "--reference",
        str(reference_file(tmp_path)),
        "--output",
        str(write_output(tmp_path, PERFECT_CONTACTS)),
    )
    assert code == 0, output
    assert (_report_dir(_cli_env / "scores") / "score.json").is_file()


def test_min_score_exit_code(tmp_path: Path) -> None:
    reference = str(reference_file(tmp_path))
    output = str(write_output(tmp_path, PERFECT_CONTACTS[:4]))
    args = ["--reference", reference, "--output", output, "--report-dir", str(tmp_path / "r")]
    code, text = _score(*args, "--min-score", "90")
    assert code == 1
    assert "below --min-score 90" in text
    code, text = _score(*args, "--min-score", "10")
    assert code == 0, text


def test_bad_arguments_exit_1(tmp_path: Path) -> None:
    reference = str(reference_file(tmp_path))
    output = str(write_output(tmp_path, PERFECT_CONTACTS))
    base = ["--reference", reference, "--output", output, "--report-dir", str(tmp_path / "r")]
    for extra in (["--map", "Website=salary"], ["--weights", "speed=3"]):
        code, text = _score(*base, *extra)
        assert code == 1
        assert "Error:" in text
    code, text = _score("--reference", str(tmp_path / "missing.csv"), "--output", output)
    assert code == 1 and "not found" in text


def test_map_and_weights_options(tmp_path: Path) -> None:
    rows = [["Firm", "Site", "Reach"]] + [[row[0], row[1], row[3]] for row in REFERENCE_ROWS[1:]]
    reference = write_csv(tmp_path / "ref.csv", rows)
    code, text = _score(
        "--reference",
        str(reference),
        "--output",
        str(write_output(tmp_path, PERFECT_CONTACTS)),
        "--map",
        "Firm=company",
        "--map",
        "Site=website",
        "--map",
        "Reach=phone",
        "--weights",
        "coverage=50,phone_f1=50",
        "--report-dir",
        str(tmp_path / "r"),
    )
    assert code == 0, text
    assert "Score: 100.00 / 100" in text
    assert "email_f1 excluded" in text


def test_personal_emails_never_written_to_reports(tmp_path: Path) -> None:
    reports = tmp_path / "reports"
    code, text = _score(
        "--reference",
        str(reference_file(tmp_path)),
        "--output",
        str(write_output(tmp_path, [])),
        "--report-dir",
        str(reports),
    )
    assert code == 0, text
    out_dir = _report_dir(reports)
    workbook = _xlsx_text(out_dir / "misses.xlsx")
    # The unmatched reference companies are listed with their role emails ...
    assert "info@alpha-infotech.test" in workbook
    # ... but personal and foreign-domain emails never appear anywhere.
    for blob in (
        text,
        (out_dir / "score.json").read_text(encoding="utf-8"),
        (out_dir / "score.md").read_text(encoding="utf-8"),
        workbook,
    ):
        assert PERSONAL_EMAIL not in blob
        assert FOREIGN_EMAIL not in blob
        assert "ravi.k" not in blob


def test_formula_injection_neutralised_in_misses_workbook(tmp_path: Path) -> None:
    rows = [
        ["company", "website", "phone"],
        [INJECTION, "", "+91 98250 00009"],
        ["@SUM(1+1)*cmd|' /C calc'!A0", "", ""],
    ]
    reference = write_csv(tmp_path / "ref.csv", rows)
    reports = tmp_path / "reports"
    code, text = _score(
        "--reference",
        str(reference),
        "--output",
        str(write_output(tmp_path, PERFECT_CONTACTS)),
        "--report-dir",
        str(reports),
    )
    assert code == 0, text
    path = _report_dir(reports) / "misses.xlsx"
    assert "<f>" not in _xlsx_text(path)
    reader = fastexcel.read_excel(str(path))
    assert "Unmatched_Reference" in reader.sheet_names
    sheet = reader.load_sheet("Unmatched_Reference", dtypes="string").to_polars()
    companies = sheet["company"].to_list()
    assert INJECTION not in companies
    assert "'" + INJECTION in companies
    assert all(str(value).startswith("'") for value in companies)
    assert sheet["phones"].to_list()[0] == "'+919825000009"


def test_our_personal_emails_never_written_to_reports(tmp_path: Path) -> None:
    personal = "priya.s@alpha-infotech.test"
    free_mail = "alphainfo@gmail.com"
    ours = write_csv(
        tmp_path / "ours.csv",
        [
            ["Company", "Website", "Email"],
            [
                "Alpha Infotech",
                "alpha-infotech.test",
                f"sales@alpha-infotech.test; {personal}; {free_mail}",
            ],
            ["Omega Extra Systems", "omega-extra.test", "dev.lead@omega-extra.test"],
        ],
    )
    reports = tmp_path / "reports"
    code, text = _score(
        "--reference",
        str(reference_file(tmp_path)),
        "--output",
        str(ours),
        "--report-dir",
        str(reports),
    )
    assert code == 0, text
    out_dir = _report_dir(reports)
    payload = json.loads((out_dir / "score.json").read_text(encoding="utf-8"))
    assert payload["counts"]["our_emails_excluded_by_policy"] == 3
    workbook = _xlsx_text(out_dir / "misses.xlsx")
    reader = fastexcel.read_excel(str(out_dir / "misses.xlsx"))
    sheets = "".join(
        str(reader.load_sheet(name, dtypes="string").to_polars().to_dicts())
        for name in reader.sheet_names
    )
    # The workbook was read: the reference role email we missed is listed.
    assert "info@alpha-infotech.test" in sheets
    for blob in (
        text,
        (out_dir / "score.json").read_text(encoding="utf-8"),
        (out_dir / "score.md").read_text(encoding="utf-8"),
        workbook,
        sheets,
    ):
        assert personal not in blob
        assert free_mail not in blob
        assert "dev.lead" not in blob
