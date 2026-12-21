"""Offline end-to-end contacts runs: Silver/Gold, PII leak scan, gate, dry run, CLI."""

from __future__ import annotations

import gzip
import logging
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import pytest
from typer.testing import CliRunner

from scrape_excel_pipeline.cli import app
from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts.runner import (
    ContactsRunner,
    ContactsRunOptions,
    ContactsRunSummary,
    discover_contact_links,
)
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.contacts.storage_duckdb import DuckDBContactStore
from scrape_excel_pipeline.core.fetcher import FetchResult, FixtureFetcher, load_fixture_manifest
from scrape_excel_pipeline.storage.bronze import read_records

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contacts"
CATALOG = FIXTURES / "companies.catalog.txt"
XLSX_TABS = ["Clean_Data", "Change_Log", "Summary_KPIs", "Quality_Report", "Quarantine_Log"]
# Every personal/foreign address planted in the fixtures, plus the raw cfemail hex
# of the personal Cloudflare-protected address.
LEAK_MARKERS = (
    b"john.smith",
    b"priya.k",
    b"rahul@",
    b"rahul (at)",
    b"anita.desai",
    b"acme.owner",
    b"4232302b3b236c290223212f27312d24366c36273136",
)


def _run(
    settings: Settings,
    clock: Any,
    *,
    run_id: str,
    catalog: Path = CATALOG,
    fetcher: Any | None = None,
    **kwargs: Any,
) -> ContactsRunSummary:
    if fetcher is None:
        fetcher = FixtureFetcher(load_fixture_manifest(FIXTURES), now_fn=clock)
    runner = ContactsRunner(settings, fetcher=fetcher, now_fn=clock)
    return runner.run(
        ContactsRunOptions(catalog_path=catalog, formats=["xlsx", "csv"], run_id=run_id, **kwargs)
    )


def _read_workbook(path: Path) -> dict[str, pl.DataFrame]:
    reader = fastexcel.read_excel(str(path))
    return {name: reader.load_sheet(name).to_polars() for name in reader.sheet_names}


def _all_bytes(root: Path) -> list[tuple[Path, bytes]]:
    """Every file under ``root`` with gzip and xlsx/zip members expanded."""
    blobs: list[tuple[Path, bytes]] = []
    for path in sorted(p for p in root.rglob("*") if p.is_file()):
        raw = path.read_bytes()
        blobs.append((path, raw))
        if path.suffix == ".gz":
            blobs.append((path, gzip.decompress(raw)))
        elif path.suffix == ".xlsx":
            with zipfile.ZipFile(path) as archive:
                for member in archive.namelist():
                    blobs.append((path / member, archive.read(member)))
    return blobs


def _kpis(frames: dict[str, pl.DataFrame]) -> dict[str, str]:
    summary = frames["Summary_KPIs"]
    return dict(zip(summary["kpi"].to_list(), summary["value"].to_list(), strict=True))


def test_offline_run_end_to_end(make_settings: Callable[..., Settings], clock: Any) -> None:
    settings = make_settings()
    summary = _run(settings, clock, run_id="c1")

    assert summary.status == "success"
    assert summary.companies_total == 4
    assert summary.companies_fetched == 3
    assert summary.companies_failed == 1
    assert summary.input_rows_skipped == 3
    assert summary.urls_fetched == 6
    assert summary.urls_failed == 1
    assert summary.contacts_clean == 8
    assert summary.rows_new == 8
    assert summary.personal_emails_dropped == 4
    assert summary.policy_drops == {
        "foreign_domain_email_dropped": 1,
        "personal_email_dropped": 4,
    }

    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        contacts = store.fetch_contacts()
        values = {(c["company_domain"], c["contact_type"], c["contact_value"]) for c in contacts}
        assert values == {
            ("acmesoft.test", "email", "info@acmesoft.test"),
            ("acmesoft.test", "email", "sales@acmesoft.test"),
            ("acmesoft.test", "phone", "+912240001234"),
            ("brewcafe.test", "email", "hello@brewcafe.test"),
            ("brewcafe.test", "phone", "+918041112222"),
            ("brewcafe.test", "phone", "+919845012345"),
            ("nimbuslabs.test", "email", "support@nimbuslabs.test"),
            ("nimbuslabs.test", "phone", "+911145678901"),
        }
        labels = {c["domain"]: c["it_label"] for c in store.fetch_companies()}
        assert labels == {
            "acmesoft.test": "IT_RELEVANT",
            "brewcafe.test": "NON_IT",
            "nimbuslabs.test": "IT_RELEVANT",
        }
        dead = store.fetch_dead_letters()
        assert [(d["url"], d["http_status"]) for d in dead] == [("https://deadsite.test/", 404)]
        reasons = sorted(q["error_reason"] for q in store.fetch_quarantine("c1"))
        assert reasons == [
            "catalog_skipped: directory_or_social",
            "catalog_skipped: duplicate_domain",
            "catalog_skipped: missing_website",
        ]
        run = store.fetch_run("c1")
        assert run is not None and run["status"] == "success"

    gold = settings.gold_dir / "contacts"
    assert sorted(p.name for p in gold.iterdir()) == [
        "contacts_catalog.csv",
        "contacts_catalog.xlsx",
    ]
    frames = _read_workbook(gold / "contacts_catalog.xlsx")
    assert list(frames) == XLSX_TABS
    assert frames["Clean_Data"].height == 8
    kpis = _kpis(frames)
    assert kpis["personal_emails_dropped"] == "4"
    assert kpis["foreign_domain_emails_dropped"] == "1"
    assert kpis["gate_status"] == "passed"
    assert frames["Quarantine_Log"].height == 3

    bronze_files = list((settings.bronze_dir / "contacts").glob("dt=*/raw.jsonl.gz"))
    assert len(bronze_files) == 1
    records = list(read_records(bronze_files[0]))
    assert len(records) == 6
    assert all(r["pii_redacted"] is True for r in records)
    assert any("info@acmesoft.test" in r["body"] for r in records)


def test_personal_emails_never_persisted_anywhere(
    make_settings: Callable[..., Settings],
    clock: Any,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = make_settings()
    caplog.set_level(logging.DEBUG)
    _run(settings, clock, run_id="c1")
    captured = capsys.readouterr()
    log_text = (captured.out + captured.err + caplog.text).lower()
    assert "deadsite.test" in log_text  # positive control: logs were captured
    for marker in LEAK_MARKERS:
        assert marker.decode() not in log_text, f"{marker!r} leaked into logs"
    blobs = _all_bytes(settings.data_dir)
    assert any(name.suffix == ".gz" for name, _ in blobs)
    assert any(name.name == "sharedStrings.xml" for name, _ in blobs)
    # Positive control: the scan does see kept role emails in Bronze, Silver, and Gold.
    holders = {name.suffix for name, blob in blobs if b"info@acmesoft.test" in blob}
    assert {".gz", ".db", ".xml", ".csv"} <= holders
    for name, blob in blobs:
        lowered = blob.lower()
        for marker in LEAK_MARKERS:
            assert marker not in lowered, f"{marker!r} leaked into {name}"


def test_formula_injection_company_name_is_neutralised(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    _run(settings, clock, run_id="c1")
    gold = settings.gold_dir / "contacts"
    clean = _read_workbook(gold / "contacts_catalog.xlsx")["Clean_Data"]
    names = set(clean["company_name"].to_list())
    malicious = '=HYPERLINK("http://evil.example","Nimbus")'
    assert f"'{malicious}" in names
    assert malicious not in names
    with zipfile.ZipFile(gold / "contacts_catalog.xlsx") as archive:
        sheet_xml = b"".join(
            archive.read(n) for n in archive.namelist() if n.startswith("xl/worksheets/")
        )
    assert b"<f>" not in sheet_xml
    csv_text = (gold / "contacts_catalog.csv").read_text(encoding="utf-8-sig")
    assert "'=HYPERLINK" in csv_text
    assert "\n=HYPERLINK" not in csv_text and ",=HYPERLINK" not in csv_text


def test_second_run_is_idempotent(make_settings: Callable[..., Settings], clock: Any) -> None:
    settings = make_settings()
    _run(settings, clock, run_id="c1")
    clock.advance(days=1)
    second = _run(settings, clock, run_id="c2")
    assert second.status == "success"
    assert (second.rows_new, second.rows_updated, second.rows_unchanged) == (0, 0, 8)
    assert second.rows_delisted == 0
    with pytest.raises(ValueError, match="already exists"):
        _run(settings, clock, run_id="c2")


def test_gate_abort_keeps_gold_byte_identical(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    _run(settings, clock, run_id="c1")
    gold = settings.gold_dir / "contacts"
    before = {p.name: p.read_bytes() for p in gold.iterdir()}

    clock.advance(days=1)
    aborted = _run(settings, clock, run_id="c2", fetcher=FixtureFetcher({}, now_fn=clock))
    assert aborted.status == "aborted_gate"
    assert aborted.companies_failed == 4
    assert "Quality gate failed" in aborted.gate_reason
    assert {p.name: p.read_bytes() for p in gold.iterdir()} == before
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        assert len(store.fetch_contacts()) == 8
        assert all(c["miss_count"] == 0 for c in store.fetch_contacts())
        run = store.fetch_run("c2")
        assert run is not None and run["status"] == "aborted_gate"


def test_dry_run_writes_no_silver_or_gold(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    summary = _run(settings, clock, run_id="dry", dry_run=True)
    assert summary.status == "dry_run"
    assert summary.contacts_clean == 8
    assert not (settings.gold_dir / "contacts").exists()
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        assert store.fetch_contacts(active_only=False) == []
        assert store.fetch_quarantine() == []


def test_limit_restricts_companies(make_settings: Callable[..., Settings], clock: Any) -> None:
    settings = make_settings()
    summary = _run(settings, clock, run_id="lim", limit=1)
    assert summary.status == "success"
    assert summary.companies_total == 1
    assert summary.urls_fetched == 3
    assert summary.contacts_clean == 3
    assert summary.rows_beyond_limit == 3
    assert summary.input_rows_skipped == 3
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        reasons = [q["error_reason"] for q in store.fetch_quarantine("lim")]
    assert "catalog_skipped: limited" not in reasons
    assert len(reasons) == 3
    frames = _read_workbook(settings.gold_dir / "contacts" / "contacts_catalog.xlsx")
    assert _kpis(frames)["rows_beyond_limit"] == "3"


def test_discover_contact_links_ranks_caps_and_stays_on_site() -> None:
    html = (
        "<html><body>"
        '<a href="/about">About</a>'
        '<a href="/contact#form">Contact</a>'
        '<a href="https://www.acmesoft.test/get-in-touch?utm_source=x">Talk</a>'
        '<a href="/support">Help</a>'
        '<a href="/team">Team</a>'
        '<a href="/about/team">About our team</a>'
        '<a href="/company/leadership">Company leadership</a>'
        '<a href="/contact/priya">View profile</a>'
        '<a href="https://other.example.org/contact">Elsewhere</a>'
        '<a href="mailto:info@acmesoft.test">Mail</a>'
        '<a href="/files/contact.pdf">Contact PDF</a>'
        "</body></html>"
    )
    found = discover_contact_links(html, "https://acmesoft.test/", {"acmesoft.test"}, max_links=3)
    assert found.urls == (
        "https://acmesoft.test/contact",
        "https://www.acmesoft.test/get-in-touch",
        "https://acmesoft.test/about",
    )
    assert found.capped is True
    uncapped = discover_contact_links(
        html, "https://acmesoft.test/", {"acmesoft.test"}, max_links=5
    )
    assert len(uncapped.urls) == 4 and uncapped.capped is False


class _RedirectingFetcher:
    """Serves fixtures, but the brewcafe homepage 'redirects' to a social host."""

    def __init__(self, clock: Any) -> None:
        self._inner = FixtureFetcher(load_fixture_manifest(FIXTURES), now_fn=clock)

    def fetch(self, url: str) -> FetchResult:
        result = self._inner.fetch(url)
        if url == "https://brewcafe.test/":
            return FetchResult(
                url="https://www.facebook.com/brewcafe",
                status_code=200,
                fetched_at_utc=result.fetched_at_utc,
                body=result.body,
                content_type=result.content_type,
            )
        return result

    def close(self) -> None:
        return None


def test_redirect_to_social_host_is_rejected(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    summary = _run(settings, clock, run_id="redir", fetcher=_RedirectingFetcher(clock))
    assert summary.status == "success"
    assert summary.companies_failed == 2
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        assert "brewcafe.test" not in {c["company_domain"] for c in store.fetch_contacts()}
        errors = {d["url"]: d["error_message"] for d in store.fetch_dead_letters()}
        assert errors["https://brewcafe.test/"].startswith("redirected_to_directory_or_social")
    bronze = next((settings.bronze_dir / "contacts").glob("dt=*/raw.jsonl.gz"))
    assert all("facebook.com" not in r["final_url"] for r in read_records(bronze))


def test_offline_run_with_duckdb_backend(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings(contacts_backend="duckdb")
    summary = _run(settings, clock, run_id="d1")
    assert summary.status == "success"
    assert (summary.rows_new, summary.rows_updated, summary.rows_unchanged) == (8, 0, 0)
    duck_path = settings.duckdb_dir / "contacts.duckdb"
    assert duck_path.is_file()
    assert not (settings.sqlite_dir / "contacts.db").exists()
    gold = settings.gold_dir / "contacts"
    assert sorted(p.name for p in gold.iterdir()) == [
        "contacts_catalog.csv",
        "contacts_catalog.xlsx",
    ]
    with DuckDBContactStore(duck_path) as store:
        contacts = store.fetch_contacts()
        assert len(contacts) == 8
        labels = {c["domain"]: c["it_label"] for c in store.fetch_companies()}
        assert labels == {
            "acmesoft.test": "IT_RELEVANT",
            "brewcafe.test": "NON_IT",
            "nimbuslabs.test": "IT_RELEVANT",
        }
        run = store.fetch_run("d1")
        assert run is not None and run["status"] == "success"
        dead = store.fetch_dead_letters()
        assert [(d["url"], d["http_status"]) for d in dead] == [("https://deadsite.test/", 404)]

    clock.advance(days=1)
    second = _run(settings, clock, run_id="d2")
    assert second.status == "success"
    assert (second.rows_new, second.rows_updated, second.rows_unchanged) == (0, 0, 8)
    assert second.rows_delisted == 0
    assert not (settings.sqlite_dir / "contacts.db").exists()
    with DuckDBContactStore(duck_path) as store:
        active = store.fetch_contacts()
        assert len(active) == 8
        assert all(c["miss_count"] == 0 for c in active)
        assert all(c["change_status"] == "UNCHANGED" for c in active)
        run = store.fetch_run("d2")
        assert run is not None and run["status"] == "success"


def test_duckdb_option_overrides_sqlite_default(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    assert settings.contacts_backend == "sqlite"
    summary = _run(settings, clock, run_id="dopt", backend="duckdb")
    assert summary.status == "success"
    duck_path = settings.duckdb_dir / "contacts.duckdb"
    assert duck_path.is_file()
    assert not (settings.sqlite_dir / "contacts.db").exists()
    with DuckDBContactStore(duck_path) as store:
        assert len(store.fetch_contacts()) == 8


def test_invalid_backend_raises_before_opening_store(
    make_settings: Callable[..., Settings], clock: Any
) -> None:
    settings = make_settings()
    with pytest.raises(ValueError, match="sqlite, duckdb"):
        _run(settings, clock, run_id="bad", backend="nope")
    assert not (settings.sqlite_dir / "contacts.db").exists()
    assert not (settings.duckdb_dir / "contacts.duckdb").exists()


@pytest.fixture
def _cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    for key in (
        "SQLITE_DIR",
        "DUCKDB_DIR",
        "CONTACTS_BACKEND",
        "BRONZE_DIR",
        "GOLD_DIR",
        "TEMPLATES_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    data_dir = tmp_path / "data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("CONFIG_PATH", str(REPO_ROOT / "config" / "targets.yaml"))
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    monkeypatch.setenv("MIN_DELAY_S", "0")
    monkeypatch.chdir(REPO_ROOT)
    return data_dir


def test_cli_contacts_offline(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app,
        [
            "contacts",
            "--catalog",
            str(CATALOG),
            "--offline-fixtures",
            str(FIXTURES),
            "--formats",
            "xlsx,csv",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "-> success" in result.output
    assert "personal_emails_dropped=4" in result.output
    assert (_cli_env / "gold" / "contacts" / "contacts_catalog.xlsx").is_file()


def test_cli_contacts_duckdb_backend(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app,
        [
            "contacts",
            "--catalog",
            str(CATALOG),
            "--offline-fixtures",
            str(FIXTURES),
            "--formats",
            "xlsx,csv",
            "--backend",
            "duckdb",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "-> success" in result.output
    duck_path = _cli_env / "duckdb" / "contacts.duckdb"
    assert duck_path.is_file()
    assert not (_cli_env / "silver" / "contacts.db").exists()
    assert (_cli_env / "gold" / "contacts" / "contacts_catalog.xlsx").is_file()
    with DuckDBContactStore(duck_path) as store:
        assert len(store.fetch_contacts()) == 8


def test_cli_contacts_invalid_backend_exits_nonzero(_cli_env: Path) -> None:
    result = CliRunner().invoke(
        app,
        ["contacts", "--catalog", str(CATALOG), "--backend", "nope"],
    )
    assert result.exit_code == 1
    assert "Unsupported contacts storage backend 'nope'" in result.output
    assert "sqlite, duckdb" in result.output
    assert not (_cli_env / "duckdb" / "contacts.duckdb").exists()
    assert not (_cli_env / "silver" / "contacts.db").exists()


def test_cli_contacts_failures_exit_nonzero(_cli_env: Path, tmp_path: Path) -> None:
    missing = CliRunner().invoke(app, ["contacts", "--catalog", str(tmp_path / "nope.csv")])
    assert missing.exit_code == 1
    assert "Input CSV not found" in missing.output

    empty_fixtures = tmp_path / "empty-fixtures"
    empty_fixtures.mkdir()
    (empty_fixtures / "manifest.json").write_text("{}", encoding="utf-8")
    aborted = CliRunner().invoke(
        app,
        ["contacts", "--catalog", str(CATALOG), "--offline-fixtures", str(empty_fixtures)],
    )
    assert aborted.exit_code == 1
    assert "aborted_gate" in aborted.output

    bad_format = CliRunner().invoke(
        app, ["contacts", "--catalog", str(CATALOG), "--formats", "xls"]
    )
    assert bad_format.exit_code == 1
