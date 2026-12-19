"""Offline end-to-end runner tests: fixtures, idempotency, gate, delist, recovery."""

from __future__ import annotations

import json
import shutil
from decimal import Decimal
from pathlib import Path
from typing import Any

import fastexcel
import polars as pl
import pytest

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.core.runner import PipelineRunner, RunOptions
from scrape_excel_pipeline.storage.bronze import read_records
from scrape_excel_pipeline.storage.state_db import StateDB

FIXTURES = Path(__file__).resolve().parent / "fixtures"
BOOKS_PAGE_1 = "https://books.toscrape.com/catalogue/page-1.html"
BOOKS_PAGE_2 = "https://books.toscrape.com/catalogue/page-2.html"
XLSX_TABS = ["Clean_Data", "Change_Log", "Summary_KPIs", "Quality_Report", "Quarantine_Log"]

_TITLE_WORDS = [
    "Alpha",
    "Bravo",
    "Charlie",
    "Delta",
    "Echo",
    "Foxtrot",
    "Golf",
    "Hotel",
    "India",
    "Juliet",
    "Kilo",
    "Lima",
    "Mike",
    "November",
    "Oscar",
    "Papa",
    "Quebec",
    "Romeo",
    "Sierra",
    "Tango",
    "Uniform",
    "Victor",
    "Whiskey",
    "Xray",
    "Yankee",
    "Zulu",
    "Amber",
    "Birch",
    "Cedar",
    "Dune",
    "Ember",
    "Frost",
]


def _books_page(count: int) -> str:
    """Synthetic books listing with ``count`` unique-prefix product cards."""
    cards = []
    for idx in range(count):
        word = _TITLE_WORDS[idx]
        title = f"{word} Widget"
        cards.append(
            '<article class="product_pod">'
            f'<h3><a href="catalogue/{word.lower()}-{idx}/index.html" title="{title}">'
            f"{title}</a></h3>"
            f'<p class="price_color">\u00a3{10 + idx}.00</p>'
            '<p class="instock availability">In stock</p>'
            '<p class="star-rating Three"></p>'
            "</article>"
        )
    return "<html><body>" + "\n".join(cards) + "</body></html>"


def _copy_fixture_dir(name: str, tmp_path: Path) -> Path:
    dst = tmp_path / f"{name}-fixtures"
    shutil.copytree(FIXTURES / name, dst)
    return dst


def _read_workbook(path: Path) -> dict[str, pl.DataFrame]:
    reader = fastexcel.read_excel(str(path))
    frames: dict[str, pl.DataFrame] = {}
    for name in reader.sheet_names:
        sheet = reader.load_sheet(name)
        frames[name] = sheet.to_polars()
    return frames


def _run(
    settings: Settings,
    clock: Any,
    *,
    template: str,
    offline_dir: Path,
    run_id: str,
    **kwargs: Any,
) -> Any:
    options = RunOptions(
        template=template,
        offline_dir=offline_dir,
        run_id=run_id,
        **kwargs,
    )
    return PipelineRunner(settings, now_fn=clock).run(options)


def test_ecommerce_full_run_builds_db_bronze_and_gold(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-1",
    )
    assert summary.status == "success"
    assert summary.run_id == "run-1"
    assert summary.urls_fetched == 2
    assert summary.urls_failed == 0
    assert summary.rows_clean == 40
    assert summary.rows_new == 40
    assert summary.rows_updated == 0
    assert summary.rows_unchanged == 0
    assert summary.rows_quarantined == 0
    assert summary.rows_delisted == 0
    assert summary.baseline_median is None
    assert [path.name for path in summary.outputs] == [
        "ecommerce_catalog.xlsx",
        "ecommerce_catalog.csv",
    ]
    assert all(path.parent == settings.gold_dir / "ecommerce" for path in summary.outputs)

    db_path = settings.sqlite_dir / "ecommerce.db"
    with StateDB(db_path) as db:
        run = db.conn.execute("SELECT * FROM runs WHERE run_id='run-1'").fetchone()
        assert run["status"] == "success"
        assert run["template_name"] == "ecommerce"
        assert run["rows_clean"] == 40
        assert run["gate_reason"].startswith("Quality gate passed")
        assert db.conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        items = db.fetch_clean_items(active_only=False)
        assert len(items) == 40
        assert {item["change_status"] for item in items} == {"NEW"}
        queue = db.conn.execute(
            "SELECT url, status, attempts, run_id FROM url_queue ORDER BY url"
        ).fetchall()
        assert [(row["url"], row["status"], row["attempts"], row["run_id"]) for row in queue] == [
            (BOOKS_PAGE_1, "done", 1, "run-1"),
            (BOOKS_PAGE_2, "done", 1, "run-1"),
        ]

    bronze_path = settings.bronze_dir / "ecommerce" / "dt=2026-12-18" / "raw.jsonl.gz"
    assert bronze_path.is_file()
    bronze_records = list(read_records(bronze_path))
    assert len(bronze_records) == 2
    assert {record["url"] for record in bronze_records} == {BOOKS_PAGE_1, BOOKS_PAGE_2}
    assert all(record["run_id"] == "run-1" for record in bronze_records)
    assert all(record["status_code"] == 200 for record in bronze_records)
    assert any("A Light in the Attic" in record["body"] for record in bronze_records)

    xlsx = settings.gold_dir / "ecommerce" / "ecommerce_catalog.xlsx"
    book = _read_workbook(xlsx)
    assert list(book) == XLSX_TABS
    clean = book["Clean_Data"]
    assert clean.height == 40
    assert {
        "canonical_id",
        "source_url",
        "title",
        "price_amount",
        "price_currency",
        "category",
        "availability",
        "rating",
        "listing_url",
        "change_status",
        "is_active",
    } <= set(clean.columns)
    assert clean["price_currency"].unique().to_list() == ["GBP"]
    assert set(clean["change_status"].to_list()) == {"NEW"}
    kpis = {row["kpi"]: row["value"] for row in book["Summary_KPIs"].to_dicts()}
    assert kpis["run_id"] == "run-1"
    assert kpis["template"] == "ecommerce"
    assert kpis["gate_status"] == "passed"
    assert kpis["urls_fetched"] == "2"
    assert kpis["rows_clean"] == "40"
    assert kpis["rows_new"] == "40"
    assert kpis["baseline_median"] == "none"
    change = book["Change_Log"]
    assert change.height == 40
    assert set(change["change_type"].to_list()) == {"NEW"}
    assert change["title"].to_list().count("A Light in the Attic") == 1
    assert book["Quarantine_Log"].height == 0
    assert "error_reason" in book["Quarantine_Log"].columns
    assert "fill_rate" in book["Quality_Report"]["metric"].to_list()
    csv_bytes = (settings.gold_dir / "ecommerce" / "ecommerce_catalog.csv").read_bytes()
    assert csv_bytes.startswith(b"\xef\xbb\xbf")


def test_second_run_same_fixtures_is_idempotent(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    first = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-1",
    )
    assert first.status == "success"
    clock.advance(minutes=10)
    second = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-2",
    )
    assert second.status == "success"
    assert second.rows_clean == 40
    assert second.rows_new == 0
    assert second.rows_updated == 0
    assert second.rows_unchanged == 40
    assert second.rows_delisted == 0
    assert second.baseline_median == 40.0
    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        assert db.fetch_change_history(run_id="run-2") == []
        items = db.fetch_clean_items(active_only=False)
        assert len(items) == 40
        assert {item["change_status"] for item in items} == {"UNCHANGED"}
        assert {item["miss_count"] for item in items} == {0}
        assert {item["last_seen_at_utc"] for item in items} == {clock.now}

    book = _read_workbook(settings.gold_dir / "ecommerce" / "ecommerce_catalog.xlsx")
    kpis = {row["kpi"]: row["value"] for row in book["Summary_KPIs"].to_dicts()}
    assert kpis["rows_unchanged"] == "40"
    assert kpis["rows_new"] == "0"
    assert kpis["baseline_median"] == "40"
    assert book["Change_Log"].height == 0

    with pytest.raises(ValueError, match="already exists"):
        _run(
            settings,
            clock,
            template="ecommerce",
            offline_dir=FIXTURES / "books",
            run_id="run-1",
        )


def test_changed_price_updates_row_and_writes_change_log(
    make_settings: Any, clock: Any, tmp_path: Path
) -> None:
    settings: Settings = make_settings()
    fixtures = _copy_fixture_dir("books", tmp_path)
    first = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=fixtures,
        run_id="run-1",
    )
    assert first.status == "success"

    page1 = fixtures / "page-1.html"
    original = page1.read_text(encoding="utf-8")
    assert original.count("\u00a351.77") == 1
    page1.write_text(original.replace("\u00a351.77", "\u00a399.99"), encoding="utf-8")

    clock.advance(minutes=15)
    second = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=fixtures,
        run_id="run-2",
    )
    assert second.status == "success"
    assert second.rows_clean == 40
    assert second.rows_new == 0
    assert second.rows_updated == 1
    assert second.rows_unchanged == 39
    assert second.rows_delisted == 0

    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        row = db.conn.execute(
            "SELECT * FROM clean_items WHERE title='A Light in the Attic'"
        ).fetchone()
        assert Decimal(row["price_amount"]) == Decimal("99.99")
        assert row["price_raw"] == "\u00a399.99"
        assert row["change_status"] == "UPDATED"
        history = db.fetch_change_history(run_id="run-2")
        by_field = {entry["field_name"]: entry for entry in history}
        assert set(by_field) == {"price_amount", "price_raw"}
        assert by_field["price_amount"]["change_type"] == "UPDATED"
        assert by_field["price_amount"]["old_value"] == "51.77"
        assert by_field["price_amount"]["new_value"] == "99.99"
        assert by_field["price_raw"]["old_value"] == "\u00a351.77"
        assert by_field["price_raw"]["new_value"] == "\u00a399.99"
        assert {entry["title"] for entry in history} == {"A Light in the Attic"}

    book = _read_workbook(settings.gold_dir / "ecommerce" / "ecommerce_catalog.xlsx")
    change = book["Change_Log"]
    assert change.height == len(history)
    assert set(change["change_type"].to_list()) == {"UPDATED"}
    assert set(change["field_name"].to_list()) == {"price_amount", "price_raw"}
    clean = book["Clean_Data"]
    updated = clean.filter(pl.col("title") == "A Light in the Attic").to_dicts()[0]
    assert updated["price_amount"] == pytest.approx(99.99)


def test_recall_gate_aborts_run_and_preserves_previous_gold(
    make_settings: Any, clock: Any, tmp_path: Path
) -> None:
    settings: Settings = make_settings()
    fixtures = _copy_fixture_dir("books", tmp_path)
    first = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-1",
    )
    assert first.status == "success"
    gold = settings.gold_dir / "ecommerce"
    before = {path.name: path.read_bytes() for path in sorted(gold.iterdir())}
    assert set(before) == {"ecommerce_catalog.xlsx", "ecommerce_catalog.csv"}

    (fixtures / "page-1.html").write_text(_books_page(2), encoding="utf-8")
    clock.advance(hours=1)
    second = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=fixtures,
        run_id="run-2",
    )
    assert second.status == "aborted_gate"
    assert second.outputs == []
    assert second.rows_clean == 2
    assert second.baseline_median == 40.0
    assert "Quality gate failed" in second.gate_reason
    assert "95.0% drop" in second.gate_reason
    assert "7-day median 40" in second.gate_reason

    after = {path.name: path.read_bytes() for path in sorted(gold.iterdir())}
    assert after == before

    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        run = db.conn.execute(
            "SELECT status, rows_clean, rows_quarantined, gate_reason FROM runs "
            "WHERE run_id='run-2'"
        ).fetchone()
        assert run["status"] == "aborted_gate"
        assert run["rows_clean"] == 2
        assert "Quality gate failed" in run["gate_reason"]
        assert len(db.fetch_clean_items(active_only=False)) == 40
        assert db.fetch_change_history(run_id="run-2") == []
        assert len(db.fetch_change_history(run_id="run-1")) == 40


def test_recall_gate_allows_exact_threshold_drop(
    make_settings: Any, clock: Any, tmp_path: Path
) -> None:
    settings: Settings = make_settings()
    fixtures = _copy_fixture_dir("books", tmp_path)
    first = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-1",
    )
    assert first.status == "success"

    (fixtures / "page-1.html").write_text(_books_page(30), encoding="utf-8")
    clock.advance(hours=1)
    second = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=fixtures,
        run_id="run-2",
    )
    assert second.status == "success"
    assert second.rows_clean == 30
    assert second.rows_new == 30
    assert second.rows_delisted == 0
    assert second.gate_reason.startswith("Quality gate passed")
    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        items = db.fetch_clean_items(active_only=False)
        assert len(items) == 70
        assert sum(1 for item in items if item["is_active"] and item["miss_count"] == 1) == 40
        assert sum(1 for item in items if item["is_active"] and item["miss_count"] == 0) == 30


def _lead_company(cid: str, name: str) -> dict[str, Any]:
    slug = name.lower().replace(" ", "-")
    return {
        "id": cid,
        "name": name,
        "domain": f"{slug}.example",
        "website": f"https://{slug}.example",
        "phone": "not available",
        "city": "Pune",
        "country": "India",
        "category": "saas agency",
        "employee_count": 12,
        "description": f"{name} profile",
        "profile_url": f"https://leads.example.test/companies/{cid.lower()}",
    }


def test_delisting_runs_only_for_completed_sources(
    make_settings: Any, clock: Any, tmp_path: Path
) -> None:
    settings: Settings = make_settings()
    fixtures = _copy_fixture_dir("leads", tmp_path)
    page1_path = fixtures / "page-1.json"
    page2_path = fixtures / "page-2.json"
    original_page1 = json.loads(page1_path.read_text(encoding="utf-8"))
    original_page2 = json.loads(page2_path.read_text(encoding="utf-8"))

    # Run 1: complete crawl (page 1 -> page 2) seeds six active leads.
    first = _run(
        settings,
        clock,
        template="b2b_leads",
        offline_dir=FIXTURES / "leads",
        run_id="run-1",
    )
    assert first.status == "success"
    assert first.rows_clean == 6
    assert first.urls_fetched == 2

    # Modified fixtures: page 1 keeps the original three plus C-2001..C-2003;
    # page 2 serves C-2004..C-2006 so C-1004..C-1006 disappear from the feed.
    modified_page1 = dict(original_page1)
    modified_page1["companies"] = [
        *original_page1["companies"],
        _lead_company("C-2001", "Zenith Robotics"),
        _lead_company("C-2002", "Orbit Analytics"),
        _lead_company("C-2003", "Quartz Fintech"),
    ]
    modified_page2 = dict(original_page2)
    modified_page2["companies"] = [
        _lead_company("C-2004", "Mango Retail"),
        _lead_company("C-2005", "Violet Media"),
        _lead_company("C-2006", "Lotus Foods"),
    ]
    page1_path.write_text(json.dumps(modified_page1), encoding="utf-8")
    page2_path.write_text(json.dumps(modified_page2), encoding="utf-8")

    # Run 2: capped at one page. Page 2 is never crawled, so the source is not
    # complete and the missing C-1004..C-1006 must not accrue misses.
    clock.advance(minutes=10)
    capped = _run(
        settings,
        clock,
        template="b2b_leads",
        offline_dir=fixtures,
        max_pages=1,
        run_id="run-2",
    )
    assert capped.status == "success"
    assert capped.urls_fetched == 1
    assert capped.rows_clean == 6
    assert capped.rows_new == 3
    assert capped.rows_unchanged == 3
    assert capped.rows_delisted == 0
    db_path = settings.sqlite_dir / "b2b_leads.db"
    old_skus_sql = "SELECT sku, miss_count, is_active, change_status FROM clean_items WHERE sku IN ('C-1004','C-1005','C-1006') ORDER BY sku"
    with StateDB(db_path) as db:
        rows = db.conn.execute(old_skus_sql).fetchall()
        assert [
            (row["sku"], row["miss_count"], row["is_active"], row["change_status"]) for row in rows
        ] == [
            ("C-1004", 0, 1, "NEW"),
            ("C-1005", 0, 1, "NEW"),
            ("C-1006", 0, 1, "NEW"),
        ]

    # Run 3: uncapped crawl completes both pages (nine clean rows) and marks the
    # old page-2 leads missing once; delist threshold is two.
    clock.advance(minutes=10)
    completed_once = _run(
        settings,
        clock,
        template="b2b_leads",
        offline_dir=fixtures,
        run_id="run-3",
    )
    assert completed_once.status == "success"
    assert completed_once.urls_fetched == 2
    assert completed_once.rows_clean == 9
    assert completed_once.rows_new == 3
    assert completed_once.rows_unchanged == 6
    assert completed_once.rows_delisted == 0
    with StateDB(db_path) as db:
        rows = db.conn.execute(old_skus_sql).fetchall()
        assert {row["sku"]: (row["miss_count"], row["is_active"]) for row in rows} == {
            "C-1004": (1, 1),
            "C-1005": (1, 1),
            "C-1006": (1, 1),
        }

    # Run 4: second consecutive completed miss delists the three old leads.
    clock.advance(minutes=10)
    completed_twice = _run(
        settings,
        clock,
        template="b2b_leads",
        offline_dir=fixtures,
        run_id="run-4",
    )
    assert completed_twice.status == "success"
    assert completed_twice.rows_clean == 9
    assert completed_twice.rows_new == 0
    assert completed_twice.rows_unchanged == 9
    assert completed_twice.rows_delisted == 3
    with StateDB(db_path) as db:
        rows = db.conn.execute(old_skus_sql).fetchall()
        assert [
            (row["sku"], row["miss_count"], row["is_active"], row["change_status"]) for row in rows
        ] == [
            ("C-1004", 2, 0, "DELISTED"),
            ("C-1005", 2, 0, "DELISTED"),
            ("C-1006", 2, 0, "DELISTED"),
        ]
        history = db.fetch_change_history(run_id="run-4")
        assert [
            (entry["change_type"], entry["field_name"], entry["old_value"], entry["new_value"])
            for entry in history
        ] == [("DELISTED", "record", "active", "DELISTED")] * 3

    book = _read_workbook(settings.gold_dir / "b2b_leads" / "b2b_leads_catalog.xlsx")
    clean = book["Clean_Data"]
    assert clean.height == 9
    assert set(clean["sku"].to_list()).isdisjoint({"C-1004", "C-1005", "C-1006"})
    assert {"DELISTED"} == set(book["Change_Log"]["change_type"].to_list())


def test_jobs_template_run_quarantines_bad_rows(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = _run(
        settings,
        clock,
        template="jobs",
        offline_dir=FIXTURES / "jobs",
        run_id="run-1",
    )
    assert summary.status == "success"
    assert summary.urls_fetched == 1
    assert summary.rows_clean == 4
    assert summary.rows_quarantined == 2
    assert summary.rows_new == 4
    with StateDB(settings.sqlite_dir / "jobs.db") as db:
        quarantine = db.fetch_quarantine(run_id="run-1")
        assert len(quarantine) == 2
        reasons = " | ".join(str(entry["error_reason"]) for entry in quarantine)
        assert "company" in reasons
        assert "salary_max" in reasons

    book = _read_workbook(settings.gold_dir / "jobs" / "jobs_catalog.xlsx")
    assert book["Quarantine_Log"].height == 2
    clean = book["Clean_Data"]
    assert clean.height == 4
    assert {
        "company",
        "salary_min",
        "salary_max",
        "salary_currency",
        "location",
        "description",
    } <= set(clean.columns)
    titles = clean["title"].to_list()
    assert any(title.startswith("'=HYPERLINK(") for title in titles)
    kpis = {row["kpi"]: row["value"] for row in book["Summary_KPIs"].to_dicts()}
    assert kpis["rows_quarantined"] == "2"
    csv_text = (settings.gold_dir / "jobs" / "jobs_catalog.csv").read_text(encoding="utf-8-sig")
    assert "'=HYPERLINK(" in csv_text


def test_jobs_keyword_filter_keeps_matching_rows(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = _run(
        settings,
        clock,
        template="jobs",
        offline_dir=FIXTURES / "jobs",
        run_id="run-kw",
        keywords=["python developer"],
    )
    assert summary.status == "success"
    assert summary.rows_clean == 1
    assert summary.rows_quarantined == 0
    with StateDB(settings.sqlite_dir / "jobs.db") as db:
        items = db.fetch_clean_items(active_only=False)
        assert [item["title"] for item in items] == ["Python Developer"]


def test_leads_keyword_filter_spans_pages(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = _run(
        settings,
        clock,
        template="b2b_leads",
        offline_dir=FIXTURES / "leads",
        run_id="run-kw",
        keywords=["saas agency"],
    )
    assert summary.status == "success"
    assert summary.urls_fetched == 2
    assert summary.rows_clean == 2
    with StateDB(settings.sqlite_dir / "b2b_leads.db") as db:
        items = db.fetch_clean_items(active_only=False)
        assert [item["title"] for item in items] == [
            "Nova SaaS Studio",
            "Sahyadri Cloud Labs",
        ]
        assert {item["extra_attributes"]["phone_e164"] for item in items} == {
            "+919876543210",
            "+919765011223",
        }


def test_dry_run_skips_silver_and_gold(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    summary = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-dry",
        dry_run=True,
    )
    assert summary.status == "dry_run"
    assert summary.rows_clean == 40
    assert summary.rows_new == 0
    assert summary.outputs == []
    assert summary.gate_reason.startswith("Dry run:")
    assert not (settings.gold_dir / "ecommerce").exists()
    assert (settings.bronze_dir / "ecommerce" / "dt=2026-12-18" / "raw.jsonl.gz").is_file()
    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        run = db.conn.execute(
            "SELECT status, rows_clean FROM runs WHERE run_id='run-dry'"
        ).fetchone()
        assert (run["status"], run["rows_clean"]) == ("dry_run", 40)
        assert db.fetch_clean_items(active_only=False) == []
        assert db.fetch_change_history() == []
        assert db.get_run_baseline("ecommerce") is None


def test_crashed_processing_row_recovers_on_next_run(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    db_path = settings.sqlite_dir / "ecommerce.db"
    crashed = StateDB(db_path)
    try:
        crashed.create_run("run-crashed", "ecommerce", clock.now)
        assert crashed.enqueue_url(BOOKS_PAGE_1, adapter_name="books", run_id="run-crashed")
        queued = crashed.pop_pending("run-crashed", now_utc=clock.now)
        assert queued is not None
        assert queued.status == "processing"
        assert queued.run_id == "run-crashed"
    finally:
        crashed.close()

    clock.advance(minutes=30)
    summary = _run(
        settings,
        clock,
        template="ecommerce",
        offline_dir=FIXTURES / "books",
        run_id="run-after-crash",
    )
    assert summary.status == "success"
    assert summary.urls_fetched == 2
    assert summary.rows_clean == 40
    assert summary.rows_new == 40
    with StateDB(db_path) as db:
        queue = {
            row["url"]: (row["status"], row["run_id"], row["attempts"])
            for row in db.conn.execute("SELECT url, status, run_id, attempts FROM url_queue")
        }
        assert queue[BOOKS_PAGE_1] == ("done", "run-after-crash", 2)
        assert queue[BOOKS_PAGE_2] == ("done", "run-after-crash", 1)
        statuses = {
            row["run_id"]: row["status"]
            for row in db.conn.execute("SELECT run_id, status FROM runs")
        }
        assert statuses == {"run-crashed": "running", "run-after-crash": "success"}


def test_runner_rejects_bad_formats_and_sources(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings()
    runner = PipelineRunner(settings, now_fn=clock)
    with pytest.raises(ValueError, match="Unsupported or disabled format"):
        runner.run(
            RunOptions(
                template="ecommerce",
                offline_dir=FIXTURES / "books",
                formats=["pdf"],
            )
        )
    with pytest.raises(KeyError, match="nope"):
        runner.run(
            RunOptions(
                template="ecommerce",
                offline_dir=FIXTURES / "books",
                sources=["nope"],
            )
        )
    assert not (settings.sqlite_dir / "ecommerce.db").exists()


# ------------------------------------------------------------------ alerts

ALERT_URL = "https://93.184.215.14/hooks/run-alerts"


class _RecordingSender:
    def __init__(self, error: BaseException | None = None) -> None:
        self.error = error
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, url: str, payload: dict[str, Any]) -> bool:
        self.calls.append((url, payload))
        if self.error is not None:
            raise self.error
        return True


def _empty_books_dir(tmp_path: Path) -> Path:
    fixtures = _copy_fixture_dir("books", tmp_path)
    (fixtures / "page-1.html").write_text("<html><body></body></html>", encoding="utf-8")
    return fixtures


def test_alert_sent_on_aborted_gate(make_settings: Any, clock: Any, tmp_path: Path) -> None:
    settings: Settings = make_settings(alert_webhook_url=ALERT_URL)
    sender = _RecordingSender()
    summary = PipelineRunner(settings, now_fn=clock, alert_sender=sender).run(
        RunOptions(template="ecommerce", offline_dir=_empty_books_dir(tmp_path), run_id="r-gate")
    )
    assert summary.status == "aborted_gate"
    assert len(sender.calls) == 1
    url, payload = sender.calls[0]
    assert url == ALERT_URL
    assert payload["template"] == "ecommerce"
    assert payload["run_id"] == "r-gate"
    assert payload["status"] == "aborted_gate"
    assert payload["reason"] == summary.gate_reason
    assert payload["rows_clean"] == 0
    assert payload["pages_fetched"] == 1
    assert set(payload) == {
        "template",
        "run_id",
        "status",
        "reason",
        "rows_clean",
        "rows_quarantined",
        "pages_fetched",
        "failures",
    }


def test_alert_not_sent_on_success(make_settings: Any, clock: Any) -> None:
    settings: Settings = make_settings(alert_webhook_url=ALERT_URL)
    sender = _RecordingSender()
    summary = PipelineRunner(settings, now_fn=clock, alert_sender=sender).run(
        RunOptions(template="ecommerce", offline_dir=FIXTURES / "books", run_id="r-ok")
    )
    assert summary.status == "success"
    assert sender.calls == []


def test_alert_not_sent_when_webhook_unset(make_settings: Any, clock: Any, tmp_path: Path) -> None:
    settings: Settings = make_settings()
    assert settings.alert_webhook_url is None
    sender = _RecordingSender()
    summary = PipelineRunner(settings, now_fn=clock, alert_sender=sender).run(
        RunOptions(template="ecommerce", offline_dir=_empty_books_dir(tmp_path), run_id="r-none")
    )
    assert summary.status == "aborted_gate"
    assert sender.calls == []


def test_alert_sender_exception_does_not_break_run(
    make_settings: Any, clock: Any, tmp_path: Path
) -> None:
    settings: Settings = make_settings(alert_webhook_url=ALERT_URL)
    sender = _RecordingSender(error=RuntimeError("webhook exploded"))
    summary = PipelineRunner(settings, now_fn=clock, alert_sender=sender).run(
        RunOptions(template="ecommerce", offline_dir=_empty_books_dir(tmp_path), run_id="r-boom")
    )
    assert summary.status == "aborted_gate"
    assert len(sender.calls) == 1
    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        run = db.conn.execute("SELECT status FROM runs WHERE run_id='r-boom'").fetchone()
        assert run["status"] == "aborted_gate"


class _ExplodingFetcher:
    def fetch(self, url: str) -> Any:
        raise RuntimeError(f"unexpected crash for {url}")

    def close(self) -> None:
        return None


def test_alert_sent_on_failed_run_and_original_error_propagates(
    make_settings: Any, clock: Any
) -> None:
    settings: Settings = make_settings(alert_webhook_url=ALERT_URL)
    sender = _RecordingSender(error=RuntimeError("webhook exploded"))
    runner = PipelineRunner(
        settings, now_fn=clock, fetcher=_ExplodingFetcher(), alert_sender=sender
    )
    with pytest.raises(RuntimeError, match="unexpected crash"):
        runner.run(RunOptions(template="ecommerce", run_id="r-failed"))
    assert len(sender.calls) == 1
    payload = sender.calls[0][1]
    assert payload["status"] == "failed"
    assert payload["reason"].startswith("RuntimeError: unexpected crash")
    with StateDB(settings.sqlite_dir / "ecommerce.db") as db:
        run = db.conn.execute("SELECT status FROM runs WHERE run_id='r-failed'").fetchone()
        assert run["status"] == "failed"
