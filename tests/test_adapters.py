"""Adapter tests against real saved fixtures plus edge-case HTML/JSON/JSON-LD."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from scrape_excel_pipeline.core.validator import ingest_and_quarantine
from scrape_excel_pipeline.templates_engine import load_adapter, load_template

FIXTURES = Path(__file__).resolve().parent / "fixtures"
FETCHED = datetime(2026, 12, 18, 9, 30, 45, tzinfo=UTC)
BOOKS_PAGE_1 = "https://books.toscrape.com/catalogue/page-1.html"
BOOKS_PAGE_2 = "https://books.toscrape.com/catalogue/page-2.html"
JOBS_URL = "https://jobs.example.test/openings"
LEADS_PAGE_1 = "https://leads.example.test/api/companies?page=1"
LEADS_PAGE_2 = "https://leads.example.test/api/companies?page=2"


def _adapter(project_root: Path, template_name: str, source_name: str) -> Any:
    template = load_template(project_root / "templates", template_name)
    return load_adapter(template.source(source_name).adapter_path(template.dir))


# ------------------------------------------------------------------ ecommerce


def test_books_adapter_fixture_pages(project_root: Path) -> None:
    parse = _adapter(project_root, "ecommerce", "books")
    page1 = (FIXTURES / "books" / "page-1.html").read_text(encoding="utf-8")
    page2 = (FIXTURES / "books" / "page-2.html").read_text(encoding="utf-8")

    outcome1 = parse(page1, BOOKS_PAGE_1, FETCHED)
    assert len(outcome1.records) == 20
    assert outcome1.next_urls == [BOOKS_PAGE_2]
    first = outcome1.records[0]
    assert first["title_raw"] == "A Light in the Attic"
    assert first["sku_raw"] == "a-light-in-the-attic_1000"
    assert first["source_url"] == (
        "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html"
    )
    assert "\u00a351.77" in str(first["price_raw"])
    assert first["posted_raw"] is None
    assert first["extra"]["category"] == "books"
    assert first["extra"]["availability"] == "In stock"
    assert first["extra"]["rating"] == "Three"
    assert first["extra"]["listing_url"] == BOOKS_PAGE_1
    assert first["canonical_id"] and len(first["canonical_id"]) == 16

    outcome2 = parse(page2, BOOKS_PAGE_2, FETCHED)
    assert len(outcome2.records) == 20
    assert outcome2.next_urls == []
    assert outcome2.records[-1]["title_raw"] == "You can't bury them all: Poems"


def test_books_records_pass_ecommerce_model_and_quarantine(project_root: Path) -> None:
    template = load_template(project_root / "templates", "ecommerce")
    parse = load_adapter(template.source("books").adapter_path(template.dir))
    page1 = (FIXTURES / "books" / "page-1.html").read_text(encoding="utf-8")
    page2 = (FIXTURES / "books" / "page-2.html").read_text(encoding="utf-8")
    raw: list[dict[str, Any]] = []
    for body, url in ((page1, BOOKS_PAGE_1), (page2, BOOKS_PAGE_2)):
        for record in parse(body, url, FETCHED).records:
            record = dict(record)
            record["fetched_at_utc"] = FETCHED
            record["adapter_name"] = "books"
            raw.append(record)

    clean_df, quarantine_df = ingest_and_quarantine(
        raw,
        record_model=template.record_model,
        default_currency=template.currency,
        date_order=template.date_order,
    )
    assert clean_df.height == 40
    assert quarantine_df.height == 0
    assert set(clean_df["price_currency"].to_list()) == {"GBP"}
    assert clean_df["price_amount"].to_list()[0] == pytest.approx(51.77)
    assert clean_df["adapter_name"].to_list()[0] == "books"
    assert clean_df["rating"].to_list()[0] == "Three"
    assert clean_df["availability"].to_list()[0] == "In stock"


def test_books_relative_dates_fixture_posted_raw() -> None:
    """A product card carrying an explicit posted-date element feeds raw dates."""
    from collections.abc import Callable

    # Reuse the repo adapter against synthetic markup.
    repo = Path(__file__).resolve().parents[1]
    template = load_template(repo / "templates", "ecommerce")
    parse: Callable[..., Any] = load_adapter(template.source("books").adapter_path(template.dir))
    html = """
    <html><body>
      <article class="product_pod">
        <h3><a href="catalogue/widget_42/index.html" title="Widget">Widget</a></h3>
        <p class="price_color">\u00a312.50</p>
        <p class="instock availability">In stock</p>
        <p class="star-rating Five"></p>
        <p class="posted-date">2 days ago</p>
      </article>
      <li class="next"><a href="page-2.html">next</a></li>
      <li class="next"><a href="page-2.html">duplicate</a></li>
    </body></html>
    """
    outcome = parse(html, BOOKS_PAGE_1, FETCHED)
    assert len(outcome.records) == 1
    record = outcome.records[0]
    assert record["title_raw"] == "Widget"
    assert record["sku_raw"] == "widget_42"
    assert record["price_raw"] == "\u00a312.50"
    assert record["posted_raw"] == "2 days ago"
    assert record["extra"]["rating"] == "Five"
    assert outcome.next_urls == [BOOKS_PAGE_2]


def test_books_missing_price_emits_record_that_validator_quarantines(
    project_root: Path,
) -> None:
    template = load_template(project_root / "templates", "ecommerce")
    parse = load_adapter(template.source("books").adapter_path(template.dir))
    html = """
    <article class="product_pod">
      <h3><a href="catalogue/no-price_7/index.html" title="No Price">No Price</a></h3>
      <p class="price_color">Price on request</p>
    </article>
    <article class="product_pod">
      <h3><a href="catalogue/valid_8/index.html" title="Valid">Valid</a></h3>
      <p class="price_color">\u00a39.99</p>
    </article>
    """
    outcome = parse(html, BOOKS_PAGE_1, FETCHED)
    assert len(outcome.records) == 2
    assert outcome.records[0]["price_raw"] == "Price on request"
    raw = []
    for record in outcome.records:
        enriched = dict(record)
        enriched["fetched_at_utc"] = FETCHED
        raw.append(enriched)
    clean_df, quarantine_df = ingest_and_quarantine(
        raw, record_model=template.record_model, default_currency="GBP"
    )
    assert clean_df.height == 1
    assert clean_df["title"].to_list() == ["Valid"]
    assert quarantine_df.height == 1
    reason = quarantine_df.to_dicts()[0]["error_reason"]
    assert "price_amount" in reason or "price_currency" in reason


def test_books_adapter_edge_cases(project_root: Path) -> None:
    parse = _adapter(project_root, "ecommerce", "books")
    assert parse("", BOOKS_PAGE_1, FETCHED).records == []
    assert parse("   ", BOOKS_PAGE_1, FETCHED).next_urls == []
    html = """
    <article class="product_pod"><h3><a href="/x">No title attr</a></h3>
      <p class="price_color">\u00a31.00</p></article>
    <article class="product_pod"><h3>No link</h3><p class="price_color">\u00a32.00</p></article>
    <li class="next"><a href="https://evil.test/elsewhere">next</a></li>
    """
    outcome = parse(html, BOOKS_PAGE_1, FETCHED)
    assert len(outcome.records) == 1
    assert outcome.records[0]["title_raw"] == "No title attr"
    assert outcome.records[0]["source_url"] == "https://books.toscrape.com/x"
    # A next-page link pointing off the listing site is not offered to the frontier.
    assert outcome.next_urls == ["https://evil.test/elsewhere"]


# ----------------------------------------------------------------------- jobs


def _jobs_records(project_root: Path) -> tuple[Any, list[dict[str, Any]]]:
    template = load_template(project_root / "templates", "jobs")
    parse = load_adapter(template.source("jsonld_jobs").adapter_path(template.dir))
    html = (FIXTURES / "jobs" / "openings.html").read_text(encoding="utf-8")
    outcome = parse(html, JOBS_URL, FETCHED)
    assert outcome.next_urls == []
    return template, outcome.records


def test_jsonld_jobs_fixture_records(project_root: Path) -> None:
    _template, records = _jobs_records(project_root)
    assert len(records) == 6
    by_sku = {record["sku_raw"]: record for record in records}
    assert set(by_sku) == {
        "JOB-1001",
        "JOB-1002",
        "JOB-1003",
        "JOB-1004",
        "JOB-BAD-1",
        "JOB-BAD-2",
    }

    job1 = by_sku["JOB-1001"]
    assert job1["title_raw"] == "Python Developer"
    assert job1["price_raw"] is None
    assert job1["source_url"] == "https://jobs.example.test/jobs/python-developer-1001"
    assert job1["posted_raw"] == "2026-12-10"
    assert job1["extra"]["company"] == "Acme Analytics"
    assert job1["extra"]["location"] == "Bengaluru, Karnataka, IN"
    assert job1["extra"]["employment_type"] == "FULL_TIME"
    assert job1["extra"]["salary_min"] == 90000
    assert job1["extra"]["salary_max"] == 120000
    assert job1["extra"]["salary_currency"] == "USD"
    assert job1["extra"]["salary_unit"] == "YEAR"
    assert job1["extra"]["valid_through"] == "2027-01-15"
    assert job1["extra"]["description"] == ("Build Python data pipelines and scraping services.")
    assert job1["extra"]["listing_url"] == JOBS_URL

    job2 = by_sku["JOB-1002"]
    assert job2["price_raw"] == "USD 70000"
    assert job2["extra"]["salary_min"] == 70000
    assert job2["extra"]["salary_max"] == 70000

    job3 = by_sku["JOB-1003"]
    assert job3["extra"]["employment_type"] == "FULL_TIME, CONTRACTOR"
    assert job3["price_raw"] is None
    assert job3["extra"]["salary_min"] is None
    assert job3["extra"]["company"] == "Beta Systems"

    job4 = by_sku["JOB-1004"]
    assert job4["title_raw"].startswith('=HYPERLINK("http://evil.example"')
    assert job4["extra"]["company"] == "DDE Corp"

    assert by_sku["JOB-BAD-1"]["extra"]["company"] == ""
    assert by_sku["JOB-BAD-2"]["extra"]["salary_min"] == 150000
    assert by_sku["JOB-BAD-2"]["extra"]["salary_max"] == 90000


def test_jsonld_jobs_fixture_clean_and_quarantine(project_root: Path) -> None:
    template, records = _jobs_records(project_root)
    raw = []
    for record in records:
        enriched = dict(record)
        enriched["fetched_at_utc"] = FETCHED
        enriched["adapter_name"] = "jsonld_jobs"
        raw.append(enriched)
    clean_df, quarantine_df = ingest_and_quarantine(
        raw,
        record_model=template.record_model,
        default_currency=template.currency,
        date_order=template.date_order,
    )
    assert clean_df.height == 4
    assert quarantine_df.height == 2
    reasons = {row["error_reason"] for row in quarantine_df.to_dicts()}
    assert any("company" in reason for reason in reasons)
    assert any("salary_max" in reason for reason in reasons)

    clean = {row["sku"]: row for row in clean_df.to_dicts()}
    assert set(clean) == {"JOB-1001", "JOB-1002", "JOB-1003", "JOB-1004"}
    assert clean["JOB-1001"]["company"] == "Acme Analytics"
    assert clean["JOB-1001"]["price_amount"] is None
    assert clean["JOB-1001"]["price_currency"] is None
    assert clean["JOB-1002"]["price_amount"] == pytest.approx(70000.0)
    assert clean["JOB-1002"]["price_currency"] == "USD"
    assert clean["JOB-1003"]["posted_at_utc"] == datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    assert clean["JOB-1004"]["company"] == "DDE Corp"


def test_jsonld_jobs_adapter_edge_cases(project_root: Path) -> None:
    parse = _adapter(project_root, "jobs", "jsonld_jobs")
    assert parse("", JOBS_URL, FETCHED).records == []
    assert parse("<html></html>", JOBS_URL, FETCHED).records == []

    html = """
    <html><head>
    <script type="application/ld+json">{not valid json</script>
    <script type="application/ld+json"></script>
    <script type="application/ld+json">
      [
        {"@type": ["JobPosting"], "title": "Ops Lead",
         "hiringOrganization": "Flat Org", "identifier": [{"value": "OPS-1"}],
         "url": "/jobs/ops-1?utm_source=x",
         "jobLocation": [{"address": {"addressLocality": "Delhi"}}, "Remote"],
         "baseSalary": {"currency": "inr", "value": 50000},
         "description": null},
        {"@type": "Organization", "name": "Not a job"},
        {"@type": "JobPosting", "title": "   "}
      ]
    </script>
    <script type="application/ld+json">
      {"@graph": [{"@type": "JobPosting", "title": "Graph Job",
        "hiringOrganization": {"name": " Graph Co "},
        "identifier": {"@id": "G-1"},
        "jobLocation": {"name": "Mumbai"}}]}
    </script>
    </head></html>
    """
    outcome = parse(html, JOBS_URL, FETCHED)
    assert len(outcome.records) == 2
    ops, graph = outcome.records
    assert ops["title_raw"] == "Ops Lead"
    assert ops["source_url"] == "https://jobs.example.test/jobs/ops-1"
    assert ops["price_raw"] == "INR 50000"
    assert ops["extra"]["company"] == "Flat Org"
    assert ops["extra"]["location"] == "Delhi, Remote"
    assert ops["extra"]["salary_currency"] == "INR"
    assert ops["extra"]["employment_type"] is None
    assert ops["extra"]["description"] is None
    assert graph["title_raw"] == "Graph Job"
    assert graph["extra"]["company"] == "Graph Co"
    assert graph["extra"]["location"] == "Mumbai"
    assert graph["sku_raw"] == "G-1"


# ---------------------------------------------------------------------- leads


def test_directory_json_fixture_pages(project_root: Path) -> None:
    template = load_template(project_root / "templates", "b2b_leads")
    parse = load_adapter(template.source("directory").adapter_path(template.dir))
    page1 = (FIXTURES / "leads" / "page-1.json").read_text(encoding="utf-8")
    page2 = (FIXTURES / "leads" / "page-2.json").read_text(encoding="utf-8")

    outcome1 = parse(page1, LEADS_PAGE_1, FETCHED)
    assert len(outcome1.records) == 3
    assert outcome1.next_urls == [LEADS_PAGE_2]
    first = outcome1.records[0]
    assert first["title_raw"] == "Nova SaaS Studio"
    assert first["sku_raw"] == "C-1001"
    assert first["source_url"] == "https://leads.example.test/companies/c-1001"
    assert first.get("price_raw") is None
    assert first["extra"]["company_domain"] == "novasaas.example"
    assert first["extra"]["website"] == "https://novasaas.example/"
    assert first["extra"]["phone"] == "+91 98765 43210"
    assert first["extra"]["phone_e164"] == "+919876543210"
    assert first["extra"]["city"] == "Bengaluru"
    assert first["extra"]["country"] == "India"
    assert first["extra"]["category"] == "saas agency"
    assert first["extra"]["employee_count"] == 45
    assert first["extra"]["listing_url"] == LEADS_PAGE_1
    assert outcome1.records[2]["extra"]["phone_e164"] is None

    outcome2 = parse(page2, LEADS_PAGE_2, FETCHED)
    assert len(outcome2.records) == 3
    assert outcome2.next_urls == []
    assert outcome2.records[2]["title_raw"] == "Sahyadri Cloud Labs"


def test_directory_json_records_validate_clean(project_root: Path) -> None:
    template = load_template(project_root / "templates", "b2b_leads")
    parse = load_adapter(template.source("directory").adapter_path(template.dir))
    raw = []
    for page, url in ((1, LEADS_PAGE_1), (2, LEADS_PAGE_2)):
        body = (FIXTURES / "leads" / f"page-{page}.json").read_text(encoding="utf-8")
        for record in parse(body, url, FETCHED).records:
            enriched = dict(record)
            enriched["fetched_at_utc"] = FETCHED
            raw.append(enriched)
    clean_df, quarantine_df = ingest_and_quarantine(raw, record_model=template.record_model)
    assert clean_df.height == 6
    assert quarantine_df.height == 0
    assert set(clean_df["phone_e164"].to_list()) >= {"+919876543210", "+919825012345"}


def test_directory_json_adapter_edge_cases(project_root: Path) -> None:
    parse = _adapter(project_root, "b2b_leads", "directory")
    assert parse("", LEADS_PAGE_1, FETCHED).records == []
    assert parse("{bad", LEADS_PAGE_1, FETCHED).records == []
    assert parse("[]", LEADS_PAGE_1, FETCHED).records == []
    assert parse('{"companies": {}}', LEADS_PAGE_1, FETCHED).records == []

    payload = {
        "companies": [
            {"name": "No Id Co", "url": "javascript:alert(1)"},
            "not-a-dict",
            {"id": "X-1"},
            {
                "company_name": "Alt Fields Ltd",
                "company_id": "ALT-1",
                "website": "/site",
                "updated_at": "2026-12-01",
                "employee_count": 10,
                "industry": "manufacturing",
            },
        ],
        "next": "/api/companies?page=9&utm_source=x",
    }
    outcome = parse(json.dumps(payload), LEADS_PAGE_1, FETCHED)
    assert len(outcome.records) == 2
    no_id, alt = outcome.records
    assert no_id["title_raw"] == "No Id Co"
    assert no_id["sku_raw"] is None
    assert no_id["source_url"] == LEADS_PAGE_1
    assert alt["sku_raw"] == "ALT-1"
    assert alt["source_url"] == LEADS_PAGE_1
    assert alt["posted_raw"] == "2026-12-01"
    assert alt["extra"]["website"] == "https://leads.example.test/site"
    assert alt["extra"]["category"] == "manufacturing"
    assert alt["extra"]["phone_e164"] is None
    assert outcome.next_urls == ["https://leads.example.test/api/companies?page=9"]
