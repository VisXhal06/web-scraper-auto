"""URL frontier tests: allowlist, seeds, sitemap parsing, discovery caps."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from scrape_excel_pipeline.core.frontier import (
    Frontier,
    build_seed_urls,
    host_allowed,
    parse_sitemap_urls,
)
from scrape_excel_pipeline.storage.state_db import StateDB
from scrape_excel_pipeline.templates_engine import SourceConfig, Template
from tests.conftest import FIXED_NOW


def _source(**overrides: Any) -> SourceConfig:
    base: dict[str, Any] = {
        "name": "demo",
        "adapter": "adapters.demo",
        "enabled": True,
        "start_urls": ["https://example.com/catalog?page=1"],
        "domain_allowlist": ["example.com"],
        "max_pages": 3,
    }
    base.update(overrides)
    return SourceConfig(**base)


def _template(*sources: SourceConfig) -> Template:
    return Template(
        name="demo",
        title="Demo",
        description="",
        dir=Path("."),
        schema_path=Path("schema.py"),
        record_model=BaseModel,
        sources=tuple(sources) if sources else (_source(),),
        currency="INR",
        date_order="DMY",
    )


@pytest.mark.parametrize(
    ("url", "allowlist", "expected"),
    [
        ("https://example.com/a", ["example.com"], True),
        ("https://shop.example.com/a", ["example.com"], True),
        ("https://example.com/a", ["*.example.com"], True),
        ("https://example.com/a", [".example.com"], True),
        ("https://notexample.com/a", ["example.com"], False),
        ("https://example.com.evil.test/a", ["example.com"], False),
        ("https://EXAMPLE.COM./a", ["Example.com"], True),
        ("ftp://example.com/a", ["example.com"], False),
        ("not a url", ["example.com"], False),
        ("https://example.com/a", [], False),
        ("https://example.com/a", [""], False),
        ("", ["example.com"], False),
    ],
)
def test_host_allowed(url: str, allowlist: list[str], expected: bool) -> None:
    assert host_allowed(url, allowlist) is expected


def test_build_seed_urls_keyword_and_page_slots() -> None:
    source = _source(
        start_urls=["https://example.com/catalog"],
        search_url_template="https://example.com/search?q={keyword}&page={page}",
    )
    seeds = build_seed_urls(source, ["python developer", "data analyst", "  "])
    assert seeds == [
        "https://example.com/catalog",
        "https://example.com/search?page=1&q=python+developer",
        "https://example.com/search?page=1&q=data+analyst",
    ]
    # No keywords -> no keyword seeds (don't fetch empty query pages).
    assert build_seed_urls(source, []) == ["https://example.com/catalog"]


def test_build_seed_urls_page_only_template_without_keyword_slot() -> None:
    source = _source(
        start_urls=[],
        search_url_template="https://example.com/catalog?page={page}",
    )
    assert build_seed_urls(source, ["ignored"]) == ["https://example.com/catalog?page=1"]
    no_slots = _source(start_urls=[], search_url_template="https://example.com/catalog")
    assert build_seed_urls(no_slots, []) == ["https://example.com/catalog"]


def test_build_seed_urls_dedupes_and_drops_unsafe() -> None:
    source = _source(
        start_urls=[
            "https://example.com/catalog?utm_source=x",
            "https://example.com/catalog",
            "ftp://example.com/file",
            "javascript:alert(1)",
        ],
        search_url_template="https://example.com/catalog?page={page}",
    )
    seeds = build_seed_urls(source, [])
    assert seeds == [
        "https://example.com/catalog",
        "https://example.com/catalog?page=1",
    ]


def test_parse_sitemap_urls_urlset_and_index() -> None:
    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://example.com/products/a?utm_source=x</loc></url>
      <url><loc> https://example.com/products/b </loc></url>
      <url><loc>https://example.com/about</loc></url>
      <url><loc>ftp://example.com/products/c</loc></url>
    </urlset>"""
    assert parse_sitemap_urls(xml) == [
        "https://example.com/products/a",
        "https://example.com/products/b",
        "https://example.com/about",
    ]
    assert parse_sitemap_urls(xml, include_patterns=[r"/products/"]) == [
        "https://example.com/products/a",
        "https://example.com/products/b",
    ]
    index = """<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <sitemap><loc>https://example.com/sitemap-1.xml</loc></sitemap>
    </sitemapindex>"""
    assert parse_sitemap_urls(index) == ["https://example.com/sitemap-1.xml"]


def test_parse_sitemap_urls_malformed_fallback_and_empty() -> None:
    malformed = (
        "<urlset><url><loc>https://example.com/a?x=1&amp;y=2</loc></url>"
        "<url><loc>https://example.com/a?x=1&amp;y=2</loc></url>"
        "<url><loc>https://example.com/b</loc></url>"
    )
    assert parse_sitemap_urls(malformed) == [
        "https://example.com/a?x=1&y=2",
        "https://example.com/b",
    ]
    assert parse_sitemap_urls("") == []
    assert parse_sitemap_urls("not xml at all") == []


def test_frontier_seed_respects_allowlist_and_caps(tmp_path: Path) -> None:
    source = _source(
        start_urls=[
            "https://example.com/one",
            "https://other.test/two",
            "https://example.com/three",
        ],
        max_pages=2,
    )
    db = StateDB(tmp_path / "demo.db")
    try:
        db.create_run("run-1", "demo", FIXED_NOW)
        frontier = Frontier(db, _template(source), [], "run-1")
        assert frontier.max_pages_for("demo") == 2
        assert frontier.seed([source]) == 2
        pending = frontier.next_pending()
        assert pending is not None
        assert pending.url == "https://example.com/one"
        pending = frontier.next_pending()
        assert pending is not None
        assert pending.url == "https://example.com/three"
        assert frontier.next_pending() is None
    finally:
        db.close()


def test_frontier_overrides_and_defaults(tmp_path: Path) -> None:
    explicit = _source(name="explicit", max_pages=4)
    inherited = _source(name="inherited", max_pages=None)
    db = StateDB(tmp_path / "demo.db")
    try:
        db.create_run("run-1", "demo", FIXED_NOW)
        template = _template(explicit, inherited)
        frontier = Frontier(db, template, [], "run-1", default_max_pages=7)
        assert frontier.max_pages_for("explicit") == 4
        assert frontier.max_pages_for("inherited") == 7
        assert frontier.max_pages_for("unknown") == 7
        override = Frontier(db, template, [], "run-1", max_pages_override=1, default_max_pages=7)
        assert override.max_pages_for("explicit") == 1
        assert override.max_pages_for("inherited") == 1
        zero = Frontier(db, template, [], "run-1", max_pages_override=0)
        assert zero.max_pages_for("explicit") == 1
    finally:
        db.close()


def test_frontier_enqueue_discovery_filters_hosts_and_honors_cap(tmp_path: Path) -> None:
    source = _source(max_pages=3)
    db = StateDB(tmp_path / "demo.db")
    try:
        db.create_run("run-1", "demo", FIXED_NOW)
        frontier = Frontier(db, _template(source), [], "run-1")
        assert frontier.seed([source]) == 1

        # Page 1 discovery: one allowed page, one off-domain, one unsafe.
        added = frontier.enqueue_discovery(
            [
                "https://example.com/page-2",
                "https://evil.test/page-2",
                "javascript:alert(1)",
                "https://shop.example.com/page-3",
            ],
            source,
            current_page=1,
        )
        # cap 3: page-1 seed (1) + page-2 (1) + page-3 (1) = 3.
        assert added == 2
        pending = frontier.next_pending()
        assert pending is not None
        assert pending.url == "https://example.com/catalog?page=1"
        pending = frontier.next_pending()
        assert pending is not None
        assert pending.url == "https://example.com/page-2"
        pending = frontier.next_pending()
        assert pending is not None
        assert pending.url == "https://shop.example.com/page-3"
        # Already at cap: nothing more is enqueued.
        assert (
            frontier.enqueue_discovery(["https://example.com/page-4"], source, current_page=2) == 0
        )
        # Current page at/over the cap never discovers more.
        db.create_run("run-2", "demo", FIXED_NOW)
        other = Frontier(db, _template(_source(max_pages=3)), [], "run-2")
        assert (
            other.enqueue_discovery(
                ["https://example.com/from-cap"], _source(max_pages=3), current_page=3
            )
            == 0
        )
    finally:
        db.close()


def test_frontier_enqueue_discovery_skips_duplicate_seed(tmp_path: Path) -> None:
    source = _source(max_pages=5)
    db = StateDB(tmp_path / "demo.db")
    try:
        db.create_run("run-1", "demo", FIXED_NOW)
        frontier = Frontier(db, _template(source), [], "run-1")
        # Unrelated pending URL already occupying page-2 slot.
        assert db.enqueue_url(
            "https://example.com/page-2",
            adapter_name="demo",
            keyword=None,
            page_number=2,
            run_id="run-1",
        )
        assert frontier.seed([source]) == 1
        assert (
            frontier.enqueue_discovery(
                ["https://example.com/page-2", "https://example.com/page-3"],
                source,
                current_page=1,
            )
            == 1
        )
    finally:
        db.close()
