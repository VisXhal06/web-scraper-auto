"""Offline tests for the pure structured-data helpers (JSON-LD, __NEXT_DATA__, script JSON)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from scrape_excel_pipeline.core.html_doc import parse_html_document
from scrape_excel_pipeline.core.structured_data import (
    extract_json_ld,
    extract_next_data,
    extract_script_json,
    find_json_ld_by_type,
)
from scrape_excel_pipeline.templates_engine import load_adapter

PAGE = """
<html><head>
<script type="application/ld+json">{not valid json</script>
<script type="application/ld+json">   </script>
<script type="application/ld+json">
  [{"@type": "Organization", "name": "Acme"},
   {"@type": ["Product", "Thing"], "name": "Widget", "sku": "W-1"}]
</script>
<script type=" Application/LD+JSON ">
  {"@context": "https://schema.org",
   "@graph": [{"@type": "https://schema.org/Product", "name": "Graph Widget"},
              {"@type": "BreadcrumbList", "itemListElement": [
                 {"@type": "ListItem", "item": {"@type": "Product", "name": "Nested"}}]}]}
</script>
<script type="application/ld+json">
  {&quot;@type&quot;: &quot;Product&quot;, &quot;name&quot;: &quot;Fish &amp; Chips&quot;}
</script>
<script type="text/javascript">var x = 1;</script>
</head><body></body></html>
"""


def test_extract_json_ld_flattens_lists_and_graph_skipping_invalid() -> None:
    items = extract_json_ld(PAGE)
    names = [item.get("name") for item in items]
    # Graph container is kept, then its members; invalid/empty blocks are skipped.
    assert names == ["Acme", "Widget", None, "Graph Widget", None, "Fish & Chips"]
    assert "@graph" in items[2]


def test_extract_json_ld_accepts_tree_bytes_and_empty_input() -> None:
    tree = parse_html_document(PAGE)
    assert extract_json_ld(tree) == extract_json_ld(PAGE)
    assert len(extract_json_ld(PAGE.encode("utf-8"))) == 6
    assert extract_json_ld("") == []
    assert extract_json_ld("   ") == []
    assert extract_json_ld(None) == []
    assert extract_json_ld("<html></html>") == []


def test_valid_json_with_entity_text_is_not_unescaped() -> None:
    page = '<script type="application/ld+json">{"@type": "Product", "name": "R&amp;D Kit"}</script>'
    assert extract_json_ld(page)[0]["name"] == "R&amp;D Kit"


def test_find_json_ld_by_type_matches_string_list_url_and_nested() -> None:
    items = extract_json_ld(PAGE)
    products = find_json_ld_by_type(items, "Product")
    assert [p["name"] for p in products] == ["Widget", "Graph Widget", "Nested", "Fish & Chips"]
    assert find_json_ld_by_type(items, "product") == products
    assert [o["name"] for o in find_json_ld_by_type(items, "Organization")] == ["Acme"]
    assert find_json_ld_by_type(items, "JobPosting") == []
    assert find_json_ld_by_type([], "Product") == []


def test_find_json_ld_by_type_returns_each_object_once() -> None:
    inner = {"@type": "Product", "name": "Once"}
    container = {"@graph": [inner]}
    assert find_json_ld_by_type([container, inner, inner], "Product") == [inner]


def test_extract_next_data() -> None:
    page = (
        '<html><body><script id="__NEXT_DATA__" type="application/json">'
        '{"props": {"pageProps": {"items": [{"id": 1}]}}}</script></body></html>'
    )
    data = extract_next_data(page)
    assert data == {"props": {"pageProps": {"items": [{"id": 1}]}}}
    assert extract_next_data("<html><body></body></html>") is None
    assert extract_next_data('<script id="__NEXT_DATA__">[1, 2]</script>') is None
    assert extract_next_data('<script id="__NEXT_DATA__">{broken</script>') is None


def test_extract_script_json_by_id_and_xpath() -> None:
    page = (
        "<html><body>"
        '<script type="application/json" id="state">{"count": 3}</script>'
        '<script type="application/json" data-role="cfg">[1, 2]</script>'
        "</body></html>"
    )
    assert extract_script_json(page, "state") == {"count": 3}
    assert extract_script_json(page, "missing") is None
    assert extract_script_json(page, xpath="//script[@data-role='cfg']") == [1, 2]
    assert extract_script_json(page, xpath="//script[@data-role='cfg']/text()") == [1, 2]
    assert extract_script_json("", "state") is None
    with pytest.raises(ValueError):
        extract_script_json(page)
    with pytest.raises(ValueError):
        extract_script_json(page, "state", xpath="//script")


def test_starter_template_adapter_reads_json_ld_products(project_root: Path) -> None:
    parse = load_adapter(
        project_root / "templates" / "_starter_template" / "adapters" / "example.py"
    )

    page = (
        '<script type="application/ld+json">{"@type": "Product", "name": "Lamp",'
        ' "sku": "L-1", "offers": {"price": "19.99"}}</script>'
    )
    fetched = datetime(2026, 12, 18, tzinfo=UTC)
    outcome = parse(page, "https://shop.example.test/p/lamp", fetched)
    assert outcome.records == [
        {
            "title_raw": "Lamp",
            "price_raw": "19.99",
            "sku_raw": "L-1",
            "source_url": "https://shop.example.test/p/lamp",
            "extra": {},
        }
    ]
    assert parse("", "https://shop.example.test/", fetched).records == []
