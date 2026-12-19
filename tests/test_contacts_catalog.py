"""Catalog CSV loading: normalization, skip reasons, duplicate_of, and limits."""

from __future__ import annotations

from pathlib import Path

import pytest

from scrape_excel_pipeline.contacts.catalog import load_catalog

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contacts"


def test_load_fixture_catalog() -> None:
    catalog = load_catalog(FIXTURES / "companies.catalog.txt")
    assert catalog.total_rows == 7
    assert [t.domain for t in catalog.targets] == [
        "acmesoft.test",
        "brewcafe.test",
        "nimbuslabs.test",
        "deadsite.test",
    ]
    acme = catalog.targets[0]
    assert acme.website_url == "https://acmesoft.test/"
    assert acme.root == "acmesoft.test"
    assert acme.row_number == 2
    assert catalog.skip_counts == {
        "duplicate_domain": 1,
        "directory_or_social": 1,
        "missing_website": 1,
    }


def test_duplicate_of_points_at_first_row_number() -> None:
    catalog = load_catalog(FIXTURES / "companies.catalog.txt")
    duplicate = next(row for row in catalog.skipped if row.reason == "duplicate_domain")
    assert duplicate.duplicate_of == 2
    assert duplicate.to_dict()["duplicate_of"] == 2
    others = [row for row in catalog.skipped if row.reason != "duplicate_domain"]
    assert all(row.duplicate_of is None for row in others)


def test_limit_caps_targets_and_records_limited_rows() -> None:
    catalog = load_catalog(FIXTURES / "companies.catalog.txt", limit=2)
    assert len(catalog.targets) == 2
    assert catalog.limited_rows == 2
    assert catalog.skip_counts["limited"] == 2


def test_invalid_rows_and_missing_columns(tmp_path: Path) -> None:
    good = tmp_path / "c.csv"
    good.write_text(
        "\ufeffcompany_name,company_website,website_title\n"
        ",acme.test,x\n"
        "Bad Scheme,ftp://acme.test,x\n"
        "Local,http://localhost/,x\n"
        "Co.In,https://shop.acme.co.in/,x\n",
        encoding="utf-8",
    )
    catalog = load_catalog(good)
    assert catalog.skip_counts == {"missing_company_name": 1, "invalid_website": 2}
    assert catalog.targets[0].root == "acme.co.in"

    bad = tmp_path / "bad.csv"
    bad.write_text("name,website\nA,a.test\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing required column"):
        load_catalog(bad)
    with pytest.raises(FileNotFoundError):
        load_catalog(tmp_path / "missing.csv")
    with pytest.raises(ValueError, match="limit"):
        load_catalog(good, limit=0)
