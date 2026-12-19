"""Template discovery, loading, adapters, starter scaffolding, keyword groups."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from scrape_excel_pipeline.models import ParseOutcome
from scrape_excel_pipeline.templates_engine import (
    get_keyword_groups,
    list_templates,
    load_adapter,
    load_schema_model,
    load_template,
    scaffold_template,
)


def test_list_templates_excludes_starter_by_default(project_root: Path) -> None:
    templates_dir = project_root / "templates"
    assert list_templates(templates_dir) == ["b2b_leads", "ecommerce", "jobs"]
    assert "_starter_template" in list_templates(templates_dir, include_starter=True)
    assert list_templates(project_root / "does_not_exist") == []


@pytest.mark.parametrize(
    ("name", "currency", "date_order", "source_name", "adapter"),
    [
        ("ecommerce", "GBP", "DMY", "books", "adapters.books_toscrape"),
        ("jobs", "USD", "MDY", "jsonld_jobs", "adapters.jsonld_jobs"),
        ("b2b_leads", "INR", "DMY", "directory", "adapters.directory_json"),
    ],
)
def test_load_repo_templates(
    project_root: Path,
    name: str,
    currency: str,
    date_order: str,
    source_name: str,
    adapter: str,
) -> None:
    template = load_template(project_root / "templates", name)
    assert template.name == name
    assert template.currency == currency
    assert template.date_order == date_order
    assert issubclass(template.record_model, BaseModel)
    assert [source.name for source in template.enabled_sources] == [source_name]
    source = template.source(source_name)
    assert source.adapter == adapter
    assert source.adapter_path(template.dir).is_file()
    assert source.domain_allowlist
    assert source.max_pages is not None and source.max_pages >= 1
    parse = load_adapter(source.adapter_path(template.dir))
    assert callable(parse)


def test_ecommerce_model_requires_price(project_root: Path) -> None:
    template = load_template(project_root / "templates", "ecommerce")
    model: Any = template.record_model
    valid = model.model_validate(
        {
            "canonical_id": "abc",
            "source_url": "https://books.toscrape.com/x",
            "title": "A Book",
            "fetched_at_utc": "2026-12-18T09:30:45Z",
            "price_amount": "12.50",
            "price_currency": "gbp",
        }
    )
    assert str(valid.price_amount) == "12.50"
    assert valid.price_currency == "GBP"
    with pytest.raises(ValidationError):
        model.model_validate(
            {
                "canonical_id": "abc",
                "source_url": "https://books.toscrape.com/x",
                "title": "No Price",
                "fetched_at_utc": "2026-12-18T09:30:45Z",
            }
        )


def test_unknown_source_and_missing_template(project_root: Path) -> None:
    template = load_template(project_root / "templates", "ecommerce")
    with pytest.raises(KeyError):
        template.source("nope")
    with pytest.raises(FileNotFoundError):
        load_template(project_root / "templates", "missing_template")


def test_scaffold_template_replaces_placeholders(tmp_path: Path, project_root: Path) -> None:
    templates_dir = tmp_path / "templates"
    templates_dir.mkdir()
    shutil.copytree(
        project_root / "templates" / "_starter_template",
        templates_dir / "_starter_template",
    )
    target = scaffold_template(templates_dir, "demo_shop")
    assert target == templates_dir / "demo_shop"
    assert (target / "template.yaml").is_file()
    assert (target / "schema.py").is_file()
    assert (target / "adapters" / "example.py").is_file()
    all_text = "\n".join(
        path.read_text(encoding="utf-8")
        for path in target.rglob("*")
        if path.is_file() and path.suffix in {".yaml", ".py", ".md"}
    )
    assert "__TEMPLATE_NAME__" not in all_text
    assert "__TEMPLATE_TITLE__" not in all_text
    assert "Demo Shop" in all_text

    template = load_template(templates_dir, "demo_shop")
    assert template.name == "demo_shop"
    parse = load_adapter(template.enabled_sources[0].adapter_path(template.dir))
    outcome = parse("<html></html>", "https://example.com/catalog?page=1", "2026-12-18T00:00:00Z")
    assert outcome == ParseOutcome(records=[], next_urls=[])


def test_scaffold_rejects_duplicate_and_bad_names(tmp_path: Path, project_root: Path) -> None:
    templates_dir = tmp_path / "templates"
    templates_dir.mkdir()
    shutil.copytree(
        project_root / "templates" / "_starter_template",
        templates_dir / "_starter_template",
    )
    for bad in ("Bad-Name", "1starts_with_digit", "has space", "UPPER"):
        with pytest.raises(ValueError):
            scaffold_template(templates_dir, bad)
    scaffold_template(templates_dir, "first_one")
    with pytest.raises(FileExistsError):
        scaffold_template(templates_dir, "first_one")


def test_invalid_template_configs(tmp_path: Path) -> None:
    templates_dir = tmp_path / "templates"
    bad = templates_dir / "bad_one"
    bad.mkdir(parents=True)
    (bad / "schema.py").write_text(
        "from pydantic import BaseModel\nclass M(BaseModel):\n    pass\nRECORD_MODEL = M\n",
        encoding="utf-8",
    )
    (bad / "template.yaml").write_text("sources:\n  x:\n    enabled: true\n", encoding="utf-8")
    with pytest.raises(ValueError, match="adapter"):
        load_template(templates_dir, "bad_one")

    (bad / "template.yaml").write_text("sources:\n  not_mapping: 5\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        load_template(templates_dir, "bad_one")

    (bad / "schema.py").write_text("NOT_A_MODEL = 3\n", encoding="utf-8")
    (bad / "template.yaml").write_text(
        "sources:\n  x:\n    adapter: adapters.none\n", encoding="utf-8"
    )
    with pytest.raises(TypeError, match="Pydantic"):
        load_template(templates_dir, "bad_one")


def test_load_schema_model_missing_and_adapter_path_validation(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_schema_model(tmp_path / "nope.py")
    from scrape_excel_pipeline.templates_engine import SourceConfig

    source = SourceConfig(name="x", adapter="../../etc/passwd")
    with pytest.raises(ValueError, match="Invalid adapter reference"):
        source.adapter_path(tmp_path)


def test_keyword_groups(project_root: Path) -> None:
    groups = get_keyword_groups(project_root / "config" / "targets.yaml")
    assert groups["ecommerce"] == ["fiction", "mystery", "poetry", "history", "travel"]
    assert groups["jobs"][0] == "python developer"
    assert "b2b_leads" in groups
    assert get_keyword_groups(project_root / "missing.yaml") == {}
