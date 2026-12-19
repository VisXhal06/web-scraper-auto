"""Template discovery, schema/adapter loading, and starter scaffolding."""

from __future__ import annotations

import hashlib
import importlib.util
import re
import shutil
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from scrape_excel_pipeline.config import Settings, load_yaml

TEMPLATE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
ADAPTER_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


@dataclass(frozen=True)
class SourceConfig:
    """One site adapter entry from ``template.yaml``."""

    name: str
    adapter: str
    enabled: bool = True
    start_urls: tuple[str, ...] = ()
    search_url_template: str | None = None
    domain_allowlist: tuple[str, ...] = ()
    max_pages: int | None = None
    filter_by_keyword: bool = False
    use_sitemap: bool = False

    def adapter_path(self, template_dir: Path) -> Path:
        if not ADAPTER_NAME_RE.match(self.adapter):
            raise ValueError(f"Invalid adapter reference: {self.adapter!r}")
        relative = Path(*self.adapter.split("."))
        py_path = template_dir / relative.with_suffix(".py")
        if py_path.is_file():
            return py_path
        pkg_init = template_dir / relative / "__init__.py"
        if pkg_init.is_file():
            return pkg_init
        raise FileNotFoundError(f"Adapter module not found for {self.adapter!r} in {template_dir}")


@dataclass(frozen=True)
class Template:
    """Loaded template definition plus its schema model."""

    name: str
    title: str
    description: str
    dir: Path
    schema_path: Path
    sources: tuple[SourceConfig, ...] = field(default_factory=tuple)
    record_model: type[BaseModel] = BaseModel
    currency: str = "INR"
    date_order: str = "DMY"
    dedupe_threshold: float = 92.0
    delist_after_misses: int = 2
    min_fill_rate: float = 0.99
    max_row_drop_pct: float = 0.25
    output_base_name: str | None = None

    def source(self, name: str) -> SourceConfig:
        for src in self.sources:
            if src.name == name:
                return src
        raise KeyError(f"Unknown source {name!r} in template {self.name!r}")

    @property
    def enabled_sources(self) -> tuple[SourceConfig, ...]:
        return tuple(src for src in self.sources if src.enabled)


def list_templates(templates_dir: Path, include_starter: bool = False) -> list[str]:
    """Return sorted template directory names that contain ``template.yaml``."""
    if not templates_dir.is_dir():
        return []
    names: list[str] = []
    for child in sorted(templates_dir.iterdir(), key=lambda p: p.name):
        if not child.is_dir() or not (child / "template.yaml").is_file():
            continue
        if child.name.startswith("_") and not include_starter:
            continue
        names.append(child.name)
    return names


def _module_name(prefix: str, path: Path) -> str:
    digest = hashlib.sha1(str(path.resolve()).encode("utf-8")).hexdigest()[:12]
    return f"_scrape_tpl_{digest}_{prefix}"


def load_schema_model(schema_path: Path, attribute: str = "RECORD_MODEL") -> type[BaseModel]:
    """Import ``schema.py`` and return its record model class."""
    if not schema_path.is_file():
        raise FileNotFoundError(f"Template schema not found: {schema_path}")
    module_name = _module_name("schema", schema_path)
    spec = importlib.util.spec_from_file_location(module_name, schema_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load schema module: {schema_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(module_name, None)
        raise
    attr_name = attribute.split(":")[-1].split(".")[-1]
    model = getattr(module, attr_name, None)
    if not (isinstance(model, type) and issubclass(model, BaseModel)):
        raise TypeError(f"{schema_path} must define a Pydantic model named {attr_name}")
    return model


def load_adapter(adapter_path: Path) -> Callable[..., Any]:
    """Load ``parse`` from an adapter module, supporting sibling imports."""
    if not adapter_path.is_file():
        raise FileNotFoundError(f"Adapter not found: {adapter_path}")
    if adapter_path.name == "__init__.py":
        pkg_dir = adapter_path.parent
        pkg_name = _module_name("adapters", pkg_dir)
        spec = importlib.util.spec_from_file_location(
            pkg_name, adapter_path, submodule_search_locations=[str(pkg_dir)]
        )
        module_name = pkg_name
    elif adapter_path.parent.name == "adapters":
        pkg_dir = adapter_path.parent
        pkg_name = _module_name("adapters", pkg_dir)
        if pkg_name not in sys.modules:
            pkg_spec = importlib.util.spec_from_file_location(
                pkg_name, pkg_dir / "__init__.py", submodule_search_locations=[str(pkg_dir)]
            )
            if pkg_spec is None or pkg_spec.loader is None:
                fallback_spec = importlib.util.spec_from_loader(
                    pkg_name, loader=None, is_package=True
                )
                if fallback_spec is None:
                    raise ImportError(f"Cannot create package spec for {pkg_dir}")
                fallback_spec.submodule_search_locations = [str(pkg_dir)]
                pkg_spec = fallback_spec
            pkg_module = importlib.util.module_from_spec(pkg_spec)
            pkg_module.__path__ = [str(pkg_dir)]
            sys.modules[pkg_name] = pkg_module
            if (pkg_dir / "__init__.py").is_file() and pkg_spec.loader is not None:
                pkg_spec.loader.exec_module(pkg_module)
        module_name = f"{pkg_name}.{adapter_path.stem}"
        spec = importlib.util.spec_from_file_location(module_name, adapter_path)
    else:
        module_name = _module_name(adapter_path.stem, adapter_path)
        spec = importlib.util.spec_from_file_location(module_name, adapter_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load adapter module: {adapter_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(module_name, None)
        raise
    parse = getattr(module, "parse", None)
    if not callable(parse):
        raise TypeError(f"Adapter {adapter_path} must define a callable parse(...)")
    return parse


def _parse_source(name: str, raw: Any) -> SourceConfig:
    if not isinstance(raw, dict):
        raise ValueError(f"Source {name!r} must be a mapping")
    if "adapter" not in raw:
        raise ValueError(f"Source {name!r} is missing 'adapter'")
    allow = raw.get("domain_allowlist") or []
    if isinstance(allow, str):
        allow = [allow]
    max_pages = raw.get("max_pages")
    return SourceConfig(
        name=str(raw.get("name") or name),
        adapter=str(raw["adapter"]),
        enabled=bool(raw.get("enabled", True)),
        start_urls=tuple(str(u) for u in (raw.get("start_urls") or [])),
        search_url_template=(
            str(raw["search_url_template"]) if raw.get("search_url_template") else None
        ),
        domain_allowlist=tuple(str(d).lower().strip() for d in allow if str(d).strip()),
        max_pages=int(max_pages) if max_pages is not None else None,
        filter_by_keyword=bool(raw.get("filter_by_keyword", False)),
        use_sitemap=bool(raw.get("use_sitemap", False)),
    )


def _parse_sources(raw_sources: Any) -> tuple[SourceConfig, ...]:
    if not raw_sources:
        return ()
    items: list[SourceConfig] = []
    if isinstance(raw_sources, dict):
        for name, raw in raw_sources.items():
            items.append(_parse_source(str(name), raw))
    elif isinstance(raw_sources, list):
        for index, raw in enumerate(raw_sources):
            if not isinstance(raw, dict):
                raise ValueError(f"Source entry #{index} must be a mapping")
            name = str(raw.get("name") or f"source_{index + 1}")
            items.append(_parse_source(name, raw))
    else:
        raise ValueError("'sources' must be a mapping or list")
    return tuple(items)


def load_template(templates_dir: Path, name: str, settings: Settings | None = None) -> Template:
    """Load ``templates/<name>/template.yaml`` and its record model."""
    template_dir = (templates_dir / name).resolve()
    yaml_path = template_dir / "template.yaml"
    if not yaml_path.is_file():
        raise FileNotFoundError(f"Template {name!r} not found in {templates_dir}")
    raw = load_yaml(yaml_path)
    schema_path = template_dir / str(raw.get("schema", "schema.py"))
    record_attr = str(raw.get("record_model", "RECORD_MODEL"))
    record_model = load_schema_model(schema_path, record_attr)
    return Template(
        name=str(raw.get("name", name)),
        title=str(raw.get("title", name)),
        description=str(raw.get("description", "")),
        dir=template_dir,
        schema_path=schema_path,
        sources=_parse_sources(raw.get("sources")),
        record_model=record_model,
        currency=str(raw.get("currency", "INR")).upper(),
        date_order=str(raw.get("date_order", "DMY")).upper(),
        dedupe_threshold=float(raw.get("dedupe_threshold", 92.0)),
        delist_after_misses=int(raw.get("delist_after_misses", 2)),
        min_fill_rate=float(raw.get("min_fill_rate", 0.99)),
        max_row_drop_pct=float(raw.get("max_row_drop_pct", 0.25)),
        output_base_name=(str(raw["output_base_name"]) if raw.get("output_base_name") else None),
    )


def scaffold_template(templates_dir: Path, name: str) -> Path:
    """Copy ``_starter_template`` into ``templates/<name>`` with placeholders replaced."""
    if not TEMPLATE_NAME_RE.match(name):
        raise ValueError("Template name must match ^[a-z][a-z0-9_]*$")
    starter = templates_dir / "_starter_template"
    if not starter.is_dir():
        raise FileNotFoundError(f"Starter template not found: {starter}")
    target = templates_dir / name
    if target.exists():
        raise FileExistsError(f"Template {name!r} already exists at {target}")
    shutil.copytree(
        starter,
        target,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
    )
    replacements = {
        "__TEMPLATE_NAME__": name,
        "__TEMPLATE_TITLE__": name.replace("_", " ").title(),
    }
    text_suffixes = {".yaml", ".yml", ".py", ".md", ".txt"}
    for path in target.rglob("*"):
        if not path.is_file() or path.suffix.lower() not in text_suffixes:
            continue
        content = path.read_text(encoding="utf-8")
        updated = content
        for marker, replacement in replacements.items():
            updated = updated.replace(marker, replacement)
        if updated != content:
            path.write_text(updated, encoding="utf-8", newline="\n")
    return target


def get_keyword_groups(config_path: Path) -> dict[str, list[str]]:
    """Read per-template keyword groups from ``config/targets.yaml``."""
    raw = load_yaml(config_path).get("keyword_groups") or {}
    groups: dict[str, list[str]] = {}
    if isinstance(raw, dict):
        for key, values in raw.items():
            if isinstance(values, (list, tuple)):
                groups[str(key)] = [str(v).strip() for v in values if str(v).strip()]
    return groups
