"""Pure helpers for embedded structured data: JSON-LD, ``__NEXT_DATA__``, script JSON.

Adapters should check these sources before falling back to HTML selectors: they
are more stable than markup and usually carry cleaner fields. No network, no I/O.
"""

from __future__ import annotations

import html
import json
from collections.abc import Iterable
from typing import Any

from scrape_excel_pipeline.core.html_doc import parse_html_document

_JSON_LD_XPATH = (
    "//script[translate(normalize-space(@type), "
    "'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')='application/ld+json']"
)
_NESTED_KEYS: tuple[str, ...] = ("@graph", "itemListElement", "item")


def _as_tree(tree_or_html: Any) -> Any | None:
    """Return an lxml tree for HTML text/bytes, or the element itself; ``None`` if empty."""
    if tree_or_html is None:
        return None
    if hasattr(tree_or_html, "xpath"):
        return tree_or_html
    if isinstance(tree_or_html, (bytes, bytearray)):
        if not bytes(tree_or_html).strip():
            return None
        source: str | bytes = bytes(tree_or_html)
    else:
        source = str(tree_or_html)
        if not source.strip():
            return None
    try:
        return parse_html_document(source)
    except Exception:
        return None


def _loads_lenient(text: str) -> Any | None:
    """Parse JSON; fall back to HTML-unescaped text for entity-encoded blocks."""
    candidate = text.strip()
    if not candidate:
        return None
    try:
        return json.loads(candidate)
    except (json.JSONDecodeError, ValueError):
        pass
    unescaped = html.unescape(candidate).strip().rstrip(";").strip()
    if unescaped == candidate:
        return None
    try:
        return json.loads(unescaped)
    except (json.JSONDecodeError, ValueError):
        return None


def _flatten_nodes(data: Any, out: list[dict[str, Any]]) -> None:
    if isinstance(data, list):
        for item in data:
            _flatten_nodes(item, out)
    elif isinstance(data, dict):
        out.append(data)
        if "@graph" in data:
            _flatten_nodes(data["@graph"], out)


def extract_json_ld(tree_or_html: Any) -> list[dict[str, Any]]:
    """Return every JSON-LD object on the page, in document order.

    Top-level arrays and ``@graph`` members are flattened into the result (the
    ``@graph`` container is kept too). Invalid or empty blocks are skipped.
    """
    tree = _as_tree(tree_or_html)
    if tree is None:
        return []
    nodes: list[dict[str, Any]] = []
    for script in tree.xpath(_JSON_LD_XPATH):
        data = _loads_lenient(script.text or "")
        if data is not None:
            _flatten_nodes(data, nodes)
    return nodes


def _type_matches(node: dict[str, Any], wanted: str) -> bool:
    kinds = node.get("@type")
    for kind in kinds if isinstance(kinds, list) else [kinds]:
        if isinstance(kind, str) and kind.rsplit("/", 1)[-1].casefold() == wanted:
            return True
    return False


def find_json_ld_by_type(items: Iterable[Any], type_name: str) -> list[dict[str, Any]]:
    """Return objects whose ``@type`` (string or list) matches ``type_name``.

    Matching is case-insensitive on the last path segment, so
    ``https://schema.org/JobPosting`` matches ``JobPosting``. Recurses into
    ``@graph``, ``itemListElement``, and ``item``; each object is returned once.
    """
    wanted = type_name.rsplit("/", 1)[-1].casefold()
    found: list[dict[str, Any]] = []
    seen: set[int] = set()

    def walk(data: Any) -> None:
        if isinstance(data, list):
            for entry in data:
                walk(entry)
            return
        if not isinstance(data, dict) or id(data) in seen:
            return
        seen.add(id(data))
        if _type_matches(data, wanted):
            found.append(data)
        for key in _NESTED_KEYS:
            if key in data:
                walk(data[key])

    walk(list(items))
    return found


def extract_script_json(
    tree_or_html: Any,
    script_id: str | None = None,
    *,
    xpath: str | None = None,
) -> Any | None:
    """Parse the JSON body of the first ``<script>`` matched by id or XPath.

    Pass ``script_id`` (e.g. ``"__NEXT_DATA__"``) or an ``xpath`` that selects
    script elements (e.g. ``"//script[@type='application/json']"``). Returns
    ``None`` when nothing matches or no match contains valid JSON.
    """
    if (script_id is None) == (xpath is None):
        raise ValueError("Pass exactly one of script_id or xpath")
    tree = _as_tree(tree_or_html)
    if tree is None:
        return None
    if script_id is not None:
        matches = tree.xpath("//script[@id=$sid]", sid=script_id)
    else:
        matches = tree.xpath(str(xpath))
    for element in matches if isinstance(matches, list) else []:
        text = element if isinstance(element, str) else getattr(element, "text", None)
        if not text:
            continue
        data = _loads_lenient(str(text))
        if data is not None:
            return data
    return None


def extract_next_data(tree_or_html: Any) -> dict[str, Any] | None:
    """Return the Next.js ``<script id="__NEXT_DATA__">`` payload as a dict, if any."""
    data = extract_script_json(tree_or_html, "__NEXT_DATA__")
    return data if isinstance(data, dict) else None
