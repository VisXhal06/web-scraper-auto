"""Safe HTML parsing helper shared by template adapters."""

from __future__ import annotations

import re
from typing import Any

from lxml import html as lxml_html

_XML_DECL_RE = re.compile(r"^\s*<\?xml[^>]*\?>", re.IGNORECASE)


def parse_html_document(body: str | bytes) -> Any:
    """Parse decoded HTML text without libxml2's byte-sniffing encoding traps.

    Fetched bodies are already decoded to ``str``, so feeding them as UTF-8 bytes
    lets libxml2 fall back to Latin-1 when a page omits ``<meta charset>`` and
    mangle symbols such as ``£``. Passing Unicode text preserves decoded glyphs.
    """
    if isinstance(body, bytes):
        return lxml_html.fromstring(body)
    text = str(body).lstrip("\ufeff")
    text = _XML_DECL_RE.sub("", text, count=1)
    return lxml_html.fromstring(text)
