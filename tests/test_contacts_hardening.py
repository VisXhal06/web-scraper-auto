"""Contacts hardening: encoded-email leaks into Bronze, PII in CSV quarantine, bad pages."""

from __future__ import annotations

import gzip
import html
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import fastexcel
import pytest

from scrape_excel_pipeline.config import Settings
from scrape_excel_pipeline.contacts import runner as runner_module
from scrape_excel_pipeline.contacts.extract import extract_contacts_from_html
from scrape_excel_pipeline.contacts.runner import ContactsRunner, ContactsRunOptions
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.core.fetcher import FixtureFetcher

HEADER = "company_name,company_website,website_title\n"

ENCODED_PAGE = r"""<!DOCTYPE html>
<html><head><title>Encoded Co - contact</title>
<script type="application/ld+json">
{"@context": "https://schema.org", "@type": "Organization", "name": "Encoded Co",
 "email": ["john.smith\u0040encoded.test", "sales\u0040encoded.test"]}
</script>
<script>var dev = "dev.ops\x40encoded.test"; var rk = 'rk\u002ekumar\u0040encoded\u002etest';</script>
</head><body>
<p>General: <a href="mailto:info@encoded.test">info@encoded.test</a></p>
<p><a href="mailto:jane%2Edoe%40encoded.test">Jane</a></p>
<p>ravi&#46;kumar&#64;encoded.test</p>
<p><a href="mailto:%6A%6Fhn.k@encoded.test">JK</a></p>
<p>meera&#x40;encoded&#x2E;test and arjun&commat;encoded&period;test</p>
<p>Double: <a href="mailto:neha%252Erao%2540encoded.test">NR</a></p>
<p>Office: <a href="tel:+912240001234">+91 22 4000 1234</a></p>
</body></html>
"""
DROPPED_DECODED = (
    "john.smith@encoded.test",
    "dev.ops@encoded.test",
    "rk.kumar@encoded.test",
    "jane.doe@encoded.test",
    "ravi.kumar@encoded.test",
    "john.k@encoded.test",
    "meera@encoded.test",
    "arjun@encoded.test",
    "neha.rao@encoded.test",
)
_JS_ESC = re.compile(r"\\u([0-9A-Fa-f]{4})|\\x([0-9A-Fa-f]{2})")


def _decode_all(text: str) -> str:
    """Independent decoder: entities, percent (nested), and JS/JSON escapes."""
    for _ in range(4):
        text = html.unescape(unquote(text))
        text = _JS_ESC.sub(lambda m: chr(int(m.group(1) or m.group(2), 16)), text)
    return text.casefold()


def _write_site(tmp_path: Path, pages: dict[str, str], catalog_rows: str) -> tuple[Path, Path]:
    fixtures = tmp_path / "site"
    fixtures.mkdir()
    manifest: dict[str, str] = {}
    for index, (url, body) in enumerate(pages.items()):
        name = f"page{index}.html"
        (fixtures / name).write_text(body, encoding="utf-8")
        manifest[url] = name
    (fixtures / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    catalog = tmp_path / "catalog.txt"
    catalog.write_text(HEADER + catalog_rows, encoding="utf-8")
    return fixtures, catalog


def _run(settings: Settings, clock: Any, fixtures: Path, catalog: Path, run_id: str) -> Any:
    manifest = {
        url: fixtures / name
        for url, name in json.loads((fixtures / "manifest.json").read_text("utf-8")).items()
    }
    runner = ContactsRunner(settings, fetcher=FixtureFetcher(manifest, now_fn=clock), now_fn=clock)
    return runner.run(ContactsRunOptions(catalog_path=catalog, formats=["xlsx"], run_id=run_id))


def test_no_encoded_personal_email_reaches_bronze(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    fixtures, catalog = _write_site(
        tmp_path, {"https://encoded.test/": ENCODED_PAGE}, "Encoded Co,encoded.test,Encoded\n"
    )
    summary = _run(settings, clock, fixtures, catalog, "enc")
    assert summary.status == "success"

    raw = gzip.decompress(
        next((settings.bronze_dir / "contacts").glob("dt=*/raw.jsonl.gz")).read_bytes()
    ).decode("utf-8")
    body = "".join(json.loads(line)["body"] for line in raw.splitlines() if line.strip())
    decoded = _decode_all(body)
    assert "info@encoded.test" in decoded
    assert "sales@encoded.test" in decoded
    assert "+912240001234" in body
    for address in DROPPED_DECODED:
        assert address not in decoded, f"{address} leaked into Bronze"
        local = address.split("@", 1)[0]
        assert local not in decoded, f"local part {local!r} leaked into Bronze"

    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        emails = {
            c["contact_value"] for c in store.fetch_contacts() if c["contact_type"] == "email"
        }
    assert emails == {"info@encoded.test", "sales@encoded.test"}


def test_emails_in_csv_cells_are_redacted_in_quarantine(
    make_settings: Callable[..., Settings], clock: Any, tmp_path: Path
) -> None:
    settings = make_settings()
    page = '<html><body><a href="mailto:info@good.test">x</a></body></html>'
    fixtures, catalog = _write_site(
        tmp_path,
        {"https://good.test/": page},
        "Good Co,good.test,Good\n"
        "Person One,john.doe@gmail.com,x\n"
        "Person Two,mailto:priya@beta.in,x\n"
        "Person Three,priya%40beta.in,x\n",
    )
    summary = _run(settings, clock, fixtures, catalog, "csv")
    assert summary.status == "success"
    assert summary.input_rows_skipped == 3

    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        payloads = " ".join(q["raw_payload"] for q in store.fetch_quarantine("csv"))
    assert payloads.count("[email-redacted]") == 3
    workbook = settings.gold_dir / "contacts" / "contacts_catalog.xlsx"
    quarantine = fastexcel.read_excel(str(workbook)).load_sheet("Quarantine_Log").to_polars()
    exported = " ".join(str(v) for v in quarantine["raw_payload"].to_list())
    for text in (payloads, exported):
        lowered = _decode_all(text)
        for leaked in ("john.doe", "priya@", "gmail.com", "beta.in"):
            assert leaked not in lowered


def test_deeply_nested_json_ld_does_not_fail_extraction() -> None:
    depth = 100_000
    page = (
        "<html><head><script type='application/ld+json'>"
        + "[" * depth
        + "]" * depth
        + "</script><script type='application/ld+json'>"
        + '{"@type": "Organization", "email": "info@deep.test"}'
        + "</script></head><body><a href='tel:+912240001234'>call</a></body></html>"
    )
    extraction = extract_contacts_from_html(page, "https://deep.test/", {"deep.test"})
    assert [e.value for e in extraction.emails] == ["info@deep.test"]
    assert [p.value for p in extraction.phones] == ["+912240001234"]


def test_page_level_exception_goes_to_dlq_and_batch_continues(
    make_settings: Callable[..., Settings],
    clock: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = make_settings()
    good = '<html><body><a href="mailto:info@good.test">x</a></body></html>'
    bad = '<html><body><a href="mailto:info@bad.test">x</a></body></html>'
    fixtures, catalog = _write_site(
        tmp_path,
        {"https://bad.test/": bad, "https://good.test/": good},
        "Bad Co,bad.test,Bad\nGood Co,good.test,Good\n",
    )
    real_extract = runner_module.extract_contacts_from_html

    def _exploding(body: str, url: str, roots: Any, **kwargs: Any) -> Any:
        if "bad.test" in url:
            raise RecursionError("maximum recursion depth exceeded")
        return real_extract(body, url, roots, **kwargs)

    monkeypatch.setattr(runner_module, "extract_contacts_from_html", _exploding)
    summary = _run(settings, clock, fixtures, catalog, "pe")
    assert summary.status == "success"
    assert summary.companies_fetched == 1
    assert summary.companies_failed == 1
    with ContactStore(settings.sqlite_dir / "contacts.db") as store:
        dead = {d["url"]: d["error_message"] for d in store.fetch_dead_letters()}
        assert dead == {"https://bad.test/": "parse_error: RecursionError"}
        assert {c["company_domain"] for c in store.fetch_contacts()} == {"good.test"}
