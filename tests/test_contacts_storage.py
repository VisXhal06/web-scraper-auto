"""ContactStore: pragmas, UPSERT change detection, history, misses/delisting, DLQ."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scrape_excel_pipeline.contacts.models import canonical_contact_id
from scrape_excel_pipeline.contacts.storage import ContactStore

T0 = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)


def _company(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "domain": "acmesoft.test",
        "company_name": "Acme Soft",
        "website_url": "https://acmesoft.test/",
        "source_url": "https://acmesoft.test/",
        "crawl_status": "fetched",
        "pages_fetched": 2,
        "it_label": "IT_RELEVANT",
        "it_score": 9,
        "it_evidence": ["software development (+3)"],
        "primary_email": "info@acmesoft.test",
        "primary_phone": None,
        "email_count": 1,
        "phone_count": 0,
    }
    row.update(overrides)
    return row


def _contact(value: str = "info@acmesoft.test", **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "canonical_id": canonical_contact_id("acmesoft.test", "email", value),
        "company_domain": "acmesoft.test",
        "company_name": "Acme Soft",
        "website_url": "https://acmesoft.test/",
        "source_url": "https://acmesoft.test/contact",
        "contact_type": "email",
        "contact_value": value,
        "is_primary": True,
        "confidence": 0.93,
        "methods": ["mailto_link"],
        "sources": ["https://acmesoft.test/contact"],
        "context": "mailto link",
        "it_label": "IT_RELEVANT",
        "it_score": 9,
        "it_evidence": ["software development (+3)"],
        "fetched_at_utc": T0,
    }
    row.update(overrides)
    return row


@pytest.fixture
def store(tmp_path: Path) -> Any:
    with ContactStore(tmp_path / "contacts.db") as db:
        yield db


def _run(store: ContactStore, run_id: str, when: datetime) -> None:
    store.create_run(run_id, "contacts", when)


def test_pragmas_and_strict_tables(store: ContactStore) -> None:
    assert store.conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert store.conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert store.conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    ddl = store.conn.execute("SELECT sql FROM sqlite_master WHERE name='contacts'").fetchone()[0]
    assert "STRICT" in ddl


def test_upsert_new_unchanged_updated_with_history(store: ContactStore) -> None:
    _run(store, "r1", T0)
    first = store.apply_run_results("r1", T0, [_company()], [_contact()])
    assert first["rows_new"] == 1 and first["companies_new"] == 1

    t1 = T0 + timedelta(days=1)
    _run(store, "r2", t1)
    second = store.apply_run_results("r2", t1, [_company()], [_contact(fetched_at_utc=t1)])
    assert second["rows_unchanged"] == 1 and second["companies_unchanged"] == 1

    t2 = T0 + timedelta(days=2)
    _run(store, "r3", t2)
    third = store.apply_run_results(
        "r3", t2, [_company(it_score=11)], [_contact(confidence=0.97, fetched_at_utc=t2)]
    )
    assert third["rows_updated"] == 1 and third["companies_updated"] == 1
    history = store.fetch_change_history("r3")
    fields = {(h["canonical_id"], h["field_name"]) for h in history}
    assert (_contact()["canonical_id"], "confidence") in fields
    assert ("acmesoft.test", "it_score") in fields
    contact = store.fetch_contacts()[0]
    assert contact["change_status"] == "UPDATED"
    assert contact["confidence"] == pytest.approx(0.97)


def test_contact_requires_company_row(store: ContactStore) -> None:
    _run(store, "r1", T0)
    with pytest.raises(Exception, match="FOREIGN KEY"):
        store.apply_run_results("r1", T0, [], [_contact()])
    assert store.fetch_contacts(active_only=False) == []


def test_misses_delist_only_completed_domains(store: ContactStore) -> None:
    _run(store, "r1", T0)
    store.apply_run_results(
        "r1", T0, [_company()], [_contact(), _contact("sales@acmesoft.test", is_primary=False)]
    )
    sales_id = _contact("sales@acmesoft.test")["canonical_id"]
    info_id = _contact()["canonical_id"]

    # Capped/failed crawl: domain not completed, nothing changes.
    counts = store.apply_misses(
        "r1",
        observed_contact_ids={info_id},
        completed_domains=set(),
        all_domains={"acmesoft.test"},
        full_run=True,
        now_utc=T0,
    )
    assert counts["contacts_marked_missing"] == 0

    for step in (1, 2):
        counts = store.apply_misses(
            "r1",
            observed_contact_ids={info_id},
            completed_domains={"acmesoft.test"},
            all_domains={"acmesoft.test"},
            full_run=True,
            delist_after_misses=2,
            now_utc=T0 + timedelta(days=step),
        )
    assert counts["contacts_delisted"] == 1
    active = {c["canonical_id"] for c in store.fetch_contacts()}
    assert active == {info_id}
    delisted = [c for c in store.fetch_contacts(active_only=False) if c["canonical_id"] == sales_id]
    assert delisted[0]["change_status"] == "DELISTED"


def test_dead_letter_and_quarantine(store: ContactStore) -> None:
    _run(store, "r1", T0)
    store.add_dead_letter("https://deadsite.test/", 404, "HTTP 404", T0, run_id="r1")
    store.add_dead_letter("https://deadsite.test/", 410, "HTTP 410", T0, run_id="r1")
    dead = store.fetch_dead_letters()
    assert len(dead) == 1 and dead[0]["http_status"] == 410
    store.add_quarantine("r1", None, "catalog_skipped: missing_website", {"a": 1}, T0)
    assert store.fetch_quarantine("r1")[0]["error_reason"] == "catalog_skipped: missing_website"


def test_run_baseline_uses_successful_runs(store: ContactStore) -> None:
    _run(store, "r1", T0)
    store.finish_run("r1", "success", T0, contacts_clean=10)
    _run(store, "r2", T0)
    store.finish_run("r2", "aborted_gate", T0, contacts_clean=1)
    assert store.get_run_baseline("contacts", now_utc=T0 + timedelta(hours=1)) == 10.0
    assert store.get_run_baseline("contacts", now_utc=T0 + timedelta(days=9)) is None
