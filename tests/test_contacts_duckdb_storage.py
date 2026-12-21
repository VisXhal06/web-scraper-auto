"""DuckDBContactStore: lifecycle, SQLite parity, constraints, transaction rollback."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from scrape_excel_pipeline.contacts.models import canonical_contact_id
from scrape_excel_pipeline.contacts.repository import ContactRepository
from scrape_excel_pipeline.contacts.storage import ContactStore
from scrape_excel_pipeline.contacts.storage_duckdb import DuckDBContactStore

T0 = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
T1 = T0 + timedelta(days=1)
T2 = T0 + timedelta(days=2)
T3 = T0 + timedelta(days=3)
T4 = T0 + timedelta(days=4)


def _company(domain: str = "alpha.test", **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "domain": domain,
        "company_name": "Alpha Soft" if domain == "alpha.test" else "Beta Cafe",
        "website_url": f"https://{domain}/",
        "source_url": f"https://{domain}/",
        "crawl_status": "fetched",
        "pages_fetched": 2,
        "it_label": "IT_RELEVANT",
        "it_score": 9,
        "it_evidence": ["software development (+3)"],
        "primary_email": f"info@{domain}",
        "primary_phone": None,
        "email_count": 1,
        "phone_count": 0,
    }
    row.update(overrides)
    return row


def _contact(
    domain: str, value: str, *, contact_type: str = "email", **overrides: Any
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "canonical_id": canonical_contact_id(domain, contact_type, value),
        "company_domain": domain,
        "company_name": "Alpha Soft" if domain == "alpha.test" else "Beta Cafe",
        "website_url": f"https://{domain}/",
        "source_url": f"https://{domain}/contact",
        "contact_type": contact_type,
        "contact_value": value,
        "is_primary": True,
        "confidence": 0.9,
        "methods": ["mailto_link"] if contact_type == "email" else ["tel_link"],
        "sources": [f"https://{domain}/contact"],
        "context": "contact page",
        "it_label": "IT_RELEVANT",
        "it_score": 9,
        "it_evidence": ["software development (+3)"],
        "fetched_at_utc": T0,
    }
    row.update(overrides)
    return row


def _cid(domain: str, value: str, contact_type: str = "email") -> str:
    return canonical_contact_id(domain, contact_type, value)


def _exercise(store: ContactRepository) -> dict[str, Any]:
    """Run one identical multi-run scenario against any contacts store."""
    info_id = _cid("alpha.test", "info@alpha.test")
    sales_id = _cid("alpha.test", "sales@alpha.test")
    phone_id = _cid("alpha.test", "+912240001234", "phone")
    support_id = _cid("alpha.test", "support@alpha.test")
    hello_id = _cid("beta.test", "hello@beta.test")

    store.create_run("r1", "contacts", T0, config={"case": "parity"})
    first = store.apply_run_results(
        "r1",
        T0,
        [_company("alpha.test"), _company("beta.test", crawl_status="partial")],
        [
            _contact("alpha.test", "info@alpha.test", confidence=0.92),
            _contact("alpha.test", "sales@alpha.test", is_primary=False, confidence=0.8),
            _contact("alpha.test", "+912240001234", contact_type="phone", confidence=0.85),
            _contact("beta.test", "hello@beta.test", confidence=0.7),
        ],
    )
    store.add_quarantine("r1", None, "catalog_skipped: missing_website", {"b": 2, "a": 1}, T0)
    store.add_quarantine("r1", "https://alpha.test/contact", "invalid", "raw-string", T0)
    store.add_dead_letter("https://dead.test/", 404, "HTTP 404", T0, run_id="r1")
    store.add_dead_letter(
        "https://dead.test/", 410, "HTTP 410", T0 + timedelta(minutes=1), run_id="r1"
    )
    store.add_dead_letter(
        "https://other.test/", None, "network", T0 + timedelta(minutes=2), run_id="r1"
    )
    store.finish_run(
        "r1",
        "success",
        T0 + timedelta(minutes=5),
        companies_total=2,
        companies_fetched=2,
        contacts_clean=10,
        rows_new=4,
        rows_quarantined=2,
    )

    store.create_run("bad", "contacts", T0 + timedelta(minutes=10))
    store.finish_run(
        "bad",
        "aborted_gate",
        T0 + timedelta(minutes=11),
        contacts_clean=999,
        gate_reason="Quality gate failed",
    )
    store.create_run("open", "contacts", T0 + timedelta(minutes=12))

    store.create_run("r2", "contacts", T1)
    second = store.apply_run_results(
        "r2",
        T1,
        [_company("alpha.test", it_score=10), _company("beta.test", crawl_status="partial")],
        [
            _contact("alpha.test", "info@alpha.test", confidence=0.92, fetched_at_utc=T1),
            _contact(
                "alpha.test",
                "sales@alpha.test",
                is_primary=False,
                confidence=0.95,
                fetched_at_utc=T1,
            ),
            _contact(
                "alpha.test",
                "+912240001234",
                contact_type="phone",
                confidence=0.85,
                fetched_at_utc=T1,
            ),
            _contact("beta.test", "hello@beta.test", confidence=0.7, fetched_at_utc=T1),
            _contact("alpha.test", "support@alpha.test", confidence=0.88, fetched_at_utc=T1),
        ],
    )
    store.add_quarantine("r2", None, "catalog_skipped: duplicate_domain", {"x": 1}, T1)
    store.finish_run(
        "r2",
        "success",
        T1 + timedelta(minutes=5),
        companies_total=2,
        companies_fetched=2,
        contacts_clean=6,
        rows_new=1,
        rows_updated=1,
        rows_unchanged=3,
    )

    store.create_run("r3", "contacts", T2)
    observed = {info_id, phone_id, support_id}
    miss1 = store.apply_misses(
        "r3",
        observed_contact_ids=observed,
        completed_domains={"alpha.test"},
        all_domains={"alpha.test", "beta.test"},
        full_run=True,
        delist_after_misses=2,
        now_utc=T2,
    )
    miss2 = store.apply_misses(
        "r3",
        observed_contact_ids=observed,
        completed_domains={"alpha.test"},
        all_domains={"alpha.test"},
        full_run=True,
        delist_after_misses=2,
        now_utc=T2 + timedelta(hours=1),
    )
    miss3 = store.apply_misses(
        "r3",
        observed_contact_ids=observed,
        completed_domains={"alpha.test"},
        all_domains={"alpha.test"},
        full_run=True,
        delist_after_misses=2,
        now_utc=T3,
    )
    store.finish_run(
        "r3",
        "success",
        T3 + timedelta(minutes=5),
        contacts_clean=8,
        rows_delisted=2,
    )

    store.create_run("r4", "contacts", T4)
    status_company = store.upsert_company(
        _company("beta.test", crawl_status="partial", it_score=4),
        run_id="r4",
        observed_at_utc=T4,
    )
    status_contact = store.upsert_contact(
        _contact("beta.test", "hello@beta.test", confidence=0.75, fetched_at_utc=T4),
        run_id="r4",
        observed_at_utc=T4,
    )
    store.finish_run("r4", "success", T4 + timedelta(minutes=5), contacts_clean=4)

    baseline_now = T4 + timedelta(hours=1)
    return {
        "first": first,
        "second": second,
        "miss1": miss1,
        "miss2": miss2,
        "miss3": miss3,
        "status_company": status_company,
        "status_contact": status_contact,
        "contacts_active": store.fetch_contacts(),
        "contacts_all": store.fetch_contacts(active_only=False),
        "companies_active": store.fetch_companies(),
        "companies_all": store.fetch_companies(active_only=False),
        "history_all": store.fetch_change_history(),
        "history_r1": store.fetch_change_history("r1"),
        "history_r2": store.fetch_change_history("r2"),
        "history_r3": store.fetch_change_history("r3"),
        "history_r4": store.fetch_change_history("r4"),
        "quarantine_all": store.fetch_quarantine(),
        "quarantine_r1": store.fetch_quarantine("r1"),
        "dead": store.fetch_dead_letters(),
        "run_r1": store.fetch_run("r1"),
        "run_r3": store.fetch_run("r3"),
        "run_missing": store.fetch_run("nope"),
        "baseline_all": store.get_run_baseline("contacts", now_utc=baseline_now),
        "baseline_excl_r2": store.get_run_baseline(
            "contacts", exclude_run_id="r2", now_utc=baseline_now
        ),
        "baseline_excl_r4": store.get_run_baseline(
            "contacts", exclude_run_id="r4", now_utc=baseline_now
        ),
        "baseline_old": store.get_run_baseline("contacts", now_utc=T4 + timedelta(days=8)),
        "ids": {
            "info": info_id,
            "sales": sales_id,
            "phone": phone_id,
            "support": support_id,
            "hello": hello_id,
        },
    }


def test_duckdb_matches_sqlite_across_full_scenario(tmp_path: Path) -> None:
    with ContactStore(tmp_path / "sqlite" / "contacts.db") as sqlite_store:
        expected = _exercise(sqlite_store)
    with DuckDBContactStore(tmp_path / "duckdb" / "contacts.duckdb") as duck_store:
        actual = _exercise(duck_store)

    assert actual == expected
    assert actual["first"] == {
        "companies_new": 2,
        "companies_updated": 0,
        "companies_unchanged": 0,
        "rows_new": 4,
        "rows_updated": 0,
        "rows_unchanged": 0,
    }
    assert actual["second"] == {
        "companies_new": 0,
        "companies_updated": 1,
        "companies_unchanged": 1,
        "rows_new": 1,
        "rows_updated": 1,
        "rows_unchanged": 3,
    }
    assert actual["miss1"] == {
        "contacts_marked_missing": 1,
        "contacts_delisted": 0,
        "companies_marked_missing": 0,
        "companies_delisted": 0,
    }
    assert actual["miss2"] == {
        "contacts_marked_missing": 2,
        "contacts_delisted": 1,
        "companies_marked_missing": 1,
        "companies_delisted": 0,
    }
    assert actual["miss3"] == {
        "contacts_marked_missing": 1,
        "contacts_delisted": 1,
        "companies_marked_missing": 1,
        "companies_delisted": 1,
    }
    assert actual["status_company"] == "UPDATED"
    assert actual["status_contact"] == "UPDATED"
    ids = actual["ids"]
    assert [c["canonical_id"] for c in actual["contacts_active"]] == [
        ids["info"],
        ids["support"],
        ids["phone"],
        ids["hello"],
    ]
    assert [c["canonical_id"] for c in actual["contacts_all"]] == [
        ids["info"],
        ids["support"],
        ids["sales"],
        ids["phone"],
        ids["hello"],
    ]
    assert {c["domain"]: c["is_active"] for c in actual["companies_all"]} == {
        "alpha.test": True,
        "beta.test": True,
    }
    assert actual["history_r3"]
    assert {(h["canonical_id"], h["change_type"]) for h in actual["history_r3"]} == {
        (ids["sales"], "DELISTED"),
        (ids["hello"], "DELISTED"),
        ("beta.test", "DELISTED"),
    }
    assert actual["baseline_all"] == 7.0
    assert actual["baseline_excl_r2"] == 8.0
    assert actual["baseline_excl_r4"] == 8.0
    assert actual["baseline_old"] is None
    dead = actual["dead"]
    assert [(d["url"], d["http_status"]) for d in dead] == [
        ("https://dead.test/", 410),
        ("https://other.test/", None),
    ]
    assert actual["run_r1"] is not None and actual["run_r1"]["status"] == "success"
    assert actual["run_missing"] is None


def test_duckdb_persists_across_reopen_and_continues_sequences(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "duckdb" / "contacts.duckdb"
    history_company = _company("alpha.test")
    with DuckDBContactStore(str(path)) as store:
        assert isinstance(store, ContactRepository)
        store.create_run("r1", "contacts", T0, config={"note": "persist"})
        counts = store.apply_run_results(
            "r1", T0, [history_company], [_contact("alpha.test", "info@alpha.test")]
        )
        assert counts["rows_new"] == 1
        store.add_quarantine("r1", None, "skip", {"x": 1}, T0)
        store.add_quarantine("r1", "https://alpha.test/", "skip2", "raw", T0)
        store.add_dead_letter("https://dead.test/", 404, "gone", T0, run_id="r1")
        store.finish_run("r1", "success", T0 + timedelta(minutes=1), contacts_clean=1, rows_new=1)
    assert path.is_file()
    assert sorted(p.name for p in path.parent.iterdir()) == ["contacts.duckdb"]

    with DuckDBContactStore(path) as reopened:
        reopened.initialize()  # idempotent on an existing database
        assert reopened.fetch_run("r1") == {
            "run_id": "r1",
            "template_name": "contacts",
            "started_at_utc": T0,
            "finished_at_utc": T0 + timedelta(minutes=1),
            "status": "success",
            "companies_total": 0,
            "companies_fetched": 0,
            "companies_failed": 0,
            "contacts_clean": 1,
            "rows_new": 1,
            "rows_updated": 0,
            "rows_unchanged": 0,
            "rows_quarantined": 0,
            "rows_delisted": 0,
            "gate_reason": None,
        }
        assert [c["contact_value"] for c in reopened.fetch_contacts()] == ["info@alpha.test"]
        assert [c["domain"] for c in reopened.fetch_companies()] == ["alpha.test"]
        assert [d["url"] for d in reopened.fetch_dead_letters()] == ["https://dead.test/"]
        assert [q["error_reason"] for q in reopened.fetch_quarantine("r1")] == ["skip", "skip2"]
        quarantine_ids = [
            row[0]
            for row in reopened.conn.execute("SELECT id FROM quarantine_log ORDER BY id").fetchall()
        ]
        assert quarantine_ids == [1, 2]

        reopened.create_run("r2", "contacts", T1)
        reopened.upsert_contact(
            _contact("alpha.test", "info@alpha.test", confidence=0.99, fetched_at_utc=T1),
            run_id="r2",
            observed_at_utc=T1,
        )
        t1_later = T1 + timedelta(hours=1)
        reopened.create_run("r3", "contacts", t1_later)
        reopened.upsert_contact(
            _contact("alpha.test", "info@alpha.test", confidence=0.95, fetched_at_utc=t1_later),
            run_id="r3",
            observed_at_utc=t1_later,
        )
        reopened.add_quarantine("r2", None, "skip3", {"y": 2}, T1)
        history_ids = [
            row[0]
            for row in reopened.conn.execute("SELECT id FROM change_history ORDER BY id").fetchall()
        ]
        assert history_ids == [1, 2]
        quarantine_ids = [
            row[0]
            for row in reopened.conn.execute("SELECT id FROM quarantine_log ORDER BY id").fetchall()
        ]
        assert quarantine_ids == [1, 2, 3]
        assert [h["run_id"] for h in reopened.fetch_change_history()] == ["r2", "r3"]


def test_duckdb_store_has_no_sqlite_artifacts(tmp_path: Path) -> None:
    path = tmp_path / "duck" / "contacts.duckdb"
    with DuckDBContactStore(path) as store:
        assert isinstance(store, ContactRepository)
        tables = {
            row[0]
            for row in store.conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()
        }
        assert {
            "meta",
            "runs",
            "companies",
            "contacts",
            "change_history",
            "quarantine_log",
            "dead_letter_queue",
        } <= tables
        with pytest.raises(duckdb.Error):
            store.conn.execute("PRAGMA journal_mode").fetchall()
        with pytest.raises(duckdb.Error):
            store.conn.execute("SELECT * FROM duckdb_missing_table").fetchall()
        assert store.conn.execute("SELECT count(*) FROM duckdb_tables()").fetchone()[0] == 7
    assert path.read_bytes()[:16] != b"SQLite format 3\x00"
    assert not path.with_name("contacts.db").exists()
    assert sorted(p.name for p in path.parent.iterdir()) == ["contacts.duckdb"]


def test_duckdb_fk_violation_rolls_back_whole_transaction(tmp_path: Path) -> None:
    with DuckDBContactStore(tmp_path / "contacts.duckdb") as store:
        store.create_run("r1", "contacts", T0)
        with pytest.raises(duckdb.Error, match=r"(?i)foreign key"):
            store.apply_run_results(
                "r1",
                T0,
                [_company("alpha.test")],
                [_contact("missing.test", "info@missing.test")],
            )
        assert store.fetch_companies(active_only=False) == []
        assert store.fetch_contacts(active_only=False) == []
        assert store.fetch_change_history() == []

        counts = store.apply_run_results(
            "r1",
            T0,
            [_company("alpha.test")],
            [_contact("alpha.test", "info@alpha.test")],
        )
        assert counts["companies_new"] == 1
        assert counts["rows_new"] == 1
        with pytest.raises(duckdb.Error, match=r"(?i)foreign key"):
            store.upsert_contact(
                _contact("missing.test", "info@missing.test"),
                run_id="r1",
                observed_at_utc=T0,
            )
        assert [c["company_domain"] for c in store.fetch_contacts()] == ["alpha.test"]


def test_duckdb_check_constraints_reject_invalid_values(tmp_path: Path) -> None:
    with DuckDBContactStore(tmp_path / "contacts.duckdb") as store:
        store.create_run("r1", "contacts", T0)
        with pytest.raises(duckdb.Error, match=r"(?i)check constraint"):
            store.finish_run("r1", "bogus", T0)
        run = store.fetch_run("r1")
        assert run is not None and run["status"] == "running"

        with pytest.raises(duckdb.Error, match=r"(?i)check constraint"):
            store.apply_run_results(
                "r1",
                T0,
                [_company("alpha.test"), _company("beta.test", crawl_status="bogus")],
                [],
            )
        assert store.fetch_companies(active_only=False) == []

        with pytest.raises(duckdb.Error, match=r"(?i)check constraint"):
            store.apply_run_results(
                "r1",
                T0,
                [_company("alpha.test")],
                [_contact("alpha.test", "info@alpha.test", contact_type="fax")],
            )
        assert store.fetch_companies(active_only=False) == []
        assert store.fetch_contacts(active_only=False) == []
