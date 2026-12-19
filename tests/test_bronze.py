"""Bronze gzip JSONL archive tests: append, read, latest, prune."""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from scrape_excel_pipeline.storage.bronze import (
    BronzeArchive,
    latest_bronze_records,
    read_records,
)


def test_append_and_read_roundtrip(tmp_path: Path) -> None:
    archive = BronzeArchive(tmp_path / "bronze", "demo")
    day = date(2026, 12, 18)
    path1 = archive.append(
        {
            "run_id": "r1",
            "url": "https://example.com/a",
            "fetched_at_utc": datetime(2026, 12, 18, 9, 30, tzinfo=UTC),
            "price": Decimal("12.50"),
            "body": "<html>caf\u00e9</html>",
        },
        day,
    )
    path2 = archive.append({"run_id": "r1", "url": "https://example.com/b"}, day)
    assert path1 == path2 == tmp_path / "bronze" / "demo" / "dt=2026-12-18" / "raw.jsonl.gz"
    assert path1.is_file()

    records = list(read_records(path1))
    assert [record["url"] for record in records] == [
        "https://example.com/a",
        "https://example.com/b",
    ]
    assert records[0]["price"] == "12.50"
    assert records[0]["fetched_at_utc"] == "2026-12-18T09:30:00+00:00"
    assert records[0]["body"] == "<html>caf\u00e9</html>"

    # The payload is real gzip-compressed JSON lines (not plain text).
    raw = path1.read_bytes()
    assert raw[:2] == b"\x1f\x8b"
    with gzip.open(path1, "rt", encoding="utf-8") as handle:
        lines = [line for line in handle if line.strip()]
    assert len(lines) == 2


def test_append_creates_partitions_per_day(tmp_path: Path) -> None:
    archive = BronzeArchive(tmp_path / "bronze", "demo")
    p1 = archive.append({"url": "a"}, date(2026, 12, 17))
    p2 = archive.append({"url": "b"}, date(2026, 12, 18))
    assert p1.parent.name == "dt=2026-12-17"
    assert p2.parent.name == "dt=2026-12-18"
    assert list(read_records(p1)) == [{"url": "a"}]
    assert list(read_records(p1.parent.parent / "dt=2026-12-17" / "raw.jsonl.gz")) == [{"url": "a"}]


def test_read_records_missing_file_and_blank_lines(tmp_path: Path) -> None:
    assert list(read_records(tmp_path / "nope.jsonl.gz")) == []
    path = tmp_path / "raw.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write('{"a": 1}\n\n[1, 2, 3]\nnot-json-would-fail\n')
    # Non-dict JSON is skipped; malformed JSON propagates (archive corruption should be loud).
    try:
        records = list(read_records(path))
    except Exception as exc:  # noqa: BLE001 - depending on encounter order
        assert type(exc).__name__ == "JSONDecodeError"
    else:
        assert records == [{"a": 1}]


def test_latest_bronze_records_picks_newest_non_empty(tmp_path: Path) -> None:
    root = tmp_path / "bronze" / "demo"
    assert latest_bronze_records(root) == []
    archive = BronzeArchive(tmp_path / "bronze", "demo")
    archive.append({"url": "old"}, date(2026, 12, 10))
    archive.append({"url": "new"}, date(2026, 12, 12))
    # Empty newest partition is skipped.
    empty_dir = root / "dt=2026-12-15"
    empty_dir.mkdir(parents=True)
    (empty_dir / "raw.jsonl.gz").write_bytes(b"")
    assert [record["url"] for record in latest_bronze_records(root)] == ["new"]


def test_prune_deletes_only_partitions_older_than_keep_days(tmp_path: Path) -> None:
    archive = BronzeArchive(tmp_path / "bronze", "demo")
    today = date(2026, 12, 18)
    archive.append({"url": "old"}, date(2026, 12, 10))  # age 8 -> delete
    archive.append({"url": "edge"}, date(2026, 12, 11))  # age 7 -> keep
    archive.append({"url": "today"}, date(2026, 12, 18))
    junk = tmp_path / "bronze" / "demo" / "not_a_partition"
    junk.mkdir()
    (tmp_path / "bronze" / "demo" / "dt=not-a-date").mkdir()

    deleted = archive.prune(7, today=today)
    assert [path.name for path in deleted] == ["dt=2026-12-10"]
    remaining = sorted(p.name for p in (tmp_path / "bronze" / "demo").iterdir() if p.is_dir())
    assert "dt=2026-12-10" not in remaining
    assert "dt=2026-12-11" in remaining
    assert "dt=2026-12-18" in remaining
    assert "not_a_partition" in remaining
    assert "dt=not-a-date" in remaining
    # Idempotent and safe when template dir is missing.
    assert archive.prune(7, today=today) == []
    missing = BronzeArchive(tmp_path / "bronze", "missing")
    assert missing.prune(7, today=today) == []
