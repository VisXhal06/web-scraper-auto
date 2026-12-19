"""Append-only gzip JSONL Bronze archive with date-partitioned retention."""

from __future__ import annotations

import gzip
import json
import shutil
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

PARTITION_RE = r"^dt=\d{4}-\d{2}-\d{2}$"


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        if isinstance(value, datetime):
            dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
            return dt.astimezone(UTC).isoformat()
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (set, tuple)):
        return list(value)
    return str(value)


class BronzeArchive:
    """Raw fetched payloads partitioned as ``<root>/<template>/dt=YYYY-MM-DD/raw.jsonl.gz``."""

    def __init__(self, bronze_root: Path, template_name: str) -> None:
        self.bronze_root = Path(bronze_root)
        self.template_name = template_name
        self.template_dir = self.bronze_root / template_name

    def append(self, record: dict[str, Any], run_date: date) -> Path:
        partition = self.template_dir / f"dt={run_date.isoformat()}"
        partition.mkdir(parents=True, exist_ok=True)
        path = partition / "raw.jsonl.gz"
        line = json.dumps(record, ensure_ascii=False, default=_json_default, separators=(",", ":"))
        with gzip.open(path, "at", encoding="utf-8", newline="\n") as handle:
            handle.write(line + "\n")
        return path

    def prune(self, keep_days: int, today: date | None = None) -> list[Path]:
        """Delete ``dt=`` partitions strictly older than ``keep_days`` days."""
        if not self.template_dir.is_dir():
            return []
        current = today or datetime.now(UTC).date()
        deleted: list[Path] = []
        for child in sorted(self.template_dir.iterdir(), key=lambda p: p.name):
            if not child.is_dir() or not child.name.startswith("dt="):
                continue
            raw_date = child.name[3:]
            try:
                partition_date = date.fromisoformat(raw_date)
            except ValueError:
                continue
            age_days = (current - partition_date).days
            if age_days > keep_days:
                shutil.rmtree(child, ignore_errors=True)
                deleted.append(child)
        return deleted


def read_records(path: Path) -> Iterator[dict[str, Any]]:
    """Yield raw records from one gzip JSONL file; missing file yields nothing."""
    if not path.exists():
        return
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped:
                continue
            record = json.loads(stripped)
            if isinstance(record, dict):
                yield record


def latest_bronze_records(template_root: Path) -> list[dict[str, Any]]:
    """Read the newest non-empty ``dt=*/raw.jsonl.gz`` under a template Bronze folder."""
    root = Path(template_root)
    if not root.is_dir():
        return []
    candidates = sorted(
        root.glob("dt=*/raw.jsonl.gz"),
        key=lambda p: (p.parent.name, p.stat().st_mtime),
    )
    for path in reversed(candidates):
        try:
            if path.stat().st_size == 0:
                continue
        except OSError:
            continue
        records = list(read_records(path))
        if records:
            return records
    return []


__all__ = [
    "BronzeArchive",
    "latest_bronze_records",
    "read_records",
    "timedelta",
]
