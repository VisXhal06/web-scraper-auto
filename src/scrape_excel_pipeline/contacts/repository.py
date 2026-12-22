"""Storage repository protocol shared by the contacts store backends."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class ContactRepository(Protocol):
    """Storage surface used by the contacts runner and Gold export."""

    def initialize(self) -> None: ...

    def close(self) -> None: ...

    def acquire_run_lock(
        self,
        run_id: str,
        *,
        now_utc: datetime,
        ttl_hours: float,
        owner: str | None = None,
    ) -> dict[str, str]: ...

    def renew_run_lock(self, run_id: str, *, now_utc: datetime, ttl_hours: float) -> datetime: ...

    def release_run_lock(self, run_id: str) -> bool: ...

    def read_run_lock(self) -> dict[str, str] | None: ...

    def apply_retention(
        self,
        *,
        now_utc: datetime,
        dead_letter_days: int,
        change_history_days: int,
        quarantine_days: int,
        delisted_days: int,
        runs_days: int,
        baseline_days: int = 7,
        vacuum_days: int = 7,
    ) -> dict[str, int]: ...

    def create_run(
        self,
        run_id: str,
        template_name: str,
        started_at_utc: datetime,
        config: dict[str, Any] | None = None,
    ) -> None: ...

    def finish_run(
        self,
        run_id: str,
        status: str,
        finished_at_utc: datetime,
        *,
        companies_total: int = 0,
        companies_fetched: int = 0,
        companies_failed: int = 0,
        contacts_clean: int = 0,
        rows_new: int = 0,
        rows_updated: int = 0,
        rows_unchanged: int = 0,
        rows_quarantined: int = 0,
        rows_delisted: int = 0,
        gate_reason: str | None = None,
    ) -> None: ...

    def add_quarantine(
        self,
        run_id: str,
        source_url: str | None,
        error_reason: str,
        raw_payload: dict[str, Any] | str,
        logged_at_utc: datetime,
    ) -> None: ...

    def add_dead_letter(
        self,
        url: str,
        http_status: int | None,
        error_message: str,
        failed_at_utc: datetime,
        *,
        run_id: str | None = None,
    ) -> None: ...

    def apply_run_results(
        self,
        run_id: str,
        observed_at_utc: datetime,
        companies: Sequence[dict[str, Any]],
        contacts: Sequence[dict[str, Any]],
    ) -> dict[str, int]: ...

    def apply_misses(
        self,
        run_id: str,
        *,
        observed_contact_ids: set[str],
        completed_domains: set[str],
        all_domains: set[str],
        full_run: bool,
        delist_after_misses: int = 2,
        now_utc: datetime,
    ) -> dict[str, int]: ...

    def get_run_baseline(
        self,
        template_name: str,
        days: int = 7,
        exclude_run_id: str | None = None,
        *,
        now_utc: datetime | None = None,
    ) -> float | None: ...

    def fetch_contacts(self, active_only: bool = True) -> list[dict[str, Any]]: ...

    def fetch_companies(self, active_only: bool = True) -> list[dict[str, Any]]: ...

    def fetch_change_history(self, run_id: str | None = None) -> list[dict[str, Any]]: ...

    def fetch_quarantine(self, run_id: str | None = None) -> list[dict[str, Any]]: ...

    def fetch_dead_letters(self) -> list[dict[str, Any]]: ...

    def fetch_run(self, run_id: str) -> dict[str, Any] | None: ...

    def upsert_company(
        self, row: dict[str, Any], *, run_id: str | None, observed_at_utc: datetime
    ) -> str: ...

    def upsert_contact(
        self, row: dict[str, Any], *, run_id: str | None, observed_at_utc: datetime
    ) -> str: ...


__all__ = ["ContactRepository"]
