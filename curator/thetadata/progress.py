"""Resumable ``theta.progress`` queue.

Statuses are ``pending``, ``running``, ``done``, ``failed``, and ``empty``.
``done`` and ``empty`` are finished: a later plan does not rewrite them and
does not put them back on the queue. ``failed`` is requeued. ``running`` rows
older than the stale window return to ``pending`` on resume.

Claiming is ``UPDATE ... WHERE status = 'pending' ... FOR UPDATE SKIP LOCKED
RETURNING``, so two worker processes cannot take the same row. The default
order is the newest session first, and within a session the shorter bar
first: ``date DESC, interval_s ASC NULLS LAST, expiration DESC, dataset
DESC``. A 1-minute chain is claimed before a 15-minute chain, and a daily
row (no interval) sorts last. ``oldest`` keeps that interval direction:
``date ASC, interval_s ASC NULLS LAST, expiration ASC, dataset ASC``. It is
not the reverse of newest. ``ix_progress_claim`` is still
``(date, expiration, dataset)``; the sort of a few hundred pending rows is
applied after ``RETURNING``. Postgres does not keep ``ORDER BY`` in
``RETURNING``.
``unfinished_dates`` is one ``SELECT DISTINCT`` of sessions that still have a
pending, running, or failed row. Requeue and touch each run as one
``UPDATE ... FROM (VALUES ...)`` per chunk of 1000 jobs, still guarded by the
row's current status. A failed row stores sanitized failure text
in ``error`` and clears it when the job is requeued or finished. The
in-memory store uses one lock around the same transitions for tests and for
a plan that has no database URL. CI does not open Postgres.
"""

from __future__ import annotations

import threading
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Protocol

from sqlalchemy import Column, Date, Integer, SmallInteger, String, table, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.sql.dml import Insert

from curator.thetadata.config import THETA_SCHEMA
from curator.thetadata.identity import calendar_dte
from curator.thetadata.jobs import DATASET_NAMES, SYMBOL_SPXW, PlanJob, decode_covered, encode_covered
from curator.thetadata.partitions import quote_ident

PENDING = "pending"
RUNNING = "running"
DONE = "done"
FAILED = "failed"
EMPTY = "empty"
STATUSES = frozenset({PENDING, RUNNING, DONE, FAILED, EMPTY})
FINISHED = frozenset({DONE, EMPTY})

# Backfill claims the latest session first. ``oldest`` is the forward scan.
ORDER_NEWEST = "newest"
ORDER_OLDEST = "oldest"
CLAIM_ORDERS = frozenset({ORDER_NEWEST, ORDER_OLDEST})

# A worker that died mid-request leaves ``running``. Resume returns those rows
# to ``pending`` once they are at least this old. A live worker stays running.
STALE_RUNNING_AFTER = timedelta(hours=1)

_SCHEMA = quote_ident(THETA_SCHEMA)
_INSERT_BATCH = 1000
_PROGRESS = table(
    "progress",
    Column("dataset", String),
    Column("date", Date),
    Column("expiration", Date),
    Column("status", String),
    Column("row_count", Integer),
    Column("interval_s", SmallInteger),
    Column("covered", String),
    schema=THETA_SCHEMA,
)


class ProgressError(ValueError):
    """A progress row or status is not usable."""


@dataclass(frozen=True)
class ProgressSnapshot:
    """One stored progress row, without the database URL.

    Args:
        status: Current status.
        interval_s: Stored bar length, or ``None`` for a daily dataset.
        row_count: Rows last recorded for the job.
        updated_at: Last status change, timezone-aware.
    """

    status: str
    interval_s: int | None
    row_count: int
    updated_at: datetime


@dataclass(frozen=True)
class RangeCensus:
    """How many progress rows in one session range sit in each status.

    Args:
        pending: Rows waiting to be claimed.
        running: Rows a worker currently holds.
        done: Rows that stored at least one fact.
        failed: Rows the last attempt could not finish.
        empty: Rows the terminal had no rows for, or whose strike window was empty.
    """

    pending: int = 0
    running: int = 0
    done: int = 0
    failed: int = 0
    empty: int = 0


@dataclass(frozen=True)
class StoredJob:
    """One progress row the planner can coalesce.

    Args:
        dataset: Dataset name.
        trade_date: Session date.
        expiration: Progress-key expiration. For a bulk row this is the latest
            expiration in ``covered``.
        status: Current status.
        interval_s: Stored bar length, or ``None`` for a daily dataset.
        covered: Expirations a bulk row stands for. ``None`` is one expiration.
    """

    dataset: str
    trade_date: date
    expiration: date
    status: str
    interval_s: int | None
    covered: tuple[date, ...] | None = None


@dataclass(frozen=True)
class SyncStats:
    """What one ``sync`` call did.

    Args:
        inserted: New pending rows.
        requeued_failed: Failed rows returned to pending.
        touched: Pending rows whose interval changed.
        skipped_done: Finished rows left alone.
        skipped_empty: Empty rows left alone.
        skipped_pending: Pending rows that already matched.
        skipped_running: Fresh running rows left alone.
        writes: Inserts plus updates. A finished rerun is zero.
    """

    inserted: int = 0
    requeued_failed: int = 0
    touched: int = 0
    skipped_done: int = 0
    skipped_empty: int = 0
    skipped_pending: int = 0
    skipped_running: int = 0
    writes: int = 0

    @property
    def pending(self) -> int:
        """Return how many of the synced jobs are pending afterward.

        Returns:
            Inserted, requeued, touched, and already-pending jobs.
        """
        return self.inserted + self.requeued_failed + self.touched + self.skipped_pending


class ProgressQueue(Protocol):
    """The planner's view of the progress table."""

    def reset_stale(
        self,
        stale_before: datetime,
        *,
        start: date,
        end: date,
        datasets: Sequence[str],
    ) -> int:
        """Return stale running rows in range to pending.

        Args:
            stale_before: Rows last updated before this instant are stale.
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to reset.

        Returns:
            The number of rows changed.
        """
        ...

    def sync(self, jobs: Iterable[PlanJob]) -> SyncStats:
        """Insert missing jobs and requeue failed ones.

        Args:
            jobs: Plan output. Finished keys are not written.

        Returns:
            Counts for this call.
        """
        ...

    def claim(
        self,
        limit: int = 1,
        *,
        start: date | None = None,
        end: date | None = None,
        datasets: Sequence[str] | None = None,
        order: str = ORDER_NEWEST,
    ) -> list[PlanJob]:
        """Move up to ``limit`` pending jobs to running.

        Args:
            limit: Maximum jobs to take.
            start: First session date, inclusive. ``None`` does not filter.
            end: Last session date, inclusive. ``None`` does not filter.
            datasets: Datasets to claim. ``None`` claims every dataset.
            order: ``newest`` (default) or ``oldest``.

        Returns:
            The claimed jobs. Empty when nothing pending matches. ``newest``
            is the latest session, then the later expiration, then the dataset
            name descending. ``oldest`` is session, expiration, dataset ascending.
        """
        ...

    def census(self, *, start: date, end: date, datasets: Sequence[str]) -> RangeCensus:
        """Count rows in a session range by status.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to count.

        Returns:
            One count per status. Missing statuses are zero.
        """
        ...

    def covered_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> Mapping[str, frozenset[date]]:
        """Return the sessions that already have a row for each dataset.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Each requested dataset mapped to the session dates that have at
            least one progress row, whatever the status.
        """
        ...

    def unfinished_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> frozenset[date]:
        """Return sessions that still have pending, running, or failed rows.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Session dates with at least one open row. Done and empty do not
            qualify. A session with no rows is absent.
        """
        ...

    def mark(self, job: PlanJob, status: str, row_count: int, error: str | None = None) -> None:
        """Set the status, row count, and failure text of an existing job.

        Args:
            job: Job identity.
            status: One of the progress statuses.
            row_count: Non-negative row count.
            error: Failure text. Stored only when ``status`` is ``failed``,
                after secrets are removed. Any other status clears it.
        """
        ...

    def stored_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[StoredJob]:
        """Return every progress row in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Stored rows. Order is not significant. ``covered`` is set on bulk rows.
        """
        ...

    def drop_open_rows(self, keys: Sequence[tuple[str, date, date]]) -> int:
        """Delete pending and failed rows for these keys.

        Done, empty, and running rows stay, so a coalesce cannot drop finished
        work or a job a worker is already running.

        Args:
            keys: ``(dataset, trade_date, expiration)`` identities.

        Returns:
            How many rows were deleted.
        """
        ...

    def pending_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[PlanJob]:
        """Return pending jobs in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Pending jobs ordered by session, expiration, then dataset.
        """
        ...

    def set_updated_at(self, job: PlanJob, updated_at: datetime) -> None:
        """Set the row clock. Resume uses it to decide a worker died.

        Args:
            job: Existing job.
            updated_at: Timezone-aware timestamp.
        """
        ...


def classify_job(existing: ProgressSnapshot | None, job: PlanJob) -> str:
    """Decide what a plan should do with one existing row.

    Args:
        existing: Stored row, or ``None`` when the key is new.
        job: Job the planner wants in the queue.

    Returns:
        ``insert``, ``requeue``, ``touch``, ``skip_done``, ``skip_empty``,
        ``skip_pending``, or ``skip_running``.

    Raises:
        ProgressError: The stored status is not one of the five statuses.
    """
    if existing is None:
        return "insert"
    if existing.status == FAILED:
        return "requeue"
    if existing.status == PENDING and existing.interval_s != job.interval_s:
        return "touch"
    if existing.status == DONE:
        return "skip_done"
    if existing.status == EMPTY:
        return "skip_empty"
    if existing.status == PENDING:
        return "skip_pending"
    if existing.status == RUNNING:
        return "skip_running"
    raise ProgressError("unknown progress status")


def _as_date(value: object) -> date:
    """Return a date from a progress-table value.

    Args:
        value: A ``date`` or ``datetime`` read from ``theta.progress``.

    Returns:
        The calendar date.

    Raises:
        ProgressError: The value is not a date.
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raise ProgressError("progress date is not a date")


def _require_aware(value: datetime) -> datetime:
    """Reject a naive timestamp.

    Args:
        value: Timestamp to check.

    Returns:
        The same timestamp.

    Raises:
        ProgressError: ``value`` has no timezone.
    """
    if value.tzinfo is None:
        raise ProgressError("progress timestamps must be timezone-aware")
    return value


def _require_status(status: str, row_count: int) -> None:
    """Reject an unknown status or a negative row count.

    Args:
        status: Proposed status.
        row_count: Proposed row count.

    Raises:
        ProgressError: The status is unknown or ``row_count`` is negative.
    """
    if status not in STATUSES:
        raise ProgressError("unknown progress status")
    if row_count < 0:
        raise ProgressError("row_count must be >= 0")


def _check_datasets(datasets: Sequence[str]) -> tuple[str, ...]:
    """Return dataset names that are safe to interpolate into SQL.

    Args:
        datasets: Requested datasets.

    Returns:
        The names, in order, without duplicates.

    Raises:
        ProgressError: A name is not one of the SPXW datasets, or the list is empty.
    """
    if not datasets:
        raise ProgressError("at least one dataset is required")
    names: list[str] = []
    for name in datasets:
        if name not in DATASET_NAMES:
            raise ProgressError("unknown dataset")
        if name not in names:
            names.append(name)
    return tuple(names)


def _dataset_in(datasets: Sequence[str]) -> str:
    """Return a SQL ``dataset IN (...)`` fragment.

    Args:
        datasets: Already validated dataset names.

    Returns:
        A fragment such as ``dataset IN ('quotes', 'eod')``.
    """
    quoted = ", ".join(f"'{name}'" for name in datasets)
    return f"dataset IN ({quoted})"


def _job_from_row(
    dataset: str,
    trade_date: date,
    expiration: date,
    interval_s: int | None,
    covered: tuple[date, ...] | None = None,
) -> PlanJob:
    """Build a job from progress columns.

    Args:
        dataset: Dataset name.
        trade_date: Session date.
        expiration: Expiration date.
        interval_s: Stored bar length.
        covered: Expirations a bulk row stands for. ``None`` is one expiration.

    Returns:
        A picklable job. The symbol is SPXW.
    """
    return PlanJob(
        dataset=dataset,
        trade_date=trade_date,
        expiration=_as_date(expiration),
        interval_s=interval_s,
        symbol=SYMBOL_SPXW,
        calendar_dte=calendar_dte(_as_date(trade_date), _as_date(expiration)),
        covered=covered,
    )


def _covered_from(row: Mapping[str, object]) -> tuple[date, ...] | None:
    """Read ``covered`` from a progress row mapping.

    Args:
        row: A claim or listing row. Older fakes omit the column.

    Returns:
        Decoded expirations, or ``None`` when the column is absent or null.
    """
    if "covered" not in row:
        return None
    return decode_covered(row["covered"])


def parse_claim_order(order: str) -> str:
    """Return a claim order.

    Args:
        order: ``newest`` or ``oldest``. Surrounding whitespace is ignored.

    Returns:
        The normalized order.

    Raises:
        ProgressError: The value is not one of those two words. The message
            does not include the value.
    """
    chosen = order.strip().lower()
    if chosen not in CLAIM_ORDERS:
        raise ProgressError("claim order must be newest or oldest")
    return chosen


def claim_rank(
    trade_date: date,
    expiration: date,
    dataset: str,
    interval_s: int | None,
    order: str,
) -> tuple[object, ...]:
    """Return a key that sorts in claim order when ordered ascending.

    Args:
        trade_date: Session date.
        expiration: Expiration date.
        dataset: Dataset name.
        interval_s: Bar length in seconds, or ``None`` for a daily row.
        order: ``newest`` or ``oldest``. Already validated.

    Returns:
        A tuple. ``newest`` puts the later session first, then the shorter
        bar, with a missing interval last, then the later expiration, then
        the dataset name descending. ``oldest`` walks sessions forward and
        does not reverse the interval direction.
    """
    interval_rank: tuple[int, int] = (1, 0) if interval_s is None else (0, interval_s)
    if order == ORDER_NEWEST:
        return (
            -trade_date.toordinal(),
            interval_rank,
            -expiration.toordinal(),
            tuple(-ord(char) for char in dataset),
        )
    return (trade_date.toordinal(), interval_rank, expiration.toordinal(), dataset)


def unfinished_dates_sql(datasets: Sequence[str]) -> str:
    """Return one ``SELECT DISTINCT`` of sessions that are not finished.

    Args:
        datasets: Dataset names. Unknown names are rejected before they can
            be inlined.

    Returns:
        SQL that binds ``:start`` and ``:end`` and returns ``trade_date``.
        A date is included when any requested dataset is pending, running, or
        failed. Done and empty are absent.

    Raises:
        ProgressError: A dataset name is unknown. The message does not include
            the value.
    """
    names = _check_datasets(datasets)
    return f"""
SELECT DISTINCT "date" AS trade_date
FROM {_SCHEMA}.progress
WHERE "date" BETWEEN :start AND :end
  AND {_dataset_in(names)}
  AND status IN ('{PENDING}', '{RUNNING}', '{FAILED}')
"""


def _claim_order_sql(order: str) -> str:
    """Return the ``ORDER BY`` body for one claim.

    Args:
        order: ``newest`` or ``oldest``. Already validated.

    Returns:
        ``"date" DESC, interval_s ASC NULLS LAST, expiration DESC, dataset DESC``
        or the oldest list. The interval direction does not flip, so oldest
        is not a reverse of newest. ``ix_progress_claim`` does not include
        ``interval_s``; the returned rows are sorted again in Python.
    """
    if order == ORDER_NEWEST:
        return '"date" DESC, interval_s ASC NULLS LAST, expiration DESC, dataset DESC'
    return '"date" ASC, interval_s ASC NULLS LAST, expiration ASC, dataset ASC'


def _failure_text(status: str, error: str | None) -> str | None:
    """Return the failure text to store.

    Args:
        status: Progress status being written.
        error: Caller-supplied text. May contain a DSN.

    Returns:
        Sanitized text when ``status`` is ``failed`` and ``error`` is set.
        ``None`` for every other status, which clears a previous failure.
    """
    if status != FAILED or error is None:
        return None
    from curator.thetadata.exceptions import sanitize_text

    return sanitize_text(error)


def claim_sql(
    *,
    start: date | None = None,
    end: date | None = None,
    datasets: Sequence[str] | None = None,
    order: str = ORDER_NEWEST,
) -> str:
    """Return the atomic pending-to-running statement.

    Args:
        start: When set, the statement binds ``:start``.
        end: When set, the statement binds ``:end``.
        datasets: When set, already-validated dataset names are inlined.
        order: ``newest`` (default) or ``oldest``. The value is not inlined;
            it selects a fixed ``ORDER BY`` fragment.

    Returns:
        SQL that locks pending rows with ``FOR UPDATE SKIP LOCKED`` and marks
        the locked rows ``running``. ``:limit`` is always bound. ``newest``
        orders by session date descending so a worker cannot lock an older
        session while a newer one is still pending.

    Raises:
        ProgressError: ``order`` is not ``newest`` or ``oldest``.
    """
    chosen = parse_claim_order(order)
    filters = [f"status = '{PENDING}'"]
    if start is not None:
        filters.append('"date" >= :start')
    if end is not None:
        filters.append('"date" <= :end')
    if datasets is not None:
        filters.append(_dataset_in(datasets))
    where = " AND ".join(filters)
    order_by = _claim_order_sql(chosen)
    return f"""
WITH picked AS (
    SELECT dataset, "date", expiration
    FROM {_SCHEMA}.progress
    WHERE {where}
    ORDER BY {order_by}
    FOR UPDATE SKIP LOCKED
    LIMIT :limit
)
UPDATE {_SCHEMA}.progress AS progress
SET status = '{RUNNING}',
    updated_at = clock_timestamp()
FROM picked
WHERE progress.dataset = picked.dataset
  AND progress."date" = picked."date"
  AND progress.expiration = picked.expiration
RETURNING progress.dataset,
          progress."date" AS trade_date,
          progress.expiration,
          progress.interval_s,
          progress.row_count,
          progress.covered
"""


@dataclass
class _MemoryRow:
    """Mutable progress row held by ``MemoryProgressStore``."""

    dataset: str
    trade_date: date
    expiration: date
    status: str
    interval_s: int | None
    row_count: int
    updated_at: datetime
    error: str | None = None
    covered: tuple[date, ...] | None = None

    def snapshot(self) -> ProgressSnapshot:
        """Return the immutable view used by ``classify_job``.

        Returns:
            Status, interval, row count, and timestamp.
        """
        return ProgressSnapshot(
            status=self.status,
            interval_s=self.interval_s,
            row_count=self.row_count,
            updated_at=self.updated_at,
        )

    def to_job(self) -> PlanJob:
        """Return the picklable job for this row.

        Returns:
            A ``PlanJob`` with calendar DTE filled in.
        """
        return _job_from_row(
            self.dataset,
            self.trade_date,
            self.expiration,
            self.interval_s,
            self.covered,
        )


def _memory_pending(
    row: _MemoryRow,
    *,
    start: date | None,
    end: date | None,
    datasets: frozenset[str] | None,
) -> bool:
    """Return whether a memory row is pending and inside the claim filter.

    Args:
        row: Stored progress row.
        start: First session date, inclusive. ``None`` does not filter.
        end: Last session date, inclusive. ``None`` does not filter.
        datasets: Dataset names. ``None`` allows every dataset.

    Returns:
        True when the row can be claimed.
    """
    if row.status != PENDING:
        return False
    if start is not None and row.trade_date < start:
        return False
    if end is not None and row.trade_date > end:
        return False
    if datasets is not None and row.dataset not in datasets:
        return False
    return True


def _census_from(counts: dict[str, int]) -> RangeCensus:
    """Build a census from a status-to-count map.

    Args:
        counts: Counts keyed by status name. Missing keys are zero.

    Returns:
        The census.
    """
    return RangeCensus(
        pending=counts.get(PENDING, 0),
        running=counts.get(RUNNING, 0),
        done=counts.get(DONE, 0),
        failed=counts.get(FAILED, 0),
        empty=counts.get(EMPTY, 0),
    )


class MemoryProgressStore:
    """Process-local progress table.

    One lock covers reset, sync, claim, and mark, so threads in a test cannot
    claim the same job. This store does not open a connection.
    """

    def __init__(self) -> None:
        """Start with an empty table."""
        self._rows: dict[tuple[str, date, date], _MemoryRow] = {}
        self._lock = threading.Lock()
        self.writes = 0

    def reset_stale(
        self,
        stale_before: datetime,
        *,
        start: date,
        end: date,
        datasets: Sequence[str],
    ) -> int:
        """Return stale running rows in range to pending.

        Args:
            stale_before: Rows last updated before this instant are stale.
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to reset.

        Returns:
            The number of rows changed.
        """
        _require_aware(stale_before)
        allowed = set(_check_datasets(datasets))
        changed = 0
        now = datetime.now(timezone.utc)
        with self._lock:
            for row in self._rows.values():
                if row.dataset not in allowed or row.trade_date < start or row.trade_date > end:
                    continue
                if row.status == RUNNING and row.updated_at < stale_before:
                    row.status = PENDING
                    row.updated_at = now
                    changed += 1
            self.writes += changed
        return changed

    def sync(self, jobs: Iterable[PlanJob]) -> SyncStats:
        """Insert missing jobs and requeue failed ones.

        Args:
            jobs: Plan output. Finished keys are not written.

        Returns:
            Counts for this call.
        """
        stats = _empty_stats()
        now = datetime.now(timezone.utc)
        with self._lock:
            for job in jobs:
                action = classify_job(self._snapshot(job), job)
                self._apply(job, action, now, stats)
            self.writes += stats["writes"]
        return _stats_from(stats)

    def claim(
        self,
        limit: int = 1,
        *,
        start: date | None = None,
        end: date | None = None,
        datasets: Sequence[str] | None = None,
        order: str = ORDER_NEWEST,
    ) -> list[PlanJob]:
        """Move up to ``limit`` pending jobs to running.

        Args:
            limit: Maximum jobs to take.
            start: First session date, inclusive. ``None`` does not filter.
            end: Last session date, inclusive. ``None`` does not filter.
            datasets: Datasets to claim. ``None`` claims every dataset.
            order: ``newest`` (default) or ``oldest``.

        Returns:
            The claimed jobs. ``newest`` is the latest session, then the
            shorter bar, then the later expiration, then the dataset name
            descending. A daily row sorts after every intraday row that day.
            ``oldest`` walks sessions forward and keeps the short bar first.

        Raises:
            ProgressError: ``limit`` is below 1, a dataset name is unknown, or
                ``order`` is not ``newest`` or ``oldest``.
        """
        if limit < 1:
            raise ProgressError("claim limit must be >= 1")
        chosen = parse_claim_order(order)
        allowed = frozenset(_check_datasets(datasets)) if datasets is not None else None
        now = datetime.now(timezone.utc)
        with self._lock:
            pending = [
                row for row in self._rows.values() if _memory_pending(row, start=start, end=end, datasets=allowed)
            ]
            pending.sort(
                key=lambda row: claim_rank(row.trade_date, row.expiration, row.dataset, row.interval_s, chosen)
            )
            taken = pending[:limit]
            for row in taken:
                row.status = RUNNING
                row.updated_at = now
            return [row.to_job() for row in taken]

    def census(self, *, start: date, end: date, datasets: Sequence[str]) -> RangeCensus:
        """Count rows in a session range by status.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to count.

        Returns:
            One count per status. Missing statuses are zero.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        allowed = frozenset(_check_datasets(datasets))
        counts = {status: 0 for status in STATUSES}
        with self._lock:
            for row in self._rows.values():
                if row.dataset not in allowed or row.trade_date < start or row.trade_date > end:
                    continue
                counts[row.status] = counts.get(row.status, 0) + 1
        return _census_from(counts)

    def covered_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> Mapping[str, frozenset[date]]:
        """Return the sessions that already have a row for each dataset.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Each requested dataset mapped to the session dates that have at
            least one progress row, whatever the status.
        """
        names = _check_datasets(datasets)
        found: dict[str, set[date]] = {name: set() for name in names}
        with self._lock:
            for row in self._rows.values():
                if row.dataset not in found or row.trade_date < start or row.trade_date > end:
                    continue
                found[row.dataset].add(row.trade_date)
        return {name: frozenset(days) for name, days in found.items()}

    def unfinished_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> frozenset[date]:
        """Return sessions that still have pending, running, or failed rows.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Session dates with at least one open row. Done and empty do not
            qualify. A session with no rows is absent.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        allowed = frozenset(_check_datasets(datasets))
        open_status = frozenset({PENDING, RUNNING, FAILED})
        found: set[date] = set()
        with self._lock:
            for row in self._rows.values():
                if row.dataset not in allowed or row.trade_date < start or row.trade_date > end:
                    continue
                if row.status not in open_status:
                    continue
                found.add(row.trade_date)
        return frozenset(found)

    def mark(self, job: PlanJob, status: str, row_count: int, error: str | None = None) -> None:
        """Set the status, row count, and failure text of an existing job.

        Args:
            job: Job identity.
            status: One of the progress statuses.
            row_count: Non-negative row count.
            error: Failure text. Stored only when ``status`` is ``failed``.

        Raises:
            KeyError: The job has not been synced.
            ProgressError: The status or row count is invalid.
        """
        _require_status(status, row_count)
        stored = _failure_text(status, error)
        now = datetime.now(timezone.utc)
        with self._lock:
            row = self._rows.get(job.key())
            if row is None:
                raise KeyError("progress row does not exist")
            row.status = status
            row.row_count = row_count
            row.interval_s = job.interval_s
            row.error = stored
            row.updated_at = now
            self.writes += 1

    def failure_text(self, job: PlanJob) -> str | None:
        """Return the sanitized failure text stored for one job.

        Args:
            job: Job identity.

        Returns:
            The stored text, or ``None`` when the row has no failure.

        Raises:
            KeyError: The job has not been synced.
        """
        with self._lock:
            row = self._rows.get(job.key())
            if row is None:
                raise KeyError("progress row does not exist")
            return row.error

    def pending_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[PlanJob]:
        """Return pending jobs in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Pending jobs ordered by session, expiration, then dataset.
        """
        allowed = set(_check_datasets(datasets))
        with self._lock:
            rows = [
                row
                for row in self._rows.values()
                if row.status == PENDING and row.dataset in allowed and start <= row.trade_date <= end
            ]
            rows.sort(key=lambda row: (row.trade_date, row.expiration, row.dataset))
            return [row.to_job() for row in rows]

    def stored_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[StoredJob]:
        """Return every progress row in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Stored rows. Order is not significant.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        allowed = set(_check_datasets(datasets))
        with self._lock:
            return [
                StoredJob(
                    dataset=row.dataset,
                    trade_date=row.trade_date,
                    expiration=row.expiration,
                    status=row.status,
                    interval_s=row.interval_s,
                    covered=row.covered,
                )
                for row in self._rows.values()
                if row.dataset in allowed and start <= row.trade_date <= end
            ]

    def drop_open_rows(self, keys: Sequence[tuple[str, date, date]]) -> int:
        """Delete pending and failed rows for these keys.

        Args:
            keys: Progress identities. Done, empty, and running rows stay.

        Returns:
            How many rows were deleted.
        """
        dropped = 0
        with self._lock:
            for key in keys:
                row = self._rows.get(key)
                if row is None or row.status not in {PENDING, FAILED}:
                    continue
                del self._rows[key]
                dropped += 1
            self.writes += dropped
        return dropped

    def set_updated_at(self, job: PlanJob, updated_at: datetime) -> None:
        """Set the row clock.

        Args:
            job: Existing job.
            updated_at: Timezone-aware timestamp.

        Raises:
            KeyError: The job has not been synced.
            ProgressError: ``updated_at`` is naive.
        """
        _require_aware(updated_at)
        with self._lock:
            row = self._rows.get(job.key())
            if row is None:
                raise KeyError("progress row does not exist")
            row.updated_at = updated_at

    def _snapshot(self, job: PlanJob) -> ProgressSnapshot | None:
        """Return the stored row for ``job``.

        Args:
            job: Job identity.

        Returns:
            The snapshot, or ``None`` when the key is new. Caller holds the lock.
        """
        row = self._rows.get(job.key())
        if row is None:
            return None
        return row.snapshot()

    def _apply(self, job: PlanJob, action: str, now: datetime, stats: dict[str, int]) -> None:
        """Apply one classified action.

        Args:
            job: Job to write or skip.
            action: Result of ``classify_job``.
            now: Timestamp for a write.
            stats: Mutable counters. Caller holds the lock.
        """
        if action == "insert":
            self._rows[job.key()] = _MemoryRow(
                dataset=job.dataset,
                trade_date=job.trade_date,
                expiration=job.expiration,
                status=PENDING,
                interval_s=job.interval_s,
                row_count=0,
                updated_at=now,
                covered=job.covered,
            )
            stats["inserted"] += 1
            stats["writes"] += 1
            return
        if action == "requeue":
            row = self._rows[job.key()]
            row.status = PENDING
            row.interval_s = job.interval_s
            row.row_count = 0
            row.error = None
            row.updated_at = now
            stats["requeued_failed"] += 1
            stats["writes"] += 1
            return
        if action == "touch":
            row = self._rows[job.key()]
            row.interval_s = job.interval_s
            row.updated_at = now
            stats["touched"] += 1
            stats["writes"] += 1
            return
        stats[_skip_counter(action)] += 1


_SKIP_COUNTERS = {
    "skip_done": "skipped_done",
    "skip_empty": "skipped_empty",
    "skip_pending": "skipped_pending",
    "skip_running": "skipped_running",
}


def _skip_counter(action: str) -> str:
    """Map a skip action to a ``SyncStats`` field.

    Args:
        action: ``skip_done``, ``skip_empty``, ``skip_pending``, or ``skip_running``.

    Returns:
        The matching counter name.

    Raises:
        ProgressError: ``action`` is not a skip.
    """
    try:
        return _SKIP_COUNTERS[action]
    except KeyError as exc:
        raise ProgressError("unknown progress action") from exc


def _empty_stats() -> dict[str, int]:
    """Return zeroed sync counters.

    Returns:
        A mutable counter mapping.
    """
    return {
        "inserted": 0,
        "requeued_failed": 0,
        "touched": 0,
        "skipped_done": 0,
        "skipped_empty": 0,
        "skipped_pending": 0,
        "skipped_running": 0,
        "writes": 0,
    }


def _stats_from(stats: dict[str, int]) -> SyncStats:
    """Freeze mutable counters.

    Args:
        stats: Counter mapping from ``_empty_stats``.

    Returns:
        A ``SyncStats`` value.
    """
    return SyncStats(
        inserted=stats["inserted"],
        requeued_failed=stats["requeued_failed"],
        touched=stats["touched"],
        skipped_done=stats["skipped_done"],
        skipped_empty=stats["skipped_empty"],
        skipped_pending=stats["skipped_pending"],
        skipped_running=stats["skipped_running"],
        writes=stats["writes"],
    )


class PostgresProgressStore:
    """``theta.progress`` on one SQLAlchemy connection.

    The caller owns the transaction. ``claim`` locks rows until that
    transaction commits, and other sessions skip those rows.
    """

    def __init__(self, connection: Connection) -> None:
        """Store a connection. The URL is not kept on this object.

        Args:
            connection: Open connection with parameters hidden by the engine.
        """
        self._connection = connection

    def reset_stale(
        self,
        stale_before: datetime,
        *,
        start: date,
        end: date,
        datasets: Sequence[str],
    ) -> int:
        """Return stale running rows in range to pending.

        Args:
            stale_before: Rows last updated before this instant are stale.
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to reset.

        Returns:
            The number of rows changed.
        """
        _require_aware(stale_before)
        names = _check_datasets(datasets)
        statement = text(
            f"""
            UPDATE {_SCHEMA}.progress
            SET status = '{PENDING}', updated_at = clock_timestamp()
            WHERE status = '{RUNNING}'
              AND updated_at < :stale_before
              AND "date" BETWEEN :start AND :end
              AND {_dataset_in(names)}
            RETURNING dataset
            """
        )
        rows = self._connection.execute(
            statement,
            {"stale_before": stale_before, "start": start, "end": end},
        ).fetchall()
        return len(rows)

    def sync(self, jobs: Iterable[PlanJob]) -> SyncStats:
        """Insert missing jobs and requeue failed ones.

        Args:
            jobs: Plan output. Finished keys are not written.

        Returns:
            Counts for this call. A finished rerun issues no INSERT or UPDATE.
        """
        job_list = list(jobs)
        if not job_list:
            return SyncStats()
        existing = self._load_existing(job_list)
        buckets: dict[str, list[PlanJob]] = {
            "insert": [],
            "requeue": [],
            "touch": [],
        }
        stats = _empty_stats()
        for job in job_list:
            action = classify_job(existing.get(job.key()), job)
            if action in buckets:
                buckets[action].append(job)
            else:
                stats[_skip_counter(action)] += 1
        stats["inserted"] = self._insert_pending(buckets["insert"])
        stats["requeued_failed"] = self._requeue(buckets["requeue"])
        stats["touched"] = self._touch(buckets["touch"])
        stats["writes"] = stats["inserted"] + stats["requeued_failed"] + stats["touched"]
        return _stats_from(stats)

    def claim(
        self,
        limit: int = 1,
        *,
        start: date | None = None,
        end: date | None = None,
        datasets: Sequence[str] | None = None,
        order: str = ORDER_NEWEST,
    ) -> list[PlanJob]:
        """Move up to ``limit`` pending jobs to running.

        Args:
            limit: Maximum jobs to take.
            start: First session date, inclusive. ``None`` does not filter.
            end: Last session date, inclusive. ``None`` does not filter.
            datasets: Datasets to claim. ``None`` claims every dataset.
            order: ``newest`` (default) or ``oldest``.

        Returns:
            The claimed jobs. ``newest`` is the latest session, then the shorter
            bar. ``RETURNING`` does not keep the ``ORDER BY`` of the picked
            rows, so the sort is applied here.

        Raises:
            ProgressError: ``limit`` is below 1, a dataset name is unknown, or
                ``order`` is not ``newest`` or ``oldest``.
        """
        if limit < 1:
            raise ProgressError("claim limit must be >= 1")
        chosen = parse_claim_order(order)
        names = _check_datasets(datasets) if datasets is not None else None
        params: dict[str, object] = {"limit": limit}
        if start is not None:
            params["start"] = start
        if end is not None:
            params["end"] = end
        statement = claim_sql(start=start, end=end, datasets=names, order=chosen)
        rows = self._connection.execute(text(statement), params).mappings().all()
        jobs = [
            _job_from_row(
                row["dataset"],
                _as_date(row["trade_date"]),
                _as_date(row["expiration"]),
                row["interval_s"],
                _covered_from(row),
            )
            for row in rows
        ]
        jobs.sort(key=lambda job: claim_rank(job.trade_date, job.expiration, job.dataset, job.interval_s, chosen))
        return jobs

    def census(self, *, start: date, end: date, datasets: Sequence[str]) -> RangeCensus:
        """Count rows in a session range by status.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to count.

        Returns:
            One count per status. Missing statuses are zero.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        names = _check_datasets(datasets)
        rows = self._connection.execute(
            text(
                f"""
                SELECT status, count(*) AS n
                FROM {_SCHEMA}.progress
                WHERE "date" BETWEEN :start AND :end
                  AND {_dataset_in(names)}
                GROUP BY status
                """
            ),
            {"start": start, "end": end},
        ).mappings()
        counts = {status: 0 for status in STATUSES}
        for row in rows:
            counts[str(row["status"])] = int(row["n"])
        return _census_from(counts)

    def covered_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> Mapping[str, frozenset[date]]:
        """Return the sessions that already have a row for each dataset.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Each requested dataset mapped to the session dates that have at
            least one progress row, whatever the status.
        """
        names = _check_datasets(datasets)
        rows = self._connection.execute(
            text(
                f"""
                SELECT dataset, "date" AS trade_date
                FROM {_SCHEMA}.progress
                WHERE "date" BETWEEN :start AND :end
                  AND {_dataset_in(names)}
                GROUP BY dataset, "date"
                """
            ),
            {"start": start, "end": end},
        ).mappings()
        found: dict[str, set[date]] = {name: set() for name in names}
        for row in rows:
            found[str(row["dataset"])].add(_as_date(row["trade_date"]))
        return {name: frozenset(days) for name, days in found.items()}

    def unfinished_dates(self, *, start: date, end: date, datasets: Sequence[str]) -> frozenset[date]:
        """Return sessions that still have pending, running, or failed rows.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to inspect.

        Returns:
            Session dates with at least one open row. Done and empty do not
            qualify. A session with no rows is absent.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        statement = unfinished_dates_sql(datasets)
        rows = self._connection.execute(text(statement), {"start": start, "end": end}).mappings()
        return frozenset(_as_date(row["trade_date"]) for row in rows)

    def mark(self, job: PlanJob, status: str, row_count: int, error: str | None = None) -> None:
        """Set the status, row count, and failure text of an existing job.

        Args:
            job: Job identity.
            status: One of the progress statuses.
            row_count: Non-negative row count.
            error: Failure text. Stored only when ``status`` is ``failed``.

        Raises:
            KeyError: The job has not been synced.
            ProgressError: The status or row count is invalid.
        """
        _require_status(status, row_count)
        result = self._connection.execute(
            text(
                f"""
                UPDATE {_SCHEMA}.progress
                SET status = :status,
                    row_count = :row_count,
                    interval_s = :interval_s,
                    error = :error,
                    updated_at = clock_timestamp()
                WHERE dataset = :dataset
                  AND "date" = :trade_date
                  AND expiration = :expiration
                RETURNING dataset
                """
            ),
            {
                "status": status,
                "row_count": row_count,
                "interval_s": job.interval_s,
                "error": _failure_text(status, error),
                "dataset": job.dataset,
                "trade_date": job.trade_date,
                "expiration": job.expiration,
            },
        ).fetchall()
        if not result:
            raise KeyError("progress row does not exist")

    def failure_text(self, job: PlanJob) -> str | None:
        """Return the sanitized failure text stored for one job.

        Args:
            job: Job identity.

        Returns:
            The stored text, or ``None`` when the row has no failure.

        Raises:
            KeyError: The job has not been synced.
        """
        rows = (
            self._connection.execute(
                text(
                    f"""
                    SELECT error
                    FROM {_SCHEMA}.progress
                    WHERE dataset = :dataset
                      AND "date" = :trade_date
                      AND expiration = :expiration
                    """
                ),
                {
                    "dataset": job.dataset,
                    "trade_date": job.trade_date,
                    "expiration": job.expiration,
                },
            )
            .mappings()
            .all()
        )
        if not rows:
            raise KeyError("progress row does not exist")
        value = rows[0]["error"]
        if value is None:
            return None
        return str(value)

    def pending_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[PlanJob]:
        """Return pending jobs in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Pending jobs ordered by session, expiration, then dataset.
        """
        names = _check_datasets(datasets)
        rows = (
            self._connection.execute(
                text(
                    f"""
                    SELECT dataset, "date" AS trade_date, expiration, interval_s, covered
                    FROM {_SCHEMA}.progress
                    WHERE status = '{PENDING}'
                      AND "date" BETWEEN :start AND :end
                      AND {_dataset_in(names)}
                    ORDER BY "date", expiration, dataset
                    """
                ),
                {"start": start, "end": end},
            )
            .mappings()
            .all()
        )
        return [
            _job_from_row(
                row["dataset"],
                _as_date(row["trade_date"]),
                _as_date(row["expiration"]),
                row["interval_s"],
                _covered_from(row),
            )
            for row in rows
        ]

    def stored_jobs(self, *, start: date, end: date, datasets: Sequence[str]) -> list[StoredJob]:
        """Return every progress row in a session range.

        Args:
            start: First session date, inclusive.
            end: Last session date, inclusive.
            datasets: Datasets to include.

        Returns:
            Stored rows. Order is not significant.

        Raises:
            ProgressError: A dataset name is unknown.
        """
        names = _check_datasets(datasets)
        rows = (
            self._connection.execute(
                text(
                    f"""
                    SELECT dataset, "date" AS trade_date, expiration, status, interval_s, covered
                    FROM {_SCHEMA}.progress
                    WHERE "date" BETWEEN :start AND :end
                      AND {_dataset_in(names)}
                    """
                ),
                {"start": start, "end": end},
            )
            .mappings()
            .all()
        )
        return [
            StoredJob(
                dataset=str(row["dataset"]),
                trade_date=_as_date(row["trade_date"]),
                expiration=_as_date(row["expiration"]),
                status=str(row["status"]),
                interval_s=row["interval_s"],
                covered=_covered_from(row),
            )
            for row in rows
        ]

    def drop_open_rows(self, keys: Sequence[tuple[str, date, date]]) -> int:
        """Delete pending and failed rows for these keys.

        Args:
            keys: Progress identities. Done, empty, and running rows stay.

        Returns:
            How many rows were deleted.
        """
        unique = list(dict.fromkeys(keys))
        if not unique:
            return 0
        values: list[str] = []
        params: dict[str, object] = {}
        for index, (dataset, trade_date, expiration) in enumerate(unique):
            values.append(
                f"(CAST(:dataset_{index} AS text), "
                f"CAST(:trade_date_{index} AS date), "
                f"CAST(:expiration_{index} AS date))"
            )
            params[f"dataset_{index}"] = dataset
            params[f"trade_date_{index}"] = trade_date
            params[f"expiration_{index}"] = expiration
        statement = f"""
            DELETE FROM {_SCHEMA}.progress AS progress
            USING (VALUES {", ".join(values)}) AS batch(dataset, trade_date, expiration)
            WHERE progress.dataset = batch.dataset
              AND progress."date" = batch.trade_date
              AND progress.expiration = batch.expiration
              AND progress.status IN ('{PENDING}', '{FAILED}')
            RETURNING progress.dataset
        """
        return len(self._connection.execute(text(statement), params).fetchall())

    def set_updated_at(self, job: PlanJob, updated_at: datetime) -> None:
        """Set the row clock.

        Args:
            job: Existing job.
            updated_at: Timezone-aware timestamp.

        Raises:
            KeyError: The job has not been synced.
            ProgressError: ``updated_at`` is naive.
        """
        _require_aware(updated_at)
        result = self._connection.execute(
            text(
                f"""
                UPDATE {_SCHEMA}.progress
                SET updated_at = :updated_at
                WHERE dataset = :dataset
                  AND "date" = :trade_date
                  AND expiration = :expiration
                RETURNING dataset
                """
            ),
            {
                "updated_at": updated_at,
                "dataset": job.dataset,
                "trade_date": job.trade_date,
                "expiration": job.expiration,
            },
        ).fetchall()
        if not result:
            raise KeyError("progress row does not exist")

    def _load_existing(self, jobs: Sequence[PlanJob]) -> dict[tuple[str, date, date], ProgressSnapshot]:
        """Read stored rows for the jobs about to be synced.

        Args:
            jobs: Plan output. The date span and datasets come from these jobs.

        Returns:
            Snapshots keyed by ``PlanJob.key``.
        """
        start = min(job.trade_date for job in jobs)
        end = max(job.trade_date for job in jobs)
        datasets = _check_datasets([job.dataset for job in jobs])
        rows = (
            self._connection.execute(
                text(
                    f"""
                    SELECT dataset, "date" AS trade_date, expiration, status, interval_s, row_count, updated_at
                    FROM {_SCHEMA}.progress
                    WHERE "date" BETWEEN :start AND :end
                      AND {_dataset_in(datasets)}
                    """
                ),
                {"start": start, "end": end},
            )
            .mappings()
            .all()
        )
        found: dict[tuple[str, date, date], ProgressSnapshot] = {}
        for row in rows:
            key = (row["dataset"], row["trade_date"], row["expiration"])
            found[key] = ProgressSnapshot(
                status=row["status"],
                interval_s=row["interval_s"],
                row_count=row["row_count"],
                updated_at=row["updated_at"],
            )
        return found

    def _insert_pending(self, jobs: Sequence[PlanJob]) -> int:
        """Insert jobs that are not already stored.

        Args:
            jobs: Keys classified as ``insert``.

        Returns:
            Rows actually inserted. A concurrent insert loses via ``DO NOTHING``.
        """
        if not jobs:
            return 0
        statement = pending_insert_statement()
        inserted = 0
        for batch in _batches(jobs):
            rows = self._connection.execute(
                statement,
                [
                    {
                        "dataset": job.dataset,
                        "date": job.trade_date,
                        "expiration": job.expiration,
                        "status": PENDING,
                        "row_count": 0,
                        "interval_s": job.interval_s,
                        "covered": encode_covered(job.covered),
                    }
                    for job in batch
                ],
            ).fetchall()
            inserted += len(rows)
        return inserted

    def _requeue(self, jobs: Sequence[PlanJob]) -> int:
        """Return failed rows to pending.

        Args:
            jobs: Keys classified as ``requeue``.

        Returns:
            Rows updated. A row that is no longer failed is left alone.
        """
        return self._update_jobs(jobs, "requeue")

    def _touch(self, jobs: Sequence[PlanJob]) -> int:
        """Update the interval on a still-pending row.

        Args:
            jobs: Keys classified as ``touch``.

        Returns:
            Rows updated. A row that is no longer pending is left alone.
        """
        return self._update_jobs(jobs, "touch")

    def _update_jobs(self, jobs: Sequence[PlanJob], kind: str) -> int:
        """Update a set of progress rows in chunks of ``_INSERT_BATCH``.

        Args:
            jobs: Jobs to update. Duplicate keys keep the last interval.
            kind: ``requeue`` or ``touch``.

        Returns:
            Rows updated.

        Raises:
            ProgressError: ``kind`` is not ``requeue`` or ``touch``.
        """
        if not jobs:
            return 0
        updated = 0
        for batch in _batches(_coalesce_jobs(jobs)):
            statement, params = _progress_update_statement(kind, batch)
            updated += len(self._connection.execute(text(statement), params).fetchall())
        return updated


def _coalesce_jobs(jobs: Sequence[PlanJob]) -> list[PlanJob]:
    """Keep the last job for each progress key, in primary-key order.

    Args:
        jobs: Jobs to update. A repeated key keeps the later interval.

    Returns:
        One job per ``(dataset, trade_date, expiration)``, sorted by that key
        so concurrent updates lock index leaves in the same order.
    """
    chosen: dict[tuple[str, date, date], PlanJob] = {}
    for job in jobs:
        chosen[job.key()] = job
    return sorted(chosen.values(), key=lambda job: job.key())


def _progress_update_statement(kind: str, jobs: Sequence[PlanJob]) -> tuple[str, dict[str, object]]:
    """Build one bulk progress update.

    Args:
        kind: ``requeue`` returns failed rows to pending and clears the error.
            ``touch`` changes ``interval_s`` on rows that are still pending.
        jobs: Jobs in this chunk. Must be non-empty.

    Returns:
        SQL and bind parameters. One statement updates every job in ``jobs``.

    Raises:
        ProgressError: ``kind`` is not ``requeue`` or ``touch``.
    """
    if kind == "requeue":
        assignment = f"""
            status = '{PENDING}',
            interval_s = batch.interval_s,
            row_count = 0,
            error = NULL,
            updated_at = clock_timestamp()
        """
        required = FAILED
    elif kind == "touch":
        assignment = """
            interval_s = batch.interval_s,
            updated_at = clock_timestamp()
        """
        required = PENDING
    else:
        raise ProgressError("unknown progress update")
    values: list[str] = []
    params: dict[str, object] = {}
    for index, job in enumerate(jobs):
        values.append(
            f"(CAST(:dataset_{index} AS text), CAST(:trade_date_{index} AS date), "
            f"CAST(:expiration_{index} AS date), CAST(:interval_s_{index} AS smallint))"
        )
        params[f"dataset_{index}"] = job.dataset
        params[f"trade_date_{index}"] = job.trade_date
        params[f"expiration_{index}"] = job.expiration
        params[f"interval_s_{index}"] = job.interval_s
    statement = f"""
        UPDATE {_SCHEMA}.progress AS progress
        SET {assignment}
        FROM (VALUES {", ".join(values)}) AS batch(dataset, trade_date, expiration, interval_s)
        WHERE progress.dataset = batch.dataset
          AND progress."date" = batch.trade_date
          AND progress.expiration = batch.expiration
          AND progress.status = '{required}'
        RETURNING progress.dataset
    """
    return statement, params


def pending_insert_statement() -> Insert:
    """Return the insert used to queue new pending jobs.

    Returns:
        A PostgreSQL ``INSERT ... ON CONFLICT DO NOTHING RETURNING`` statement.
        A concurrent planner that already inserted the key does not overwrite it.
    """
    return (
        pg_insert(_PROGRESS)
        .on_conflict_do_nothing(index_elements=["dataset", "date", "expiration"])
        .returning(_PROGRESS.c.dataset)
    )


def _batches(jobs: Sequence[PlanJob]) -> Iterator[Sequence[PlanJob]]:
    """Yield fixed-size job batches.

    Args:
        jobs: Jobs to split.

    Yields:
        Slices of at most ``_INSERT_BATCH`` jobs.
    """
    for offset in range(0, len(jobs), _INSERT_BATCH):
        yield jobs[offset : offset + _INSERT_BATCH]


def _progress_engine_url(database_url: str | None) -> str | None:
    """Return a sync URL, or ``None`` when the caller has no database.

    Args:
        database_url: Postgres URL, or ``None`` for the in-memory queue.
            Not logged.

    Returns:
        A ``postgresql+psycopg`` URL, or ``None`` when ``database_url`` is empty.

    Raises:
        ProgressError: The URL is not a postgresql URL. The message has no URL.
    """
    if database_url is None or not database_url.strip():
        return None
    from curator.thetadata.migrate import MigrationError, to_sync_database_url

    try:
        return to_sync_database_url(database_url.strip())
    except MigrationError as exc:
        raise ProgressError(str(exc)) from None


@contextmanager
def open_progress_engine(database_url: str | None) -> Generator[Engine | None, None, None]:
    """Open one progress engine and dispose it when the run ends.

    A backfill used to call ``open_progress_store`` on every claim and every
    mark, which connected, authenticated, and disconnected each time. Callers
    that pass the yielded engine into ``progress_transaction`` reuse the pool
    for the whole run.

    Args:
        database_url: Postgres URL, or ``None`` when the queue is in memory.
            Not logged.

    Yields:
        An engine, or ``None`` when there is no URL. The engine is disposed
        when the block exits.

    Raises:
        ProgressError: The URL is not a postgresql URL. The message has no URL.
    """
    url = _progress_engine_url(database_url)
    if url is None:
        yield None
        return
    engine = _create_engine(url)
    try:
        yield engine
    finally:
        engine.dispose()


@contextmanager
def progress_transaction(engine: Engine) -> Generator[PostgresProgressStore, None, None]:
    """Open one short transaction on a run-scoped progress engine.

    Args:
        engine: Engine owned by ``open_progress_engine``. Not logged.

    Yields:
        A store bound to that transaction. It commits when the block exits.
    """
    with engine.begin() as connection:
        yield PostgresProgressStore(connection)


@contextmanager
def open_progress_store(database_url: str | None) -> Generator[ProgressQueue, None, None]:
    """Open a progress queue and commit it on success.

    One-shot callers (plan, nightly orphan reset) still get a fresh engine
    that is disposed when the block exits. A backfill that claims in a loop
    should use ``open_progress_engine`` once and ``progress_transaction`` per
    claim or mark.

    Args:
        database_url: Postgres URL, or ``None`` for the in-memory queue.
            The URL is not logged.

    Yields:
        A queue. A Postgres queue commits when the block exits cleanly.

    Raises:
        ProgressError: The URL is not a postgresql URL. The message has no URL.
    """
    if database_url is None or not database_url.strip():
        yield MemoryProgressStore()
        return
    with open_progress_engine(database_url) as engine:
        if engine is None:
            yield MemoryProgressStore()
            return
        with progress_transaction(engine) as store:
            yield store


def _create_engine(url: str) -> Engine:
    """Open an engine that does not log SQL or parameters.

    Args:
        url: Sync SQLAlchemy URL. Not stored on the progress store.

    Returns:
        An engine with echo and parameter logging off.
    """
    from sqlalchemy import create_engine

    return create_engine(url, echo=False, hide_parameters=True, pool_pre_ping=False)
