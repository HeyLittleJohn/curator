"""Collapse per-expiration plan rows into one ``expiration=*`` request.

EOD and open interest always use one request per session when more than one
selected expiration is still unfinished. Near-dated 1-minute quotes do the
same by default (with ``max_dte`` set at request time to the farthest covered
expiration) unless ``THETADATA_BULK_1M_QUOTES`` is turned off. Fifteen-minute
quotes, OHLC, and first-order greeks do the same only when that dataset's
setting is on. One-minute OHLC and greeks stay per expiration:
``expiration=*`` below one minute is rejected, and a one-minute chain is the
large payload.

Progress rows stay ``(dataset, date, expiration)``. A bulk row's expiration
is the latest covered expiration, so newest-first claim order still scans
``date DESC, expiration DESC, dataset DESC``. ``covered`` lists every
expiration that request represents.

Every planned expiration consults that coverage, including a job that is no
longer eligible for ``expiration=*`` and a plan that names only one expiration.
A finished or running bulk row is left intact, and its expirations are not
inserted again. An open bulk row whose coverage still matches the plan is kept.
Any other open bulk row is deleted and each expiration it listed is queued on
its own, including expirations the current plan no longer names, so a narrower
plan cannot drop them. A per-expiration row that is already done, empty, or
running is not replaced by that expansion. For 1-minute quotes, when some
expirations are already done, empty, or running, any remaining two or more
open expirations still coalesce into one bulk row; a single open expiration
stays per expiration.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date

from curator.thetadata.config import INTERVAL_1M_SECONDS, INTERVAL_15M_SECONDS
from curator.thetadata.identity import calendar_dte
from curator.thetadata.jobs import (
    DATASET_QUOTES,
    DATASETS_DAILY,
    SYMBOL_SPXW,
    PlanJob,
)
from curator.thetadata.progress import DONE, EMPTY, FAILED, PENDING, RUNNING, StoredJob

_FINISHED = frozenset({DONE, EMPTY})
_KEPT = _FINISHED | {RUNNING}
_OPEN = frozenset({None, PENDING, FAILED})
_REPLACEABLE = frozenset({PENDING, FAILED})
_RowKey = tuple[str, date, date]


def coalesce_jobs(
    jobs: Sequence[PlanJob],
    stored: Sequence[StoredJob],
    *,
    bulk_15m: Mapping[str, bool],
    bulk_1m_quotes: bool = True,
) -> tuple[tuple[PlanJob, ...], tuple[tuple[str, date, date], ...]]:
    """Turn eligible expiration groups into one bulk job each.

    Args:
        jobs: Per-expiration jobs for one session, in plan order.
        stored: Progress rows already stored for that session and those datasets.
        bulk_15m: Dataset name to whether 900-second jobs may use ``expiration=*``.
            Daily datasets ignore this and always coalesce.
        bulk_1m_quotes: Whether 60-second quote jobs may share an
            ``expiration=*`` + ``max_dte`` request.

    Returns:
        Jobs to sync, and progress keys to delete. Deleted keys are pending
        or failed rows that the bulk job replaces. Done, empty, and running
        rows are not deleted.
    """
    by_key = {_row_key(row): row for row in stored}
    covered_by: dict[_RowKey, StoredJob] = {}
    for row in stored:
        if not row.covered:
            continue
        for expiration in row.covered:
            covered_by[(row.dataset, row.trade_date, expiration)] = row
    grouped: dict[tuple[str, date, int | None], list[PlanJob]] = {}
    rest: list[PlanJob] = []
    for job in jobs:
        if _eligible(job, bulk_15m, bulk_1m_quotes):
            grouped.setdefault((job.dataset, job.trade_date, job.interval_s), []).append(job)
        else:
            rest.append(job)
    state = _Coalesce(by_key, covered_by)
    for members in grouped.values():
        if len(members) < 2:
            rest.extend(members)
            continue
        state.coalesce_group(members, allow_partial=_is_1m_quotes_group(members))
    for job in rest:
        state.consider(job)
    return tuple(state.out), tuple(sorted(state.drops))


def _is_1m_quotes_group(members: Sequence[PlanJob]) -> bool:
    """Return whether a grouped batch consists of 1-minute quote jobs.

    Args:
        members: Jobs sharing dataset, session, and interval.

    Returns:
        True for 60-second ``quotes`` jobs.
    """
    return bool(members) and members[0].dataset == DATASET_QUOTES and members[0].interval_s == INTERVAL_1M_SECONDS


def _eligible(job: PlanJob, bulk_15m: Mapping[str, bool], bulk_1m_quotes: bool) -> bool:
    """Return whether this job's dataset may share an ``expiration=*`` request.

    Args:
        job: Per-expiration plan job.
        bulk_15m: Fifteen-minute switches. Daily datasets do not consult them.
        bulk_1m_quotes: Whether 60-second quote jobs may coalesce.

    Returns:
        True for EOD, open interest, a 60-second quote job when
        ``bulk_1m_quotes`` is true, or a 900-second job whose switch is on.
    """
    if job.dataset in DATASETS_DAILY:
        return True
    if job.dataset == DATASET_QUOTES and job.interval_s == INTERVAL_1M_SECONDS:
        return bulk_1m_quotes
    return job.interval_s == INTERVAL_15M_SECONDS and bool(bulk_15m.get(job.dataset, False))


def _represent(
    job: PlanJob,
    by_key: Mapping[tuple[str, date, date], StoredJob],
    covered_by: Mapping[tuple[str, date, date], StoredJob],
) -> StoredJob | None:
    """Return the progress row that already stands for this expiration.

    Args:
        job: Planned per-expiration job.
        by_key: Rows keyed by their own expiration.
        covered_by: Bulk rows keyed by each expiration they list.

    Returns:
        The direct row when one exists, otherwise a bulk row that lists the
        expiration, otherwise ``None``.
    """
    direct = by_key.get(job.key())
    if direct is not None:
        return direct
    return covered_by.get(job.key())


def _row_key(row: StoredJob) -> _RowKey:
    """Return the progress identity of a stored row.

    Args:
        row: Stored progress row.

    Returns:
        ``(dataset, trade_date, expiration)``.
    """
    return (row.dataset, row.trade_date, row.expiration)


def _plain(row: StoredJob, expiration: date) -> PlanJob:
    """Build a per-expiration job for one date a bulk row used to cover.

    Args:
        row: Open bulk row being expanded.
        expiration: One expiration from ``row.covered``.

    Returns:
        A job with no ``covered`` list.
    """
    return PlanJob(
        dataset=row.dataset,
        trade_date=row.trade_date,
        expiration=expiration,
        interval_s=row.interval_s,
        symbol=SYMBOL_SPXW,
        calendar_dte=calendar_dte(row.trade_date, expiration),
    )


class _Coalesce:
    """One session's coalesce, including rows a bulk flag no longer groups."""

    def __init__(self, by_key: Mapping[_RowKey, StoredJob], covered_by: Mapping[_RowKey, StoredJob]) -> None:
        """Store the progress indexes.

        Args:
            by_key: Rows keyed by their own expiration.
            covered_by: Bulk rows keyed by each expiration they list.
        """
        self._by_key = by_key
        self._covered_by = covered_by
        self.out: list[PlanJob] = []
        self.drops: set[_RowKey] = set()
        self._emitted: set[_RowKey] = set()
        self._satisfied: set[_RowKey] = set()

    def coalesce_group(self, members: Sequence[PlanJob], *, allow_partial: bool = False) -> None:
        """Coalesce one eligible group of at least two expirations.

        Args:
            members: Per-expiration jobs for one dataset, session, and interval.
            allow_partial: When true, keep done, empty, and running rows and
                coalesce any remaining two or more open expirations.

        Returns:
            None. Jobs and drops are recorded on this coalesce.
        """
        reps = [_represent(job, self._by_key, self._covered_by) for job in members]
        statuses = [rep.status if rep is not None else None for rep in reps]
        covered = tuple(sorted(job.expiration for job in members))
        if all(status in _OPEN for status in statuses):
            self._replace_open(members, reps, covered)
            return
        if allow_partial:
            self._keep_partial_open_bulk(members, reps)
            return
        self._keep_partial(members, reps)

    def consider(self, job: PlanJob) -> None:
        """Resolve one job that is not part of a new bulk group.

        Args:
            job: A per-expiration plan job. It may already be inside a bulk row.

        Returns:
            None.
        """
        if job.key() in self._satisfied:
            return
        bulk = self._covered_by.get(job.key())
        if bulk is not None and bulk.covered:
            if bulk.status in _KEPT:
                self._emit_stored(bulk)
                return
            if bulk.status in _REPLACEABLE:
                self._expand_open(bulk, None)
                return
        direct = self._by_key.get(job.key())
        if direct is not None and direct.status in _KEPT:
            self._emit_stored(direct)
            return
        self._add(job)

    def _replace_open(
        self,
        members: Sequence[PlanJob],
        reps: Sequence[StoredJob | None],
        covered: tuple[date, ...],
    ) -> None:
        """Replace an unfinished group, or keep a bulk row with the same coverage.

        Args:
            members: Planned expirations. At least two.
            reps: Stored row for each member, if any.
            covered: Those expirations, sorted.

        Returns:
            None.
        """
        lead = covered[-1]
        existing = _same_bulk(reps, covered, lead)
        if existing is not None:
            self._emit_stored(existing)
            for rep in reps:
                if rep is None or _row_key(rep) == _row_key(existing):
                    continue
                if rep.status in _REPLACEABLE:
                    self.drops.add(_row_key(rep))
            return
        seen: set[_RowKey] = set()
        for rep in reps:
            if rep is None or not rep.covered or _row_key(rep) in seen:
                continue
            seen.add(_row_key(rep))
            if rep.status in _KEPT:
                self._emit_stored(rep)
            elif rep.status in _REPLACEABLE:
                self._expand_open(rep, set(covered))
        for rep in reps:
            if rep is not None and not rep.covered and rep.status in _REPLACEABLE:
                self.drops.add(_row_key(rep))
        head = members[0]
        self._add(
            PlanJob(
                dataset=head.dataset,
                trade_date=head.trade_date,
                expiration=lead,
                interval_s=head.interval_s,
                symbol=SYMBOL_SPXW,
                calendar_dte=calendar_dte(head.trade_date, lead),
                covered=covered,
            )
        )

    def _keep_partial_open_bulk(self, members: Sequence[PlanJob], reps: Sequence[StoredJob | None]) -> None:
        """Keep finished or running work and coalesce the remaining open jobs.

        Args:
            members: Planned expirations.
            reps: Stored row for each, if any.

        Returns:
            None.
        """
        open_members: list[PlanJob] = []
        open_reps: list[StoredJob | None] = []
        for job, rep in zip(members, reps, strict=True):
            if rep is not None and rep.status in _KEPT:
                if job.key() not in self._satisfied:
                    self._emit_stored(rep)
                continue
            open_members.append(job)
            open_reps.append(rep)
        if len(open_members) >= 2:
            covered = tuple(sorted(job.expiration for job in open_members))
            self._replace_open(open_members, open_reps, covered)
            return
        for job, rep in zip(open_members, open_reps, strict=True):
            if job.key() in self._satisfied:
                continue
            if rep is not None and rep.covered and rep.status in _REPLACEABLE:
                self._expand_open(rep, None)
                continue
            self._add(job)

    def _keep_partial(self, members: Sequence[PlanJob], reps: Sequence[StoredJob | None]) -> None:
        """Keep finished work and expand an open bulk row that overlaps it.

        Args:
            members: Planned expirations.
            reps: Stored row for each, if any.

        Returns:
            None.
        """
        for job, rep in zip(members, reps, strict=True):
            if job.key() in self._satisfied:
                continue
            if rep is not None and rep.covered and rep.status in _KEPT:
                self._emit_stored(rep)
                continue
            if rep is not None and rep.covered and rep.status in _REPLACEABLE:
                self._expand_open(rep, None)
                continue
            if rep is not None and rep.status in _KEPT:
                self._emit_stored(rep)
                continue
            self._add(job)

    def _expand_open(self, row: StoredJob, keep: set[date] | None) -> None:
        """Delete an open bulk row and queue the expirations it must not lose.

        Args:
            row: Pending or failed bulk row.
            keep: Expirations the caller will cover with a replacement bulk job.
                ``None`` queues every covered expiration on its own.

        Returns:
            None.
        """
        key = _row_key(row)
        if row.status not in _REPLACEABLE or key in self.drops:
            if row.status in _KEPT:
                self._emit_stored(row)
            return
        self.drops.add(key)
        for expiration in row.covered or ():
            ident = (row.dataset, row.trade_date, expiration)
            if keep is not None and expiration in keep:
                self._satisfied.add(ident)
                continue
            direct = self._by_key.get(ident)
            if direct is not None and _row_key(direct) != key and direct.status in _KEPT:
                self._emit_stored(direct)
                continue
            if ident in self._satisfied:
                continue
            self._add(_plain(row, expiration))

    def _emit_stored(self, row: StoredJob) -> None:
        """Queue the job a progress row already is.

        Args:
            row: Stored row to leave in place.

        Returns:
            None.
        """
        self._add(_as_job(row))

    def _add(self, job: PlanJob) -> None:
        """Record one job and the expirations it satisfies.

        Args:
            job: Job to sync.

        Returns:
            None.
        """
        if job.covered:
            if job.key() in self._emitted:
                return
            self._emitted.add(job.key())
            self.out.append(job)
            for expiration in job.covered:
                self._satisfied.add((job.dataset, job.trade_date, expiration))
            return
        if job.key() in self._satisfied or job.key() in self._emitted:
            return
        self._emitted.add(job.key())
        self._satisfied.add(job.key())
        self.out.append(job)


def _same_bulk(reps: Sequence[StoredJob | None], covered: tuple[date, ...], lead: date) -> StoredJob | None:
    """Return the bulk row when it already lists exactly these expirations.

    Args:
        reps: Stored row for each planned expiration.
        covered: Expirations the new bulk job would list.
        lead: Latest of those expirations.

    Returns:
        The existing bulk row, or ``None`` when the group should be rewritten.
    """
    rows = {rep for rep in reps if rep is not None and rep.covered}
    if len(rows) != 1:
        return None
    row = next(iter(rows))
    if row.expiration == lead and tuple(sorted(row.covered or ())) == covered:
        return row
    return None


def _as_job(row: StoredJob) -> PlanJob:
    """Rebuild the plan job stored in one progress row.

    Args:
        row: Stored progress row.

    Returns:
        A job whose key and coverage match the row.
    """
    return PlanJob(
        dataset=row.dataset,
        trade_date=row.trade_date,
        expiration=row.expiration,
        interval_s=row.interval_s,
        symbol=SYMBOL_SPXW,
        calendar_dte=calendar_dte(row.trade_date, row.expiration),
        covered=row.covered,
    )
