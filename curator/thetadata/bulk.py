"""Collapse per-expiration plan rows into one ``expiration=*`` request.

EOD and open interest always use one request per session when more than one
selected expiration is still unfinished. Fifteen-minute quotes, OHLC, and
first-order greeks do the same only when that dataset's setting is on.
One-minute jobs stay per expiration: ``expiration=*`` below one minute is
rejected, and a one-minute chain is the large payload.

Progress rows stay ``(dataset, date, expiration)``. A bulk row's expiration
is the latest covered expiration, so newest-first claim order still scans
``date DESC, expiration DESC, dataset DESC``. ``covered`` lists every
expiration that request represents. A later plan does not insert those
expirations again.

An older per-expiration queue is left in place when any of its rows are
already done, empty, or running. Finished expirations are not requested
again, and unfinished ones stay claimable. When every row in the group is
still pending or failed, those rows are replaced by the one bulk row.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date

from curator.thetadata.config import INTERVAL_15M_SECONDS
from curator.thetadata.identity import calendar_dte
from curator.thetadata.jobs import (
    DATASETS_DAILY,
    SYMBOL_SPXW,
    PlanJob,
)
from curator.thetadata.progress import DONE, EMPTY, FAILED, PENDING, RUNNING, StoredJob

_FINISHED = frozenset({DONE, EMPTY})
_OPEN = frozenset({None, PENDING, FAILED})
_REPLACEABLE = frozenset({PENDING, FAILED})


def coalesce_jobs(
    jobs: Sequence[PlanJob],
    stored: Sequence[StoredJob],
    *,
    bulk_15m: Mapping[str, bool],
) -> tuple[tuple[PlanJob, ...], tuple[tuple[str, date, date], ...]]:
    """Turn eligible expiration groups into one bulk job each.

    Args:
        jobs: Per-expiration jobs for one session, in plan order.
        stored: Progress rows already stored for that session and those datasets.
        bulk_15m: Dataset name to whether 900-second jobs may use ``expiration=*``.
            Daily datasets ignore this and always coalesce.

    Returns:
        Jobs to sync, and progress keys to delete. Deleted keys are pending
        or failed rows that the bulk job replaces. Done, empty, and running
        rows are not deleted.
    """
    by_key = {(row.dataset, row.trade_date, row.expiration): row for row in stored}
    covered_by: dict[tuple[str, date, date], StoredJob] = {}
    for row in stored:
        if not row.covered:
            continue
        for expiration in row.covered:
            covered_by[(row.dataset, row.trade_date, expiration)] = row
    grouped: dict[tuple[str, date, int | None], list[PlanJob]] = {}
    for job in jobs:
        if _eligible(job, bulk_15m):
            grouped.setdefault((job.dataset, job.trade_date, job.interval_s), []).append(job)
    emitted: set[tuple[str, date, int | None]] = set()
    out: list[PlanJob] = []
    drops: set[tuple[str, date, date]] = set()
    for job in jobs:
        key = (job.dataset, job.trade_date, job.interval_s)
        members = grouped.get(key)
        if members is None:
            out.append(job)
            continue
        if key in emitted:
            continue
        emitted.add(key)
        replacement, group_drops = _coalesce_group(members, by_key, covered_by)
        out.extend(replacement)
        drops.update(group_drops)
    return tuple(out), tuple(sorted(drops))


def _eligible(job: PlanJob, bulk_15m: Mapping[str, bool]) -> bool:
    """Return whether this job's dataset may share an ``expiration=*`` request.

    Args:
        job: Per-expiration plan job.
        bulk_15m: Fifteen-minute switches. Daily datasets do not consult them.

    Returns:
        True for EOD, open interest, and a 900-second job whose switch is on.
    """
    if job.dataset in DATASETS_DAILY:
        return True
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


def _coalesce_group(
    members: Sequence[PlanJob],
    by_key: Mapping[tuple[str, date, date], StoredJob],
    covered_by: Mapping[tuple[str, date, date], StoredJob],
) -> tuple[list[PlanJob], set[tuple[str, date, date]]]:
    """Coalesce one dataset, session, and interval.

    Args:
        members: Per-expiration jobs in that group.
        by_key: Direct progress rows.
        covered_by: Bulk coverage index.

    Returns:
        Jobs to sync and pending or failed keys to delete.
    """
    if len(members) < 2:
        return list(members), set()
    reps = [_represent(job, by_key, covered_by) for job in members]
    statuses = [rep.status if rep is not None else None for rep in reps]
    if all(status in _OPEN for status in statuses):
        return _replace_open_group(members, reps)
    return _keep_partial_group(members, reps), set()


def _replace_open_group(
    members: Sequence[PlanJob],
    reps: Sequence[StoredJob | None],
) -> tuple[list[PlanJob], set[tuple[str, date, date]]]:
    """Replace an unfinished group with one bulk job, or keep an existing one.

    Args:
        members: Per-expiration jobs. At least two.
        reps: Stored row for each member, if any.

    Returns:
        One bulk job, and the pending or failed keys it replaces. An existing
        bulk row with the same coverage is kept and nothing is deleted.
    """
    covered = tuple(sorted(job.expiration for job in members))
    lead = covered[-1]
    head = members[0]
    existing = _same_bulk(reps, covered, lead)
    if existing is not None:
        return [_as_job(existing)], set()
    drops: set[tuple[str, date, date]] = set()
    for rep in reps:
        if rep is not None and rep.status in _REPLACEABLE:
            drops.add((rep.dataset, rep.trade_date, rep.expiration))
    bulk = PlanJob(
        dataset=head.dataset,
        trade_date=head.trade_date,
        expiration=lead,
        interval_s=head.interval_s,
        symbol=SYMBOL_SPXW,
        calendar_dte=calendar_dte(head.trade_date, lead),
        covered=covered,
    )
    return [bulk], drops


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


def _keep_partial_group(members: Sequence[PlanJob], reps: Sequence[StoredJob | None]) -> list[PlanJob]:
    """Keep per-expiration work when the group is partly finished or running.

    Args:
        members: Planned expirations.
        reps: Stored row for each, if any.

    Returns:
        Jobs to sync. A finished bulk row is emitted once. An expiration that
        bulk row already covers is not inserted again. A missing or still-open
        expiration stays a per-expiration job.
    """
    out: list[PlanJob] = []
    seen: set[tuple[str, date, date]] = set()
    for job, rep in zip(members, reps, strict=True):
        if rep is not None and rep.status in _FINISHED | {RUNNING}:
            key = (rep.dataset, rep.trade_date, rep.expiration)
            if key in seen:
                continue
            seen.add(key)
            out.append(_as_job(rep))
            continue
        out.append(job)
    return out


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
