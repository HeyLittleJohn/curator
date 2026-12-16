"""Run planned SPXW jobs through the worker pool.

A finished range is a no-op: no expiration list, no history requests, no new
rows. Every NYSE session in the range must already have a row for each
requested dataset. A later session that was never planned is still loaded when
an earlier session is done. Otherwise the parent lists SPXW expirations once,
then plans and drains one session at a time. The default walk is newest
session first, so a full range from 2022-05-16 is not queued before the latest
session downloads. ``oldest`` walks forward. Claiming is ``FOR UPDATE SKIP
LOCKED`` ordered by session date, so a claim that spans dates cannot take an
older session while a newer one is still pending. The parent keeps one job in
flight per worker and claims the next as soon as a worker finishes, instead of
waiting for every job in a claimed batch. Workers stream and upsert. The
parent holds the machine lock for the whole run so a second backfill cannot
open its own request semaphore. The default pool is 4 processes, the same cap
as the account-wide HTTP semaphore. End-of-run row counts come from
``theta.progress`` unless exact counts are requested. Quote partitions are
created once before workers start.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

from aiomultiprocess import Pool
from sqlalchemy.engine import Engine

from curator.thetadata.calendar import trading_sessions
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.config import (
    DEFAULT_BACKFILL_WORKERS,
    DEFAULT_BATCH_SIZE,
    NEAR_EXPIRATION_DTE,
    ROLL_IN_EXPIRATION_DTE,
    STANDARD_EXPIRATION_DTE,
    WEEKLY_EXPIRATION_DTE,
    Settings,
)
from curator.thetadata.jobs import DATASET_QUOTES, PlanJob
from curator.thetadata.limits import backfill_lock
from curator.thetadata.mapping import LoadError, PendingFact
from curator.thetadata.planner import load_spxw_expirations, parse_datasets, run_plan, validate_selection_bounds
from curator.thetadata.progress import (
    DONE,
    EMPTY,
    FAILED,
    ORDER_NEWEST,
    ORDER_OLDEST,
    STALE_RUNNING_AFTER,
    MemoryProgressStore,
    ProgressQueue,
    open_progress_engine,
    open_progress_store,
    parse_claim_order,
    progress_transaction,
)
from curator.thetadata.report import (
    LoadReport,
    empty_bytes,
    read_storage,
    session_span,
)
from curator.thetadata.upsert import ensure_quote_partitions, open_engine, write_batch
from curator.thetadata.window import DEFAULT_STRIKE_RANGE
from curator.thetadata.workers.load import JobOutcome, load_one, load_plan_job, safe_error
from curator.thetadata.workers.pool import IdleFirst, theta_pool_kwargs

ProcessBatch = Callable[[Sequence[PlanJob]], Awaitable[Sequence[JobOutcome]]]


def _validate(
    strike_range: int | None, batch_size: int, worker_count: int | None, use_pool: bool, writer: object
) -> None:
    """Reject a load request the runner cannot execute.

    Args:
        strike_range: Window width, or ``None`` for the full chain.
        batch_size: Insert batch size.
        worker_count: Pool size, or ``None`` for the default.
        use_pool: When true, jobs run in worker processes.
        writer: Optional in-process sink. Not used with the pool.

    Returns:
        None.

    Raises:
        LoadError: A width, batch, or worker count is unusable, or the pool
            was combined with an in-process writer.
    """
    if strike_range is not None and strike_range < 0:
        raise LoadError("strike_range must be >= 0 or unlimited")
    if batch_size < 1:
        raise LoadError("batch_size must be >= 1")
    if worker_count is not None and worker_count < 1:
        raise LoadError("workers must be >= 1")
    if use_pool and writer is not None:
        raise LoadError("a custom writer cannot run inside the process pool")


def _range_finished(store: ProgressQueue, start: date, end: date, datasets: Sequence[str]) -> bool:
    """Return whether every session in the range is already done or empty.

    A range is not finished when any requested dataset is missing on an NYSE
    session inside it. An earlier finished session does not hide a later
    session that was never planned.

    Args:
        store: Progress queue.
        start: First session date, inclusive.
        end: Last session date, inclusive.
        datasets: Datasets that must each have a finished row on every session.

    Returns:
        True when every session has a row for every dataset and none of those
        rows are pending, running, or failed.
    """
    census = store.census(start=start, end=end, datasets=datasets)
    if census.pending or census.running or census.failed:
        return False
    sessions = trading_sessions(start, end)
    if not sessions:
        return False
    covered = store.covered_dates(start=start, end=end, datasets=datasets)
    for session in sessions:
        for dataset in datasets:
            if session.trade_date not in covered[dataset]:
                return False
    return True


@contextmanager
def _open_queue(
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None = None,
) -> Generator[ProgressQueue, None, None]:
    """Yield the caller's queue, or a short transaction on the run's engine.

    Args:
        database_url: Postgres URL. Ignored when ``queue`` or ``engine`` is set.
            Not logged.
        queue: Queue reused across the run. ``None`` opens postgres.
        engine: Progress engine for this run. When set, each call opens one
            transaction and does not create or dispose an engine.

    Yields:
        A progress queue. A postgres queue commits when the block exits.
    """
    if queue is not None:
        yield queue
        return
    if engine is not None:
        with progress_transaction(engine) as store:
            yield store
        return
    with open_progress_store(database_url) as store:
        yield store


def _client_settings(api_base_url: str) -> Settings:
    """Build client settings that do not carry a database URL.

    Args:
        api_base_url: Theta Terminal v3 base URL.

    Returns:
        Settings for the parent client.
    """
    return Settings(_env_file=None, api_base_url=api_base_url, database_url=None)


def _failed(job: PlanJob, message: str) -> JobOutcome:
    """Mark a claimed job failed when the batch itself crashes.

    Args:
        job: Claimed job.
        message: Scrubbed error text.

    Returns:
        A failed outcome with no rows.
    """
    return JobOutcome(
        dataset=job.dataset,
        trade_date=job.trade_date,
        expiration=job.expiration,
        interval_s=job.interval_s,
        status=FAILED,
        row_count=0,
        requests=0,
        error=message,
    )


def _worker_count(worker_count: int | None) -> int:
    """Return the pool size.

    Args:
        worker_count: Caller override. ``None`` uses 4, matching the account
            concurrency cap rather than the machine's CPU count.

    Returns:
        The number of worker processes.
    """
    if worker_count is None:
        return DEFAULT_BACKFILL_WORKERS
    return worker_count


def _ordered_sessions(start: date, end: date, order: str) -> tuple[date, ...]:
    """Return NYSE sessions in claim order.

    Args:
        start: First date, inclusive.
        end: Last date, inclusive.
        order: ``newest`` or ``oldest``. Already validated.

    Returns:
        Session dates. ``newest`` is reverse chronological. ``oldest`` is
        chronological. Holidays and weekends are absent.
    """
    sessions = tuple(item.trade_date for item in trading_sessions(start, end))
    if order == ORDER_OLDEST:
        return sessions
    return tuple(reversed(sessions))


def _day_needs_work(
    day: date,
    datasets: Sequence[str],
    covered: Mapping[str, frozenset[date]],
    unfinished: frozenset[date],
) -> bool:
    """Return whether one session still needs a plan or a claim.

    Args:
        day: Session date.
        datasets: Datasets that must each be finished.
        covered: Sessions that already have a row for each dataset.
        unfinished: Sessions with a pending, running, or failed row. Read once
            for the whole range by ``ProgressQueue.unfinished_dates``.

    Returns:
        True when the session is unfinished or a dataset has no row.
    """
    if day in unfinished:
        return True
    return any(day not in covered[name] for name in datasets)


def _take_jobs(
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None,
    count: int,
    start: date,
    end: date,
    datasets: Sequence[str],
    order: str,
) -> list[PlanJob]:
    """Claim up to ``count`` jobs and commit that they are running.

    Args:
        database_url: Postgres URL when ``queue`` and ``engine`` are unset.
        queue: Progress queue for this run.
        engine: Run-scoped progress engine.
        count: Maximum jobs to claim.
        start: First session date, inclusive.
        end: Last session date, inclusive.
        datasets: Datasets to claim.
        order: ``newest`` or ``oldest``.

    Returns:
        The claimed jobs. Empty when nothing pending is left in the window.
    """
    with _open_queue(database_url, queue, engine) as store:
        return store.claim(count, start=start, end=end, datasets=datasets, order=order)


def _record_outcome(
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None,
    outcome: JobOutcome,
) -> None:
    """Mark one finished job and commit it.

    Args:
        database_url: Postgres URL when ``queue`` and ``engine`` are unset.
        queue: Progress queue for this run.
        engine: Run-scoped progress engine.
        outcome: Worker result, including a scrubbed failure reason.

    Returns:
        None.
    """
    with _open_queue(database_url, queue, engine) as store:
        store.mark(outcome.as_job(), outcome.status, outcome.row_count, error=outcome.error)


async def _run_claimed(job: PlanJob, process: ProcessBatch) -> JobOutcome:
    """Run one claimed job.

    The batch helper still accepts a sequence so existing callers can pass a
    list. The claim loop only ever puts one job in that list, so a finished
    worker is not held behind the rest of a batch.

    Args:
        job: Job already marked running.
        process: Runs the one-job batch.

    Returns:
        The worker outcome, or a failed outcome when the worker raises or
        returns something other than one result.
    """
    try:
        finished = list(await process((job,)))
    except Exception as exc:
        return _failed(job, safe_error(exc))
    if len(finished) != 1:
        return _failed(job, "worker returned no outcome")
    return finished[0]


def _start_claimed(
    inflight: dict[asyncio.Task[JobOutcome], PlanJob],
    jobs: Sequence[PlanJob],
    process: ProcessBatch,
) -> None:
    """Schedule one task per claimed job.

    Args:
        inflight: Tasks that have not been marked yet. Updated in place.
        jobs: Jobs already marked running.
        process: Runs one job.

    Returns:
        None.
    """
    for job in jobs:
        inflight[asyncio.create_task(_run_claimed(job, process))] = job


async def _stop_claimed(inflight: dict[asyncio.Task[JobOutcome], PlanJob]) -> None:
    """Cancel claims that have not finished.

    A job that is still running when the parent stops stays ``running``. The
    next backfill returns it to pending after the stale window. Marking it
    failed here would hide a write the worker may already have committed.
    Tasks that already have an outcome are left for the caller to mark.

    Args:
        inflight: Unmarked tasks. Cancellation is requested for those that
            are still running.

    Returns:
        None.
    """
    running = [task for task in inflight if not task.done()]
    for task in running:
        task.cancel()
    if running:
        await asyncio.gather(*running, return_exceptions=True)


async def _claim_loop(
    *,
    database_url: str | None,
    queue: ProgressQueue | None,
    start: date,
    end: date,
    datasets: Sequence[str],
    limit: int,
    process: ProcessBatch,
    order: str,
    engine: Engine | None = None,
) -> list[JobOutcome]:
    """Claim pending jobs and mark each outcome as soon as it finishes.

    Up to ``limit`` jobs run at once. When one finishes it is marked, then
    one more job is claimed. Workers do not wait for the slowest job in a
    previously claimed group. Claiming stays in this process, under the
    machine lock, so a second backfill cannot take rows or open its own
    request cap.

    Args:
        database_url: Postgres URL when ``queue`` is not an in-memory store.
        queue: Progress queue for this run.
        start: First session date, inclusive.
        end: Last session date, inclusive.
        datasets: Datasets to claim.
        limit: Maximum jobs in flight. Also the first claim size.
        process: Runs one claimed job. The list it receives has one job.
        order: ``newest`` or ``oldest``.
        engine: Progress engine for this run. ``None`` opens a short-lived
            engine per claim and mark, which tests do when they pass a queue.

    Returns:
        Outcomes in the order they were marked.
    """
    outcomes: list[JobOutcome] = []
    inflight: dict[asyncio.Task[JobOutcome], PlanJob] = {}
    try:
        _start_claimed(
            inflight,
            _take_jobs(database_url, queue, engine, limit, start, end, datasets, order),
            process,
        )
        while inflight:
            done, _pending = await asyncio.wait(tuple(inflight), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                inflight.pop(task)
                outcome = task.result()
                _record_outcome(database_url, queue, engine, outcome)
                outcomes.append(outcome)
            free = limit - len(inflight)
            if free > 0:
                _start_claimed(
                    inflight,
                    _take_jobs(database_url, queue, engine, free, start, end, datasets, order),
                    process,
                )
    finally:
        await _stop_claimed(inflight)
        _mark_finished(inflight, database_url, queue, engine)
    return outcomes


def _mark_finished(
    inflight: dict[asyncio.Task[JobOutcome], PlanJob],
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None,
) -> None:
    """Mark claims that finished before the loop stopped.

    Args:
        inflight: Tasks not yet marked. A task that was cancelled or that is
            still running is left ``running`` for the stale reset.
        database_url: Postgres URL when ``queue`` and ``engine`` are unset.
        queue: Progress queue for this run.
        engine: Run-scoped progress engine.

    Returns:
        None. A mark that fails is skipped so shutdown can release the rest.
    """
    for task in inflight:
        if task.cancelled() or not task.done():
            continue
        try:
            if task.exception() is not None:
                continue
            _record_outcome(database_url, queue, engine, task.result())
        except Exception:
            continue


async def _drain_sessions(
    *,
    expirations: Sequence[date],
    effective_start: date,
    effective_end: date,
    order: str,
    database_url: str | None,
    queue: ProgressQueue | None,
    datasets: Sequence[str],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    limit: int,
    process: ProcessBatch,
    engine: Engine | None,
) -> list[JobOutcome]:
    """Plan and drain one session before starting the next.

    Args:
        expirations: Listed SPXW expirations. Already fetched.
        effective_start: First session after the floor clamp.
        effective_end: Last session. Also the placeholder horizon, so a
            one-day plan keeps the same expirations as one plan of the range.
        order: ``newest`` or ``oldest``.
        database_url: Postgres URL, or ``None`` for an in-memory queue.
        queue: Progress queue.
        datasets: Datasets to load.
        max_dte: Optional calendar DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        limit: Maximum jobs in flight.
        process: Runs one claimed job.
        engine: Progress engine for this run, or ``None`` when ``queue`` is set.

    Returns:
        Outcomes in the order they were marked. With ``newest``, every job for
        a later session is claimed and marked before an earlier session is planned.
    """
    days = _ordered_sessions(effective_start, effective_end, order)
    if not days:
        return []
    with _open_queue(database_url, queue, engine) as store:
        covered = store.covered_dates(start=effective_start, end=effective_end, datasets=datasets)
        unfinished = store.unfinished_dates(start=effective_start, end=effective_end, datasets=datasets)
    outcomes: list[JobOutcome] = []
    for day in days:
        if not _day_needs_work(day, datasets, covered, unfinished):
            continue
        with _open_queue(database_url, queue, engine) as store:
            run_plan(
                expirations,
                day,
                day,
                datasets=datasets,
                max_dte=max_dte,
                queue=store,
                horizon_end=effective_end,
                near_dte=near_dte,
                weekly_dte=weekly_dte,
                standard_dte=standard_dte,
                roll_in_dte=roll_in_dte,
                materialize=False,
            )
        finished = await _claim_loop(
            database_url=database_url,
            queue=queue,
            start=day,
            end=day,
            datasets=datasets,
            limit=limit,
            process=process,
            order=order,
            engine=engine,
        )
        outcomes.extend(finished)
    return outcomes


async def _execute_pool(
    *,
    database_url: str,
    queue: ProgressQueue | None,
    api_base_url: str,
    expirations: Sequence[date],
    effective_start: date,
    effective_end: date,
    datasets: Sequence[str],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    strike_range: int | None,
    batch_size: int,
    worker_count: int,
    order: str,
    engine: Engine | None,
) -> list[JobOutcome]:
    """Claim jobs into the aiomultiprocess pool, one session at a time.

    Each worker runs one job. When it finishes, the parent marks that job and
    claims another onto the worker that just became free. The account-wide
    request semaphore is still the one installed by the pool.

    Args:
        database_url: Postgres URL passed to each worker. Not logged.
        queue: Progress queue.
        api_base_url: Terminal base URL.
        expirations: Listed SPXW expirations.
        effective_start: First session after the floor clamp.
        effective_end: Last session date.
        datasets: Datasets to claim.
        max_dte: Optional calendar DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        strike_range: Strike window width.
        batch_size: Insert batch size.
        worker_count: Worker processes. Also the maximum number of jobs in flight.
        order: ``newest`` or ``oldest``.
        engine: Progress engine for this run.

    Returns:
        One outcome per claimed job.
    """
    async with Pool(**theta_pool_kwargs(worker_count, scheduler=IdleFirst())) as pool:

        async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
            """Run each claimed job on the pool.

            The claim loop passes one job. ``apply`` places that job on the
            worker queue with the least work in flight.

            Args:
                batch: Jobs already marked running.

            Returns:
                Worker outcomes, in batch order.
            """
            outcomes: list[JobOutcome] = []
            for job in batch:
                outcomes.append(
                    await pool.apply(
                        load_plan_job,
                        (job, api_base_url, database_url, strike_range, batch_size),
                    )
                )
            return outcomes

        return await _drain_sessions(
            expirations=expirations,
            effective_start=effective_start,
            effective_end=effective_end,
            order=order,
            database_url=database_url,
            queue=queue,
            datasets=datasets,
            max_dte=max_dte,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
            limit=worker_count,
            process=process,
            engine=engine,
        )


async def _execute_inline(
    client: ThetaDataClient,
    *,
    database_url: str | None,
    queue: ProgressQueue | None,
    expirations: Sequence[date],
    effective_start: date,
    effective_end: date,
    datasets: Sequence[str],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    strike_range: int | None,
    batch_size: int,
    writer: Callable[[PlanJob, Sequence[PendingFact]], int] | None,
    order: str,
    progress_engine: Engine | None,
) -> list[JobOutcome]:
    """Claim jobs and load them on the parent's event loop.

    Args:
        client: Open parent client.
        database_url: Postgres URL, or ``None`` when ``writer`` stores the rows.
        queue: Progress queue.
        expirations: Listed SPXW expirations.
        effective_start: First session after the floor clamp.
        effective_end: Last session date.
        datasets: Datasets to claim.
        max_dte: Optional calendar DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        strike_range: Strike window width.
        batch_size: Insert batch size.
        writer: In-process sink. ``None`` writes to postgres.
        order: ``newest`` or ``oldest``.
        progress_engine: Progress engine for this run. Separate from the
            upsert engine opened below.

    Returns:
        One outcome per claimed job.

    Raises:
        LoadError: Postgres was requested and the URL is missing.
    """
    engine = None if writer is not None or database_url is None else open_engine(database_url)
    if writer is None and engine is None:
        raise LoadError("database URL is required")

    def persist(job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Write one batch to the test sink or to postgres.

        Args:
            job: Job the batch belongs to.
            facts: Rows to store.

        Returns:
            Rows written.
        """
        if writer is not None:
            return writer(job, facts)
        assert engine is not None
        return write_batch(engine, job, facts)

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Load a claimed batch on this event loop.

        Args:
            batch: Jobs already marked running.

        Returns:
            Outcomes in batch order.
        """
        return [await load_one(client, job, strike_range, batch_size, persist) for job in batch]

    try:
        return await _drain_sessions(
            expirations=expirations,
            effective_start=effective_start,
            effective_end=effective_end,
            order=order,
            database_url=database_url,
            queue=queue,
            datasets=datasets,
            max_dte=max_dte,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
            limit=1,
            process=process,
            engine=progress_engine,
        )
    finally:
        if engine is not None:
            engine.dispose()


def _counts(outcomes: Sequence[JobOutcome]) -> tuple[int, int, int, int]:
    """Sum rows and status counts for this run.

    Args:
        outcomes: Jobs attempted. A finished rerun passes an empty sequence.

    Returns:
        New rows, done jobs, empty jobs, and failed jobs.
    """
    new_rows = sum(outcome.row_count for outcome in outcomes)
    done = sum(1 for outcome in outcomes if outcome.status == DONE)
    empty = sum(1 for outcome in outcomes if outcome.status == EMPTY)
    failed = sum(1 for outcome in outcomes if outcome.status == FAILED)
    return new_rows, done, empty, failed


async def run_backfill(
    *,
    start: date,
    end: date,
    api_base_url: str,
    database_url: str | None,
    datasets: Sequence[str] | None = None,
    max_dte: int | None = None,
    strike_range: int | None = DEFAULT_STRIKE_RANGE,
    worker_count: int | None = None,
    lock_path: Path | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    queue: ProgressQueue | None = None,
    use_pool: bool = True,
    writer: Callable[[PlanJob, Sequence[PendingFact]], int] | None = None,
    order: str = ORDER_NEWEST,
    near_dte: int = NEAR_EXPIRATION_DTE,
    weekly_dte: int = WEEKLY_EXPIRATION_DTE,
    standard_dte: int = STANDARD_EXPIRATION_DTE,
    roll_in_dte: int = ROLL_IN_EXPIRATION_DTE,
    exact_counts: bool = False,
) -> LoadReport:
    """Plan a range and load the jobs that are not already finished.

    The default claims the newest unfinished session and finishes it before
    planning the next older one. ``oldest`` walks forward from the start.
    Resume skips sessions that are already done or empty. Each session is
    planned on its own, so a multi-year range does not build the full job
    list before the first download.

    Args:
        start: First date. Dates before 2022-05-16 are clamped.
        end: Last date.
        api_base_url: Theta Terminal v3 base URL.
        database_url: Postgres URL. Required for the process pool. Not logged.
        datasets: Datasets to load. ``None`` loads every SPXW dataset.
        max_dte: Optional extra calendar DTE cap after VS3D selection.
        strike_range: Strikes on each side of ATM. ``None`` is the full chain.
            The default is 125. Open interest and EOD ignore it.
        worker_count: Worker processes. ``None`` uses 4.
        lock_path: Machine lock file. ``None`` uses ``/tmp/curator-theta.lock``.
        batch_size: Insert batch size.
        queue: Progress queue. ``None`` opens postgres, or a fresh memory queue
            when there is no database URL.
        use_pool: When true, parsing and upserts run in the aiomultiprocess pool.
        writer: In-process sink used instead of postgres. Tests pass this with
            ``use_pool`` false.
        order: ``newest`` (default) or ``oldest``.
        near_dte: Inclusive DTE that keeps every listed expiration.
        weekly_dte: Inclusive DTE for non-third-Friday weeklies.
        standard_dte: Inclusive DTE for monthlies, quarterlies, and end-of-month.
        roll_in_dte: Inclusive DTE for the next standard expiration past
            ``standard_dte``.
        exact_counts: When true, the report counts fact-table rows. The default
            sums ``theta.progress`` and does not scan those tables.

    Returns:
        Counts and byte sizes. A second call after every session in the range
        is done or empty reports zero requests and zero new rows.

    Raises:
        LoadError: The request cannot be run.
        PlanRangeError: The dates, datasets, DTE cap, or VS3D windows are not usable.
        PlanFloorError: The range ends before 2022-05-16.
        ProgressError: ``order`` is not ``newest`` or ``oldest``.
    """
    chosen = parse_claim_order(order)
    _validate(strike_range, batch_size, worker_count, use_pool, writer)
    if use_pool and not database_url:
        raise LoadError("database URL is required")
    effective_start, effective_end, sessions_loaded, sessions_full = session_span(start, end)
    selected = parse_datasets(datasets)
    validate_selection_bounds(max_dte, near_dte, weekly_dte, standard_dte, roll_in_dte)
    if queue is None and database_url is None:
        queue = MemoryProgressStore()
    lock = lock_path or Path("/tmp/curator-theta.lock")
    async with backfill_lock(lock):
        outcomes, list_requests = await _load(
            queue=queue,
            database_url=database_url,
            api_base_url=api_base_url,
            effective_start=effective_start,
            effective_end=effective_end,
            datasets=selected,
            max_dte=max_dte,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
            strike_range=strike_range,
            batch_size=batch_size,
            worker_count=worker_count,
            use_pool=use_pool,
            writer=writer,
            order=chosen,
        )
    if database_url is None:
        stored_rows: dict[tuple[str, str], int] = {}
        stored_bytes = empty_bytes()
    else:
        stored_rows, stored_bytes = read_storage(
            database_url,
            effective_start,
            effective_end,
            exact=exact_counts,
        )
    new_rows, done, empty, failed = _counts(outcomes)
    requests = list_requests + sum(outcome.requests for outcome in outcomes)
    errors = tuple(outcome.error for outcome in outcomes if outcome.error)
    return LoadReport(
        rows=stored_rows,
        relation_bytes=stored_bytes,
        sessions_loaded=sessions_loaded,
        sessions_full=sessions_full,
        requests=requests,
        new_rows=new_rows,
        jobs_done=done,
        jobs_empty=empty,
        jobs_failed=failed,
        errors=errors,
    )


async def _load(
    *,
    queue: ProgressQueue | None,
    database_url: str | None,
    api_base_url: str,
    effective_start: date,
    effective_end: date,
    datasets: tuple[str, ...],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    strike_range: int | None,
    batch_size: int,
    worker_count: int | None,
    use_pool: bool,
    writer: Callable[[PlanJob, Sequence[PendingFact]], int] | None,
    order: str,
) -> tuple[list[JobOutcome], int]:
    """Fetch expirations only when the range still has work.

    Args:
        queue: Progress queue.
        database_url: Postgres URL, or ``None`` for an in-memory queue.
        api_base_url: Terminal base URL.
        effective_start: Start after the floor clamp.
        effective_end: End date. Also the placeholder horizon.
        datasets: Datasets to load.
        max_dte: Optional DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        strike_range: Strike window width.
        batch_size: Insert batch size.
        worker_count: Pool size. ``None`` uses 4.
        use_pool: Use worker processes when true.
        writer: Optional in-process sink.
        order: ``newest`` or ``oldest``. Already validated.

    Returns:
        Outcomes, and 1 when the expiration list was requested, otherwise 0.
    """
    # A caller-supplied queue is the store. Opening an engine as well would
    # connect even though every claim uses ``queue``.
    engine_url = None if queue is not None else database_url
    with open_progress_engine(engine_url) as progress_engine:
        stale_before = datetime.now(timezone.utc) - STALE_RUNNING_AFTER
        with _open_queue(database_url, queue, progress_engine) as store:
            store.reset_stale(stale_before, start=effective_start, end=effective_end, datasets=datasets)
            finished = _range_finished(store, effective_start, effective_end, datasets)
        if finished:
            return [], 0
        if database_url is not None and DATASET_QUOTES in datasets:
            ensure_quote_partitions(database_url, effective_start, effective_end)
        async with ThetaDataClient(_client_settings(api_base_url)) as client:
            expirations = await load_spxw_expirations(client)
            if not use_pool:
                outcomes = await _execute_inline(
                    client,
                    database_url=database_url,
                    queue=queue,
                    expirations=expirations,
                    effective_start=effective_start,
                    effective_end=effective_end,
                    datasets=datasets,
                    max_dte=max_dte,
                    near_dte=near_dte,
                    weekly_dte=weekly_dte,
                    standard_dte=standard_dte,
                    roll_in_dte=roll_in_dte,
                    strike_range=strike_range,
                    batch_size=batch_size,
                    writer=writer,
                    order=order,
                    progress_engine=progress_engine,
                )
                return outcomes, 1
        workers = _worker_count(worker_count)
        if database_url is None:
            raise LoadError("database URL is required")
        outcomes = await _execute_pool(
            database_url=database_url,
            queue=queue,
            api_base_url=api_base_url,
            expirations=expirations,
            effective_start=effective_start,
            effective_end=effective_end,
            datasets=datasets,
            max_dte=max_dte,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
            strike_range=strike_range,
            batch_size=batch_size,
            worker_count=workers,
            order=order,
            engine=progress_engine,
        )
        return outcomes, 1
