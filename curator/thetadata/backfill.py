"""Run planned SPXW jobs through the worker pool.

A finished range is a no-op: no expiration list, no history requests, no new
rows. Every NYSE session in the range must already have a row for each
requested dataset. A later session that was never planned is still loaded when
an earlier session is done. Otherwise the parent lists SPXW expirations once,
then keeps a small buffer of sessions planned ahead of the ones still
downloading. Each session is limited to expirations ``option/list/contracts``
still listed that day, and the parent lists strikes for the intraday window
concurrently. The default walk is newest session first, and within a session
the shorter bar is claimed first. ``oldest`` walks forward and keeps that
bar order. Claiming is ``FOR UPDATE SKIP LOCKED``, so a claim that spans
dates cannot take an older session while a newer one is still pending. The
parent keeps one job in flight per worker. Workers outnumber the HTTP cap so
a slot can be reused while another worker parses or writes. The parent holds
the machine lock for the whole run so a second backfill cannot open its own
request gate. The default pool is 8 processes. The HTTP gate starts at 4.
End-of-run row counts come from ``theta.progress`` unless exact counts are
requested. Quote partitions are created once before workers start. A streak
of HTTP 429 or terminal-unreachable failures stops the run. Jobs already in
flight are marked, and unclaimed jobs stay pending. A job that exceeds its
wall-clock limit is requeued once, then failed.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from sqlalchemy.engine import Engine

from curator.thetadata.calendar import trading_sessions
from curator.thetadata.circuit import FailureCircuit, is_circuit_failure
from curator.thetadata.client.failure import classify_failure, outcome_error
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.config import (
    CIRCUIT_FAILURE_LIMIT,
    DEFAULT_BACKFILL_WORKERS,
    DEFAULT_BATCH_SIZE,
    DEFAULT_CONCURRENCY_CEILING,
    DEFAULT_CONCURRENCY_COOLDOWN,
    DEFAULT_CONCURRENCY_LATENCY_RATIO,
    DEFAULT_CONCURRENCY_WINDOW,
    DEFAULT_JOB_TIMEOUT,
    DEFAULT_PLAN_AHEAD,
    NEAR_EXPIRATION_DTE,
    ROLL_IN_EXPIRATION_DTE,
    STANDARD_EXPIRATION_DTE,
    WEEKLY_EXPIRATION_DTE,
    Settings,
)
from curator.thetadata.exceptions import (
    ThetaDataCircuitOpenError,
    ThetaDataNoDataError,
    ThetaDataRateLimitError,
    ThetaDataTerminalUnreachableError,
    configure_thetadata_logging,
)
from curator.thetadata.identity import calendar_dte, normalize_symbol
from curator.thetadata.jobs import DATASET_QUOTES, DATASETS_INTRADAY, SYMBOL_SPXW, PlanJob
from curator.thetadata.limits import backfill_lock, request_slots
from curator.thetadata.mapping import LoadError, PendingFact
from curator.thetadata.planner import (
    load_spxw_expirations,
    parse_datasets,
    run_plan,
    select_spxw_expirations,
    validate_selection_bounds,
)
from curator.thetadata.progress import (
    DONE,
    EMPTY,
    FAILED,
    ORDER_NEWEST,
    ORDER_OLDEST,
    PENDING,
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
from curator.thetadata.workers.pool import IdleFirst, ThetaPool, theta_pool_kwargs

logger = logging.getLogger(__name__)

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
        worker_count: Caller override. ``None`` uses 8, above the account HTTP
            cap, rather than the machine's CPU count.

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


@dataclass
class _ParentRequests:
    """Logical list calls made by the parent before a job runs.

    Args:
        count: Contract and strike requests. The expiration list is counted
            separately. A retry inside the client is the same call.
    """

    count: int = 0


def _listing_reason(exc: BaseException) -> str:
    """Return the stored reason code for a listing failure.

    Args:
        exc: Rate limit or unreachable terminal error.

    Returns:
        ``http_429``, ``timeout``, or another reason code.
    """
    reason, _message = classify_failure(exc)
    return reason


def _strike_expirations(
    day: date,
    candidates: Sequence[date],
    *,
    datasets: Sequence[str],
    max_dte: int | None,
    strike_range: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
) -> tuple[date, ...]:
    """Return expirations whose intraday jobs need a strike list.

    Args:
        day: Session being planned.
        candidates: Expirations listed on ``day`` and on the all-time list.
        datasets: Datasets this run will load.
        max_dte: Optional extra DTE cap. Expirations past it are not prefetched.
        strike_range: Window width. ``None`` means the full chain, which does
            not call ``option/list/strikes``.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.

    Returns:
        Expirations VS3D will keep for this session when an intraday dataset
        is loaded with a finite strike window. Empty when strikes are not used.
    """
    if strike_range is None or not any(name in DATASETS_INTRADAY for name in datasets):
        return ()
    selected = select_spxw_expirations(
        day,
        candidates,
        near_dte=near_dte,
        weekly_dte=weekly_dte,
        standard_dte=standard_dte,
        roll_in_dte=roll_in_dte,
    )
    if max_dte is None:
        return selected
    return tuple(expiration for expiration in selected if calendar_dte(day, expiration) <= max_dte)


async def _session_expirations(client: ThetaDataClient, day: date) -> frozenset[date]:
    """Read SPXW expirations quoted on one session.

    Args:
        client: Open parent client.
        day: Session date passed to ``option/list/contracts``.

    Returns:
        Expiration dates present that day. Empty when the terminal has no
        contracts. The caller intersects this with the all-time expiration list
        before VS3D selection.

    Raises:
        ThetaDataClientError: The terminal fails for a reason other than no data.
    """
    found: set[date] = set()
    try:
        async for row in client.list_contracts(day, SYMBOL_SPXW, request_type="quote"):
            try:
                if normalize_symbol(row.symbol) != SYMBOL_SPXW:
                    continue
            except ValueError:
                continue
            found.add(row.expiration)
    except ThetaDataNoDataError:
        return frozenset()
    return frozenset(found)


async def _prefetch_strikes(
    client: ThetaDataClient,
    expirations: Sequence[date],
    tally: _ParentRequests,
) -> list[BaseException]:
    """List strikes once per expiration that this client has not cached.

    Uncached expirations are requested together. Each call takes the shared
    HTTP gate, so the account cap still applies. The tally is incremented
    before the first await in each task.

    Args:
        client: Open parent client. Successful and empty results stay on it.
        expirations: Expirations intraday jobs will window.
        tally: Incremented once per list call, including a 472.

    Returns:
        Rate-limit and unreachable errors, one per expiration that failed that
        way. An empty list means every list succeeded or had no strikes.

    Raises:
        Exception: The terminal fails for a reason other than no data, a rate
            limit, or an unreachable terminal.
    """
    missing = [expiration for expiration in expirations if client.cached_strikes(SYMBOL_SPXW, expiration) is None]
    if not missing:
        return []

    async def _one(expiration: date) -> BaseException | None:
        """List one expiration and return a storm error.

        Args:
            expiration: Expiration whose strikes are not cached.

        Returns:
            The rate-limit or unreachable error, or ``None`` when the list
            succeeded or the terminal had no strikes.
        """
        tally.count += 1
        try:
            async for _row in client.list_strikes(SYMBOL_SPXW, expiration):
                pass
        except ThetaDataNoDataError:
            return None
        except (ThetaDataRateLimitError, ThetaDataTerminalUnreachableError) as exc:
            return exc
        return None

    found = await asyncio.gather(*(_one(expiration) for expiration in missing))
    return [exc for exc in found if exc is not None]


def _with_strikes(job: PlanJob, client: ThetaDataClient, strike_range: int | None) -> PlanJob:
    """Attach a cached strike list so a worker does not list it again.

    Args:
        job: Claimed job.
        client: Parent client that prefetched strikes.
        strike_range: Window width. ``None`` leaves the job unchanged.

    Returns:
        The same job, or a copy carrying ``listed_strikes`` and, for a bulk
        job, ``listed_chains`` for every covered expiration already cached.
        Daily jobs and an unlimited strike range are unchanged.
    """
    if strike_range is None or job.dataset not in DATASETS_INTRADAY or job.listed_strikes is not None:
        return job
    expirations = job.covered if job.covered else (job.expiration,)
    chains: list[tuple[date, tuple[Decimal, ...]]] = []
    for expiration in expirations:
        cached = client.cached_strikes(job.symbol, expiration)
        if cached is None:
            continue
        chains.append((expiration, cached))
    if not chains:
        return job
    lead = next((strikes for expiration, strikes in chains if expiration == job.expiration), None)
    return replace(job, listed_strikes=lead, listed_chains=tuple(chains))


async def _prepare_session(
    client: ThetaDataClient,
    day: date,
    expirations: Sequence[date],
    *,
    datasets: Sequence[str],
    max_dte: int | None,
    strike_range: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    tally: _ParentRequests,
    circuit: FailureCircuit,
) -> tuple[date, ...] | None:
    """Intersect one session with contracts listed that day and cache strikes.

    A listing failure counts toward the circuit. A listing that succeeds does
    not clear the streak, so a later history storm is still consecutive.

    Args:
        client: Open parent client.
        day: Session to plan.
        expirations: All-time SPXW expirations.
        datasets: Datasets to load.
        max_dte: Optional extra DTE cap.
        strike_range: Window width, or ``None`` for the full chain.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        tally: Parent request counter.
        circuit: Run-wide failure streak.

    Returns:
        Expirations to hand to ``run_plan``. ``None`` when listing failed and
        the circuit has not opened; the session is left unplanned.

    Raises:
        ThetaDataCircuitOpenError: Listing failures reached the circuit limit.
        ThetaDataClientError: The terminal rejected the list for another reason.
    """
    tally.count += 1
    try:
        active = await _session_expirations(client, day)
    except (ThetaDataRateLimitError, ThetaDataTerminalUnreachableError) as exc:
        circuit.fail(_listing_reason(exc))
        return None
    candidates = tuple(expiration for expiration in expirations if expiration in active)
    failures = await _prefetch_strikes(
        client,
        _strike_expirations(
            day,
            candidates,
            datasets=datasets,
            max_dte=max_dte,
            strike_range=strike_range,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
        ),
        tally,
    )
    for exc in failures:
        circuit.fail(_listing_reason(exc))
    if failures:
        return None
    return candidates


def _take_jobs(
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None,
    count: int,
    start: date,
    end: date,
    datasets: Sequence[str],
    order: str,
    pipeline: _Ahead | None = None,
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
        pipeline: Rolling plan buffer. When set, the claim holds its lock so
            a session cannot be published between the read and the commit.

    Returns:
        The claimed jobs. Empty when nothing pending is left in the window.
    """
    held = pipeline.lock if pipeline is not None else nullcontext()
    with held:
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


@dataclass
class _Ahead:
    """Sessions planned ahead of the claim loop.

    Args:
        plan_ahead: How many sessions may have unfinished work at once.
        planner_done: True once the planner has exited.
        stop: True when the claim loop wants the planner to exit.
        active: Sessions whose jobs have not all reached a terminal status.
        remaining: Jobs still expected to finish in each active session.
        generation: Increments when a session is published. A claim that
            started before that publish is retried.
        lock: Held across publishing a session and claiming its jobs.
        claim_wake: Set when a session is ready to claim or the planner exits.
        plan_wake: Set when a session finishes and another may be planned.
    """

    plan_ahead: int
    planner_done: bool = False
    stop: bool = False
    active: int = 0
    remaining: dict[date, int] = field(default_factory=dict)
    generation: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)
    claim_wake: asyncio.Event = field(default_factory=asyncio.Event)
    plan_wake: asyncio.Event = field(default_factory=asyncio.Event)


def _stuck_outcome(job: PlanJob, attempt: int, reason: str, message: str) -> JobOutcome:
    """Requeue a stuck job once, then fail it.

    Args:
        job: Job the worker did not finish.
        attempt: How many times this job has been handed out. The second
            failure is terminal.
        reason: Reason code stored on the final failure.
        message: Short text stored with that reason. Not used on the requeue,
            which clears ``theta.progress.error``.

    Returns:
        A pending outcome on the first failure, or a failed outcome on the second.
    """
    if attempt >= 2:
        logger.error(
            "ThetaData job failed root=%s date=%s dataset=%s expiration=%s reason=%s message=%s",
            job.symbol,
            job.trade_date.isoformat(),
            job.dataset,
            job.expiration.isoformat(),
            reason,
            message,
        )
        return JobOutcome(
            dataset=job.dataset,
            trade_date=job.trade_date,
            expiration=job.expiration,
            interval_s=job.interval_s,
            status=FAILED,
            row_count=0,
            requests=0,
            error=outcome_error(reason, message),
            reason=reason,
        )
    logger.warning(
        "ThetaData job requeued root=%s date=%s dataset=%s expiration=%s reason=%s",
        job.symbol,
        job.trade_date.isoformat(),
        job.dataset,
        job.expiration.isoformat(),
        reason,
    )
    return JobOutcome(
        dataset=job.dataset,
        trade_date=job.trade_date,
        expiration=job.expiration,
        interval_s=job.interval_s,
        status=PENDING,
        row_count=0,
        requests=0,
        error=None,
        reason=reason,
    )


async def _run_claimed(job: PlanJob, process: ProcessBatch, timeout: float, attempt: int) -> JobOutcome:
    """Run one claimed job, or requeue it when it does not finish.

    The batch helper still accepts a sequence so existing callers can pass a
    list. The claim loop only ever puts one job in that list, so a finished
    worker is not held behind the rest of a batch. Cancellation is not a
    failure: the job stays ``running`` for the stale reset.

    Args:
        job: Job already marked running.
        process: Runs the one-job batch.
        timeout: Seconds before the job is treated as stuck.
        attempt: How many times this job has been handed out, including this one.

    Returns:
        The worker outcome, a pending requeue, or a failed outcome.

    Raises:
        asyncio.CancelledError: The parent is shutting down.
    """
    try:
        finished = list(await asyncio.wait_for(process((job,)), timeout))
    except TimeoutError:
        return _stuck_outcome(job, attempt, "timeout", "the job exceeded its wall-clock limit")
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        reason, message = classify_failure(exc)
        return _stuck_outcome(job, attempt, reason, message or safe_error(exc))
    if len(finished) != 1:
        return _stuck_outcome(job, attempt, "RuntimeError", "worker returned no outcome")
    return finished[0]


def _start_claimed(
    inflight: dict[asyncio.Task[JobOutcome], PlanJob],
    jobs: Sequence[PlanJob],
    process: ProcessBatch,
    attempts: dict[tuple[str, date, date], int],
    timeout: float,
) -> None:
    """Schedule one task per claimed job.

    Args:
        inflight: Tasks that have not been marked yet. Updated in place.
        jobs: Jobs already marked running.
        process: Runs one job.
        attempts: Times each job key has been handed out. Updated in place.
        timeout: Seconds before a job is treated as stuck.

    Returns:
        None.
    """
    for job in jobs:
        key = job.key()
        attempt = attempts.get(key, 0) + 1
        attempts[key] = attempt
        inflight[asyncio.create_task(_run_claimed(job, process, timeout, attempt))] = job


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
    circuit: FailureCircuit | None = None,
    engine: Engine | None = None,
    job_timeout: float = DEFAULT_JOB_TIMEOUT,
    pipeline: _Ahead | None = None,
    on_stop: Callable[[], None] | None = None,
) -> list[JobOutcome]:
    """Claim pending jobs and mark each outcome as soon as it finishes.

    Up to ``limit`` jobs run at once. When one finishes it is marked, then
    one more job is claimed. Workers do not wait for the slowest job in a
    previously claimed group. Claiming and marking run on a thread so the
    event loop can keep scheduling downloads. A job that exceeds
    ``job_timeout``, or whose worker raises, is put back to pending once and
    then failed. Cancellation leaves the job ``running``.

    Args:
        database_url: Postgres URL when ``queue`` is not an in-memory store.
        queue: Progress queue for this run.
        start: First session date, inclusive.
        end: Last session date, inclusive.
        datasets: Datasets to claim.
        limit: Maximum jobs in flight. Also the first claim size.
        process: Runs one claimed job. The list it receives has one job.
        order: ``newest`` or ``oldest``.
        circuit: Streak shared across sessions. ``None`` uses a fresh circuit
            at the default limit, which a single failure does not open.
        engine: Progress engine for this run. ``None`` opens a short-lived
            engine per claim and mark, which tests do when they pass a queue.
        job_timeout: Seconds before a claimed job is treated as stuck.
        pipeline: Rolling plan buffer. ``None`` claims whatever is already queued.
        on_stop: Called once before in-flight tasks are cancelled, so a pool
            can refuse replacement workers during shutdown.

    Returns:
        Outcomes in the order they were marked, including a pending requeue.

    Raises:
        ThetaDataCircuitOpenError: Consecutive HTTP 429 or terminal-unreachable
            outcomes reached the circuit limit. Jobs already running are marked
            when they finish. Jobs not yet claimed stay pending.
    """
    breaker = circuit if circuit is not None else FailureCircuit(CIRCUIT_FAILURE_LIMIT)
    outcomes: list[JobOutcome] = []
    inflight: dict[asyncio.Task[JobOutcome], PlanJob] = {}
    attempts: dict[tuple[str, date, date], int] = {}
    opened: ThetaDataCircuitOpenError | None = None
    try:
        while True:
            if _claim_stopped(pipeline, opened) and not inflight:
                break
            if not _claim_stopped(pipeline, opened):
                free = limit - len(inflight)
                ready = pipeline is None or _pipeline_active(pipeline) > 0 or pipeline.planner_done
                if free > 0 and ready:
                    seen = _pipeline_generation(pipeline)
                    jobs = await asyncio.to_thread(
                        _take_jobs,
                        database_url,
                        queue,
                        engine,
                        free,
                        start,
                        end,
                        datasets,
                        order,
                        pipeline,
                    )
                    if jobs:
                        _start_claimed(inflight, jobs, process, attempts, job_timeout)
                    elif not inflight:
                        if pipeline is not None and _pipeline_generation(pipeline) != seen:
                            continue
                        if pipeline is not None and _release_unclaimable(pipeline, seen):
                            continue
                        if not await _claim_ready(pipeline):
                            if pipeline is not None and _pipeline_generation(pipeline) != seen:
                                continue
                            break
                        continue
            if not inflight:
                if pipeline is not None and not pipeline.planner_done and not pipeline.stop:
                    if not await _claim_ready(pipeline):
                        break
                    continue
                break
            done, _pending = await asyncio.wait(tuple(inflight), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                inflight.pop(task)
                if task.cancelled():
                    continue
                task_error = task.exception()
                if task_error is not None:
                    continue
                outcome = task.result()
                await asyncio.to_thread(_record_outcome, database_url, queue, engine, outcome)
                outcomes.append(outcome)
                _release_session(pipeline, outcome)
                opened = _note_circuit(breaker, outcome, opened)
                if opened is not None and pipeline is not None:
                    pipeline.stop = True
                    pipeline.plan_wake.set()
    finally:
        if on_stop is not None:
            on_stop()
        await _stop_claimed(inflight)
        await asyncio.to_thread(_mark_finished, inflight, database_url, queue, engine)
    if opened is not None:
        raise opened
    return outcomes


def _release_unclaimable(pipeline: _Ahead, seen: int) -> bool:
    """Drop a session count that no longer matches pending rows.

    A publish that lands after ``seen`` was captured is left in place. The
    caller claims again. A count that is still ahead of an empty claim is
    cleared so the planner can move on.

    Args:
        pipeline: Rolling plan buffer.
        seen: Generation captured before the empty claim.

    Returns:
        True when the generation changed and the caller should claim again.
    """
    with pipeline.lock:
        if pipeline.generation != seen:
            return True
        if pipeline.active <= 0:
            return False
        logger.warning(
            "ThetaData claim found no pending jobs while %s sessions were still open",
            pipeline.active,
        )
        pipeline.active = 0
        pipeline.remaining.clear()
    pipeline.plan_wake.set()
    return False


def _claim_stopped(pipeline: _Ahead | None, opened: ThetaDataCircuitOpenError | None) -> bool:
    """Return whether the claim loop should take no further jobs.

    Args:
        pipeline: Rolling plan buffer. ``None`` is not stopped by the planner.
        opened: Circuit error that already stopped claiming, or ``None``.

    Returns:
        True when a planner failure or an open circuit has stopped claiming.
    """
    if opened is not None:
        return True
    return pipeline is not None and pipeline.stop


def _pipeline_generation(pipeline: _Ahead | None) -> int:
    """Return the published-session counter.

    Args:
        pipeline: Rolling plan buffer. ``None`` has generation zero.

    Returns:
        The counter. It changes when a session is published.
    """
    if pipeline is None:
        return 0
    with pipeline.lock:
        return pipeline.generation


def _pipeline_active(pipeline: _Ahead) -> int:
    """Return how many sessions still have unfinished jobs.

    Args:
        pipeline: Rolling plan buffer.

    Returns:
        The active-session count.
    """
    with pipeline.lock:
        return pipeline.active


async def _claim_ready(pipeline: _Ahead | None) -> bool:
    """Wait until the planner has something to claim, or report that it is done.

    Args:
        pipeline: Rolling plan buffer. ``None`` means the queue is already full
            and an empty claim is the end of the run.

    Returns:
        True when the caller should claim again. False when planning is finished
        and nothing is pending.
    """
    if pipeline is None or pipeline.stop:
        return False
    if _pipeline_active(pipeline) > 0:
        return True
    if pipeline.planner_done:
        return False
    pipeline.claim_wake.clear()
    if pipeline.stop:
        return False
    if _pipeline_active(pipeline) > 0:
        return True
    if pipeline.planner_done:
        return False
    await pipeline.claim_wake.wait()
    if pipeline.stop:
        return False
    return _pipeline_active(pipeline) > 0 or not pipeline.planner_done


def _release_session(pipeline: _Ahead | None, outcome: JobOutcome) -> None:
    """Count one terminal outcome against the session that produced it.

    Args:
        pipeline: Rolling plan buffer. ``None`` does nothing.
        outcome: Job that was just marked. A pending requeue does not finish
            the session.

    Returns:
        None. The last terminal outcome lets the planner start another session.
    """
    if pipeline is None or outcome.status == PENDING:
        return
    with pipeline.lock:
        left = pipeline.remaining.get(outcome.trade_date)
        if left is None:
            return
        left -= 1
        if left > 0:
            pipeline.remaining[outcome.trade_date] = left
            return
        pipeline.remaining.pop(outcome.trade_date, None)
        pipeline.active = max(0, pipeline.active - 1)
    pipeline.plan_wake.set()


def _note_circuit(
    breaker: FailureCircuit,
    outcome: JobOutcome,
    opened: ThetaDataCircuitOpenError | None,
) -> ThetaDataCircuitOpenError | None:
    """Count one finished job toward the circuit, without claiming another.

    Args:
        breaker: Run-wide failure streak.
        outcome: Job that was just marked.
        opened: The error that already stopped claiming, or ``None``.

    Returns:
        ``opened`` when the circuit was already open. Otherwise ``None``, or
        the error that just opened it. Later jobs that were already running
        are still marked by the caller and do not change this error.
    """
    if opened is not None:
        return opened
    if outcome.status == PENDING:
        if is_circuit_failure(FAILED, outcome.reason, outcome.error):
            try:
                breaker.fail(outcome.reason or "terminal_unreachable")
            except ThetaDataCircuitOpenError as exc:
                return exc
        return None
    try:
        breaker.observe(outcome.status, outcome.reason, outcome.error)
    except ThetaDataCircuitOpenError as exc:
        return exc
    return None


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
    client: ThetaDataClient,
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
    strike_range: int | None,
    limit: int,
    process: ProcessBatch,
    tally: _ParentRequests,
    circuit: FailureCircuit,
    engine: Engine | None,
    plan_ahead: int = DEFAULT_PLAN_AHEAD,
    job_timeout: float = DEFAULT_JOB_TIMEOUT,
    on_stop: Callable[[], None] | None = None,
) -> list[JobOutcome]:
    """Keep a few sessions planned while earlier sessions are still downloading.

    Args:
        client: Open parent client. Lists contracts and strikes for each session.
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
        strike_range: Window width. ``None`` skips the strike list.
        limit: Maximum jobs in flight.
        process: Runs one claimed job. Cached strikes are attached first.
        tally: Parent list-call counter.
        circuit: Run-wide failure streak.
        engine: Progress engine for this run, or ``None`` when ``queue`` is set.
        plan_ahead: Sessions to keep planned. The claim loop does not drain to
            zero between them.
        job_timeout: Seconds before a claimed job is requeued.
        on_stop: Called before in-flight tasks are cancelled.

    Returns:
        Outcomes in the order they were marked. ``newest`` claims the later
        session and the shorter bar first. Planning the next session overlaps
        that work.

    Raises:
        ThetaDataCircuitOpenError: Repeated 429 or terminal-unreachable
            failures stopped the run. Later sessions are not planned.
    """
    days = _ordered_sessions(effective_start, effective_end, order)
    if not days:
        return []
    with _open_queue(database_url, queue, engine) as store:
        covered = store.covered_dates(start=effective_start, end=effective_end, datasets=datasets)
        unfinished = store.unfinished_dates(start=effective_start, end=effective_end, datasets=datasets)

    async def _process(batch: Sequence[PlanJob]) -> Sequence[JobOutcome]:
        """Pass cached strikes into the claimed batch.

        Args:
            batch: Jobs already marked running.

        Returns:
            Outcomes from ``process``.
        """
        bound = [_with_strikes(job, client, strike_range) for job in batch]
        return await process(bound)

    pipeline = _Ahead(plan_ahead=max(1, plan_ahead))
    planner = asyncio.create_task(
        _plan_ahead(
            pipeline,
            client,
            days=days,
            expirations=expirations,
            effective_end=effective_end,
            database_url=database_url,
            queue=queue,
            datasets=datasets,
            max_dte=max_dte,
            near_dte=near_dte,
            weekly_dte=weekly_dte,
            standard_dte=standard_dte,
            roll_in_dte=roll_in_dte,
            strike_range=strike_range,
            tally=tally,
            circuit=circuit,
            engine=engine,
            covered=covered,
            unfinished=unfinished,
        )
    )
    try:
        outcomes = await _claim_loop(
            database_url=database_url,
            queue=queue,
            start=effective_start,
            end=effective_end,
            datasets=datasets,
            limit=limit,
            process=_process,
            order=order,
            circuit=circuit,
            engine=engine,
            job_timeout=job_timeout,
            pipeline=pipeline,
            on_stop=on_stop,
        )
    finally:
        pipeline.stop = True
        pipeline.plan_wake.set()
        planner.cancel()
        gathered = await asyncio.gather(planner, return_exceptions=True)
    planner_error = gathered[0]
    if isinstance(planner_error, Exception) and not isinstance(planner_error, asyncio.CancelledError):
        raise planner_error
    return outcomes


async def _plan_ahead(
    pipeline: _Ahead,
    client: ThetaDataClient,
    *,
    days: Sequence[date],
    expirations: Sequence[date],
    effective_end: date,
    database_url: str | None,
    queue: ProgressQueue | None,
    datasets: Sequence[str],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    strike_range: int | None,
    tally: _ParentRequests,
    circuit: FailureCircuit,
    engine: Engine | None,
    covered: Mapping[str, frozenset[date]],
    unfinished: frozenset[date],
) -> None:
    """Plan sessions until the buffer is full, then wait for one to finish.

    Args:
        pipeline: Buffer shared with the claim loop.
        client: Open parent client.
        days: Sessions in claim order.
        expirations: Listed SPXW expirations.
        effective_end: Last session. Also the placeholder horizon.
        database_url: Postgres URL, or ``None`` for an in-memory queue.
        queue: Progress queue.
        datasets: Datasets to load.
        max_dte: Optional calendar DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        strike_range: Window width. ``None`` skips the strike list.
        tally: Parent list-call counter.
        circuit: Run-wide failure streak.
        engine: Progress engine for this run.
        covered: Sessions that already have a row for each dataset.
        unfinished: Sessions with a pending, running, or failed row.

    Returns:
        None. ``pipeline.planner_done`` is set on the way out.

    Raises:
        ThetaDataCircuitOpenError: A listing storm opened the circuit.
    """
    try:
        for day in days:
            if pipeline.stop:
                return
            if not _day_needs_work(day, datasets, covered, unfinished):
                continue
            await _wait_for_plan_room(pipeline)
            if pipeline.stop:
                return
            candidates = await _prepare_session(
                client,
                day,
                expirations,
                datasets=datasets,
                max_dte=max_dte,
                strike_range=strike_range,
                near_dte=near_dte,
                weekly_dte=weekly_dte,
                standard_dte=standard_dte,
                roll_in_dte=roll_in_dte,
                tally=tally,
                circuit=circuit,
            )
            if candidates is None:
                continue
            pending = await asyncio.to_thread(
                _plan_one_day,
                database_url,
                queue,
                engine,
                candidates,
                day,
                effective_end,
                datasets,
                max_dte,
                near_dte,
                weekly_dte,
                standard_dte,
                roll_in_dte,
                pipeline,
            )
            if pending > 0:
                pipeline.claim_wake.set()
    except Exception:
        pipeline.stop = True
        pipeline.plan_wake.set()
        pipeline.claim_wake.set()
        raise
    finally:
        pipeline.planner_done = True
        pipeline.claim_wake.set()


async def _wait_for_plan_room(pipeline: _Ahead) -> None:
    """Block while the plan buffer is full.

    Args:
        pipeline: Buffer shared with the claim loop.

    Returns:
        None once there is room for another session, or the claim loop has stopped.
    """
    while pipeline.active >= pipeline.plan_ahead and not pipeline.stop:
        pipeline.plan_wake.clear()
        if pipeline.active < pipeline.plan_ahead or pipeline.stop:
            return
        await pipeline.plan_wake.wait()


def _plan_one_day(
    database_url: str | None,
    queue: ProgressQueue | None,
    engine: Engine | None,
    candidates: Sequence[date],
    day: date,
    effective_end: date,
    datasets: Sequence[str],
    max_dte: int | None,
    near_dte: int,
    weekly_dte: int,
    standard_dte: int,
    roll_in_dte: int,
    pipeline: _Ahead,
) -> int:
    """Insert one session's jobs and return how many are pending.

    Args:
        database_url: Postgres URL, or ``None`` for an in-memory queue.
        queue: Progress queue.
        engine: Progress engine for this run.
        candidates: Expirations listed on ``day``.
        day: Session to plan.
        effective_end: Placeholder horizon.
        datasets: Datasets to load.
        max_dte: Optional calendar DTE cap.
        near_dte: VS3D near window.
        weekly_dte: VS3D weekly window.
        standard_dte: VS3D standard window.
        roll_in_dte: VS3D roll-in window.
        pipeline: Buffer updated under its lock before the rows can be claimed.

    Returns:
        Pending jobs for ``day`` after the plan. Zero when the session was
        already finished. A positive count is already recorded on ``pipeline``.
    """
    with pipeline.lock:
        with _open_queue(database_url, queue, engine) as store:
            run_plan(
                candidates,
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
            pending = len(store.pending_jobs(start=day, end=day, datasets=datasets))
        if pending <= 0:
            return 0
        pipeline.remaining[day] = pending
        pipeline.active += 1
        pipeline.generation += 1
        return pending


async def _execute_pool(
    client: ThetaDataClient,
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
    tally: _ParentRequests,
    circuit: FailureCircuit,
    engine: Engine | None,
    plan_ahead: int = DEFAULT_PLAN_AHEAD,
    job_timeout: float = DEFAULT_JOB_TIMEOUT,
    concurrency: int | None = None,
    concurrency_ceiling: int | None = None,
    concurrency_window: int = DEFAULT_CONCURRENCY_WINDOW,
    concurrency_latency_ratio: float = DEFAULT_CONCURRENCY_LATENCY_RATIO,
    concurrency_cooldown: float = DEFAULT_CONCURRENCY_COOLDOWN,
) -> list[JobOutcome]:
    """Claim jobs into the worker pool while later sessions are planned.

    Each worker runs one job. When it finishes, the parent marks that job and
    claims another onto the worker that just became free. HTTP slots are the
    shared gate, which is smaller than the worker count, so a slot returns to
    the pool while another worker parses or writes.

    Args:
        client: Open parent client. Lists contracts and strikes. Workers do history.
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
            This is not the HTTP cap.
        order: ``newest`` or ``oldest``.
        tally: Parent list-call counter.
        circuit: Run-wide failure streak.
        engine: Progress engine for this run.
        plan_ahead: Sessions kept planned ahead of the claim loop.
        job_timeout: Seconds before a claimed job is requeued.
        concurrency: Starting HTTP cap. ``None`` uses 4.
        concurrency_ceiling: Highest cap a probe may try. ``None`` uses 8 when
            the gate is created here, and the existing gate's ceiling otherwise.
        concurrency_window: Completions between gate decisions.
        concurrency_latency_ratio: Latency slack for keeping a probe.
        concurrency_cooldown: Seconds to wait after a backoff before the next probe.

    Returns:
        One outcome per claimed job.

    Raises:
        ThetaDataCircuitOpenError: The failure streak stopped the run.
    """
    pool_kwargs = theta_pool_kwargs(
        worker_count,
        concurrency=concurrency,
        ceiling=DEFAULT_CONCURRENCY_CEILING if concurrency_ceiling is None else concurrency_ceiling,
        window=concurrency_window,
        latency_ratio=concurrency_latency_ratio,
        cooldown_s=concurrency_cooldown,
        scheduler=IdleFirst(),
    )
    async with ThetaPool(**pool_kwargs) as pool:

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
            client,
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
            strike_range=strike_range,
            limit=worker_count,
            process=process,
            tally=tally,
            circuit=circuit,
            engine=engine,
            plan_ahead=plan_ahead,
            job_timeout=job_timeout,
            on_stop=pool.note_shutdown,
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
    tally: _ParentRequests,
    circuit: FailureCircuit,
    progress_engine: Engine | None,
    plan_ahead: int = DEFAULT_PLAN_AHEAD,
    job_timeout: float = DEFAULT_JOB_TIMEOUT,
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
        tally: Parent list-call counter.
        circuit: Run-wide failure streak.
        progress_engine: Progress engine for this run. Separate from the
            upsert engine opened below.
        plan_ahead: Sessions kept planned ahead of the claim loop.
        job_timeout: Seconds before a claimed job is requeued.

    Returns:
        One outcome per claimed job.

    Raises:
        LoadError: Postgres was requested and the URL is missing.
        ThetaDataCircuitOpenError: The failure streak stopped the run.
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
            client,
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
            strike_range=strike_range,
            limit=1,
            process=process,
            tally=tally,
            circuit=circuit,
            engine=progress_engine,
            plan_ahead=plan_ahead,
            job_timeout=job_timeout,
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
    failure_limit: int = CIRCUIT_FAILURE_LIMIT,
    exact_counts: bool = False,
    plan_ahead: int = DEFAULT_PLAN_AHEAD,
    job_timeout: float = DEFAULT_JOB_TIMEOUT,
    concurrency: int | None = None,
    concurrency_ceiling: int | None = None,
    concurrency_window: int = DEFAULT_CONCURRENCY_WINDOW,
    concurrency_latency_ratio: float = DEFAULT_CONCURRENCY_LATENCY_RATIO,
    concurrency_cooldown: float = DEFAULT_CONCURRENCY_COOLDOWN,
) -> LoadReport:
    """Plan a range and load the jobs that are not already finished.

    ``curator.thetadata`` INFO logs go to stderr for this call, matching the
    worker processes. stdout is not used for those lines.

    The default claims the newest unfinished session, and the shorter bar inside
    it, while the next sessions are planned ahead. ``oldest`` walks forward.
    Resume skips sessions that are already done or empty. Each session is
    planned on its own, so a multi-year range does not build the full job
    list before the first download. Expirations that were not listed on that
    session are not planned. A streak of HTTP 429 or terminal-unreachable
    failures stops the run.

    Args:
        start: First date. Dates before 2022-05-16 are clamped.
        end: Last date.
        api_base_url: Theta Terminal v3 base URL.
        database_url: Postgres URL. Required for the process pool. Not logged.
        datasets: Datasets to load. ``None`` loads every SPXW dataset.
        max_dte: Optional extra calendar DTE cap after VS3D selection.
        strike_range: Strikes on each side of ATM. ``None`` is the full chain.
            The default is 125. Open interest and EOD ignore it.
        worker_count: Worker processes. ``None`` uses 8.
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
        failure_limit: Consecutive HTTP 429 or terminal-unreachable failures
            that stop the run. The default is 10.
        exact_counts: When true, the report counts fact-table rows. The default
            sums ``theta.progress`` and does not scan those tables.
        plan_ahead: Sessions kept planned while earlier sessions download.
        job_timeout: Seconds before a claimed job is requeued once, then failed.
        concurrency: Starting HTTP cap. ``None`` uses 4. Values above 4 raise.
        concurrency_ceiling: Highest cap a probe may try. ``None`` uses 8 for a
            pooled run. The sustained cap stays at ``concurrency`` until a
            window proves headroom.
        concurrency_window: Completions between gate decisions.
        concurrency_latency_ratio: A probe is kept only when median latency stays
            within this factor of the previous window.
        concurrency_cooldown: Seconds to wait after a backoff before the next probe.

    Returns:
        Counts and byte sizes. A second call after every session in the range
        is done or empty reports zero requests and zero new rows.

    Raises:
        LoadError: The request cannot be run, or ``failure_limit`` is below 1.
        PlanRangeError: The dates, datasets, DTE cap, or VS3D windows are not usable.
        PlanFloorError: The range ends before 2022-05-16.
        ProgressError: ``order`` is not ``newest`` or ``oldest``.
        ThetaDataCircuitOpenError: The failure streak stopped the run. Claimed
            jobs are already marked. Unclaimed jobs stay pending.
    """
    configure_thetadata_logging()
    chosen = parse_claim_order(order)
    _validate(strike_range, batch_size, worker_count, use_pool, writer)
    if failure_limit < 1:
        raise LoadError("failure limit must be >= 1")
    if plan_ahead < 1:
        raise LoadError("plan ahead must be >= 1")
    if job_timeout <= 0:
        raise LoadError("job timeout must be > 0")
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
            failure_limit=failure_limit,
            plan_ahead=plan_ahead,
            job_timeout=job_timeout,
            concurrency=concurrency,
            concurrency_ceiling=concurrency_ceiling,
            concurrency_window=concurrency_window,
            concurrency_latency_ratio=concurrency_latency_ratio,
            concurrency_cooldown=concurrency_cooldown,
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
    failure_limit: int,
    plan_ahead: int,
    job_timeout: float,
    concurrency: int | None,
    concurrency_ceiling: int | None,
    concurrency_window: int,
    concurrency_latency_ratio: float,
    concurrency_cooldown: float,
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
        worker_count: Pool size. ``None`` uses 8.
        use_pool: Use worker processes when true.
        writer: Optional in-process sink.
        order: ``newest`` or ``oldest``. Already validated.
        failure_limit: Consecutive storm failures that stop the run.
        plan_ahead: Sessions kept planned ahead of the claim loop.
        job_timeout: Seconds before a claimed job is requeued.
        concurrency: Starting HTTP cap. ``None`` uses 4.
        concurrency_ceiling: Probe ceiling. ``None`` uses 8 for a pooled run.
        concurrency_window: Completions between gate decisions.
        concurrency_latency_ratio: Latency slack for keeping a probe.
        concurrency_cooldown: Seconds to wait after a backoff.

    Returns:
        Outcomes, and the parent list calls plus 1 when the expiration list
        was requested, otherwise 0.

    Raises:
        ThetaDataCircuitOpenError: Listing expirations failed with HTTP 429 or
            an unreachable terminal, or the job streak reached ``failure_limit``.
        LoadError: The pool was requested without a database URL.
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
        tally = _ParentRequests()
        circuit = FailureCircuit(failure_limit)
        if database_url is not None and DATASET_QUOTES in datasets:
            ensure_quote_partitions(database_url, effective_start, effective_end)
        if use_pool:
            request_slots(
                concurrency,
                ceiling=DEFAULT_CONCURRENCY_CEILING if concurrency_ceiling is None else concurrency_ceiling,
                window=concurrency_window,
                latency_ratio=concurrency_latency_ratio,
                cooldown_s=concurrency_cooldown,
            )
        async with ThetaDataClient(_client_settings(api_base_url)) as client:
            try:
                expirations = await load_spxw_expirations(client)
            except (ThetaDataRateLimitError, ThetaDataTerminalUnreachableError) as exc:
                reason = _listing_reason(exc)
                raise ThetaDataCircuitOpenError(
                    f"Stopped because listing SPXW expirations failed ({reason}). No sessions were planned."
                ) from exc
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
                    tally=tally,
                    circuit=circuit,
                    progress_engine=progress_engine,
                    plan_ahead=plan_ahead,
                    job_timeout=job_timeout,
                )
                return outcomes, 1 + tally.count
            workers = _worker_count(worker_count)
            if database_url is None:
                raise LoadError("database URL is required")
            outcomes = await _execute_pool(
                client,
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
                tally=tally,
                circuit=circuit,
                engine=progress_engine,
                plan_ahead=plan_ahead,
                job_timeout=job_timeout,
                concurrency=concurrency,
                concurrency_ceiling=concurrency_ceiling,
                concurrency_window=concurrency_window,
                concurrency_latency_ratio=concurrency_latency_ratio,
                concurrency_cooldown=concurrency_cooldown,
            )
            return outcomes, 1 + tally.count
