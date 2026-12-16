"""One plan job inside a worker process.

The parent holds the machine lock and passes the shared request semaphore
through the pool initializer. Each worker reuses one database engine and one
ThetaData client across jobs. The terminal response is read on the event loop
and Postgres writes run on a thread, so the account-wide request slot closes
when the response ends rather than when the last batch commits. A no-data
response is ``empty``. Any other failure is ``failed`` and the message is
scrubbed of URLs.
"""

from __future__ import annotations

import asyncio
import atexit
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from datetime import date

from sqlalchemy.engine import Engine

from curator.thetadata.client.failure import classify_failure, failure_endpoint, outcome_error
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.config import Settings
from curator.thetadata.exceptions import ThetaDataNoDataError, sanitize_text
from curator.thetadata.identity import calendar_dte
from curator.thetadata.jobs import SYMBOL_SPXW, PlanJob
from curator.thetadata.mapping import PendingFact
from curator.thetadata.progress import DONE, EMPTY, FAILED
from curator.thetadata.secrets import scrub_secrets
from curator.thetadata.stream_job import RequestMeter, stream_fact_batches
from curator.thetadata.upsert import open_engine, write_batch

logger = logging.getLogger(__name__)

# Batches kept ahead of Postgres. The reader blocks, and keeps the request
# slot, only when the terminal is still sending and the writer is this far behind.
_WRITE_AHEAD = 4
_KIND_BATCH = "batch"
_KIND_DONE = "done"
_KIND_ERROR = "error"

_engine: Engine | None = None
_engine_url: str | None = None
_engine_hooked = False
_client: ThetaDataClient | None = None
_client_url: str | None = None
_client_loop: asyncio.AbstractEventLoop | None = None

Persist = Callable[[PlanJob, Sequence[PendingFact]], int]


@dataclass(frozen=True)
class JobOutcome:
    """What one worker did with one job. Counts only.

    Args:
        dataset: Dataset name.
        trade_date: Session date.
        expiration: Expiration date.
        interval_s: Bar length copied from the job.
        status: ``done``, ``empty``, or ``failed``.
        row_count: Rows written. Empty and a failed job that wrote nothing are 0.
        requests: Logical terminal requests for this job.
        error: Scrubbed failure text, prefixed with the reason code. Not printed
            by the CLI except as a counted reason.
        reason: ``timeout``, ``http_<status>``, or an exception class name.
            ``None`` when the job did not fail.
    """

    dataset: str
    trade_date: date
    expiration: date
    interval_s: int | None
    status: str
    row_count: int
    requests: int
    error: str | None = None
    reason: str | None = None

    def as_job(self) -> PlanJob:
        """Rebuild the plan job this outcome belongs to.

        Returns:
            A job the progress table can mark.
        """
        return PlanJob(
            dataset=self.dataset,
            trade_date=self.trade_date,
            expiration=self.expiration,
            interval_s=self.interval_s,
            symbol=SYMBOL_SPXW,
            calendar_dte=calendar_dte(self.trade_date, self.expiration),
        )


def safe_error(exc: BaseException) -> str:
    """Return a one-line failure message without a URL or password.

    Args:
        exc: Exception caught while loading a job.

    Returns:
        Sanitized text.
    """
    return sanitize_text(scrub_secrets(f"{type(exc).__name__}: {exc}"))


def _outcome(
    job: PlanJob,
    status: str,
    row_count: int,
    requests: int,
    error: str | None,
    reason: str | None = None,
) -> JobOutcome:
    """Build an outcome from the job identity.

    Args:
        job: Job that was attempted.
        status: Progress status.
        row_count: Rows written.
        requests: Logical terminal requests.
        error: Scrubbed failure text, or ``None``.
        reason: Failure reason code, or ``None``.

    Returns:
        The outcome.
    """
    return JobOutcome(
        dataset=job.dataset,
        trade_date=job.trade_date,
        expiration=job.expiration,
        interval_s=job.interval_s,
        status=status,
        row_count=row_count,
        requests=requests,
        error=error,
        reason=reason,
    )


def _fail(job: PlanJob, row_count: int, requests: int, exc: BaseException) -> JobOutcome:
    """Log a failed job and return its outcome.

    The scrubbed reason is logged with the job identity and returned on the
    outcome so the queue can store it on ``theta.progress.error``.

    Args:
        job: Job that failed.
        row_count: Rows written before the failure.
        requests: Logical terminal requests.
        exc: Exception from the attempt.

    Returns:
        A failed outcome whose ``reason`` is ``timeout``, ``http_<status>``,
        or an exception class name.
    """
    reason, message = classify_failure(exc)
    endpoint = failure_endpoint(exc, job.dataset)
    logger.error(
        "ThetaData job failed root=%s date=%s dataset=%s expiration=%s endpoint=%s reason=%s message=%s",
        job.symbol,
        job.trade_date.isoformat(),
        job.dataset,
        job.expiration.isoformat(),
        endpoint,
        reason,
        message,
    )
    return _outcome(job, FAILED, row_count, requests, outcome_error(reason, message), reason)


@dataclass(frozen=True)
class _StreamItem:
    """One message from the terminal reader to the database writer.

    Args:
        kind: ``batch``, ``done``, or ``error``.
        batch: Rows to write. Set only for ``batch``.
        error: Reader failure. Set only for ``error``.
    """

    kind: str
    batch: list[PendingFact] | None = None
    error: BaseException | None = None


def _dispose_worker_engine() -> None:
    """Dispose the cached worker engine.

    Returns:
        None. The database URL is not logged. Safe to call more than once.
    """
    global _engine, _engine_url
    engine = _engine
    _engine = None
    _engine_url = None
    if engine is not None:
        engine.dispose()


def _hook_worker_engine() -> None:
    """Dispose the cached engine when this process exits normally.

    Returns:
        None.
    """
    global _engine_hooked
    if _engine_hooked:
        return
    atexit.register(_dispose_worker_engine)
    _engine_hooked = True


def worker_engine(database_url: str) -> Engine:
    """Return this process's SQLAlchemy engine, opening it on first use.

    Args:
        database_url: Postgres URL. Not logged. A different URL replaces the
            cached engine.

    Returns:
        An engine with one pooled connection and one overflow connection.
        Later jobs in this process reuse it.

    Raises:
        LoadError: The URL is not a postgresql URL. The message has no URL.
    """
    global _engine, _engine_url
    if _engine is not None and _engine_url == database_url:
        return _engine
    _dispose_worker_engine()
    _engine = open_engine(database_url, pool_size=1, max_overflow=1)
    _engine_url = database_url
    _hook_worker_engine()
    return _engine


def reset_worker_cache() -> None:
    """Drop the cached engine and client in this process.

    Tests call this so one case cannot reuse another's engine. The client
    object is dropped without being closed; close it first with
    ``close_worker_client`` while its event loop is still running.

    Returns:
        None.
    """
    global _client, _client_url, _client_loop
    _dispose_worker_engine()
    _client = None
    _client_url = None
    _client_loop = None


def _worker_settings(api_base_url: str) -> Settings:
    """Build client settings that do not carry a database URL.

    Args:
        api_base_url: Theta Terminal v3 base URL.

    Returns:
        Settings for this worker's client.
    """
    return Settings(_env_file=None, api_base_url=api_base_url, database_url=None)


async def close_worker_client() -> None:
    """Close the cached ThetaData client, if this loop owns it.

    Returns:
        None. A client opened on a different loop is dropped so a closed loop
        is not asked to close it.
    """
    global _client, _client_url, _client_loop
    client = _client
    loop = _client_loop
    _client = None
    _client_url = None
    _client_loop = None
    if client is None:
        return
    if loop is asyncio.get_running_loop():
        await client.close()


async def worker_client(api_base_url: str) -> ThetaDataClient:
    """Return this process's ThetaData client, opening it on first use.

    Args:
        api_base_url: Theta Terminal v3 base URL. A different URL or a new
            event loop replaces the cached client.

    Returns:
        A started client. Later jobs on this loop reuse the HTTP session.
    """
    global _client, _client_url, _client_loop
    loop = asyncio.get_running_loop()
    if _client is not None and _client_loop is loop and _client_url == api_base_url:
        return _client
    if _client is not None and _client_loop is loop:
        await _client.close()
    _client = None
    _client_url = None
    _client_loop = None
    client = ThetaDataClient(_worker_settings(api_base_url))
    await client.start()
    _client = client
    _client_url = api_base_url
    _client_loop = loop
    return client


async def _read_batches(
    queue: asyncio.Queue[_StreamItem],
    batches: AsyncIterator[list[PendingFact]],
) -> None:
    """Copy fact batches onto ``queue`` until the terminal response closes.

    The reader is its own task so a Postgres write on a thread cannot freeze
    the event loop inside the request slot. The slot and the response close
    when ``batches`` finishes, while the writer may still be draining the queue.

    Args:
        queue: Bounded queue. A full queue pauses the reader, which holds the
            request slot only until the response ends.
        batches: Fact batches from ``stream_fact_batches``.

    Returns:
        None. A failure is delivered on the queue. Cancellation closes
        ``batches`` and releases the request slot.
    """
    try:
        async for batch in batches:
            await queue.put(_StreamItem(kind=_KIND_BATCH, batch=batch))
    except Exception as exc:
        await queue.put(_StreamItem(kind=_KIND_ERROR, error=exc))
        return
    await queue.put(_StreamItem(kind=_KIND_DONE))


async def _write_batches(
    queue: asyncio.Queue[_StreamItem],
    job: PlanJob,
    persist: Persist,
) -> tuple[int, BaseException | None]:
    """Write queued batches without holding the terminal response.

    Args:
        queue: Batches, then one ``done`` or ``error`` item.
        job: Job the batches belong to.
        persist: Writes one batch and returns how many rows it stored. Called
            on a worker thread so the reader can keep draining the socket.

    Returns:
        Rows written, and the reader failure if there was one. ``done`` with
        no rows is ``(0, None)``.
    """
    total = 0
    while True:
        item = await queue.get()
        if item.kind == _KIND_DONE:
            return total, None
        if item.kind == _KIND_ERROR:
            return total, item.error if item.error is not None else RuntimeError("ThetaData stream failed")
        batch = item.batch
        if batch is None:
            return total, RuntimeError("ThetaData stream ended without a batch")
        try:
            total += await asyncio.to_thread(persist, job, batch)
        except Exception as exc:
            return total, exc


async def _stop_reader(reader: asyncio.Task[None]) -> None:
    """Finish or cancel the HTTP reader so its request slot is released.

    Args:
        reader: Task that owns the streamed response.

    Returns:
        None. A reader failure is already on the queue, or the task was cancelled.
    """
    if not reader.done():
        reader.cancel()
    try:
        await reader
    except asyncio.CancelledError, Exception:
        return


async def load_one(
    client: ThetaDataClient,
    job: PlanJob,
    strike_range: int | None,
    batch_size: int,
    persist: Persist,
) -> JobOutcome:
    """Download one job and persist its batches.

    The download keeps running while ``persist`` writes. The account-wide
    request slot is held by the reader and released when the terminal
    response ends, including when later batches are still being written.

    Args:
        client: Open client. History calls use the shared request slot.
        job: Claimed plan job.
        strike_range: Strikes on each side of ATM, or ``None`` for the full chain.
        batch_size: Insert batch size.
        persist: Writes one batch and returns how many rows it stored.

    Returns:
        Done, empty, or failed. Empty covers a terminal with no rows and a
        window that kept none.
    """
    meter = RequestMeter()
    queue: asyncio.Queue[_StreamItem] = asyncio.Queue(maxsize=_WRITE_AHEAD)
    reader = asyncio.create_task(
        _read_batches(queue, stream_fact_batches(client, job, strike_range, batch_size, meter))
    )
    total = 0
    error: BaseException | None = None
    try:
        total, error = await _write_batches(queue, job, persist)
    finally:
        await _stop_reader(reader)
    if isinstance(error, ThetaDataNoDataError):
        return _outcome(job, EMPTY, 0, meter.count, None)
    if error is not None:
        return _fail(job, total, meter.count, error)
    status = EMPTY if total == 0 else DONE
    return _outcome(job, status, total, meter.count, None)


async def load_plan_job(
    job: PlanJob,
    api_base_url: str,
    database_url: str,
    strike_range: int | None,
    batch_size: int,
) -> JobOutcome:
    """Download and upsert one job in a worker process.

    The engine and the HTTP client stay open for later jobs in this process.
    They are not disposed when this job returns.

    Args:
        job: Claimed plan job. Pickled in by the pool.
        api_base_url: Theta Terminal v3 base URL.
        database_url: Postgres URL for this worker's own engine. Not logged.
        strike_range: Strikes on each side of ATM, or ``None`` for the full chain.
        batch_size: Insert batch size.

    Returns:
        The job outcome. The parent marks progress from it.
    """
    try:
        engine = worker_engine(database_url)
    except Exception as exc:
        return _fail(job, 0, 0, exc)

    def persist(one_job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Upsert one batch on this worker's engine.

        Args:
            one_job: Job the batch belongs to.
            facts: Rows to store.

        Returns:
            Rows written.
        """
        return write_batch(engine, one_job, facts)

    try:
        client = await worker_client(api_base_url)
    except Exception as exc:
        return _fail(job, 0, 0, exc)
    return await load_one(client, job, strike_range, batch_size, persist)
