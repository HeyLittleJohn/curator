"""ThetaData worker pool.

Each worker process runs one asyncio event loop, using the same aiomultiprocess
pool helper as the Polygon pipeline. Child concurrency is 1. In-flight HTTP
requests share one spawn-context gate. It starts at the account cap of 4 and
is installed in every worker through the pool initializer, along with the
shared HTTP 429 cooldown. More workers than slots keep parsing and writing
while the gate is full. The parent also holds a machine lock so a second
backfill cannot start its own gate.
"""

from __future__ import annotations

import asyncio
import logging
import queue
import traceback
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import date
from multiprocessing.sharedctypes import Synchronized
from typing import TYPE_CHECKING, Any, Optional

from aiomultiprocess import Pool
from aiomultiprocess.pool import PoolWorker
from aiomultiprocess.scheduler import Scheduler
from aiomultiprocess.types import Queue, QueueID, TaskID, TracebackStr

from curator.thetadata.client.errors import sanitize_text
from curator.thetadata.config import BackfillMode, Settings
from curator.thetadata.limits import (
    ACCOUNT_CONCURRENCY as ACCOUNT_CONCURRENCY,
)
from curator.thetadata.limits import (
    AdaptiveGate,
    backfill_lock,
    install_rate_limit_cooldown,
    install_request_slots,
    rate_limit_cooldown,
    request_slots,
)
from curator.utils import pool_kwarg_config

if TYPE_CHECKING:
    from curator.thetadata.downloaders import BackfillResult

logger = logging.getLogger(__name__)

# aiomultiprocess sleeps 5ms between queue checks and 50ms while a task runs.
# A shorter poll picks up the next job without a busy loop.
POLL_S = 0.0005

_PRO_ONLY_DATA_TYPES = frozenset({"trade_greeks", "greeks_all", "second_order", "third_order"})


@dataclass
class WorkerTask:
    """One backfill unit handed to a worker process."""

    task_id: str
    asset_type: str
    data_type: str
    symbol: str
    start_date: date
    end_date: date
    mode: BackfillMode
    extra: dict[str, Any]


@dataclass
class WorkerResult:
    """Outcome of a single worker task."""

    task_id: str
    result: Optional[BackfillResult]
    error: Optional[str]


def install_worker_limits(slots: AdaptiveGate, cooldown: Synchronized[float]) -> None:
    """Install the parent's request gate and 429 cooldown in a worker.

    Args:
        slots: Gate created in the parent and passed through pool initargs.
        cooldown: Shared 429 deadline created in the parent.
    """
    install_request_slots(slots)
    install_rate_limit_cooldown(cooldown)


class IdleFirst(Scheduler):
    """Send the next task to the worker queue with the fewest tasks in flight.

    Round-robin keeps handing work to queues in order. After a fast job
    finishes, the next submission can land on a worker that is still busy
    while the worker that just finished sits idle. This scheduler remembers
    which queue accepted each task and prefers a queue whose count has
    returned to zero.
    """

    def __init__(self) -> None:
        """Start with no queues."""
        super().__init__()
        self._inflight: dict[QueueID, int] = {}
        self._task_queue: dict[TaskID, QueueID] = {}

    def register_queue(self, tx: Queue) -> QueueID:
        """Record one transmit queue.

        Args:
            tx: Queue the pool will send tasks on. The scheduler does not write it.

        Returns:
            The new queue id.
        """
        del tx
        qid = QueueID(len(self._inflight))
        self._inflight[qid] = 0
        return qid

    def register_process(self, qid: QueueID) -> None:
        """Ignore a process registration.

        Args:
            qid: Queue the process reads. Counts live on the queue, so a
                second process on the same queue does not reset them.

        Returns:
            None.
        """
        del qid

    def schedule_task(
        self,
        task_id: TaskID,
        func: object,
        args: object,
        kwargs: object,
    ) -> QueueID:
        """Assign ``task_id`` to the least-loaded queue.

        Args:
            task_id: Pool task id. Stored so completion frees the same queue.
            func: Coroutine the pool will run. Unused.
            args: Positional arguments. Unused.
            kwargs: Keyword arguments. Unused.

        Returns:
            The queue that should receive the task.

        Raises:
            RuntimeError: No queue has been registered.
        """
        del func, args, kwargs
        if not self._inflight:
            raise RuntimeError("ThetaData pool scheduler has no worker queues")
        qid = min(self._inflight, key=self._inflight.__getitem__)
        self._inflight[qid] += 1
        self._task_queue[task_id] = qid
        return qid

    def complete_task(self, task_id: TaskID) -> None:
        """Mark one task finished so its queue can take another.

        Args:
            task_id: Task the pool has collected a result for.

        Returns:
            None. An unknown id is ignored so a recycled worker cannot
            drive a queue count negative.
        """
        qid = self._task_queue.pop(task_id, None)
        if qid is None:
            return
        self._inflight[qid] = max(0, self._inflight.get(qid, 0) - 1)


class ThetaPoolWorker(PoolWorker):
    """Pool worker that polls its queue faster than the library default.

    The library sleeps 5ms when idle and waits up to 50ms while a task is
    running. With one task per process the 50ms wait does not delay the next
    task, but the idle sleep does. This worker uses a 0.5ms idle sleep and
    waits without a timeout when it is already at its concurrency limit.
    """

    async def run(self) -> None:
        """Pick up work, run it, and return the result.

        Returns:
            None. The process exits when the parent sends ``None``.

        Raises:
            Exception: A client-session worker delegates to the library loop.
        """
        if self.init_client_session:
            await super().run()
            return
        pending: dict[asyncio.Future[Any], TaskID] = {}
        completed = 0
        running = True
        while running or pending:
            if self.ttl and completed >= self.ttl:
                running = False
            while running and len(pending) < self.concurrency:
                try:
                    task = self.tx.get_nowait()
                except queue.Empty:
                    break
                if task is None:
                    running = False
                    break
                tid, func, args, kwargs = task
                future = asyncio.ensure_future(func(*args, **kwargs))
                pending[future] = tid
            if not pending:
                await asyncio.sleep(POLL_S)
                continue
            if len(pending) >= self.concurrency:
                done, _waiting = await asyncio.wait(pending.keys(), return_when=asyncio.FIRST_COMPLETED)
            else:
                done, _waiting = await asyncio.wait(
                    pending.keys(),
                    timeout=POLL_S,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            for future in done:
                tid = pending.pop(future)
                result: Any = None
                tb: TracebackStr | None = None
                try:
                    result = future.result()
                except BaseException as exc:
                    if self.exception_handler is not None:
                        self.exception_handler(exc)
                    tb = traceback.format_exc()
                self.rx.put_nowait((tid, result, tb))
                completed += 1


class ThetaPool(Pool):
    """Worker pool that can abandon a stuck task without killing its replacement.

    Cancelling ``apply`` terminates the process that still owns that task and
    starts a new one on the same queue. A process the pool loop has already
    replaced is left alone.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Start the pool and the map of task owners.

        Args:
            args: Positional arguments for ``aiomultiprocess.Pool``.
            kwargs: Keyword arguments for ``aiomultiprocess.Pool``.
        """
        self._owners: dict[TaskID, Any] = {}
        super().__init__(*args, **kwargs)

    def create_worker(self, qid: QueueID) -> Any:
        """Start one worker on ``qid``.

        Args:
            qid: Queue the worker reads.

        Returns:
            The started process.
        """
        tx, rx = self.queues[qid]
        process = ThetaPoolWorker(
            tx,
            rx,
            self.maxtasksperchild,
            self.childconcurrency,
            initializer=self.initializer,
            initargs=self.initargs,
            loop_initializer=self.loop_initializer,
            exception_handler=self.exception_handler,
            init_client_session=self.init_client_session,
            session_base_url=self.session_base_url,
        )
        process.start()
        return process

    async def loop(self) -> None:
        """Replace dead workers and collect results.

        Returns:
            None. The loop ends when the pool is closed and every process is gone.
        """
        while self.processes or self.running:
            for process in list(self.processes):
                if not process.is_alive():
                    dead_qid = self.processes.pop(process)
                    if self.running:
                        self.processes[self.create_worker(dead_qid)] = dead_qid
            for _qid, (_tx, rx) in self.queues.items():
                while True:
                    try:
                        task_id, value, tb = rx.get_nowait()
                    except queue.Empty:
                        break
                    self.finish_work(task_id, value, tb)
            await asyncio.sleep(POLL_S)

    async def results(self, tids: Sequence[TaskID]) -> Sequence[Any]:
        """Wait until each task has a result.

        Args:
            tids: Task ids from ``queue_work``, in the order to return.

        Returns:
            One result per id.

        Raises:
            ProxyException: The worker raised. The traceback is the worker's.
        """
        from aiomultiprocess.types import ProxyException

        pending = set(tids)
        ready: dict[TaskID, Any] = {}
        while pending:
            for tid in pending.copy():
                if tid in self._results:
                    result, tb = self._results.pop(tid)
                    if tb is not None:
                        raise ProxyException(tb)
                    ready[tid] = result
                    pending.remove(tid)
            if pending:
                await asyncio.sleep(POLL_S)
        return [ready[tid] for tid in tids]

    def queue_work(
        self,
        func: Callable[..., Awaitable[Any]],
        args: Sequence[Any],
        kwargs: dict[str, Any],
    ) -> TaskID:
        """Queue one coroutine and remember which process should run it.

        Args:
            func: Coroutine function.
            args: Positional arguments.
            kwargs: Keyword arguments.

        Returns:
            The new task id.
        """
        self.last_id += 1
        task_id = TaskID(self.last_id)
        qid = self.scheduler.schedule_task(task_id, func, args, kwargs)
        tx, _rx = self.queues[qid]
        tx.put_nowait((task_id, func, args, kwargs))
        self._owners[task_id] = self._process_for(qid)
        return task_id

    async def apply(
        self,
        func: Callable[..., Awaitable[Any]],
        args: Sequence[Any] | None = None,
        kwds: dict[str, Any] | None = None,
    ) -> Any:
        """Run one coroutine and drop its worker if this wait is cancelled.

        Args:
            func: Coroutine function.
            args: Positional arguments.
            kwds: Keyword arguments.

        Returns:
            The worker's return value.

        Raises:
            RuntimeError: The pool is closed.
            asyncio.CancelledError: The caller cancelled the wait. The worker
                that still owns the task is terminated.
        """
        if not self.running:
            raise RuntimeError("pool is closed")
        tid = self.queue_work(func, args or (), kwds or {})
        try:
            finished = await self.results([tid])
        except asyncio.CancelledError:
            self.abandon(tid)
            raise
        return finished[0]

    def abandon(self, task_id: TaskID) -> None:
        """Stop the worker that still owns ``task_id`` and replace it.

        Args:
            task_id: Task whose wait was cancelled.

        Returns:
            None. A process the pool has already replaced is not killed again.
        """
        process = self._owners.pop(task_id, None)
        self.scheduler.complete_task(task_id)
        if process is None or process not in self.processes:
            return
        qid = self.processes.pop(process)
        self._drop_queued(qid, task_id)
        process.terminate()
        self.processes[self.create_worker(qid)] = qid
        self.scheduler.register_process(qid)

    def _process_for(self, qid: QueueID) -> Any:
        """Return the process currently reading ``qid``.

        Args:
            qid: Worker queue.

        Returns:
            The process, or ``None`` when the queue has no process.
        """
        for process, queued in self.processes.items():
            if queued == qid:
                return process
        return None

    def _drop_queued(self, qid: QueueID, task_id: TaskID) -> None:
        """Remove one not-yet-started task from a worker queue.

        Args:
            qid: Queue that may still hold the task.
            task_id: Task to drop. Other items are put back.

        Returns:
            None.
        """
        tx, _rx = self.queues[qid]
        kept: list[Any] = []
        while True:
            try:
                item = tx.get_nowait()
            except queue.Empty:
                break
            if item is None or item[0] != task_id:
                kept.append(item)
        for item in kept:
            tx.put_nowait(item)


def theta_pool_kwargs(
    worker_count: int | None = None,
    *,
    concurrency: int | None = None,
    ceiling: int | None = None,
    window: int | None = None,
    latency_ratio: float | None = None,
    cooldown_s: float | None = None,
    scheduler: Scheduler | None = None,
) -> dict[str, Any]:
    """Build ``ThetaPool`` kwargs for ThetaData workers.

    Reuses curator's pool defaults, including one uvloop event loop per
    worker. Child concurrency is 1 so each process runs a single task on
    that loop. The shared gate is created here, in the parent's spawn
    context, and handed to each worker. Pass ``concurrency`` to lower the
    starting cap. The first call in the process fixes the gate, including
    its probe ceiling. A missing ceiling keeps the ceiling equal to that cap.

    Args:
        worker_count: Worker processes. ``None`` keeps curator's default.
        concurrency: Starting account-wide cap. ``None`` uses 4. Values above 4 raise.
        ceiling: Highest cap a measured probe may try. ``None`` uses the starting cap.
        window: Completions between gate decisions. ``None`` uses the default.
        latency_ratio: Latency slack for a probe. ``None`` uses the default.
        cooldown_s: Seconds to wait after a backoff. ``None`` uses the default.
        scheduler: Task scheduler. ``None`` keeps round-robin. The backfill
            pool passes ``IdleFirst`` so a finished worker receives the next job.

    Returns:
        Keyword arguments for ``ThetaPool``.
    """
    gate_kwargs: dict[str, Any] = {}
    if ceiling is not None:
        gate_kwargs["ceiling"] = ceiling
    if window is not None:
        gate_kwargs["window"] = window
    if latency_ratio is not None:
        gate_kwargs["latency_ratio"] = latency_ratio
    if cooldown_s is not None:
        gate_kwargs["cooldown_s"] = cooldown_s
    slots = request_slots(concurrency, **gate_kwargs)
    cooldown = rate_limit_cooldown()
    overrides: dict[str, Any] = {
        "childconcurrency": 1,
        "initializer": install_worker_limits,
        "initargs": (slots, cooldown),
    }
    if worker_count is not None and worker_count > 0:
        overrides["processes"] = worker_count
        overrides["queuecount"] = worker_count
    if scheduler is not None:
        overrides["scheduler"] = scheduler
    return pool_kwarg_config(overrides)


async def process_task(task: WorkerTask, settings: Settings) -> WorkerResult:
    """Download and upsert one symbol/data-type range inside a worker.

    Args:
        task: Work item for this call.
        settings: Application settings, pickled in from the parent.

    Returns:
        The inserted-row stats, or an error string when the task fails.
    """
    if task.data_type in _PRO_ONLY_DATA_TYPES:
        return WorkerResult(
            task_id=task.task_id,
            result=None,
            error=(
                "Options Standard does not include trade_greeks, greeks/all, or second- and third-order greeks. "
                "Use first-order greeks."
            ),
        )

    from curator.thetadata.client import ThetaDataClient
    from curator.thetadata.db import DatabaseManager
    from curator.thetadata.downloaders import (
        EquityEODDownloader,
        EquityOHLCDownloader,
        EquityQuoteDownloader,
        EquityTradeDownloader,
        IndexEODDownloader,
        IndexOHLCDownloader,
        IndexPriceDownloader,
        OptionGreeksDownloader,
        OptionOHLCDownloader,
        OptionOpenInterestDownloader,
    )

    downloader_map = {
        ("equity", "ohlc"): EquityOHLCDownloader,
        ("equity", "trade"): EquityTradeDownloader,
        ("equity", "quote"): EquityQuoteDownloader,
        ("equity", "eod"): EquityEODDownloader,
        ("option", "ohlc"): OptionOHLCDownloader,
        ("option", "greeks"): OptionGreeksDownloader,
        ("option", "open_interest"): OptionOpenInterestDownloader,
        ("index", "ohlc"): IndexOHLCDownloader,
        ("index", "price"): IndexPriceDownloader,
        ("index", "eod"): IndexEODDownloader,
    }
    downloader_class = downloader_map.get((task.asset_type, task.data_type))
    if downloader_class is None:
        return WorkerResult(
            task_id=task.task_id,
            result=None,
            error=f"Unknown asset/data type: {task.asset_type}/{task.data_type}",
        )

    try:
        db_manager = DatabaseManager(settings)
        await db_manager.initialize()
        async with ThetaDataClient(settings) as client:
            downloader = downloader_class(client, settings)
            async with db_manager.session() as session:
                result = await downloader.backfill(
                    symbol=task.symbol,
                    start_date=task.start_date,
                    end_date=task.end_date,
                    request_type=task.data_type,
                    session=session,
                    mode=task.mode,
                    **task.extra,
                )
        await db_manager.close()
        return WorkerResult(task_id=task.task_id, result=result, error=None)
    except Exception as exc:
        message = sanitize_text(f"{type(exc).__name__}: {exc}")
        logger.error("Error processing task %s: %s", task.task_id, message)
        return WorkerResult(task_id=task.task_id, result=None, error=message)


async def run_tasks(tasks: list[WorkerTask], settings: Settings) -> list[WorkerResult]:
    """Run backfill tasks on the shared aiomultiprocess pool.

    Args:
        tasks: Work items. Each runs on one worker event loop.
        settings: Application settings passed into every task.

    Returns:
        One result per task, in input order. Empty when ``tasks`` is empty.
    """
    if not tasks:
        return []
    payloads = [(task, settings) for task in tasks]
    async with backfill_lock(settings.lock_path):
        pool_kwargs = theta_pool_kwargs(
            settings.worker_count,
            concurrency=settings.api_rate_limit,
            ceiling=settings.api_concurrency_max,
            window=settings.api_concurrency_window,
            latency_ratio=settings.api_concurrency_latency_ratio,
            cooldown_s=settings.api_concurrency_cooldown,
        )
        async with ThetaPool(**pool_kwargs) as pool:
            return list(await pool.starmap(process_task, payloads))
