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
from curator.thetadata.exceptions import configure_thetadata_logging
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

# Dead workers are noticed on this cadence. Queue data wakes the loop immediately.
ALIVE_POLL_S = 0.5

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

    Spawned workers start with a fresh logging configuration. This turns on
    the same stderr ``curator.thetadata`` INFO logs the parent uses. It does
    not create a log directory or open a file.

    Args:
        slots: Gate created in the parent and passed through pool initargs.
        cooldown: Shared 429 deadline created in the parent.

    Returns:
        None.
    """
    configure_thetadata_logging()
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


def _queue_reader_fd(handle: Any) -> int | None:
    """Return the read-pipe descriptor for a multiprocessing queue.

    Args:
        handle: Queue created by the pool. A queue without a pipe returns none.

    Returns:
        A file descriptor the event loop can watch, or ``None``.
    """
    reader = getattr(handle, "_reader", None)
    fileno = getattr(reader, "fileno", None)
    if not callable(fileno):
        return None
    try:
        return int(fileno())
    except OSError, ValueError:
        return None


def _queue_ready(handle: Any) -> bool:
    """Return whether a queue has an item without taking it.

    Args:
        handle: Queue to inspect.

    Returns:
        True when a non-blocking read would succeed.
    """
    poll = getattr(handle, "_poll", None)
    if not callable(poll):
        return False
    return bool(poll(0))


class ThetaPoolWorker(PoolWorker):
    """Pool worker woken by its queue pipe instead of a timed sleep.

    The library sleeps 5ms when idle and waits up to 50ms while a task is
    running. This worker waits on the queue's read pipe, and on the running
    task when one is in flight.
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
        wake = asyncio.Event()
        loop = asyncio.get_running_loop()
        fd = _queue_reader_fd(self.tx)
        if fd is not None:
            loop.add_reader(fd, wake.set)
        try:
            await self._run_tasks(wake)
        finally:
            if fd is not None:
                loop.remove_reader(fd)

    async def _run_tasks(self, wake: asyncio.Event) -> None:
        """Run queued coroutines until the parent sends stop.

        Args:
            wake: Set when the transmit queue's pipe is readable.

        Returns:
            None.
        """
        pending: dict[asyncio.Future[Any], TaskID] = {}
        completed = 0
        running = True
        while running or pending:
            if self.ttl and completed >= self.ttl:
                running = False
            running = self._accept(pending, running)
            if not pending:
                if not running:
                    break
                wake.clear()
                if _queue_ready(self.tx):
                    continue
                await wake.wait()
                continue
            done = await self._wait_progress(pending, wake, running)
            completed += self._publish(pending, done)

    def _accept(self, pending: dict[asyncio.Future[Any], TaskID], running: bool) -> bool:
        """Start every task that is already on the transmit queue.

        Args:
            pending: Tasks this process is running, keyed by their future.
            running: False after the parent has asked the process to exit.

        Returns:
            False once a stop sentinel has been read. Otherwise ``running``.
        """
        while running and len(pending) < self.concurrency:
            try:
                task = self.tx.get_nowait()
            except queue.Empty:
                break
            if task is None:
                return False
            tid, func, args, kwargs = task
            future = asyncio.ensure_future(func(*args, **kwargs))
            pending[future] = tid
        return running

    async def _wait_progress(
        self,
        pending: dict[asyncio.Future[Any], TaskID],
        wake: asyncio.Event,
        running: bool,
    ) -> set[asyncio.Future[Any]]:
        """Wait until a task finishes or, when there is room, the queue wakes.

        Args:
            pending: Tasks this process is running.
            wake: Set when the transmit queue may have another task.
            running: False when no further tasks should be accepted.

        Returns:
            Futures that finished. Empty when the wake was the queue.
        """
        if not running or len(pending) >= self.concurrency:
            done, _waiting = await asyncio.wait(pending.keys(), return_when=asyncio.FIRST_COMPLETED)
            return set(done)
        waiter = asyncio.create_task(wake.wait())
        work = asyncio.create_task(asyncio.wait(pending.keys(), return_when=asyncio.FIRST_COMPLETED))
        finished, rest = await asyncio.wait({waiter, work}, return_when=asyncio.FIRST_COMPLETED)
        for task in rest:
            task.cancel()
        await asyncio.gather(*rest, return_exceptions=True)
        if work not in finished:
            return set()
        done, _waiting = work.result()
        return set(done)

    def _publish(self, pending: dict[asyncio.Future[Any], TaskID], done: set[asyncio.Future[Any]]) -> int:
        """Send finished task results to the parent.

        Args:
            pending: Tasks this process is running. Finished ones are removed.
            done: Futures that have a result.

        Returns:
            How many results were published.
        """
        count = 0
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
            count += 1
        return count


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
            kwargs: Keyword arguments for ``aiomultiprocess.Pool``. The
                initializer's first argument is the shared request gate when
                it is an ``AdaptiveGate``.
        """
        initargs = kwargs.get("initargs") or ()
        self._gate = initargs[0] if initargs and isinstance(initargs[0], AdaptiveGate) else None
        self._owners: dict[TaskID, Any] = {}
        self._waiters: dict[TaskID, asyncio.Future[None]] = {}
        self._closing = False
        super().__init__(*args, **kwargs)

    async def __aenter__(self) -> ThetaPool:
        """Enter the pool context as this subclass.

        Returns:
            This pool, so callers can use ``note_shutdown``.
        """
        return self

    def note_shutdown(self) -> None:
        """Stop replacing workers that are abandoned during shutdown.

        Returns:
            None. In-flight tasks are cancelled by the caller.
        """
        self._closing = True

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

        Result queues wake this loop through their read pipes. Process
        liveness is checked on ``ALIVE_POLL_S``.

        Returns:
            None. The loop ends when the pool is closed and every process is gone.
        """
        wake = asyncio.Event()
        loop = asyncio.get_running_loop()
        fds: list[int] = []
        for _qid, (_tx, rx) in self.queues.items():
            fd = _queue_reader_fd(rx)
            if fd is None:
                continue
            loop.add_reader(fd, wake.set)
            fds.append(fd)
        try:
            while self.processes or self.running:
                self._drain_results()
                self._reap_dead()
                if not (self.processes or self.running):
                    break
                wake.clear()
                self._drain_results()
                if wake.is_set():
                    continue
                sleep = asyncio.create_task(asyncio.sleep(ALIVE_POLL_S))
                poked = asyncio.create_task(wake.wait())
                _done, pending = await asyncio.wait({sleep, poked}, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        finally:
            for fd in fds:
                loop.remove_reader(fd)

    async def results(self, tids: Sequence[TaskID]) -> Sequence[Any]:
        """Wait until each task has a result.

        Args:
            tids: Task ids from ``queue_work``, in the order to return.

        Returns:
            One result per id.

        Raises:
            ProxyException: The worker raised, or its process exited first.
        """
        from aiomultiprocess.types import ProxyException

        loop = asyncio.get_running_loop()
        waiters: list[asyncio.Future[None]] = []
        for tid in tids:
            if tid in self._results:
                continue
            fut = loop.create_future()
            self._waiters[tid] = fut
            waiters.append(fut)
        if waiters:
            await asyncio.wait(waiters)
        ready: dict[TaskID, Any] = {}
        for tid in tids:
            if tid not in self._results:
                raise ProxyException("worker produced no result")
            result, tb = self._results.pop(tid)
            if tb is not None:
                raise ProxyException(tb)
            ready[tid] = result
        return [ready[tid] for tid in tids]

    def finish_work(self, task_id: TaskID, value: Any, tb: TracebackStr | None) -> None:
        """Mark one task finished and wake whoever is waiting on it.

        Args:
            task_id: Task the pool has collected a result for.
            value: Worker return value. Ignored when ``tb`` is set.
            tb: Worker traceback, or ``None`` on success.

        Returns:
            None.
        """
        self._owners.pop(task_id, None)
        waiter = self._waiters.pop(task_id, None)
        super().finish_work(task_id, value, tb)
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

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
        """Stop the worker that still owns ``task_id``.

        A replacement is started only while the pool is open. Shutdown sets
        ``note_shutdown`` first so a cancelled wait does not spawn a worker.

        Args:
            task_id: Task whose wait was cancelled.

        Returns:
            None. A process the pool has already replaced is not killed again.
            The process is reaped and any slot it still holds is released.
        """
        process = self._owners.get(task_id)
        if process is not None and process in self.processes:
            qid = self.processes.pop(process)
            self._drop_queued(qid, task_id)
            self._stop_process(process)
            if self.running and not self._closing:
                self.processes[self.create_worker(qid)] = qid
                self.scheduler.register_process(qid)
        self.finish_work(task_id, None, "worker abandoned")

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

    def _drain_results(self) -> None:
        """Move every queued worker result into ``finish_work``.

        Returns:
            None.
        """
        for _qid, (_tx, rx) in self.queues.items():
            while True:
                try:
                    task_id, value, tb = rx.get_nowait()
                except queue.Empty:
                    break
                self.finish_work(task_id, value, tb)

    def _reap_dead(self) -> None:
        """Join processes that have exited and fail the tasks they still own.

        Returns:
            None. A live pool replaces the process. Shutdown does not.
        """
        for process in list(self.processes):
            if process.is_alive():
                continue
            qid = self.processes.pop(process)
            self._stop_process(process)
            self._fail_owned(process)
            if self.running and not self._closing:
                self.processes[self.create_worker(qid)] = qid
                self.scheduler.register_process(qid)

    def _fail_owned(self, process: Any) -> None:
        """Fail tasks whose worker process has exited.

        Args:
            process: Process that is no longer alive.

        Returns:
            None.
        """
        owned = [task_id for task_id, owner in self._owners.items() if owner is process]
        for task_id in owned:
            self.finish_work(task_id, None, "worker process exited before finishing the job")

    def _stop_process(self, process: Any) -> None:
        """Reap one worker and release request slots it still holds.

        ``aiomultiprocess.Process.join`` is a coroutine, so this waits on the
        underlying OS process instead.

        Args:
            process: Worker to terminate if it is still alive, then join.

        Returns:
            None.
        """
        worker = getattr(process, "aio_process", process)
        if process.is_alive():
            process.terminate()
        join = getattr(worker, "join", None)
        if callable(join):
            join(timeout=5)
        if process.is_alive():
            kill = getattr(process, "kill", None)
            if callable(kill):
                kill()
            if callable(join):
                join(timeout=5)
        pid = getattr(process, "pid", None)
        if self._gate is not None and isinstance(pid, int):
            self._gate.release_pid(pid)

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
