"""ThetaData worker pool.

Each worker process runs one asyncio event loop, using the same aiomultiprocess
pool helper as the Polygon pipeline. Child concurrency is 1. In-flight HTTP
requests share one spawn-context semaphore of at most 4, installed in every
worker through the pool initializer, along with the shared HTTP 429 cooldown.
The parent also holds a machine lock so a second backfill cannot start its own
semaphore.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from multiprocessing.sharedctypes import Synchronized
from multiprocessing.synchronize import Semaphore as MpSemaphore
from typing import TYPE_CHECKING, Any, Optional

from aiomultiprocess import Pool
from aiomultiprocess.scheduler import Scheduler
from aiomultiprocess.types import Queue, QueueID, TaskID

from curator.thetadata.client.errors import sanitize_text
from curator.thetadata.config import BackfillMode, Settings
from curator.thetadata.limits import (
    ACCOUNT_CONCURRENCY as ACCOUNT_CONCURRENCY,
)
from curator.thetadata.limits import (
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


def install_worker_limits(slots: MpSemaphore, cooldown: Synchronized[float]) -> None:
    """Install the parent's request semaphore and 429 cooldown in a worker.

    Args:
        slots: Semaphore created in the parent and passed through pool initargs.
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


def theta_pool_kwargs(
    worker_count: int | None = None,
    *,
    concurrency: int | None = None,
    scheduler: Scheduler | None = None,
) -> dict[str, Any]:
    """Build ``aiomultiprocess.Pool`` kwargs for ThetaData workers.

    Reuses curator's pool defaults, including one uvloop event loop per
    worker. Child concurrency is 1 so each process runs a single task on
    that loop. The shared semaphore is created here, in the parent's spawn
    context, and handed to each worker. Pass ``concurrency`` to lower the
    cap. The first call in the process fixes the semaphore size.

    Args:
        worker_count: Worker processes. ``None`` keeps curator's default.
        concurrency: Account-wide cap. ``None`` uses 4. Values above 4 raise.
        scheduler: Task scheduler. ``None`` keeps round-robin. The backfill
            pool passes ``IdleFirst`` so a finished worker receives the next job.

    Returns:
        Keyword arguments for ``aiomultiprocess.Pool``.
    """
    slots = request_slots(concurrency)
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
        pool_kwargs = theta_pool_kwargs(settings.worker_count, concurrency=settings.api_rate_limit)
        async with Pool(**pool_kwargs) as pool:
            return list(await pool.starmap(process_task, payloads))
