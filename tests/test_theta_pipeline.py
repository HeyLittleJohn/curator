"""Slot release, continuous claiming, and engine reuse. Fakes only.

Nothing here opens Postgres, Theta Terminal, or a socket.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import threading
import time
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
from aiomultiprocess.types import TaskID
from sqlalchemy.engine import Engine

from curator.thetadata.backfill import _claim_loop, run_backfill
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.client.rows import ContractRow
from curator.thetadata.config import DEFAULT_BATCH_SIZE, Settings
from curator.thetadata.jobs import PlanJob
from curator.thetadata.limits import ACCOUNT_CONCURRENCY, account_request_slot, request_slots, reset_request_slots
from curator.thetadata.mapping import ContractKey, PendingFact
from curator.thetadata.progress import DONE, FAILED, ORDER_NEWEST, MemoryProgressStore
from curator.thetadata.report import empty_bytes as report_empty_bytes
from curator.thetadata.stream_job import RequestMeter
from curator.thetadata.upsert import contract_cache_for
from curator.thetadata.workers.load import (
    JobOutcome,
    close_worker_client,
    load_one,
    load_plan_job,
    reset_worker_cache,
)
from curator.thetadata.workers.pool import IdleFirst, theta_pool_kwargs

_BATCHES = 8
_DAY = date(2024, 1, 2)


@pytest.fixture(autouse=True)
def _fresh_process_state() -> Iterator[None]:
    """Drop request slots and cached worker resources around each test."""
    reset_request_slots()
    reset_worker_cache()
    yield
    reset_request_slots()
    reset_worker_cache()


def _slot_held() -> bool:
    """Return whether this process holds an account request slot.

    Returns:
        True when the shared semaphore is below its starting value.
    """
    slots = request_slots()
    read_value = getattr(slots, "get_value", None)
    if not callable(read_value):
        raise AssertionError("request semaphore cannot be observed")
    return int(read_value()) < ACCOUNT_CONCURRENCY


def _fact() -> PendingFact:
    """Return one synthetic fact the writer can count.

    Returns:
        A quote fact. The values are not inserted.
    """
    return PendingFact(
        contract=ContractKey(symbol="SPXW", expiration=date(2024, 1, 19), strike=Decimal("5000"), right="call"),
        values={},
    )


def _plan(expiration: date, dataset: str = "quotes") -> PlanJob:
    """Build one SPXW job.

    Args:
        expiration: Expiration date. Distinct expirations make distinct progress keys.
        dataset: Dataset name.

    Returns:
        A job for 2024-01-02.
    """
    interval = None if dataset in {"open_interest", "eod"} else 60
    return PlanJob(
        dataset=dataset,
        trade_date=_DAY,
        expiration=expiration,
        interval_s=interval,
        symbol="SPXW",
        calendar_dte=(expiration - _DAY).days,
    )


def _done(job: PlanJob) -> JobOutcome:
    """Return a successful outcome for ``job``.

    Args:
        job: Job that finished.

    Returns:
        A done outcome with one row.
    """
    return JobOutcome(
        dataset=job.dataset,
        trade_date=job.trade_date,
        expiration=job.expiration,
        interval_s=job.interval_s,
        status=DONE,
        row_count=1,
        requests=1,
    )


def test_writes_do_not_keep_the_request_slot_open(monkeypatch: pytest.MonkeyPatch) -> None:
    """The slot stays held while the body is still arriving and is free before the last write."""
    fact = _fact()
    write_started = threading.Event()
    read_during_write = threading.Event()
    released = threading.Event()
    held_while_reading: list[bool] = []
    held_on_last_write: list[bool] = []
    written = {"n": 0}

    async def _stream(
        client: ThetaDataClient,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        meter: RequestMeter,
    ) -> AsyncIterator[list[PendingFact]]:
        """Yield batches while holding one request slot.

        Args:
            client: Unused. The real client is not called.
            job: Unused job.
            strike_range: Unused window.
            batch_size: Unused size.
            meter: Counted once for the fake history call.

        Yields:
            One fact, ``_BATCHES`` times.
        """
        del client, job, strike_range, batch_size
        meter.count += 1
        async with account_request_slot():
            yield [fact]
            await asyncio.sleep(0)
            while not write_started.is_set():
                await asyncio.sleep(0)
            read_during_write.set()
            for _index in range(_BATCHES - 1):
                yield [fact]
                await asyncio.sleep(0)
        released.set()

    def persist(job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Record whether the slot is held on the first and last batches.

        Args:
            job: Unused job.
            facts: The batch just read.

        Returns:
            The number of facts.
        """
        del job
        written["n"] += 1
        if written["n"] == 1:
            write_started.set()
            if not read_during_write.wait(timeout=2):
                raise AssertionError("reader did not run during the first write")
            held_while_reading.append(_slot_held())
        if written["n"] == _BATCHES:
            if not released.wait(timeout=2):
                raise AssertionError("reader did not release the slot")
            held_on_last_write.append(_slot_held())
        return len(facts)

    async def _run() -> JobOutcome:
        """Load the fake stream.

        Returns:
            The job outcome.
        """
        monkeypatch.setattr("curator.thetadata.workers.load.stream_fact_batches", _stream)
        return await load_one(cast(ThetaDataClient, object()), _plan(date(2024, 1, 19)), None, 1, persist)

    outcome = asyncio.run(_run())
    assert outcome.status == DONE
    assert outcome.row_count == _BATCHES
    assert held_while_reading == [True]
    assert held_on_last_write == [False]
    assert not _slot_held()


def test_a_failed_write_releases_the_request_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """A Postgres error cancels the reader and returns the slot."""
    fact = _fact()

    async def _stream(
        client: ThetaDataClient,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        meter: RequestMeter,
    ) -> AsyncIterator[list[PendingFact]]:
        """Hold the slot across two batches.

        Args:
            client: Unused.
            job: Unused.
            strike_range: Unused.
            batch_size: Unused.
            meter: Request counter.

        Yields:
            One fact, then another. The second may be cancelled.
        """
        del client, job, strike_range, batch_size
        meter.count += 1
        async with account_request_slot():
            yield [fact]
            await asyncio.Event().wait()
            yield [fact]

    def persist(job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Fail the first write.

        Args:
            job: Unused.
            facts: Unused.

        Returns:
            Never.

        Raises:
            RuntimeError: Always.
        """
        del job, facts
        raise RuntimeError("postgres down")

    async def _run() -> JobOutcome:
        """Load until the writer fails.

        Returns:
            The failed outcome.
        """
        monkeypatch.setattr("curator.thetadata.workers.load.stream_fact_batches", _stream)
        return await load_one(cast(ThetaDataClient, object()), _plan(date(2024, 1, 19)), None, 1, persist)

    outcome = asyncio.run(_run())
    assert outcome.status == FAILED
    assert outcome.row_count == 0
    assert outcome.reason == "RuntimeError"
    assert not _slot_held()


def test_cancelling_a_job_releases_the_request_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cancelling the load closes the reader and frees the slot."""
    fact = _fact()
    started = asyncio.Event()

    async def _stream(
        client: ThetaDataClient,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        meter: RequestMeter,
    ) -> AsyncIterator[list[PendingFact]]:
        """Hold the slot until the test cancels the load.

        Args:
            client: Unused.
            job: Unused.
            strike_range: Unused.
            batch_size: Unused.
            meter: Request counter.

        Yields:
            One fact, then waits inside the slot.
        """
        del client, job, strike_range, batch_size
        meter.count += 1
        async with account_request_slot():
            yield [fact]
            started.set()
            await asyncio.Event().wait()

    def persist(job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Accept the one batch that was read.

        Args:
            job: Unused.
            facts: The batch.

        Returns:
            The number of facts.
        """
        del job
        return len(facts)

    async def _run() -> None:
        """Start a load, wait until the slot is held, then cancel it.

        Returns:
            None.
        """
        monkeypatch.setattr("curator.thetadata.workers.load.stream_fact_batches", _stream)
        task = asyncio.create_task(
            load_one(cast(ThetaDataClient, object()), _plan(date(2024, 1, 19)), None, 1, persist)
        )
        await asyncio.wait_for(started.wait(), timeout=2)
        assert _slot_held()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())
    assert not _slot_held()


def test_a_finished_worker_claims_the_next_job_immediately() -> None:
    """Four workers keep going while one job is still running."""
    slow = date(2024, 3, 5)
    jobs = [_plan(date(2024, 3, day)) for day in range(1, 6)]
    store = MemoryProgressStore()
    store.sync(jobs)
    release = asyncio.Event()
    started: list[date] = []
    current = {"n": 0, "peak": 0}
    fifth_during_slow = {"yes": False}
    slow_done = {"yes": False}

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Run the batch. The slow job waits until every job has started.

        Args:
            batch: Jobs the claim loop handed over. Continuous claiming passes one.

        Returns:
            One done outcome per job in ``batch``.
        """
        current["n"] += 1
        current["peak"] = max(current["peak"], current["n"])
        try:
            await asyncio.sleep(0)
            outcomes: list[JobOutcome] = []
            for job in batch:
                started.append(job.expiration)
                if job.expiration == date(2024, 3, 1) and not slow_done["yes"]:
                    fifth_during_slow["yes"] = True
                if len(started) >= 5:
                    release.set()
                if job.expiration == slow:
                    await asyncio.wait_for(release.wait(), timeout=2)
                    slow_done["yes"] = True
                outcomes.append(_done(job))
            return outcomes
        finally:
            current["n"] -= 1

    outcomes = asyncio.run(
        asyncio.wait_for(
            _claim_loop(
                database_url=None,
                queue=store,
                start=_DAY,
                end=_DAY,
                datasets=["quotes"],
                limit=4,
                process=process,
                order=ORDER_NEWEST,
            ),
            timeout=2,
        )
    )
    assert current["peak"] == 4
    assert fifth_during_slow["yes"] is True
    assert started[0] == slow
    assert {item.expiration for item in outcomes} == {job.expiration for job in jobs}
    assert all(item.status == DONE for item in outcomes)
    census = store.census(start=_DAY, end=_DAY, datasets=["quotes"])
    assert census.running == 0
    assert census.done == 5


def test_one_failed_job_does_not_stop_the_others() -> None:
    """A worker exception is stored on that job and the rest still finish."""
    bad = date(2024, 3, 3)
    jobs = [_plan(date(2024, 3, day)) for day in range(1, 4)]
    store = MemoryProgressStore()
    store.sync(jobs)

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Fail one expiration and finish the others.

        Args:
            batch: One claimed job.

        Returns:
            A done outcome, unless the job is the bad expiration.

        Raises:
            RuntimeError: The bad expiration. The message contains a password.
        """
        job = batch[0]
        if job.expiration == bad:
            raise RuntimeError("password=hunter2")
        return [_done(job)]

    outcomes = asyncio.run(
        _claim_loop(
            database_url=None,
            queue=store,
            start=_DAY,
            end=_DAY,
            datasets=["quotes"],
            limit=2,
            process=process,
            order=ORDER_NEWEST,
        )
    )
    failed = [item for item in outcomes if item.status == FAILED]
    done = [item for item in outcomes if item.status == DONE]
    assert len(failed) == 1
    assert len(done) == 2
    assert failed[0].expiration == bad
    stored = store.failure_text(_plan(bad))
    assert stored is not None
    assert "hunter2" not in stored
    assert "[redacted]" in stored
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).running == 0


def test_idle_scheduler_prefers_the_worker_that_just_finished() -> None:
    """After one task completes, the next task uses that task's queue."""
    scheduler = IdleFirst()
    queues = [multiprocessing.Queue() for _index in range(4)]
    try:
        qids = [scheduler.register_queue(queue) for queue in queues]
        for qid in qids:
            scheduler.register_process(qid)
        assigned = [scheduler.schedule_task(TaskID(index), _sleep_job, (0.0,), {}) for index in range(4)]
        assert assigned == qids
        scheduler.complete_task(TaskID(2))
        follow = scheduler.schedule_task(TaskID(9), _sleep_job, (0.0,), {})
        assert follow == qids[2]
    finally:
        for queue in queues:
            queue.close()


def test_pool_places_the_next_job_on_a_free_worker() -> None:
    """A second slow job starts on a free worker instead of lining up behind the first."""
    from aiomultiprocess import Pool

    async def _run() -> float:
        """Time the second slow job after one fast job has finished.

        Returns:
            Seconds from submitting the second slow job until every job returns.
        """
        async with Pool(**theta_pool_kwargs(4, scheduler=IdleFirst())) as pool:
            first = [asyncio.create_task(pool.apply(_sleep_job, (delay,))) for delay in (0.6, 0.0, 0.0, 0.0)]
            await asyncio.wait(first, return_when=asyncio.FIRST_COMPLETED)
            started = time.monotonic()
            extra = asyncio.create_task(pool.apply(_sleep_job, (0.6,)))
            await asyncio.gather(*first, extra)
            return time.monotonic() - started

    elapsed = asyncio.run(_run())
    assert elapsed < 0.9


def test_worker_reuses_engine_and_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """One worker opens the engine and the HTTP client once for several jobs."""
    opened: list[tuple[int | None, int | None]] = []
    starts: list[int] = []

    class _Engine:
        """Stand-in engine. ``dispose`` is a no-op."""

        def dispose(self) -> None:
            """Drop the fake engine.

            Returns:
                None.
            """
            return None

    def _open(url: str, *, pool_size: int | None = None, max_overflow: int | None = None) -> Engine:
        """Count engine opens.

        Args:
            url: Ignored database URL.
            pool_size: Pool size the worker requested.
            max_overflow: Overflow the worker requested.

        Returns:
            The fake engine.
        """
        del url
        opened.append((pool_size, max_overflow))
        return cast(Engine, _Engine())

    class _Client:
        """Stand-in client that counts ``start`` calls."""

        def __init__(self, settings: Settings, **kwargs: object) -> None:
            """Store settings.

            Args:
                settings: Client settings.
                kwargs: Ignored test doubles.
            """
            del kwargs
            self.settings = settings

        async def start(self) -> None:
            """Record one start.

            Returns:
                None.
            """
            starts.append(1)

        async def close(self) -> None:
            """Close the fake client.

            Returns:
                None.
            """
            return None

    async def _load(
        client: ThetaDataClient,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        persist: object,
    ) -> JobOutcome:
        """Skip the download and return done.

        Args:
            client: Unused.
            job: Job being loaded.
            strike_range: Unused.
            batch_size: Unused.
            persist: Unused.

        Returns:
            A done outcome.
        """
        del client, strike_range, batch_size, persist
        return _done(job)

    monkeypatch.setattr("curator.thetadata.workers.load.open_engine", _open)
    monkeypatch.setattr("curator.thetadata.workers.load.ThetaDataClient", _Client)
    monkeypatch.setattr("curator.thetadata.workers.load.load_one", _load)

    async def _run() -> None:
        """Load four jobs on one loop, then close the client.

        Returns:
            None.
        """
        for index in range(4):
            outcome = await load_plan_job(
                _plan(date(2024, 3, index + 1)),
                "http://127.0.0.1:9/v3",
                "postgresql://unused",
                None,
                10,
            )
            assert outcome.status == DONE
        await close_worker_client()

    try:
        asyncio.run(_run())
    finally:
        reset_worker_cache()
    assert opened == [(1, 1)]
    assert starts == [1]


def test_reused_worker_engine_keeps_the_contract_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Later jobs write through the same engine, so the contract cache survives.

    ``load_one`` still hands each batch to ``persist`` on a worker thread. That
    function is the worker's ``write_batch`` closure, and the batch size from
    the parent is the one the stream sees.
    """
    engines: list[Engine] = []
    seen_batches: list[int] = []
    key = _fact().contract

    class _Engine:
        """Stand-in engine. The contract cache is keyed by this object."""

        def dispose(self) -> None:
            """Drop the fake engine.

            Returns:
                None.
            """
            return None

    def _open(url: str, *, pool_size: int | None = None, max_overflow: int | None = None) -> Engine:
        """Open one engine for the whole worker.

        Args:
            url: Ignored database URL.
            pool_size: Pool size the worker requested.
            max_overflow: Overflow the worker requested.

        Returns:
            The fake engine.
        """
        del url
        assert (pool_size, max_overflow) == (1, 1)
        engine = cast(Engine, _Engine())
        engines.append(engine)
        return engine

    class _Client:
        """Stand-in client. No socket is opened."""

        def __init__(self, settings: Settings, **kwargs: object) -> None:
            """Store settings.

            Args:
                settings: Client settings.
                kwargs: Ignored test doubles.
            """
            del kwargs
            self.settings = settings

        async def start(self) -> None:
            """Start the fake client.

            Returns:
                None.
            """
            return None

        async def close(self) -> None:
            """Close the fake client.

            Returns:
                None.
            """
            return None

    def _write(engine: Engine, job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Record the engine and remember one contract id on its cache.

        Args:
            engine: Engine ``persist`` received.
            job: Unused job.
            facts: Batch the writer thread passed in.

        Returns:
            The number of facts.
        """
        del job
        cache = contract_cache_for(engine)
        if cache.get(key) is None:
            cache.store({key: 7})
        else:
            assert cache.get(key) == 7
        seen_batches.append(len(facts))
        return len(facts)

    async def _stream(
        client: ThetaDataClient,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        meter: RequestMeter,
    ) -> AsyncIterator[list[PendingFact]]:
        """Yield two batches at the caller's batch size.

        Args:
            client: Unused.
            job: Unused.
            strike_range: Unused.
            batch_size: Size forwarded from ``load_plan_job``.
            meter: Counted so the outcome reports one request.

        Yields:
            One fact, twice.
        """
        del client, job, strike_range
        assert batch_size == DEFAULT_BATCH_SIZE
        meter.count += 1
        yield [_fact()]
        yield [_fact()]

    monkeypatch.setattr("curator.thetadata.workers.load.open_engine", _open)
    monkeypatch.setattr("curator.thetadata.workers.load.ThetaDataClient", _Client)
    monkeypatch.setattr("curator.thetadata.workers.load.write_batch", _write)
    monkeypatch.setattr("curator.thetadata.workers.load.stream_fact_batches", _stream)

    async def _run() -> None:
        """Load two jobs on one loop.

        Returns:
            None.
        """
        for index in range(2):
            outcome = await load_plan_job(
                _plan(date(2024, 3, index + 1)),
                "http://127.0.0.1:9/v3",
                "postgresql://unused",
                None,
                DEFAULT_BATCH_SIZE,
            )
            assert outcome.status == DONE
            assert outcome.row_count == 2
        await close_worker_client()

    try:
        asyncio.run(_run())
    finally:
        reset_worker_cache()
    assert len(engines) == 1
    assert seen_batches == [1, 1, 1, 1]
    assert contract_cache_for(engines[0]).get(key) == 7


def test_run_backfill_opens_one_progress_engine(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Claim and mark reuse one progress engine for the run."""
    created = {"n": 0}
    begins = {"n": 0}
    disposed = {"n": 0}
    shared = MemoryProgressStore()

    class _Begin:
        """Transaction stand-in. The connection is ignored."""

        def __enter__(self) -> object:
            """Count one transaction.

            Returns:
                An unused connection object.
            """
            begins["n"] += 1
            return object()

        def __exit__(self, *_exc: object) -> bool:
            """Leave the transaction.

            Args:
                _exc: Unused exception info.

            Returns:
                False so exceptions propagate.
            """
            return False

    class _Engine:
        """Engine stand-in that never connects."""

        def begin(self) -> _Begin:
            """Open one fake transaction.

            Returns:
                The transaction stand-in.
            """
            return _Begin()

        def dispose(self) -> None:
            """Count disposal.

            Returns:
                None.
            """
            disposed["n"] += 1

    def _create(url: str) -> Engine:
        """Count engine construction without storing the URL.

        Args:
            url: Sync URL. Not recorded.

        Returns:
            The fake engine.
        """
        del url
        created["n"] += 1
        return cast(Engine, _Engine())

    def _store(_connection: object) -> MemoryProgressStore:
        """Return the shared memory queue.

        Args:
            _connection: Unused connection.

        Returns:
            The queue used for the whole run.
        """
        return shared

    async def _expirations(_client: object) -> tuple[date, ...]:
        """Return one listed expiration without a request.

        Args:
            _client: Unused client.

        Returns:
            A near expiration.
        """
        del _client
        return (date(2024, 1, 5),)

    async def _finish(
        client: object,
        job: PlanJob,
        strike_range: object,
        batch_size: object,
        persist: object,
    ) -> JobOutcome:
        """Mark the job done without a download.

        Args:
            client: Unused.
            job: Claimed job.
            strike_range: Unused.
            batch_size: Unused.
            persist: Unused.

        Returns:
            A done outcome.
        """
        del client, strike_range, batch_size, persist
        return _done(job)

    def _storage(*_args: object, **_kwargs: object) -> tuple[dict[tuple[str, str], int], object]:
        """Skip the storage scan.

        Args:
            _args: Unused.
            _kwargs: Unused.

        Returns:
            Empty counts.
        """
        return {}, report_empty_bytes()

    async def _contracts(
        _client: ThetaDataClient,
        session_date: date,
        symbol: str | None = None,
        *,
        request_type: str = "quote",
        response_format: str = "csv",
    ) -> AsyncIterator[ContractRow]:
        """Report the one synthetic expiration without a socket.

        Args:
            _client: Unused client.
            session_date: Session being planned. Not used.
            symbol: Underlying filter. Not used.
            request_type: Quote or trade. Not used.
            response_format: Unused response format.

        Yields:
            One contract for 2024-01-05, so the session is still planned.
        """
        del _client, session_date, symbol, request_type, response_format
        yield ContractRow(symbol="SPXW", expiration=date(2024, 1, 5), strike=Decimal("5000"), right="C")

    def _cached(_client: ThetaDataClient, symbol: str, expiration: date) -> tuple[Decimal, ...]:
        """Skip the strike list. The loader is replaced.

        Args:
            _client: Unused client.
            symbol: Underlying. Not used.
            expiration: Expiration. Not used.

        Returns:
            An empty chain.
        """
        del _client, symbol, expiration
        return ()

    monkeypatch.setattr("curator.thetadata.progress._create_engine", _create)
    monkeypatch.setattr("curator.thetadata.progress.PostgresProgressStore", _store)
    partitions: list[tuple[date, date]] = []

    def _partitions(database_url: str, start: date, end: date) -> list[str]:
        """Record the one partition pass and do not open a database.

        Args:
            database_url: Unused URL. Not opened.
            start: First session date.
            end: Last session date.

        Returns:
            No partition names. The fake engine is not a database.
        """
        del database_url
        partitions.append((start, end))
        return []

    monkeypatch.setattr("curator.thetadata.backfill.load_spxw_expirations", _expirations)
    monkeypatch.setattr("curator.thetadata.backfill.load_one", _finish)
    monkeypatch.setattr("curator.thetadata.backfill.read_storage", _storage)
    monkeypatch.setattr(ThetaDataClient, "list_contracts", _contracts)
    monkeypatch.setattr(ThetaDataClient, "cached_strikes", _cached)
    monkeypatch.setattr("curator.thetadata.backfill.ensure_quote_partitions", _partitions)

    def _writer(job: PlanJob, facts: Sequence[PendingFact]) -> int:
        """Ignore rows. The patched loader does not call this.

        Args:
            job: Unused.
            facts: Unused.

        Returns:
            Zero.
        """
        del job, facts
        return 0

    report = asyncio.run(
        run_backfill(
            start=_DAY,
            end=_DAY,
            api_base_url="http://127.0.0.1:9/v3",
            database_url="postgresql://127.0.0.1:1/unused",
            datasets=["quotes"],
            lock_path=tmp_path / "theta.lock",
            queue=None,
            use_pool=False,
            writer=_writer,
        )
    )
    assert report.jobs_done == 1
    assert report.jobs_failed == 0
    assert created["n"] == 1
    assert disposed["n"] == 1
    assert begins["n"] >= 2
    assert partitions == [(_DAY, _DAY)]


async def _sleep_job(delay: float) -> float:
    """Sleep inside a worker process.

    Args:
        delay: Seconds to wait.

    Returns:
        The same delay, so the parent can tell the jobs apart.
    """
    await asyncio.sleep(delay)
    return delay
