"""Concurrency tests for the ThetaData backfill gate.

The terminal is fake. Nothing here opens Postgres, contacts ThetaData, or
runs a backfill against a real database.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import cast

import aiohttp.web as web
import pytest
from aiomultiprocess.types import ProxyException

from curator.thetadata import backfill as backfill_mod
from curator.thetadata.backfill import _Ahead, _claim_loop, _ParentRequests, _plan_ahead, run_backfill
from curator.thetadata.circuit import FailureCircuit
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.client.rows import ContractRow
from curator.thetadata.config import Settings
from curator.thetadata.exceptions import ThetaDataCircuitOpenError, ThetaDataRateLimitError
from curator.thetadata.jobs import PlanJob
from curator.thetadata.limits import (
    AimdState,
    account_request_slot,
    aimd_on_failure,
    aimd_on_window,
    rate_limit_cooldown,
    request_slots,
    reset_request_slots,
)
from curator.thetadata.progress import DONE, FAILED, ORDER_NEWEST, MemoryProgressStore, ProgressQueue
from curator.thetadata.workers.load import JobOutcome
from curator.thetadata.workers.pool import ThetaPool, install_worker_limits, theta_pool_kwargs

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]
_DAY = date(2024, 1, 2)
_NEAR = date(2024, 1, 5)
_FAR = date(2024, 1, 19)


@pytest.fixture(autouse=True)
def _fresh_gate() -> Iterator[None]:
    """Give each test its own request gate.

    Returns:
        None.
    """
    reset_request_slots()
    yield
    reset_request_slots()


def _state(
    *,
    limit: int = 4,
    proven: int = 4,
    baseline_rps: float = 0.0,
    baseline_latency: float = 0.0,
    probing: bool = False,
) -> AimdState:
    """Build an AIMD state at the account floor unless a field is overridden.

    Args:
        limit: In-flight cap, including a probe.
        proven: Cap a measured window has kept.
        baseline_rps: Completed requests per second of the last stable window.
        baseline_latency: Median HTTP seconds of that window.
        probing: True while the extra slot is still unproven.

    Returns:
        A state whose floor is 4 and whose ceiling is 8.
    """
    return AimdState(
        limit=limit,
        proven=proven,
        floor=4,
        ceiling=8,
        baseline_rps=baseline_rps,
        baseline_latency=baseline_latency,
        probing=probing,
        cooldown_until=0.0,
    )


def _plan(expiration: date) -> PlanJob:
    """Build one quotes job.

    Args:
        expiration: Expiration date. It is also the identity these tests vary.

    Returns:
        A job for 2024-01-02 at a 60-second interval.
    """
    return PlanJob(
        dataset="quotes",
        trade_date=_DAY,
        expiration=expiration,
        interval_s=60,
        symbol="SPXW",
        calendar_dte=(expiration - _DAY).days,
    )


def _done(job: PlanJob) -> JobOutcome:
    """Return a successful outcome.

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


def test_aimd_probes_only_after_a_baseline_and_keeps_a_faster_window() -> None:
    """A flat window may try one extra slot. It is kept only when the next window is faster."""
    first = aimd_on_window(
        _state(),
        rps=10.0,
        median_latency=0.10,
        rate_limits=0,
        timeouts=0,
        now=1.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert first.reason == "baseline"
    assert first.state.limit == 4
    probe = aimd_on_window(
        first.state,
        rps=10.0,
        median_latency=0.10,
        rate_limits=0,
        timeouts=0,
        now=2.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert probe.reason == "probe"
    assert probe.state.limit == 5
    assert probe.state.proven == 4
    assert probe.state.probing is True
    kept = aimd_on_window(
        probe.state,
        rps=12.0,
        median_latency=0.11,
        rate_limits=0,
        timeouts=0,
        now=3.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert kept.reason == "accept"
    assert kept.state.limit == 5
    assert kept.state.proven == 5
    assert kept.state.probing is False


def test_aimd_reverts_a_probe_that_does_not_gain_throughput() -> None:
    """Equal request rate, or latency above 20 percent, drops the extra slot."""
    probing = _state(limit=5, proven=4, baseline_rps=10.0, baseline_latency=0.10, probing=True)
    flat = aimd_on_window(
        probing,
        rps=10.0,
        median_latency=0.10,
        rate_limits=0,
        timeouts=0,
        now=5.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert flat.reason == "revert"
    assert flat.state.limit == 4
    assert flat.state.proven == 4
    assert flat.state.cooldown_until == 35.0
    slow = aimd_on_window(
        probing,
        rps=12.0,
        median_latency=0.13,
        rate_limits=0,
        timeouts=0,
        now=5.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert slow.reason == "revert"
    assert slow.state.limit == 4


def test_aimd_backs_off_on_429_timeout_and_latency_without_passing_the_floor() -> None:
    """A 429 halves the cap. A timeout steps down. Latency does not go under the account floor."""
    halved = aimd_on_failure(_state(), kind="rate_limit", now=1.0, cooldown_s=30.0)
    assert halved.state.limit == 2
    assert halved.state.proven == 2
    stepped = aimd_on_failure(_state(), kind="timeout", now=1.0, cooldown_s=30.0)
    assert stepped.state.limit == 3
    measured = _state(baseline_rps=10.0, baseline_latency=0.10)
    held = aimd_on_window(
        measured,
        rps=8.0,
        median_latency=0.20,
        rate_limits=0,
        timeouts=0,
        now=10.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert held.reason == "latency"
    assert held.state.limit == 4
    assert held.state.baseline_latency == 0.20
    assert held.state.baseline_rps == 8.0
    above = _state(limit=6, proven=6, baseline_rps=10.0, baseline_latency=0.10)
    down = aimd_on_window(
        above,
        rps=10.0,
        median_latency=0.20,
        rate_limits=0,
        timeouts=0,
        now=10.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert down.reason == "latency"
    assert down.state.limit == 5
    assert down.state.proven == 5


def test_gate_never_exceeds_its_starting_cap_when_the_ceiling_matches() -> None:
    """Callers that do not ask for a probe ceiling stay at the cap they passed."""

    async def _run() -> int:
        """Hold eight requests against a gate of two.

        Returns:
            The peak number of slots held at once.
        """
        request_slots(2, ceiling=2)
        current = 0
        peak = 0

        async def _one() -> None:
            """Hold one slot briefly.

            Returns:
                None.
            """
            nonlocal current, peak
            async with account_request_slot(2):
                current += 1
                peak = max(peak, current)
                await asyncio.sleep(0.02)
                current -= 1

        await asyncio.gather(*(_one() for _ in range(8)))
        return peak

    assert asyncio.run(_run()) == 2


def test_shared_gate_drops_on_a_terminal_429() -> None:
    """One HTTP 429 cuts the shared cap even when the client does not retry."""

    async def _handler(_request: web.Request) -> web.Response:
        """Answer every request with 429.

        Args:
            _request: Unused fake-terminal request.

        Returns:
            An empty 429 response.
        """
        return web.Response(status=429, text="slow down")

    async def _run() -> int:
        """Send one history request at a starting cap of 4.

        Returns:
            The gate limit after the 429.
        """
        request_slots(4, ceiling=4)
        runner, base_url = await _serve(_handler)
        settings = Settings(
            _env_file=None,
            api_base_url=base_url,
            database_url=None,
            api_rate_limit=4,
            api_max_retries=0,
            api_rate_limit_retries=0,
            api_timeout_retries=0,
        )
        try:
            async with ThetaDataClient(settings) as client:
                with pytest.raises(ThetaDataRateLimitError):
                    async for _row in client.iter_quotes(
                        "SPXW",
                        _NEAR,
                        session_date=_DAY,
                        interval="1m",
                    ):
                        pass
        finally:
            await runner.cleanup()
        return request_slots().limit

    assert asyncio.run(_run()) == 2


def test_more_jobs_than_http_slots_stay_in_flight() -> None:
    """The claim loop can run four jobs while only two are in their HTTP section."""
    jobs = [_plan(date(2024, 3, day)) for day in range(1, 9)]
    store = MemoryProgressStore()
    store.sync(jobs)
    http_slots = asyncio.Semaphore(2)
    peak = {"jobs": 0, "http": 0}
    current = {"jobs": 0, "http": 0}

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Spend a moment in a two-wide HTTP section, then a moment writing.

        Args:
            batch: One claimed job.

        Returns:
            A done outcome.
        """
        current["jobs"] += 1
        peak["jobs"] = max(peak["jobs"], current["jobs"])
        try:
            async with http_slots:
                current["http"] += 1
                peak["http"] = max(peak["http"], current["http"])
                await asyncio.sleep(0.02)
                current["http"] -= 1
            await asyncio.sleep(0.03)
            return [_done(batch[0])]
        finally:
            current["jobs"] -= 1

    asyncio.run(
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
            timeout=3,
        )
    )
    assert peak["jobs"] == 4
    assert peak["http"] == 2
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).done == 8


def test_a_hung_job_is_requeued_once_and_then_failed() -> None:
    """One stuck worker does not stop the jobs that can finish."""
    slow = date(2024, 3, 9)
    jobs = [_plan(date(2024, 3, day)) for day in range(1, 4)] + [_plan(slow)]
    store = MemoryProgressStore()
    store.sync(jobs)
    calls = {"slow": 0}

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Hang one expiration and finish the others.

        Args:
            batch: One claimed job.

        Returns:
            A done outcome. The slow expiration never returns on its own.
        """
        job = batch[0]
        if job.expiration == slow:
            calls["slow"] += 1
            await asyncio.sleep(30)
        return [_done(job)]

    outcomes = asyncio.run(
        asyncio.wait_for(
            _claim_loop(
                database_url=None,
                queue=store,
                start=_DAY,
                end=_DAY,
                datasets=["quotes"],
                limit=2,
                process=process,
                order=ORDER_NEWEST,
                job_timeout=0.15,
            ),
            timeout=3,
        )
    )
    assert calls["slow"] == 2
    failed = [item for item in outcomes if item.status == FAILED]
    assert len(failed) == 1
    assert failed[0].reason == "timeout"
    assert failed[0].error is not None
    assert failed[0].error.startswith("timeout:")
    stored = store.failure_text(_plan(slow))
    assert stored is not None
    assert stored.startswith("timeout:")
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).done == 3


def test_a_dead_worker_is_requeued_and_can_finish(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first crash puts the job back. The next claim runs it again."""
    del monkeypatch
    job = _plan(_NEAR)
    store = MemoryProgressStore()
    store.sync([job])
    calls = {"n": 0}

    async def process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Fail the first attempt and finish the second.

        Args:
            batch: One claimed job.

        Returns:
            A done outcome on the second call.

        Raises:
            RuntimeError: The first call.
        """
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("worker died")
        return [_done(batch[0])]

    outcomes = asyncio.run(
        _claim_loop(
            database_url=None,
            queue=store,
            start=_DAY,
            end=_DAY,
            datasets=["quotes"],
            limit=1,
            process=process,
            order=ORDER_NEWEST,
        )
    )
    assert calls["n"] == 2
    assert [item.status for item in outcomes] == ["pending", DONE]
    assert store.failure_text(job) is None
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).done == 1


async def _serve(handler: Handler) -> tuple[web.AppRunner, str]:
    """Start a localhost terminal fake.

    Args:
        handler: Response callback for every GET.

    Returns:
        The runner, and a base URL ending in ``/v3``.
    """
    app = web.Application()
    app.router.add_get("/{tail:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    return runner, f"http://127.0.0.1:{port}/v3"


def test_the_next_session_is_planned_while_the_first_job_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Planning the following session overlaps the job that is already running."""

    class _Client:
        """Parent client stand-in that already knows the chain."""

        def __init__(self, *_args: object, **_kwargs: object) -> None:
            """Ignore the settings the backfill passes in.

            Args:
                _args: Unused positional settings.
                _kwargs: Unused keyword settings.
            """

        async def __aenter__(self) -> _Client:
            """Enter the client context.

            Returns:
                This client.
            """
            return self

        async def __aexit__(self, *_exc: object) -> None:
            """Leave the client context.

            Args:
                _exc: Unused exception info.

            Returns:
                None.
            """

        def cached_strikes(self, symbol: str, expiration: date) -> tuple[Decimal, ...] | None:
            """Report an empty cached chain.

            Args:
                symbol: Underlying. Unused.
                expiration: Expiration. Unused.

            Returns:
                An empty strike tuple.
            """
            del symbol, expiration
            return ()

        def list_contracts(
            self,
            session_date: date,
            symbol: str | None = None,
            *,
            request_type: str = "quote",
            response_format: str = "csv",
        ) -> AsyncIterator[ContractRow]:
            """Report the near expiration as listed.

            Args:
                session_date: Session being planned. Unused.
                symbol: Underlying filter. Unused.
                request_type: Quote or trade. Unused.
                response_format: Unused response format.

            Returns:
                An async iterator of one contract.
            """
            del session_date, symbol, request_type, response_format

            async def _rows() -> AsyncIterator[ContractRow]:
                """Yield the one synthetic contract.

                Yields:
                    A call at the near expiration.
                """
                yield ContractRow(symbol="SPXW", expiration=_NEAR, strike=Decimal("5000"), right="C")

            return _rows()

    seen: list[date] = []
    queue = MemoryProgressStore()

    async def _expirations(_client: object) -> list[date]:
        """Return the one synthetic expiration.

        Args:
            _client: Unused stand-in client.

        Returns:
            The near expiration.
        """
        return [_NEAR]

    async def _finish(
        client: object,
        job: PlanJob,
        strike_range: int | None,
        batch_size: int,
        persist: object,
    ) -> JobOutcome:
        """Block the first job until the other session has been planned.

        Args:
            client: Unused stand-in client.
            job: Claimed job.
            strike_range: Unused window.
            batch_size: Unused batch size.
            persist: Unused writer.

        Returns:
            A done outcome.

        Raises:
            AssertionError: The next session was not planned while this job ran.
        """
        del client, strike_range, batch_size, persist
        seen.append(job.trade_date)
        if len(seen) == 1:
            found = False
            for _ in range(50):
                pending = queue.pending_jobs(start=date(2024, 1, 2), end=date(2024, 1, 4), datasets=["quotes"])
                if any(item.trade_date != job.trade_date for item in pending):
                    found = True
                    break
                await asyncio.sleep(0.01)
            if not found:
                raise AssertionError("the next session was not planned while the first job was running")
        return _done(job)

    def _writer(job: PlanJob, facts: Sequence[object]) -> int:
        """Ignore rows. The test does not write them.

        Args:
            job: Unused job.
            facts: Unused rows.

        Returns:
            One, so the outcome is non-empty if a real writer were used.
        """
        del job, facts
        return 1

    monkeypatch.setattr("curator.thetadata.backfill.ThetaDataClient", _Client)
    monkeypatch.setattr("curator.thetadata.backfill.load_spxw_expirations", _expirations)
    monkeypatch.setattr("curator.thetadata.backfill.load_one", _finish)
    report = asyncio.run(
        asyncio.wait_for(
            run_backfill(
                start=date(2024, 1, 2),
                end=date(2024, 1, 4),
                api_base_url="http://127.0.0.1:9/v3",
                database_url=None,
                datasets=["quotes"],
                lock_path=tmp_path / "overlap.lock",
                queue=queue,
                use_pool=False,
                writer=_writer,
                order=ORDER_NEWEST,
                plan_ahead=2,
            ),
            timeout=3,
        )
    )
    assert report.jobs_failed == 0
    assert len(seen) == 3


def test_a_slow_window_below_the_floor_becomes_the_new_baseline() -> None:
    """A fast baseline must not pin the gate after the cap has been cut."""
    cut = _state(limit=2, proven=2, baseline_rps=50.0, baseline_latency=0.01)
    refreshed = aimd_on_window(
        cut,
        rps=4.0,
        median_latency=0.40,
        rate_limits=0,
        timeouts=0,
        now=10.0,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert refreshed.reason == "latency"
    assert refreshed.state.limit == 2
    assert refreshed.state.baseline_latency == 0.40
    assert refreshed.state.baseline_rps == 4.0
    climbed = aimd_on_window(
        refreshed.state,
        rps=4.0,
        median_latency=0.40,
        rate_limits=0,
        timeouts=0,
        now=refreshed.state.cooldown_until,
        latency_ratio=1.2,
        cooldown_s=30.0,
    )
    assert climbed.reason == "probe"
    assert climbed.state.limit == 3


def test_release_pid_returns_a_slot_the_holder_cannot_release() -> None:
    """A reaped process id gives its slots back to the gate."""
    gate = request_slots(2, ceiling=2)
    assert gate.acquire(block=False) is True
    assert gate.inflight == 1
    assert gate.release_pid(os.getpid()) == 1
    assert gate.inflight == 0
    assert gate.acquire(block=False) is True
    gate.release()
    assert gate.inflight == 0


def test_cancelling_a_slot_wait_does_not_leak_the_slot() -> None:
    """A wait cancelled while the only slot is busy leaves that one slot held."""

    async def _run() -> None:
        """Hold the only slot, cancel a second waiter, and check the count.

        Returns:
            None.
        """
        request_slots(1, ceiling=1)
        started = asyncio.Event()
        release = asyncio.Event()

        async def _hold() -> None:
            """Hold the slot until ``release`` is set.

            Returns:
                None.
            """
            async with account_request_slot(1):
                started.set()
                await release.wait()

        holder = asyncio.create_task(_hold())
        await started.wait()
        blocked = asyncio.create_task(_hold())
        await asyncio.sleep(0.05)
        blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        assert request_slots(1).inflight == 1
        release.set()
        await holder
        assert request_slots(1).inflight == 0

    asyncio.run(_run())


def test_a_session_published_during_an_empty_claim_is_still_downloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty claim that races a publish claims that session on the next look."""
    store = MemoryProgressStore()
    job = _plan(_NEAR)
    pipeline = _Ahead(plan_ahead=2)
    pipeline.active = 1
    pipeline.remaining[job.trade_date] = 1
    calls = {"n": 0}
    real = backfill_mod._take_jobs

    def _stale(
        database_url: str | None,
        queue: ProgressQueue | None,
        engine: object,
        count: int,
        start: date,
        end: date,
        datasets: Sequence[str],
        order: str,
        pipeline_arg: _Ahead | None = None,
    ) -> list[PlanJob]:
        """Return nothing once, after publishing the job the claim missed.

        Args:
            database_url: Unused on the first call.
            queue: Unused on the first call.
            engine: Unused on the first call.
            count: Unused on the first call.
            start: Unused on the first call.
            end: Unused on the first call.
            datasets: Unused on the first call.
            order: Unused on the first call.
            pipeline_arg: Unused on the first call.

        Returns:
            An empty list the first time, then the real claim.
        """
        calls["n"] += 1
        if calls["n"] == 1:
            store.sync([job])
            with pipeline.lock:
                pipeline.remaining[job.trade_date] = 1
                pipeline.active = 1
                pipeline.generation += 1
                pipeline.planner_done = True
            return []
        from sqlalchemy.engine import Engine

        progress_engine = engine if isinstance(engine, Engine) or engine is None else None
        return real(
            database_url,
            queue,
            progress_engine,
            count,
            start,
            end,
            datasets,
            order,
            pipeline_arg,
        )

    monkeypatch.setattr(backfill_mod, "_take_jobs", _stale)

    async def _process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Finish the one claimed job.

        Args:
            batch: Jobs the claim loop handed over.

        Returns:
            A done outcome for each job.
        """
        return [_done(item) for item in batch]

    outcomes = asyncio.run(
        _claim_loop(
            database_url=None,
            queue=store,
            start=_DAY,
            end=_DAY,
            datasets=["quotes"],
            limit=1,
            process=_process,
            order=ORDER_NEWEST,
            pipeline=pipeline,
        )
    )
    assert calls["n"] >= 2
    assert [item.status for item in outcomes] == [DONE]
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).done == 1


def test_a_planner_failure_stops_claiming(monkeypatch: pytest.MonkeyPatch) -> None:
    """A listing error sets the stop flag before the claim loop can take another day."""

    async def _boom(*_args: object, **_kwargs: object) -> None:
        """Raise the circuit error from session preparation.

        Args:
            _args: Unused planner arguments.
            _kwargs: Unused planner arguments.

        Returns:
            Never.

        Raises:
            ThetaDataCircuitOpenError: Always.
        """
        raise ThetaDataCircuitOpenError("listing")

    monkeypatch.setattr(backfill_mod, "_prepare_session", _boom)
    pipeline = _Ahead(plan_ahead=2)
    day = date(2024, 1, 2)

    async def _run() -> None:
        """Plan one session that fails before it is published.

        Returns:
            None.
        """
        with pytest.raises(ThetaDataCircuitOpenError):
            await _plan_ahead(
                pipeline,
                cast(ThetaDataClient, object()),
                days=(day,),
                expirations=(),
                effective_end=day,
                database_url=None,
                queue=MemoryProgressStore(),
                datasets=("eod",),
                max_dte=None,
                near_dte=7,
                weekly_dte=14,
                standard_dte=45,
                roll_in_dte=21,
                strike_range=None,
                tally=_ParentRequests(),
                circuit=FailureCircuit(2),
                engine=None,
                covered={"eod": frozenset()},
                unfinished=frozenset(),
            )

    asyncio.run(_run())
    assert pipeline.stop is True
    assert pipeline.planner_done is True


def test_stop_does_not_claim_a_published_session() -> None:
    """A planner stop leaves the pending row unclaimed."""
    store = MemoryProgressStore()
    job = _plan(_NEAR)
    store.sync([job])
    pipeline = _Ahead(plan_ahead=2)
    pipeline.stop = True
    pipeline.active = 1
    pipeline.remaining[job.trade_date] = 1

    async def _process(batch: Sequence[PlanJob]) -> list[JobOutcome]:
        """Fail the test if a job is claimed after stop.

        Args:
            batch: Claimed jobs.

        Returns:
            Nothing. The claim loop must not call this.
        """
        raise AssertionError(batch)

    outcomes = asyncio.run(
        _claim_loop(
            database_url=None,
            queue=store,
            start=_DAY,
            end=_DAY,
            datasets=["quotes"],
            limit=1,
            process=_process,
            order=ORDER_NEWEST,
            pipeline=pipeline,
        )
    )
    assert outcomes == []
    assert store.census(start=_DAY, end=_DAY, datasets=["quotes"]).pending == 1


async def _pool_sleep() -> str:
    """Sleep long enough that the parent can kill or time out the worker.

    Returns:
        ``done`` if the sleep finishes.
    """
    await asyncio.sleep(30)
    return "done"


async def _pool_ok() -> str:
    """Return as soon as a worker runs this task.

    Returns:
        ``ok``.
    """
    return "ok"


async def _echo_bytes(payload: bytes) -> bytes:
    """Return ``payload`` so a large result crosses the parent result queue.

    Args:
        payload: Bytes submitted through the worker transmit queue.

    Returns:
        The same bytes.
    """
    return payload


async def _echo_strikes(strikes: tuple[str, ...], marker: bytes) -> tuple[int, bytes]:
    """Return the strike-list length and marker from a bulk-sized task.

    Args:
        strikes: Strike tokens large enough to push the pickled task over 4 KB.
        marker: Bytes echoed so the result is also larger than ``PIPE_BUF``.

    Returns:
        Strike count and the marker bytes.
    """
    return (len(strikes), marker)


async def _pool_hold_slot() -> str:
    """Hold one request slot until the parent kills the process.

    Returns:
        ``held`` if the slot is released by this process.
    """
    async with account_request_slot(1):
        await asyncio.sleep(30)
    return "held"


def test_a_killed_worker_fails_fast_and_releases_its_slot() -> None:
    """Killing a worker fails its task and returns the HTTP slot it held."""

    async def _run() -> None:
        """Start one worker, kill it while it holds the slot, then run another task.

        Returns:
            None.
        """
        slots = request_slots(1, ceiling=1)
        async with ThetaPool(
            processes=1,
            queuecount=1,
            childconcurrency=1,
            initializer=install_worker_limits,
            initargs=(slots, rate_limit_cooldown()),
        ) as pool:
            task = asyncio.create_task(pool.apply(_pool_hold_slot))
            for _ in range(50):
                if slots.inflight >= 1:
                    break
                await asyncio.sleep(0.05)
            assert slots.inflight == 1
            next(iter(pool.processes)).kill()
            with pytest.raises(ProxyException):
                await asyncio.wait_for(task, timeout=5)
            assert slots.inflight == 0
            assert await asyncio.wait_for(pool.apply(_pool_ok), timeout=5) == "ok"

    asyncio.run(_run())


def test_a_timed_out_worker_is_replaced_and_the_next_task_runs() -> None:
    """Cancelling a slow task reaps that worker and the next task still runs."""

    async def _run() -> None:
        """Time out one task, then complete a second one.

        Returns:
            None.
        """
        slots = request_slots(1, ceiling=1)
        async with ThetaPool(
            processes=1,
            queuecount=1,
            childconcurrency=1,
            initializer=install_worker_limits,
            initargs=(slots, rate_limit_cooldown()),
        ) as pool:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(pool.apply(_pool_sleep), timeout=0.4)
            assert await asyncio.wait_for(pool.apply(_pool_ok), timeout=5) == "ok"
            assert pool._owners == {}

    asyncio.run(_run())


def test_shutdown_does_not_spawn_a_replacement_worker() -> None:
    """A cancelled task during shutdown reaps its worker and starts no new one."""

    async def _run() -> None:
        """Cancel the only task after shutdown has been requested.

        Returns:
            None.
        """
        slots = request_slots(1, ceiling=1)
        async with ThetaPool(
            processes=1,
            queuecount=1,
            childconcurrency=1,
            initializer=install_worker_limits,
            initargs=(slots, rate_limit_cooldown()),
        ) as pool:
            task = asyncio.create_task(pool.apply(_pool_sleep))
            await asyncio.sleep(0.2)
            before = {process.pid for process in pool.processes}
            pool.note_shutdown()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            after = {process.pid for process in pool.processes}
            assert not (after - before)

    asyncio.run(_run())


def test_pool_round_trips_payloads_larger_than_pipe_buf() -> None:
    """Tasks and results larger than PIPE_BUF survive the uvloop worker queues.

    Bulk 15-minute jobs pickle strike lists for every covered expiration, and
    those messages are well above Linux's 4,096-byte pipe atomic-write size.
    """

    async def _run() -> None:
        """Send 16-64 KB payloads through an 8-worker production pool.

        Returns:
            None.
        """
        kwargs = theta_pool_kwargs(8, concurrency=4, ceiling=4)
        async with ThetaPool(**kwargs) as pool:
            for size in (16_384, 32_768, 65_536):
                payload = os.urandom(size)
                echoed = await asyncio.wait_for(pool.apply(_echo_bytes, (payload,)), timeout=10)
                assert echoed == payload
            strikes = tuple(f"{1000 + index / 10:.1f}" for index in range(4_000))
            marker = os.urandom(24_576)
            counted = await asyncio.wait_for(pool.apply(_echo_strikes, (strikes, marker)), timeout=10)
            assert counted == (len(strikes), marker)
            payloads = [os.urandom(48_000) for _index in range(16)]
            results = await asyncio.wait_for(
                asyncio.gather(*[pool.apply(_echo_bytes, (payload,)) for payload in payloads]),
                timeout=20,
            )
            assert list(results) == payloads

    asyncio.run(_run())
