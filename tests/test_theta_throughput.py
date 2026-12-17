"""Concurrency tests for the ThetaData backfill gate.

The terminal is fake. Nothing here opens Postgres, contacts ThetaData, or
runs a backfill against a real database.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path

import aiohttp.web as web
import pytest

from curator.thetadata.backfill import _claim_loop, run_backfill
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.client.rows import ContractRow
from curator.thetadata.config import Settings
from curator.thetadata.exceptions import ThetaDataRateLimitError
from curator.thetadata.jobs import PlanJob
from curator.thetadata.limits import (
    AimdState,
    account_request_slot,
    aimd_on_failure,
    aimd_on_window,
    request_slots,
    reset_request_slots,
)
from curator.thetadata.progress import DONE, FAILED, ORDER_NEWEST, MemoryProgressStore
from curator.thetadata.workers.load import JobOutcome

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
