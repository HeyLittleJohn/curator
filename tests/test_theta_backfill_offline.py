"""Offline multi-day backfill tests against a localhost terminal fake.

Nothing here opens Postgres or leaves the machine. The fake listens on
127.0.0.1 and returns synthetic SPXW rows.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from datetime import date
from pathlib import Path

import aiohttp.web as web
import pytest
from typer.testing import CliRunner

from curator.data_pipeline.main import app
from curator.thetadata.backfill import run_backfill
from curator.thetadata.jobs import PlanJob
from curator.thetadata.limits import reset_machine_lock, reset_request_slots
from curator.thetadata.mapping import PendingFact
from curator.thetadata.planner import PlanRangeError
from curator.thetadata.progress import FAILED, ORDER_OLDEST, MemoryProgressStore, SyncStats

EARLY = date(2024, 1, 2)
MIDDLE = date(2024, 1, 3)
LATE = date(2024, 1, 4)
UNPLANNED = date(2024, 1, 5)
EXPIRATION = date(2024, 1, 5)
SECRET_BODY = "broke postgresql://user:secret@db/curator"

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]

_EOD_HEADER = (
    "symbol,expiration,strike,right,open,high,low,close,volume,count,created,last_trade,"
    "bid_size,bid_exchange,bid,bid_condition,ask_size,ask_exchange,ask,ask_condition"
)


@pytest.fixture(autouse=True)
def _reset_caps() -> Iterator[None]:
    """Give each test a fresh request semaphore and an unlocked machine lock."""
    reset_request_slots()
    reset_machine_lock()
    yield
    reset_machine_lock()
    reset_request_slots()


def _eod_csv(expiration: date) -> str:
    """Return one synthetic EOD row.

    Args:
        expiration: Expiration date written into the row.

    Returns:
        CSV text the EOD parser accepts.
    """
    row = (
        f"SPXW,{expiration:%Y%m%d},5000,CALL,1,2,0.5,1.5,4,1,"
        "2024-01-02T16:00:00.000,2024-01-02T15:59:00.000,1,1,1.10,0,1,1,1.20,0"
    )
    return f"{_EOD_HEADER}\n{row}\n"


def _expiration_csv(days: Sequence[date]) -> str:
    """Return a listed-expiration CSV.

    Args:
        days: Expiration dates.

    Returns:
        CSV text for ``option/list/expirations``.
    """
    lines = ["symbol,expiration", *[f"SPXW,{day:%Y%m%d}" for day in days]]
    return "\n".join(lines) + "\n"


def _contracts_csv(days: Sequence[date]) -> str:
    """Return contracts for the expirations listed on a session.

    Args:
        days: Expiration dates that exist on the requested trade date.

    Returns:
        CSV text for ``option/list/contracts/quote``.
    """
    lines = ["symbol,expiration,strike,right", *[f"SPXW,{day:%Y%m%d},5000,C" for day in days]]
    return "\n".join(lines) + "\n"


def _history_day(request: web.Request) -> str:
    """Return the session date a history request asked for.

    Args:
        request: Terminal request.

    Returns:
        The ``start_date`` or ``date`` query value, or an empty string.
    """
    return request.query.get("start_date") or request.query.get("date") or ""


async def _serve(handler: Handler) -> tuple[web.AppRunner, str]:
    """Start a localhost terminal fake.

    Args:
        handler: Response callback.

    Returns:
        The runner and a base URL ending in ``/v3``.
    """
    app_ = web.Application()
    app_.router.add_get("/{tail:.*}", handler)
    runner = web.AppRunner(app_)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    return runner, f"http://127.0.0.1:{port}/v3"


class _OrderStore(MemoryProgressStore):
    """Memory queue that records plan and mark order."""

    def __init__(self, events: list[tuple[str, str]]) -> None:
        """Start an empty queue bound to an event log.

        Args:
            events: Shared log. Plan and mark calls append to it.

        Returns:
            None.
        """
        super().__init__()
        self._events = events

    def sync(self, jobs: Iterable[PlanJob]) -> SyncStats:
        """Record the session this call queues, then sync it.

        Args:
            jobs: One session of plan output.

        Returns:
            The memory-store sync counts.
        """
        batch = list(jobs)
        for day in sorted({job.trade_date for job in batch}):
            self._events.append(("plan", day.isoformat()))
        return super().sync(batch)

    def mark(self, job: PlanJob, status: str, row_count: int, error: str | None = None) -> None:
        """Record the marked session, then store the outcome.

        Args:
            job: Job identity.
            status: Progress status.
            row_count: Rows written.
            error: Failure text.

        Returns:
            None.
        """
        self._events.append(("mark", job.trade_date.isoformat()))
        super().mark(job, status, row_count, error=error)


def _writer(job: PlanJob, facts: Sequence[PendingFact]) -> int:
    """Accept a batch without storing it.

    Args:
        job: Job the batch belongs to.
        facts: Mapped rows.

    Returns:
        How many rows were accepted.
    """
    del job
    return len(facts)


def _eod_job(session: date) -> PlanJob:
    """Build the EOD job these tests load.

    Args:
        session: Trade date.

    Returns:
        The job for ``EXPIRATION``.
    """
    return PlanJob(
        dataset="eod",
        trade_date=session,
        expiration=EXPIRATION,
        interval_s=None,
        calendar_dte=(EXPIRATION - session).days,
    )


async def _load_range(
    *,
    base_url: str,
    store: MemoryProgressStore,
    start: date,
    end: date,
    lock: Path,
    order: str = "newest",
) -> None:
    """Run one in-process backfill.

    Args:
        base_url: Fake terminal URL.
        store: Progress queue.
        start: First session.
        end: Last session.
        lock: Machine lock path.
        order: ``newest`` or ``oldest``.

    Returns:
        None.
    """
    report = await run_backfill(
        start=start,
        end=end,
        api_base_url=base_url,
        database_url=None,
        datasets=["eod"],
        lock_path=lock,
        queue=store,
        use_pool=False,
        writer=_writer,
        order=order,
    )
    assert report.jobs_failed == 0, report.errors


def test_newest_plans_the_next_session_while_the_current_one_downloads(tmp_path: Path) -> None:
    """The next session is queued while the newest session is still downloading."""
    events: list[tuple[str, str]] = []
    store = _OrderStore(events)

    async def handler(request: web.Request) -> web.Response:
        """Serve the expiration list and one EOD row, logging history dates.

        Args:
            request: Terminal request.

        Returns:
            CSV, or 404.
        """
        if request.path.endswith("/option/list/expirations"):
            return web.Response(text=_expiration_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/list/contracts/quote"):
            return web.Response(text=_contracts_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/history/eod"):
            events.append(("history", _history_day(request)))
            await asyncio.sleep(0.05)
            return web.Response(text=_eod_csv(EXPIRATION), content_type="text/csv")
        return web.Response(status=404, text="NO_IMPL")

    async def _run() -> None:
        """Load three sessions newest first.

        Returns:
            None.
        """
        runner, base_url = await _serve(handler)
        try:
            await _load_range(
                base_url=base_url,
                store=store,
                start=EARLY,
                end=LATE,
                lock=tmp_path / "newest.lock",
            )
        finally:
            await runner.cleanup()

    asyncio.run(_run())
    assert [day for name, day in events if name == "plan"] == ["2024-01-04", "2024-01-03", "2024-01-02"]
    assert [day for name, day in events if name == "history"] == ["20240104", "20240103", "20240102"]
    assert [day for name, day in events if name == "mark"] == ["2024-01-04", "2024-01-03", "2024-01-02"]

    def _at(name: str, day: str) -> int:
        """Return the first index of one recorded event.

        Args:
            name: ``plan``, ``history``, or ``mark``.
            day: Session token stored for that event.

        Returns:
            The index in ``events``.
        """
        return next(index for index, item in enumerate(events) if item == (name, day))

    assert _at("plan", "2024-01-03") < _at("mark", "2024-01-04")
    assert _at("history", "20240104") < _at("mark", "2024-01-04")


def test_oldest_walks_forward(tmp_path: Path) -> None:
    """``order='oldest'`` plans and drains the earlier session first."""
    events: list[tuple[str, str]] = []
    store = _OrderStore(events)

    async def handler(request: web.Request) -> web.Response:
        """Serve the expiration list and one EOD row, logging history dates.

        Args:
            request: Terminal request.

        Returns:
            CSV, or 404.
        """
        if request.path.endswith("/option/list/expirations"):
            return web.Response(text=_expiration_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/list/contracts/quote"):
            return web.Response(text=_contracts_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/history/eod"):
            events.append(("history", _history_day(request)))
            return web.Response(text=_eod_csv(EXPIRATION), content_type="text/csv")
        return web.Response(status=404, text="NO_IMPL")

    async def _run() -> None:
        """Load three sessions oldest first.

        Returns:
            None.
        """
        runner, base_url = await _serve(handler)
        try:
            await _load_range(
                base_url=base_url,
                store=store,
                start=EARLY,
                end=LATE,
                lock=tmp_path / "oldest.lock",
                order=ORDER_OLDEST,
            )
        finally:
            await runner.cleanup()

    asyncio.run(_run())
    assert [day for name, day in events if name == "history"] == ["20240102", "20240103", "20240104"]
    assert [day for name, day in events if name == "plan"] == ["2024-01-02", "2024-01-03", "2024-01-04"]


def test_resume_skips_finished_sessions_and_a_rerun_makes_no_requests(tmp_path: Path) -> None:
    """A finished window makes no requests. A later run loads failed and unplanned sessions only."""
    hits: list[str] = []
    resumed: list[str] = []
    store = MemoryProgressStore()

    async def handler(request: web.Request) -> web.Response:
        """Record every request and return an EOD row.

        Args:
            request: Terminal request.

        Returns:
            CSV, or 404.
        """
        hits.append(f"{request.path}?{_history_day(request)}")
        if request.path.endswith("/option/list/expirations"):
            return web.Response(text=_expiration_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/list/contracts/quote"):
            return web.Response(text=_contracts_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/history/eod"):
            return web.Response(text=_eod_csv(EXPIRATION), content_type="text/csv")
        return web.Response(status=404, text="NO_IMPL")

    async def _run() -> None:
        """Load three days, rerun them, then load a failed day and a new day.

        Returns:
            None.
        """
        runner, base_url = await _serve(handler)
        try:
            await _load_range(
                base_url=base_url,
                store=store,
                start=EARLY,
                end=LATE,
                lock=tmp_path / "resume.lock",
            )
            finished = len(hits)
            assert finished > 0
            await _load_range(
                base_url=base_url,
                store=store,
                start=EARLY,
                end=LATE,
                lock=tmp_path / "resume.lock",
            )
            assert len(hits) == finished
            store.mark(_eod_job(EARLY), FAILED, 0, error="needs a retry")
            before = len(hits)
            await _load_range(
                base_url=base_url,
                store=store,
                start=EARLY,
                end=UNPLANNED,
                lock=tmp_path / "resume.lock",
            )
            resumed.extend(hit.split("?", 1)[1] for hit in hits[before:] if "/option/history/eod?" in hit)
        finally:
            await runner.cleanup()

    asyncio.run(_run())
    assert resumed == ["20240105", "20240102"]


def test_failed_job_stores_sanitized_error_and_a_retry_clears_it(tmp_path: Path) -> None:
    """A terminal failure is stored without the DSN, and success clears it."""
    store = MemoryProgressStore()
    state = {"fail": True}

    async def handler(request: web.Request) -> web.Response:
        """Fail the first EOD request with a DSN in the body, then succeed.

        Args:
            request: Terminal request.

        Returns:
            An error or CSV.
        """
        if request.path.endswith("/option/list/expirations"):
            return web.Response(text=_expiration_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/list/contracts/quote"):
            return web.Response(text=_contracts_csv([EXPIRATION]), content_type="text/csv")
        if request.path.endswith("/option/history/eod"):
            if state["fail"]:
                state["fail"] = False
                return web.Response(status=473, text=SECRET_BODY)
            return web.Response(text=_eod_csv(EXPIRATION), content_type="text/csv")
        return web.Response(status=404, text="NO_IMPL")

    async def _run() -> None:
        """Fail one job, then load it successfully.

        Returns:
            None.
        """
        runner, base_url = await _serve(handler)
        try:
            failed = await run_backfill(
                start=LATE,
                end=LATE,
                api_base_url=base_url,
                database_url=None,
                datasets=["eod"],
                lock_path=tmp_path / "error.lock",
                queue=store,
                use_pool=False,
                writer=_writer,
            )
            assert failed.jobs_failed == 1
            stored = store.failure_text(_eod_job(LATE))
            assert stored is not None
            assert "secret" not in stored
            assert "postgresql://" not in stored
            assert "473" in stored
            recovered = await run_backfill(
                start=LATE,
                end=LATE,
                api_base_url=base_url,
                database_url=None,
                datasets=["eod"],
                lock_path=tmp_path / "error.lock",
                queue=store,
                use_pool=False,
                writer=_writer,
            )
            assert recovered.jobs_failed == 0
            assert store.failure_text(_eod_job(LATE)) is None
        finally:
            await runner.cleanup()

    asyncio.run(_run())


@pytest.mark.parametrize("field", ["max_dte", "near_dte", "weekly_dte", "standard_dte", "roll_in_dte"])
def test_backfill_rejects_negative_windows_before_the_terminal(tmp_path: Path, field: str) -> None:
    """A negative cap or window raises before any socket is opened."""
    bounds: dict[str, int | None] = {
        "max_dte": None,
        "near_dte": 40,
        "weekly_dte": 50,
        "standard_dte": 183,
        "roll_in_dte": 220,
    }
    bounds[field] = -1
    near_dte = bounds["near_dte"]
    weekly_dte = bounds["weekly_dte"]
    standard_dte = bounds["standard_dte"]
    roll_in_dte = bounds["roll_in_dte"]
    assert near_dte is not None
    assert weekly_dte is not None
    assert standard_dte is not None
    assert roll_in_dte is not None

    async def _run() -> None:
        """Call the backfill with one illegal bound.

        Returns:
            None.
        """
        with pytest.raises(PlanRangeError):
            await run_backfill(
                start=EARLY,
                end=LATE,
                api_base_url="http://127.0.0.1:9/v3",
                database_url=None,
                datasets=["eod"],
                max_dte=bounds["max_dte"],
                near_dte=near_dte,
                weekly_dte=weekly_dte,
                standard_dte=standard_dte,
                roll_in_dte=roll_in_dte,
                lock_path=tmp_path / "bounds.lock",
                queue=MemoryProgressStore(),
                use_pool=False,
                writer=_writer,
            )

    asyncio.run(_run())


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--max-dte", "-1"),
        ("--near-dte", "-1"),
        ("--weekly-dte", "-1"),
        ("--standard-dte", "-1"),
        ("--roll-in-dte", "-1"),
    ],
)
def test_plan_rejects_negative_windows_before_fetch(monkeypatch: pytest.MonkeyPatch, flag: str, value: str) -> None:
    """``theta plan`` validates the windows before it asks for expirations."""
    from curator.thetadata import planner

    calls = {"n": 0}

    def fetch(api_base_url: str) -> list[date]:
        """Count a fetch that must not happen.

        Args:
            api_base_url: Unused base URL.

        Returns:
            No expirations.
        """
        del api_base_url
        calls["n"] += 1
        return []

    monkeypatch.setattr(planner, "fetch_spxw_expirations", fetch)
    result = CliRunner().invoke(
        app,
        ["theta", "plan", "--start", "2024-01-02", "--end", "2024-01-04", flag, value],
        env={"THETADATA_DATABASE_URL": ""},
    )
    assert result.exit_code == 1
    assert calls["n"] == 0
    assert "must be >= 0" in (result.stderr or "")
    assert "secret" not in (result.stderr or "")
