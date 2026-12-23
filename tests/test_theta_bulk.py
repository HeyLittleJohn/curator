"""Bulk expiration=* planning and streaming. Synthetic rows only.

Nothing here opens Postgres, VS3D, or Theta Terminal.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import cast

import pytest

from curator.thetadata.backfill import _with_strikes
from curator.thetadata.client.endpoints import validate_chain_request
from curator.thetadata.client.errors import ThetaDataRequestError
from curator.thetadata.client.history_parse import ParsedEod, ParsedQuote
from curator.thetadata.client.http import ThetaDataClient, _history_params
from curator.thetadata.client.rows import OptionRight
from curator.thetadata.config import Settings
from curator.thetadata.jobs import DATASET_EOD, DATASET_QUOTES, PlanJob
from curator.thetadata.mapping import PendingFact
from curator.thetadata.planner import run_plan
from curator.thetadata.progress import FAILED, MemoryProgressStore, StoredJob
from curator.thetadata.stream_job import RequestMeter, stream_fact_batches

DAY = date(2022, 5, 16)
DTE_0 = date(2022, 5, 16)
DTE_1 = date(2022, 5, 17)
ALSO_NEAR = date(2022, 5, 18)
DTE_3 = date(2022, 5, 19)
NEAR = date(2022, 5, 20)
DTE_5 = date(2022, 5, 21)
FAR = date(2022, 6, 17)
LATER = date(2022, 7, 15)


def test_bulk_switches_default_off() -> None:
    """Fifteen-minute quotes, OHLC, and greeks stay per expiration unless configured."""
    assert Settings.model_fields["bulk_15m_quotes"].default is False
    assert Settings.model_fields["bulk_15m_ohlc"].default is False
    assert Settings.model_fields["bulk_15m_greeks"].default is False
    result = run_plan([FAR, LATER], DAY, DAY, datasets=["quotes", "ohlc", "greeks_first_order"])
    assert len(result.jobs) == 6
    assert all(job.covered is None for job in result.jobs)
    assert result.counts.expirations == 2


def test_eod_and_open_interest_share_one_request() -> None:
    """Daily datasets coalesce. One expiration, and one-minute quotes, do not."""
    single = run_plan([NEAR], DAY, DAY, datasets=["eod"])
    assert len(single.jobs) == 1
    assert single.jobs[0].covered is None

    both = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod", "open_interest", "quotes"])
    eod = [job for job in both.jobs if job.dataset == "eod"]
    interest = [job for job in both.jobs if job.dataset == "open_interest"]
    quotes = [job for job in both.jobs if job.dataset == "quotes"]
    assert len(eod) == 1
    assert eod[0].expiration == FAR
    assert eod[0].covered == (NEAR, FAR)
    assert len(interest) == 1
    assert interest[0].covered == (NEAR, FAR)
    assert {job.expiration for job in quotes} == {NEAR, FAR}
    assert all(job.covered is None for job in quotes)
    assert both.counts.expirations == 2


def test_fifteen_minute_bulk_is_per_dataset_and_skips_one_minute() -> None:
    """A 900-second switch does not pull the 60-second chain into expiration=*."""
    near = run_plan(
        [ALSO_NEAR, NEAR],
        DAY,
        DAY,
        datasets=["quotes"],
        bulk_15m={"quotes": True, "ohlc": False, "greeks_first_order": False},
        bulk_1m_quotes=False,
    )
    assert len(near.jobs) == 2
    assert all(job.covered is None and job.interval_s == 60 for job in near.jobs)

    far = run_plan(
        [FAR, LATER],
        DAY,
        DAY,
        datasets=["quotes", "ohlc", "greeks_first_order"],
        bulk_15m={"quotes": True, "ohlc": False, "greeks_first_order": False},
    )
    quotes = [job for job in far.jobs if job.dataset == "quotes"]
    others = [job for job in far.jobs if job.dataset != "quotes"]
    assert len(quotes) == 1
    assert quotes[0].expiration == LATER
    assert quotes[0].covered == (FAR, LATER)
    assert quotes[0].interval_s == 900
    assert len(others) == 4
    assert all(job.covered is None for job in others)


def test_finished_per_expiration_rows_are_not_redone() -> None:
    """A queue that already finished each expiration stays that way."""
    store = MemoryProgressStore()
    jobs = (
        PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=NEAR, interval_s=None, calendar_dte=4),
        PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=FAR, interval_s=None, calendar_dte=32),
    )
    store.sync(jobs)
    for job in jobs:
        store.mark(job, "done", 3)
    result = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    assert result.jobs == ()
    assert result.counts.skipped_done == 2
    stored = store.stored_jobs(start=DAY, end=DAY, datasets=["eod"])
    assert {(row.expiration, row.status, row.covered) for row in stored} == {
        (NEAR, "done", None),
        (FAR, "done", None),
    }


def test_partial_progress_keeps_the_unfinished_expiration() -> None:
    """A done expiration is not requested again when its neighbor is still pending."""
    store = MemoryProgressStore()
    done = PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=NEAR, interval_s=None, calendar_dte=4)
    pending = PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=FAR, interval_s=None, calendar_dte=32)
    store.sync((done, pending))
    store.mark(done, "done", 2)
    result = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    assert [(job.expiration, job.covered) for job in result.jobs] == [(FAR, None)]
    assert result.counts.skipped_done == 1
    stored = store.stored_jobs(start=DAY, end=DAY, datasets=["eod"])
    assert {(row.expiration, row.status) for row in stored} == {(NEAR, "done"), (FAR, "pending")}


def test_open_per_expiration_rows_become_one_bulk_row() -> None:
    """Pending and failed rows are replaced, and the failure text moves to the lead key."""
    store = MemoryProgressStore()
    near = PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=NEAR, interval_s=None, calendar_dte=4)
    far = PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=FAR, interval_s=None, calendar_dte=32)
    store.sync((near, far))
    store.mark(near, FAILED, 0, error="read timeout")
    result = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    assert len(result.jobs) == 1
    bulk = result.jobs[0]
    assert bulk.expiration == FAR
    assert bulk.covered == (NEAR, FAR)
    stored = store.stored_jobs(start=DAY, end=DAY, datasets=["eod"])
    assert len(stored) == 1
    assert stored[0].expiration == FAR
    assert stored[0].covered == (NEAR, FAR)
    assert stored[0].status == "pending"
    assert store.failure_text(bulk) is None


def test_failed_bulk_row_keeps_coverage_when_requeued() -> None:
    """Requeue clears the error and leaves the covered expirations in place."""
    store = MemoryProgressStore()
    first = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    bulk = first.jobs[0]
    store.mark(bulk, FAILED, 0, error="read timeout")
    assert store.failure_text(bulk) == "read timeout"
    second = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    assert second.counts.requeued_failed == 1
    assert second.jobs[0].covered == (NEAR, FAR)
    assert store.failure_text(second.jobs[0]) is None
    stored = store.stored_jobs(start=DAY, end=DAY, datasets=["eod"])
    assert len(stored) == 1
    assert stored[0].covered == (NEAR, FAR)


def test_new_expiration_is_not_hidden_by_a_finished_bulk_row() -> None:
    """An expiration that was not in the finished request gets its own job."""
    store = MemoryProgressStore()
    first = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    store.mark(first.jobs[0], "done", 4)
    second = run_plan([NEAR, FAR, LATER], DAY, DAY, datasets=["eod"], queue=store)
    assert [(job.expiration, job.covered) for job in second.jobs] == [(LATER, None)]
    assert second.counts.skipped_done == 1
    stored = store.stored_jobs(start=DAY, end=DAY, datasets=["eod"])
    assert {(row.expiration, row.status, row.covered) for row in stored} == {
        (FAR, "done", (NEAR, FAR)),
        (LATER, "pending", None),
    }


def test_claim_order_stays_newest_first() -> None:
    """Newest session first, then the shorter bar. Bulk EOD keeps the latest expiration."""
    store = MemoryProgressStore()
    run_plan([NEAR, FAR], DAY, date(2022, 5, 17), datasets=["eod", "quotes"], queue=store, materialize=False)
    claimed = store.claim(20)
    keys = [(job.trade_date, job.expiration, job.dataset, job.interval_s) for job in claimed]
    newest = date(2022, 5, 17)
    assert keys[0] == (newest, NEAR, "quotes", 60)
    assert keys[1] == (newest, FAR, "quotes", 900)
    assert keys[2] == (newest, FAR, "eod", None)
    assert [key[0] for key in keys[:3]] == [newest, newest, newest]
    eod = [job for job in claimed if job.dataset == "eod"]
    assert {job.expiration for job in eod} == {FAR}
    assert all(job.covered == (NEAR, FAR) for job in eod)


def _stored(store: MemoryProgressStore, dataset: str) -> list[StoredJob]:
    """Return stored rows for one dataset on the shared session.

    Args:
        store: Progress queue.
        dataset: Dataset name.

    Returns:
        The stored rows.
    """
    return store.stored_jobs(start=DAY, end=DAY, datasets=[dataset])


def _no_overlap(rows: Sequence[StoredJob]) -> None:
    """Assert no expiration is claimed by two progress rows.

    Args:
        rows: Stored rows for one dataset and session.

    Returns:
        None.
    """
    seen: list[date] = []
    for row in rows:
        seen.extend(row.covered or (row.expiration,))
    assert len(seen) == len(set(seen))


def test_turning_bulk_off_expands_an_open_bulk_row() -> None:
    """An open 15-minute bulk row becomes per-expiration jobs when the flag is off."""
    store = MemoryProgressStore()
    enabled = {"quotes": True, "ohlc": False, "greeks_first_order": False}
    disabled = {"quotes": False, "ohlc": False, "greeks_first_order": False}
    first = run_plan([FAR, LATER], DAY, DAY, datasets=["quotes"], queue=store, bulk_15m=enabled)
    assert first.jobs[0].covered == (FAR, LATER)
    second = run_plan([FAR, LATER], DAY, DAY, datasets=["quotes"], queue=store, bulk_15m=disabled)
    assert [job.covered for job in second.jobs] == [None, None]
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (FAR, "pending", None),
        (LATER, "pending", None),
    }
    _no_overlap(rows)


def test_single_expiration_replan_preserves_the_open_bulk_remainder() -> None:
    """A one-expiration plan does not insert a second row for a date the bulk row covers."""
    store = MemoryProgressStore()
    run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    result = run_plan([NEAR], DAY, DAY, datasets=["eod"], queue=store)
    rows = _stored(store, "eod")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (NEAR, "pending", None),
        (FAR, "pending", None),
    }
    assert {job.expiration for job in result.jobs} == {NEAR, FAR}
    _no_overlap(rows)


def test_open_bulk_beside_finished_work_does_not_overlap() -> None:
    """A done expiration stays done, and the open bulk row is expanded instead of kept."""
    store = MemoryProgressStore()
    run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    later = PlanJob(dataset=DATASET_EOD, trade_date=DAY, expiration=LATER, interval_s=None, calendar_dte=60)
    store.sync((later,))
    store.mark(later, "done", 1)
    run_plan([NEAR, FAR, LATER], DAY, DAY, datasets=["eod"], queue=store)
    rows = _stored(store, "eod")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (NEAR, "pending", None),
        (FAR, "pending", None),
        (LATER, "done", None),
    }
    _no_overlap(rows)


def test_narrower_plan_keeps_expirations_outside_the_new_bulk_row() -> None:
    """Dropping an expiration from the plan leaves it queued on its own."""
    store = MemoryProgressStore()
    run_plan([NEAR, FAR, LATER], DAY, DAY, datasets=["eod"], queue=store)
    run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    rows = _stored(store, "eod")
    by_expiration = {row.expiration: row for row in rows}
    assert by_expiration[FAR].covered == (NEAR, FAR)
    assert by_expiration[LATER].covered is None
    assert by_expiration[LATER].status == "pending"
    assert NEAR not in by_expiration
    _no_overlap(rows)


def test_finished_bulk_row_survives_a_narrower_plan() -> None:
    """A done bulk row is not rewritten when a later plan names one of its expirations."""
    store = MemoryProgressStore()
    first = run_plan([NEAR, FAR], DAY, DAY, datasets=["eod"], queue=store)
    store.mark(first.jobs[0], "done", 4)
    result = run_plan([NEAR], DAY, DAY, datasets=["eod"], queue=store)
    assert result.jobs == ()
    rows = _stored(store, "eod")
    assert [(row.expiration, row.status, row.covered) for row in rows] == [(FAR, "done", (NEAR, FAR))]


def test_running_bulk_row_stays_when_the_flag_turns_off() -> None:
    """A worker already running a bulk request is not replaced by per-expiration rows."""
    store = MemoryProgressStore()
    enabled = {"quotes": True, "ohlc": False, "greeks_first_order": False}
    disabled = {"quotes": False, "ohlc": False, "greeks_first_order": False}
    first = run_plan([FAR, LATER], DAY, DAY, datasets=["quotes"], queue=store, bulk_15m=enabled)
    store.mark(first.jobs[0], "running", 0)
    result = run_plan([FAR, LATER], DAY, DAY, datasets=["quotes"], queue=store, bulk_15m=disabled)
    assert result.jobs == ()
    rows = _stored(store, "quotes")
    assert [(row.expiration, row.status, row.covered) for row in rows] == [(LATER, "running", (FAR, LATER))]


class _StrikeCache:
    """Parent client whose strike cache is already filled."""

    def cached_strikes(self, symbol: str, expiration: date) -> tuple[Decimal, ...] | None:
        """Return the chain for one expiration.

        Args:
            symbol: Underlying. Unused.
            expiration: Expiration to look up.

        Returns:
            The cached strikes.
        """
        del symbol
        return {NEAR: (Decimal("100"),), FAR: (Decimal("200"),)}[expiration]


def test_with_strikes_copies_every_covered_chain() -> None:
    """A bulk job carries the parent's strike list for each covered expiration."""
    job = PlanJob(
        dataset=DATASET_QUOTES,
        trade_date=DAY,
        expiration=FAR,
        interval_s=900,
        calendar_dte=32,
        covered=(NEAR, FAR),
    )
    bound = _with_strikes(job, cast(ThetaDataClient, _StrikeCache()), 1)
    assert bound.listed_strikes == (Decimal("200"),)
    assert dict(bound.listed_chains or ()) == {NEAR: (Decimal("100"),), FAR: (Decimal("200"),)}


def test_prefetched_chains_are_not_listed_again() -> None:
    """A worker uses the attached chains and does not call option/list/strikes."""
    rows = [
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:30:00", "1.00"),
        _quote(NEAR, "100", OptionRight.PUT, "2022-05-16T09:30:00", "1.20"),
        _quote(FAR, "200", OptionRight.CALL, "2022-05-16T09:30:00", "2.00"),
        _quote(FAR, "200", OptionRight.PUT, "2022-05-16T09:30:00", "2.20"),
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:45:00", "1.50"),
        _quote(FAR, "200", OptionRight.CALL, "2022-05-16T09:45:00", "2.50"),
    ]
    client = _Chain(rows)
    job = PlanJob(
        dataset=DATASET_QUOTES,
        trade_date=DAY,
        expiration=FAR,
        interval_s=900,
        calendar_dte=32,
        covered=(NEAR, FAR),
        listed_strikes=(Decimal("200"),),
        listed_chains=((NEAR, (Decimal("100"),)), (FAR, (Decimal("200"),))),
    )

    async def _run() -> list[PendingFact]:
        found: list[PendingFact] = []
        async for batch in stream_fact_batches(cast(ThetaDataClient, client), job, 0, 50, RequestMeter()):
            found.extend(batch)
        return found

    facts = asyncio.run(_run())
    assert client.events == [("history", "*")]
    assert client.max_dtes == [None]
    assert {(fact.contract.expiration, fact.contract.strike) for fact in facts} == {
        (NEAR, Decimal("100")),
        (FAR, Decimal("200")),
    }


class _Strike:
    """One listed strike from the fake terminal."""

    def __init__(self, strike: Decimal) -> None:
        """Store the strike.

        Args:
            strike: Listed strike.
        """
        self.strike = strike


class _Chain:
    """Fake client that lists two chains and streams a mixed quote body."""

    def __init__(self, rows: list[ParsedQuote]) -> None:
        """Store the history rows.

        Args:
            rows: Rows the history call yields, including one outside the window.
        """
        self.rows = rows
        self.events: list[tuple[str, date | str]] = []
        self.max_dtes: list[int | None] = []

    def cached_strikes(self, symbol: str, expiration: date) -> None:
        """Report that nothing is cached.

        Args:
            symbol: Underlying. Unused.
            expiration: Expiration. Unused.

        Returns:
            None.
        """
        del symbol, expiration
        return None

    async def list_strikes(self, symbol: str, expiration: date) -> AsyncIterator[_Strike]:
        """Yield the chain for one expiration.

        Args:
            symbol: Underlying. Unused.
            expiration: Expiration being listed.

        Yields:
            The strikes that expiration is allowed to keep.
        """
        del symbol
        self.events.append(("list", expiration))
        strikes = {NEAR: (Decimal("100"),), FAR: (Decimal("200"),)}
        for strike in strikes[expiration]:
            yield _Strike(strike)

    def iter_quotes(
        self,
        symbol: str,
        expiration: date | str,
        *,
        session_date: date | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        strike: Decimal | None = None,
        right: str | None = None,
        interval: str = "15m",
        max_dte: int | None = None,
        response_format: str = "csv",
    ) -> AsyncIterator[ParsedQuote]:
        """Record the history expiration and yield the prepared rows.

        Args:
            symbol: Underlying. Unused.
            expiration: Query expiration. A bulk job passes ``*``.
            session_date: Session. Unused.
            start_date: Range start. Unused.
            end_date: Range end. Unused.
            strike: Strike filter. Unused.
            right: Right filter. Unused.
            interval: Bar size. Unused.
            max_dte: Optional DTE cap recorded for assertions.
            response_format: Body format. Unused.

        Returns:
            An async iterator of the prepared rows.
        """
        del symbol, session_date, start_date, end_date, strike, right, interval, response_format
        self.events.append(("history", expiration))
        self.max_dtes.append(max_dte)

        async def _rows() -> AsyncIterator[ParsedQuote]:
            for row in self.rows:
                yield row

        return _rows()


def _quote(expiration: date, strike: str, right: OptionRight, stamp: str, bid: str) -> ParsedQuote:
    """Build one synthetic quote.

    Args:
        expiration: Contract expiration.
        strike: Strike text.
        right: Call or put.
        stamp: Naive timestamp.
        bid: Bid text. The ask is one tenth higher.

    Returns:
        The slot row.
    """
    price = Decimal(bid)
    return ParsedQuote(
        symbol="SPXW",
        expiration=expiration,
        strike=Decimal(strike),
        right=right,
        timestamp=datetime.fromisoformat(stamp),
        bid=price,
        ask=price + Decimal("0.10"),
    )


def test_bulk_quote_windows_each_expiration_and_filters_the_rest() -> None:
    """expiration=* is listed per expiration before the history call, then filtered."""
    outside = date(2022, 8, 19)
    rows = [
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:30:00", "1.00"),
        _quote(NEAR, "100", OptionRight.PUT, "2022-05-16T09:30:00", "1.20"),
        _quote(FAR, "200", OptionRight.CALL, "2022-05-16T09:30:00", "2.00"),
        _quote(FAR, "200", OptionRight.PUT, "2022-05-16T09:30:00", "2.20"),
        _quote(FAR, "100", OptionRight.CALL, "2022-05-16T09:45:00", "9.00"),
        _quote(outside, "200", OptionRight.CALL, "2022-05-16T09:45:00", "8.00"),
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:45:00", "1.50"),
    ]
    client = _Chain(rows)
    job = PlanJob(
        dataset=DATASET_QUOTES,
        trade_date=DAY,
        expiration=FAR,
        interval_s=900,
        calendar_dte=32,
        covered=(NEAR, FAR),
    )

    async def _run() -> list[PendingFact]:
        found: list[PendingFact] = []
        async for batch in stream_fact_batches(cast(ThetaDataClient, client), job, 0, 50, RequestMeter()):
            found.extend(batch)
        return found

    facts = asyncio.run(_run())
    assert client.events == [("list", NEAR), ("list", FAR), ("history", "*")]
    kept = {(fact.contract.expiration, fact.contract.strike) for fact in facts}
    assert kept == {(NEAR, Decimal("100")), (FAR, Decimal("200"))}


class _Eod:
    """Fake client that returns two EOD rows for the same contract."""

    def __init__(self) -> None:
        """Start with no recorded expiration."""
        self.expiration: date | str | None = None

    def iter_eod(
        self,
        symbol: str,
        expiration: date | str,
        *,
        start_date: date,
        end_date: date,
        strike: Decimal | None = None,
        right: str | None = None,
        response_format: str = "csv",
    ) -> AsyncIterator[ParsedEod]:
        """Yield two closes for one contract.

        Args:
            symbol: Underlying. Unused.
            expiration: Query expiration.
            start_date: Range start. Unused.
            end_date: Range end. Unused.
            strike: Strike filter. Unused.
            right: Right filter. Unused.
            response_format: Body format. Unused.

        Returns:
            An async iterator of two rows.
        """
        del symbol, start_date, end_date, strike, right, response_format
        self.expiration = expiration

        async def _rows() -> AsyncIterator[ParsedEod]:
            for close in ("1.5", "1.7"):
                yield ParsedEod(
                    symbol="SPXW",
                    expiration=FAR,
                    strike=Decimal("5000"),
                    right=OptionRight.CALL,
                    open=Decimal("1"),
                    high=Decimal("2"),
                    low=Decimal("0.5"),
                    close=Decimal(close),
                    volume=4,
                )

        return _rows()


def test_stream_keeps_duplicate_rows_for_the_batch_to_collapse() -> None:
    """The job no longer drops a repeated conflict key before the batch is written."""
    client = _Eod()
    job = PlanJob(
        dataset=DATASET_EOD,
        trade_date=DAY,
        expiration=FAR,
        interval_s=None,
        calendar_dte=32,
        covered=(NEAR, FAR),
    )

    async def _run() -> list[PendingFact]:
        found: list[PendingFact] = []
        async for batch in stream_fact_batches(cast(ThetaDataClient, client), job, None, 50, RequestMeter()):
            found.extend(batch)
        return found

    facts = asyncio.run(_run())
    assert client.expiration == "*"
    assert [fact.values["close"] for fact in facts] == [Decimal("1.5"), Decimal("1.7")]
    assert all(fact.contract.expiration == FAR for fact in facts)


def test_bulk_1m_quotes_default_on_and_consolidates_near_dated_only() -> None:
    """Near-dated 1m quotes coalesce by default; OHLC, greeks, and 15m stay separate."""
    assert Settings.model_fields["bulk_1m_quotes"].default is True
    expirations = [DTE_0, DTE_1, ALSO_NEAR, DTE_3, NEAR, DTE_5, FAR]
    result = run_plan(
        expirations,
        DAY,
        DAY,
        datasets=["quotes", "ohlc", "greeks_first_order"],
    )
    quotes_1m = [job for job in result.jobs if job.dataset == "quotes" and job.interval_s == 60]
    quotes_15m = [job for job in result.jobs if job.dataset == "quotes" and job.interval_s == 900]
    ohlc_1m = [job for job in result.jobs if job.dataset == "ohlc" and job.interval_s == 60]
    greeks_1m = [job for job in result.jobs if job.dataset == "greeks_first_order" and job.interval_s == 60]
    assert len(quotes_1m) == 1
    assert quotes_1m[0].expiration == DTE_5
    assert quotes_1m[0].covered == (DTE_0, DTE_1, ALSO_NEAR, DTE_3, NEAR, DTE_5)
    assert len(quotes_15m) == 1
    assert quotes_15m[0].expiration == FAR
    assert quotes_15m[0].covered is None
    assert len(ohlc_1m) == 6
    assert all(job.covered is None for job in ohlc_1m)
    assert len(greeks_1m) == 6
    assert all(job.covered is None for job in greeks_1m)
    assert result.counts.expirations == 7


def test_bulk_1m_quotes_single_pending_stays_per_expiration() -> None:
    """A single near-dated 1m quote expiration keeps a per-expiration job."""
    fresh = run_plan([NEAR, FAR], DAY, DAY, datasets=["quotes"])
    near_fresh = [job for job in fresh.jobs if job.interval_s == 60]
    assert len(near_fresh) == 1
    assert near_fresh[0].expiration == NEAR
    assert near_fresh[0].covered is None

    store = MemoryProgressStore()
    done = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_0, interval_s=60, calendar_dte=0)
    empty = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_1, interval_s=60, calendar_dte=1)
    pending = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=NEAR, interval_s=60, calendar_dte=4)
    store.sync((done, empty, pending))
    store.mark(done, "done", 10)
    store.mark(empty, "empty", 0)
    resumed = run_plan([DTE_0, DTE_1, NEAR], DAY, DAY, datasets=["quotes"], queue=store)
    assert [(job.expiration, job.covered) for job in resumed.jobs] == [(NEAR, None)]
    assert resumed.counts.skipped_done == 1
    assert resumed.counts.skipped_empty == 1
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (DTE_0, "done", None),
        (DTE_1, "empty", None),
        (NEAR, "pending", None),
    }


def test_bulk_1m_quotes_partial_resume_coalesces_remaining_open_expirations() -> None:
    """Done and empty single-expiration rows stay put while remaining open ones coalesce."""
    store = MemoryProgressStore()
    done = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_0, interval_s=60, calendar_dte=0)
    empty = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=ALSO_NEAR, interval_s=60, calendar_dte=2)
    open_a = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_1, interval_s=60, calendar_dte=1)
    open_b = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_3, interval_s=60, calendar_dte=3)
    store.sync((done, empty, open_a, open_b))
    store.mark(done, "done", 12)
    store.mark(empty, "empty", 0)
    store.mark(open_b, FAILED, 0, error="read timeout")

    first = run_plan([DTE_0, DTE_1, ALSO_NEAR, DTE_3], DAY, DAY, datasets=["quotes"], queue=store)
    assert [(job.expiration, job.covered) for job in first.jobs] == [(DTE_3, (DTE_1, DTE_3))]
    assert first.counts.skipped_done == 1
    assert first.counts.skipped_empty == 1
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (DTE_0, "done", None),
        (ALSO_NEAR, "empty", None),
        (DTE_3, "pending", (DTE_1, DTE_3)),
    }
    _no_overlap(rows)

    second = run_plan([DTE_0, DTE_1, ALSO_NEAR, DTE_3], DAY, DAY, datasets=["quotes"], queue=store)
    assert [(job.expiration, job.covered) for job in second.jobs] == [(DTE_3, (DTE_1, DTE_3))]
    assert second.counts.writes == 0


def test_bulk_1m_quotes_open_bulk_beside_new_done_row_shrinks_without_overlap() -> None:
    """A direct done row overlapping an open 1m bulk row keeps done and shrinks covered."""
    store = MemoryProgressStore()
    run_plan([DTE_0, DTE_1, DTE_3], DAY, DAY, datasets=["quotes"], queue=store)
    done = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_0, interval_s=60, calendar_dte=0)
    store.sync((done,))
    store.mark(done, "done", 5)

    resumed = run_plan([DTE_0, DTE_1, DTE_3], DAY, DAY, datasets=["quotes"], queue=store)
    assert [(job.expiration, job.covered) for job in resumed.jobs] == [(DTE_3, (DTE_1, DTE_3))]
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (DTE_0, "done", None),
        (DTE_3, "pending", (DTE_1, DTE_3)),
    }
    _no_overlap(rows)

    done_one = PlanJob(dataset=DATASET_QUOTES, trade_date=DAY, expiration=DTE_1, interval_s=60, calendar_dte=1)
    store.sync((done_one,))
    store.mark(done_one, "done", 6)
    final = run_plan([DTE_0, DTE_1, DTE_3], DAY, DAY, datasets=["quotes"], queue=store)
    assert [(job.expiration, job.covered) for job in final.jobs] == [(DTE_3, None)]
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (DTE_0, "done", None),
        (DTE_1, "done", None),
        (DTE_3, "pending", None),
    }
    _no_overlap(rows)


def test_turning_bulk_1m_quotes_off_expands_open_bulk_row() -> None:
    """Setting bulk_1m_quotes=False splits an open 1m bulk row back per expiration."""
    store = MemoryProgressStore()
    first = run_plan([ALSO_NEAR, NEAR], DAY, DAY, datasets=["quotes"], queue=store, bulk_1m_quotes=True)
    assert first.jobs[0].covered == (ALSO_NEAR, NEAR)
    second = run_plan([ALSO_NEAR, NEAR], DAY, DAY, datasets=["quotes"], queue=store, bulk_1m_quotes=False)
    assert [(job.expiration, job.covered) for job in second.jobs] == [(ALSO_NEAR, None), (NEAR, None)]
    rows = _stored(store, "quotes")
    assert {(row.expiration, row.status, row.covered) for row in rows} == {
        (ALSO_NEAR, "pending", None),
        (NEAR, "pending", None),
    }
    _no_overlap(rows)


def test_bulk_1m_quotes_streams_with_tight_max_dte_and_filters_scope_and_strikes() -> None:
    """Bulk 1m quote job sends expiration=* with max_dte and drops out-of-scope rows."""
    rows = [
        _quote(DTE_1, "100", OptionRight.CALL, "2022-05-16T09:30:00", "1.00"),
        _quote(DTE_1, "100", OptionRight.PUT, "2022-05-16T09:30:00", "1.20"),
        _quote(DTE_3, "200", OptionRight.CALL, "2022-05-16T09:30:00", "2.00"),
        _quote(DTE_3, "200", OptionRight.PUT, "2022-05-16T09:30:00", "2.20"),
        # Completed expiration between DTE_1 and DTE_3 returned by max_dte=3 must be filtered out.
        _quote(ALSO_NEAR, "100", OptionRight.CALL, "2022-05-16T09:30:00", "5.00"),
        _quote(ALSO_NEAR, "100", OptionRight.CALL, "2022-05-16T09:31:00", "5.50"),
        # Farther expiration outside covered must be filtered out.
        _quote(NEAR, "200", OptionRight.CALL, "2022-05-16T09:31:00", "6.00"),
        # Out-of-window strike on covered expiration must be filtered out.
        _quote(DTE_3, "100", OptionRight.CALL, "2022-05-16T09:31:00", "9.00"),
        _quote(DTE_1, "100", OptionRight.CALL, "2022-05-16T09:31:00", "1.50"),
        _quote(DTE_3, "200", OptionRight.CALL, "2022-05-16T09:31:00", "2.50"),
    ]
    client = _Chain(rows)
    job = PlanJob(
        dataset=DATASET_QUOTES,
        trade_date=DAY,
        expiration=DTE_3,
        interval_s=60,
        calendar_dte=3,
        covered=(DTE_1, DTE_3),
        listed_strikes=(Decimal("200"),),
        listed_chains=((DTE_1, (Decimal("100"),)), (DTE_3, (Decimal("200"),))),
    )

    async def _run() -> list[PendingFact]:
        found: list[PendingFact] = []
        async for batch in stream_fact_batches(cast(ThetaDataClient, client), job, 0, 50, RequestMeter()):
            found.extend(batch)
        return found

    facts = asyncio.run(_run())
    assert client.events == [("history", "*")]
    assert client.max_dtes == [3]
    assert {(fact.contract.expiration, fact.contract.strike) for fact in facts} == {
        (DTE_1, Decimal("100")),
        (DTE_3, Decimal("200")),
    }


def test_single_1m_quote_omits_max_dte() -> None:
    """A single-expiration 1m quote job keeps an explicit expiration and no max_dte."""
    rows = [
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:30:00", "1.00"),
        _quote(NEAR, "100", OptionRight.PUT, "2022-05-16T09:30:00", "1.20"),
        _quote(NEAR, "100", OptionRight.CALL, "2022-05-16T09:31:00", "1.50"),
    ]
    client = _Chain(rows)
    job = PlanJob(
        dataset=DATASET_QUOTES,
        trade_date=DAY,
        expiration=NEAR,
        interval_s=60,
        calendar_dte=4,
        listed_strikes=(Decimal("100"),),
    )

    async def _run() -> list[PendingFact]:
        found: list[PendingFact] = []
        async for batch in stream_fact_batches(cast(ThetaDataClient, client), job, 0, 50, RequestMeter()):
            found.extend(batch)
        return found

    facts = asyncio.run(_run())
    assert client.events == [("history", NEAR)]
    assert client.max_dtes == [None]
    assert {(fact.contract.expiration, fact.contract.strike) for fact in facts} == {(NEAR, Decimal("100"))}


def test_history_params_and_validation_for_max_dte() -> None:
    """max_dte is formatted as a non-negative integer query param and rejected otherwise."""
    params = _history_params(
        "SPXW",
        "*",
        session_date=DAY,
        start_date=None,
        end_date=None,
        strike=None,
        right="both",
        interval="1m",
        max_dte=5,
    )
    assert params["max_dte"] == "5"
    validate_chain_request("option/history/quote", params)

    omitted = _history_params(
        "SPXW",
        NEAR,
        session_date=DAY,
        start_date=None,
        end_date=None,
        strike=None,
        right="both",
        interval="1m",
    )
    assert "max_dte" not in omitted

    with pytest.raises(ThetaDataRequestError):
        _history_params(
            "SPXW",
            "*",
            session_date=DAY,
            start_date=None,
            end_date=None,
            strike=None,
            right="both",
            interval="1m",
            max_dte=-1,
        )
    with pytest.raises(ThetaDataRequestError):
        _history_params(
            "SPXW",
            "*",
            session_date=DAY,
            start_date=None,
            end_date=None,
            strike=None,
            right="both",
            interval="1m",
            max_dte=True,
        )
    with pytest.raises(ThetaDataRequestError):
        validate_chain_request(
            "option/history/quote",
            {"symbol": "SPXW", "expiration": "*", "date": "20220516", "interval": "1m", "max_dte": "-1"},
        )
    with pytest.raises(ThetaDataRequestError):
        validate_chain_request(
            "option/history/quote",
            {"symbol": "SPXW", "expiration": "*", "date": "20220516", "interval": "1m", "max_dte": "abc"},
        )
    with pytest.raises(ThetaDataRequestError):
        validate_chain_request(
            "option/history/quote",
            {"symbol": "SPXW", "expiration": "*", "date": "20220516", "interval": "1m", "max_dte": "٥"},
        )
