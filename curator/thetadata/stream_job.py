"""Stream one plan job into fact batches.

Intraday jobs with a finite strike range list the chain, then stream history
at the job's interval. The open bar is held only until its timestamp changes,
which bounds memory to one bar of the chain plus the insert batch. A bulk job
asks for ``expiration=*`` and solves ATM separately for each expiration. Daily
open interest and EOD ignore the strike window and stream the full chain. An
unlimited strike range does the same.

A 472 from the terminal is an empty job, not a failure. The request meter
counts each list or history call once. A cached strike list is not a call.
Client retries are not extra counts.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from curator.thetadata.client.history_parse import (
    ParsedEod,
    ParsedGreeks,
    ParsedOhlc,
    ParsedOpenInterest,
    ParsedQuote,
)
from curator.thetadata.client.http import ThetaDataClient
from curator.thetadata.client.rows import EodRow, GreeksRow, OhlcRow, OpenInterestRow, QuoteRow
from curator.thetadata.config import INTERVAL_1M_SECONDS
from curator.thetadata.exceptions import ThetaDataNoDataError
from curator.thetadata.identity import calendar_dte, normalize_symbol, parse_strike
from curator.thetadata.jobs import DATASET_QUOTES, DATASETS_INTRADAY, PlanJob
from curator.thetadata.mapping import LoadError, PendingFact, map_fact, theta_interval
from curator.thetadata.window import PricedRow, open_premium, select_strike_window

RowT = (
    QuoteRow
    | OhlcRow
    | GreeksRow
    | OpenInterestRow
    | EodRow
    | ParsedQuote
    | ParsedOhlc
    | ParsedGreeks
    | ParsedOpenInterest
    | ParsedEod
)


@dataclass
class RequestMeter:
    """Logical terminal requests started for one piece of work.

    Args:
        count: List and history calls. A retry inside the client is the same call.
    """

    count: int = 0


async def stream_fact_batches(
    client: ThetaDataClient,
    job: PlanJob,
    strike_range: int | None,
    batch_size: int,
    meter: RequestMeter,
) -> AsyncIterator[list[PendingFact]]:
    """Stream a job as insert batches after the strike window.

    Args:
        client: Open Options Standard client. Calls take the shared request slot.
        job: One dataset, session, and expiration.
        strike_range: Strikes on each side of ATM. ``None`` keeps the full chain.
            Ignored for open interest and EOD.
        batch_size: Maximum facts yielded together.
        meter: Incremented once per list or history request.

    Yields:
        Fact batches. Nothing is yielded when the terminal has no rows or the
        window drops every row.

    Raises:
        LoadError: ``batch_size`` is below 1, or a row cannot be mapped.
        ThetaDataClientError: The terminal fails for a reason other than no data.
    """
    if batch_size < 1:
        raise LoadError("batch_size must be >= 1")
    if job.dataset in DATASETS_INTRADAY and strike_range is not None:
        strikes = await _strike_map(client, job, meter)
        if any(strikes.values()):
            async for batch in _windowed(client, job, strikes, strike_range, batch_size, meter):
                yield batch
            return
    async for batch in _unfiltered(client, job, batch_size, meter):
        yield batch


async def _strike_map(
    client: ThetaDataClient,
    job: PlanJob,
    meter: RequestMeter,
) -> dict[date, list[Decimal]]:
    """List the chain for every expiration this job will window.

    Args:
        client: Open client.
        job: Intraday job. A bulk job lists each covered expiration.
        meter: Request counter. A cached chain is not a call.

    Returns:
        Expiration to its listed strikes. An empty list means the terminal
        had no chain, and the loader keeps every strike of that expiration.
    """
    expirations = job.covered if job.covered else (job.expiration,)
    found: dict[date, list[Decimal]] = {}
    for expiration in expirations:
        found[expiration] = await _strikes_for(client, job, expiration, meter)
    return found


async def _strikes_for(
    client: ThetaDataClient,
    job: PlanJob,
    expiration: date,
    meter: RequestMeter,
) -> list[Decimal]:
    """Read the listed chain for one expiration.

    Args:
        client: Open client.
        job: Job that may already carry the lead expiration's chain.
        expiration: Expiration to list.
        meter: Request counter.

    Returns:
        Unique strikes. Empty when the terminal has no chain.
    """
    attached = _attached_strikes(job, expiration)
    if attached is not None:
        return [parse_strike(strike) for strike in attached]
    cached = client.cached_strikes(job.symbol, expiration)
    if cached is not None:
        return [parse_strike(strike) for strike in cached]
    meter.count += 1
    found: list[Decimal] = []
    try:
        async for row in client.list_strikes(job.symbol, expiration):
            found.append(parse_strike(row.strike))
    except ThetaDataNoDataError:
        return []
    return found


def _attached_strikes(job: PlanJob, expiration: date) -> tuple[Decimal, ...] | None:
    """Return a strike list the parent already fetched.

    Args:
        job: Job that may carry ``listed_chains`` or the lead's ``listed_strikes``.
        expiration: Expiration to look up.

    Returns:
        The attached strikes, including an empty tuple when the terminal had
        no chain. ``None`` when this expiration was not attached.
    """
    if job.listed_chains is not None:
        for listed, strikes in job.listed_chains:
            if listed == expiration:
                return strikes
    if job.listed_strikes is not None and expiration == job.expiration:
        return job.listed_strikes
    return None


def _request_expiration(job: PlanJob) -> date | str:
    """Return the expiration query value for one job.

    Args:
        job: Plan job. A covered job asks for every expiration on that session.

    Returns:
        ``*`` or the job expiration.
    """
    if job.covered:
        return "*"
    return job.expiration


def _request_max_dte(job: PlanJob) -> int | None:
    """Return ``max_dte`` for a bulk 1-minute quote job.

    ThetaData evaluates ``max_dte`` as inclusive full calendar days, matching
    ``calendar_dte``. Setting it to the farthest covered expiration keeps
    ``expiration=*`` from pulling the rest of the chain.

    Args:
        job: Plan job about to be requested.

    Returns:
        Farthest covered calendar DTE for bulk 1-minute quotes, or ``None``
        for single-expiration, 15-minute, and non-quote jobs.
    """
    if job.dataset != DATASET_QUOTES or not job.covered or job.interval_s != INTERVAL_1M_SECONDS:
        return None
    return max(calendar_dte(job.trade_date, expiration) for expiration in job.covered)


def _history(client: ThetaDataClient, job: PlanJob) -> AsyncIterator[RowT]:
    """Open the history stream for one job.

    Args:
        client: Open client.
        job: Dataset, expiration, and bar length.

    Returns:
        The client's async iterator. The caller counts the request.

    Raises:
        LoadError: An intraday job has no bar length.
    """
    if job.dataset == "quotes":
        return client.iter_quotes(
            job.symbol,
            _request_expiration(job),
            session_date=job.trade_date,
            right="both",
            interval=theta_interval(_require_interval(job)),
            max_dte=_request_max_dte(job),
        )
    if job.dataset == "ohlc":
        return client.iter_ohlc(
            job.symbol,
            _request_expiration(job),
            session_date=job.trade_date,
            right="both",
            interval=theta_interval(_require_interval(job)),
        )
    if job.dataset == "greeks_first_order":
        return client.iter_greeks(
            job.symbol,
            _request_expiration(job),
            session_date=job.trade_date,
            right="both",
            interval=theta_interval(_require_interval(job)),
        )
    if job.dataset == "open_interest":
        return client.iter_open_interest(
            job.symbol,
            _request_expiration(job),
            session_date=job.trade_date,
            right="both",
        )
    if job.dataset == "eod":
        return client.iter_eod(
            job.symbol,
            _request_expiration(job),
            start_date=job.trade_date,
            end_date=job.trade_date,
            right="both",
        )
    raise LoadError("unknown dataset")


def _require_interval(job: PlanJob) -> int:
    """Return the job bar length.

    Args:
        job: Intraday job.

    Returns:
        A positive bar length in seconds.

    Raises:
        LoadError: The job has no bar length.
    """
    if job.interval_s is None:
        raise LoadError("intraday job is missing its bar length")
    return job.interval_s


async def _rows(client: ThetaDataClient, job: PlanJob, meter: RequestMeter) -> AsyncIterator[RowT]:
    """Yield history rows, treating no-data as an empty stream.

    Args:
        client: Open client.
        job: Job to request.
        meter: Request counter.

    Yields:
        Parsed rows. A 472 yields nothing.
    """
    meter.count += 1
    try:
        async for row in _history(client, job):
            yield row
    except ThetaDataNoDataError:
        return


def _scope(job: PlanJob) -> frozenset[date] | None:
    """Return the expirations a bulk job may keep.

    Args:
        job: Job being loaded.

    Returns:
        The covered expirations, or ``None`` when the job is one expiration.
    """
    if job.covered:
        return frozenset(job.covered)
    return None


def _in_scope(job: PlanJob, row: RowT, scope: frozenset[date] | None) -> bool:
    """Return whether a row belongs to this job's contract family.

    Args:
        job: Job being loaded.
        row: One history row.
        scope: Covered expirations for a bulk job. ``None`` matches the job
            expiration only.

    Returns:
        True when the symbol matches and the expiration is in scope.
    """
    try:
        symbol = normalize_symbol(row.symbol)
    except ValueError:
        return False
    if symbol != job.symbol:
        return False
    if scope is not None:
        return row.expiration in scope
    return row.expiration == job.expiration


def _as_priced(row: RowT) -> PricedRow:
    """Return an intraday row.

    Args:
        row: History row.

    Returns:
        The same row when it is a quote, bar, or greek.

    Raises:
        LoadError: A daily row arrived on an intraday job.
    """
    if isinstance(row, (QuoteRow, ParsedQuote, OhlcRow, ParsedOhlc, GreeksRow, ParsedGreeks)):
        return row
    raise LoadError("intraday job returned a daily row")


def _strike_of(row: RowT) -> Decimal:
    """Return the row strike at scale 3.

    Args:
        row: History row.

    Returns:
        The quantized strike.

    Raises:
        LoadError: The strike is not an exact positive thousandth.
    """
    try:
        return parse_strike(row.strike)
    except (TypeError, ValueError) as exc:
        raise LoadError("row strike is not usable") from exc


def _append(batch: list[PendingFact], job: PlanJob, row: RowT) -> None:
    """Append a mapped row.

    Duplicate conflict keys inside one batch are collapsed when the batch is
    written. A key that appears again in a later batch updates the same row.
    The upsert stays idempotent, so the job does not keep a set of every key
    it has already emitted.

    Args:
        batch: Batch being filled.
        job: Job being loaded.
        row: In-scope row.

    Returns:
        None.
    """
    batch.append(map_fact(job, row))


async def _unfiltered(
    client: ThetaDataClient,
    job: PlanJob,
    batch_size: int,
    meter: RequestMeter,
) -> AsyncIterator[list[PendingFact]]:
    """Stream every in-scope row.

    Args:
        client: Open client.
        job: Daily job, or an intraday job with an unlimited strike range.
        batch_size: Maximum facts per batch.
        meter: Request counter.

    Yields:
        Fact batches.
    """
    batch: list[PendingFact] = []
    scope = _scope(job)
    async for row in _rows(client, job, meter):
        if not _in_scope(job, row, scope):
            continue
        _append(batch, job, row)
        if len(batch) >= batch_size:
            yield batch
            batch = []
    if batch:
        yield batch


def _solve(listed: list[Decimal], held: list[PricedRow], strike_range: int) -> frozenset[Decimal]:
    """Solve the strike window from the open bar.

    Args:
        listed: Chain from ``option/list/strikes``.
        held: Rows from the first timestamp.
        strike_range: Strikes on each side of ATM.

    Returns:
        Strikes to store.
    """
    anchor: list[tuple[Decimal, str, Decimal]] = []
    for row in held:
        premium = open_premium(row)
        if premium is None:
            continue
        anchor.append((_strike_of(row), row.right.value.lower(), premium))
    return select_strike_window(listed, anchor, strike_range).strikes


class _ExpirationWindow:
    """Open-bar hold for one expiration.

    ATM is solved from that expiration's own first timestamp, not from the
    first timestamp of a mixed ``expiration=*`` response.
    """

    def __init__(self, listed: list[Decimal], strike_range: int) -> None:
        """Store the chain and the window width.

        Args:
            listed: Strikes from ``option/list/strikes``. Non-empty.
            strike_range: Strikes on each side of ATM.
        """
        self._listed = listed
        self._strike_range = strike_range
        self._window: frozenset[Decimal] | None = None
        self._held: list[PricedRow] = []
        self._first: datetime | None = None

    def push(self, row: PricedRow) -> list[PricedRow]:
        """Accept one later row and return any rows now ready to store.

        Args:
            row: In-scope priced row for this expiration.

        Returns:
            Rows whose strike is inside the window. Empty while the open bar
            is still being collected.
        """
        if self._window is None and (self._first is None or row.timestamp == self._first):
            self._first = row.timestamp
            self._held.append(row)
            return []
        ready: list[PricedRow] = []
        if self._window is None:
            self._window = _solve(self._listed, self._held, self._strike_range)
            ready.extend(held for held in self._held if _strike_of(held) in self._window)
            self._held = []
        if self._window is not None and _strike_of(row) in self._window:
            ready.append(row)
        return ready

    def finish(self) -> list[PricedRow]:
        """Solve a chain whose response never left the open bar.

        Returns:
            Open-bar rows inside the window.
        """
        if not self._held:
            return []
        self._window = _solve(self._listed, self._held, self._strike_range)
        ready = [held for held in self._held if _strike_of(held) in self._window]
        self._held = []
        return ready


def _fill(
    batch: list[PendingFact],
    job: PlanJob,
    rows: list[PricedRow],
    batch_size: int,
) -> tuple[list[list[PendingFact]], list[PendingFact]]:
    """Append rows and split off full batches.

    Args:
        batch: Batch being filled. Mutated until it fills, then replaced.
        job: Job being loaded.
        rows: Rows ready to store.
        batch_size: Maximum facts per batch.

    Returns:
        Full batches, and the batch that still has room.
    """
    filled: list[list[PendingFact]] = []
    for row in rows:
        _append(batch, job, row)
        if len(batch) >= batch_size:
            filled.append(batch)
            batch = []
    return filled, batch


async def _windowed(
    client: ThetaDataClient,
    job: PlanJob,
    strikes: dict[date, list[Decimal]],
    strike_range: int,
    batch_size: int,
    meter: RequestMeter,
) -> AsyncIterator[list[PendingFact]]:
    """Stream an intraday job and drop strikes outside each expiration's window.

    Args:
        client: Open client.
        job: Quote, OHLC, or greeks job. A bulk job windows each covered expiration.
        strikes: Listed chain per expiration. An empty chain keeps every strike
            of that expiration.
        strike_range: Strikes on each side of ATM.
        batch_size: Maximum facts per batch.
        meter: Request counter.

    Yields:
        Fact batches containing only window strikes.
    """
    scope = _scope(job)
    windows: dict[date, _ExpirationWindow | None] = {}
    batch: list[PendingFact] = []
    async for row in _rows(client, job, meter):
        if not _in_scope(job, row, scope):
            continue
        priced = _as_priced(row)
        expiration = priced.expiration
        if expiration not in windows:
            listed = strikes.get(expiration, [])
            windows[expiration] = _ExpirationWindow(listed, strike_range) if listed else None
        window = windows[expiration]
        if window is None:
            ready = [priced]
        else:
            ready = window.push(priced)
        filled, batch = _fill(batch, job, ready, batch_size)
        for full in filled:
            yield full
    for window in windows.values():
        if window is None:
            continue
        filled, batch = _fill(batch, job, window.finish(), batch_size)
        for full in filled:
            yield full
    if batch:
        yield batch
