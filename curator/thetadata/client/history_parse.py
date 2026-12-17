"""Parse Options Standard history CSV into slot rows.

The hot path does not build a ``csv.reader``, a dict, or a Pydantic model
for each line. List endpoints stay on the validated models; they are small.
A quoted field still goes through ``csv.reader`` for that line only.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from curator.thetadata.client.rows import (
    EodRow,
    GreeksRow,
    OhlcRow,
    OpenInterestRow,
    OptionRight,
    QuoteRow,
)
from curator.thetadata.client.stream import split_csv_cells

HistoryModel = type[QuoteRow] | type[OhlcRow] | type[GreeksRow] | type[OpenInterestRow] | type[EodRow]


@dataclass(frozen=True, slots=True)
class ParsedQuote:
    """One NBBO quote parsed without Pydantic."""

    symbol: str
    expiration: date
    strike: Decimal
    right: OptionRight
    timestamp: datetime
    bid: Decimal
    ask: Decimal
    bid_size: int | None = None
    bid_exchange: int | None = None
    bid_condition: int | None = None
    ask_size: int | None = None
    ask_exchange: int | None = None
    ask_condition: int | None = None


@dataclass(frozen=True, slots=True)
class ParsedOhlc:
    """One OHLC bar parsed without Pydantic."""

    symbol: str
    expiration: date
    strike: Decimal
    right: OptionRight
    timestamp: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    count: int | None = None
    vwap: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ParsedGreeks:
    """One first-order greek row parsed without Pydantic."""

    symbol: str
    expiration: date
    strike: Decimal
    right: OptionRight
    timestamp: datetime
    bid: Decimal | None = None
    ask: Decimal | None = None
    delta: Decimal | None = None
    gamma: Decimal | None = None
    theta: Decimal | None = None
    vega: Decimal | None = None
    rho: Decimal | None = None
    epsilon: Decimal | None = None
    lambda_: Decimal | None = None
    implied_vol: Decimal | None = None
    iv_error: Decimal | None = None
    underlying_timestamp: datetime | None = None
    underlying_price: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ParsedOpenInterest:
    """One open-interest print parsed without Pydantic."""

    symbol: str
    expiration: date
    strike: Decimal
    right: OptionRight
    timestamp: datetime
    open_interest: int


@dataclass(frozen=True, slots=True)
class ParsedEod:
    """One end-of-day report parsed without Pydantic."""

    symbol: str
    expiration: date
    strike: Decimal
    right: OptionRight
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    count: int | None = None
    created: datetime | None = None
    last_trade: datetime | None = None
    bid_size: int | None = None
    bid_exchange: int | None = None
    bid: Decimal | None = None
    bid_condition: int | None = None
    ask_size: int | None = None
    ask_exchange: int | None = None
    ask: Decimal | None = None
    ask_condition: int | None = None


ParsedHistory = ParsedQuote | ParsedOhlc | ParsedGreeks | ParsedOpenInterest | ParsedEod
PricedHistory = QuoteRow | ParsedQuote | OhlcRow | ParsedOhlc | GreeksRow | ParsedGreeks
QUOTE_TYPES: tuple[type, ...] = (QuoteRow, ParsedQuote)
OHLC_TYPES: tuple[type, ...] = (OhlcRow, ParsedOhlc)
GREEKS_TYPES: tuple[type, ...] = (GreeksRow, ParsedGreeks)
OPEN_INTEREST_TYPES: tuple[type, ...] = (OpenInterestRow, ParsedOpenInterest)
EOD_TYPES: tuple[type, ...] = (EodRow, ParsedEod)
PRICED_TYPES: tuple[type, ...] = QUOTE_TYPES + OHLC_TYPES + GREEKS_TYPES

_Builder = Callable[[Sequence[str], Mapping[str, int], "_ParseCache"], ParsedHistory]
_CACHE_LIMIT = 4096


class _ParseCache:
    """Reuse repeated cell values inside one response body.

    Decimals and integers are capped. A chain's prices are nearly unique, so
    an uncapped map would retain every cell for the whole body. Dates and
    timestamps repeat across the chain and stay small.
    """

    def __init__(self) -> None:
        """Start empty maps for this body only."""
        self.decimals: dict[str, Decimal] = {}
        self.dates: dict[str, date] = {}
        self.times: dict[str, datetime] = {}
        self.ints: dict[str, int] = {}

    def decimal(self, text: str) -> Decimal:
        """Return the decimal for ``text``, cached for this body.

        Args:
            text: Numeric cell.

        Returns:
            The parsed decimal.
        """
        found = self.decimals.get(text)
        if found is not None:
            return found
        try:
            parsed = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError("history number is not a decimal") from exc
        if len(self.decimals) < _CACHE_LIMIT:
            self.decimals[text] = parsed
        return parsed

    def day(self, text: str) -> date:
        """Return the date for ``text``, cached for this body.

        Args:
            text: ``YYYY-MM-DD`` or ``YYYYMMDD``.

        Returns:
            The calendar date.
        """
        found = self.dates.get(text)
        if found is not None:
            return found
        if len(text) == 8 and text.isdigit():
            parsed = date(int(text[0:4]), int(text[4:6]), int(text[6:8]))
        else:
            parsed = date.fromisoformat(text[:10])
        self.dates[text] = parsed
        return parsed

    def timestamp(self, text: str) -> datetime:
        """Return a naive timestamp for ``text``, cached for this body.

        Args:
            text: Zone-less ISO timestamp.

        Returns:
            The naive timestamp.

        Raises:
            ValueError: The text has a timezone or is not a timestamp.
        """
        found = self.times.get(text)
        if found is not None:
            return found
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is not None:
            raise ValueError("history timestamp has a zone")
        self.times[text] = parsed
        return parsed

    def integer(self, text: str) -> int:
        """Return the integer for ``text``, cached for this body.

        Args:
            text: Integer cell. A trailing ``.0`` is accepted.

        Returns:
            The integer.
        """
        found = self.ints.get(text)
        if found is not None:
            return found
        token = text[:-2] if text.endswith(".0") else text
        parsed = int(token)
        if len(self.ints) < _CACHE_LIMIT:
            self.ints[text] = parsed
        return parsed


def _cell(cells: Sequence[str], index: Mapping[str, int], name: str) -> str | None:
    """Return one stripped cell, or ``None`` when it is missing or blank.

    Args:
        cells: Split CSV cells.
        index: Header name to column index.
        name: Header name.

    Returns:
        The cell text, or ``None``.
    """
    pos = index.get(name)
    if pos is None or pos >= len(cells):
        return None
    text = cells[pos].strip()
    if not text:
        return None
    return text


def _need(cells: Sequence[str], index: Mapping[str, int], name: str) -> str:
    """Return a required cell.

    Args:
        cells: Split CSV cells.
        index: Header name to column index.
        name: Header name.

    Returns:
        The stripped cell.

    Raises:
        ValueError: The column is absent or blank.
    """
    text = _cell(cells, index, name)
    if text is None:
        raise ValueError(f"history row is missing {name}")
    return text


def _right(text: str) -> OptionRight:
    """Normalize a right cell.

    Args:
        text: ``C``, ``P``, ``CALL``, or ``PUT``.

    Returns:
        The option right.

    Raises:
        ValueError: The token is not a call or a put.
    """
    token = text.strip().upper()
    if token in {"C", "CALL"}:
        return OptionRight.CALL
    if token in {"P", "PUT"}:
        return OptionRight.PUT
    raise ValueError("unknown option right")


def _optional_decimal(cells: Sequence[str], index: Mapping[str, int], name: str, cache: _ParseCache) -> Decimal | None:
    """Return an optional decimal cell.

    Args:
        cells: Split CSV cells.
        index: Header index.
        name: Header name.
        cache: Body cache.

    Returns:
        The decimal, or ``None`` when the cell is blank.
    """
    text = _cell(cells, index, name)
    if text is None:
        return None
    return cache.decimal(text)


def _optional_int(cells: Sequence[str], index: Mapping[str, int], name: str, cache: _ParseCache) -> int | None:
    """Return an optional integer cell.

    Args:
        cells: Split CSV cells.
        index: Header index.
        name: Header name.
        cache: Body cache.

    Returns:
        The integer, or ``None`` when the cell is blank.
    """
    text = _cell(cells, index, name)
    if text is None:
        return None
    return cache.integer(text)


def _optional_time(cells: Sequence[str], index: Mapping[str, int], name: str, cache: _ParseCache) -> datetime | None:
    """Return an optional timestamp cell.

    Args:
        cells: Split CSV cells.
        index: Header index.
        name: Header name.
        cache: Body cache.

    Returns:
        The naive timestamp, or ``None`` when the cell is blank.
    """
    text = _cell(cells, index, name)
    if text is None:
        return None
    return cache.timestamp(text)


def _identity(
    cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache
) -> tuple[str, date, Decimal, OptionRight]:
    """Return symbol, expiration, strike, and right.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The contract identity fields.
    """
    return (
        _need(cells, index, "symbol"),
        cache.day(_need(cells, index, "expiration")),
        cache.decimal(_need(cells, index, "strike")),
        _right(_need(cells, index, "right")),
    )


def _build_quote(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> ParsedQuote:
    """Build one quote row.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The slot row.
    """
    symbol, expiration, strike, right = _identity(cells, index, cache)
    return ParsedQuote(
        symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        timestamp=cache.timestamp(_need(cells, index, "timestamp")),
        bid=cache.decimal(_need(cells, index, "bid")),
        ask=cache.decimal(_need(cells, index, "ask")),
        bid_size=_optional_int(cells, index, "bid_size", cache),
        bid_exchange=_optional_int(cells, index, "bid_exchange", cache),
        bid_condition=_optional_int(cells, index, "bid_condition", cache),
        ask_size=_optional_int(cells, index, "ask_size", cache),
        ask_exchange=_optional_int(cells, index, "ask_exchange", cache),
        ask_condition=_optional_int(cells, index, "ask_condition", cache),
    )


def _build_ohlc(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> ParsedOhlc:
    """Build one OHLC row.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The slot row.
    """
    symbol, expiration, strike, right = _identity(cells, index, cache)
    return ParsedOhlc(
        symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        timestamp=cache.timestamp(_need(cells, index, "timestamp")),
        open=cache.decimal(_need(cells, index, "open")),
        high=cache.decimal(_need(cells, index, "high")),
        low=cache.decimal(_need(cells, index, "low")),
        close=cache.decimal(_need(cells, index, "close")),
        volume=cache.integer(_need(cells, index, "volume")),
        count=_optional_int(cells, index, "count", cache),
        vwap=_optional_decimal(cells, index, "vwap", cache),
    )


def _lambda_cell(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> Decimal | None:
    """Return the greek lambda from either header spelling.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The lambda, or ``None`` when both columns are blank.
    """
    value = _optional_decimal(cells, index, "lambda", cache)
    if value is not None:
        return value
    return _optional_decimal(cells, index, "lambda_", cache)


def _build_greeks(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> ParsedGreeks:
    """Build one first-order greek row.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The slot row. Optional greeks stay ``None`` when the column is blank.
    """
    symbol, expiration, strike, right = _identity(cells, index, cache)
    return ParsedGreeks(
        symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        timestamp=cache.timestamp(_need(cells, index, "timestamp")),
        bid=_optional_decimal(cells, index, "bid", cache),
        ask=_optional_decimal(cells, index, "ask", cache),
        delta=_optional_decimal(cells, index, "delta", cache),
        gamma=_optional_decimal(cells, index, "gamma", cache),
        theta=_optional_decimal(cells, index, "theta", cache),
        vega=_optional_decimal(cells, index, "vega", cache),
        rho=_optional_decimal(cells, index, "rho", cache),
        epsilon=_optional_decimal(cells, index, "epsilon", cache),
        lambda_=_lambda_cell(cells, index, cache),
        implied_vol=_optional_decimal(cells, index, "implied_vol", cache),
        iv_error=_optional_decimal(cells, index, "iv_error", cache),
        underlying_timestamp=_optional_time(cells, index, "underlying_timestamp", cache),
        underlying_price=_optional_decimal(cells, index, "underlying_price", cache),
    )


def _build_open_interest(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> ParsedOpenInterest:
    """Build one open-interest row.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The slot row.
    """
    symbol, expiration, strike, right = _identity(cells, index, cache)
    return ParsedOpenInterest(
        symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        timestamp=cache.timestamp(_need(cells, index, "timestamp")),
        open_interest=cache.integer(_need(cells, index, "open_interest")),
    )


def _build_eod(cells: Sequence[str], index: Mapping[str, int], cache: _ParseCache) -> ParsedEod:
    """Build one EOD row.

    Args:
        cells: Split CSV cells.
        index: Header index.
        cache: Body cache.

    Returns:
        The slot row. Optional quote fields stay ``None`` when blank.
    """
    symbol, expiration, strike, right = _identity(cells, index, cache)
    return ParsedEod(
        symbol=symbol,
        expiration=expiration,
        strike=strike,
        right=right,
        open=cache.decimal(_need(cells, index, "open")),
        high=cache.decimal(_need(cells, index, "high")),
        low=cache.decimal(_need(cells, index, "low")),
        close=cache.decimal(_need(cells, index, "close")),
        volume=cache.integer(_need(cells, index, "volume")),
        count=_optional_int(cells, index, "count", cache),
        created=_optional_time(cells, index, "created", cache),
        last_trade=_optional_time(cells, index, "last_trade", cache),
        bid_size=_optional_int(cells, index, "bid_size", cache),
        bid_exchange=_optional_int(cells, index, "bid_exchange", cache),
        bid=_optional_decimal(cells, index, "bid", cache),
        bid_condition=_optional_int(cells, index, "bid_condition", cache),
        ask_size=_optional_int(cells, index, "ask_size", cache),
        ask_exchange=_optional_int(cells, index, "ask_exchange", cache),
        ask=_optional_decimal(cells, index, "ask", cache),
        ask_condition=_optional_int(cells, index, "ask_condition", cache),
    )


_BUILDERS: dict[type, _Builder] = {
    QuoteRow: _build_quote,
    OhlcRow: _build_ohlc,
    GreeksRow: _build_greeks,
    OpenInterestRow: _build_open_interest,
    EodRow: _build_eod,
}


def history_builder(model: type) -> _Builder | None:
    """Return the CSV builder for a history model.

    Args:
        model: Pydantic row class used by the client methods.

    Returns:
        The matching builder, or ``None`` for list endpoints and NDJSON.
    """
    return _BUILDERS.get(model)


def parse_history_lines(lines: Iterator[str], model: type) -> list[ParsedHistory]:
    """Parse a full history CSV body.

    Args:
        lines: Header first, then data rows.
        model: History model selecting the builder.

    Returns:
        One slot row per data line.

    Raises:
        ValueError: ``model`` is not a history dataset, or a row is unusable.
    """
    builder = history_builder(model)
    if builder is None:
        raise ValueError("not a history dataset")
    return list(_parse_lines(lines, builder))


def _parse_lines(lines: Iterator[str], builder: _Builder) -> Iterator[ParsedHistory]:
    """Yield slot rows from CSV lines.

    Args:
        lines: Header first, then data rows.
        builder: Dataset builder.

    Yields:
        One slot row per data line.
    """
    index: dict[str, int] | None = None
    cache = _ParseCache()
    for line in lines:
        cells = split_csv_cells(line)
        if index is None:
            index = {name.strip(): pos for pos, name in enumerate(cells)}
            continue
        yield builder(cells, index, cache)


async def iter_parsed_history(lines: AsyncIterator[str], model: type) -> AsyncIterator[ParsedHistory]:
    """Yield slot rows from an async line stream.

    Args:
        lines: Header first, then data rows.
        model: History model selecting the builder.

    Yields:
        One slot row per data line.

    Raises:
        ValueError: ``model`` is not a history dataset, or a row is unusable.
    """
    builder = history_builder(model)
    if builder is None:
        raise ValueError("not a history dataset")
    index: dict[str, int] | None = None
    cache = _ParseCache()
    async for line in lines:
        cells = split_csv_cells(line)
        if index is None:
            index = {name.strip(): pos for pos, name in enumerate(cells)}
            continue
        yield builder(cells, index, cache)
