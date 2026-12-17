"""History CSV parsing. Synthetic bodies only. Nothing contacts ThetaData."""

from __future__ import annotations

import csv
import time
from collections.abc import Callable
from datetime import date
from decimal import Decimal

import pytest
from pydantic import BaseModel

from curator.thetadata.client.history_parse import (
    _CACHE_LIMIT,
    ParsedEod,
    ParsedGreeks,
    ParsedQuote,
    _ParseCache,
    parse_history_lines,
)
from curator.thetadata.client.rows import EodRow, GreeksRow, QuoteRow
from curator.thetadata.client.stream import split_csv_cells

_ROWS = 8_000


def _legacy_quotes(payload: bytes) -> list[QuoteRow]:
    """Parse quote CSV the way the client did before the slot parser.

    Args:
        payload: Full CSV body, header included.

    Returns:
        Pydantic rows. Blank cells are dropped before validation.
    """
    pending = bytearray()
    lines: list[str] = []
    offset = 0
    step = 128
    while offset < len(payload):
        pending.extend(payload[offset : offset + step])
        offset += step
        while True:
            newline = pending.find(b"\n")
            if newline < 0:
                break
            raw = bytes(pending[:newline]).decode("utf-8").strip("\r").strip()
            del pending[: newline + 1]
            if raw:
                lines.append(raw)
    if pending:
        raw = pending.decode("utf-8").strip("\r").strip()
        if raw:
            lines.append(raw)
    header: list[str] | None = None
    found: list[QuoteRow] = []
    for line in lines:
        cells = next(csv.reader((line,)))
        if header is None:
            header = cells
            continue
        record = {header[index]: cells[index] for index in range(len(header)) if index < len(cells) and cells[index]}
        found.append(QuoteRow.model_validate(record))
    return found


def _quote_body(rows: int) -> str:
    """Build a synthetic quote chain.

    Args:
        rows: Data rows to write.

    Returns:
        CSV text with a header.
    """
    lines = ["symbol,expiration,strike,right,timestamp,bid,ask,bid_size,ask_size"]
    for index in range(rows):
        strike = 4000 + (index % 50)
        lines.append(f"SPXW,20240119,{strike},CALL,2024-01-19T09:30:00.000,{index % 7}.00,{(index % 7) + 1}.10,1,2")
    return "\n".join(lines) + "\n"


def _same(model: BaseModel, parsed: object, names: tuple[str, ...]) -> None:
    """Assert a slot row matches the Pydantic row on the given fields.

    Args:
        model: Validated Pydantic row.
        parsed: Slot row.
        names: Attribute names to compare.

    Returns:
        None.
    """
    for name in names:
        assert getattr(parsed, name) == getattr(model, name)


def test_history_csv_matches_the_validated_models() -> None:
    """Slot rows keep the same values as model_validate, including messy cells."""
    quote_csv = (
        "symbol,expiration,strike,right,timestamp,bid,ask,bid_size\n"
        'SPXW,20240119,5000,CALL,2024-01-19T09:30:00.000,"1.00",1.10,\n'
        "SPXW,2024-01-19,5000.5,P,2024-01-19T09:31:00,2,2.2,3\n"
    )
    quotes = parse_history_lines(iter(quote_csv.splitlines()), QuoteRow)
    assert isinstance(quotes[0], ParsedQuote)
    assert quotes[0].expiration == date(2024, 1, 19)
    assert quotes[0].bid == Decimal("1.00")
    assert quotes[0].bid_size is None
    assert quotes[1].right.value == "PUT"
    assert quotes[1].strike == Decimal("5000.5")
    validated = QuoteRow.model_validate(
        {
            "symbol": "SPXW",
            "expiration": "20240119",
            "strike": "5000",
            "right": "CALL",
            "timestamp": "2024-01-19T09:30:00.000",
            "bid": "1.00",
            "ask": "1.10",
        }
    )
    _same(validated, quotes[0], ("symbol", "expiration", "strike", "right", "timestamp", "bid", "ask", "bid_size"))

    greek_csv = (
        "symbol,expiration,strike,right,timestamp,delta,lambda,implied_vol,underlying_price\n"
        "SPXW,20240119,5000,C,2024-01-19T09:30:00.000,0.5,1.25,0.2,5100.25\n"
    )
    greeks = parse_history_lines(iter(greek_csv.splitlines()), GreeksRow)
    assert isinstance(greeks[0], ParsedGreeks)
    greek = GreeksRow.model_validate(
        {
            "symbol": "SPXW",
            "expiration": "20240119",
            "strike": "5000",
            "right": "C",
            "timestamp": "2024-01-19T09:30:00.000",
            "delta": "0.5",
            "lambda": "1.25",
            "implied_vol": "0.2",
            "underlying_price": "5100.25",
        }
    )
    assert greeks[0].lambda_ == Decimal("1.25")
    assert greeks[0].bid is None
    _same(
        greek,
        greeks[0],
        ("expiration", "right", "delta", "lambda_", "implied_vol", "underlying_price", "timestamp"),
    )

    eod_csv = "symbol,expiration,strike,right,open,high,low,close,volume\nSPXW,20240119,5000,P,1,2,0.5,1.5,9\n"
    eod = parse_history_lines(iter(eod_csv.splitlines()), EodRow)
    assert isinstance(eod[0], ParsedEod)
    assert eod[0].close == Decimal("1.5")
    assert eod[0].created is None
    assert eod[0].bid is None
    assert split_csv_cells('SPXW,"5,000",CALL') == ["SPXW", "5,000", "CALL"]


def test_bad_decimal_raises_value_error_and_the_cache_is_bounded() -> None:
    """A non-numeric cell fails the parse, and unique decimals do not grow without limit."""
    text = "symbol,expiration,strike,right,timestamp,bid,ask\nSPXW,20240119,5000,CALL,2024-01-19T09:30:00,nope,1\n"
    with pytest.raises(ValueError, match="decimal"):
        parse_history_lines(iter(text.splitlines()), QuoteRow)
    cache = _ParseCache()
    for index in range(_CACHE_LIMIT + 25):
        cache.decimal(str(index))
        cache.integer(str(index))
    assert len(cache.decimals) == _CACHE_LIMIT
    assert len(cache.ints) == _CACHE_LIMIT
    assert cache.decimal("0") == Decimal("0")
    assert cache.decimal(str(_CACHE_LIMIT + 10)) == Decimal(_CACHE_LIMIT + 10)


def test_slot_parser_is_faster_than_the_line_slice_and_model_path() -> None:
    """The slot parser beats the old slice, csv.reader, dict, and model path."""
    text = _quote_body(_ROWS)
    payload = text.encode()
    lines = text.splitlines()

    def _fast() -> list[ParsedQuote]:
        return [row for row in parse_history_lines(iter(lines), QuoteRow) if isinstance(row, ParsedQuote)]

    def _slow() -> list[QuoteRow]:
        return _legacy_quotes(payload)

    fast_rows = _fast()
    slow_rows = _slow()
    assert len(fast_rows) == _ROWS
    assert len(slow_rows) == _ROWS
    assert fast_rows[0].bid == slow_rows[0].bid
    assert fast_rows[-1].strike == slow_rows[-1].strike
    assert fast_rows[-1].timestamp == slow_rows[-1].timestamp

    def _best(run: Callable[[], object]) -> float:
        """Return the fastest of three runs.

        Args:
            run: Callable to time.

        Returns:
            The smallest elapsed seconds.
        """
        samples: list[float] = []
        for _ in range(3):
            started = time.perf_counter()
            run()
            samples.append(time.perf_counter() - started)
        return min(samples)

    slow = _best(_slow)
    fast = _best(_fast)
    assert fast > 0
    assert slow / fast >= 2, f"slot parser {fast:.4f}s was not 2x faster than {slow:.4f}s"
