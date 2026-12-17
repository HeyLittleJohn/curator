"""Picklable SPXW plan jobs.

A job is one dataset, one NYSE session, and one listed expiration. Intraday
datasets carry a single bar length. Daily open interest and EOD leave the
interval empty because those requests cover the full strike chain.

A bulk job still uses one progress key. ``expiration`` is the latest expiration
the request covers, and ``covered`` lists every expiration that response is
allowed to keep. ``covered`` is null for a per-expiration job. Workers claim
these records from ``theta.progress``. The dataclass is a top-level type so
``aiomultiprocess`` can pickle it into a worker process.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

SYMBOL_SPXW = "SPXW"

DATASET_QUOTES = "quotes"
DATASET_OHLC = "ohlc"
DATASET_GREEKS_FIRST_ORDER = "greeks_first_order"
DATASET_OPEN_INTEREST = "open_interest"
DATASET_EOD = "eod"

DATASETS_INTRADAY: tuple[str, ...] = (
    DATASET_QUOTES,
    DATASET_OHLC,
    DATASET_GREEKS_FIRST_ORDER,
)
DATASETS_DAILY: tuple[str, ...] = (
    DATASET_OPEN_INTEREST,
    DATASET_EOD,
)
DATASETS: tuple[str, ...] = DATASETS_INTRADAY + DATASETS_DAILY
DATASET_NAMES = frozenset(DATASETS)


@dataclass(frozen=True)
class PlanJob:
    """One download unit for the ThetaData worker pool.

    Args:
        dataset: ``quotes``, ``ohlc``, ``greeks_first_order``, ``open_interest``, or ``eod``.
        trade_date: NYSE session, including half days.
        expiration: Listed expiration with calendar DTE of at least 0.
        interval_s: Bar length in seconds, or ``None`` for a daily dataset.
        symbol: Underlying. This planner builds ``SPXW`` jobs.
        calendar_dte: Calendar days from ``trade_date`` to ``expiration``.
        listed_strikes: Strikes from ``option/list/strikes`` for this expiration,
            when the parent already fetched them. ``None`` means the worker
            should list them. An empty tuple means the terminal had no strikes.
            Not part of the progress identity.
        listed_chains: Strike lists the parent already fetched, one pair per
            expiration. A bulk job carries every covered expiration so the
            worker does not list them again. ``None`` means nothing was attached.
            Not part of the progress identity.
        covered: Expirations kept from one ``expiration=*`` response. ``None``
            requests this job's expiration only. The progress key stays
            ``(dataset, trade_date, expiration)``, and ``expiration`` is the
            latest date in ``covered``.
    """

    dataset: str
    trade_date: date
    expiration: date
    interval_s: int | None
    symbol: str = SYMBOL_SPXW
    calendar_dte: int = 0
    listed_strikes: tuple[Decimal, ...] | None = field(default=None, compare=False, hash=False)
    listed_chains: tuple[tuple[date, tuple[Decimal, ...]], ...] | None = field(default=None, compare=False, hash=False)
    covered: tuple[date, ...] | None = None

    def key(self) -> tuple[str, date, date]:
        """Return the progress-table identity.

        Returns:
            ``(dataset, trade_date, expiration)``.
        """
        return (self.dataset, self.trade_date, self.expiration)


def encode_covered(covered: tuple[date, ...] | None) -> str | None:
    """Encode covered expirations for ``theta.progress.covered``.

    Args:
        covered: Expirations one bulk request will keep, or ``None`` for a
            single-expiration job.

    Returns:
        Comma-separated ISO dates, sorted, or ``None``.
    """
    if not covered:
        return None
    return ",".join(day.isoformat() for day in sorted(set(covered)))


def decode_covered(value: object) -> tuple[date, ...] | None:
    """Decode ``theta.progress.covered``.

    Args:
        value: Stored text, or ``None``.

    Returns:
        Sorted expiration dates, or ``None`` when the row is per expiration.

    Raises:
        ValueError: The text is not a list of ISO dates.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return tuple(sorted(date.fromisoformat(part) for part in text.split(",")))
