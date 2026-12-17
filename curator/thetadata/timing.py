"""Per-job stage timings for one ThetaData load.

The meter is a context variable so the HTTP client, the reader, and the
database writer on the same task can add to it without threading a new
argument through the stream. A task that does not set a meter records nothing.
"""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass


@dataclass
class StageMeter:
    """Seconds spent in each stage of one job.

    Args:
        http_wait_s: Waiting to take an account-wide HTTP slot.
        http_s: Reading the response body while the slot is held.
        parse_s: Turning the body into rows after the slot is released.
        db_s: Writing batches to Postgres.
        idle_s: Waiting on the bounded batch queue because the writer is behind.
    """

    http_wait_s: float = 0.0
    http_s: float = 0.0
    parse_s: float = 0.0
    db_s: float = 0.0
    idle_s: float = 0.0


stage_meter: ContextVar[StageMeter | None] = ContextVar("theta_stage_meter", default=None)


def add_stage(name: str, seconds: float) -> None:
    """Add ``seconds`` to one field of the current meter, if a job set one.

    Args:
        name: ``http_wait_s``, ``http_s``, ``parse_s``, ``db_s``, or ``idle_s``.
        seconds: Elapsed time. Zero and negative values are ignored.

    Returns:
        None.
    """
    if seconds <= 0:
        return
    meter = stage_meter.get()
    if meter is None:
        return
    current = getattr(meter, name)
    setattr(meter, name, current + seconds)
