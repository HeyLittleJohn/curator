"""Bounded exponential backoff for transient ThetaData errors.

Non-429 retries use full jitter, drawn from zero through the ceiling, so a
short disconnect does not line up across workers. HTTP 429 uses equal jitter,
drawn from half the ceiling through the ceiling, so a rate limit is not
retried immediately.
"""

from __future__ import annotations

import random
from collections.abc import Callable


def backoff_delay(
    attempt: int,
    base: float,
    cap: float,
    uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    """Return a retry delay in seconds.

    The ceiling doubles on each attempt and never exceeds ``cap``. Full jitter
    draws uniformly from zero through that ceiling so retries do not line up.

    Args:
        attempt: Zero-based retry index. The first retry is 0.
        base: Delay ceiling for the first retry, in seconds.
        cap: Maximum ceiling, in seconds.
        uniform: Random source. Tests pass a stub. Production uses
            ``random.uniform``.

    Returns:
        A delay in ``[0, min(cap, base * 2**attempt)]``.
    """
    if attempt < 0:
        raise ValueError("retry attempt must be >= 0")
    if base < 0 or cap < 0:
        raise ValueError("backoff base and cap must be >= 0")
    ceiling = min(cap, base * (2**attempt))
    if ceiling == 0:
        return 0.0
    return uniform(0.0, ceiling)


def equal_jitter_delay(
    attempt: int,
    base: float,
    cap: float,
    uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    """Return a rate-limit retry delay in seconds.

    The ceiling doubles on each attempt and never exceeds ``cap``. Equal jitter
    draws from half of that ceiling through the ceiling, so the wait stays
    inside the cap and does not collapse to zero.

    Args:
        attempt: Zero-based retry index. The first retry is 0.
        base: Delay ceiling for the first retry, in seconds.
        cap: Maximum ceiling, in seconds.
        uniform: Random source. Tests pass a stub. Production uses
            ``random.uniform``.

    Returns:
        A delay in ``[ceiling / 2, ceiling]``, where
        ``ceiling = min(cap, base * 2**attempt)``. Zero when the ceiling is zero.

    Raises:
        ValueError: ``attempt``, ``base``, or ``cap`` is negative.
    """
    if attempt < 0:
        raise ValueError("retry attempt must be >= 0")
    if base < 0 or cap < 0:
        raise ValueError("backoff base and cap must be >= 0")
    ceiling = min(cap, base * (2**attempt))
    if ceiling == 0:
        return 0.0
    low = ceiling / 2.0
    if low == ceiling:
        return ceiling
    return uniform(low, ceiling)
