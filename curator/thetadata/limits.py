"""Account-wide ThetaData request cap and the per-machine backfill lock.

Theta Terminal allows four concurrent HTTP requests for the whole Options
Standard account. The gate starts at that cap. It is shared across worker
processes and may probe one slot higher only after a window of completions
shows the terminal kept up. A rejected probe, a 429, or a timeout brings the
cap back down. The sustained limit stays at the account cap until a probe
proves headroom.

A separate exclusive lock file stops a second backfill or nightly on this
machine from creating its own gate and doubling the cap. Workers do not
take that lock; the parent holds it for the whole run.
"""

from __future__ import annotations

import asyncio
import errno
import fcntl
import logging
import os
import stat
import threading
import time
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from multiprocessing.sharedctypes import Synchronized, SynchronizedArray
from multiprocessing.synchronize import Condition
from pathlib import Path

from aiomultiprocess.core import get_context

from curator.thetadata.config import (
    ABSOLUTE_CONCURRENCY_CEILING,
    DEFAULT_CONCURRENCY_COOLDOWN,
    DEFAULT_CONCURRENCY_LATENCY_RATIO,
    DEFAULT_CONCURRENCY_WINDOW,
    OPTIONS_STANDARD_CONCURRENCY,
)
from curator.thetadata.exceptions import ThetaDataMachineLockError
from curator.thetadata.timing import add_stage

logger = logging.getLogger(__name__)

ACCOUNT_CONCURRENCY = OPTIONS_STANDARD_CONCURRENCY

_request_slots: AdaptiveGate | None = None
_rate_limit_until: Synchronized[float] | None = None
_lock_depth = 0
_lock_file: int | None = None
_lock_path: Path | None = None


def clamp_concurrency(limit: int) -> int:
    """Return a request cap that stays inside the Options Standard account limit.

    Args:
        limit: Requested number of in-flight HTTP requests.

    Returns:
        ``limit`` when it is between 1 and 4 inclusive.

    Raises:
        ValueError: ``limit`` is below 1 or above 4.
    """
    if limit < 1:
        raise ValueError("ThetaData concurrency must be at least 1")
    if limit > ACCOUNT_CONCURRENCY:
        raise ValueError(
            f"ThetaData concurrency {limit} exceeds the Options Standard account cap of {ACCOUNT_CONCURRENCY}"
        )
    return limit


def reset_request_slots() -> None:
    """Forget this process's handle to the shared request semaphore and cooldown.

    Tests call this between cases. It does not change a semaphore or cooldown
    other processes are already using. The cooldown is cleared too so a rate
    limit recorded in one test cannot delay the next.
    """
    global _request_slots
    _request_slots = None
    reset_rate_limit_cooldown()


def rate_limit_cooldown() -> Synchronized[float]:
    """Return the shared wall-clock deadline for HTTP 429 cooldowns.

    The first call creates a spawn-context value. Later calls in this process
    reuse it. Workers receive the parent's value through the pool initializer
    so every process waits out the same deadline.

    Returns:
        A shared double. Zero means no cooldown is in effect.
    """
    global _rate_limit_until
    if _rate_limit_until is None:
        _rate_limit_until = get_context().Value("d", 0.0)
    return _rate_limit_until


def install_rate_limit_cooldown(cooldown: Synchronized[float]) -> None:
    """Install the parent's 429 cooldown inside a worker process.

    Args:
        cooldown: Shared deadline created in the parent and passed through
            pool initargs. The value is a wall-clock timestamp from ``time.time``.
    """
    global _rate_limit_until
    _rate_limit_until = cooldown


def reset_rate_limit_cooldown() -> None:
    """Forget this process's handle to the shared 429 cooldown.

    Tests call this between cases. It does not change a deadline other
    processes are already using.
    """
    global _rate_limit_until
    _rate_limit_until = None


def rate_limit_deadline() -> float:
    """Return the shared 429 deadline as a wall-clock timestamp.

    Returns:
        Seconds since the epoch. Zero when this process has no cooldown.
    """
    if _rate_limit_until is None:
        return 0.0
    return float(_rate_limit_until.value)


def rate_limit_wait() -> float:
    """Return how long a new request should wait for the shared 429 cooldown.

    Returns:
        Seconds until the shared deadline. Zero when the deadline has passed
        or no cooldown has been recorded.
    """
    remaining = rate_limit_deadline() - time.time()
    if remaining <= 0:
        return 0.0
    return remaining


def note_rate_limit(delay: float) -> float:
    """Push the shared 429 deadline out by ``delay`` seconds.

    A later note only extends the deadline. Workers that have not yet taken a
    request slot wait until this timestamp. The caller still waits its own
    retry delay; this stops the other workers from starting a new request
    during that wait.

    Args:
        delay: Seconds to hold new requests. Zero or negative leaves the
            current deadline unchanged.

    Returns:
        The shared deadline after the update, as a wall-clock timestamp.
    """
    if delay <= 0:
        return rate_limit_deadline()
    target = time.time() + delay
    cooldown = rate_limit_cooldown()
    with cooldown.get_lock():
        current = float(cooldown.value)
        if target > current:
            cooldown.value = target
            return target
        return current


@dataclass(frozen=True)
class AimdState:
    """One adaptive-gate decision's inputs and the cap it is holding.

    Args:
        limit: In-flight HTTP requests allowed right now, including a probe.
        proven: Highest cap a completed window has justified. Starts at the
            account floor. A probe does not raise this until the next window
            shows a higher completion rate.
        floor: Account cap. Latency alone does not step below it.
        ceiling: Highest cap a probe may try.
        baseline_rps: Completed requests per second of the last stable window.
            Zero until the first window finishes.
        baseline_latency: Median HTTP seconds of that same window. Zero until
            the first window finishes.
        probing: True while ``limit`` is one above ``proven`` and the current
            window is the measurement.
        cooldown_until: Monotonic time before which a new probe is refused.
    """

    limit: int
    proven: int
    floor: int
    ceiling: int
    baseline_rps: float
    baseline_latency: float
    probing: bool
    cooldown_until: float


@dataclass(frozen=True)
class AimdDecision:
    """The next gate state and why it changed.

    Args:
        state: Cap, baseline, and cooldown after this decision.
        reason: ``baseline``, ``probe``, ``accept``, ``revert``, ``hold``,
            ``rate_limit``, ``timeout``, or ``latency``.
    """

    state: AimdState
    reason: str


def _median(samples: Sequence[float]) -> float:
    """Return the median of a non-empty latency window.

    Args:
        samples: HTTP durations in seconds.

    Returns:
        The middle value, or the mean of the two middle values. Zero when
        ``samples`` is empty.
    """
    if not samples:
        return 0.0
    ordered = sorted(samples)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2.0


def aimd_on_failure(state: AimdState, *, kind: str, now: float, cooldown_s: float) -> AimdDecision:
    """Cut the cap after a 429 or a timeout and lock out the next probe.

    Args:
        state: Cap before this failure.
        kind: ``rate_limit`` halves the cap. ``timeout`` steps it down by one.
            Either may land below the account floor. The climb back is another
            measured probe.
        now: Monotonic time of the failure.
        cooldown_s: Seconds before another probe is allowed.

    Returns:
        The reduced state. The baseline is cleared so the next window measures
        the new cap instead of comparing it with the old one.

    Raises:
        ValueError: ``kind`` is not ``rate_limit`` or ``timeout``.
    """
    if kind == "rate_limit":
        limit = max(1, state.limit // 2)
        reason = "rate_limit"
    elif kind == "timeout":
        limit = max(1, state.limit - 1)
        reason = "timeout"
    else:
        raise ValueError("AIMD failure kind must be rate_limit or timeout")
    proven = min(state.proven, limit)
    updated = replace(
        state,
        limit=limit,
        proven=proven,
        baseline_rps=0.0,
        baseline_latency=0.0,
        probing=False,
        cooldown_until=now + cooldown_s,
    )
    return AimdDecision(state=updated, reason=reason)


def aimd_on_window(
    state: AimdState,
    *,
    rps: float,
    median_latency: float,
    rate_limits: int,
    timeouts: int,
    now: float,
    latency_ratio: float,
    cooldown_s: float,
) -> AimdDecision:
    """Decide whether to keep, probe, or drop one in-flight slot.

    The first clean window only records a baseline. A later clean window at
    the proven cap starts a one-slot probe. That extra slot is kept only when
    the following window completes more requests per second without the median
    latency rising by more than ``latency_ratio``.         A flat saturated window is
    allowed to start the probe: requiring a gain before the extra slot exists
    would never leave the account cap. A slow window while the cap is already
    at or below the account floor replaces the baseline, so a fast metadata
    window cannot pin the gate there.

    Args:
        state: Cap and baseline at the start of the window.
        rps: Completed requests per second over the window.
        median_latency: Median HTTP duration of the window, in seconds.
        rate_limits: HTTP 429 responses during the window.
        timeouts: Timed-out attempts during the window.
        now: Monotonic time at the end of the window.
        latency_ratio: A probe is kept when the median stays at or below the
            baseline times this factor. ``1.2`` allows a 20 percent rise.
        cooldown_s: Seconds to wait after a rejected probe or a latency step-down.

    Returns:
        The next state. A 429 or a timeout in the window uses the same cut as
        :func:`aimd_on_failure`.
    """
    if rate_limits:
        return aimd_on_failure(state, kind="rate_limit", now=now, cooldown_s=cooldown_s)
    if timeouts:
        return aimd_on_failure(state, kind="timeout", now=now, cooldown_s=cooldown_s)
    latency_ok = state.baseline_latency <= 0 or median_latency <= state.baseline_latency * latency_ratio
    if state.probing:
        if rps > state.baseline_rps and latency_ok:
            updated = replace(
                state,
                proven=state.limit,
                probing=False,
                baseline_rps=rps,
                baseline_latency=median_latency,
            )
            return AimdDecision(state=updated, reason="accept")
        updated = replace(
            state,
            limit=state.proven,
            probing=False,
            cooldown_until=now + cooldown_s,
        )
        return AimdDecision(state=updated, reason="revert")
    if state.baseline_rps <= 0:
        updated = replace(state, baseline_rps=rps, baseline_latency=median_latency)
        return AimdDecision(state=updated, reason="baseline")
    if not latency_ok:
        if state.limit > state.floor:
            limit = state.limit - 1
            updated = replace(
                state,
                limit=limit,
                proven=min(state.proven, limit),
                baseline_rps=0.0,
                baseline_latency=0.0,
                probing=False,
                cooldown_until=now + cooldown_s,
            )
            return AimdDecision(state=updated, reason="latency")
        updated = replace(
            state,
            probing=False,
            baseline_rps=rps,
            baseline_latency=median_latency,
            cooldown_until=now + cooldown_s,
        )
        return AimdDecision(state=updated, reason="latency")
    if now >= state.cooldown_until and state.limit == state.proven and state.limit < state.ceiling:
        updated = replace(state, limit=state.proven + 1, probing=True)
        return AimdDecision(state=updated, reason="probe")
    updated = replace(state, baseline_rps=rps, baseline_latency=median_latency)
    return AimdDecision(state=updated, reason="hold")


class AdaptiveGate:
    """Cross-process cap on in-flight ThetaData HTTP requests.

    ``acquire`` and ``release`` match a semaphore so existing callers keep
    working. The limit starts at the account cap. Completions, 429s, and
    timeouts move it. In-flight requests are not cancelled when the limit
    drops; new acquires wait until the count is back under the limit.

    Args:
        limit: Starting cap. Clamped to 1 through 4.
        ceiling: Highest probe. ``None`` keeps the ceiling equal to ``limit``,
            so a caller that only asked for a fixed cap never goes above it.
        window: Completions between decisions.
        latency_ratio: Maximum median-latency growth that still accepts a probe.
        cooldown_s: Seconds to wait after a backoff before the next probe.
    """

    def __init__(
        self,
        limit: int,
        *,
        ceiling: int | None = None,
        window: int = DEFAULT_CONCURRENCY_WINDOW,
        latency_ratio: float = DEFAULT_CONCURRENCY_LATENCY_RATIO,
        cooldown_s: float = DEFAULT_CONCURRENCY_COOLDOWN,
    ) -> None:
        """Create the shared counters for one backfill.

        Args:
            limit: Starting in-flight cap. Values above 4 are rejected.
            ceiling: Probe ceiling. ``None`` uses ``limit``.
            window: Completions per decision. Must be at least 1.
            latency_ratio: Latency slack. Must be at least 1.
            cooldown_s: Probe lockout after a backoff. Must be at least 0.

        Raises:
            ValueError: A bound is outside the range the gate can enforce.
        """
        start = clamp_concurrency(limit)
        cap = start if ceiling is None else int(ceiling)
        if cap < start:
            raise ValueError("concurrency ceiling must be >= the starting cap")
        if cap > ABSOLUTE_CONCURRENCY_CEILING:
            raise ValueError(f"concurrency ceiling cannot exceed {ABSOLUTE_CONCURRENCY_CEILING}")
        if window < 1:
            raise ValueError("concurrency window must be >= 1")
        if latency_ratio < 1:
            raise ValueError("latency ratio must be >= 1")
        if cooldown_s < 0:
            raise ValueError("concurrency cooldown must be >= 0")
        ctx = get_context()
        self._floor = start
        self._ceiling = cap
        self._window = window
        self._latency_ratio = latency_ratio
        self._cooldown_s = cooldown_s
        self._limit: Synchronized[int] = ctx.Value("i", start)
        self._proven: Synchronized[int] = ctx.Value("i", start)
        self._inflight: Synchronized[int] = ctx.Value("i", 0)
        self._baseline_rps: Synchronized[float] = ctx.Value("d", 0.0)
        self._baseline_latency: Synchronized[float] = ctx.Value("d", 0.0)
        self._probing: Synchronized[int] = ctx.Value("i", 0)
        self._cooldown_until: Synchronized[float] = ctx.Value("d", 0.0)
        self._window_count: Synchronized[int] = ctx.Value("i", 0)
        self._window_started: Synchronized[float] = ctx.Value("d", 0.0)
        self._rate_limits: Synchronized[int] = ctx.Value("i", 0)
        self._timeouts: Synchronized[int] = ctx.Value("i", 0)
        self._latencies: SynchronizedArray[float] = ctx.Array("d", window)
        self._holders: SynchronizedArray[int] = ctx.Array("i", ABSOLUTE_CONCURRENCY_CEILING)
        self._cond: Condition = ctx.Condition()

    def acquire(self, block: bool = True, timeout: float | None = None) -> bool:
        """Take one in-flight slot, waiting while the cap is full.

        Args:
            block: When false, return immediately if the cap is full.
            timeout: Seconds to wait. ``None`` waits until a slot is free.

        Returns:
            True when a slot was taken. False when ``block`` is false or
            ``timeout`` expired first.
        """
        with self._cond:
            if not block:
                if int(self._inflight.value) >= int(self._limit.value):
                    return False
                self._grant()
                return True
            deadline = None if timeout is None else time.monotonic() + timeout
            while int(self._inflight.value) >= int(self._limit.value):
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return False
                if not self._cond.wait(remaining):
                    return False
            self._grant()
            return True

    def release(self) -> None:
        """Return one slot held by this process and wake a waiter.

        Returns:
            None. A release with no recorded holder does not change the count.
        """
        with self._cond:
            if self._release_one(os.getpid()):
                self._cond.notify_all()

    def release_pid(self, pid: int) -> int:
        """Return every slot still recorded for a dead or reaped process.

        Args:
            pid: Process that can no longer release its own slots. Zero and
                negative values release nothing.

        Returns:
            How many slots were returned.
        """
        if pid <= 0:
            return 0
        with self._cond:
            freed = 0
            while self._release_one(pid):
                freed += 1
            if freed:
                self._cond.notify_all()
            return freed

    def _grant(self) -> None:
        """Record one slot for this process. The caller holds ``_cond``.

        Returns:
            None.

        Raises:
            RuntimeError: Every holder entry is already in use.
        """
        pid = os.getpid()
        for index in range(len(self._holders)):
            if int(self._holders[index]) == 0:
                self._holders[index] = pid
                self._inflight.value = int(self._inflight.value) + 1
                return
        raise RuntimeError("ThetaData request gate ran out of holder slots")

    def _release_one(self, pid: int) -> bool:
        """Clear one holder entry for ``pid``. The caller holds ``_cond``.

        Args:
            pid: Process that acquired the slot.

        Returns:
            True when an entry was cleared.
        """
        for index in range(len(self._holders)):
            if int(self._holders[index]) == pid:
                self._holders[index] = 0
                if int(self._inflight.value) > 0:
                    self._inflight.value = int(self._inflight.value) - 1
                return True
        return False

    def get_value(self) -> int:
        """Return how many new requests can start without waiting.

        Returns:
            ``limit - inflight``, or zero when the cap is already full. This
            matches the reading tests take from a semaphore.
        """
        with self._cond:
            return max(0, int(self._limit.value) - int(self._inflight.value))

    @property
    def limit(self) -> int:
        """Return the current in-flight cap, including an unproven probe.

        Returns:
            The shared limit.
        """
        with self._cond:
            return int(self._limit.value)

    @property
    def proven(self) -> int:
        """Return the highest cap a measured window has kept.

        Returns:
            The shared proven cap. It starts at the account floor.
        """
        with self._cond:
            return int(self._proven.value)

    @property
    def inflight(self) -> int:
        """Return how many slots are held.

        Returns:
            The shared in-flight count.
        """
        with self._cond:
            return int(self._inflight.value)

    def observe_success(self, latency_s: float) -> None:
        """Record one completed HTTP body and maybe move the cap.

        Args:
            latency_s: Seconds the body took after the slot was acquired.
                Negative values are treated as zero.

        Returns:
            None. The window resets after a decision.
        """
        with self._cond:
            now = time.monotonic()
            count = int(self._window_count.value)
            if count == 0:
                self._window_started.value = now
            if count < self._window:
                self._latencies[count] = max(0.0, latency_s)
                count += 1
                self._window_count.value = count
            if count < self._window:
                return
            elapsed = max(now - float(self._window_started.value), 1e-6)
            samples = [float(self._latencies[index]) for index in range(self._window)]
            decision = aimd_on_window(
                self._state(),
                rps=self._window / elapsed,
                median_latency=_median(samples),
                rate_limits=int(self._rate_limits.value),
                timeouts=int(self._timeouts.value),
                now=now,
                latency_ratio=self._latency_ratio,
                cooldown_s=self._cooldown_s,
            )
            self._apply(decision)
            self._reset_window()

    def observe_rate_limit(self) -> None:
        """Halve the cap after HTTP 429 and discard the open window.

        Returns:
            None. The shared 429 cooldown is separate and still delays the
            next acquire's caller.
        """
        with self._cond:
            decision = aimd_on_failure(
                self._state(),
                kind="rate_limit",
                now=time.monotonic(),
                cooldown_s=self._cooldown_s,
            )
            self._apply(decision)
            self._reset_window()

    def observe_timeout(self) -> None:
        """Step the cap down by one after a timed-out attempt.

        Returns:
            None. The open window is discarded so the timeout is not counted
            twice.
        """
        with self._cond:
            decision = aimd_on_failure(
                self._state(),
                kind="timeout",
                now=time.monotonic(),
                cooldown_s=self._cooldown_s,
            )
            self._apply(decision)
            self._reset_window()

    def _state(self) -> AimdState:
        """Copy the shared counters into one decision record.

        Returns:
            The current cap, baseline, and cooldown. The caller holds ``_cond``.
        """
        return AimdState(
            limit=int(self._limit.value),
            proven=int(self._proven.value),
            floor=self._floor,
            ceiling=self._ceiling,
            baseline_rps=float(self._baseline_rps.value),
            baseline_latency=float(self._baseline_latency.value),
            probing=bool(int(self._probing.value)),
            cooldown_until=float(self._cooldown_until.value),
        )

    def _apply(self, decision: AimdDecision) -> None:
        """Store a decision and wake waiters when the cap rises.

        Args:
            decision: Next state. The caller holds ``_cond``.

        Returns:
            None.
        """
        previous = int(self._limit.value)
        state = decision.state
        self._limit.value = state.limit
        self._proven.value = state.proven
        self._baseline_rps.value = state.baseline_rps
        self._baseline_latency.value = state.baseline_latency
        self._probing.value = 1 if state.probing else 0
        self._cooldown_until.value = state.cooldown_until
        if state.limit > previous:
            self._cond.notify_all()
        if decision.reason not in {"hold", "baseline"} or state.limit != previous:
            logger.info(
                "ThetaData concurrency limit=%s proven=%s reason=%s",
                state.limit,
                state.proven,
                decision.reason,
            )

    def _reset_window(self) -> None:
        """Drop the samples that produced the last decision.

        Returns:
            None. The caller holds ``_cond``.
        """
        self._window_count.value = 0
        self._rate_limits.value = 0
        self._timeouts.value = 0


def request_slots(
    limit: int | None = None,
    *,
    ceiling: int | None = None,
    window: int = DEFAULT_CONCURRENCY_WINDOW,
    latency_ratio: float = DEFAULT_CONCURRENCY_LATENCY_RATIO,
    cooldown_s: float = DEFAULT_CONCURRENCY_COOLDOWN,
) -> AdaptiveGate:
    """Return the process-wide ThetaData request gate.

    The first call creates a spawn-context gate. Later calls in this process
    reuse it, including the ceiling from that first call, so a pool and a
    client cannot each invent a cap.

    Args:
        limit: Starting cap when this process has not created the gate yet.
            ``None`` uses 4. Ignored once the gate exists.
        ceiling: Probe ceiling for that first call. ``None`` keeps the ceiling
            equal to the starting cap.
        window: Completions between decisions on the first call.
        latency_ratio: Latency slack on the first call.
        cooldown_s: Probe lockout on the first call.

    Returns:
        The shared gate.
    """
    global _request_slots
    if _request_slots is None:
        chosen = ACCOUNT_CONCURRENCY if limit is None else limit
        _request_slots = AdaptiveGate(
            chosen,
            ceiling=ceiling,
            window=window,
            latency_ratio=latency_ratio,
            cooldown_s=cooldown_s,
        )
    return _request_slots


def install_request_slots(slots: AdaptiveGate) -> None:
    """Install the parent's request gate inside a worker process.

    Args:
        slots: Gate created in the parent and passed through pool initargs.
    """
    global _request_slots
    _request_slots = slots


def reset_machine_lock() -> None:
    """Drop a machine lock held by this process.

    Tests call this so a failed case cannot leave the lock held.
    """
    global _lock_depth, _lock_file, _lock_path
    if _lock_file is not None:
        fcntl.flock(_lock_file, fcntl.LOCK_UN)
        os.close(_lock_file)
    _lock_file = None
    _lock_path = None
    _lock_depth = 0


def _acquire_until_cancelled(slots: AdaptiveGate, cancelled: threading.Event) -> bool:
    """Take one slot, or stop when ``cancelled`` is set.

    The wait is sliced so a cancellation that arrives while this thread is
    inside ``acquire`` is noticed within a few dozen milliseconds. A slot
    taken after the flag is set is released before this returns.

    Args:
        slots: Shared request gate.
        cancelled: Set by the caller when the awaiting task is cancelled.

    Returns:
        True when this thread still holds one slot.
    """
    while not cancelled.is_set():
        if not slots.acquire(block=True, timeout=0.05):
            continue
        if cancelled.is_set():
            slots.release()
            return False
        return True
    return False


@asynccontextmanager
async def account_request_slot(limit: int | None = None) -> AsyncGenerator[None, None]:
    """Hold one account-wide ThetaData HTTP slot until the response is consumed.

    Acquire runs on a thread so a full gate does not block the event loop.
    Cancelling the wait sets a flag the thread checks between short acquires,
    and a slot taken after that flag is released before this returns. The slot
    stays held across ``yield``. Callers release it before parsing and before
    the database write. Time spent waiting for the slot is recorded on the
    current stage meter as ``http_wait_s``.

    Args:
        limit: Cap used if this process has not created the gate yet.

    Yields:
        None while the slot is held.
    """
    slots = request_slots(limit)
    cancelled = threading.Event()
    done = threading.Event()
    held = {"ok": False}
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()

    def _runner() -> None:
        """Take one slot unless the caller has been cancelled.

        Returns:
            None. ``held`` records whether this thread still owns the slot.
        """
        try:
            held["ok"] = _acquire_until_cancelled(slots, cancelled)
        finally:
            done.set()
            loop.call_soon_threadsafe(ready.set)

    thread = threading.Thread(target=_runner, name="theta-slot", daemon=True)
    started = time.perf_counter()
    thread.start()
    try:
        await ready.wait()
    except asyncio.CancelledError:
        cancelled.set()
        await asyncio.to_thread(done.wait)
        if held["ok"]:
            slots.release()
            held["ok"] = False
        raise
    add_stage("http_wait_s", time.perf_counter() - started)
    if not held["ok"]:
        raise asyncio.CancelledError
    try:
        yield
    finally:
        cancelled.set()
        await asyncio.to_thread(done.wait)
        if held["ok"]:
            slots.release()
            held["ok"] = False


def _unsafe_lock_path() -> ThetaDataMachineLockError:
    """Build the error raised when the lock path is not safe to open.

    Returns:
        An error whose message does not include the path, credentials, or a DSN.
    """
    return ThetaDataMachineLockError(
        "The theta backfill lock must be a regular file owned by this user. "
        "Refusing to open a symlink or another user's file."
    )


def _open_lock_file(path: Path) -> int:
    """Open the lock file without following a symlink.

    Args:
        path: Lock file path. The parent directory must already exist.

    Returns:
        A file descriptor for a regular file owned by this user.

    Raises:
        ThetaDataMachineLockError: The path is a symlink, not a regular file,
            or owned by another user.
    """
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    try:
        file_handle = os.open(path, flags, 0o600)
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.EISDIR}:
            raise _unsafe_lock_path() from None
        raise
    try:
        info = os.fstat(file_handle)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise _unsafe_lock_path()
        os.fchmod(file_handle, 0o600)
    except OSError, ThetaDataMachineLockError:
        os.close(file_handle)
        raise
    return file_handle


def _lock_error() -> ThetaDataMachineLockError:
    """Build the error raised when the machine lock is already held.

    Returns:
        An error whose message does not include paths, credentials, or DSNs.
    """
    return ThetaDataMachineLockError(
        "Another curator theta backfill or nightly is already running on this machine. "
        "Refusing to start so the account-wide limit of "
        f"{ACCOUNT_CONCURRENCY} in-flight requests is not doubled."
    )


@contextmanager
def _machine_lock(path: Path) -> Generator[None, None, None]:
    """Hold the exclusive machine lock, reentering in this process only.

    Args:
        path: Lock file. The parent directory is created when missing.

    Yields:
        None while the lock is held.

    Raises:
        ThetaDataMachineLockError: Another process holds the lock, or this
            process already holds a lock for a different path.
    """
    global _lock_depth, _lock_file, _lock_path
    if _lock_depth > 0:
        if _lock_path != Path(path):
            raise _lock_error()
        _lock_depth += 1
        try:
            yield
        finally:
            _lock_depth -= 1
        return

    Path(path).parent.mkdir(parents=True, exist_ok=True)
    file_handle = _open_lock_file(path)
    try:
        fcntl.flock(file_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(file_handle)
        raise _lock_error() from exc
    os.ftruncate(file_handle, 0)
    os.write(file_handle, str(os.getpid()).encode("ascii"))
    _lock_file = file_handle
    _lock_path = Path(path)
    _lock_depth = 1
    try:
        yield
    finally:
        _lock_depth -= 1
        if _lock_depth == 0:
            fcntl.flock(file_handle, fcntl.LOCK_UN)
            os.close(file_handle)
            _lock_file = None
            _lock_path = None


@asynccontextmanager
async def backfill_lock(path: Path) -> AsyncGenerator[None, None]:
    """Hold the per-machine backfill lock for one theta run.

    The same process may enter again (the orchestrator locks, then the pool
    helper locks). A second process gets ``ThetaDataMachineLockError``
    immediately instead of blocking.

    Args:
        path: Lock file path from settings.

    Yields:
        None while this run is the only theta backfill on the machine.
    """
    with _machine_lock(path):
        yield
