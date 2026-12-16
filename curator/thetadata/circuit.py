"""Stop a ThetaData run after a streak of rate limits or dead-terminal failures.

One isolated HTTP 429 does not abort a long backfill. Ten in a row, or the
same count of read timeouts and terminal-down statuses, does. A finished job
or any other failure clears the streak. Listing calls that fail the same way
advance the streak, and a listing that succeeds does not clear it: a cheap
``option/list/contracts`` response must not hide a history storm.
"""

from __future__ import annotations

from curator.thetadata.exceptions import ThetaDataCircuitOpenError

# Reasons stored on theta.progress.error that mean the terminal is rate limiting
# or cannot be reached. Other HTTP statuses, including 472 and 473, do not trip.
_BREAKER_REASONS = frozenset({"http_429", "timeout", "http_474", "http_571"})


class FailureCircuit:
    """Count consecutive terminal storms and abort when the limit is reached.

    Args:
        limit: Consecutive failures that stop the run. Must be at least 1.
    """

    def __init__(self, limit: int) -> None:
        """Store the streak limit.

        Args:
            limit: Consecutive breaker failures that abort the run.

        Raises:
            ValueError: ``limit`` is below 1.
        """
        if limit < 1:
            raise ValueError("circuit limit must be >= 1")
        self.limit = limit
        self.streak = 0
        self.reason = ""

    def ok(self) -> None:
        """Clear the streak after a job that was not a terminal storm.

        Returns:
            None.
        """
        self.streak = 0

    def fail(self, reason: str) -> None:
        """Record one storm failure and abort when the streak is long enough.

        Args:
            reason: Stored reason code, such as ``http_429`` or ``timeout``.

        Returns:
            None.

        Raises:
            ThetaDataCircuitOpenError: ``streak`` reached ``limit``. Unclaimed
                jobs are left pending by the caller.
        """
        self.streak += 1
        self.reason = reason
        if self.streak >= self.limit:
            raise ThetaDataCircuitOpenError(
                f"Stopped after {self.streak} consecutive ThetaData failures ({reason}). "
                "Unclaimed jobs were left pending."
            )

    def observe(self, status: str, reason: str | None, error: str | None) -> None:
        """Update the streak from one job outcome.

        Args:
            status: ``done``, ``empty``, or ``failed``.
            reason: Failure reason code, or ``None`` when the job did not fail.
            error: Scrubbed ``reason: message`` text stored on the progress row.

        Returns:
            None.

        Raises:
            ThetaDataCircuitOpenError: This outcome continues a storm to the limit.
        """
        if is_circuit_failure(status, reason, error):
            self.fail(reason or "terminal_unreachable")
            return
        self.ok()


def is_circuit_failure(status: str, reason: str | None, error: str | None) -> bool:
    """Return whether one outcome continues a rate-limit or unreachable streak.

    Args:
        status: Progress status. Only ``failed`` can trip the breaker.
        reason: ``timeout``, ``http_<status>``, or an exception class name.
        error: Scrubbed outcome text. Connection failures keep the exception
            class as the reason and say the terminal is not reachable.

    Returns:
        True for HTTP 429, a timeout, terminal-down statuses 474 and 571, or a
        connection error whose message says the terminal is not reachable.
    """
    if status != "failed":
        return False
    if reason in _BREAKER_REASONS:
        return True
    text = error or ""
    return "not reachable" in text or "Theta Terminal is not running" in text
