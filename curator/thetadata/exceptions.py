"""ThetaData errors and backfill logging.

This module stays free of the client and the worker pool so either side can
import it while the other is still loading. Every message goes through
``sanitize_text`` so a response body cannot carry a database URL or password.
Tracebacks written to the log are redacted the same way and keep their lines.

``configure_thetadata_logging`` sends ``curator.thetadata`` INFO records to
stderr, which is what a backfill log file and ``journalctl`` capture. Sanitized
tracebacks stay on ``curator.thetadata.tracebacks`` and out of stderr unless
the CLI is run with ``--debug``.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import traceback
from datetime import date
from pathlib import Path

_TRACEBACK_LOGGER = "curator.thetadata.tracebacks"
_LOG_ATTACHED = False
_LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"

_SECRET_TEXT = re.compile(
    r"(?i)("
    r"postgres(?:ql)?(?:\+\w+)?://\S+"
    r"|://[^/\s:]+:[^@\s/]+@"
    r"|(?:password|passwd|secret|api[_-]?key|dsn)\s*[=:]\s*\S+"
    r")"
)


def sanitize_text(text: str) -> str:
    """Remove credentials and database URLs from a message.

    Args:
        text: Raw error text.

    Returns:
        A single-line message with secrets replaced by ``[redacted]``.
    """
    cleaned = _redact(text).replace("\n", " ").strip()
    if len(cleaned) > 300:
        return cleaned[:300] + "..."
    return cleaned


def sanitize_traceback(text: str) -> str:
    """Remove credentials and database URLs from a traceback.

    Args:
        text: Output of ``traceback.format_exception``. May contain a DSN.

    Returns:
        The traceback with secrets replaced. Line breaks stay so the log is
        readable. Text longer than 8000 characters is truncated.
    """
    cleaned = _redact(text).strip()
    if len(cleaned) > 8000:
        return cleaned[:8000] + "..."
    return cleaned


def log_sanitized_exception(exc: BaseException) -> str:
    """Write a secret-free traceback to the curator log file.

    The file is ``~/curator/.logs/curator_YYYY-MM-DD.log``, the same directory
    ``logger_setup`` uses. The traceback is redacted before it is logged.
    ``logger.exception`` is not used, because that handler would attach the
    original stack and could write a DSN that appeared in the message.

    Args:
        exc: The exception that was caught.

    Returns:
        The sanitized traceback that was written.
    """
    text = sanitize_traceback("".join(traceback.format_exception(exc)))
    logger = logging.getLogger(_TRACEBACK_LOGGER)
    _ensure_log_file(logger)
    logger.error("%s", text)
    return text


def _redact(text: str) -> str:
    """Replace secrets and normalize newlines.

    Args:
        text: Raw text that may contain a URL or a password assignment.

    Returns:
        Text with those secrets replaced by ``[redacted]``.
    """
    from curator.thetadata.secrets import scrub_secrets

    scrubbed = scrub_secrets(text)
    return _SECRET_TEXT.sub("[redacted]", scrubbed).replace("\r\n", "\n").replace("\r", "\n")


def thetadata_log_path() -> Path:
    """Return today's curator traceback log file.

    Returns:
        ``~/curator/.logs/curator_YYYY-MM-DD.log``. The directory is created
        when a traceback is logged, not here. Operational backfill lines go
        to stderr instead of this file.
    """
    return Path.home() / "curator" / ".logs" / f"curator_{date.today():%Y-%m-%d}.log"


def _flush_open_stream(handler: logging.Handler) -> None:
    """Flush a handler whose stream is still open.

    Args:
        handler: Handler being detached. A stream closed by a test capture
            or a finished CLI invocation is left alone.

    Returns:
        None.
    """
    stream = getattr(handler, "stream", None)
    if stream is None or getattr(stream, "closed", False):
        return
    try:
        handler.flush()
    except ValueError:
        return


def configure_thetadata_logging() -> None:
    """Send ``curator.thetadata`` INFO logs to stderr.

    One timestamped stream handler is attached to ``curator.thetadata``.
    Child loggers, including stage timings, the concurrency gate, and HTTP
    retries, propagate to it and stop there, so stdout stays counts-only.
    The root logger and third-party loggers are not changed. A second call
    does not add another handler and does not open a file.

    Spawned workers do not inherit logging configuration. Their initializer
    calls this again; the stream is the stderr file descriptor the worker
    inherited, so parent and workers write the same destination.

    Returns:
        None.
    """
    logger = logging.getLogger("curator.thetadata")
    if _stderr_handler(logger) is None:
        for handler in list(logger.handlers):
            if type(handler) is logging.StreamHandler:
                logger.removeHandler(handler)
                _flush_open_stream(handler)
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter(_LOG_FORMAT))
        logger.addHandler(handler)
    if logger.level == logging.NOTSET or logger.level > logging.INFO:
        logger.setLevel(logging.INFO)
    logger.propagate = False


def _stderr_handler(logger: logging.Logger) -> logging.StreamHandler | None:
    """Return the stderr handler already attached to ``logger``.

    Args:
        logger: The ``curator.thetadata`` logger.

    Returns:
        The stream handler writing to ``sys.stderr``, or ``None``.
    """
    for handler in logger.handlers:
        if type(handler) is logging.StreamHandler and handler.stream is sys.stderr:
            return handler
    return None


def _log_file_handler(logger: logging.Logger, path: Path) -> logging.FileHandler | None:
    """Return the handler already writing to ``path``.

    Args:
        logger: Logger that may already own the traceback file.
        path: Daily log file.

    Returns:
        The matching file handler, or ``None`` when this process has not
        opened that file yet.
    """
    expected = os.path.abspath(path)
    for handler in logger.handlers:
        if isinstance(handler, logging.FileHandler) and os.path.abspath(handler.baseFilename) == expected:
            return handler
    return None


def _ensure_log_file(logger: logging.Logger) -> None:
    """Attach one file handler for sanitized theta tracebacks.

    The handler is for ``curator.thetadata.tracebacks`` only. It does not
    propagate, so the traceback stays out of stderr. Operational INFO logs
    keep using the stderr handler on the parent logger.

    Args:
        logger: The traceback logger.

    Returns:
        None.
    """
    global _LOG_ATTACHED
    path = thetadata_log_path()
    if _log_file_handler(logger, path) is None:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(path)
        handler.setFormatter(logging.Formatter(_LOG_FORMAT))
        logger.addHandler(handler)
    if logger.level == logging.NOTSET or logger.level > logging.ERROR:
        logger.setLevel(logging.ERROR)
    logger.propagate = False
    _LOG_ATTACHED = True


class ThetaDataClientError(Exception):
    """Base error for the ThetaData client.

    Subclass messages are safe to log.
    """

    def __init__(self, message: str) -> None:
        """Store a sanitized message.

        Args:
            message: Explanation of what failed.
        """
        super().__init__(sanitize_text(message))


class ThetaDataRateLimitError(ThetaDataClientError):
    """The account is rate limited or the terminal returned HTTP 429."""


class ThetaDataSubscriptionError(ThetaDataClientError, PermissionError):
    """The Options Standard subscription does not allow this request."""


class ThetaDataNoDataError(ThetaDataClientError):
    """The terminal has no rows for the requested contract and date."""


class ThetaDataTerminalUnreachableError(ThetaDataClientError):
    """Theta Terminal is not running, restarting, or not accepting connections."""


class ThetaDataCircuitOpenError(ThetaDataClientError):
    """Repeated rate limits or an unreachable terminal stopped the run.

    Unclaimed jobs stay pending so a later run can resume. The CLI uses
    ``exit_code`` instead of the generic failure status.
    """

    exit_code: int = 2


class ThetaDataRequestError(ThetaDataClientError):
    """The request was rejected or a response row could not be parsed."""


class ThetaDataMachineLockError(ThetaDataClientError):
    """Another theta backfill or nightly already holds the machine lock."""
