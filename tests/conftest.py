"""Shared pytest fixtures."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest

import curator.thetadata.exceptions as errors


def _restore_logger(name: str, handlers: list[logging.Handler], level: int, propagate: bool) -> None:
    """Put one logger back to the handlers, level, and propagation it started with.

    Args:
        name: Logger name.
        handlers: Handlers present at the start of the test.
        level: Level at the start of the test.
        propagate: Propagation flag at the start of the test.

    Returns:
        None. File handlers opened during the test are closed. A stderr
        stream handler is detached without closing stderr.
    """
    logger = logging.getLogger(name)
    for handler in list(logger.handlers):
        if handler not in handlers:
            logger.removeHandler(handler)
            stream = getattr(handler, "stream", None)
            if stream is not None and not getattr(stream, "closed", False):
                try:
                    handler.flush()
                except ValueError:
                    pass
            if isinstance(handler, logging.FileHandler):
                handler.close()
    for handler in handlers:
        if handler not in logger.handlers:
            logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = propagate


@pytest.fixture(autouse=True)
def _restore_thetadata_logging() -> Iterator[None]:
    """Put the theta loggers back after a test configures them.

    Backfill turns on INFO logging for the process. Later tests that read
    ``caplog`` need the logger level and propagation they started with.

    Returns:
        None.
    """
    names = ("curator.thetadata", "curator.thetadata.tracebacks")
    saved = []
    for name in names:
        logger = logging.getLogger(name)
        saved.append((name, list(logger.handlers), logger.level, logger.propagate))
    attached = errors._LOG_ATTACHED
    try:
        yield
    finally:
        for name, handlers, level, propagate in saved:
            _restore_logger(name, handlers, level, propagate)
        errors._LOG_ATTACHED = attached
