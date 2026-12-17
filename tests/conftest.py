"""Shared pytest fixtures."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest

import curator.thetadata.exceptions as errors


@pytest.fixture(autouse=True)
def _restore_thetadata_logging() -> Iterator[None]:
    """Put the theta logger back after a test configures it.

    Backfill turns on INFO logging for the process. Later tests that read
    ``caplog`` need the logger level and propagation they started with.

    Returns:
        None.
    """
    logger = logging.getLogger("curator.thetadata")
    handlers = list(logger.handlers)
    level = logger.level
    propagate = logger.propagate
    attached = errors._LOG_ATTACHED
    try:
        yield
    finally:
        for handler in list(logger.handlers):
            if handler not in handlers:
                logger.removeHandler(handler)
                handler.close()
        for handler in handlers:
            if handler not in logger.handlers:
                logger.addHandler(handler)
        logger.setLevel(level)
        logger.propagate = propagate
        errors._LOG_ATTACHED = attached
