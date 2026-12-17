"""INFO logging for ThetaData backfill.

Stage timings and concurrency changes are INFO logs. These tests show that
``curator theta backfill`` writes them, with timestamps, from the parent and
from a spawned worker, and that third-party loggers stay at their own levels.
"""

from __future__ import annotations

import json
import logging
import multiprocessing
import re
from collections.abc import Iterator
from datetime import date
from multiprocessing.sharedctypes import Synchronized
from pathlib import Path

import pytest
from typer.testing import CliRunner

from curator.data_pipeline.main import app
from curator.thetadata import backfill as backfill_mod
from curator.thetadata import exceptions as errors
from curator.thetadata.exceptions import configure_thetadata_logging, thetadata_log_path
from curator.thetadata.limits import AdaptiveGate, rate_limit_cooldown, request_slots, reset_request_slots
from curator.thetadata.report import LoadReport
from curator.thetadata.workers.pool import install_worker_limits

_THIRD_PARTIES = ("sqlalchemy", "aiohttp", "urllib3")
_STAMPED_INFO = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3} INFO ", re.MULTILINE)
_STAGE = (
    "ThetaData stage timing dataset=quotes date=2024-01-02 expiration=2024-01-05 "
    "interval_s=60 http_wait_s=0.000 http_s=0.000 parse_s=0.000 db_s=0.000 idle_s=0.000"
)
_GATE = "ThetaData concurrency limit=4 proven=4 reason=probe"


@pytest.fixture(autouse=True)
def _fresh_gate() -> Iterator[None]:
    """Give each test its own request gate.

    Returns:
        None.
    """
    reset_request_slots()
    yield
    reset_request_slots()


def _quiet_report() -> LoadReport:
    """Return a load report with no rows and no failures.

    Returns:
        A report the CLI can print.
    """
    return LoadReport(
        rows={},
        relation_bytes={},
        sessions_loaded=1,
        sessions_full=1,
        requests=0,
        new_rows=0,
        jobs_done=0,
        jobs_empty=0,
        jobs_failed=0,
    )


def _flush_theta() -> None:
    """Flush theta log handlers so a test can read the file.

    Returns:
        None.
    """
    for handler in logging.getLogger("curator.thetadata").handlers:
        handler.flush()


def _levels() -> dict[str, int]:
    """Return the root level and the third-party levels under test.

    Returns:
        Logger name to its current level. ``NOTSET`` means the logger was
        not given its own level.
    """
    found = {"root": logging.getLogger().level}
    for name in _THIRD_PARTIES:
        found[name] = logging.getLogger(name).level
    return found


def test_configure_emits_info_and_leaves_third_parties(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """INFO lines land in the daily log. Third-party loggers are not raised."""
    monkeypatch.setenv("HOME", str(tmp_path))
    before = _levels()
    configure_thetadata_logging()
    configure_thetadata_logging()
    logger = logging.getLogger("curator.thetadata")
    assert logger.level == logging.INFO
    assert logger.propagate is False
    assert _levels() == before
    file_handlers = [handler for handler in logger.handlers if isinstance(handler, logging.FileHandler)]
    assert len(file_handlers) == 1

    logging.getLogger("curator.thetadata.workers.load").info("%s", _STAGE)
    logging.getLogger("curator.thetadata.limits").info("%s", _GATE)
    logging.getLogger("curator.thetadata.workers.load").debug("hidden debug stage")
    for name in _THIRD_PARTIES:
        third = logging.getLogger(name)
        previous = third.level
        third.setLevel(logging.INFO)
        try:
            third.info("third-party %s chatter", name)
        finally:
            third.setLevel(previous)
    assert _levels() == before
    _flush_theta()

    text = thetadata_log_path().read_text()
    assert _STAMPED_INFO.search(text)
    assert _STAGE in text
    assert _GATE in text
    assert "hidden debug stage" not in text
    for name in _THIRD_PARTIES:
        assert f"third-party {name} chatter" not in text

    errors._LOG_ATTACHED = False
    errors._ensure_log_file(logger)
    assert logger.level == logging.INFO
    assert len([handler for handler in logger.handlers if isinstance(handler, logging.FileHandler)]) == 1


def test_backfill_command_logs_parent_info(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``curator theta backfill`` configures the parent process before work starts."""
    monkeypatch.setenv("HOME", str(tmp_path))

    async def _fake(**kwargs: object) -> LoadReport:
        """Log a gate line the way the parent does, then return an empty report.

        Args:
            kwargs: Arguments from the CLI. Unused.

        Returns:
            A report with no failures.
        """
        del kwargs
        logging.getLogger("curator.thetadata.limits").info("%s", _GATE)
        return _quiet_report()

    monkeypatch.setattr(backfill_mod, "run_backfill", _fake)
    result = CliRunner().invoke(
        app,
        ["theta", "backfill", "--start", "2024-01-02", "--end", "2024-01-02"],
        env={
            "THETADATA_DATABASE_URL": "",
            "THETADATA_LOCK_PATH": str(tmp_path / "cli.lock"),
        },
    )
    assert result.exit_code == 0, result.output
    _flush_theta()
    text = thetadata_log_path().read_text()
    assert _STAMPED_INFO.search(text)
    assert _GATE in text
    assert date.today().isoformat() in text


def _probe_worker_logging(slots: AdaptiveGate, cooldown: Synchronized[float], status_path: str) -> None:
    """Configure logging the way a worker does, then record what was emitted.

    Args:
        slots: Parent request gate installed by the worker initializer.
        cooldown: Shared 429 deadline installed with the gate.
        status_path: Where this process writes logger levels as JSON.

    Returns:
        None. Stage and gate lines go to the daily curator log.
    """
    install_worker_limits(slots, cooldown)
    logging.getLogger("curator.thetadata.workers.load").info("%s", _STAGE)
    logging.getLogger("curator.thetadata.limits").info("%s", _GATE)
    for name in _THIRD_PARTIES:
        logging.getLogger(name).info("third-party %s chatter", name)
    _flush_theta()
    Path(status_path).write_text(json.dumps(_levels() | {"theta": logging.getLogger("curator.thetadata").level}))


def test_worker_initializer_emits_info_logs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A spawned worker emits theta INFO logs and does not raise third-party loggers."""
    monkeypatch.setenv("HOME", str(tmp_path))
    slots = request_slots(1, ceiling=1)
    cooldown = rate_limit_cooldown()
    status_path = tmp_path / "levels.json"
    context = multiprocessing.get_context("spawn")
    process = context.Process(target=_probe_worker_logging, args=(slots, cooldown, str(status_path)))
    process.start()
    process.join(30)
    assert process.exitcode == 0
    text = thetadata_log_path().read_text()
    assert _STAMPED_INFO.search(text)
    assert _STAGE in text
    assert _GATE in text
    for name in _THIRD_PARTIES:
        assert f"third-party {name} chatter" not in text
    levels = json.loads(status_path.read_text())
    assert levels["theta"] == logging.INFO
    assert levels["root"] > logging.INFO
    for name in _THIRD_PARTIES:
        assert levels[name] == logging.NOTSET or levels[name] > logging.INFO
