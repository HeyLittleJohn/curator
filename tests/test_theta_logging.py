"""Stderr logging for ThetaData backfill.

Stage timings and concurrency changes are INFO logs. These tests show that
the parent and a ``ThetaPool`` worker write them to stderr with timestamps,
leave stdout as the count report, leave third-party loggers alone, and keep
sanitized tracebacks out of stderr unless ``--debug`` is set.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pytest
from typer.testing import CliRunner

from curator.data_pipeline.main import app
from curator.thetadata import backfill as backfill_mod
from curator.thetadata.backfill import run_backfill
from curator.thetadata.exceptions import configure_thetadata_logging, thetadata_log_path
from curator.thetadata.limits import reset_request_slots
from curator.thetadata.mapping import LoadError
from curator.thetadata.nightly import LOADED, NightlyReport
from curator.thetadata.report import LoadReport
from curator.thetadata.workers.pool import ThetaPool, theta_pool_kwargs

_THIRD_PARTIES = ("sqlalchemy", "aiohttp", "urllib3")
_STAMP = r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}"
_STAGE = (
    "ThetaData stage timing dataset=quotes date=2024-01-02 expiration=2024-01-05 "
    "interval_s=60 http_wait_s=0.000 http_s=0.000 parse_s=0.000 db_s=0.000 idle_s=0.000"
)
_GATE = "ThetaData concurrency limit=4 proven=4 reason=probe"
_WARNING = "ThetaData option/history/quote timed out; retrying"
_ERROR = (
    "ThetaData job failed root=SPXW date=2024-01-02 dataset=quotes "
    "expiration=2024-01-05 endpoint=option/history/quote reason=timeout message=read timeout"
)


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


def _stderr_handlers() -> list[logging.Handler]:
    """Return stderr stream handlers on the operational theta logger.

    Returns:
        Handlers whose stream is the current ``sys.stderr``. File handlers
        are not included.
    """
    import sys

    logger = logging.getLogger("curator.thetadata")
    return [
        handler
        for handler in logger.handlers
        if type(handler) is logging.StreamHandler and handler.stream is sys.stderr
    ]


def _emit_operational(level_logger: str, message: str, level: int) -> None:
    """Emit one operational line on a theta child logger.

    Args:
        level_logger: Child logger name under ``curator.thetadata``.
        message: Line text.
        level: Logging level.

    Returns:
        None.
    """
    logging.getLogger(level_logger).log(level, "%s", message)


def _assert_operational_stderr(err: str, out: str) -> None:
    """Require timestamped operational lines on stderr and not on stdout.

    Args:
        err: Captured stderr.
        out: Captured stdout.

    Returns:
        None.

    Raises:
        AssertionError: A required line is missing, unstamped, or on stdout.
    """
    for level, message in (
        ("INFO", _STAGE),
        ("INFO", _GATE),
        ("WARNING", _WARNING),
        ("ERROR", _ERROR),
    ):
        assert re.search(rf"^{_STAMP} {level} {re.escape(message)}$", err, re.MULTILINE)
        assert message not in out
    assert "hidden debug stage" not in err
    for name in _THIRD_PARTIES:
        assert f"third-party {name} chatter" not in err
        assert f"third-party {name} chatter" not in out


def _emit_parent_lines() -> None:
    """Write the operational lines a backfill parent or worker emits.

    Returns:
        None.
    """
    _emit_operational("curator.thetadata.workers.load", _STAGE, logging.INFO)
    _emit_operational("curator.thetadata.limits", _GATE, logging.INFO)
    _emit_operational("curator.thetadata.client.http", _WARNING, logging.WARNING)
    _emit_operational("curator.thetadata.workers.load", _ERROR, logging.ERROR)
    logging.getLogger("curator.thetadata.workers.load").debug("hidden debug stage")
    for name in _THIRD_PARTIES:
        third = logging.getLogger(name)
        previous = third.level
        third.setLevel(logging.INFO)
        try:
            third.info("third-party %s chatter", name)
        finally:
            third.setLevel(previous)


def test_configure_emits_info_warning_and_error_on_stderr(
    capfd: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """INFO, WARNING, and ERROR reach stderr. Third parties and files stay put."""
    monkeypatch.setenv("HOME", str(tmp_path))
    before = _levels()
    capfd.readouterr()
    configure_thetadata_logging()
    configure_thetadata_logging()
    logger = logging.getLogger("curator.thetadata")
    assert logger.level == logging.INFO
    assert logger.propagate is False
    assert _levels() == before
    assert len(_stderr_handlers()) == 1
    assert not any(isinstance(handler, logging.FileHandler) for handler in logger.handlers)
    assert not thetadata_log_path().exists()

    _emit_parent_lines()
    assert _levels() == before
    captured = capfd.readouterr()
    _assert_operational_stderr(captured.err, captured.out)


def test_run_backfill_configures_the_parent(capfd: pytest.CaptureFixture[str]) -> None:
    """A direct ``run_backfill`` call turns on the same stderr logs."""

    async def _run() -> None:
        """Configure via the backfill entry, then emit one gate line.

        Returns:
            None.

        Raises:
            LoadError: The pool was asked to run without a database URL.
        """
        with pytest.raises(LoadError, match="database URL is required"):
            await run_backfill(
                start=date(2024, 1, 2),
                end=date(2024, 1, 2),
                api_base_url="http://127.0.0.1:25503/v3",
                database_url=None,
                lock_path=Path("/tmp/curator-theta-logging-test.lock"),
            )
        logging.getLogger("curator.thetadata.limits").info("%s", _GATE)

    capfd.readouterr()
    asyncio.run(_run())
    captured = capfd.readouterr()
    assert re.search(rf"^{_STAMP} INFO {re.escape(_GATE)}$", captured.err, re.MULTILINE)
    assert _GATE not in captured.out
    assert logging.getLogger("curator.thetadata").propagate is False


def test_backfill_and_load_day_log_parent_info_on_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    """``backfill`` and ``load-day`` send parent INFO and WARNING lines to stderr."""

    async def _fake(**kwargs: object) -> LoadReport:
        """Log the lines the parent emits once logging is configured.

        Args:
            kwargs: Arguments from the CLI. Unused.

        Returns:
            A report with no failures.
        """
        del kwargs
        _emit_operational("curator.thetadata.limits", _GATE, logging.INFO)
        _emit_operational("curator.thetadata.client.http", _WARNING, logging.WARNING)
        return _quiet_report()

    monkeypatch.setattr(backfill_mod, "run_backfill", _fake)
    runner = CliRunner()
    commands = (
        ["theta", "backfill", "--start", "2024-01-02", "--end", "2024-01-02"],
        ["theta", "load-day", "--date", "2024-01-02"],
    )
    for args in commands:
        result = runner.invoke(app, args, env={"THETADATA_DATABASE_URL": ""})
        assert result.exit_code == 0, result.output
        assert re.search(rf"^{_STAMP} INFO {re.escape(_GATE)}$", result.stderr, re.MULTILINE)
        assert re.search(rf"^{_STAMP} WARNING {re.escape(_WARNING)}$", result.stderr, re.MULTILINE)
        assert _GATE not in result.stdout
        assert _WARNING not in result.stdout


def test_nightly_logs_parent_info_on_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    """``curator theta nightly`` configures the parent before the load."""

    async def _fake(**kwargs: object) -> NightlyReport:
        """Log a parent gate line and return a finished window.

        Args:
            kwargs: Arguments from the CLI. Unused.

        Returns:
            A report that made no requests.
        """
        del kwargs
        logging.getLogger("curator.thetadata.limits").info("%s", _GATE)
        return NightlyReport(
            action=LOADED,
            sessions_due=0,
            requests=0,
            new_rows=0,
            jobs_done=0,
            jobs_empty=0,
            jobs_failed=0,
        )

    monkeypatch.setattr("curator.thetadata.nightly.run_nightly", _fake)
    result = CliRunner().invoke(app, ["theta", "nightly"], env={"THETADATA_DATABASE_URL": ""})
    assert result.exit_code == 0, result.output
    assert re.search(rf"^{_STAMP} INFO {re.escape(_GATE)}$", result.stderr, re.MULTILINE)
    assert _GATE not in result.stdout


async def _emit_worker_logs() -> dict[str, int]:
    """Emit operational lines from inside a pool worker.

    Returns:
        Logger levels after the worker initializer configured logging.
        ``file_handlers`` is how many file handlers the operational logger has.
    """
    _emit_parent_lines()
    logger = logging.getLogger("curator.thetadata")
    levels = _levels()
    levels["theta"] = logger.level
    levels["file_handlers"] = sum(isinstance(handler, logging.FileHandler) for handler in logger.handlers)
    levels["stderr_handlers"] = len(_stderr_handlers())
    return levels


def test_pool_worker_logs_to_stderr_not_stdout(
    capfd: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``theta_pool_kwargs`` worker uses stderr and does not open a log file."""
    monkeypatch.setenv("HOME", str(tmp_path))

    async def _run() -> dict[str, int]:
        """Start one production worker and collect its logger levels.

        Returns:
            Levels reported by the worker.
        """
        async with ThetaPool(**theta_pool_kwargs(1, concurrency=1, ceiling=1)) as pool:
            result = await pool.apply(_emit_worker_logs)
        if not isinstance(result, dict):
            raise AssertionError(f"worker returned {type(result).__name__}")
        return result

    capfd.readouterr()
    levels = asyncio.run(_run())
    captured = capfd.readouterr()
    _assert_operational_stderr(captured.err, captured.out)
    assert levels["theta"] == logging.INFO
    assert levels["root"] > logging.INFO
    assert levels["file_handlers"] == 0
    assert levels["stderr_handlers"] == 1
    for name in _THIRD_PARTIES:
        assert levels[name] == logging.NOTSET or levels[name] > logging.INFO
    log_path = thetadata_log_path()
    if log_path.exists():
        assert _STAGE not in log_path.read_text()
        assert _GATE not in log_path.read_text()


def test_failure_after_configure_keeps_traceback_off_stderr(
    capfd: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure after stderr logging still files the traceback unless ``--debug``."""
    from curator.thetadata import planner

    monkeypatch.setenv("HOME", str(tmp_path))
    configure_thetadata_logging()

    def fetch(api_base_url: str) -> list[date]:
        """Raise a planning failure that contains a database URL.

        Args:
            api_base_url: Unused base URL.

        Returns:
            Never.

        Raises:
            TypeError: Always.
        """
        del api_base_url
        raise TypeError("int object is not subscriptable postgresql://user:secret@db/curator")

    monkeypatch.setattr(planner, "fetch_spxw_expirations", fetch)
    capfd.readouterr()
    quiet = CliRunner().invoke(
        app,
        ["theta", "plan", "--start", "2024-01-02", "--end", "2024-01-03"],
        env={"THETADATA_DATABASE_URL": ""},
    )
    assert quiet.exit_code == 1
    assert "int object is not subscriptable" in (quiet.stderr or "")
    assert "Traceback" not in (quiet.stderr or "")
    assert "Traceback" not in (quiet.stdout or "")
    assert "secret" not in (quiet.stderr or "")
    streamed = capfd.readouterr()
    assert "Traceback" not in streamed.err
    assert "Traceback" not in streamed.out
    logged = thetadata_log_path().read_text()
    assert "Traceback" in logged
    assert "int object is not subscriptable" in logged
    assert "secret" not in logged
    assert "postgresql://" not in logged
    operational = logging.getLogger("curator.thetadata")
    assert not any(isinstance(handler, logging.FileHandler) for handler in operational.handlers)

    debug = CliRunner().invoke(
        app,
        ["theta", "plan", "--start", "2024-01-02", "--end", "2024-01-03", "--debug"],
        env={"THETADATA_DATABASE_URL": ""},
    )
    assert debug.exit_code == 1
    assert "Traceback" in (debug.stderr or "")
    assert "secret" not in (debug.stderr or "")
