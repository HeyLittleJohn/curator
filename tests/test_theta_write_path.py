"""Offline checks for progress counts, contract caching, and bulk requeue.

These tests do not open Postgres or ThetaData. Scratch-database checks live in
``test_theta_write_postgres.py`` and stay off the default pytest run.
"""

from __future__ import annotations

import asyncio
import inspect
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
import typer
from sqlalchemy.engine import Connection, Engine
from typer.core import TyperCommand, TyperGroup, TyperOption

from curator.data_pipeline.main import app
from curator.thetadata.backfill import run_backfill
from curator.thetadata.config import DEFAULT_BATCH_SIZE, Settings
from curator.thetadata.jobs import PlanJob
from curator.thetadata.mapping import (
    ContractKey,
    LoadError,
    contract_insert_sql,
    contract_lookup_sql,
    fact_temp_name,
)
from curator.thetadata.partitions import apply_quote_partitions, quote_partition_plan
from curator.thetadata.planner import run_plan
from curator.thetadata.progress import (
    _INSERT_BATCH,
    DONE,
    MemoryProgressStore,
    PostgresProgressStore,
    ProgressError,
    open_progress_engine,
)
from curator.thetadata.report import collect_storage, empty_bytes
from curator.thetadata.upsert import (
    ContractIdCache,
    contract_cache_for,
    open_engine,
    temp_prepare_sql,
    uncached_contract_keys,
)


def _job(
    dataset: str,
    expiration: date,
    interval_s: int | None,
    *,
    trade_date: date = date(2024, 1, 2),
) -> PlanJob:
    """Build one progress identity.

    Args:
        dataset: Dataset name.
        expiration: Expiration date.
        interval_s: Bar length, or ``None`` for a daily dataset.
        trade_date: Session date.

    Returns:
        A plan job.
    """
    return PlanJob(
        dataset=dataset,
        trade_date=trade_date,
        expiration=expiration,
        interval_s=interval_s,
        calendar_dte=(expiration - trade_date).days,
    )


class _Rows:
    """Rows a fake execute result can iterate or fetch."""

    def __init__(self, rows: list[tuple[object, ...]]) -> None:
        """Store the rows.

        Args:
            rows: Result tuples.
        """
        self._rows = rows

    def __iter__(self) -> object:
        """Iterate the rows.

        Returns:
            An iterator of tuples.
        """
        return iter(self._rows)

    def fetchall(self) -> list[tuple[object, ...]]:
        """Return every row.

        Returns:
            The stored tuples.
        """
        return list(self._rows)

    def scalar_one(self) -> int:
        """Return the daily-count stand-in.

        Returns:
            Zero. Exact scans in these tests have no fact rows.
        """
        return 0


class _StorageConnection:
    """Connection that records storage SQL and returns canned progress rows."""

    def __init__(self) -> None:
        """Start with an empty statement log."""
        self.statements: list[str] = []

    def execute(self, statement: object, params: object = None) -> _Rows:
        """Record one statement.

        Args:
            statement: SQLAlchemy text clause.
            params: Bind values. Unused.

        Returns:
            Canned progress rows, or an empty result for every other query.
        """
        del params
        sql = str(statement)
        self.statements.append(sql)
        if "FROM theta.progress" in sql:
            return _Rows([("quotes", 60, 12), ("quotes", 900, 24), ("ohlc", 30, 3), ("eod", None, 7)])
        return _Rows([])


class _UpdateConnection:
    """Connection that records progress updates and pretends each bind matched."""

    def __init__(self) -> None:
        """Start with an empty statement log."""
        self.statements: list[str] = []
        self.params: list[dict[str, object]] = []

    def execute(self, statement: object, params: dict[str, object] | None = None) -> _Rows:
        """Record one update and return one row per bound job.

        Args:
            statement: SQLAlchemy text clause.
            params: Bind values.

        Returns:
            One tuple per ``dataset_`` bind, as ``RETURNING`` would when every
            row still had the required status.
        """
        bound = dict(params or {})
        self.statements.append(str(statement))
        self.params.append(bound)
        count = sum(1 for name in bound if name.startswith("dataset_"))
        return _Rows([("quotes",)] * count)


class _PartitionConnection:
    """Connection that reports a fixed set of quote partitions."""

    def __init__(self, existing: set[str]) -> None:
        """Remember which partitions already exist.

        Args:
            existing: Unqualified partition names.
        """
        self.statements: list[str] = []
        self._existing = existing

    def execute(self, statement: object, params: object = None) -> list[tuple[str]]:
        """Record one statement.

        Args:
            statement: SQLAlchemy text clause.
            params: Bind values. Unused.

        Returns:
            Existing partition names for the catalog query, otherwise nothing.
        """
        del params
        sql = str(statement)
        self.statements.append(sql)
        if "pg_inherits" in sql:
            return [(name,) for name in sorted(self._existing)]
        return []


def test_storage_counts_come_from_progress_unless_exact() -> None:
    """The default report SQL does not touch the fact tables."""
    connection = _StorageConnection()
    rows, sizes = collect_storage(
        cast(Connection, connection),
        date(2024, 1, 2),
        date(2024, 1, 2),
        exact=False,
    )
    assert rows == {
        ("quotes", "1m"): 12,
        ("quotes", "15m"): 24,
        ("ohlc", "30s"): 3,
        ("eod", "daily"): 7,
    }
    assert sizes == empty_bytes()
    progress_sql = next(sql for sql in connection.statements if "FROM theta.progress" in sql)
    assert "status IN ('done', 'failed')" in " ".join(progress_sql.split())
    assert "SUM(row_count)" in progress_sql
    assert all("WHERE ts >=" not in sql for sql in connection.statements)
    assert all("FROM theta.greeks_first_order" not in sql for sql in connection.statements)
    assert all("FROM theta.quotes" not in sql for sql in connection.statements)
    assert any("pg_total_relation_size" in sql for sql in connection.statements)

    exact = _StorageConnection()
    exact_rows, _exact_sizes = collect_storage(
        cast(Connection, exact),
        date(2024, 1, 2),
        date(2024, 1, 2),
        exact=True,
    )
    assert exact_rows[("eod", "daily")] == 0
    assert exact_rows[("open_interest", "daily")] == 0
    assert any("FROM theta.greeks_first_order" in sql and "WHERE ts >=" in sql for sql in exact.statements)
    assert all("FROM theta.progress" not in sql for sql in exact.statements)


def test_finished_load_requests_progress_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A finished range asks the report for progress counts and does not scan."""
    seen: list[bool] = []

    def _read(
        database_url: str,
        start: date,
        end: date,
        *,
        exact: bool = False,
    ) -> tuple[dict[tuple[str, str], int], dict[str, int]]:
        """Record the exact flag and return an empty report.

        Args:
            database_url: Unused URL. Not opened.
            start: Unused start.
            end: Unused end.
            exact: Whether the caller asked for fact-table scans.

        Returns:
            Empty counts and zero byte sizes.
        """
        del database_url, start, end
        seen.append(exact)
        return {}, empty_bytes()

    monkeypatch.setattr("curator.thetadata.backfill.read_storage", _read)
    store = MemoryProgressStore()
    planned = run_plan(
        [date(2024, 1, 19)],
        date(2024, 1, 2),
        date(2024, 1, 2),
        datasets=["eod"],
        queue=store,
    )
    for job in planned.jobs:
        store.mark(job, DONE, 3)
    lock = tmp_path / "theta.lock"

    async def _run(*, exact_counts: bool) -> None:
        """Run the finished range.

        Args:
            exact_counts: Flag forwarded to the report.

        Returns:
            None.
        """
        await run_backfill(
            start=date(2024, 1, 2),
            end=date(2024, 1, 2),
            api_base_url="http://127.0.0.1:9/v3",
            database_url="postgresql://offline@127.0.0.1/markets",
            datasets=["eod"],
            queue=store,
            use_pool=False,
            lock_path=lock,
            exact_counts=exact_counts,
        )

    asyncio.run(_run(exact_counts=False))
    asyncio.run(_run(exact_counts=True))
    assert seen == [False, True]


def test_quote_partition_plan_dedupes_the_range_and_the_ahead_window() -> None:
    """A month in both the load range and the ahead window is created once."""
    plan = quote_partition_plan(
        date(2024, 1, 2),
        date(2024, 3, 15),
        today=date(2024, 2, 1),
        months_ahead=1,
    )
    names = [name for name, _sql in plan]
    assert names == ["quotes_2024_01", "quotes_2024_02", "quotes_2024_03"]
    assert "CREATE TABLE IF NOT EXISTS theta.quotes_2024_01" in plan[0][1]
    with pytest.raises(ValueError):
        quote_partition_plan(date(2024, 2, 1), date(2024, 1, 1), today=date(2024, 1, 1))


def test_existing_quote_partitions_are_not_created_again() -> None:
    """Partition DDL is skipped when the catalog already has the month."""
    existing = {"quotes_2024_01", "quotes_2024_02", "quotes_2024_03", "quotes_2024_04"}
    connection = _PartitionConnection(existing)
    created = apply_quote_partitions(
        cast(Connection, connection),
        date(2024, 1, 2),
        date(2024, 1, 2),
        today=date(2024, 1, 2),
        months_ahead=3,
    )
    assert created == []
    assert len(connection.statements) == 1
    assert "pg_inherits" in connection.statements[0]

    empty = _PartitionConnection(set())
    created = apply_quote_partitions(
        cast(Connection, empty),
        date(2024, 1, 2),
        date(2024, 1, 2),
        today=date(2024, 1, 2),
        months_ahead=0,
    )
    assert created == ["quotes_2024_01"]
    assert any("CREATE TABLE IF NOT EXISTS theta.quotes_2024_01" in sql for sql in empty.statements)


def test_contract_insert_does_not_update_and_cache_skips_known_keys() -> None:
    """Known contracts are not inserted again, and misses stay in unique-key order."""
    sql = " ".join(contract_insert_sql().split())
    assert "DO NOTHING" in sql
    assert "DO UPDATE" not in sql
    lookup = " ".join(contract_lookup_sql().split())
    assert "JOIN tmp_theta_contracts" in lookup
    assert fact_temp_name("quotes") == "tmp_theta_facts_quotes"
    with pytest.raises(LoadError):
        fact_temp_name("trades")

    call = ContractKey("SPXW", date(2024, 1, 19), Decimal("4000"), "call")
    put = ContractKey("SPXW", date(2024, 1, 19), Decimal("5000"), "put")
    cache = ContractIdCache()
    assert uncached_contract_keys([put, call, call], cache) == [call, put]
    cache.store({call: 7})
    assert uncached_contract_keys([put, call], cache) == [put]
    assert cache.get(call) == 7

    bounded = ContractIdCache(max_size=2)
    early = ContractKey("SPXW", date(2024, 1, 19), Decimal("1000"), "call")
    middle = ContractKey("SPXW", date(2024, 1, 19), Decimal("2000"), "call")
    late = ContractKey("SPXW", date(2024, 1, 19), Decimal("3000"), "call")
    bounded.store({early: 1, middle: 2})
    assert bounded.get(early) == 1
    bounded.store({late: 3})
    assert bounded.get(middle) is None
    assert bounded.get(early) == 1
    with pytest.raises(LoadError):
        ContractIdCache(max_size=0)


def test_contract_cache_is_per_engine() -> None:
    """Two engines do not share contract ids."""

    class _Engine:
        """Stand-in object. The cache is keyed by the engine itself."""

    first = _Engine()
    second = _Engine()
    assert contract_cache_for(cast(Engine, first)) is contract_cache_for(cast(Engine, first))
    assert contract_cache_for(cast(Engine, first)) is not contract_cache_for(cast(Engine, second))


def test_temp_tables_are_reused_instead_of_dropped() -> None:
    """A batch prepares a stable temp table and truncates it."""
    create, truncate = temp_prepare_sql(
        "tmp_theta_facts_greeks_first_order",
        (("contract_id", "bigint"), ("lambda", "numeric(18,8)"), ("right", "text")),
    )
    assert create.startswith("CREATE TEMP TABLE IF NOT EXISTS tmp_theta_facts_greeks_first_order ")
    assert "ON COMMIT DELETE ROWS" in create
    assert "ON COMMIT DROP" not in create
    assert '"lambda"' in create
    assert '"right"' in create
    assert truncate == "TRUNCATE tmp_theta_facts_greeks_first_order"
    with pytest.raises(LoadError):
        temp_prepare_sql("tmp_theta_facts_quotes", (("bid", "varchar"),))
    with pytest.raises(LoadError):
        temp_prepare_sql("TempQuotes", (("bid", "numeric(18,8)"),))


def test_requeue_and_touch_update_one_chunk_at_a_time() -> None:
    """Hundreds of progress rows share one UPDATE, and a second chunk starts over."""
    connection = _UpdateConnection()
    store = PostgresProgressStore(cast(Connection, connection))
    assert store._requeue([]) == 0
    assert connection.statements == []

    base = date(2024, 1, 2)
    jobs = [_job("quotes", base + timedelta(days=index + 1), 60) for index in range(_INSERT_BATCH + 1)]
    updated = store._requeue(list(reversed(jobs)))
    assert updated == _INSERT_BATCH + 1
    assert len(connection.statements) == 2
    first, second = connection.statements
    assert first.count("CAST(:dataset_") == _INSERT_BATCH
    assert second.count("CAST(:dataset_") == 1
    assert "row_count = 0" in first
    assert "error = NULL" in first
    assert "status = 'failed'" in first
    assert "status = 'pending'" in first
    assert connection.params[0]["dataset_0"] == "quotes"
    assert connection.params[0]["expiration_0"] == base + timedelta(days=1)

    touch = _UpdateConnection()
    touch_store = PostgresProgressStore(cast(Connection, touch))
    touched = touch_store._touch(
        [
            _job("quotes", date(2024, 2, 1), 900),
            _job("eod", date(2024, 1, 3), None),
        ]
    )
    assert touched == 2
    assert len(touch.statements) == 1
    statement = touch.statements[0]
    assert "status = 'pending'" in statement
    assert "error" not in statement
    assert "row_count" not in statement
    assert touch.params[0]["dataset_0"] == "eod"
    assert touch.params[0]["interval_s_0"] is None
    assert touch.params[0]["interval_s_1"] == 900

    duplicate = _UpdateConnection()
    duplicate_store = PostgresProgressStore(cast(Connection, duplicate))
    same = _job("ohlc", date(2024, 1, 19), 60)
    changed = _job("ohlc", date(2024, 1, 19), 900)
    assert duplicate_store._requeue([same, changed]) == 1
    assert duplicate.params[0]["interval_s_0"] == 900
    assert "dataset_1" not in duplicate.params[0]

    with pytest.raises(ProgressError):
        duplicate_store._update_jobs([same], "rewrite")


def _theta_command(name: str) -> TyperCommand:
    """Return one registered theta subcommand.

    Args:
        name: Command name, such as ``backfill``.

    Returns:
        The command Typer registers under ``curator theta``. Options are read
        from this object. Rendered help is not used, because Rich inserts ANSI
        resets at hyphens when color is on, so ``--exact-counts`` is not one
        contiguous string in a styled 80-column help panel.

    Raises:
        AssertionError: ``theta`` or ``name`` is not registered.
    """
    click_app = typer.main.get_command(app)
    if not isinstance(click_app, TyperGroup):
        raise AssertionError("curator CLI is not a command group")
    root = click_app.make_context("curator", [])
    theta = click_app.get_command(root, "theta")
    if not isinstance(theta, TyperGroup):
        raise AssertionError("theta command is not registered")
    theta_ctx = theta.make_context("theta", [], parent=root)
    command = theta.get_command(theta_ctx, name)
    if not isinstance(command, TyperCommand):
        raise AssertionError(f"{name} is not a theta command")
    return command


def _option(command: TyperCommand, flag: str) -> TyperOption:
    """Return one long option from a theta command.

    Args:
        command: Registered theta subcommand.
        flag: Long option name, including the leading dashes.

    Returns:
        The Click option registered under ``flag``.

    Raises:
        AssertionError: ``flag`` is not an option on ``command``.
    """
    for param in command.params:
        if flag in param.opts and isinstance(param, TyperOption):
            return param
    raise AssertionError(f"{flag} is not registered")


def test_batch_size_defaults_to_fifty_thousand() -> None:
    """Load commands copy 50000 rows per insert and can still request exact counts."""
    assert DEFAULT_BATCH_SIZE == 50_000
    assert Settings.model_fields["batch_size"].default == DEFAULT_BATCH_SIZE
    assert inspect.signature(run_backfill).parameters["batch_size"].default == DEFAULT_BATCH_SIZE
    assert inspect.signature(run_backfill).parameters["exact_counts"].default is False
    with pytest.raises(Exception, match="batch_size must be >= 1"):
        Settings(_env_file=None, batch_size=0, database_url=None)
    for name, required in (
        ("backfill", ["--start", "2024-01-02", "--end", "2024-01-02"]),
        ("load-day", ["--date", "2024-01-02"]),
    ):
        command = _theta_command(name)
        batch = _option(command, "--batch-size")
        exact = _option(command, "--exact-counts")
        assert batch.default == DEFAULT_BATCH_SIZE
        assert batch.envvar == "THETADATA_BATCH_SIZE"
        assert exact.is_flag is True
        assert exact.default is False
        parsed = command.make_context(name, [*required, "--batch-size", "2500", "--exact-counts"])
        assert parsed.params["batch_size"] == 2500
        assert parsed.params["exact_counts"] is True
        defaults = command.make_context(name, required)
        assert defaults.params["batch_size"] == DEFAULT_BATCH_SIZE
        assert defaults.params["exact_counts"] is False
    nightly = _theta_command("nightly")
    assert _option(nightly, "--batch-size").default == DEFAULT_BATCH_SIZE
    assert _option(nightly, "--batch-size").envvar == "THETADATA_BATCH_SIZE"
    assert all("--exact-counts" not in param.opts for param in nightly.params)
    with pytest.raises(Exception, match="No such option: --exact-counts"):
        nightly.make_context("nightly", ["--exact-counts"])


def test_engines_skip_pre_ping() -> None:
    """Fact, default, and progress engines do not ping before each checkout.

    The URL is a dummy postgresql URL. Creating the engine does not connect.
    """
    url = "postgresql://unused:unused@127.0.0.1:1/unused"
    worker = open_engine(url, pool_size=1, max_overflow=1)
    default = open_engine(url)
    try:
        assert worker.pool._pre_ping is False
        assert default.pool._pre_ping is False
        with open_progress_engine(url) as progress:
            assert progress is not None
            assert progress.pool._pre_ping is False
    finally:
        worker.dispose()
        default.dispose()
