"""Scratch-Postgres checks for bulk progress updates and contract inserts.

Opt in with ``THETADATA_TEST_DATABASE_URL`` and ``pytest -m postgres``.
CI deselects this marker. Rows are synthetic. The URL is never printed.
"""

from __future__ import annotations

import os
import threading
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

from curator.thetadata.jobs import PlanJob
from curator.thetadata.mapping import ContractKey, PendingFact
from curator.thetadata.migrate import run_migration, to_sync_database_url
from curator.thetadata.partitions import apply_quote_partitions
from curator.thetadata.progress import DONE, FAILED, PENDING, PostgresProgressStore
from curator.thetadata.secrets import scrub_secrets
from curator.thetadata.time import EASTERN
from curator.thetadata.upsert import open_engine, write_batch

pytestmark = pytest.mark.postgres

_SESSION = date(2024, 1, 2)
_EXPIRATION = date(2024, 1, 19)


def _require_database() -> str:
    """Return the scratch database URL or skip.

    Returns:
        The URL. It is not printed.

    Raises:
        pytest.skip.Exception: When the variable is unset.
    """
    url = os.environ.get("THETADATA_TEST_DATABASE_URL", "").strip()
    if not url:
        pytest.skip("THETADATA_TEST_DATABASE_URL is not set")
    return url


def _engine() -> Engine:
    """Open an engine without logging the URL.

    Returns:
        An engine with parameters hidden.

    Raises:
        pytest.fail.Exception: If connecting fails. The message is scrubbed.
    """
    url = to_sync_database_url(_require_database())
    try:
        engine = create_engine(url, pool_pre_ping=True, echo=False, hide_parameters=True)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return engine
    except Exception as exc:
        pytest.fail(scrub_secrets(str(exc)))


def _reset(engine: Engine) -> None:
    """Drop a previous theta schema on the scratch database.

    Args:
        engine: Open engine.

    Returns:
        None.
    """
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA IF EXISTS theta CASCADE"))


def _migrate(engine: Engine) -> None:
    """Replace the theta schema with the current head.

    Args:
        engine: Open engine.

    Returns:
        None.
    """
    _reset(engine)
    run_migration("upgrade", "head", os.environ["THETADATA_TEST_DATABASE_URL"])


def _job(dataset: str, expiration: date, interval_s: int | None) -> PlanJob:
    """Build one progress identity.

    Args:
        dataset: Dataset name.
        expiration: Expiration date.
        interval_s: Bar length, or ``None`` for a daily dataset.

    Returns:
        A plan job.
    """
    return PlanJob(
        dataset=dataset,
        trade_date=_SESSION,
        expiration=expiration,
        interval_s=interval_s,
        calendar_dte=(expiration - _SESSION).days,
    )


def _quote(key: ContractKey, bid: str, *, minute: int = 30) -> PendingFact:
    """Build one quote fact.

    Args:
        key: Contract natural key.
        bid: Bid price text.
        minute: Minute of the 09:00 America/New_York bar. Callers that write
            the same contract from several threads use different minutes so
            the fact rows do not collide.

    Returns:
        A pending quote row on the test session.
    """
    return PendingFact(
        contract=key,
        values={
            "interval_s": 60,
            "ts": datetime(2024, 1, 2, 9, minute, tzinfo=EASTERN),
            "bid_size": 1,
            "bid_exchange": 1,
            "bid": Decimal(bid),
            "bid_condition": 0,
            "ask_size": 1,
            "ask_exchange": 1,
            "ask": Decimal("1.10000000"),
            "ask_condition": 0,
        },
    )


def _contract_updates(engine: Engine) -> int:
    """Return how many contract rows Postgres has updated.

    Args:
        engine: Open engine.

    Returns:
        ``n_tup_upd`` for ``theta.contracts``.
    """
    with engine.connect() as connection:
        value = connection.execute(
            text(
                """
                SELECT COALESCE(n_tup_upd, 0)
                FROM pg_stat_user_tables
                WHERE schemaname = 'theta' AND relname = 'contracts'
                """
            )
        ).scalar_one()
    return int(value)


def _contract_id(engine: Engine, key: ContractKey) -> int:
    """Return the surrogate id for one contract.

    Args:
        engine: Open engine.
        key: Natural key.

    Returns:
        ``theta.contracts.id``.
    """
    with engine.connect() as connection:
        value = connection.execute(
            text(
                """
                SELECT id
                FROM theta.contracts
                WHERE symbol = :symbol
                  AND expiration = :expiration
                  AND strike = :strike
                  AND "right" = :right
                """
            ),
            {
                "symbol": key.symbol,
                "expiration": key.expiration,
                "strike": key.strike,
                "right": key.right,
            },
        ).scalar_one()
    return int(value)


def test_requeue_and_touch_are_single_statements() -> None:
    """Five hundred failed jobs are requeued by one UPDATE, and done rows stay done."""
    _require_database()
    engine = _engine()
    try:
        _migrate(engine)
        jobs = [_job("quotes", _SESSION + timedelta(days=index + 1), 60) for index in range(499)]
        daily = _job("eod", _SESSION + timedelta(days=20), None)
        done = _job("ohlc", _SESSION + timedelta(days=1), 60)
        pending = _job("ohlc", _SESSION + timedelta(days=2), 60)
        touched = _job("ohlc", _SESSION + timedelta(days=2), 900)
        with engine.begin() as connection:
            store = PostgresProgressStore(connection)
            store.sync([*jobs, daily, done, pending])
            for job in (*jobs, daily):
                store.mark(job, FAILED, 4, error="timeout: read timeout")
            store.mark(done, DONE, 8)

        updates: list[tuple[str, bool]] = []

        def _record(
            connection: object,
            cursor: object,
            statement: str,
            parameters: object,
            context: object,
            executemany: bool,
        ) -> None:
            """Remember UPDATE statements issued during the sync.

            Args:
                connection: Unused DBAPI connection.
                cursor: Unused cursor.
                statement: SQL text.
                parameters: Unused binds.
                context: Unused SQLAlchemy context.
                executemany: True when the driver was asked to run the statement per row.

            Returns:
                None.
            """
            del connection, cursor, parameters, context
            if statement.lstrip().upper().startswith("UPDATE"):
                updates.append((statement, executemany))

        event.listen(engine, "before_cursor_execute", _record)
        try:
            with engine.begin() as connection:
                stats = PostgresProgressStore(connection).sync([*jobs, daily, done, touched])
        finally:
            event.remove(engine, "before_cursor_execute", _record)

        assert stats.requeued_failed == 500
        assert stats.touched == 1
        assert stats.skipped_done == 1
        assert len(updates) == 2
        assert all(executemany is False for _statement, executemany in updates)
        requeue_sql = next(statement for statement, _flag in updates if "error = NULL" in statement)
        touch_sql = next(statement for statement, _flag in updates if "error = NULL" not in statement)
        assert "status = 'failed'" in requeue_sql
        assert "row_count = 0" in requeue_sql
        assert "status = 'pending'" in touch_sql
        assert "row_count" not in touch_sql

        with engine.connect() as connection:
            failed_left = connection.execute(
                text("SELECT count(*) FROM theta.progress WHERE status = 'failed'")
            ).scalar_one()
            requeued = connection.execute(
                text(
                    """
                    SELECT count(*)
                    FROM theta.progress
                    WHERE dataset = 'quotes' AND status = 'pending' AND row_count = 0 AND error IS NULL
                    """
                )
            ).scalar_one()
            daily_row = connection.execute(
                text(
                    """
                    SELECT status, interval_s, error
                    FROM theta.progress
                    WHERE dataset = 'eod'
                    """
                )
            ).one()
            done_row = connection.execute(
                text(
                    """
                    SELECT status, row_count
                    FROM theta.progress
                    WHERE dataset = 'ohlc' AND expiration = :expiration
                    """
                ),
                {"expiration": done.expiration},
            ).one()
            touched_row = connection.execute(
                text(
                    """
                    SELECT status, interval_s
                    FROM theta.progress
                    WHERE dataset = 'ohlc' AND expiration = :expiration
                    """
                ),
                {"expiration": pending.expiration},
            ).one()
        assert int(failed_left) == 0
        assert int(requeued) == 499
        assert daily_row[0] == PENDING
        assert daily_row[1] is None
        assert daily_row[2] is None
        assert done_row[0] == DONE
        assert int(done_row[1]) == 8
        assert touched_row[0] == PENDING
        assert int(touched_row[1]) == 900

        with engine.begin() as connection:
            assert PostgresProgressStore(connection)._requeue([done]) == 0
        with engine.connect() as connection:
            status = connection.execute(
                text("SELECT status FROM theta.progress WHERE dataset = 'ohlc' AND expiration = :expiration"),
                {"expiration": done.expiration},
            ).scalar_one()
        assert status == DONE
    finally:
        _reset(engine)
        engine.dispose()


def test_contract_inserts_do_not_rewrite_existing_rows() -> None:
    """A repeated contract is not updated, and a second batch skips the insert."""
    _require_database()
    engine = _engine()
    database_url = _require_database()
    try:
        _migrate(engine)
        key = ContractKey("SPXW", _EXPIRATION, Decimal("5000.000"), "call")
        other = ContractKey("SPXW", _EXPIRATION, Decimal("5005.000"), "put")
        job = _job("quotes", _EXPIRATION, 60)
        statements: list[str] = []

        def _record(
            connection: object,
            cursor: object,
            statement: str,
            parameters: object,
            context: object,
            executemany: bool,
        ) -> None:
            """Remember SQL from the worker engine.

            Args:
                connection: Unused DBAPI connection.
                cursor: Unused cursor.
                statement: SQL text.
                parameters: Unused binds.
                context: Unused SQLAlchemy context.
                executemany: Unused flag.

            Returns:
                None.
            """
            del connection, cursor, parameters, context, executemany
            statements.append(statement)

        writer = open_engine(database_url)
        event.listen(writer, "before_cursor_execute", _record)
        try:
            assert write_batch(writer, job, [_quote(key, "1")]) == 1
            first_id = _contract_id(engine, key)
            before = len(statements)
            assert write_batch(writer, job, [_quote(key, "2")]) == 1
            second_pass = statements[before:]
            assert not any("INSERT INTO theta.contracts" in statement for statement in second_pass)
            assert not any("PARTITION OF" in statement for statement in statements)
            assert _contract_id(engine, key) == first_id
            with engine.connect() as connection:
                bid = connection.execute(text("SELECT bid FROM theta.quotes")).scalar_one()
            assert Decimal(bid) == Decimal("2")
            assert write_batch(writer, job, [_quote(key, "2"), _quote(other, "3")]) == 2
            assert _contract_id(engine, key) == first_id
        finally:
            event.remove(writer, "before_cursor_execute", _record)
            writer.dispose()
        assert _contract_updates(engine) == 0

        fresh = open_engine(database_url)
        try:
            assert write_batch(fresh, job, [_quote(key, "4")]) == 1
        finally:
            fresh.dispose()
        assert _contract_id(engine, key) == first_id
        assert _contract_updates(engine) == 0
    finally:
        _reset(engine)
        engine.dispose()


def test_overlapping_contract_inserts_do_not_deadlock() -> None:
    """Concurrent writers insert the same contracts without updating them."""
    _require_database()
    engine = _engine()
    database_url = _require_database()
    try:
        _migrate(engine)
        shared = [
            ContractKey("SPXW", _EXPIRATION, Decimal("4000.000"), "call"),
            ContractKey("SPXW", _EXPIRATION, Decimal("4500.000"), "put"),
            ContractKey("SPXW", _EXPIRATION, Decimal("5100.000"), "call"),
        ]
        errors: list[str] = []
        barrier = threading.Barrier(4)

        def _write(index: int) -> None:
            """Insert the shared keys plus one key owned by this thread.

            Args:
                index: Thread number. Also the unique strike offset.

            Returns:
                None.
            """
            unique = ContractKey("SPXW", _EXPIRATION, Decimal(4600 + index), "put")
            ordered = [unique, *reversed(shared)] if index % 2 else [*shared, unique]
            job = _job("quotes", _EXPIRATION, 60)
            worker = open_engine(database_url)
            try:
                barrier.wait(timeout=30)
                write_batch(worker, job, [_quote(key, "1", minute=30 + index) for key in ordered])
            except Exception as exc:
                errors.append(scrub_secrets(str(exc)))
            finally:
                worker.dispose()

        threads = [threading.Thread(target=_write, args=(index,)) for index in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
            assert not thread.is_alive()
        assert errors == []
        assert _contract_updates(engine) == 0
        with engine.connect() as connection:
            count = connection.execute(text("SELECT count(*) FROM theta.contracts")).scalar_one()
            quotes = connection.execute(text("SELECT count(*) FROM theta.quotes")).scalar_one()
        assert int(count) == 7
        assert int(quotes) == 16
        ids = [_contract_id(engine, key) for key in shared]
        assert len(set(ids)) == 3
    finally:
        _reset(engine)
        engine.dispose()


def test_quote_partitions_are_created_once() -> None:
    """A second ensure of the same months does not emit more partition DDL."""
    _require_database()
    engine = _engine()
    try:
        _migrate(engine)
        with engine.begin() as connection:
            created = apply_quote_partitions(
                connection,
                _SESSION,
                _SESSION,
                today=date(2028, 6, 15),
            )
        assert created == ["quotes_2028_06", "quotes_2028_07", "quotes_2028_08", "quotes_2028_09"]
        with engine.begin() as connection:
            again = apply_quote_partitions(
                connection,
                _SESSION,
                _SESSION,
                today=date(2028, 6, 15),
            )
        assert again == []
        with engine.connect() as connection:
            found = connection.execute(text("SELECT 1 FROM pg_class WHERE relname = 'quotes_2028_06'")).scalar_one()
        assert found == 1
    finally:
        _reset(engine)
        engine.dispose()
