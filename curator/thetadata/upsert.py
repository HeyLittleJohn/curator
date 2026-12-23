"""Batch upserts for theta fact tables.

Each batch is copied into a temporary table and inserted with ``ON CONFLICT``
on TD-2's unique keys. Contracts are inserted with ``DO NOTHING`` and looked
up by natural key. A cache on the worker engine skips that insert when the id
is already known. Fact rows still update on conflict. Quote partitions are
created once per load, not in this function. Temp tables are created once per
connection and truncated between batches.

The engine hides parameters and SQLAlchemy statement logs stay quiet, so a
failed insert does not dump row values.
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any
from weakref import WeakKeyDictionary

import psycopg
from psycopg import sql
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine, create_engine

from curator.thetadata.identity import parse_strike
from curator.thetadata.jobs import PlanJob
from curator.thetadata.mapping import (
    SPECS,
    Cell,
    ContractKey,
    FactSpec,
    LoadError,
    PendingFact,
    collapse_records,
    contract_insert_sql,
    contract_lookup_sql,
    fact_insert_sql,
    fact_temp_name,
    order_records,
    sql_ident,
)
from curator.thetadata.migrate import MigrationError, to_sync_database_url
from curator.thetadata.partitions import apply_quote_partitions

_CONTRACT_CACHE_MAX = 50_000
_CONTRACT_CACHES: WeakKeyDictionary[Engine, ContractIdCache] = WeakKeyDictionary()
_CONTRACT_COLUMNS = (
    ("symbol", "text"),
    ("expiration", "date"),
    ("strike", "numeric(12,3)"),
    ("right", "text"),
)
_SQL_TYPES = frozenset(
    {
        "text",
        "date",
        "numeric(12,3)",
        "numeric(18,8)",
        "bigint",
        "integer",
        "smallint",
        "timestamptz",
    }
)


class ContractIdCache:
    """Least-recently-used map from a contract natural key to its id.

    One engine owns one cache. Batches on that engine reuse ids and skip the
    contract insert. The bound keeps a long backfill from retaining every
    SPXW contract the process has seen.

    Args:
        max_size: Maximum keys retained. The least recently used key is dropped
            past this. A single quote batch stays under the default.
    """

    def __init__(self, max_size: int = _CONTRACT_CACHE_MAX) -> None:
        """Store the bound and an empty map.

        Args:
            max_size: Maximum keys retained.

        Raises:
            LoadError: ``max_size`` is below 1.
        """
        if max_size < 1:
            raise LoadError("contract cache size must be >= 1")
        self._max_size = max_size
        self._ids: OrderedDict[ContractKey, int] = OrderedDict()

    def get(self, key: ContractKey) -> int | None:
        """Return a cached id and mark the key recently used.

        Args:
            key: Contract natural key.

        Returns:
            The surrogate id, or ``None`` when the key is not cached.
        """
        try:
            value = self._ids[key]
        except KeyError:
            return None
        self._ids.move_to_end(key)
        return value

    def store(self, found: Mapping[ContractKey, int]) -> None:
        """Remember ids, dropping the least recently used keys past the bound.

        Args:
            found: Natural key to ``theta.contracts.id``.

        Returns:
            None.
        """
        for key, value in found.items():
            self._ids[key] = value
            self._ids.move_to_end(key)
        while len(self._ids) > self._max_size:
            self._ids.popitem(last=False)


def contract_cache_for(engine: Engine) -> ContractIdCache:
    """Return the contract-id cache for an engine.

    Args:
        engine: Worker engine. The cache is kept only as long as the engine is
            alive, so disposing the engine drops the ids.

    Returns:
        The cache for this engine. A second call returns the same object.
    """
    try:
        return _CONTRACT_CACHES[engine]
    except KeyError:
        cache = ContractIdCache()
        _CONTRACT_CACHES[engine] = cache
        return cache


def uncached_contract_keys(keys: Sequence[ContractKey], cache: ContractIdCache) -> list[ContractKey]:
    """Return cache misses, deduped and ordered like the contracts unique key.

    Inserting new keys in ``(symbol, expiration, strike, right)`` order keeps
    concurrent writers from locking the unique index in opposite orders.

    Args:
        keys: Contract natural keys, possibly with duplicates.
        cache: Ids already known to this worker. Hits are refreshed.

    Returns:
        Keys that still need a lookup, oldest natural key first.
    """
    missing: list[ContractKey] = []
    seen: set[ContractKey] = set()
    for key in keys:
        if key in seen or cache.get(key) is not None:
            continue
        seen.add(key)
        missing.append(key)
    missing.sort(key=lambda item: (item.symbol, item.expiration, item.strike, item.right))
    return missing


def temp_prepare_sql(table: str, columns: Sequence[tuple[str, str]]) -> tuple[str, str]:
    """Return CREATE and TRUNCATE statements for a reused temp table.

    Args:
        table: Temp table name. Must be a lowercase identifier.
        columns: Column names and SQL types from the loader's allow-list.

    Returns:
        The ``CREATE TEMP TABLE IF NOT EXISTS ... ON COMMIT DELETE ROWS``
        statement and ``TRUNCATE``. The table stays for the connection, and
        commit empties it.

    Raises:
        LoadError: The table name, a column name, or a column type is not allowed.
    """
    if not table.isidentifier() or not table.islower():
        raise LoadError("unsafe temp table")
    parts: list[str] = []
    for name, sql_type in columns:
        if sql_type not in _SQL_TYPES:
            raise LoadError("unsafe column type")
        parts.append(f"{sql_ident(name)} {sql_type}")
    create = f"CREATE TEMP TABLE IF NOT EXISTS {table} ({', '.join(parts)}) ON COMMIT DELETE ROWS"
    return create, f"TRUNCATE {table}"


def open_engine(
    database_url: str,
    *,
    pool_size: int | None = None,
    max_overflow: int | None = None,
) -> Engine:
    """Open a sync engine for one worker.

    Args:
        database_url: Postgres URL. Not logged.
        pool_size: Connection pool size. ``None`` keeps SQLAlchemy's default.
            A worker that reuses the engine passes 1.
        max_overflow: Extra connections above ``pool_size``. ``None`` keeps
            SQLAlchemy's default. A reused worker engine passes 1.

    Returns:
        An engine with echo and parameter logging off.

    Raises:
        LoadError: The URL is not a postgresql URL. The message has no URL.
    """
    _quiet_database_logs()
    try:
        url = to_sync_database_url(database_url)
    except MigrationError as exc:
        raise LoadError(str(exc)) from None
    if pool_size is None and max_overflow is None:
        return create_engine(url, echo=False, hide_parameters=True, pool_pre_ping=False)
    return create_engine(
        url,
        echo=False,
        hide_parameters=True,
        pool_pre_ping=False,
        pool_size=5 if pool_size is None else pool_size,
        max_overflow=10 if max_overflow is None else max_overflow,
    )


def ensure_quote_partitions(database_url: str, start: date, end: date) -> list[str]:
    """Create missing quote partitions for one load.

    Covers the loaded sessions and the months ``add_partitions_ahead`` would
    create from today. Partitions that already exist are not locked. Call this
    once before workers write, not from ``write_batch``.

    Args:
        database_url: Postgres URL. Not logged.
        start: First session date, inclusive.
        end: Last session date, inclusive.

    Returns:
        Partition names created by this call. Names that already existed are
        omitted.

    Raises:
        LoadError: The URL is not a postgresql URL.
        ValueError: The session range is inverted.
    """
    engine = open_engine(database_url)
    try:
        with engine.begin() as connection:
            return apply_quote_partitions(connection, start, end)
    finally:
        engine.dispose()


def write_batch(engine: Engine, job: PlanJob, facts: Sequence[PendingFact]) -> int:
    """Upsert one batch of facts.

    Args:
        engine: Worker engine. The caller owns its lifetime. Contract ids are
            cached on this engine across batches.
        job: Job the facts belong to.
        facts: Rows after the strike window.

    Returns:
        Rows written after collapsing duplicate conflict keys.

    Raises:
        LoadError: The dataset has no spec, a contract id was not returned, or
            the driver is not psycopg.
    """
    if not facts:
        return 0
    spec = SPECS[job.dataset]
    cache = contract_cache_for(engine)
    with engine.begin() as connection:
        identities = _resolve_contracts(connection, [fact.contract for fact in facts], cache)
        records: list[dict[str, Cell]] = []
        for fact in facts:
            record: dict[str, Cell] = {"contract_id": identities[fact.contract]}
            record.update(fact.values)
            records.append(record)
        collapsed = collapse_records(records, spec.conflict)
        if not collapsed:
            return 0
        ordered = order_records(collapsed, spec.conflict)
        _copy_upsert(connection, spec, ordered)
        return len(ordered)


def _quiet_database_logs() -> None:
    """Keep SQLAlchemy from logging statements or parameters.

    Returns:
        None.
    """
    for name in ("sqlalchemy", "sqlalchemy.engine", "sqlalchemy.pool"):
        logging.getLogger(name).setLevel(logging.CRITICAL)


def _resolve_contracts(
    connection: Connection,
    keys: Sequence[ContractKey],
    cache: ContractIdCache,
) -> dict[ContractKey, int]:
    """Return an id for every contract key, inserting only the cache misses.

    Args:
        connection: Open transaction.
        keys: Contract natural keys, possibly with duplicates.
        cache: Worker cache updated with any ids this call learns.

    Returns:
        A map from natural key to ``theta.contracts.id``.

    Raises:
        LoadError: A key was not found after the insert.
    """
    missing = uncached_contract_keys(keys, cache)
    if missing:
        cache.store(_insert_missing_contracts(connection, missing))
    resolved: dict[ContractKey, int] = {}
    for key in keys:
        contract_id = cache.get(key)
        if contract_id is None:
            raise LoadError("contract id was not returned")
        resolved[key] = contract_id
    return resolved


def _insert_missing_contracts(connection: Connection, keys: Sequence[ContractKey]) -> dict[ContractKey, int]:
    """Insert contract keys and return ids for both new and existing rows.

    Args:
        connection: Open transaction.
        keys: Natural keys missing from the worker cache. Already deduped.

    Returns:
        A map from natural key to ``theta.contracts.id``.

    Raises:
        LoadError: A key was not found after the insert.
    """
    driver = _driver(connection)
    rows = [(key.symbol, key.expiration, key.strike, key.right) for key in keys]
    names = [name for name, _sql_type in _CONTRACT_COLUMNS]
    _prepare_temp(connection, "tmp_theta_contracts", _CONTRACT_COLUMNS)
    with driver.cursor() as cursor:
        _copy(cursor, "tmp_theta_contracts", names, rows)
    connection.execute(text(contract_insert_sql()))
    found: dict[ContractKey, int] = {}
    for row in connection.execute(text(contract_lookup_sql())).mappings():
        found[_contract_key(row)] = int(row["id"])
    if any(key not in found for key in keys):
        raise LoadError("contract id was not returned")
    return found


def _contract_key(row: Mapping[str, Any]) -> ContractKey:
    """Build a contract key from a lookup row.

    Args:
        row: A mapping with symbol, expiration, strike, and right.

    Returns:
        The natural key. The strike is quantized to thousandths so it matches
        the key the mapper stored.

    Raises:
        LoadError: The row is not a contract key.
    """
    expiration = row["expiration"]
    if isinstance(expiration, datetime):
        expiration = expiration.date()
    if not isinstance(expiration, date):
        raise LoadError("contract id was not returned")
    try:
        return ContractKey(
            symbol=str(row["symbol"]),
            expiration=expiration,
            strike=parse_strike(row["strike"]),
            right=str(row["right"]),
        )
    except (TypeError, ValueError) as exc:
        raise LoadError("contract id was not returned") from exc


def _driver(connection: Connection) -> psycopg.Connection:
    """Return the psycopg connection behind a SQLAlchemy connection.

    Args:
        connection: Open SQLAlchemy connection.

    Returns:
        The psycopg connection in the same transaction.

    Raises:
        LoadError: The driver is not psycopg.
    """
    raw = connection.connection
    if isinstance(raw, psycopg.Connection):
        return raw
    for attr in ("dbapi_connection", "driver_connection"):
        candidate = getattr(raw, attr, None)
        if isinstance(candidate, psycopg.Connection):
            return candidate
    raise LoadError("theta upserts require psycopg")


def _prepare_temp(connection: Connection, table: str, columns: Sequence[tuple[str, str]]) -> None:
    """Create a session temp table if needed and empty it.

    Args:
        connection: Open transaction. The temp table belongs to this session.
        table: Temp table name.
        columns: Column names and SQL types.

    Returns:
        None.

    Raises:
        LoadError: The table name or a column type is not allowed.
    """
    create, truncate = temp_prepare_sql(table, columns)
    connection.execute(text(create))
    connection.execute(text(truncate))


def _copy(cursor: psycopg.Cursor, table: str, columns: Sequence[str], rows: Sequence[tuple[object, ...]]) -> None:
    """Copy rows into a temp table.

    Args:
        cursor: Cursor on the worker transaction.
        table: Temp table name.
        columns: Column names, in tuple order.
        rows: Values to copy.

    Returns:
        None.
    """
    names = sql.SQL(", ").join(sql.Identifier(name) for name in columns)
    statement = sql.SQL("COPY {} ({}) FROM STDIN").format(sql.Identifier(table), names)
    with cursor.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)


def _copy_upsert(connection: Connection, spec: FactSpec, records: Sequence[dict[str, Cell]]) -> None:
    """Copy fact records and upsert them on the conflict key.

    Rows are copied in conflict-key order so concurrent upserts lock
    overlapping keys in the same order.

    Args:
        connection: Open transaction.
        spec: Fact table shape.
        records: Records including ``contract_id``.

    Returns:
        None.
    """
    driver = _driver(connection)
    names = spec.column_names
    ordered = order_records(records, spec.conflict)
    rows = [tuple(record[name] for name in names) for record in ordered]
    temp = fact_temp_name(spec.table)
    _prepare_temp(connection, temp, spec.columns)
    with driver.cursor() as cursor:
        _copy(cursor, temp, names, rows)
    connection.execute(text(fact_insert_sql(spec)))
