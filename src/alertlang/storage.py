"""Shared parameterized SQL for a local test store and an async PostgreSQL pool."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from importlib.resources import files
from typing import Any, Protocol

Row = dict[str, Any]


class Tx(Protocol):
    lock: str
    skip: str

    async def query(self, sql: str, *params: object) -> list[Row]: ...
    async def now(self) -> int: ...


class Store(Protocol):
    durable: bool

    def tx(self) -> AbstractAsyncContextManager[Tx]: ...


def schema() -> str:
    return files("alertlang").joinpath("migrations/001.sql").read_text(encoding="utf-8")


class MemoryStore:
    """Single-process simulation with the same transactional schema as PostgreSQL."""

    durable = False
    lock = skip = ""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(schema())
        self.clock = clock
        self.guard = asyncio.Lock()

    async def query(self, sql: str, *params: object) -> list[Row]:
        return [dict(row) for row in self.db.execute(sql, params)]

    async def now(self) -> int:
        return int(self.clock())

    @asynccontextmanager
    async def tx(self) -> AsyncIterator[Tx]:
        async with self.guard:
            with self.db:
                self.db.execute("BEGIN")
                yield self

    def close(self) -> None:
        self.db.close()


class PostgresTx:
    lock = " FOR UPDATE"
    skip = " FOR UPDATE OF r SKIP LOCKED"

    def __init__(self, conn: Any):
        self.conn = conn

    async def query(self, sql: str, *params: object) -> list[Row]:
        cur = await self.conn.execute(sql.replace("?", "%s"), params)
        return list(await cur.fetchall()) if cur.description else []

    async def now(self) -> int:
        return int(
            (await self.query("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint AS t"))[
                0
            ]["t"]
        )


class PostgresStore:
    durable = True

    def __init__(self, dsn: str, *, max_size: int = 8, local: bool = False):
        from psycopg.conninfo import conninfo_to_dict
        from psycopg.rows import dict_row
        from psycopg_pool import AsyncConnectionPool

        opts = conninfo_to_dict(dsn)
        if local and not (
            str(opts.get("host", "")).startswith("/")
            or opts.get("host") in {"localhost", "127.0.0.1", "::1"}
        ):
            raise ValueError("local mode requires explicit loopback or Unix socket")
        kwargs: dict[str, Any] = {"row_factory": dict_row}
        if not local:
            kwargs["sslmode"] = "verify-full"
        elif "hostaddr" in opts or "," in str(opts.get("host", "")):
            raise ValueError("Use one local host")
        self.local = local
        self.pool: Any = AsyncConnectionPool(
            dsn, kwargs=kwargs, min_size=1, max_size=max_size, open=False, timeout=10
        )

    async def open(self) -> None:
        await self.pool.open(wait=True)

    async def close(self) -> None:
        await self.pool.close()

    @asynccontextmanager
    async def tx(self) -> AsyncIterator[Tx]:
        async with self.pool.connection() as conn, conn.transaction():
            await conn.execute("SET LOCAL statement_timeout = '10s'")
            yield PostgresTx(conn)

    async def migrate(self) -> None:
        async with self.tx() as tx:
            await tx.query("SELECT pg_advisory_xact_lock(85730014)")
            await tx.query("CREATE TABLE IF NOT EXISTS al_schema(version INTEGER PRIMARY KEY)")
            if await tx.query("SELECT version FROM al_schema WHERE version>1"):
                raise RuntimeError("Newer schema detected")
            if not await tx.query("SELECT version FROM al_schema WHERE version=1"):
                for statement in schema().split(";"):
                    if statement.strip():
                        await tx.query(statement)
                await tx.query("INSERT INTO al_schema VALUES(1)")


async def migrate() -> None:
    import os

    store = PostgresStore(
        os.environ["ALERTLANG_DSN"], local=os.environ.get("ALERTLANG_LOCAL") == "1"
    )
    await store.open()
    try:
        await store.migrate()
    finally:
        await store.close()
