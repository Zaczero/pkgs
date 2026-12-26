"""SQLAlchemy's synchronous DBAPI view over one dedicated asynchronous Gres session."""

from __future__ import annotations

from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Any

from sqlalchemy.engine.interfaces import AdaptedConnection
from sqlalchemy.util.concurrency import await_

from gres import Connection, raw_sql
from gres._batch import execute_batch
from gres._deadline import INHERIT
from gres._sqlalchemy._common import (
    BufferedCursor,
    SessionState,
    add_json_codecs,
    columns,
    reusable_backend,
)
from gres._transaction import finish_transaction
from gres.errors import Error, InterfaceError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Sequence

    from gres._lib import TransactionControl
    from gres._query import QueryParams

__all__ = ['Binary', 'Error', 'InterfaceError', 'connect', 'paramstyle']

paramstyle = 'numeric_dollar'
# SQLAlchemy wraps LargeBinary binds with the DBAPI constructor; Gres binds bytes directly.
Binary = bytes


class Cursor(BufferedCursor):
    """Buffered execution on a Connection."""

    __slots__ = ('db',)

    def __init__(self, db: Connection) -> None:
        super().__init__()
        self.db = db

    def execute(self, statement: str, parameters: QueryParams = ()) -> None:
        desc, tag, rows = await_(
            self.db._fetch(
                raw_sql(statement, parameters),
                None,
                tuple,
                INHERIT,
                None,
                None,
                None,
                mode='cursor',
            )
        )
        self.load(desc, tag, rows)

    def executemany(self, statement: str, parameters: Sequence[QueryParams]) -> None:
        async def run() -> int:
            sql = raw_sql(statement)
            with self.db._observe('execute_many', sql) as observation:
                async with self.db._operation(INHERIT) as (actor, backend):
                    result = await execute_batch(
                        actor, backend, sql, parameters, observation=observation
                    )
            return result.row_count if result.row_count is not None else -1

        self.close()
        self.description = None
        self.rowcount = -1
        self.rowcount = await_(run())

    async def _async_soft_close(self) -> None:
        """Buffered execution has consumed ReadyForQuery; only local rows and metadata remain."""


class StreamCursor(Cursor):
    """A framework cursor holds one Gres portal until result close or exhaustion."""

    __slots__ = ('fetch_size', 'scope', 'session', 'source')

    def __init__(
        self, session: Session, db: Connection, fetch_size: int | None
    ) -> None:
        super().__init__(db)
        self.session = session
        self.fetch_size = fetch_size
        self.scope: AsyncExitStack | None = None
        self.source: AsyncIterator[Any] | None = None

    def execute(self, statement: str, parameters: QueryParams = ()) -> None:
        self.close()
        scope = self.db._stream_rows(
            raw_sql(statement, parameters), row=tuple, fetch_size=self.fetch_size
        )
        stack = AsyncExitStack()
        desc, rows = await_(stack.enter_async_context(scope))
        self.scope = stack
        self.session.active_stream = self
        self.source = rows
        self.description = columns(desc)

    async def _take(self, count: int | None) -> list[tuple[Any, ...]]:
        result: list[tuple[Any, ...]] = []
        source = self.source
        if source is not None:
            while count is None or len(result) < count:
                row = await anext(source, None)
                if row is None:
                    await self._finish()
                    break
                result.append(row)
        return result

    def fetchone(self) -> tuple[Any, ...] | None:
        rows = await_(self._take(1))
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return await_(self._take(self.arraysize if size is None else size))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return await_(self._take(None))

    async def _finish(self) -> None:
        scope, self.scope = self.scope, None
        self.source = None
        if scope is not None:
            try:
                await scope.aclose()
            finally:
                if self.session.active_stream is self:
                    self.session.active_stream = None

    def close(self) -> None:
        if self.scope is not None:
            await_(self._finish())


class Session(SessionState[StreamCursor], AdaptedConnection):
    """SQLAlchemy owns transaction boundaries; Gres owns the socket and its completion state."""

    def __init__(self, db: Connection) -> None:
        super().__init__()
        self._connection: Connection = db  # pyright: ignore[reportIncompatibleVariableOverride] - AdaptedConnection exposes the actual asynchronous driver, not a second DBAPI adapter.

    def cursor(self) -> Cursor:
        return Cursor(self._connection)

    def stream_cursor(self, fetch_size: int | None) -> StreamCursor:
        return StreamCursor(self, self._connection, fetch_size)

    def begin(self) -> None:
        if (control := self.transaction_control()) is not None:
            await_(self._begin_transaction(control))

    async def _begin_transaction(self, control: TransactionControl) -> None:
        db = self._connection
        async with db._use(INHERIT, control=db) as (_, backend):
            await backend.begin_transaction(control)

    def commit(self) -> None:
        self._close_stream()
        await_(finish_transaction(self._connection, rollback=False))

    def rollback(self) -> None:
        self._close_stream()
        await_(finish_transaction(self._connection, rollback=True))

    def reset(self) -> None:
        """Return a reusable session to its declared baseline, not just to an idle transaction."""
        self._close_stream()
        backend = reusable_backend(self._connection)
        await_(backend.reset())

    def close(self) -> None:
        try:
            self._close_stream()
        finally:
            await_(self._connection.aclose())

    def terminate(self) -> None:
        """Discard the socket without awaiting; the pool calls this outside an event-loop context."""
        self._connection._retire()


def connect(
    *, json_deserializer: Callable[[str], object] | None = None, **settings: Any
) -> Session:
    add_json_codecs(settings, json_deserializer)
    db = Connection(**settings)
    await_(db.open())
    return Session(db)
