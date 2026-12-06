"""SQLAlchemy's synchronous DBAPI view over one dedicated asynchronous Gres session."""

from __future__ import annotations

from contextlib import AsyncExitStack
from itertools import islice
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy.engine.interfaces import AdaptedConnection
from sqlalchemy.util.concurrency import await_

from gres import Codec, Command, Connection, Identifier, raw_sql
from gres._batch import execute_batch
from gres._deadline import INHERIT
from gres._lib import Completion
from gres._transaction import begin_sql, finish_transaction
from gres.errors import Error, InterfaceError, TransactionLostError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator, Sequence

    from gres._lib import Description
    from gres._query import Bindings

__all__ = ['Binary', 'Error', 'InterfaceError', 'connect', 'paramstyle']

paramstyle = 'numeric_dollar'
# SQLAlchemy wraps LargeBinary binds with the DBAPI constructor; Gres binds bytes directly.
Binary = bytes


def columns(
    desc: Description,
) -> list[tuple[str, int, None, None, None, None, None]] | None:
    return (
        [
            (name, oid, None, None, None, None, None)
            for name, oid in zip(desc.names, desc.columns, strict=True)
        ]
        if desc.returns_rows
        else None
    )


class Cursor:
    """Buffered positional results; description survives an empty SELECT."""

    def __init__(self, db: Connection) -> None:
        self.db = db
        self.arraysize = 1
        self.rowcount = -1
        self.description: list[tuple[str, int, None, None, None, None, None]] | None = (
            None
        )
        self.rows: Iterator[tuple[Any, ...]] = iter(())

    def execute(self, statement: str, parameters: Bindings = ()) -> None:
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
        self.description = columns(desc)
        count = Command(tag).row_count
        self.rowcount = -1 if count is None else count
        self.rows = iter(rows)

    def executemany(self, statement: str, parameters: Sequence[Bindings]) -> None:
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

    def fetchone(self) -> tuple[Any, ...] | None:
        return next(self.rows, None)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return list(islice(self.rows, self.arraysize if size is None else size))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self.rows)

    async def _async_soft_close(self) -> None:
        """Buffered execution has consumed ReadyForQuery; only local rows and metadata remain."""

    def close(self) -> None:
        self.rows = iter(())


class StreamCursor(Cursor):
    """A framework cursor holds one Gres portal until result close or exhaustion."""

    def __init__(
        self, session: Session, db: Connection, fetch_size: int | None
    ) -> None:
        super().__init__(db)
        self.session = session
        self.fetch_size = fetch_size
        self.scope: AsyncExitStack | None = None
        self.source: AsyncIterator[Any] | None = None

    def execute(self, statement: str, parameters: Bindings = ()) -> None:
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


class Session(AdaptedConnection):
    """SQLAlchemy owns transaction boundaries; Gres owns the socket and its completion state."""

    def __init__(self, db: Connection) -> None:
        self._connection: Connection = db  # pyright: ignore[reportIncompatibleVariableOverride] - AdaptedConnection exposes the actual asynchronous driver, not a second DBAPI adapter.
        self.isolation: str | None = None
        self.readonly: bool | None = None
        self.deferrable: bool | None = None
        self.active_stream: StreamCursor | None = None

    def _close_stream(self) -> None:
        if self.active_stream is not None:
            self.active_stream.close()

    def cursor(self) -> Cursor:
        return Cursor(self._connection)

    def stream_cursor(self, fetch_size: int | None) -> StreamCursor:
        return StreamCursor(self, self._connection, fetch_size)

    def begin(self) -> None:
        if self.isolation != 'AUTOCOMMIT':
            isolation = (
                None
                if self.isolation is None
                else self.isolation.lower().replace(' ', '_')
            )
            await_(
                self._connection.execute(
                    raw_sql(
                        begin_sql(
                            cast('Any', isolation), self.readonly, self.deferrable
                        )
                    )
                )
            )

    async def _finish_transaction(self, *, rollback: bool) -> None:
        db = self._connection
        backend = db._backend
        if backend is None or db._closed or backend.retiring:
            lost = TransactionLostError('connection lost before transaction completion')
            lost._dispatch_state = 'not_sent'
            lost._connection_invalidated = True
            raise lost
        if backend.in_transaction:
            await finish_transaction(db, rollback, Completion())

    def commit(self) -> None:
        self._close_stream()
        await_(self._finish_transaction(rollback=False))

    def rollback(self) -> None:
        self._close_stream()
        await_(self._finish_transaction(rollback=True))

    def reset(self) -> None:
        """Return a reusable session to its declared baseline, not just to an idle transaction."""
        self._close_stream()
        backend = self._connection._backend
        if (
            backend is None
            or self._connection._closed
            or self._connection._phase is not None
        ):
            raise InterfaceError('cannot return a closed Gres session to the pool')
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
    if json_deserializer is not None:

        def decode(payload: memoryview) -> object:
            return json_deserializer(str(payload, 'utf-8'))

        settings['adapters'] = (
            *settings.get('adapters', ()),
            *(
                Codec(
                    Identifier('pg_catalog', name), object, format='text', decode=decode
                )
                for name in ('json', 'jsonb')
            ),
        )
    db = Connection(**settings)
    await_(db.open())
    return Session(db)
