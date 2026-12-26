"""Native synchronous DBAPI adapter over one dedicated SyncConnection (zero greenlet, zero asyncio)."""

from __future__ import annotations

from contextlib import ExitStack
from typing import TYPE_CHECKING, Any

from gres import SyncConnection, raw_sql
from gres._deadline import INHERIT, sync_remaining
from gres._sqlalchemy._common import (
    BufferedCursor,
    SessionState,
    add_json_codecs,
    columns,
    reusable_backend,
)
from gres._sync_batch import execute_sync_batch
from gres._sync_transaction import finish_sync_transaction
from gres.errors import Error, InterfaceError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    from gres._query import QueryParams

__all__ = ['Binary', 'Error', 'InterfaceError', 'connect', 'paramstyle']

paramstyle = 'numeric_dollar'
# SQLAlchemy wraps LargeBinary binds with the DBAPI constructor; Gres binds bytes directly.
Binary = bytes


class Cursor(BufferedCursor):
    """Buffered execution on a SyncConnection."""

    __slots__ = ('db',)

    def __init__(self, db: SyncConnection) -> None:
        super().__init__()
        self.db = db

    def execute(self, statement: str, parameters: QueryParams = ()) -> None:
        desc, tag, rows = self.db._fetch(
            raw_sql(statement, parameters),
            None,
            tuple,
            INHERIT,
            None,
            None,
            None,
            mode='cursor',
        )
        self.load(desc, tag, rows)

    def executemany(self, statement: str, parameters: Sequence[QueryParams]) -> None:
        self.close()
        self.description = None
        self.rowcount = -1
        sql = raw_sql(statement)
        with (
            self.db._observe('execute_many', sql) as observation,
            self.db._use(self.db, INHERIT) as (actor, backend, expires),
        ):
            result = execute_sync_batch(
                actor,
                backend,
                sql,
                parameters,
                observation=observation,
                expires=expires,
            )
        self.rowcount = result.row_count if result.row_count is not None else -1


class StreamCursor(Cursor):
    """A framework cursor holding one synchronous Gres portal until close or exhaustion."""

    __slots__ = ('fetch_size', 'scope', 'session', 'source')

    def __init__(
        self, session: Session, db: SyncConnection, fetch_size: int | None
    ) -> None:
        super().__init__(db)
        self.session = session
        self.fetch_size = fetch_size
        self.scope: ExitStack | None = None
        self.source: Iterator[Any] | None = None

    def execute(self, statement: str, parameters: QueryParams = ()) -> None:
        self.close()
        scope = self.db._stream_rows(
            raw_sql(statement, parameters), row=tuple, fetch_size=self.fetch_size
        )
        stack = ExitStack()
        desc, rows = stack.enter_context(scope)
        self.scope = stack
        self.session.active_stream = self
        self.source = rows
        self.description = columns(desc)

    def _take(self, count: int | None) -> list[tuple[Any, ...]]:
        result: list[tuple[Any, ...]] = []
        source = self.source
        if source is not None:
            while count is None or len(result) < count:
                row = next(source, None)
                if row is None:
                    self._finish()
                    break
                result.append(row)
        return result

    def fetchone(self) -> tuple[Any, ...] | None:
        rows = self._take(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._take(self.arraysize if size is None else size)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._take(None)

    def _finish(self) -> None:
        scope, self.scope = self.scope, None
        self.source = None
        if scope is not None:
            try:
                scope.close()
            finally:
                if self.session.active_stream is self:
                    self.session.active_stream = None

    def close(self) -> None:
        if self.scope is not None:
            self._finish()


class Session(SessionState[StreamCursor]):
    """SQLAlchemy owns transaction boundaries; SyncConnection owns the socket and completion state."""

    def __init__(self, db: SyncConnection) -> None:
        super().__init__()
        self._connection = db

    @property
    def driver_connection(self) -> SyncConnection:
        return self._connection

    def cursor(self) -> Cursor:
        return Cursor(self._connection)

    def stream_cursor(self, fetch_size: int | None) -> StreamCursor:
        return StreamCursor(self, self._connection, fetch_size)

    def begin(self) -> None:
        if (control := self.transaction_control()) is not None:
            db = self._connection
            with db._use(db, INHERIT, control=True) as (_, backend, expires):
                backend.begin_transaction_sync(control, timeout=sync_remaining(expires))

    def commit(self) -> None:
        self._close_stream()
        finish_sync_transaction(self._connection, rollback=False)

    def rollback(self) -> None:
        self._close_stream()
        finish_sync_transaction(self._connection, rollback=True)

    def reset(self) -> None:
        """Return a reusable session to its declared baseline, not just to an idle transaction."""
        self._close_stream()
        backend = reusable_backend(self._connection)
        backend.reset_sync(timeout=self._connection._cleanup_timeout)

    def close(self) -> None:
        try:
            self._close_stream()
        finally:
            self._connection.close()

    def terminate(self) -> None:
        """Discard the socket without blocking."""
        self._connection._retire()


def connect(
    *, json_deserializer: Callable[[str], object] | None = None, **settings: Any
) -> Session:
    add_json_codecs(settings, json_deserializer)
    db = SyncConnection(**settings)
    db.open()
    return Session(db)
