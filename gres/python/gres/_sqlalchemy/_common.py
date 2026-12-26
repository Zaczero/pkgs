"""State and pure logic shared by the asyncio and synchronous DBAPI adapters.

The synchronous adapter imports this module, so it must not depend on greenlet
or `sqlalchemy.util.concurrency`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeVar

from gres import Codec, Identifier
from gres._lib import TransactionControl, row_count
from gres.errors import InterfaceError

if TYPE_CHECKING:
    from collections.abc import Callable

    from gres import Connection, SyncConnection
    from gres._lib import Description, SessionHandle

Column = tuple[str, int, None, None, None, None, None]


def columns(desc: Description) -> list[Column] | None:
    return (
        [
            (name, oid, None, None, None, None, None)
            for name, oid in zip(desc.names, desc.columns, strict=True)
        ]
        if desc.returns_rows
        else None
    )


class BufferedCursor:
    """Buffered positional results; description survives an empty SELECT."""

    __slots__ = ('_pos', '_rows', 'arraysize', 'description', 'rowcount')

    def __init__(self) -> None:
        self.arraysize = 1
        self.rowcount = -1
        self.description: list[Column] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0

    def load(
        self, desc: Description, tag: str, rows: list[tuple[Any, ...]]
    ) -> None:
        """Replace the buffered result with a completed statement's."""
        self.description = columns(desc)
        count = row_count(tag)
        self.rowcount = -1 if count is None else count
        self._rows = rows
        self._pos = 0

    def fetchone(self) -> tuple[Any, ...] | None:
        pos = self._pos
        rows = self._rows
        if pos < len(rows):
            self._pos = pos + 1
            return rows[pos]
        return None

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        n = self.arraysize if size is None else size
        if n <= 0:
            return []
        pos = self._pos
        end = pos + n
        self._pos = end
        return self._rows[pos:end]

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._rows
        pos = self._pos
        self._rows = []
        self._pos = 0
        return rows if pos == 0 else rows[pos:]

    def close(self) -> None:
        self._rows = []
        self._pos = 0


class _Closable(Protocol):
    def close(self) -> None: ...


_Stream = TypeVar('_Stream', bound=_Closable)


class SessionState(Generic[_Stream]):
    """Transaction options and the open stream cursor of one DBAPI session."""

    def __init__(self) -> None:
        self.isolation: str | None = None
        self.readonly: bool | None = None
        self.deferrable: bool | None = None
        self.active_stream: _Stream | None = None

    def _close_stream(self) -> None:
        if self.active_stream is not None:
            self.active_stream.close()

    def transaction_control(self) -> TransactionControl | None:
        """Control for the next transaction, or `None` under AUTOCOMMIT."""
        if self.isolation == 'AUTOCOMMIT':
            return None
        isolation = (
            None if self.isolation is None else self.isolation.lower().replace(' ', '_')
        )
        return TransactionControl(isolation, self.readonly, self.deferrable)


def reusable_backend(db: Connection | SyncConnection) -> SessionHandle:
    """Return the idle backend to reset before the session goes back to the pool."""
    backend = db._backend
    if backend is None or db._closed or db._phase is not None:
        raise InterfaceError('cannot return a closed Gres session to the pool')
    return backend


def add_json_codecs(
    settings: dict[str, Any], json_deserializer: Callable[[str], object] | None
) -> None:
    """Route `json` and `jsonb` results through SQLAlchemy's deserializer, if any."""
    if json_deserializer is None:
        return

    def decode(payload: memoryview) -> object:
        return json_deserializer(str(payload, 'utf-8'))

    settings['adapters'] = (
        *settings.get('adapters', ()),
        *(
            Codec(Identifier('pg_catalog', name), object, format='text', decode=decode)
            for name in ('json', 'jsonb')
        ),
    )
