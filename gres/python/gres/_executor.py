"""Query execution shared by a connection and the scope that currently owns its session."""

import asyncio
import sys
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    nullcontext,
)
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Protocol,
    cast,
    overload,
)

from gres import errors
from gres._adapters import Binding, ColumnBindings
from gres._arrow import ArrowStream, Prefetched
from gres._arrow_schema import (
    ResultSchema,
    arrow_result,
    requested_schema,
    spatial_columns,
)
from gres._batch import run_batch
from gres._command import BatchResult, Command
from gres._copy import _Buffer, transfer
from gres._copy_arrow import copy_from_arrow
from gres._copy_rows import copy_from_rows
from gres._deadline import INHERIT, InheritType, duration, expires_after, remaining
from gres._decoding import Decoding
from gres._identifier import Identifier
from gres._lib import (
    ArrowPortal,
    CopyOutput,
    Description,
    Portal,
    PreparedStatement,
    Projection,
    RowBatch,
    SessionHandle,
)
from gres._prepared import prepare_query
from gres._query import Bindings, Query, Source, compile_copy, compile_query
from gres._resource import SessionResource
from gres._rows import (
    RowCheck,
    _Scalar,
    project_one,
    row_check,
    row_factory,
    row_projection,
)
from gres._stream import Rows, fetch_count, open_stream
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from arro3.core import Table
    from arro3.core.types import (
        ArrowArrayExportable,
        ArrowSchemaExportable,
        ArrowStreamExportable,
    )

    from gres._connection import Connection
    from gres._telemetry import Observation, Telemetry
    from gres._transaction import Transaction, _Scope

if sys.version_info >= (3, 13):
    from typing import TypeVar, TypeVarTuple, Unpack
else:
    from typing_extensions import TypeVar, TypeVarTuple, Unpack

_Ts = TypeVarTuple('_Ts', default=Unpack[tuple[object, ...]])
_T = TypeVar('_T', default=object)


class _NamedRow(Protocol):
    """A `NamedTuple` row class. Matched before plain tuples so its own type is preserved."""

    def _asdict(self) -> dict[str, Any]: ...


_N = TypeVar('_N', bound=_NamedRow)


_NO_OBSERVATION = nullcontext()
_FETCH_OPERATION = {
    'all': 'fetch_all',
    'one': 'fetch_one',
    'optional': 'fetch_optional',
    'cursor': 'execute',
}


IsolationLevel = Literal[
    'read_uncommitted', 'read_committed', 'repeatable_read', 'serializable'
]
"""Transaction isolation levels accepted by `transaction(isolation=...)`."""


class Executor(SessionResource):
    """SQL execution interface shared by pools, connections, and transactions.

    Type a query helper's parameter as `Executor` so callers can pass a pool,
    connection, or transaction. Do not construct `Executor` directly.

    Positional parameters use `$1`, `$2`, ... and named parameters use `$name`
    with a mapping. Common keyword options across query methods:

    - `row`: Result shape — `dict` (default), `tuple`, a typed `tuple[...]` /
      `TypedDict` / `NamedTuple` / dataclass, `scalar(...)`, or a callable.
    - `prepare`: Override automatic statement preparation (`True` / `False`);
      `None` uses the connection's `auto_prepare` setting.
    - `decoding`: Per-call `Decoding` overrides; unspecified fields inherit the
      connection policy.
    - `adapters`: Sequence of `EnumBinding`, `CompositeBinding`, `Adapter`, or
      `Codec` overrides replacing the connection's adapters for this call.
    - `column_adapters`: Mapping of result column name or zero-based index to a
      decoding binding for this call.
    - `timeout`: Monotonic budget in seconds. `INHERIT` (default) uses the
      connection or pool `operation_timeout`; `None` disables the deadline.
    """

    _signals: 'Telemetry | None' = None

    def _observe(
        self,
        name: str,
        sql: Source | Query | None = None,
        *,
        parameterized: bool = False,
    ) -> AbstractContextManager['Observation | None']:
        signals = self._signals
        return (
            _NO_OBSERVATION
            if signals is None
            else signals.operation(name, sql, parameterized=parameterized)
        )

    @property
    def _query_timeout(self) -> float | None:
        raise NotImplementedError

    @property
    def _active_scope(self) -> '_Scope | None':
        """The open transaction that a transaction entered on this handle nests in."""
        return None

    def _borrow(
        self, expires: float | None
    ) -> AbstractAsyncContextManager['_SessionExecutor']:
        raise NotImplementedError

    def _operation_deadline(self, timeout: float | InheritType | None) -> float | None:
        return expires_after(
            self._query_timeout
            if isinstance(timeout, InheritType)
            else duration(timeout, 'timeout')
        )

    def _operation(
        self, timeout: float | InheritType | None
    ) -> AbstractAsyncContextManager[tuple['_SessionExecutor', SessionHandle]]:
        raise NotImplementedError

    def invalidate_types(self) -> None:
        """Discard cached type metadata after a committed type migration. No SQL is sent."""
        raise NotImplementedError

    async def execute(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Execute trusted SQL and discard result rows; return the last command."""
        with self._observe('execute', sql) as observation:
            async with self._operation(timeout) as (actor, backend):
                reset_after = actor._reset_after
                if isinstance(sql, str) and params is None and '$' not in sql:
                    return Command(await backend.execute(sql, reset_after=reset_after))
                selected = actor._connection._adapters.select(adapters)
                text, bound, checks, origins = await compile_query(
                    backend, sql, params, selected, observation
                )
                if not bound and checks is None:
                    return Command(await backend.execute(text, reset_after=reset_after))
                desc = await backend.describe(
                    text,
                    False,
                    False,
                    checks,
                    origins,
                    prepare,
                )
                plan, values = await TypePlan.prepare(
                    backend,
                    desc,
                    bound,
                    False,
                    False,
                    selected,
                    max_value_bytes=actor._connection._max_value_bytes,
                    row_output=False,
                )
                tag, _ = await backend.fetch(
                    desc,
                    values,
                    None if plan is None else plan.wire,
                    False,
                    reset_after=reset_after,
                )
                return Command(tag)

    def transaction(
        self,
        *,
        isolation: IsolationLevel | None = None,
        read_only: bool | None = None,
        deferrable: bool | None = None,
        timeout: float | None = None,
    ) -> 'Transaction':
        """Create a transaction context; `BEGIN` runs on entry, not construction.

        Entered on a connection or transaction that already has a transaction open,
        this creates a savepoint of the innermost open transaction: it can roll back
        alone and commits with the enclosing transaction. A savepoint keeps the
        enclosing isolation level and access mode, so passing `isolation`,
        `read_only`, or `deferrable` raises `ConfigurationError`.

        `timeout` sets a monotonic deadline in seconds for the whole transaction;
        `None` (default) sets no transaction deadline and does not inherit
        `operation_timeout`. A savepoint's `timeout` can only shorten the enclosing
        deadline. A pool's transaction checks out its own session.
        """
        from gres._transaction import Transaction

        return Transaction(
            self, isolation, read_only, deferrable, duration(timeout, 'timeout')
        )

    async def execute_many(
        self,
        sql: Source | Query,
        parameter_sets: Iterable[Bindings] | AsyncIterable[Bindings],
        *,
        prepare: bool | None = None,
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> BatchResult:
        """Run one statement once per parameter set, discarding any rows.

        The batch is atomic. Outside a transaction it runs in its own transaction, which
        commits only if every execution succeeds. Inside a transaction it runs in that
        transaction; a failure after the first execution was sent leaves the transaction
        to be rolled back. Lazy producers advance only after the previous execution is
        acknowledged. `prepare` overrides automatic statement preparation for this batch.
        """
        with self._observe('execute_many', sql) as observation:
            expires = self._operation_deadline(timeout)
            async with self._borrow(expires) as actor:
                return await run_batch(
                    actor,
                    sql,
                    parameter_sets,
                    adapters,
                    prepare,
                    remaining(expires),
                    observation,
                )

    async def copy_from_arrow(
        self,
        table: str | Identifier,
        source: 'ArrowStreamExportable | ArrowArrayExportable | Iterable[ArrowArrayExportable] | AsyncIterable[ArrowArrayExportable]',
        *,
        columns: Sequence[str] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Write Arrow columns into a table with binary COPY; a standalone call commits its own transaction.

        The source is a record batch, a table or reader exporting an Arrow C stream, an
        iterable of record batches such as a list, or an async iterable of record batches
        such as an open `stream_arrow` result. A synchronous iterable is consumed on a
        worker thread, one batch at a time. Keep each batch's buffers unchanged until
        Gres requests the next batch or the transfer ends.

        Each source field fills the table column of the same name. `columns` selects
        which fields to write; by default every field of the source is written. An
        empty source that advertises no schema writes nothing and reports `COPY 0`.
        """
        with self._observe('copy_from_arrow', 'COPY'):
            expires = self._operation_deadline(timeout)
            async with self._borrow(expires) as actor:
                return await copy_from_arrow(
                    actor, table, source, columns, remaining(expires)
                )

    async def copy_from_rows(
        self,
        table: str | Identifier,
        rows: Iterable[object] | AsyncIterable[object],
        *,
        columns: Sequence[str],
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Stream rows into the selected columns with binary COPY; a standalone call commits its own transaction.

        A tuple, list or other sequence supplies values by position, and a mapping by key.
        Any other record, such as a NamedTuple, dataclass, attrs class, pydantic model or
        msgspec struct, supplies them by attribute name, so its field order does not matter.
        """
        with self._observe('copy_from_rows', 'COPY'):
            expires = self._operation_deadline(timeout)
            async with self._borrow(expires) as actor:
                return await copy_from_rows(
                    actor,
                    table,
                    rows,
                    columns,
                    remaining(expires),
                    actor._connection._adapters.select(adapters),
                )

    async def copy_in(
        self,
        sql: Source | Query,
        chunks: Iterable[_Buffer] | AsyncIterable[_Buffer],
        *,
        params: Bindings | None = None,
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Feed buffers to one COPY FROM STDIN statement. The producer starts only after the server requests data."""
        with self._observe('copy_in', sql):
            if isinstance(chunks, (bytes, bytearray, memoryview)):
                error = errors.EncodingError(
                    'chunks must be an iterable or async iterable of buffers; '
                    'wrap a single buffer in a list or tuple'
                )
                error._dispatch_state = 'not_sent'
                error._connection_invalidated = False
                error._phase = 'encode'
                raise error
            async with self._operation(timeout) as (actor, backend):
                text, checks = await compile_copy(
                    backend, sql, params, actor._connection._adapters.select(adapters)
                )
                return await transfer(actor, backend, text, chunks, checks)

    @asynccontextmanager
    async def copy_out(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[AsyncIterator[bytes], None]:
        """Stream raw bytes from one COPY TO STDOUT statement within an async context.

        Chunks may split rows. Binary output includes the PostgreSQL binary COPY
        header, tuple framing, and trailer. For typed query results, use
        [`stream`][gres.Executor.stream] for Python rows or
        [`stream_arrow`][gres.Executor.stream_arrow] for Arrow record batches.
        """
        with self._observe('copy_out', sql):

            async def start(
                actor: _SessionExecutor, backend: SessionHandle
            ) -> tuple[CopyOutput, None]:
                text, checks = await compile_copy(
                    backend, sql, params, actor._connection._adapters.select(adapters)
                )
                return await backend.copy_out(text, checks), None

            async with open_stream(self, start, timeout) as (reader, _):
                yield reader

    @overload
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[dict[str, object]]: ...
    @overload
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_N]: ...
    @overload
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[tuple[*_Ts]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[tuple[*_Ts]]: ...
    @overload
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[dict[str, _T]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[dict[str, _T]]: ...
    @overload
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T] | Callable[..., _T],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_T]: ...
    async def fetch_all(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> list[Any]:
        """Return every row in server order."""
        return await self._fetch(
            sql,
            params,
            row,
            timeout,
            decoding,
            adapters,
            column_adapters,
            prepare=prepare,
            mode='all',
        )

    @overload
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, object]: ...
    @overload
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N: ...
    @overload
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[tuple[*_Ts]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> tuple[*_Ts]: ...
    @overload
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[dict[str, _T]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, _T]: ...
    @overload
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T] | Callable[..., _T],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T: ...
    async def fetch_one(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Any:
        """Return exactly one row after command completion, or raise `CardinalityError`."""
        return await self._fetch(
            sql,
            params,
            row,
            timeout,
            decoding,
            adapters,
            column_adapters,
            prepare=prepare,
            mode='one',
        )

    @overload
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, object] | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[tuple[*_Ts]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> tuple[*_Ts] | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[dict[str, _T]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, _T] | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T] | Callable[..., _T],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T | None: ...
    async def fetch_optional(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Any:
        """Return the only row, or `None` when the query returns no rows.

        Multiple rows raise `CardinalityError`. With `row=scalar(T | None)`,
        a row whose column decodes to `None` also returns `None`. To tell the
        cases apart, use `fetch_one` if a row is required, or keep the value in
        its row with e.g. `row=tuple[T | None]`.
        """
        return await self._fetch(
            sql,
            params,
            row,
            timeout,
            decoding,
            adapters,
            column_adapters,
            prepare=prepare,
            mode='optional',
        )

    @overload
    def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[dict[str, object]]]: ...
    @overload
    def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_N]]: ...
    @overload
    def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[tuple[*_Ts]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[tuple[*_Ts]]]: ...
    @overload
    def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: type[dict[str, _T]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[dict[str, _T]]]: ...
    @overload
    def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T] | Callable[..., _T],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_T]]: ...
    @asynccontextmanager
    async def stream(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[AsyncIterator[Any], None]:
        """Iterate a query inside an async context. A positive `fetch_size` requests a resumable portal."""
        async with self._stream_rows(
            sql,
            params,
            row=row,
            prepare=prepare,
            decoding=decoding,
            adapters=adapters,
            column_adapters=column_adapters,
            fetch_size=fetch_size,
            timeout=timeout,
        ) as (_, rows):
            yield rows

    @asynccontextmanager
    async def _stream_rows(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[tuple[Description, Rows], None]:
        """Expose the admitted description and its incremental row reader under one session lease."""
        with self._observe('stream', sql) as observation:
            count = fetch_count(fetch_size)

            async def start(
                actor: _SessionExecutor, backend: SessionHandle
            ) -> tuple[Portal, tuple[Description, Projection]]:
                (
                    desc,
                    encoded,
                    plan,
                    factory,
                    policy,
                    check,
                    _,
                ) = await actor._prepare_rows(
                    backend,
                    sql,
                    params,
                    row,
                    decoding,
                    adapters,
                    column_adapters,
                    prepare=prepare,
                    observation=observation,
                )
                make = row_projection(factory, desc, plan, policy, check)
                return await backend.stream(
                    desc, encoded, None if plan is None else plan.wire, count
                ), (desc, make)

            async with open_stream(self, start, timeout) as (reader, (desc, make)):
                rows = Rows(reader, make)
                if observation is not None:
                    rows.first_result = observation.first_result
                try:
                    yield desc, rows
                finally:
                    rows._release()

    async def fetch_arrow(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        temporal: Literal['standard', 'exact'] = 'standard',
        geometry: Literal['geoarrow', 'exact'] = 'geoarrow',
        schema: 'ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None' = None,
        adapters: Sequence[Binding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> 'Table':
        """Fetch all result rows as an owning `arro3.core.Table`.

        The table keeps the [Arrow stream][gres.Executor.stream_arrow]'s schema
        (even for an empty result) and batch buffers without joining chunks.
        It remains valid after the connection closes. Use `stream_arrow` to
        process results without retaining the whole table in memory.

        An explicit `timeout` in seconds bounds the query through its final
        batch; `INHERIT` applies `operation_timeout` to startup and each read,
        and `None` disables the per-query deadline.
        """
        from arro3.core import Table

        async with self.stream_arrow(
            sql,
            params,
            prepare=prepare,
            temporal=temporal,
            geometry=geometry,
            schema=schema,
            adapters=adapters,
            timeout=timeout,
        ) as stream:
            batches = [batch async for batch in stream]
        return Table.from_batches(batches, schema=stream.schema)

    @asynccontextmanager
    async def stream_arrow(
        self,
        sql: Source | Query,
        params: Bindings | None = None,
        *,
        prepare: bool | None = None,
        temporal: Literal['standard', 'exact'] = 'standard',
        geometry: Literal['geoarrow', 'exact'] = 'geoarrow',
        schema: 'ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None' = None,
        adapters: Sequence[Binding] | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[ArrowStream, None]:
        """Read Arrow record batches that remain valid after the stream closes.

        The schema is available when you enter the context. PostGIS columns
        arrive as GeoArrow: a column declared with one geometry kind uses
        that kind's native layout, any other column `geoarrow.wkb`, with the CRS of the
        column's SRID (or of its first non-NULL value when the column declares none).
        A value in another CRS raises `DecodingError`. `geometry='exact'` keeps each
        value's EWKB and SRID and needs neither gometry nor `spatial_ref_sys`. `schema`
        replaces the whole result schema or, as a mapping, individual columns.
        """
        requested = requested_schema(schema)
        with self._observe('stream_arrow', sql) as observation:
            from arro3.core import RecordBatch, Schema

            if temporal not in ('standard', 'exact'):
                raise errors.ConfigurationError(
                    'Arrow temporal mode must be standard or exact'
                )
            if geometry not in ('geoarrow', 'exact'):
                raise errors.ConfigurationError(
                    'Arrow geometry mode must be geoarrow or exact'
                )
            count = fetch_count(fetch_size)

            async def start(
                actor: _SessionExecutor, backend: SessionHandle
            ) -> tuple[
                ArrowPortal,
                tuple[
                    Schema,
                    ResultSchema | None,
                    Callable[[RecordBatch | None], ResultSchema] | None,
                ],
            ]:
                selected = actor._connection._adapters.select(adapters)
                text, bound, checks, origins = await compile_query(
                    backend, sql, params, selected, observation
                )
                desc = await backend.describe(
                    text,
                    False,
                    True,
                    checks,
                    origins,
                    prepare,
                )
                # A complete Arrow schema from the caller decides every column itself.
                geoarrow = geometry == 'geoarrow' and not isinstance(requested, Schema)
                geo_columns = (
                    spatial_columns(requested, desc.names)
                    if requested is not None
                    else set[int]()
                )
                plan, encoded = await TypePlan.prepare(
                    backend,
                    desc,
                    bound,
                    not geo_columns,
                    False,  # Arrow fields select their representations independently of row decoding.
                    selected,
                    max_value_bytes=actor._connection._max_value_bytes,
                    row_output=False,
                    arrow_output=True,
                    geo_columns=geo_columns,
                    geoarrow=geoarrow,
                )
                # A reused plan keeps its Arrow result for streams without a caller schema.
                key = (temporal, geoarrow)
                arrow = (
                    plan.arrow.get(key)
                    if plan is not None and requested is None
                    else None
                )
                if arrow is None:
                    arrow = arrow_result(desc, plan, requested, temporal, geoarrow)
                    if plan is not None and requested is None:
                        plan.arrow[key] = arrow
                layout, result, conversion, finish = arrow
                wire = None if plan is None else plan.wire
                return await backend.stream_arrow(desc, encoded, wire, count, layout), (
                    result,
                    conversion,
                    finish,
                )

            async with open_stream(self, start, timeout) as (
                reader,
                (result, conversion, finish),
            ):
                source: AsyncIterator[ArrowArrayExportable] = reader
                if finish is not None:
                    first = await anext(reader, None)
                    batch = None if first is None else RecordBatch.from_arrow(first)
                    conversion = finish(batch)
                    result = conversion.schema
                    source = Prefetched(batch, reader)
                stream = ArrowStream(
                    source,
                    result,
                    conversion,
                    None if observation is None else observation.first_result,
                )
                try:
                    yield stream
                finally:
                    stream._release()

    async def _fetch(
        self,
        sql: Source | Query,
        params: Bindings | None,
        row: Any,
        timeout: float | InheritType | None,
        decoding: Decoding | None,
        adapters: Sequence[Binding] | None,
        column_adapters: ColumnBindings | None,
        *,
        prepare: bool | None = None,
        mode: Literal['all', 'one', 'optional', 'cursor'],
    ) -> Any:
        """Keep the admitted schema and completion tag alongside rows for framework cursors."""
        signals = self._signals
        with (
            _NO_OBSERVATION
            if signals is None
            else signals.operation(_FETCH_OPERATION[mode], sql)
        ) as observation:
            singular = mode in ('one', 'optional')
            async with self._operation(timeout) as (actor, backend):
                (
                    desc,
                    encoded,
                    plan,
                    factory,
                    policy,
                    check,
                    completed,
                ) = await actor._prepare_rows(
                    backend,
                    sql,
                    params,
                    row,
                    decoding,
                    adapters,
                    column_adapters,
                    prepare=prepare,
                    allow_command=mode == 'cursor',
                    fetch_singular=singular,
                    observation=observation,
                )
                if singular and completed is not None and check is None:
                    end = actor._connection._begin_conversion(actor, backend)
                    result = project_one(
                        completed[1], desc, factory, policy, mode == 'one'
                    )
                    if end is not None:
                        actor._check_conversion_deadline(end, backend)
                    return result
                make = row_projection(factory, desc, plan, policy, check)
                wire = None if plan is None else plan.wire
                tag, values = (
                    completed
                    if completed is not None
                    else await backend.fetch(
                        desc, encoded, wire, singular, reset_after=actor._reset_after
                    )
                )
                if singular:
                    return actor._single(backend, values, make, mode == 'one')
                result = await actor._materialize(backend, values, make)
                return (desc, tag, result) if mode == 'cursor' else result


class _SessionExecutor(Executor):
    """A query handle bound to one session. A transaction or savepoint has its own admission authority."""

    # A pool's one-operation lease asks the session worker to reset the session after the
    # operation's final request, so the pool can return it without a reset of its own.
    _reset_after = False

    @property
    def _connection(self) -> 'Connection':
        raise NotImplementedError

    @property
    def _query_timeout(self) -> float | None:
        return self._connection._operation_timeout

    def _borrow(
        self, expires: float | None
    ) -> AbstractAsyncContextManager['_SessionExecutor']:
        return nullcontext(self)

    def _operation(
        self, timeout: float | InheritType | None
    ) -> AbstractAsyncContextManager[tuple['_SessionExecutor', SessionHandle]]:
        return self._connection._use(self, timeout)

    def invalidate_types(self) -> None:
        """Discard cached type metadata for this session without interrupting an active result."""
        db = self._connection
        db._check_loop()
        if db._closed or db._backend is None:
            raise errors.InterfaceError('the session is not open')
        db._backend.invalidate_types()

    @overload
    def prepare(
        self,
        sql: Source | Query,
        *,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[dict[str, object]]]: ...
    @overload
    def prepare(
        self,
        sql: Source | Query,
        *,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_N]]: ...
    @overload
    def prepare(
        self,
        sql: Source | Query,
        *,
        row: type[tuple[*_Ts]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[tuple[*_Ts]]]: ...
    @overload
    def prepare(
        self,
        sql: Source | Query,
        *,
        row: type[dict[str, _T]],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[dict[str, _T]]]: ...
    @overload
    def prepare(
        self,
        sql: Source | Query,
        *,
        row: _Scalar[_T] | Callable[..., _T],
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_T]]: ...
    def prepare(
        self,
        sql: Source | Query,
        *,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[Binding] | None = None,
        column_adapters: ColumnBindings | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AbstractAsyncContextManager[PreparedStatement[Any]]:
        """Prepare one fixed-signature query on this held session. The context closes its server statement."""
        return prepare_query(
            self, sql, row, decoding, adapters, column_adapters, timeout
        )

    def _single(
        self, backend: SessionHandle, values: RowBatch, make: Projection, required: bool
    ) -> Any:
        end = self._connection._begin_conversion(self, backend)
        result = values.single(make, required)
        if end is not None:
            self._check_conversion_deadline(end, backend)
        return result

    def _check_conversion_deadline(self, end: float, backend: SessionHandle) -> None:
        now = asyncio.get_running_loop().time()
        if now >= end:
            db = self._connection
            owner = db._owner
            if (
                owner is not None
                and owner._expires is not None
                and now >= owner._expires
            ):
                db._expire()
            raise errors.TimeoutError(
                'operation deadline expired during row conversion',
                sent=True,
                invalidated=backend.retiring,
            )

    async def _materialize(
        self, backend: SessionHandle, values: RowBatch, make: Projection
    ) -> list[Any]:
        """Run user factories on the caller task after wire completion, within the operation deadline."""
        end = self._connection._begin_conversion(self, backend)
        result: list[Any] = []
        while True:
            more = values.extend(make, result)
            if end is not None:
                self._check_conversion_deadline(end, backend)
            if not more:
                break
            await asyncio.sleep(0)
        return result

    async def _prepare_rows(
        self,
        backend: SessionHandle,
        sql: Source | Query,
        params: Bindings | None,
        row: Any,
        decoding: Decoding | None,
        adapters: Sequence[Binding] | None,
        column_adapters: ColumnBindings | None,
        *,
        prepare: bool | None = None,
        allow_command: bool = False,
        fetch_singular: bool | None = None,
        observation: 'Observation | None' = None,
    ) -> tuple[
        Description,
        Sequence[object],
        TypePlan | None,
        Any,
        Decoding,
        RowCheck | None,
        tuple[str, RowBatch] | None,
    ]:
        if row is dict or row is tuple:
            scalar = False
            check = None
        else:
            scalar = isinstance(row, _Scalar)
            check = None if scalar else row_check(row)
            row = row_factory(row, scalar)
        db = self._connection
        selected = db._adapters.select(adapters)
        text, bound, checks, origins = await compile_query(
            backend, sql, params, selected, observation
        )
        policy = db._decoding._with(decoding)
        named = not scalar and row is not tuple
        completed = None
        if (
            fetch_singular is not None
            and not allow_command
            and not selected.by_name
            and not column_adapters
            and checks is None
        ):
            # The native fetch runs `check` before executing a warm statement and executes
            # only a signature it accepted; otherwise it returns the description unexecuted.
            desc, completed = await backend.fetch_described(
                text,
                bound,
                named,
                scalar,
                fetch_singular,
                origins,
                prepare,
                self._reset_after,
                None if check is None else partial(check, None, policy),
            )
        else:
            desc = await backend.describe(
                text,
                named,
                None if allow_command else True,
                checks,
                origins,
                prepare,
            )
        if completed is None:
            if scalar:
                desc.require_scalar()
                policy = cast('_Scalar[Any]', row)._decoding(policy)
            plan, values = await TypePlan.prepare(
                backend,
                desc,
                bound,
                policy.geometry == 'exact',
                policy.unknown == 'error',
                selected,
                max_value_bytes=db._max_value_bytes,
                overrides=column_adapters,
            )
        else:
            plan, values = None, bound
        return desc, values, plan, row, policy, check, completed
