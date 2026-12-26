"""Query execution shared by a connection and the scope that currently owns its session."""

import asyncio
import sys
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    AsyncIterator,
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
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    overload,
)

import gres
from gres import errors
from gres._adapters import ColumnAdapters, TypeBinding
from gres._arrow import ArrowStream, Prefetched
from gres._arrow_schema import (
    GeoArrowDefaults,
    ResultSchema,
    arrow_result,
    requested_schema,
    spatial_columns,
)
from gres._batch import run_batch
from gres._buffer import Buffer
from gres._command import BatchResult, Command
from gres._copy import transfer
from gres._copy_arrow import copy_from_arrow
from gres._copy_rows import copy_from_rows
from gres._deadline import INHERIT, InheritType, duration, expires_after, remaining
from gres._decoding import Decoding
from gres._identifier import Identifier, column_names
from gres._lib import (
    ArrowPortal,
    CopyOutput,
    Description,
    Portal,
    PreparedStatement,
    Projection,
    RowBatch,
    RowChecks,
    SessionHandle,
)
from gres._prepared import prepare_query
from gres._query import (
    Query,
    QueryParams,
    SQLSource,
    _render,
    bind_query,
    compile_copy,
    compile_query,
)
from gres._resource import SessionResource
from gres._rows import RowTarget, _Scalar, row_target
from gres._stream import Rows, fetch_count, open_stream
from gres._type_plan import TypePlan
from gres._types import ArrowGeometryMode, IsolationLevel, TemporalMode

if TYPE_CHECKING:
    from collections.abc import Callable

    if sys.version_info >= (3, 15):
        from typing import TypeForm
    else:
        from typing_extensions import TypeForm

    from arro3.core import Table
    from arro3.core.types import (
        ArrowArrayExportable,
        ArrowSchemaExportable,
        ArrowStreamExportable,
    )

    from gres._adapters import Transform
    from gres._connection import Connection
    from gres._rows import DictRow, NamedRow, TupleRow
    from gres._telemetry import Observation, Telemetry
    from gres._transaction import Transaction

if sys.version_info >= (3, 13):
    from typing import TypeVar
else:
    from typing_extensions import TypeVar


_T = TypeVar('_T', default=object)

# Match named tuples first. TypeForm preserves the arity of tuple[T] and
# the keys of a TypedDict that a generic constructor can erase. For other
# factories prefer the return type of the call (including custom __new__)
# before matching non-callable aliases and Annotated.
_N = TypeVar('_N', bound='NamedRow')
_R = TypeVar('_R', bound=tuple[object, ...] | Mapping[str, object])


_NO_OBSERVATION = nullcontext()
_FETCH_OPERATION = {
    'all': 'fetch_all',
    'one': 'fetch_one',
    'optional': 'fetch_optional',
    'cursor': 'execute',
}


_CACHED_PLAN_NOTE = (
    'hint: auto_prepare cached this statement before DDL changed its result shape; '
    'call invalidate_types() or pass prepare=False'
)


def _annotate_cached_plan_error(
    exc: BaseException, prepare: bool | None, auto_prepare: bool | None
) -> None:
    if (
        isinstance(exc, errors.NotSupportedError)
        and exc.sqlstate == '0A000'
        and 'cached plan must not change result type' in str(exc)
        and prepare is not False
        and auto_prepare is not False
        and _CACHED_PLAN_NOTE not in getattr(exc, '__notes__', ())
    ):
        exc.add_note(_CACHED_PLAN_NOTE)


class Executor(SessionResource):
    """Common interface for queries on a `Pool`, `Connection` or `Transaction`.

    Pass [`SQLSource`][gres.SQLSource] or a [`Query`][gres.Query]. Bind
    `$1`, `$2`, … with a sequence and `$name` with a mapping.
    Templates and helpers such as `insert()` capture their values. For direct
    calls, omit `params` or pass `None`.

    Query options:

    - `row`: `dict` by default, `tuple[...]` by position, or a dataclass,
      `NamedTuple` or `TypedDict` by name. For one column per row, use
      [`scalar(T)`][gres.scalar]. Other row factories receive `**columns`.
    - `prepare`: Enable or disable automatic preparation for this statement.
      `None` uses the connection's `auto_prepare` setting.
    - `decoding`: Override individual fields of the connection's `Decoding` policy.
    - `adapters`: Replace the connection's [type bindings][gres.TypeBinding] for this call.
    - `column_adapters`: Select a decoder by result column name or zero-based index.
    - `timeout`: Seconds for the operation. `INHERIT` uses the connection or
      pool's `operation_timeout`; `None` disables the operation deadline.
    """

    _signals: 'Telemetry | None' = None

    def _observe(
        self,
        name: str,
        sql: SQLSource | Query | None = None,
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
    def _active_scope(self) -> 'Transaction | None':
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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Execute trusted SQL and discard result rows; return the last command."""
        with self._observe('execute', sql) as observation:
            async with self._operation(timeout) as (actor, backend):
                reset_after = actor._reset_after
                if isinstance(sql, str) and params is None and '$' not in sql:
                    return Command(await backend.execute(sql, reset_after=reset_after))
                selected = actor._connection._adapters.select(adapters)
                raw_text, bound, origins = bind_query(
                    backend, sql, params, selected, observation
                )
                if isinstance(raw_text, str):
                    text, checks = raw_text, None
                else:
                    text, checks = await _render(backend, raw_text, selected)
                if not bound and checks is None:
                    return Command(await backend.execute(text, reset_after=reset_after))
                try:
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
                except errors.NotSupportedError as exc:
                    _annotate_cached_plan_error(
                        exc, prepare, actor._connection._auto_prepare
                    )
                    raise

    def transaction(
        self,
        *,
        isolation: IsolationLevel | None = None,
        read_only: bool | None = None,
        deferrable: bool | None = None,
        timeout: float | None = None,
    ) -> 'gres.Transaction':
        """Start a transaction on context entry. A pool checks out a session for the block.

        On a session with an active transaction, the block creates a savepoint.
        It can roll back independently but commits with the outer transaction.
        Passing `isolation`, `read_only` or `deferrable` to a savepoint raises
        `ConfigurationError`.

        `timeout` covers the whole block in seconds. The default (`None`) sets
        no transaction deadline, regardless of `operation_timeout`. A savepoint
        can shorten the outer deadline but can't extend it.
        """
        return gres.Transaction(
            self, isolation, read_only, deferrable, duration(timeout, 'timeout')
        )

    async def execute_many(
        self,
        sql: SQLSource | Query,
        parameter_sets: Iterable[QueryParams] | AsyncIterable[QueryParams],
        *,
        prepare: bool | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> BatchResult:
        """Execute a statement for each parameter set and discard any returned rows.

        Each parameter set is a mapping or positional sequence. For one
        execution with one positional value, use `[(value,)]`.

        A standalone batch commits as a unit. In an existing transaction, a
        failure after the first execution was sent requires a rollback. For an
        iterator or async iterator, Gres waits for each execution to finish
        before requesting the next parameter set.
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
        columns: list[str] | tuple[str, ...] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Load Arrow batches with binary COPY. A standalone call commits before returning.

        Pass a record batch, an Arrow C stream provider, or a sync or async
        iterable of batches. Gres reads synchronous iterables on a worker thread.
        Keep each batch's buffers unchanged until Gres requests the next batch
        or the transfer ends.

        Each source field fills the table column of the same name. Pass `columns`
        as a list or tuple of names to select fields; by default every field is written.
        Without explicit `columns`, an empty source with no schema reports `COPY 0`.
        """
        with self._observe('copy_from_arrow', 'COPY'):
            expires = self._operation_deadline(timeout)
            selected = None if columns is None else column_names(columns)
            async with self._borrow(expires) as actor:
                return await copy_from_arrow(actor, table, source, selected, expires)

    async def copy_from_rows(
        self,
        table: str | Identifier,
        rows: Iterable[object] | AsyncIterable[object],
        *,
        columns: list[str] | tuple[str, ...],
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Load rows with binary COPY. A standalone call commits before returning.

        Pass `columns` as a list or tuple of names. Gres reads sequences in that
        order, mappings by key, and named records such as `NamedTuple` and
        dataclass instances by attribute name. Use `[(value,)]` for one row
        with a single field.

        When copying from another connection's [`stream`][gres.Executor.stream],
        pass `decoding=Decoding(json='document', arrays='exact')` to the reader
        to preserve JSON documents and array bounds. `None` writes SQL NULL.
        """
        with self._observe('copy_from_rows', 'COPY'):
            expires = self._operation_deadline(timeout)
            selected = column_names(columns)
            async with self._borrow(expires) as actor:
                return await copy_from_rows(
                    actor,
                    table,
                    rows,
                    selected,
                    remaining(expires),
                    actor._connection._adapters.select(adapters),
                )

    async def copy_in(
        self,
        sql: SQLSource | Query,
        chunks: Iterable[Buffer] | AsyncIterable[Buffer],
        *,
        params: QueryParams | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Feed raw buffers to one COPY FROM STDIN statement.

        Pass `[data]` for a single buffer or use another connection's
        [`copy_out`][gres.Executor.copy_out] stream with a matching COPY format.
        Chunks may split rows. The producer starts only after the server requests data.
        For Python records use [`copy_from_rows`][gres.Executor.copy_from_rows];
        for Arrow batches use [`copy_from_arrow`][gres.Executor.copy_from_arrow].
        """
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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        adapters: Sequence[TypeBinding] | None = None,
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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'DictRow[str]' = ...,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[dict[str, object]]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: '_Scalar[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_T]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'type[_N]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_N]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TupleRow',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[tuple[object, ...]]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_R]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_R]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'Callable[..., _T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_T]: ...
    @overload
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_T]: ...
    async def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> list[Any]:
        """Return every row in server order.

        Rows default to dictionaries. Use `row=Station` for a named model,
        `row=tuple[int, str]` by position, or `row=scalar(int)` for a single column.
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
            mode='all',
        )

    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'DictRow[str]' = ...,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, object]: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: '_Scalar[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'type[_N]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TupleRow',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> tuple[object, ...]: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_R]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _R: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'Callable[..., _T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T: ...
    @overload
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T: ...
    async def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Any:
        """Return exactly one row. Zero or multiple rows raise `CardinalityError`.

        `row` works as in [`fetch_all`][gres.Executor.fetch_all]. For a write
        with `RETURNING`, both row construction and the row count check happen
        after execution.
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
            mode='one',
        )

    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'DictRow[str]' = ...,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> dict[str, object] | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: '_Scalar[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'type[_N]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TupleRow',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> tuple[object, ...] | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_R]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _R | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'Callable[..., _T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T | None: ...
    @overload
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T | None: ...
    async def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Any:
        """Return the only row, or `None` when the query returns no rows.

        Multiple rows raise `CardinalityError`. With `row=tuple[int | None]`,
        a SQL `NULL` returns `(None,)`, distinct from a missing row. With
        `row=scalar(int | None)`, both return `None`.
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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'DictRow[str]' = ...,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[dict[str, object]]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: '_Scalar[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_T]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'type[_N]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_N]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TupleRow',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[tuple[object, ...]]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_R]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_R]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'Callable[..., _T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_T]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: 'TypeForm[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[AsyncIterator[_T]]: ...
    @asynccontextmanager
    async def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[AsyncIterator[Any], None]:
        """Iterate a query inside an async context. A positive `fetch_size` requests a resumable portal.

        `row` works as in `fetch_all`: `row=scalar(int)` streams one integer per row.

        To feed [`copy_from_rows`][gres.Executor.copy_from_rows] on another connection,
        use `decoding=Decoding(json='document', arrays='exact')` when JSON values or
        array bounds matter. By default JSON null and SQL NULL both become `None`,
        and Python lists do not retain PostgreSQL lower bounds.
        """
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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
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
                    target,
                    policy,
                    check,
                    decoders,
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
                make = target.projection(row, desc, plan, policy, check, decoders)
                try:
                    return await backend.stream(
                        desc, encoded, None if plan is None else plan.wire, count
                    ), (desc, make)
                except errors.NotSupportedError as exc:
                    _annotate_cached_plan_error(
                        exc, prepare, actor._connection._auto_prepare
                    )
                    raise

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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        temporal: TemporalMode = 'standard',
        geometry: ArrowGeometryMode = 'geoarrow',
        schema: 'ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None' = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> 'Table':
        """Return all rows as an `arro3.core.Table` that outlives the connection.

        The table preserves the schema of an empty result and keeps batch
        buffers without joining chunks. For incremental processing, use
        [`stream_arrow`][gres.Executor.stream_arrow].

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
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        temporal: TemporalMode = 'standard',
        geometry: ArrowGeometryMode = 'geoarrow',
        schema: 'ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None' = None,
        adapters: Sequence[TypeBinding] | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AsyncGenerator[ArrowStream, None]:
        """Read Arrow record batches that remain valid after the stream closes.

        The schema is available on entry. Pass `schema` to override the whole
        result or a mapping to override individual columns.

        Top-level PostGIS columns declared as Point, LineString, Polygon or
        their multi forms use native GeoArrow layouts. Other kinds use
        `geoarrow.wkb`. Without a declared SRID, Gres reads ahead for the first
        non-NULL value. At 64 MiB of batches or end of result, unresolved
        `geometry` fields have no CRS and `geography` fields use WGS 84.
        A different CRS later raises `DecodingError`. `geometry='exact'` keeps
        each value's EWKB and SRID without Gometry or `spatial_ref_sys`.
        """
        with self._observe('stream_arrow', sql) as observation:
            from arro3.core import Schema

            try:
                requested = requested_schema(schema)
                if temporal not in ('standard', 'exact'):
                    raise errors.ConfigurationError(
                        'Arrow temporal mode must be standard or exact'
                    )
                if geometry not in ('geoarrow', 'exact'):
                    raise errors.ConfigurationError(
                        'Arrow geometry mode must be geoarrow or exact'
                    )
            except errors.Error as exc:
                exc._mark_dispatch('not_sent')
                raise
            count = fetch_count(fetch_size)

            async def start(
                actor: _SessionExecutor, backend: SessionHandle
            ) -> tuple[
                ArrowPortal,
                tuple[
                    Schema,
                    ResultSchema | None,
                    GeoArrowDefaults | None,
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
                try:
                    portal = await backend.stream_arrow(
                        desc, encoded, wire, count, layout
                    )
                except errors.NotSupportedError as exc:
                    _annotate_cached_plan_error(
                        exc, prepare, actor._connection._auto_prepare
                    )
                    raise
                return portal, (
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
                    try:
                        conversion, batches = await finish.resolve(reader)
                    except errors.Error as exc:
                        exc._mark_dispatch('possibly_sent')
                        raise
                    result = conversion.schema
                    source = Prefetched(batches, reader, reader.check_readable)
                stream = ArrowStream(
                    source,
                    result,
                    conversion,
                    None if observation is None else observation.first_result,
                    None if reader.expires is None else reader.check_deadline,
                )
                try:
                    yield stream
                finally:
                    stream._release()

    async def _fetch(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None,
        row: Any,
        timeout: float | InheritType | None,
        decoding: Decoding | None,
        adapters: Sequence[TypeBinding] | None,
        column_adapters: ColumnAdapters | None,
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
                    target,
                    policy,
                    check,
                    decoders,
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
                if singular and completed is not None:
                    end = actor._connection._begin_conversion(backend)
                    result = target.project_one(
                        row, completed[1], desc, policy, mode == 'one', check
                    )
                    if end is not None:
                        actor._check_conversion_deadline(end, backend)
                    return result
                make = target.projection(row, desc, plan, policy, check, decoders)
                wire = None if plan is None else plan.wire
                try:
                    tag, values = (
                        completed
                        if completed is not None
                        else await backend.fetch(
                            desc,
                            encoded,
                            wire,
                            singular,
                            reset_after=actor._reset_after,
                        )
                    )
                except errors.NotSupportedError as exc:
                    _annotate_cached_plan_error(
                        exc, prepare, actor._connection._auto_prepare
                    )
                    raise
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
        return self._connection._use(timeout)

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
        sql: SQLSource | Query,
        *,
        row: 'DictRow[str]' = ...,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[dict[str, object]]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: '_Scalar[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_T]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: 'type[_N]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_N]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: 'TupleRow',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[tuple[object, ...]]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: 'TypeForm[_R]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_R]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: 'Callable[..., _T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_T]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: 'TypeForm[_T]',
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractAsyncContextManager[PreparedStatement[_T]]: ...
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AbstractAsyncContextManager[PreparedStatement[Any]]:
        """Prepare one fixed-signature query on this held session.

        `row` works as in `fetch_one` and applies to all fetches. Entering the
        context checks the declared row shape; leaving closes the server statement.
        """
        return prepare_query(
            self, sql, row, decoding, adapters, column_adapters, timeout
        )

    def _single(
        self, backend: SessionHandle, values: RowBatch, make: Projection, required: bool
    ) -> Any:
        end = self._connection._begin_conversion(backend)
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
        end = self._connection._begin_conversion(backend)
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
        sql: SQLSource | Query,
        params: QueryParams | None,
        row: Any,
        decoding: Decoding | None,
        adapters: Sequence[TypeBinding] | None,
        column_adapters: ColumnAdapters | None,
        *,
        prepare: bool | None = None,
        allow_command: bool = False,
        fetch_singular: bool | None = None,
        observation: 'Observation | None' = None,
    ) -> tuple[
        Description,
        Sequence[object],
        TypePlan | None,
        RowTarget,
        Decoding,
        RowChecks | None,
        list['Transform | None'] | None,
        tuple[str, RowBatch] | None,
    ]:
        target = row_target(row)
        db = self._connection
        selected = db._adapters.select(adapters)
        raw_text, bound, origins = bind_query(
            backend, sql, params, selected, observation
        )
        if isinstance(raw_text, str):
            text, checks = raw_text, None
        else:
            text, checks = await _render(backend, raw_text, selected)
        policy = db._decoding._with(decoding)
        completed = None
        rules = None
        if column_adapters is not None and len(column_adapters) == 0:
            column_adapters = None
        try:
            if (
                fetch_singular is not None
                and not allow_command
                and not selected.by_name
                and column_adapters is None
                and checks is None
            ):
                # A native fetch executes only an already accepted signature. On a
                # miss it returns the description unexecuted for planning.
                desc, completed, rules = await backend.fetch_described(
                    text,
                    bound,
                    target.named,
                    target.scalar,
                    fetch_singular,
                    origins,
                    prepare,
                    self._reset_after,
                    None if target.check is None else target.check.native(policy),
                )
            else:
                desc = await backend.describe(
                    text,
                    target.named,
                    None if allow_command else True,
                    checks,
                    origins,
                    prepare,
                )
        except errors.NotSupportedError as exc:
            _annotate_cached_plan_error(exc, prepare, db._auto_prepare)
            raise
        if completed is None:
            plan, values = await target.plan(
                backend,
                desc,
                bound,
                policy,
                selected,
                db._max_value_bytes,
                column_adapters,
            )
            rules, decoders = target.rules(plan, policy, desc)
        else:
            plan, values, decoders = None, bound, None
        return desc, values, plan, target, policy, rules, decoders, completed
