"""Synchronous query execution shared by SyncPool, SyncConnection, and SyncTransaction."""

import time
from collections.abc import Generator, Iterable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import TYPE_CHECKING, Any, Literal, overload

import gres
from gres import errors
from gres._adapters import ColumnAdapters, TypeBinding
from gres._arrow_schema import (
    GeoArrowDefaults,
    ResultSchema,
    arrow_result,
    requested_schema,
    spatial_columns,
)
from gres._buffer import Buffer
from gres._command import BatchResult, Command
from gres._deadline import (
    INHERIT,
    InheritType,
    duration,
    sync_expires_after,
    sync_remaining,
)
from gres._decoding import Decoding
from gres._executor import (
    _FETCH_OPERATION,
    _N,
    _NO_OBSERVATION,
    _R,
    _T,
    _annotate_cached_plan_error,
)
from gres._identifier import Identifier, column_names
from gres._lib import (
    ArrowPortal,
    CopyOutput,
    Description,
    Portal,
    Projection,
    RowBatch,
    RowChecks,
    SessionHandle,
    SyncPreparedStatement,
)
from gres._query import (
    Query,
    QueryParams,
    SQLSource,
    compile_copy_sync,
    compile_query_sync,
)
from gres._resource import SessionResource
from gres._rows import RowTarget, _Scalar, row_target
from gres._stream import fetch_count
from gres._sync_batch import run_sync_batch
from gres._sync_bridge import SyncAsyncIter, run_sync
from gres._sync_copy import transfer_sync
from gres._sync_copy_arrow import copy_from_arrow_sync
from gres._sync_copy_rows import copy_from_rows_sync
from gres._sync_prepared import prepare_sync_query
from gres._sync_stream import (
    SyncArrowStream,
    SyncPrefetched,
    SyncRows,
    open_sync_stream,
)
from gres._type_plan import TypePlan
from gres._types import ArrowGeometryMode, IsolationLevel, TemporalMode

if TYPE_CHECKING:
    import sys
    from collections.abc import Callable, Mapping

    from arro3.core import Table
    from arro3.core.types import (
        ArrowArrayExportable,
        ArrowSchemaExportable,
        ArrowStreamExportable,
    )

    from gres._adapters import Transform
    from gres._rows import DictRow, TupleRow
    from gres._sync_connection import SyncConnection
    from gres._sync_transaction import _SyncScope
    from gres._telemetry import Observation, Telemetry

    if sys.version_info >= (3, 15):
        from typing import TypeForm
    else:
        from typing_extensions import TypeForm


class SyncExecutor(SessionResource):
    """Synchronous SQL execution interface shared by `SyncPool`, `SyncConnection`, and `SyncTransaction`.

    Type a synchronous query helper's parameter as `SyncExecutor` so callers can pass
    a `SyncPool`, `SyncConnection`, or `SyncTransaction`. Do not construct
    `SyncExecutor` directly.

    Positional parameters use `$1`, `$2`, ... and named parameters use `$name`
    with a mapping. Common keyword options across query methods match `Executor`:
    `row`, `prepare`, `decoding`, `adapters`, `column_adapters`, and `timeout`.
    """

    _signals: 'Telemetry | None' = None

    def _observe(
        self,
        name: str,
        sql: SQLSource | Query | None = None,
        *,
        parameterized: bool = False,
    ) -> 'AbstractContextManager[Observation | None]':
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
    def _active_scope(self) -> '_SyncScope | None':
        """The open transaction that a transaction entered on this handle nests in."""
        return None

    def _borrow(
        self, expires: float | None
    ) -> 'AbstractContextManager[_SyncSessionExecutor]':
        raise NotImplementedError

    def _operation_deadline(self, timeout: float | InheritType | None) -> float | None:
        return sync_expires_after(
            self._query_timeout
            if isinstance(timeout, InheritType)
            else duration(timeout, 'timeout')
        )

    def _acquire_op(
        self, timeout: float | InheritType | None
    ) -> 'tuple[_SyncSessionExecutor, SessionHandle, float | None, SyncConnection]':
        """Acquire exclusive operation access without allocating a context-manager generator."""
        raise NotImplementedError

    def _finish_op(
        self,
        actor: '_SyncSessionExecutor',
        backend: SessionHandle,
        db: 'SyncConnection',
        exc: BaseException | None,
    ) -> None:
        raise NotImplementedError

    def invalidate_types(self) -> None:
        """Discard cached type metadata after a committed type migration. No SQL is sent."""
        raise NotImplementedError

    def execute(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Execute trusted SQL synchronously and discard result rows; return the last command."""
        signals = self._signals
        if signals is None:
            return self._execute_core(sql, params, prepare, adapters, timeout, None)
        with signals.operation('execute', sql) as observation:
            return self._execute_core(
                sql, params, prepare, adapters, timeout, observation
            )

    def _execute_core(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None,
        prepare: bool | None,
        adapters: Sequence[TypeBinding] | None,
        timeout: float | InheritType | None,
        observation: 'Observation | None',
    ) -> Command:
        actor, backend, expires, db = self._acquire_op(timeout)
        exc: BaseException | None = None
        try:
            reset_after = actor._reset_after
            if type(sql) is str and params is None and '$' not in sql:
                return Command(
                    backend.execute_sync(
                        sql,
                        reset_after=reset_after,
                        timeout=sync_remaining(expires),
                    )
                )
            selected = db._adapters.select(adapters)
            text, bound, checks, origins = compile_query_sync(
                backend, sql, params, selected, observation, expires=expires
            )
            if not bound and checks is None:
                return Command(
                    backend.execute_sync(
                        text,
                        reset_after=reset_after,
                        timeout=sync_remaining(expires),
                    )
                )
            desc = backend.describe_sync(
                text,
                False,
                False,
                checks,
                origins,
                prepare,
                timeout=sync_remaining(expires),
            )
            plan, values = TypePlan.prepare_sync(
                backend,
                desc,
                bound,
                False,
                False,
                selected,
                max_value_bytes=db._max_value_bytes,
                row_output=False,
                expires=expires,
            )
            try:
                tag, _ = backend.fetch_sync(
                    desc,
                    values,
                    None if plan is None else plan.wire,
                    False,
                    reset_after=reset_after,
                    timeout=sync_remaining(expires),
                )
            except errors.NotSupportedError as err:
                _annotate_cached_plan_error(err, prepare, db._auto_prepare)
                raise
            return Command(tag)
        except BaseException as err:
            exc = err
            raise
        finally:
            self._finish_op(actor, backend, db, exc)

    def transaction(
        self,
        *,
        isolation: IsolationLevel | None = None,
        read_only: bool | None = None,
        deferrable: bool | None = None,
        timeout: float | None = None,
    ) -> 'gres.SyncTransaction':
        """Create a synchronous transaction context; `BEGIN` runs on entry, not construction."""
        return gres.SyncTransaction(
            self, isolation, read_only, deferrable, duration(timeout, 'timeout')
        )

    def execute_many(
        self,
        sql: SQLSource | Query,
        parameter_sets: Iterable[QueryParams],
        *,
        prepare: bool | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> BatchResult:
        """Run one statement synchronously once per parameter set, discarding any rows."""
        with self._observe('execute_many', sql) as observation:
            expires = self._operation_deadline(timeout)
            with self._borrow(expires) as actor:
                return run_sync_batch(
                    actor,
                    sql,
                    parameter_sets,
                    adapters,
                    prepare,
                    sync_remaining(expires),
                    observation,
                )

    def copy_from_arrow(
        self,
        table: str | Identifier,
        source: 'ArrowStreamExportable | ArrowArrayExportable | Iterable[ArrowArrayExportable]',
        *,
        columns: list[str] | tuple[str, ...] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Write Arrow columns into a table with binary COPY on the caller thread."""
        with self._observe('copy_from_arrow', 'COPY'):
            expires = self._operation_deadline(timeout)
            selected = None if columns is None else column_names(columns)
            with self._borrow(expires) as actor:
                return copy_from_arrow_sync(
                    actor, table, source, selected, sync_remaining(expires)
                )

    def copy_from_rows(
        self,
        table: str | Identifier,
        rows: Iterable[object],
        *,
        columns: list[str] | tuple[str, ...],
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Stream Python rows synchronously into the selected columns with binary COPY."""
        with self._observe('copy_from_rows', 'COPY'):
            expires = self._operation_deadline(timeout)
            selected = column_names(columns)
            with self._borrow(expires) as actor:
                return copy_from_rows_sync(
                    actor,
                    table,
                    rows,
                    selected,
                    sync_remaining(expires),
                    actor._connection._adapters.select(adapters),
                )

    def copy_in(
        self,
        sql: SQLSource | Query,
        chunks: Iterable[Buffer],
        *,
        params: QueryParams | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Command:
        """Feed buffers synchronously to one COPY FROM STDIN statement."""
        with self._observe('copy_in', sql):
            if isinstance(chunks, (bytes, bytearray, memoryview)):
                error = errors.EncodingError(
                    'chunks must be an iterable of buffers; '
                    'wrap a single buffer in a list or tuple'
                )
                error._dispatch_state = 'not_sent'
                error._connection_invalidated = False
                error._phase = 'encode'
                raise error
            actor, backend, expires, db = self._acquire_op(timeout)
            exc: BaseException | None = None
            try:
                text, checks = compile_copy_sync(
                    backend,
                    sql,
                    params,
                    db._adapters.select(adapters),
                    expires=expires,
                )
                return transfer_sync(
                    actor, backend, text, chunks, checks, expires=expires
                )
            except BaseException as err:
                exc = err
                raise
            finally:
                self._finish_op(actor, backend, db, exc)

    @contextmanager
    def copy_out(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        adapters: Sequence[TypeBinding] | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> Generator[Iterator[bytes], None, None]:
        """Stream raw bytes synchronously from one COPY TO STDOUT statement."""
        with self._observe('copy_out', sql):

            def start(
                actor: '_SyncSessionExecutor',
                backend: SessionHandle,
                op_expires: float | None,
            ) -> tuple[CopyOutput, None]:
                text, checks = compile_copy_sync(
                    backend,
                    sql,
                    params,
                    actor._connection._adapters.select(adapters),
                    expires=op_expires,
                )
                return (
                    backend.copy_out_sync(
                        text, checks, timeout=sync_remaining(op_expires)
                    ),
                    None,
                )

            with open_sync_stream(self, start, timeout) as (reader, _):
                yield reader

    @overload
    def fetch_all(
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
    def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_T]: ...
    @overload
    def fetch_all(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> list[_N]: ...
    @overload
    def fetch_all(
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
    def fetch_all(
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
    def fetch_all(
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
    def fetch_all(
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
    def fetch_all(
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
        """Return every row in server order."""
        return self._fetch(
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
    def fetch_one(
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
    def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T: ...
    @overload
    def fetch_one(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N: ...
    @overload
    def fetch_one(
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
    def fetch_one(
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
    def fetch_one(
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
    def fetch_one(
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
    def fetch_one(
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
        """Return exactly one row, or raise `CardinalityError` after command completion."""
        return self._fetch(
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
    def fetch_optional(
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
    def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _T | None: ...
    @overload
    def fetch_optional(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> _N | None: ...
    @overload
    def fetch_optional(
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
    def fetch_optional(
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
    def fetch_optional(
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
    def fetch_optional(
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
    def fetch_optional(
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
        """Return one row or `None`; multiple rows raise `CardinalityError`."""
        return self._fetch(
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
    ) -> AbstractContextManager[Iterator[dict[str, object]]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: _Scalar[_T],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractContextManager[Iterator[_T]]: ...
    @overload
    def stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None = None,
        *,
        prepare: bool | None = None,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        fetch_size: int | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractContextManager[Iterator[_N]]: ...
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
    ) -> AbstractContextManager[Iterator[tuple[object, ...]]]: ...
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
    ) -> AbstractContextManager[Iterator[_R]]: ...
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
    ) -> AbstractContextManager[Iterator[_T]]: ...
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
    ) -> AbstractContextManager[Iterator[_T]]: ...
    def stream(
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
    ) -> AbstractContextManager[Iterator[Any]]:
        """Stream rows synchronously from a server portal inside a `with` block."""
        return self._stream(
            sql,
            params,
            row=row,
            decoding=decoding,
            adapters=adapters,
            column_adapters=column_adapters,
            fetch_size=fetch_size,
            timeout=timeout,
            prepare=prepare,
        )

    @contextmanager
    def _stream(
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
    ) -> Generator[SyncRows, None, None]:
        with self._stream_rows(
            sql,
            params,
            prepare=prepare,
            row=row,
            decoding=decoding,
            adapters=adapters,
            column_adapters=column_adapters,
            fetch_size=fetch_size,
            timeout=timeout,
        ) as (_, rows):
            yield rows

    @contextmanager
    def _stream_rows(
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
    ) -> Generator[tuple[Description, SyncRows], None, None]:
        with self._observe('stream', sql) as observation:
            count = fetch_count(fetch_size)

            def start(
                actor: '_SyncSessionExecutor',
                backend: SessionHandle,
                op_expires: float | None,
            ) -> tuple[Portal, tuple[Description, Projection]]:
                desc, encoded, plan, target, policy, check, decoders, _ = (
                    actor._prepare_rows(
                        backend,
                        sql,
                        params,
                        row,
                        decoding,
                        adapters,
                        column_adapters,
                        prepare=prepare,
                        observation=observation,
                        expires=op_expires,
                    )
                )
                make = target.projection(row, desc, plan, policy, check, decoders)
                wire = None if plan is None else plan.wire
                try:
                    return (
                        backend.stream_sync(
                            desc,
                            encoded,
                            wire,
                            count,
                            timeout=sync_remaining(op_expires),
                        ),
                        (desc, make),
                    )
                except errors.NotSupportedError as err:
                    _annotate_cached_plan_error(
                        err, prepare, actor._connection._auto_prepare
                    )
                    raise

            with open_sync_stream(self, start, timeout) as (reader, (desc, plan)):
                rows = SyncRows(reader, plan)
                if observation is not None:
                    rows.first_result = observation.first_result
                try:
                    yield desc, rows
                finally:
                    rows._release()

    def fetch_arrow(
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
        """Materialize a query result synchronously as an Arrow table."""
        from arro3.core import Table

        with (
            self._observe('fetch_arrow', sql) as observation,
            self._stream_arrow(
                sql,
                params,
                prepare=prepare,
                temporal=temporal,
                geometry=geometry,
                schema=schema,
                adapters=adapters,
                fetch_size=None,
                timeout=timeout,
                observation=observation,
            ) as stream,
        ):
            batches = list(stream)
            return Table.from_batches(batches, schema=stream.schema)

    def stream_arrow(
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
    ) -> AbstractContextManager[SyncArrowStream]:
        """Stream Arrow record batches synchronously from a server portal inside a `with` block.

        The yielded `SyncArrowStream` exports `__arrow_c_schema__` and zero-copy
        `__arrow_c_stream__`, so it can be passed directly to Polars, PyArrow,
        DuckDB, or `arro3.core.RecordBatchReader.from_arrow(stream)`.
        """
        return self._open_arrow_stream(
            sql,
            params,
            prepare=prepare,
            temporal=temporal,
            geometry=geometry,
            schema=schema,
            adapters=adapters,
            fetch_size=fetch_size,
            timeout=timeout,
        )

    @contextmanager
    def _open_arrow_stream(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None,
        *,
        prepare: bool | None,
        temporal: TemporalMode,
        geometry: ArrowGeometryMode,
        schema: 'ArrowSchemaExportable | Mapping[str, ArrowSchemaExportable] | None',
        adapters: Sequence[TypeBinding] | None,
        fetch_size: int | None,
        timeout: float | InheritType | None,
    ) -> Generator[SyncArrowStream, None, None]:
        with (
            self._observe('stream_arrow', sql) as observation,
            self._stream_arrow(
                sql,
                params,
                prepare=prepare,
                temporal=temporal,
                geometry=geometry,
                schema=schema,
                adapters=adapters,
                fetch_size=fetch_size,
                timeout=timeout,
                observation=observation,
            ) as stream,
        ):
            yield stream

    @contextmanager
    def _stream_arrow(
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
        observation: 'Observation | None' = None,
    ) -> Generator[SyncArrowStream, None, None]:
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

        def start(
            actor: '_SyncSessionExecutor',
            backend: SessionHandle,
            op_expires: float | None,
        ) -> tuple[
            ArrowPortal,
            tuple[Any, ResultSchema | None, GeoArrowDefaults | None, ArrowPortal],
        ]:
            db = actor._connection
            selected = db._adapters.select(adapters)
            text, bound, checks, origins = compile_query_sync(
                backend, sql, params, selected, observation, expires=op_expires
            )
            desc = backend.describe_sync(
                text,
                False,
                True,
                checks,
                origins,
                prepare,
                timeout=sync_remaining(op_expires),
            )
            geoarrow = geometry == 'geoarrow' and not isinstance(requested, Schema)
            geo_cols = (
                spatial_columns(requested, desc.names)
                if requested is not None
                else set[int]()
            )
            plan, encoded = TypePlan.prepare_sync(
                backend,
                desc,
                bound,
                not geo_cols,
                False,
                selected,
                max_value_bytes=db._max_value_bytes,
                row_output=False,
                arrow_output=True,
                geo_columns=geo_cols,
                geoarrow=geoarrow,
                expires=op_expires,
            )
            key = (temporal, geoarrow)
            arrow = (
                plan.arrow.get(key) if plan is not None and requested is None else None
            )
            if arrow is None:
                arrow = arrow_result(desc, plan, requested, temporal, geoarrow)
                if plan is not None and requested is None:
                    plan.arrow[key] = arrow
            layout, result, conversion, finish = arrow
            wire = None if plan is None else plan.wire
            try:
                portal = backend.stream_arrow_sync(
                    desc,
                    encoded,
                    wire,
                    count,
                    layout,
                    timeout=sync_remaining(op_expires),
                )
            except errors.NotSupportedError as err:
                _annotate_cached_plan_error(err, prepare, db._auto_prepare)
                raise
            return portal, (result, conversion, finish, portal)

        with open_sync_stream(self, start, timeout) as (
            reader,
            (result, conversion, finish, portal),
        ):
            source: Iterator[ArrowArrayExportable] = reader
            prefetched = False
            if finish is not None:
                try:
                    conversion, batches = run_sync(
                        finish.resolve(SyncAsyncIter(reader))
                    )
                except errors.Error as exc:
                    exc._mark_dispatch('possibly_sent')
                    raise
                result = conversion.schema
                source = SyncPrefetched(batches, reader, reader.check_readable)
                prefetched = True
            stream = SyncArrowStream(
                source,
                reader,
                portal,
                result,
                conversion,
                None if observation is None else observation.first_result,
                prefetched=prefetched,
            )
            try:
                yield stream
            finally:
                stream._release()

    def _fetch(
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
        if signals is None:
            return self._fetch_core(
                sql,
                params,
                row,
                timeout,
                decoding,
                adapters,
                column_adapters,
                prepare,
                mode,
                None,
            )
        with signals.operation(_FETCH_OPERATION[mode], sql) as observation:
            return self._fetch_core(
                sql,
                params,
                row,
                timeout,
                decoding,
                adapters,
                column_adapters,
                prepare,
                mode,
                observation,
            )

    def _fetch_core(
        self,
        sql: SQLSource | Query,
        params: QueryParams | None,
        row: Any,
        timeout: float | InheritType | None,
        decoding: Decoding | None,
        adapters: Sequence[TypeBinding] | None,
        column_adapters: ColumnAdapters | None,
        prepare: bool | None,
        mode: Literal['all', 'one', 'optional', 'cursor'],
        observation: 'Observation | None',
    ) -> Any:
        singular = mode in ('one', 'optional')
        actor, backend, expires, db = self._acquire_op(timeout)
        exc: BaseException | None = None
        try:
            (
                desc,
                encoded,
                plan,
                target,
                policy,
                check,
                decoders,
                completed,
            ) = actor._prepare_rows(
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
                expires=expires,
            )
            if singular and completed is not None:
                end = db._begin_conversion(actor, backend, expires)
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
                    else backend.fetch_sync(
                        desc,
                        encoded,
                        wire,
                        singular,
                        reset_after=actor._reset_after,
                        timeout=sync_remaining(expires),
                    )
                )
            except errors.NotSupportedError as err:
                _annotate_cached_plan_error(err, prepare, db._auto_prepare)
                raise
            if singular:
                return actor._single(backend, values, make, mode == 'one', expires)
            result = actor._materialize(backend, values, make, expires)
        except BaseException as err:
            exc = err
            raise
        else:
            return (desc, tag, result) if mode == 'cursor' else result
        finally:
            self._finish_op(actor, backend, db, exc)


class _SyncSessionExecutor(SyncExecutor):
    """A synchronous query handle bound to one session."""

    _reset_after = False

    @property
    def _connection(self) -> 'SyncConnection':
        raise NotImplementedError

    @property
    def _query_timeout(self) -> float | None:
        return self._connection._operation_timeout

    def _borrow(
        self, expires: float | None
    ) -> 'AbstractContextManager[_SyncSessionExecutor]':
        return nullcontext(self)

    def _acquire_op(
        self, timeout: float | InheritType | None
    ) -> 'tuple[_SyncSessionExecutor, SessionHandle, float | None, SyncConnection]':
        # A statement can end its own transaction. Retain the session that
        # admitted it; resolving the handle again at exit may already fail.
        db = self._connection
        actor, backend, expires = db._enter_op(self, timeout)
        return actor, backend, expires, db

    def _finish_op(
        self,
        actor: '_SyncSessionExecutor',
        backend: SessionHandle,
        db: 'SyncConnection',
        exc: BaseException | None,
    ) -> None:
        db._exit_op(actor, backend, exc, control=False)

    def invalidate_types(self) -> None:
        """Discard cached type metadata for this session without interrupting an active result."""
        db = self._connection
        db._check_process()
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
    ) -> AbstractContextManager[SyncPreparedStatement[dict[str, object]]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: _Scalar[_T],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractContextManager[SyncPreparedStatement[_T]]: ...
    @overload
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: type[_N],
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = ...,
    ) -> AbstractContextManager[SyncPreparedStatement[_N]]: ...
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
    ) -> AbstractContextManager[SyncPreparedStatement[tuple[object, ...]]]: ...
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
    ) -> AbstractContextManager[SyncPreparedStatement[_R]]: ...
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
    ) -> AbstractContextManager[SyncPreparedStatement[_T]]: ...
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
    ) -> AbstractContextManager[SyncPreparedStatement[_T]]: ...
    def prepare(
        self,
        sql: SQLSource | Query,
        *,
        row: Any = dict,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] | None = None,
        column_adapters: ColumnAdapters | None = None,
        timeout: float | InheritType | None = INHERIT,
    ) -> AbstractContextManager[SyncPreparedStatement[Any]]:
        """Prepare one fixed-signature synchronous query on this held session."""
        return prepare_sync_query(
            self, sql, row, decoding, adapters, column_adapters, timeout
        )

    def _single(
        self,
        backend: SessionHandle,
        values: RowBatch,
        make: Projection,
        required: bool,
        expires: float | None,
    ) -> Any:
        end = self._connection._begin_conversion(self, backend, expires)
        result = values.single(make, required)
        if end is not None:
            self._check_conversion_deadline(end, backend)
        return result

    def _check_conversion_deadline(self, end: float, backend: SessionHandle) -> None:
        now = time.monotonic()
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

    def _materialize(
        self,
        backend: SessionHandle,
        values: RowBatch,
        make: Projection,
        expires: float | None,
    ) -> list[Any]:
        """Run user factories on the caller thread after wire completion, within the deadline."""
        end = self._connection._begin_conversion(self, backend, expires)
        result: list[Any] = []
        while True:
            more = values.extend(make, result)
            if end is not None:
                self._check_conversion_deadline(end, backend)
            if not more:
                break
        return result

    def _prepare_rows(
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
        expires: float | None = None,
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
        text, bound, checks, origins = compile_query_sync(
            backend, sql, params, selected, observation, expires=expires
        )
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
                desc, completed, rules = backend.fetch_described_sync(
                    text,
                    bound,
                    target.named,
                    target.scalar,
                    fetch_singular,
                    origins,
                    prepare,
                    self._reset_after,
                    None if target.check is None else target.check.native(policy),
                    sync_remaining(expires),
                )
            else:
                desc = backend.describe_sync(
                    text,
                    target.named,
                    None if allow_command else True,
                    checks,
                    origins,
                    prepare,
                    timeout=sync_remaining(expires),
                )
        except errors.NotSupportedError as err:
            _annotate_cached_plan_error(err, prepare, db._auto_prepare)
            raise
        if completed is None:
            plan, values = target.plan_sync(
                backend,
                desc,
                bound,
                policy,
                selected,
                db._max_value_bytes,
                column_adapters,
                expires=expires,
            )
            rules, decoders = target.rules(plan, policy, desc)
        else:
            plan, values, decoders = None, bound, None
        return desc, values, plan, target, policy, rules, decoders, completed
