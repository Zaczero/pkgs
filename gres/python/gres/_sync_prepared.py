"""Session-bound synchronous PostgreSQL statements with fixed parameter and result signatures."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal

from gres import errors
from gres._command import Command
from gres._connection import report_observations
from gres._deadline import INHERIT, InheritType, sync_remaining
from gres._lib import SyncPreparedStatement, sync_prepared_statement
from gres._pgvalue import PgValue
from gres._query import compile_batch_sync
from gres._rows import row_target

if TYPE_CHECKING:
    from collections.abc import Generator, Sequence
    from types import EllipsisType

    from gres._adapters import BindingsByType, ColumnAdapters, TypeBinding
    from gres._decoding import Decoding
    from gres._lib import Description, Projection, RowBatch, SessionHandle
    from gres._query import Query, QueryParams, SQLSource
    from gres._rows import RowTarget
    from gres._sync_executor import _SyncSessionExecutor
    from gres._type_plan import TypePlan


class _SyncPreparedScope:
    """Caller-thread policies for a native `SyncPreparedStatement`."""

    def __init__(
        self,
        actor: _SyncSessionExecutor,
        backend: SessionHandle,
        row: Any,
        policy: Decoding,
        bindings: BindingsByType,
        columns: ColumnAdapters | None,
        target: RowTarget,
        sql: SQLSource | Query,
        parameterized: bool,
    ) -> None:
        self.actor = actor
        self.backend = backend
        self.row = row
        self.policy = policy
        self.bindings = bindings
        self.columns = columns
        self.target = target
        self.sql: SQLSource | Query = sql
        self.parameterized = parameterized
        self.generation: int | None = None
        self.output: TypePlan | None = None
        self.make: Projection | None = None
        self._current_expires: float | None = None

    def report_observations(self) -> None:
        report_observations(self.backend, self.actor._connection._signals)

    def failed(self, exc: BaseException, conversion: bool) -> None:
        """Publish the fast path's final disposition while it still owns the lease."""
        if conversion and isinstance(exc, errors.Error) and exc.dispatch_state is None:
            exc._dispatch_state = 'possibly_sent'
            exc._connection_invalidated = self.backend.retiring
        if self.backend.retiring or (
            isinstance(exc, errors.Error) and exc.connection_invalidated
        ):
            self.actor._connection._retire()
        if self.backend.has_observations:
            self.report_observations()

    def guard(
        self,
        stmt: SyncPreparedStatement[Any],
        name: Literal['fetch_all', 'fetch_one', 'fetch_optional', 'execute'],
        params: QueryParams | None,
        timeout: float | InheritType | EllipsisType | None,
        bound: tuple[Description, list[object]] | None = None,
    ) -> Any:
        stmt._check_open()
        actor = self.actor
        with (
            actor._observe(name, self.sql, parameterized=self.parameterized),
            actor._connection._use(actor, INHERIT if timeout is ... else timeout) as (
                _,
                backend,
                expires,
            ),
        ):
            self._current_expires = expires
            try:
                if bound is not None:
                    # The native path found a PgValue while binding. A mapping
                    # may be stateful: adapt the snapshot, never read it again.
                    return self.adapt(*bound, name)
                return stmt._exchange_sync(
                    backend, name, params, timeout=sync_remaining(expires)
                )
            finally:
                self._current_expires = None

    def begin_conversion(self) -> float | None:
        return self.actor._connection._begin_conversion(
            self.actor, self.backend, self._current_expires
        )

    def check_deadline(self, end: float) -> None:
        self.actor._check_conversion_deadline(end, self.backend)

    command = Command

    def many(self, batch: RowBatch, make: Projection) -> list[Any]:
        return self.actor._materialize(self.backend, batch, make, self._current_expires)

    def adapt(
        self,
        desc: Description,
        bound: list[object],
        mode: Literal['fetch_all', 'fetch_one', 'fetch_optional', 'execute'],
    ) -> Any:
        discard = mode == 'execute'
        singular = mode in ('fetch_one', 'fetch_optional')
        expires = self._current_expires
        generation = self.backend.metadata_generation
        cached = generation == self.generation and not self.backend.transaction_writes
        plan, encoded = self.target.plan_sync(
            self.backend,
            desc,
            bound,
            self.policy,
            self.bindings,
            self.actor._connection._max_value_bytes,
            self.columns,
            discard=discard or cached,
            expires=expires,
        )
        make = result_wire = None
        if not discard:
            output = self.output if cached else plan
            result_wire = None if output is None else output.wire
            make = self.make if cached else None
            if make is None:
                rules, decoders = self.target.rules(output, self.policy, desc)
                make = self.target.projection(
                    self.row, desc, output, self.policy, rules, decoders
                )
                if not self.backend.transaction_writes:
                    self.generation, self.output, self.make = generation, output, make
        tag, batch = self.backend.fetch_sync(
            desc,
            encoded,
            None if plan is None else plan.wire,
            singular,
            discard,
            result_plan=result_wire,
            timeout=sync_remaining(expires),
        )
        if make is None:
            return Command(tag)
        if singular:
            return self.actor._single(
                self.backend, batch, make, mode == 'fetch_one', expires
            )
        return self.many(batch, make)


@contextmanager
def prepare_sync_query(
    actor: _SyncSessionExecutor,
    sql: SQLSource | Query,
    row: Any,
    decoding: Decoding | None,
    adapters: Sequence[TypeBinding] | None,
    columns: ColumnAdapters | None,
    timeout: float | InheritType | None,
) -> Generator[SyncPreparedStatement[Any], None, None]:
    db = actor._connection
    if db._pool_mode != 'session':
        raise errors.InterfaceError(
            "prepare() requires pool_mode='session'; use ordinary queries with a transaction pooler"
        )
    target = row_target(row)
    bindings = db._adapters.select(adapters)
    cleanup: tuple[SessionHandle, Description] | None = None
    primary: BaseException | None = None
    statement: SyncPreparedStatement[Any] | None = None
    try:
        with db._use(actor, timeout) as (_, backend, expires):
            text, slots, checks, origins = compile_batch_sync(
                backend, sql, bindings, expires=expires
            )
            desc = backend.prepare_sync(
                text,
                target.named,
                checks,
                origins,
                timeout=sync_remaining(expires),
            )
            cleanup = backend, desc
            policy = db._decoding._with(decoding)
            if columns is not None:
                columns = dict(columns) or None
            builtin = not (desc.unknown or bindings.by_name or columns)
            scope = _SyncPreparedScope(
                actor,
                backend,
                row,
                policy,
                bindings,
                columns,
                target,
                sql,
                slots.parameterized,
            )
            plan = None
            if target.check is not None and not builtin:
                generation = backend.metadata_generation
                plan, _ = target.plan_sync(
                    backend,
                    desc,
                    [None] * len(desc.params),
                    policy,
                    bindings,
                    db._max_value_bytes,
                    columns,
                    expires=expires,
                )
                if not backend.transaction_writes:
                    scope.output = plan
                    scope.generation = generation
            rules, decoders = target.rules(plan, policy, desc)
            statement = sync_prepared_statement(
                backend,
                desc,
                slots,
                target.projection(row, desc, plan, policy, rules, decoders)
                if builtin
                else None,
                scope,
                PgValue,
                Command,
                db._flags,
                # A transaction handle can expire before its statement context exits.
                # Only connection-owned statements can skip the Python scope guard.
                db._signals is None and actor is db,
                db._operation_timeout,
                db._cleanup_timeout,
            )
        yield statement
    except BaseException as exc:
        primary = exc
        raise
    finally:
        if statement is not None:
            statement._close()
        if cleanup is not None:
            backend, desc = cleanup
            if not db._closed and db._backend is backend and not backend.retiring:
                try:
                    with db._use(db._owner or db, None, cleanup=True, control=True):
                        backend.close_prepared_sync(desc, timeout=db._cleanup_timeout)
                except BaseException as exc:
                    if not db._closed and db._backend is backend:
                        db._retire()
                    if primary is None:
                        raise
                    primary.add_note(f'prepared statement cleanup: {exc}')
