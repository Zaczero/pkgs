"""Session-bound PostgreSQL statements with fixed parameter and result signatures."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal

from gres import errors
from gres._command import Command
from gres._deadline import INHERIT, InheritType
from gres._lib import Continuation, PreparedStatement, prepared_statement
from gres._pgvalue import PgValue
from gres._query import compile_batch
from gres._rows import row_target

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence
    from types import EllipsisType

    from gres._adapters import BindingsByType, ColumnAdapters, TypeBinding
    from gres._decoding import Decoding
    from gres._executor import _SessionExecutor
    from gres._lib import Description, Projection, RowBatch, SessionHandle
    from gres._query import Query, QueryParams, SQLSource
    from gres._rows import RowTarget
    from gres._type_plan import TypePlan


async def _closed() -> Any:  # pyright: ignore[reportUnusedFunction] - invoked by the native PreparedStatement after context exit.
    """Reject a post-close call when its awaitable is driven, as for every other query."""
    raise errors.InterfaceError('prepared statement is closed')


class _Scope:
    """Caller-task policies for a native statement: lease admission, timing and custom codecs."""

    def __init__(
        self,
        actor: _SessionExecutor,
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
        # Policies and signature belong to this statement. Parameter encodings and
        # input CRS lookups are per call; they never invalidate a result projection.
        self.generation: int | None = None
        self.output: TypePlan | None = None
        self.make: Projection | None = None

    async def guard(
        self,
        stmt: PreparedStatement[Any],
        name: str,
        params: QueryParams | None,
        timeout: float | InheritType | EllipsisType | None,
    ) -> Any:
        stmt._check_open()
        actor = self.actor
        with actor._observe(name, self.sql, parameterized=self.parameterized):
            async with actor._connection._use(
                INHERIT if timeout is ... else timeout
            ) as (_, backend):
                value = await stmt._exchange(backend, name, params)
                return (
                    await value.awaitable if isinstance(value, Continuation) else value
                )

    def begin_conversion(self) -> float | None:
        return self.actor._connection._begin_conversion(self.backend)

    def check_deadline(self, end: float) -> None:
        self.actor._check_conversion_deadline(end, self.backend)

    command = Command

    async def many(self, batch: RowBatch, make: Projection) -> list[Any]:
        return await self.actor._materialize(self.backend, batch, make)

    async def adapt(
        self,
        desc: Description,
        bound: list[object],
        mode: Literal['fetch_all', 'fetch_one', 'fetch_optional', 'execute'],
    ) -> Any:
        discard = mode == 'execute'
        singular = mode in ('fetch_one', 'fetch_optional')
        # Snapshot the generation before any await. An invalidation during a
        # catalog read must make the next call miss, not bless stale output.
        generation = self.backend.metadata_generation
        cached = generation == self.generation and not self.backend.transaction_writes
        plan, encoded = await self.target.plan(
            self.backend,
            desc,
            bound,
            self.policy,
            self.bindings,
            self.actor._connection._max_value_bytes,
            self.columns,
            discard=discard or cached,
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
        tag, batch = await self.backend.fetch(
            desc,
            encoded,
            None if plan is None else plan.wire,
            singular,
            discard,
            result_plan=result_wire,
        )
        if make is None:
            return Command(tag)
        if singular:
            return self.actor._single(self.backend, batch, make, mode == 'fetch_one')
        return await self.many(batch, make)


@asynccontextmanager
async def prepare_query(
    actor: _SessionExecutor,
    sql: SQLSource | Query,
    row: Any,
    decoding: Decoding | None,
    adapters: Sequence[TypeBinding] | None,
    columns: ColumnAdapters | None,
    timeout: float | InheritType | None,
) -> AsyncGenerator[PreparedStatement[Any], None]:
    db = actor._connection
    if db._pool_mode != 'session':
        raise errors.InterfaceError(
            "prepare() requires pool_mode='session'; use ordinary queries with a transaction pooler"
        )
    target = row_target(row)
    bindings = db._adapters.select(adapters)
    cleanup: tuple[SessionHandle, Description] | None = None
    primary = None
    statement = None
    try:
        async with db._use(timeout) as (_, backend):
            text, slots, checks, origins = await compile_batch(backend, sql, bindings)
            desc = await backend.prepare(
                text,
                target.named,
                checks,
                origins,
            )
            cleanup = backend, desc
            policy = db._decoding._with(decoding)
            if columns is not None:
                columns = dict(columns) or None
            builtin = not (desc.unknown or bindings.by_name or columns)
            scope = _Scope(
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
                plan, _ = await target.plan(
                    backend,
                    desc,
                    [None] * len(desc.params),
                    policy,
                    bindings,
                    db._max_value_bytes,
                    columns,
                )
                if not backend.transaction_writes:
                    scope.output = plan
                    scope.generation = generation
            rules, decoders = target.rules(plan, policy, desc)
            statement = prepared_statement(
                backend,
                desc,
                slots,
                target.projection(row, desc, plan, policy, rules, decoders)
                if builtin
                else None,
                scope,
                PgValue,
            )
        yield statement
    except BaseException as exc:
        primary = exc
        raise
    finally:
        if statement is not None:
            statement._close()
        # Returning a lease has already transferred the session to its reset owner.
        if cleanup is not None:
            backend, desc = cleanup
            if not db._closed and db._backend is backend and not backend.retiring:
                try:
                    async with asyncio.timeout(db._cleanup_timeout):
                        await db._wait_idle()
                        if (
                            not db._closed
                            and db._backend is backend
                            and not backend.retiring
                        ):
                            async with db._use(
                                None, cleanup=True, control=db._owner or db
                            ):
                                await backend.close_prepared(desc)
                except BaseException as exc:
                    # A failed close cannot leave a named resource on a reusable session.
                    if not db._closed and db._backend is backend:
                        db._retire()
                    if primary is None:
                        raise
                    primary.add_note(f'prepared statement cleanup: {exc}')
