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
from gres._rows import _Scalar, row_check, row_factory, row_projection
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence
    from types import EllipsisType

    from gres._adapters import Binding, BindingsByType, ColumnBindings
    from gres._decoding import Decoding
    from gres._executor import _SessionExecutor
    from gres._lib import Description, Projection, RowBatch, SessionHandle
    from gres._query import Bindings, Query, Source
    from gres._rows import RowCheck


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
        columns: ColumnBindings | None,
        check: RowCheck | None,
        sql: Source | Query,
        parameterized: bool,
    ) -> None:
        self.actor = actor
        self.backend = backend
        self.row = row
        self.policy = policy
        self.bindings = bindings
        self.columns = columns
        self.check = check
        self.sql: Source | Query = sql
        self.parameterized = parameterized

    async def guard(
        self,
        stmt: PreparedStatement[Any],
        name: str,
        params: Bindings | None,
        timeout: float | EllipsisType | None,
    ) -> Any:
        stmt._check_open()
        actor = self.actor
        with actor._observe(name, self.sql, parameterized=self.parameterized):
            async with actor._connection._use(
                actor, INHERIT if timeout is ... else timeout
            ) as (_, backend):
                value = await stmt._exchange(backend, name, params)
                return (
                    await value.awaitable if isinstance(value, Continuation) else value
                )

    def begin_conversion(self) -> float | None:
        return self.actor._connection._begin_conversion(self.actor, self.backend)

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
        plan, encoded = await TypePlan.prepare(
            self.backend,
            desc,
            bound,
            self.policy.geometry == 'exact',
            self.policy.unknown == 'error',
            self.bindings,
            max_value_bytes=self.actor._connection._max_value_bytes,
            row_output=not discard,
            overrides=None if discard else self.columns,
        )
        make = (
            None
            if discard
            else row_projection(self.row, desc, plan, self.policy, self.check)
        )
        tag, batch = await self.backend.fetch(
            desc, encoded, None if plan is None else plan.wire, singular, discard
        )
        if make is None:
            return Command(tag)
        if singular:
            return self.actor._single(self.backend, batch, make, mode == 'fetch_one')
        return await self.many(batch, make)


@asynccontextmanager
async def prepare_query(
    actor: _SessionExecutor,
    sql: Source | Query,
    row: Any,
    decoding: Decoding | None,
    adapters: Sequence[Binding] | None,
    columns: ColumnBindings | None,
    timeout: float | InheritType | None,
) -> AsyncGenerator[PreparedStatement[Any], None]:
    db = actor._connection
    if db._pool_mode != 'session':
        raise errors.InterfaceError(
            "prepare() requires pool_mode='session'; use ordinary queries with a transaction pooler"
        )
    scalar = isinstance(row, _Scalar)
    check = None if scalar else row_check(row)
    row = row_factory(row, scalar)
    bindings = db._adapters.select(adapters)
    cleanup: tuple[SessionHandle, Description] | None = None
    primary = None
    statement = None
    try:
        async with db._use(actor, timeout) as (_, backend):
            text, slots, checks, origins = await compile_batch(backend, sql, bindings)
            desc = await backend.prepare(
                text,
                not scalar and row is not tuple,
                checks,
                origins,
            )
            cleanup = backend, desc
            if scalar:
                desc.require_scalar()
            policy = db._decoding._with(decoding)
            builtin = not (desc.unknown or bindings.by_name or columns)
            if not builtin and isinstance(row, _Scalar):
                policy = row._decoding(policy)
            if check is not None and not builtin:
                check(None, None, desc)
            statement = prepared_statement(
                backend,
                desc,
                slots,
                row_projection(row, desc, None, policy, check if builtin else None),
                _Scope(
                    actor,
                    backend,
                    row,
                    policy,
                    bindings,
                    columns,
                    check,
                    sql,
                    slots.parameterized,
                ),
                PgValue,
                builtin,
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
                                db._owner or db, None, cleanup=True, control=True
                            ):
                                await backend.close_prepared(desc)
                except BaseException as exc:
                    # A failed close cannot leave a named resource on a reusable session.
                    if not db._closed and db._backend is backend:
                        db._retire()
                    if primary is None:
                        raise
                    primary.add_note(f'prepared statement cleanup: {exc}')
