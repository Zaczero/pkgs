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

    from gres._adapters import Binding, BindingsByType, ColumnBindings
    from gres._decoding import Decoding
    from gres._executor import _SessionExecutor
    from gres._lib import Description, Projection, RowBatch, SessionHandle
    from gres._query import Bindings, Query, Source
    from gres._rows import RowTarget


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
        target: RowTarget,
        sql: Source | Query,
        parameterized: bool,
    ) -> None:
        self.actor = actor
        self.backend = backend
        self.row = row
        self.policy = policy
        self.bindings = bindings
        self.columns = columns
        self.target = target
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
        plan, encoded, rules = await self.target.admit(
            self.backend,
            desc,
            bound,
            self.policy,
            self.bindings,
            self.actor._connection._max_value_bytes,
            self.columns,
            discard=discard,
        )
        make = (
            None
            if discard
            else self.target.projection(self.row, desc, plan, self.policy, rules)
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
    target = row_target(row)
    bindings = db._adapters.select(adapters)
    cleanup: tuple[SessionHandle, Description] | None = None
    primary = None
    statement = None
    try:
        async with db._use(actor, timeout) as (_, backend):
            text, slots, checks, origins = await compile_batch(backend, sql, bindings)
            desc = await backend.prepare(
                text,
                target.named,
                checks,
                origins,
            )
            cleanup = backend, desc
            policy = db._decoding._with(decoding)
            builtin = not (desc.unknown or bindings.by_name or columns)
            plan = None
            if target.check is not None and not builtin:
                plan, _, rules = await target.admit(
                    backend,
                    desc,
                    [None] * len(desc.params),
                    policy,
                    bindings,
                    db._max_value_bytes,
                    columns,
                )
            else:
                rules = target.rules(plan, policy, desc)
            statement = prepared_statement(
                backend,
                desc,
                slots,
                target.projection(row, desc, plan, policy, rules),
                _Scope(
                    actor,
                    backend,
                    row,
                    policy,
                    bindings,
                    columns,
                    target,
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
