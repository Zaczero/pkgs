"""Repeat one statement over a sequence of parameter sets on one admitted session."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, cast

from gres import errors
from gres._command import BatchResult, Command
from gres._iteration import iterate
from gres._lib import pack_group
from gres._query import compile_batch
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, Iterable, Sequence

    from gres._adapters import TypeBinding
    from gres._executor import _SessionExecutor
    from gres._lib import SessionHandle
    from gres._query import Query, QueryParams, SQLSource
    from gres._telemetry import Observation


async def run_batch(
    actor: _SessionExecutor,
    sql: SQLSource | Query,
    parameter_sets: Iterable[QueryParams] | AsyncIterable[QueryParams],
    adapters: Sequence[TypeBinding] | None,
    prepare: bool | None,
    timeout: float | None,
    observation: Observation | None,
) -> BatchResult:
    """Run a batch atomically, in its own transaction unless one is already open."""
    from gres._transaction import Transaction, implicit_transaction

    db = actor._connection
    async with implicit_transaction(actor, timeout) as owner:
        backend: SessionHandle | None = None
        try:
            async with db._use(timeout) as (_, backend):
                return await execute_batch(
                    owner, backend, sql, parameter_sets, adapters, prepare, observation
                )
        except BaseException as exc:
            # The first execution can be dispatched while _use settles a cancelled
            # description. Read dispatch only after settlement, and only if admitted.
            if (
                backend is not None
                and backend.possibly_sent
                and isinstance(owner, Transaction)
                and not db._closed
            ):
                owner._batch_failure = exc
                if isinstance(exc, errors.Error):
                    exc._transaction_aborted = True
            raise


async def execute_batch(
    actor: _SessionExecutor,
    backend: SessionHandle,
    sql: SQLSource | Query,
    parameter_sets: Iterable[QueryParams] | AsyncIterable[QueryParams],
    adapters: Sequence[TypeBinding] | None = None,
    prepare: bool | None = None,
    observation: Observation | None = None,
) -> BatchResult:
    """Prepare on first input. Lazy producers advance only after each execution is acknowledged.

    The caller owns the session lease, deadline, and rollback policy after partial dispatch.
    """
    db = actor._connection
    backend.begin_batch()
    selected = db._adapters.select(adapters)
    count = 0
    total: int | None = 0
    prepared = None
    end = db._begin_conversion(backend)
    loop = asyncio.get_running_loop()
    # Only concrete input has no producer to run ahead of the preceding receipt.
    materialized = (
        cast('Sequence[QueryParams]', parameter_sets)
        if type(parameter_sets) in (list, tuple)
        else None
    )
    source = iterate(parameter_sets)
    groupable = False
    index: int | None = None
    try:
        while True:
            if materialized is None:
                try:
                    params = await anext(source)
                except StopAsyncIteration:
                    break
            elif count >= len(materialized):
                break
            else:
                params = materialized[count]
            if end is not None and loop.time() >= end:
                raise errors.TimeoutError(
                    'batch deadline expired during input',
                    sent=backend.possibly_sent,
                    invalidated=backend.retiring,
                )
            index = count
            db._phase = 'wire'
            bound = None
            if prepared is None:
                text, slots, checks, origins = await compile_batch(
                    backend, sql, selected, observation
                )
                bound = slots.bind(params)
                desc = await backend.describe(
                    text,
                    False,
                    False,
                    checks,
                    origins,
                    prepare,
                    batch=True,
                )
                prepared = desc, slots
                groupable = (
                    materialized is not None
                    # Catalog-directed bindings can run Python or consult the backend.
                    and not selected.by_name
                    and backend.in_transaction
                    and desc.direct_dml(text)
                )
            else:
                desc, slots = prepared
            if groupable and materialized is not None:
                # The caller may yield while encoding, but the worker has no bytes to send yet.
                db._begin_conversion(backend)
                index = None  # The native group supplies a relative index on identified failures.
                group = await pack_group(
                    desc, slots, materialized, count, db._max_value_bytes, bound
                )
                db._phase = 'wire'
                if group is not None:
                    if end is not None and loop.time() >= end:
                        raise errors.TimeoutError(
                            'batch deadline expired during parameter encoding',
                            sent=backend.possibly_sent,
                            invalidated=backend.retiring,
                        )
                    admitted, changed = await backend.execute_group(group)
                    db._begin_conversion(backend)
                    count += admitted
                    assert total is not None
                    total += changed
                    continue
                index = count
            if bound is None:
                bound = slots.bind(params)
            plan, values = await TypePlan.prepare(
                backend,
                desc,
                bound,
                False,
                False,
                selected,
                max_value_bytes=db._max_value_bytes,
                row_output=False,
            )
            if end is not None and loop.time() >= end:
                raise errors.TimeoutError(
                    'batch deadline expired during parameter encoding',
                    sent=backend.possibly_sent,
                    invalidated=backend.retiring,
                )
            tag, _ = await backend.fetch(
                desc, values, None if plan is None else plan.wire, False
            )
            db._begin_conversion(backend)
            if not count and materialized is not None:
                groupable = (
                    backend.in_transaction
                    and desc.groupable
                    and not selected.by_name
                    and tag.partition(' ')[0] in {'INSERT', 'UPDATE', 'DELETE', 'MERGE'}
                )
            count += 1
            n = Command(tag).row_count
            total = None if total is None or n is None else total + n
            index = None
        if end is not None and loop.time() >= end:
            raise errors.TimeoutError(
                'batch deadline expired during input',
                sent=backend.possibly_sent,
                invalidated=backend.retiring,
            )
    except errors.Error as exc:
        if exc.batch_index is not None and index is None:
            exc._batch_index = count + exc.batch_index
        elif (
            index is not None
            and not exc.connection_invalidated
            and not isinstance(exc, errors.TimeoutError)
        ):
            exc._batch_index = index
        if exc.batch_index is not None and exc.phase in {'bind', 'encode'}:
            exc.args = (f'parameter_sets[{exc.batch_index}]: {exc}',)
        if backend.possibly_sent:
            exc._dispatch_state = 'possibly_sent'
        elif exc.dispatch_state is None:
            # Input and encoding run in the conversion phase before any target is sent.
            exc._dispatch_state = 'not_sent'
        if exc.connection_invalidated is None:
            exc._connection_invalidated = backend.retiring
        raise
    return BatchResult(count, total)
