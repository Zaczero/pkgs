"""Repeat one statement synchronously over a sequence of parameter sets on one session."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, cast

from gres import errors
from gres._command import BatchResult, Command
from gres._lib import pack_group_sync
from gres._query import compile_batch_sync
from gres._type_plan import TypePlan

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from gres._adapters import TypeBinding
    from gres._lib import SessionHandle
    from gres._query import Query, QueryParams, SQLSource
    from gres._sync_executor import _SyncSessionExecutor
    from gres._telemetry import Observation


def _remaining(end: float | None, backend: SessionHandle) -> float | None:
    if end is None:
        return None
    left = end - time.monotonic()
    if left <= 0.0:
        raise errors.TimeoutError(
            'operation deadline expired',
            sent=backend.possibly_sent,
            invalidated=backend.retiring,
        )
    return left


def run_sync_batch(
    actor: _SyncSessionExecutor,
    sql: SQLSource | Query,
    parameter_sets: Iterable[QueryParams],
    adapters: Sequence[TypeBinding] | None,
    prepare: bool | None,
    timeout: float | None,
    observation: Observation | None,
) -> BatchResult:
    """Run a batch atomically, in its own transaction unless one is already open."""
    from gres._sync_transaction import implicit_sync_transaction

    db = actor._connection
    with (
        implicit_sync_transaction(actor, timeout) as owner,
        db._use(owner, timeout, batch=True) as (active, backend, expires),
    ):
        return execute_sync_batch(
            active,
            backend,
            sql,
            parameter_sets,
            adapters,
            prepare,
            observation,
            expires=expires,
        )


def execute_sync_batch(
    actor: _SyncSessionExecutor,
    backend: SessionHandle,
    sql: SQLSource | Query,
    parameter_sets: Iterable[QueryParams],
    adapters: Sequence[TypeBinding] | None = None,
    prepare: bool | None = None,
    observation: Observation | None = None,
    *,
    expires: float | None = None,
) -> BatchResult:
    """Prepare on first input. Lazy producers advance only after each execution is acknowledged."""
    db = actor._connection
    backend.begin_batch()
    selected = db._adapters.select(adapters)
    count = 0
    total: int | None = 0
    prepared = None
    end = db._begin_conversion(actor, backend, expires)
    materialized = (
        cast('Sequence[QueryParams]', parameter_sets)
        if type(parameter_sets) in (list, tuple)
        else None
    )
    source = None if materialized is not None else iter(parameter_sets)
    groupable = False
    index: int | None = None
    try:
        while True:
            if materialized is None:
                assert source is not None
                try:
                    params = next(source)
                except StopIteration:
                    break
            elif count >= len(materialized):
                break
            else:
                params = materialized[count]
            if end is not None and time.monotonic() >= end:
                raise errors.TimeoutError(
                    'batch deadline expired during input',
                    sent=backend.possibly_sent,
                    invalidated=backend.retiring,
                )
            index = count
            db._phase = 'wire'
            bound = None
            if prepared is None:
                text, slots, checks, origins = compile_batch_sync(
                    backend, sql, selected, observation, expires=end
                )
                bound = slots.bind(params)
                desc = backend.describe_sync(
                    text,
                    False,
                    False,
                    checks,
                    origins,
                    prepare,
                    batch=True,
                    timeout=_remaining(end, backend),
                )
                prepared = desc, slots
                groupable = (
                    materialized is not None
                    and not selected.by_name
                    and backend.in_transaction
                    and desc.direct_dml(text)
                )
            else:
                desc, slots = prepared
            if groupable and materialized is not None:
                db._begin_conversion(actor, backend, end)
                index = None
                group = pack_group_sync(
                    desc, slots, materialized, count, db._max_value_bytes, bound
                )
                db._phase = 'wire'
                if group is not None:
                    if end is not None and time.monotonic() >= end:
                        raise errors.TimeoutError(
                            'batch deadline expired during parameter encoding',
                            sent=backend.possibly_sent,
                            invalidated=backend.retiring,
                        )
                    admitted, changed = backend.execute_group_sync(
                        group, timeout=_remaining(end, backend)
                    )
                    db._begin_conversion(actor, backend, end)
                    count += admitted
                    assert total is not None
                    total += changed
                    continue
                index = count
            if bound is None:
                bound = slots.bind(params)
            plan, values = TypePlan.prepare_sync(
                backend,
                desc,
                bound,
                False,
                False,
                selected,
                max_value_bytes=db._max_value_bytes,
                row_output=False,
                expires=end,
            )
            if end is not None and time.monotonic() >= end:
                raise errors.TimeoutError(
                    'batch deadline expired during parameter encoding',
                    sent=backend.possibly_sent,
                    invalidated=backend.retiring,
                )
            tag, _ = backend.fetch_sync(
                desc,
                values,
                None if plan is None else plan.wire,
                False,
                timeout=_remaining(end, backend),
            )
            db._begin_conversion(actor, backend, end)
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
        if end is not None and time.monotonic() >= end:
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
            exc._dispatch_state = 'not_sent'
        if exc.connection_invalidated is None:
            exc._connection_invalidated = backend.retiring
        raise
    return BatchResult(count, total)
