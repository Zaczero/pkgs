"""Exclusive transaction/savepoint handles and their server-confirmed dispositions."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, nullcontext
from typing import TYPE_CHECKING, Literal, Self

from gres import errors
from gres._deadline import INHERIT, InheritType, earlier, expires_after
from gres._executor import Executor, IsolationLevel, _SessionExecutor
from gres._lib import Completion

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
    )
    from contextlib import AbstractAsyncContextManager
    from types import TracebackType

    from gres._connection import Connection
    from gres._lib import SessionHandle


Outcome = Literal['committed', 'rolled_back', 'released', 'unknown']
"""How a transaction or savepoint ended."""


async def finish_transaction(
    actor: _SessionExecutor,
    rollback: bool,
    receipt: Completion,
    *,
    timeout: float | InheritType | None = INHERIT,
) -> str:
    """Finish once and return the command tag, keeping server evidence past a deadline."""
    db = actor._connection
    try:
        async with db._use(actor, timeout, control=True, cleanup=rollback) as (
            _,
            backend,
        ):
            tag = await backend.execute('ROLLBACK' if rollback else 'COMMIT', receipt)
            if backend.in_transaction or tag not in (
                ('ROLLBACK',) if rollback else ('COMMIT', 'ROLLBACK')
            ):
                db._retire()
                failure = errors.ProtocolError(
                    'unexpected PostgreSQL transaction completion'
                )
                failure._dispatch_state = 'possibly_sent'
                failure._connection_invalidated = True
                raise failure
    except errors.Error as exc:
        exc._transaction_outcome = receipt.outcome or 'unknown'
        if (
            not rollback
            and receipt.outcome is None
            and isinstance(exc, (errors.ConnectionError, errors.InterfaceError))
            and exc.dispatch_state == 'possibly_sent'
        ):
            unknown = errors.CommitOutcomeUnknownError('COMMIT was not acknowledged')
            unknown._transaction_outcome = exc.transaction_outcome
            unknown._dispatch_state = exc.dispatch_state
            unknown._connection_invalidated = exc.connection_invalidated
            raise unknown from exc
        raise
    if not rollback and tag == 'ROLLBACK':
        loss = errors.TransactionLostError(
            'PostgreSQL rolled back the aborted transaction instead of committing'
        )
        loss._transaction_outcome = 'rolled_back'
        loss._dispatch_state = 'possibly_sent'
        loss._connection_invalidated = False
        raise loss
    return tag


# PostgreSQL resolves a repeated savepoint name to the innermost active one.
_SAVEPOINT = '__gres_scope'


class _Scope(_SessionExecutor):
    _control_timeout: InheritType | None = INHERIT
    _nested = False
    _budget: float | None = None

    def __init__(self, parent: Executor, start: str) -> None:
        self._signals = parent._signals
        self._source: Executor | None = parent
        self._parent: _SessionExecutor | None = None
        self._context: AbstractAsyncContextManager[Self] | None = None
        self._start = start
        self._rollback_only = False
        self._receipt: Completion | None = None
        self._result: Outcome | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._expires: float | None = None

    @property
    def _connection(self) -> Connection:
        if self._parent is None:
            raise errors.InterfaceError('transaction scope is not active')
        return self._parent._connection

    @property
    def outcome(self) -> Outcome | None:
        """How the transaction ended, or `None` until it ends.

        `'committed'`, `'rolled_back'`, `'released'` for a savepoint, or `'unknown'`
        while a lost commit acknowledgment is still awaited.
        """
        if self._result == 'unknown' and self._receipt is not None:
            return self._receipt.outcome or 'unknown'
        return self._result

    @property
    def _active_scope(self) -> _Scope | None:
        return self._connection._owner

    def _check_expiry(self, *, sent: bool = False) -> None:
        if (
            self._expires is not None
            and asyncio.get_running_loop().time() >= self._expires
        ):
            raise errors.TimeoutError(
                'transaction deadline expired',
                sent=sent,
                invalidated=self._connection._closed,
            )

    def _release(self, result: Outcome) -> None:
        self._result = result
        self._connection._owner = (
            self._parent if isinstance(self._parent, _Scope) else None
        )
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _unexpected(self, backend: SessionHandle) -> None:
        # Raw ROLLBACK TO and ROLLBACK share a tag; a live transaction alone
        # cannot prove which user-issued command ended the original scope.
        end = backend.transaction_end
        result = (
            'unknown'
            if end is None or (end == 'rolled_back' and backend.in_transaction)
            else end
        )
        self._invalidate(result)
        raise errors.InterfaceError('raw SQL changed the managed transaction')

    def _invalidate(self, result: Outcome = 'unknown') -> None:
        scope = self._connection._owner
        while scope is not None:
            scope._result = 'unknown' if scope._nested else result
            if scope._timer is not None:
                scope._timer.cancel()
            scope = scope._parent if isinstance(scope._parent, _Scope) else None
        self._connection._owner = None
        self._connection._retire()

    async def __aenter__(self) -> Self:
        source, self._source = self._source, None
        if source is None:
            raise errors.InterfaceError(
                'transaction and savepoint contexts are one-shot'
            )
        self._context = self._lifetime(source)
        return await self._context.__aenter__()

    @asynccontextmanager
    async def _lifetime(self, source: Executor) -> AsyncGenerator[Self, None]:
        # Entered inside an open transaction, on its own handle or the connection's, a
        # transaction is a savepoint of the innermost active scope, as in PostgreSQL
        # clients generally. Only a top-level transaction sets its characteristics.
        active = source._active_scope
        if active is not None:
            if self._start != 'BEGIN':
                raise errors.ConfigurationError(
                    'a nested transaction is a savepoint; it keeps the isolation level, '
                    'read-only and deferrable settings of the enclosing transaction'
                )
            source = active
            self._nested = True
            self._start = f'SAVEPOINT {_SAVEPOINT}'
            self._expires = earlier(active._expires, expires_after(self._budget))
        else:
            self._expires = expires_after(self._budget)
        start_by = earlier(
            self._expires, source._operation_deadline(self._control_timeout)
        )
        # Checkout and BEGIN share the entry budget. Only an explicit scope deadline
        # survives entry; the lease outlives the COMMIT or ROLLBACK receipt.
        async with source._borrow(start_by) as parent:
            self._parent = parent
            db = parent._connection
            try:
                loop = db._check_loop()
                self._check_expiry()
                async with db._use(parent, None, control=True, expires=start_by) as (
                    _,
                    backend,
                ):
                    if not self._nested and backend.in_transaction:
                        raise errors.InterfaceError(
                            'a raw transaction is already active'
                        )
                    backend.watch_transaction()
                    await backend.execute(self._start)
                    db._owner = self
                    # An enclosing scope's timer already covers an inherited deadline.
                    if self._expires is not None and (
                        active is None or self._expires != active._expires
                    ):
                        self._timer = loop.call_at(self._expires, db._expire)
                try:
                    yield self
                except BaseException as primary:
                    await self._exit(primary)
                    raise
                else:
                    await self._exit(None)
            finally:
                self._parent = None

    async def _finish(self, rollback: bool) -> None:
        if self._result is not None:
            raise errors.InterfaceError('the transaction has already ended')
        db = self._connection
        db._check_loop()
        if db._owner is not self:
            raise errors.InterfaceError(
                'an inner transaction is still open on this session'
            )
        backend = db._backend
        if backend is None or db._closed:
            self._release('unknown')
            self._check_expiry()
            loss = errors.TransactionLostError('transaction lost before completion')
            loss._dispatch_state = 'not_sent'
            loss._connection_invalidated = True
            raise loss
        nested = self._nested
        try:
            if nested:
                async with db._use(self, INHERIT, control=True, cleanup=rollback):
                    self._receipt = Completion(savepoint=True)
                    sql = f'RELEASE SAVEPOINT {_SAVEPOINT}'
                    if rollback:
                        sql = f'ROLLBACK TO SAVEPOINT {_SAVEPOINT}; ' + sql
                    tag = await backend.execute(sql, self._receipt)
            else:
                self._receipt = Completion()
                tag = await finish_transaction(
                    self, rollback, self._receipt, timeout=self._control_timeout
                )
        except BaseException as exc:
            # Overlapping use is rejected before dispatch and leaves the live
            # owner untouched. Cancellation/loss is never an implicit retry.
            if isinstance(exc, errors.InterfaceError) and not db._closed:
                raise
            observed = self._receipt.outcome if self._receipt is not None else None
            if (
                isinstance(exc, (errors.ServerError, errors.TransactionLostError))
                and not exc.connection_invalidated
                and observed == 'rolled_back'
                and not backend.in_transaction
            ):
                self._release(observed)
                raise
            self._release(observed or 'unknown')
            self._connection._retire()
            raise
        if nested:
            if tag != 'RELEASE' or not backend.in_transaction:
                self._unexpected(backend)
            # ROLLBACK TO is not the end of the parent transaction.
            backend.watch_transaction()
            self._release('rolled_back' if rollback else 'released')
        else:
            self._release('rolled_back' if tag == 'ROLLBACK' else 'committed')

    async def rollback(self) -> None:
        """Roll back now; the context exit then does nothing. Repeating a rollback is a no-op."""
        if self._result != 'rolled_back':
            await self._finish(True)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._context is None:
            raise errors.InterfaceError('transaction scope has not been entered')
        await self._context.__aexit__(exc_type, exc, traceback)

    async def _exit(self, exc: BaseException | None) -> None:
        if self._result is not None:
            return
        try:
            await self._finish(exc is not None or self._rollback_only)
            if exc is None and self._rollback_only:
                raise errors.TransactionLostError('incomplete batch: scope rolled back')
        except BaseException as cleanup:
            if self._result is None and self._connection._owner is not None:
                # The lexical owner is leaving with a child or statement still active.
                # There is no longer a caller who can safely finish this transaction.
                self._invalidate()
            if exc is None:
                raise
            if isinstance(cleanup, asyncio.CancelledError):
                raise
            exc.add_note(f'transaction cleanup: {cleanup}')


def implicit_transaction(
    actor: _SessionExecutor, budget: float | None
) -> AbstractAsyncContextManager[_SessionExecutor]:
    """Make one multi-statement operation atomic.

    Outside a transaction the operation gets its own, committed on success. Inside one it
    runs in the innermost open transaction, whose owner decides the outcome.
    """
    db = actor._connection
    backend = db._backend
    if db._owner is None and backend is not None and not backend.in_transaction:
        return OperationTransaction(db, budget)
    return nullcontext(db._owner or actor)


def begin_sql(
    isolation: IsolationLevel | None, read_only: bool | None, deferrable: bool | None
) -> str:
    """Apply validated characteristics to this transaction, leaving unspecified server defaults intact."""
    clauses = ['BEGIN']
    if isolation is not None:
        if isolation not in {
            'read_uncommitted',
            'read_committed',
            'repeatable_read',
            'serializable',
        }:
            raise errors.ConfigurationError('unsupported transaction isolation')
        clauses.extend(('ISOLATION LEVEL', isolation.replace('_', ' ').upper()))
    if read_only is not None:
        clauses.append('READ ONLY' if read_only else 'READ WRITE')
    if deferrable is not None:
        clauses.append('DEFERRABLE' if deferrable else 'NOT DEFERRABLE')
    return ' '.join(clauses)


class Transaction(_Scope):
    """A transaction context; inside another transaction it is a savepoint.

    Obtained from `Executor.transaction()`; not constructed directly. Statements
    on the transaction, on its connection, or on an enclosing transaction all
    run in the innermost active transaction until it ends.
    """

    def __init__(
        self,
        parent: Executor,
        isolation: IsolationLevel | None,
        read_only: bool | None,
        deferrable: bool | None,
        budget: float | None,
    ) -> None:
        super().__init__(parent, begin_sql(isolation, read_only, deferrable))
        self._budget = budget


class OperationTransaction(Transaction):
    """One statement owns this transaction: its deadline covers BEGIN through COMMIT."""

    _control_timeout = None

    def __init__(self, parent: Connection, budget: float | None) -> None:
        super().__init__(parent, None, None, None, budget)
