"""Exclusive transaction/savepoint handles and their server-confirmed dispositions."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from typing import TYPE_CHECKING, Self

from gres import errors
from gres._deadline import INHERIT, InheritType, earlier, expires_after
from gres._executor import Executor, _SessionExecutor
from gres._lib import TransactionControl
from gres._types import IsolationLevel, TransactionOutcome  # ruff: ignore[typing-only-first-party-import] - get_type_hints(Transaction.outcome.fget)

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager
    from types import TracebackType

    from gres._connection import Connection
    from gres._lib import SessionHandle
    from gres._sync_connection import SyncConnection
    from gres._sync_transaction import _SyncScope


async def finish_transaction(
    actor: Connection | Transaction, *, rollback: bool
) -> None:
    """Finish a lexical scope or a transaction owned by SQLAlchemy.

    Only the native control interprets the server's reply. Success guarantees
    the requested effect. Inspect its receipt only on failure.
    """
    scope = actor if isinstance(actor, Transaction) else None
    if scope is not None and scope._result is not None:
        raise errors.InterfaceError('the transaction has already ended')
    db = actor._connection
    backend = db._backend
    if scope is not None:
        # A previous finish still owns the receipt even when the clock has
        # expired or the connection is closing. Reject before classifying loss.
        if db._phase is not None or db._closed or backend is None:
            db._check_idle()
        if db._owner is not scope:
            raise errors.InterfaceError(
                'an inner transaction is still open on this session'
            )
    if backend is None or db._closed or (scope is None and backend.retiring):
        loss = errors.TransactionLostError('transaction lost before completion')
        loss._dispatch_state = 'not_sent'
        loss._connection_invalidated = True
        if scope is not None:
            scope._release(scope._lost_outcome or 'unknown')
            scope._check_expiry(db)
            loss._transaction_outcome = scope.outcome
        raise loss
    if scope is None:
        # SQLAlchemy can request rollback on an idle session during pool reset.
        if not backend.in_transaction:
            return
        control = TransactionControl()
        timeout = INHERIT
    else:
        control = scope._control
        assert control is not None
        timeout = scope._control_timeout
    # Capture before awaiting: a parent leaving early revokes its children
    # and severs their links, but cannot turn an outstanding RELEASE into COMMIT.
    savepoint = scope is not None and scope._parent is not None
    # An aborted savepoint needs the cleanup budget even on a normal exit.
    cleanup = rollback or (savepoint and backend.transaction_failed)
    admitted: SessionHandle | None = None
    try:
        async with db._use(timeout, control=actor, cleanup=cleanup) as (_, admitted):
            await admitted.finish_transaction(control, rollback)
    except BaseException as exc:
        if admitted is None and (
            scope is None or (isinstance(exc, errors.InterfaceError) and not db._closed)
        ):
            # Refusing a competing caller cannot consume the current receipt.
            raise
        _finish_failed(
            exc, db, scope, control, admitted, rollback=rollback, savepoint=savepoint
        )
        raise
    if scope is not None:
        if rollback:
            scope._release('rolled_back')
        else:
            scope._release('released' if savepoint else 'committed')


def _finish_failed(
    exc: BaseException,
    db: Connection | SyncConnection,
    scope: Transaction | _SyncScope | None,
    control: TransactionControl,
    admitted: SessionHandle | None,
    *,
    rollback: bool,
    savepoint: bool,
) -> None:
    """Preserve the receipt even when the connection can no longer be used."""
    observed: TransactionOutcome | None = control.outcome
    error = exc if isinstance(exc, errors.Error) else None
    if observed is None and scope is not None:
        observed = scope._lost_outcome
    if (
        observed is None
        and (scope is not None or db._closed)
        and (
            rollback
            or (error is not None and error.dispatch_state == 'not_sent')
            or (
                isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt))
                and db._closed
                and admitted is not None
                and not admitted.possibly_sent
            )
        )
    ):
        # The operation guard has fenced this admission. A session retired
        # before dispatch cannot commit, even if an earlier query was sent.
        observed = 'rolled_back'
    if scope is not None:
        scope._release(observed or 'unknown')
        # A synchronized substitute rollback or deferred constraint failure
        # leaves the session (and any surviving parent) usable.
        reusable = (
            observed == 'rolled_back'
            and isinstance(exc, (errors.TransactionLostError, errors.ServerError))
            and not exc.connection_invalidated
            and (
                isinstance(exc, errors.TransactionLostError)
                or (
                    not savepoint
                    and admitted is not None
                    and not admitted.in_transaction
                )
            )
        )
        if not reusable:
            if db._owner is not None and observed == 'rolled_back':
                db._owner._record_loss('rolled_back')
            db._retire()
            if error is not None:
                error._connection_invalidated = True
    if error is not None:
        error._transaction_outcome = observed or 'unknown'
        if (
            not savepoint
            and not rollback
            and observed is None
            and isinstance(error, (errors.ConnectionError, errors.InterfaceError))
            and error.dispatch_state == 'possibly_sent'
        ):
            unknown = errors.CommitOutcomeUnknownError('COMMIT was not acknowledged')
            unknown._transaction_outcome = 'unknown'
            unknown._dispatch_state = error.dispatch_state
            unknown._database_unavailable = error.database_unavailable
            unknown._sqlstate = error.sqlstate
            unknown._connection_invalidated = error.connection_invalidated
            raise unknown from error


class Transaction(_SessionExecutor):
    """A transaction or savepoint created by [`transaction()`][gres.Executor.transaction].

    Statements on the same connection run in the innermost active transaction,
    including statements issued through an enclosing `Transaction`.
    """

    _control_timeout: InheritType | None = INHERIT
    _lost_outcome: TransactionOutcome | None = None
    _nested = False
    _db: Connection | None = None
    _parent: Transaction | None = None
    _lease: AbstractAsyncContextManager[_SessionExecutor] | None = None
    _timer: asyncio.TimerHandle | None = None
    _expires: float | None = None
    _batch_failure: BaseException | None = None
    _result: TransactionOutcome | None = None

    def __init__(
        self,
        parent: Executor,
        isolation: IsolationLevel | None,
        read_only: bool | None,
        deferrable: bool | None,
        budget: float | None,
    ) -> None:
        self._signals = parent._signals
        self._source: Executor | None = parent
        self._budget = budget
        # Validate explicit characteristics now. Otherwise the native control
        # depends on whether a transaction is open at *entry*, not declaration.
        self._control = (
            None
            if isolation is None and read_only is None and deferrable is None
            else TransactionControl(isolation, read_only, deferrable)
        )

    @property
    def _connection(self) -> Connection:
        if self._db is None:
            failure = errors.InterfaceError('transaction scope is not active')
            failure._mark_dispatch('not_sent')
            raise failure
        return self._db

    @property
    def outcome(self) -> TransactionOutcome | None:
        """The result of this transaction or savepoint, or `None` before it ends.

        `'released'` keeps the savepoint's changes in the parent without
        committing them. A late server reply can replace `'unknown'` with
        `'committed'`, `'rolled_back'` or `'released'`.
        """
        if self._result == 'unknown' and self._control is not None:
            return self._control.outcome or 'unknown'
        return self._result

    @property
    def _active_scope(self) -> Transaction | None:
        return self._connection._owner

    def _requires_rollback(self) -> bool | None:
        """Snapshot a synchronized scope, before any implicit rollback."""
        db = self._db
        if db is None or db._closed or (backend := db._backend) is None:
            return None
        if backend.retiring or backend.transaction_end is not None:
            return None
        return self._batch_failure is not None or backend.transaction_failed

    def _check_expiry(self, db: Connection, *, sent: bool = False) -> None:
        if (
            self._expires is not None
            and asyncio.get_running_loop().time() >= self._expires
        ):
            if db._wire_idle and db._owner is self:
                db._expire()
            failure = errors.TimeoutError(
                'transaction deadline expired', sent=sent, invalidated=db._closed
            )
            failure._transaction_outcome = self._lost_outcome
            raise failure

    def _retire_at(self, expires: float) -> float:
        """An explicit transaction deadline includes idle time between operations."""
        return expires

    def _record_loss(self, outcome: TransactionOutcome) -> None:
        # Loss of the session ends all still-active savepoints as well as the root.
        scope: Transaction | None = self
        while scope is not None:
            scope._lost_outcome = outcome
            scope = scope._parent

    def _release(self, result: TransactionOutcome) -> None:
        # An explicit rollback can precede lexical exit. Revoke this handle
        # together with restoring the previous owner, never at the next query.
        db = self._db
        if db is not None:
            db._owner = self._parent
            self._db = self._parent = None
        self._result = result
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _unexpected(
        self, result: TransactionOutcome, *, primary: BaseException | None = None
    ) -> None:
        """Revoke every handle before another operation can run on a changed transaction."""
        self._invalidate(result)
        if primary is not None and not isinstance(primary, errors.Error):
            # Especially cancellation: leave conversion to the caller's timeout.
            return
        failure = errors.InterfaceError('raw SQL changed the managed transaction')
        failure._dispatch_state = 'possibly_sent'
        failure._connection_invalidated = True
        failure._transaction_outcome = self.outcome
        raise failure

    def _invalidate(self, result: TransactionOutcome = 'unknown') -> None:
        db = self._connection
        while (scope := db._owner) is not None:
            scope._release('unknown' if scope._parent is not None else result)
        db._retire()

    async def __aenter__(self) -> Self:
        source, self._source = self._source, None
        if source is None:
            raise errors.InterfaceError(
                'transaction and savepoint contexts are one-shot'
            )
        active = source._active_scope
        control = self._control
        if active is not None:
            if control is not None:
                raise errors.ConfigurationError(
                    'a nested transaction is a savepoint; it keeps the isolation level, '
                    'read-only and deferrable settings of the enclosing transaction'
                )
            self._nested = True
            control = TransactionControl.savepoint()
        elif control is None:
            control = TransactionControl()
        self._control = control
        # Only a pool needs a checkout. A held connection already has a lease;
        # avoid an async generator and a no-op context around every savepoint.
        if self._budget is not None:
            self._expires = expires_after(self._budget)
        if active is not None and active._expires is not None:
            self._expires = earlier(self._expires, active._expires)
        start_by = self._expires
        if (
            self._control_timeout is INHERIT
            and (timeout := source._query_timeout) is not None
        ):
            start_by = earlier(start_by, expires_after(timeout))
        if isinstance(source, _SessionExecutor):
            parent = active or source
        else:
            lease = source._borrow(start_by)
            parent = await lease.__aenter__()
            self._lease = lease
        try:
            db = parent._connection
            if self._expires is not None:
                self._check_expiry(db)
            async with db._use(None, control=parent, expires=start_by) as (
                _,
                backend,
            ):
                await backend.begin_transaction(control)
                self._parent = active
                self._db = db
                db._owner = self
                # The parent timer already covers an inherited deadline.
                if self._expires is not None and (
                    active is None or self._expires != active._expires
                ):
                    self._timer = asyncio.get_running_loop().call_at(
                        self._retire_at(self._expires), db._expire
                    )
        except BaseException as primary:
            if self._db is not None:
                self._invalidate()
            if self._lease is not None:
                borrowed, self._lease = self._lease, None
                await borrowed.__aexit__(type(primary), primary, primary.__traceback__)
            raise
        return self

    def __repr__(self) -> str:
        state = self.outcome or ('active' if self._db is not None else 'unentered')
        kind = 'savepoint' if self._nested else 'transaction'
        return f'<gres.Transaction {kind} {state}>'

    def savepoint(self, *, timeout: float | None = None) -> Transaction:
        """Create a savepoint nested in this transaction."""
        return self.transaction(timeout=timeout)

    async def rollback(self) -> None:
        """End this transaction or savepoint now. Repeating a rollback is a no-op.

        Queries through this handle or its prepared statements now raise
        `InterfaceError`. An enclosing transaction remains usable. A pool
        keeps its session checked out until the outer context exits.
        """
        if self._result != 'rolled_back':
            await finish_transaction(self, rollback=True)
            self._batch_failure = None

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._db is None and self._result is None:
            raise errors.InterfaceError('transaction scope has not been entered')
        # Explicit rollback revokes the handle immediately, but the pool lease
        # belongs to the lexical block. Propagate its primary failure to cleanup.
        if self._lease is None:
            await self._exit(exc)
            return
        lease, self._lease = self._lease, None
        try:
            await self._exit(exc)
        except BaseException as primary:
            await lease.__aexit__(type(primary), primary, primary.__traceback__)
            raise
        await lease.__aexit__(exc_type, exc, traceback)

    async def _exit(self, exc: BaseException | None) -> None:
        if self._result is not None:
            return
        db = self._connection
        batch = self._batch_failure
        try:
            await finish_transaction(
                self, rollback=exc is not None or batch is not None
            )
            if batch is not None:
                self._batch_failure = None
            if exc is None and batch is not None:
                loss = errors.TransactionLostError(
                    'incomplete batch: scope rolled back'
                )
                loss._transaction_outcome = 'rolled_back'
                loss._dispatch_state = 'possibly_sent'
                loss._connection_invalidated = db._closed
                loss._transaction_aborted = True
                if isinstance(batch, errors.Error):
                    loss._database_unavailable = batch.database_unavailable
                    loss._batch_index = batch.batch_index
                    loss._sqlstate = batch.sqlstate
                raise loss from batch
        except BaseException as cleanup:
            if self._result is None and db._owner is not None:
                # The lexical owner is leaving with a child or statement still active.
                # There is no longer a caller who can safely finish this transaction.
                self._invalidate()
                if isinstance(cleanup, errors.Error):
                    cleanup._dispatch_state = 'not_sent'
                    cleanup._connection_invalidated = True
                    cleanup._transaction_outcome = self.outcome
            if batch is not None:
                self._batch_failure = None
            if exc is None:
                raise
            if isinstance(cleanup, asyncio.CancelledError):
                raise
            exc.add_note(f'transaction cleanup: {cleanup}')
        if (
            exc is not None
            and isinstance(exc, errors.Error)
            and exc.transaction_outcome is None
        ):
            # A failure from another completed scope keeps its own disposition.
            exc._transaction_outcome = self.outcome
            if db._closed:
                exc._connection_invalidated = True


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


class OperationTransaction(Transaction):
    """A batch or typed COPY owns BEGIN through COMMIT and one rollback budget."""

    _control_timeout = None
    _cleanup_end: float | None = None

    def __init__(self, parent: Connection, budget: float | None) -> None:
        super().__init__(parent, None, None, None, budget)

    def _retire_at(self, expires: float) -> float:
        # _use cancels the caller at the work deadline. Leave time to abort
        # and roll back, but still retire if a producer never returns control.
        return expires + self._connection._cleanup_timeout

    def _cleanup_budget(self) -> float:
        """CopyFail, synchronization and ROLLBACK share a single allowance."""
        now = asyncio.get_running_loop().time()
        if self._cleanup_end is None:
            end = now + self._connection._cleanup_timeout
            self._cleanup_end = min(end, self._timer.when()) if self._timer else end
        return max(0.0, self._cleanup_end - now)

    async def _exit(self, exc: BaseException | None) -> None:
        # Even if the event loop did not run its timer during the final
        # conversion, don't dispatch COMMIT after the work deadline.
        if (
            exc is None
            and self._expires is not None
            and asyncio.get_running_loop().time() >= self._expires
        ):
            backend = self._connection._backend
            failure = errors.TimeoutError(
                'operation deadline expired before commit',
                sent=backend is not None and backend.possibly_sent,
            )
            if backend is not None:
                failure._transaction_aborted = self._requires_rollback()
            self._expires = None
            await super()._exit(failure)
            raise failure
        if exc is not None:
            # Only rollback remains; admission must not reapply the work timer.
            self._expires = None
        await super()._exit(exc)
