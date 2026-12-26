"""Exclusive synchronous transaction/savepoint handles and their server-confirmed dispositions."""

from __future__ import annotations

import time
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import TYPE_CHECKING, Self

from gres import errors
from gres._deadline import (
    INHERIT,
    InheritType,
    earlier,
    sync_expires_after,
    sync_remaining,
)
from gres._lib import TransactionControl
from gres._sync_executor import SyncExecutor, _SyncSessionExecutor
from gres._transaction import _finish_failed
from gres._types import IsolationLevel, TransactionOutcome  # ruff: ignore[typing-only-first-party-import] - get_type_hints(SyncTransaction.outcome.fget)

if TYPE_CHECKING:
    from collections.abc import Generator
    from types import TracebackType

    from gres._lib import DeadlineTimer, SessionHandle
    from gres._sync_connection import SyncConnection


def finish_sync_transaction(
    actor: SyncConnection | _SyncScope, *, rollback: bool
) -> None:
    """Finish one managed scope, or SQLAlchemy's transaction on a raw session."""
    scope = actor if isinstance(actor, _SyncScope) else None
    if scope is not None and scope._result is not None:
        raise errors.InterfaceError('the transaction has already ended')
    db = actor._connection
    db._check_process()
    backend = db._backend
    if scope is not None:
        if db._phase is not None:
            raise errors.InterfaceError(
                'another operation is in progress on this connection'
            )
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
        if not backend.in_transaction:
            return
        control = TransactionControl()
        timeout = INHERIT
    else:
        control = scope._control
        assert control is not None
        timeout = scope._control_timeout
    savepoint = scope is not None and scope._nested
    cleanup = rollback or (savepoint and backend.transaction_failed)
    try:
        _, admitted, expires = db._enter_op(
            actor, timeout, control=True, cleanup=cleanup
        )
    except errors.TimeoutError as exc:
        if scope is not None:
            _finish_failed(
                exc, db, scope, control, None, rollback=rollback, savepoint=savepoint
            )
        raise
    # The operation guard must cover revocation as well as dispatch: no other
    # thread may issue a statement through this scope once COMMIT has replied.
    failure = None
    try:
        if scope is not None:
            scope._cancel_idle_timer()
        admitted.finish_transaction_sync(
            control, rollback, timeout=sync_remaining(expires)
        )
        if scope is not None:
            if rollback:
                scope._release('rolled_back')
            else:
                scope._release('released' if savepoint else 'committed')
    except BaseException as exc:
        failure = exc
        if isinstance(exc, KeyboardInterrupt):
            db._retire()
        _finish_failed(
            exc, db, scope, control, admitted, rollback=rollback, savepoint=savepoint
        )
        raise
    finally:
        db._exit_op(actor, admitted, failure, control=True)


class _SyncScope(_SyncSessionExecutor):
    _control_timeout: InheritType | None = INHERIT
    _nested = False
    _budget: float | None = None
    _lost_outcome: TransactionOutcome | None = None

    def __init__(
        self, parent: SyncExecutor, control: TransactionControl | None
    ) -> None:
        self._signals = parent._signals
        self._source: SyncExecutor | None = parent
        self._parent: _SyncScope | None = None
        self._db: SyncConnection | None = None
        self._context: AbstractContextManager[Self] | None = None
        self._control = control
        self._batch_failure: BaseException | None = None
        self._result: TransactionOutcome | None = None
        self._timer: DeadlineTimer | None = None
        self._expires: float | None = None

    @property
    def _connection(self) -> SyncConnection:
        if self._db is None:
            failure = errors.InterfaceError('transaction scope is not active')
            failure._mark_dispatch('not_sent')
            raise failure
        return self._db

    @property
    def outcome(self) -> TransactionOutcome | None:
        """How the transaction ended, or `None` until it ends.

        `'committed'`, `'rolled_back'`, `'released'` for a savepoint, or `'unknown'`
        while a lost commit acknowledgment is still awaited.
        """
        if self._result == 'unknown' and self._control is not None:
            return self._control.outcome or 'unknown'
        return self._result

    @property
    def _active_scope(self) -> _SyncScope | None:
        return self._connection._owner

    def _requires_rollback(self) -> bool | None:
        db = self._db
        if db is None or db._closed or (backend := db._backend) is None:
            return None
        if backend.retiring or backend.transaction_end is not None:
            return None
        return self._batch_failure is not None or backend.transaction_failed

    def _check_expiry(self, db: SyncConnection, *, sent: bool = False) -> None:
        if self._expires is not None and time.monotonic() >= self._expires:
            if db._owner is self and db._phase in (None, 'discovery'):
                db._retire()
            exc = errors.TimeoutError(
                'transaction deadline expired',
                sent=sent,
                invalidated=db._closed,
            )
            exc._transaction_outcome = self._lost_outcome
            raise exc

    def _record_loss(self, outcome: TransactionOutcome) -> None:
        scope: _SyncScope | None = self
        while scope is not None:
            scope._lost_outcome = outcome
            scope = scope._parent

    def _cancel_idle_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _resume_idle_timer(self, db: SyncConnection, backend: SessionHandle) -> None:
        """Restore the surviving scope's absolute deadline after control or cleanup."""
        if self._expires is None or self._timer is not None or db._closed:
            return
        remaining = self._retire_at(self._expires) - time.monotonic()
        if remaining <= 0:
            db._retire()
            return
        try:
            self._timer = backend.arm_deadline(remaining)
        except BaseException:
            self._invalidate()
            raise

    def _release(self, outcome: TransactionOutcome) -> None:
        self._cancel_idle_timer()
        self._result = outcome
        db = self._db
        if db is not None:
            if db._owner is self:
                db._set_owner(self._parent)
            self._db = self._parent = None

    def _invalidate(self, outcome: TransactionOutcome = 'unknown') -> None:
        db = self._connection
        while (scope := db._owner) is not None:
            scope._release('unknown' if scope._nested else outcome)
        db._retire()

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

    def __enter__(self) -> Self:
        if self._source is None:
            raise errors.InterfaceError('transaction scope cannot be entered twice')
        context = self._lifecycle()
        self._context = context
        try:
            return context.__enter__()
        except BaseException:
            self._context = None
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        context = self._context
        self._context = None
        if context is not None:
            context.__exit__(exc_type, exc, traceback)

    @contextmanager
    def _lifecycle(self) -> Generator[Self, None, None]:
        source = self._source
        assert source is not None
        self._source = None
        active = source._active_scope
        if active is not None:
            if self._control is not None:
                raise errors.ConfigurationError(
                    'a nested transaction is a savepoint; it keeps the isolation level, '
                    'read-only and deferrable settings of the enclosing transaction'
                )
            source = active
            self._nested = True
            self._control = TransactionControl.savepoint()
            self._expires = earlier(active._expires, sync_expires_after(self._budget))
        else:
            if self._control is None:
                self._control = TransactionControl()
            self._expires = sync_expires_after(self._budget)
        start_by = earlier(
            self._expires, source._operation_deadline(self._control_timeout)
        )
        with source._borrow(start_by) as parent:
            db = parent._connection
            db._check_process()
            self._check_expiry(db)
            with db._use(parent, None, control=True, expires=start_by) as (
                _,
                backend,
                op_expires,
            ):
                backend.begin_transaction_sync(
                    self._control, timeout=sync_remaining(op_expires)
                )
                self._parent = active
                self._db = db
                # Only the innermost scope arms a timer. It includes every
                # inherited deadline and can fence them all during cleanup.
                if active is not None:
                    active._cancel_idle_timer()
                db._set_owner(self)
            try:
                yield self
            except BaseException as primary:
                self._exit(primary)
                raise
            else:
                self._exit(None)

    def _retire_at(self, expires: float) -> float:
        return expires

    def _exit(self, exc: BaseException | None) -> None:
        if self._result is not None:
            return
        db = self._connection
        batch = self._batch_failure
        try:
            finish_sync_transaction(self, rollback=exc is not None or batch is not None)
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
            if exc is None or not isinstance(cleanup, errors.Error):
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


class SyncTransaction(_SyncScope):
    """A synchronous transaction or savepoint context; commits on clean exit, rolls back on error."""

    def __init__(
        self,
        parent: SyncExecutor,
        isolation: IsolationLevel | None,
        read_only: bool | None,
        deferrable: bool | None,
        timeout: float | None = None,
    ) -> None:
        super().__init__(
            parent,
            None
            if isolation is None and read_only is None and deferrable is None
            else TransactionControl(isolation, read_only, deferrable),
        )
        self._budget = timeout

    def __repr__(self) -> str:
        state = (
            self.outcome
            if self.outcome is not None
            else 'active'
            if self._db is not None
            else 'unentered'
        )
        kind = 'savepoint' if self._nested else 'transaction'
        return f'<gres.SyncTransaction {kind} {state}>'

    def savepoint(self, *, timeout: float | None = None) -> SyncTransaction:
        """Create a savepoint nested in this transaction."""
        return self.transaction(timeout=timeout)

    def rollback(self) -> None:
        """End this scope and its prepared handles now. Repeating a rollback is a no-op."""
        if self._result != 'rolled_back':
            finish_sync_transaction(self, rollback=True)
        self._batch_failure = None


class SyncOperationTransaction(_SyncScope):
    """Transaction owned by one standalone operation such as `execute_many` or binary COPY."""

    _cleanup_end: float | None = None

    def __init__(self, parent: SyncExecutor, budget: float | None) -> None:
        super().__init__(parent, None)
        self._control_timeout = None
        self._budget = budget

    def _retire_at(self, expires: float) -> float:
        return expires + self._connection._cleanup_timeout

    def _cleanup_budget(self) -> float:
        """CopyFail, synchronization and ROLLBACK share a single allowance."""
        now = time.monotonic()
        if self._cleanup_end is None:
            start = now if self._expires is None else min(now, self._expires)
            self._cleanup_end = start + self._connection._cleanup_timeout
        return max(0.0, self._cleanup_end - now)

    def _exit(self, exc: BaseException | None) -> None:
        if (
            exc is None
            and self._expires is not None
            and time.monotonic() >= self._expires
        ):
            backend = self._connection._backend
            failure = errors.TimeoutError(
                'operation deadline expired before commit',
                sent=backend is not None and backend.possibly_sent,
            )
            failure._transaction_aborted = self._requires_rollback()
            self._cleanup_budget()
            self._expires = None
            super()._exit(failure)
            raise failure
        if exc is not None and self._result is None:
            self._cleanup_budget()
            self._expires = None
        super()._exit(exc)


def implicit_sync_transaction(
    actor: _SyncSessionExecutor, budget: float | None
) -> AbstractContextManager[_SyncSessionExecutor]:
    """Ensure an atomic scope; reuse an already-open managed or raw transaction."""
    db = actor._connection
    if db._owner is not None:
        return nullcontext(db._owner)
    if db._backend is not None and db._backend.in_transaction:
        return nullcontext(actor)
    return SyncOperationTransaction(actor, budget)
