"""Driver failures, distinct from cancellation of the calling asyncio task."""

from __future__ import annotations

import builtins

from gres._types import DispatchState, ErrorPhase, TransactionOutcome  # ruff: ignore[typing-only-first-party-import] - runtime property annotations

__all__ = [
    'CardinalityError',
    'CheckViolation',
    'CommitOutcomeUnknownError',
    'ConfigurationError',
    'ConnectionError',
    'DataError',
    'DeadlockDetected',
    'DecodingError',
    'EncodingError',
    'Error',
    'ExclusionViolation',
    'ForeignKeyViolation',
    'IntegrityError',
    'InterfaceError',
    'InternalError',
    'LockNotAvailable',
    'NotNullViolation',
    'NotSupportedError',
    'NotificationOverflowError',
    'OperationalError',
    'PoolBusyError',
    'ProgrammingError',
    'ProtocolError',
    'QueryCanceled',
    'QueryShapeError',
    'ReadOnlySqlTransaction',
    'SerializationFailure',
    'ServerError',
    'SessionTerminatedError',
    'TimeoutError',
    'TransactionLostError',
    'UniqueViolation',
    'UnsupportedTypeError',
]


class Error(Exception):
    """Base class of every error Gres raises.

    `dispatch_state`, `connection_invalidated` and `transaction_outcome` say what is
    known about the failed call's effect.
    """

    _database_unavailable: bool = False
    _sqlstate: str | None = None
    _batch_index: int | None = None
    _transaction_aborted: bool | None = None
    _phase: ErrorPhase | None = None
    _parameter_position: int | None = None
    _parameter_name: str | None = None
    _column_index: int | None = None
    _column_name: str | None = None
    _postgres_type: str | None = None
    _python_type: type[object] | None = None
    _dispatch_state: DispatchState | None = None
    _connection_invalidated: bool | None = None
    _transaction_outcome: TransactionOutcome | None = None

    def _mark_dispatch(self, state: DispatchState) -> None:
        """Add local boundary information only when the error has no native status."""
        if self.dispatch_state is None:
            self._dispatch_state = state
            if self._connection_invalidated is None:
                self._connection_invalidated = False

    @property
    def database_unavailable(self) -> bool:
        """Whether an availability failure prevented obtaining or keeping a session.

        Includes lost transport, TLS negotiation failures, pool exhaustion,
        open and checkout deadlines, and known PostgreSQL startup refusals and
        shutdowns. This describes the failed operation, not the health of the
        whole cluster. It does not imply the failure was temporary or that
        retrying is safe. Check `dispatch_state` and `transaction_outcome`
        before replaying a write.
        """
        return self._database_unavailable

    @property
    def sqlstate(self) -> str | None:
        """Five-character PostgreSQL condition code, when a server response is known."""
        return self._sqlstate

    @property
    def batch_index(self) -> int | None:
        """Zero-based failed input of `execute_many()`, when known."""
        return self._batch_index

    @property
    def transaction_aborted(self) -> bool | None:
        """Whether the managed scope required rollback when the operation failed.

        A statement timeout reports the state after cancellation settles,
        including an incomplete batch. `False` does not rule out execution.
        `None` when no active scope state is known. A subsequent rollback
        is reported separately by `transaction_outcome`.
        """
        return self._transaction_aborted

    @property
    def phase(self) -> ErrorPhase | None:
        """Local step that failed, or `None` when no local stage is identified.

        For a pool checkout timeout, `'pool_wait'` means no slot was acquired and
        `'connect'` means the slot was reserved but a physical session was not ready.
        `'bind'` is placeholder lookup, `'describe'` type resolution, `'encode'`
        parameter conversion and `'decode'` result conversion.
        """
        return self._phase

    @property
    def parameter_position(self) -> int | None:
        """One-based parameter position in the caller's SQL, when known."""
        return self._parameter_position

    @property
    def parameter_name(self) -> str | None:
        """Named SQL placeholder without its dollar prefix."""
        return self._parameter_name

    @property
    def column_index(self) -> int | None:
        """Zero-based column for a local conversion failure, when known."""
        return self._column_index

    @property
    def column_name(self) -> str | None:
        """Input or result column label, or the column reported by PostgreSQL."""
        return self._column_name

    @property
    def postgres_type(self) -> str | None:
        """Diagnostic name of the expected PostgreSQL type, when known."""
        return self._postgres_type

    @property
    def python_type(self) -> type[object] | None:
        """Type of the rejected Python input, without retaining the value."""
        return self._python_type

    @property
    def dispatch_state(self) -> DispatchState | None:
        """Whether the statement may have reached PostgreSQL.

        Only `'not_sent'` rules out execution. `'possibly_sent'` means the statement
        may have run. `None` means dispatch wasn't tracked, as for a timeout while
        waiting for cleanup. For a batch, this covers all inputs, not just one.
        """
        return self._dispatch_state

    @property
    def connection_invalidated(self) -> bool | None:
        """Whether this failure discarded the PostgreSQL session.

        A pool replaces the session; a `Connection` is closed.
        """
        return self._connection_invalidated

    @property
    def transaction_outcome(self) -> TransactionOutcome | None:
        """Outcome recorded when the failure ended a transaction or savepoint.

        `None` if no scope outcome was recorded. `'unknown'` means the scope ended
        without a conclusive result. A late acknowledgment can update the transaction's
        `outcome`, not this snapshot. Releasing a savepoint is not a commit.
        """
        return self._transaction_outcome


class ConfigurationError(Error):
    """An invalid or unsupported connection setting."""


class InterfaceError(Error):
    """The resource cannot accept this operation."""


class NotificationOverflowError(Error):
    """The notification queue filled. Reconcile application state and start a new listener."""


class PoolBusyError(Error):
    """Physical capacity is occupied and the pool cannot admit another waiter."""


class ServerError(Error):
    """PostgreSQL rejected the operation; `sqlstate` identifies the condition."""

    _severity: str | None = None
    _message: str | None = None
    _detail: str | None = None
    _hint: str | None = None
    _position: int | None = None
    _internal_position: int | None = None
    _internal_query: str | None = None
    _context: str | None = None
    _schema_name: str | None = None
    _table_name: str | None = None
    _datatype_name: str | None = None
    _constraint_name: str | None = None

    @property
    def severity(self) -> str | None:
        """Severity reported by PostgreSQL."""
        return self._severity

    @property
    def message(self) -> str | None:
        """Primary server diagnostic message."""
        return self._message

    @property
    def detail(self) -> str | None:
        """Additional detail supplied by PostgreSQL."""
        return self._detail

    @property
    def hint(self) -> str | None:
        """Corrective action suggested by PostgreSQL."""
        return self._hint

    @property
    def position(self) -> int | None:
        """One-based character position in the statement reported by PostgreSQL."""
        return self._position

    @property
    def internal_position(self) -> int | None:
        """One-based character position in the PostgreSQL internal query, if supplied."""
        return self._internal_position

    @property
    def internal_query(self) -> str | None:
        """SQL text of a failed internally generated statement, if supplied."""
        return self._internal_query

    @property
    def context(self) -> str | None:
        """PostgreSQL error context, such as a COPY line or procedure stack, if supplied."""
        return self._context

    @property
    def schema_name(self) -> str | None:
        """Schema identified by the server."""
        return self._schema_name

    @property
    def table_name(self) -> str | None:
        """Table identified by the server."""
        return self._table_name

    @property
    def datatype_name(self) -> str | None:
        """Data type identified by the server."""
        return self._datatype_name

    @property
    def constraint_name(self) -> str | None:
        """Constraint identified by the server."""
        return self._constraint_name


class IntegrityError(ServerError):
    """PostgreSQL rejected a change that would violate an integrity constraint."""


class DataError(ServerError):
    """PostgreSQL could not process the supplied data."""


class ProgrammingError(ServerError):
    """PostgreSQL rejected the SQL syntax, object reference or access rule."""


class OperationalError(ServerError):
    """PostgreSQL reported an operational failure, such as a serialization conflict."""


class NotSupportedError(ServerError):
    """PostgreSQL does not support the requested feature."""


class InternalError(ServerError):
    """PostgreSQL reported an internal error or invalid transaction state."""


# ruff: disable[exception-class-without-error-suffix] - Keep PostgreSQL SQLSTATE condition names.
class UniqueViolation(IntegrityError):
    """A unique constraint rejected a duplicate key (`23505`)."""


class ForeignKeyViolation(IntegrityError):
    """A foreign key constraint would be violated (`23503`)."""


class NotNullViolation(IntegrityError):
    """A `NULL` was rejected by a `NOT NULL` constraint (`23502`)."""


class CheckViolation(IntegrityError):
    """A `CHECK` constraint rejected the row (`23514`)."""


class ExclusionViolation(IntegrityError):
    """An exclusion constraint rejected a conflicting row (`23P01`)."""


class SerializationFailure(OperationalError):
    """PostgreSQL could not serialize the transaction (`40001`)."""


class DeadlockDetected(OperationalError):
    """PostgreSQL aborted the operation to resolve a deadlock (`40P01`)."""


class LockNotAvailable(OperationalError):
    """A `NOWAIT` lock request or `lock_timeout` could not obtain the lock (`55P03`)."""


class QueryCanceled(OperationalError):
    """PostgreSQL canceled the statement, for example at `statement_timeout` (`57014`)."""


class ReadOnlySqlTransaction(InternalError):
    """A write was attempted in a read-only transaction or on a standby (`25006`)."""


# ruff: enable[exception-class-without-error-suffix]


class ConnectionError(Error, builtins.ConnectionError):
    """The physical session could not be established or retained."""


class SessionTerminatedError(ConnectionError, ServerError):
    """PostgreSQL reported a fatal error on an established session."""


class TransactionLostError(ConnectionError):
    """The session can no longer continue the managed transaction."""


class CommitOutcomeUnknownError(TransactionLostError):
    """`COMMIT` may have reached PostgreSQL, but no conclusive response was observed."""


class ProtocolError(ConnectionError):
    """A backend message did not fit the current protocol exchange."""


class QueryShapeError(Error):
    """The statement requested a transfer the selected method cannot supply."""


class DecodingError(Error):
    """A decoded SQL value cannot be represented by the chosen result."""


class EncodingError(Error):
    """A parameter cannot be encoded as the destination PostgreSQL type."""


class UnsupportedTypeError(Error):
    """No installed codec can supply the requested SQL type."""


class CardinalityError(Error):
    """A completed statement returned the wrong number of rows."""

    _phase = 'decode'
    _dispatch_state = 'possibly_sent'
    _connection_invalidated = False


class TimeoutError(Error, builtins.TimeoutError):
    """The driver's monotonic budget expired, not an external task cancellation."""

    def __init__(self, message: str, *, sent: bool, invalidated: bool = False) -> None:
        super().__init__(message)
        self._dispatch_state = 'possibly_sent' if sent else 'not_sent'
        self._connection_invalidated = invalidated
