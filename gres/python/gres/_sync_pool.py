"""Thread-safe bounded pool of synchronous PostgreSQL sessions backed by Rust SyncPoolCore."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Generator  # ruff: ignore[typing-only-standard-library-import] - runtime annotations for SyncPool
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import TYPE_CHECKING, Self, Unpack

from gres import errors
from gres._config import ConnectionConfig, _SyncConnectionSettings
from gres._connection import report_observations
from gres._deadline import (
    INHERIT,
    InheritType,
    duration,
    earlier,
    sync_expires_after,
    sync_remaining,
)
from gres._lib import PoolSlot, SessionHandle, SyncPoolCore
from gres._pool import PoolStats
from gres._resource import close_sync_context
from gres._sync_connection import SyncConnection
from gres._sync_listener import _SyncListenSource

if TYPE_CHECKING:
    from types import TracebackType

    from gres._sync_executor import _SyncSessionExecutor
    from gres._telemetry import PoolPhase

_LOG = logging.getLogger('gres.pool')


class _ConfigureSyncConnection(SyncConnection):
    """Short-lived non-closing sync connection facade passed to `SyncPool(..., configure=...)`."""

    def __init__(
        self, pool: SyncPool, backend: SessionHandle, operation_timeout: float | None
    ) -> None:
        cfg = pool._config
        self._backend = backend
        self._signals = cfg._signals
        self._pool_mode = cfg._pool_mode
        self._auto_prepare = cfg._auto_prepare
        self._adapters = cfg._adapters
        self._decoding = cfg._decoding
        self._max_value_bytes = cfg._max_value_bytes
        self._operation_timeout = operation_timeout
        self._cleanup_timeout = cfg._cleanup_timeout
        self._pid = cfg._pid
        self._flags = cfg._flags.__class__()

    def open(self) -> None:
        raise errors.InterfaceError('cannot open connection inside configure hook')

    def close(self) -> None:
        raise errors.InterfaceError('cannot close connection inside configure hook')


class _SyncLease(SyncConnection):
    """A checked-out pooled synchronous session; `close()` returns it to its pool."""

    def __init__(self, pool: SyncPool, backend: SessionHandle) -> None:
        cfg = pool._config
        self._pool = pool
        self._backend = backend
        self._signals = cfg._signals
        self._pool_mode = cfg._pool_mode
        self._auto_prepare = cfg._auto_prepare
        self._adapters = cfg._adapters
        self._decoding = cfg._decoding
        self._max_value_bytes = cfg._max_value_bytes
        self._operation_timeout = cfg._operation_timeout
        self._cleanup_timeout = cfg._cleanup_timeout
        self._pid = cfg._pid
        self._flags = cfg._flags.__class__()

    def __repr__(self) -> str:
        if self._closed:
            state = 'closed'
        elif self._owner is not None:
            state = 'in transaction'
        else:
            state = 'open'
        return f'<gres.SyncConnection pooled {state}>'

    def open(self) -> None:
        self._check_process()
        if self._closed:
            raise errors.InterfaceError('pooled connection has been returned')

    def _revoke(self) -> None:
        """Stop admission through the Python lease and native prepared statements."""
        self._record_idle_loss()
        self._closed = True
        self._flags.set_closed(True)
        self._backend = None

    def _release(self, *, defer_idle_reset: bool) -> None:
        with self._pool._lifecycle:
            slot = self._pool._leases.pop(self, None)
            if slot is None:
                return
            backend = self._backend
            reusable = not self._closed and self._owner is None
            self._revoke()
        if backend is not None:
            self._pool._release(
                backend, slot, reusable and not backend.retiring, defer_idle_reset
            )

    def _close_after(self, primary: BaseException) -> None:
        try:
            self._release(defer_idle_reset=False)
        except errors.Error as cleanup:
            primary.add_note(f'pool connection cleanup: {cleanup}')

    def close(self) -> None:
        """Return this checked-out session to its pool."""
        self._check_process()
        self._release(defer_idle_reset=True)


class SyncPool(_SyncListenSource):
    """A thread-safe bounded pool of synchronous PostgreSQL sessions.

    Construction does not open a socket. Use `open()` or `with SyncPool(...) as pool:`
    to authenticate the initial connections, and `connection()` to hold one session
    across multiple operations. Safe to share across threads (including free-threaded
    Python 3.15t).

    A `configure` callback runs once on opening and before each checkout. Finish
    all operations and transactions on its short-lived connection before returning.
    """

    def __init__(
        self,
        dsn: str | ConnectionConfig | None = None,
        *,
        min_size: int = 0,
        max_size: int = 10,
        max_idle: float | None = 300.0,
        max_waiters: int = 100,
        configure: Callable[[SyncConnection], None] | None = None,
        **settings: Unpack[_SyncConnectionSettings],
    ) -> None:
        if (
            type(max_size) is not int
            or max_size <= 0
            or type(max_waiters) is not int
            or max_waiters < 0
        ):
            raise errors.ConfigurationError(
                'max_size must be a positive integer and max_waiters a nonnegative integer'
            )
        if type(min_size) is not int or not 0 <= min_size <= max_size:
            raise errors.ConfigurationError(
                'min_size must be an integer between zero and max_size'
            )
        if 'sequential' in settings or (
            isinstance(dsn, ConnectionConfig) and dsn.sequential
        ):
            raise errors.ConfigurationError(
                'sequential is an option for standalone connections, not pools'
            )
        self._minimum = min_size
        self._maximum = max_size
        self._max_idle = duration(max_idle, 'max_idle')
        self._max_waiters = max_waiters
        self._config = SyncConnection(dsn, **settings)
        if configure is not None and self._config._pool_mode == 'transaction':
            raise errors.ConfigurationError(
                "configure is not supported when pool_mode='transaction'"
            )
        self._configure = configure
        self._signals = self._config._signals
        self._lifecycle = threading.Lock()
        # Serialize publication and revocation of Python capabilities only.
        # The core owns physical sessions, including checkout during configure.
        self._leases: dict[_SyncLease, PoolSlot] = {}
        self._core: SyncPoolCore | None = None
        self._open = False
        self._closed = False

    @property
    def is_open(self) -> bool:
        """Whether this pool is open and accepting checkouts."""
        return self._open and not self._closed

    @property
    def closed(self) -> bool:
        """Whether this pool has been closed."""
        return self._closed

    @property
    def min_size(self) -> int:
        """Minimum number of open sessions to maintain, including those in use."""
        return self._minimum

    @property
    def max_size(self) -> int:
        """Maximum number of physical sessions the pool may hold."""
        return self._maximum

    @property
    def _query_timeout(self) -> float | None:
        return self._config._operation_timeout

    def __repr__(self) -> str:
        state = 'closed' if self._closed else 'open' if self._open else 'unopened'
        stats = self.stats
        return (
            f'<gres.SyncPool {state} idle={stats.idle} in_use={stats.in_use} '
            f'waiters={stats.waiters} max_size={self._maximum}>'
        )

    @property
    def stats(self) -> PoolStats:
        """Report session counts and waiting callers without checking out a session."""
        core = self._core
        if core is None:
            return PoolStats(0, 0, 0, 0, 0, 0)
        return PoolStats(*core.stats())

    def _phase_time(self, phase: PoolPhase):
        signals = self._signals
        return (
            nullcontext()
            if signals is None or signals.pool_duration is None
            else signals.pool_phase(phase)
        )

    def _drain_reset_failures(self, core: SyncPoolCore) -> None:
        failed = core.take_reset_failures()
        if failed:
            _LOG.warning(
                'retired %d pooled session(s) after background reset failure',
                failed,
            )

    def open(self) -> None:
        """Authenticate the initial connection(s) before reporting readiness.

        With `configure=`, one session is also configured here, even when `min_size`
        is zero. An error from the hook, or a transaction it leaves open, is raised
        and the pool stays unopened.
        """
        self._config._check_process()
        with self._lifecycle:
            if self._closed or self._config._opening:
                raise errors.InterfaceError('pool is closed or already opening')
            if self._open:
                return
            self._config._opening = True
        core: SyncPoolCore | None = None
        try:
            template = self._config._build_template()
            if self._signals is not None:
                self._signals.open_pool()
            if self._closed:
                raise errors.InterfaceError('pool closed during opening')
            core = SyncPoolCore(
                template,
                self._minimum,
                self._maximum,
                self._max_idle,
                self._max_waiters,
                self._config._open_timeout,
                self._config._cleanup_timeout,
                self._config._pool_mode == 'transaction',
            )
            expires = (
                sync_expires_after(self._config._open_timeout)
                if self._configure is not None
                else None
            )
            with self._phase_time('create'):
                try:
                    core.warm_sync()
                except errors.TimeoutError as exc:
                    exc._database_unavailable = True
                    raise
                if self._configure is not None:
                    self._configure_first_session(core, expires)
            with self._lifecycle:
                if self._closed:
                    raise errors.InterfaceError('pool closed during opening')
                self._core = core
                self._open = True
                core = None
        except BaseException as primary:
            if core is not None:
                try:
                    done = core.close_sync()
                    if not done and not isinstance(
                        primary, (KeyboardInterrupt, errors.TimeoutError)
                    ):
                        if self._signals is not None:
                            self._signals.cleanup_wait_expired('pool_startup')
                        primary.add_note(
                            'pool startup cleanup: pool startup cleanup is still pending'
                        )
                except errors.Error as cleanup:
                    primary.add_note(f'pool startup cleanup: {cleanup}')
            raise
        finally:
            with self._lifecycle:
                self._config._opening = False

    def _configure_first_session(
        self, core: SyncPoolCore, expires: float | None
    ) -> None:
        """Run `configure` once during `open()`, then reset the session and keep it idle."""
        try:
            backend, slot, _created = core.checkout_sync(
                timeout=sync_remaining(expires)
            )
        except errors.TimeoutError as exc:
            exc._database_unavailable = True
            raise
        report_observations(backend, self._signals)
        try:
            self._run_configure(backend, expires)
        except BaseException as primary:
            try:
                core.release_sync(backend, slot, False, False)
            except errors.Error as cleanup:
                primary.add_note(f'pool configure cleanup: {cleanup}')
            raise
        # The first checkout configures again, so it must not see this run's state.
        core.release_sync(backend, slot, True, False)

    def _run_configure(self, backend: SessionHandle, expires: float | None) -> None:
        configure = self._configure
        if configure is None:
            return
        rem = sync_remaining(expires)
        if rem is not None and rem <= 0.0:
            expired = errors.TimeoutError(
                'opening deadline expired before configure', sent=False
            )
            expired._database_unavailable = True
            raise expired
        op_timeout = earlier(self._config._operation_timeout, rem)
        facade = _ConfigureSyncConnection(self, backend, op_timeout)
        try:
            configure(facade)
        finally:
            facade._closed = True
            facade._flags.set_closed(True)
            facade._backend = None
        # A concurrent operation (including a native prepared statement) can
        # still hold the backend. Revoke admission before checking its guard.
        if not backend.try_enter_operation():
            raise errors.InterfaceError(
                'configure callback left an unfinished operation'
            )
        backend.exit_operation()
        if backend.retiring:
            raise errors.InterfaceError('configure callback lost its session')
        if facade._owner is not None or backend.in_transaction:
            raise errors.InterfaceError('configure callback left an open transaction')

    def _acquire(self, budget: float | None) -> _SyncLease:
        self._config._check_process()
        core = self._core
        if not self._open or self._closed or core is None:
            raise errors.InterfaceError('pool is not open')
        expires = sync_expires_after(budget) if self._configure is not None else None
        self._drain_reset_failures(core)
        try:
            with self._phase_time('wait'):
                backend, slot, _created = core.checkout_sync(timeout=budget)
        except errors.TimeoutError as exc:
            exc._database_unavailable = True
            if exc.phase is None:
                if 'pool checkout' in str(exc):
                    exc._phase = 'pool_wait'
                    exc.args = (
                        'pool checkout deadline expired; if you already hold a lease, use the '
                        'checked-out connection or transaction instead of calling the pool again',
                    )
                else:
                    exc._phase = 'connect'
                    exc.args = (
                        f'while opening a physical connection for pool checkout: {exc}',
                    )
            raise
        report_observations(backend, self._signals)
        if self._configure is not None:
            try:
                self._run_configure(backend, expires)
            except BaseException as primary:
                try:
                    core.release_sync(backend, slot, False, False)
                except errors.Error as cleanup:
                    primary.add_note(f'pool configure cleanup: {cleanup}')
                raise
        lease = _SyncLease(self, backend)
        with self._lifecycle:
            if self._closed:
                # The core owns retirement even if close raced with configure.
                raise errors.InterfaceError('pool closed during checkout')
            self._leases[lease] = slot
        return lease

    def _release(
        self,
        backend: SessionHandle,
        slot: PoolSlot,
        reusable: bool,
        defer_idle_reset: bool,
    ) -> None:
        core = self._core
        if core is None:
            backend.retire()
            slot.release()
            return
        unfinished = reusable and backend.in_transaction
        try:
            with self._phase_time('reset' if reusable else 'close'):
                code = core.release_sync(backend, slot, reusable, defer_idle_reset)
        except errors.Error as failure:
            failure._connection_invalidated = True
            if unfinished:
                failure._transaction_outcome = 'rolled_back'
            raise
        finally:
            report_observations(backend, self._signals)
            self._drain_reset_failures(core)
        if code == 1:
            error = errors.InterfaceError(
                'session returned to the pool with an unfinished raw transaction; rolled back'
            )
            error._transaction_outcome = 'rolled_back'
            error._dispatch_state = 'possibly_sent'
            error._connection_invalidated = False
            raise error
        if code == 2:
            if self._signals is not None:
                self._signals.cleanup_wait_expired('pool_connection')
            exc = errors.TimeoutError(
                'pool connection cleanup is still pending', sent=False
            )
            exc._dispatch_state = None
            raise exc

    def _borrow(self, expires: float | None) -> AbstractContextManager[SyncConnection]:
        return self.connection(timeout=sync_remaining(expires))

    def _acquire_op(
        self, timeout: float | InheritType | None
    ) -> tuple[_SyncSessionExecutor, SessionHandle, float | None, SyncConnection]:
        expires = self._operation_deadline(timeout)
        lease = self._acquire(sync_remaining(expires))
        try:
            actor, backend, op_expires = lease._enter_op(lease, None, expires=expires)
        except BaseException as primary:
            lease._close_after(primary)
            raise
        lease._reset_after = self._configure is None
        return actor, backend, op_expires, lease

    def _finish_op(
        self,
        actor: _SyncSessionExecutor,
        backend: SessionHandle,
        db: SyncConnection,
        exc: BaseException | None,
    ) -> None:
        lease = db
        assert isinstance(lease, _SyncLease)
        try:
            lease._exit_op(actor, backend, exc, control=False)
        except BaseException as err:
            lease._close_after(err)
            raise
        if exc is not None:
            lease._close_after(exc)
        else:
            lease._release(defer_idle_reset=True)

    @contextmanager
    def connection(
        self, *, timeout: float | InheritType | None = INHERIT
    ) -> Generator[SyncConnection, None, None]:
        """Check out one session until the block exits. The checkout timeout does not limit the block."""
        lease = self._acquire(
            self._config._operation_timeout
            if isinstance(timeout, InheritType)
            else duration(timeout, 'timeout')
        )
        try:
            yield lease
        except BaseException as primary:
            lease._close_after(primary)
            raise
        else:
            lease._check_process()
            lease._release(defer_idle_reset=True)

    def invalidate_types(self) -> None:
        """Refresh client type metadata for subsequent operations on this pool.

        Thread-safe: sends no SQL, does not disconnect borrowers, and does not
        change results already in flight.
        """
        self._config._check_process()
        core = self._core
        if not self._open or self._closed or core is None:
            raise errors.InterfaceError('pool is not open')
        core.invalidate_types()

    def close(self) -> None:
        """Close the pool and its sessions; closing is terminal.

        New checkouts fail, checked-out connections stop working, and Gres
        waits up to `cleanup_timeout` for cleanup. If the wait times out,
        call `close()` again to wait for the same cleanup.
        """
        self._config._check_process()
        with self._lifecycle:
            self._closed = True
            self._open = False
            core = self._core
            leases = self._leases
            for lease in leases:
                lease._revoke()
            self._leases = {}
        if core is None:
            return
        done = core.close_sync()
        self._drain_reset_failures(core)
        if not done:
            if self._signals is not None:
                self._signals.cleanup_wait_expired('pool')
            exc = errors.TimeoutError('pool cleanup is still pending', sent=False)
            exc._dispatch_state = None
            raise exc

    def __enter__(self) -> Self:
        self.open()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        close_sync_context(self.close, 'pool', exc)
