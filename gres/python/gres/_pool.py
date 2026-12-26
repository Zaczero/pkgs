"""Exclusive session leases. The native gate reserves capacity until physical ownership can transfer."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable  # ruff: ignore[typing-only-standard-library-import] - get_type_hints(Pool.connection)
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Self, Unpack

from gres import errors
from gres._config import ConnectionConfig, ConnectionSettings
from gres._connection import Connection, report_observations, wait_closed
from gres._deadline import (
    INHERIT,
    InheritType,
    deadline,
    duration,
    observe_cleanup,
    remaining,
)
from gres._lib import PoolGate
from gres._listener import _ListenSource
from gres._resource import close_context, start_resource_task

if TYPE_CHECKING:
    from types import TracebackType

    from gres._lib import PoolSlot, SessionHandle
    from gres._telemetry import PoolPhase


_LOG = logging.getLogger('gres.pool')


@dataclass(frozen=True, slots=True)
class PoolStats:
    """A snapshot of the pool's sessions and the callers waiting for one.

    Each session is counted in exactly one of `idle`, `in_use`, `connecting`,
    `resetting` and `closing`; together they hold the capacity, at most `max_size`.

    Attributes:
        idle: Open sessions ready to be checked out.
        in_use: Sessions checked out by callers.
        connecting: Sessions being opened.
        resetting: Returned sessions whose reset has not finished.
        closing: Sessions being closed that still hold capacity.
        waiters: Callers waiting for a session.
    """

    idle: int
    in_use: int
    connecting: int
    resetting: int
    closing: int
    waiters: int

    @property
    def pending_cleanup(self) -> int:
        """Sessions whose reset or close has not finished: `resetting + closing`."""
        return self.resetting + self.closing


class Pool(_ListenSource):
    """A bounded pool of PostgreSQL sessions for one event loop.

    Each query borrows a session. Use `connection()` to keep the same session
    across operations or `transaction()` to commit several statements together.

    Args:
        dsn: A `ConnectionConfig`, PostgreSQL URI or keyword connection string, as for
            `Connection`.
        min_size: Minimum number of open sessions to maintain, including those in use.
        max_size: Physical capacity, including sessions being opened, reset,
            or closed.
        max_idle: Seconds an idle session above `min_size` is kept. `None`
            disables expiry.
        max_waiters: Callers allowed to queue for a session. Further demand
            raises `PoolBusyError`.
        configure: Optional async callback invoked with a `Connection` on each
            new physical session and after session resets. Finish all operations
            and transactions before returning. Not supported when `pool_mode='transaction'`.
        **settings: [Connection options][gres.ConnectionSettings] for each session.
    """

    def __init__(
        self,
        dsn: str | ConnectionConfig | None = None,
        *,
        min_size: int = 0,
        max_size: int = 10,
        max_idle: float | None = 300.0,
        max_waiters: int = 100,
        configure: Callable[[Connection], Awaitable[None]] | None = None,
        **settings: Unpack[ConnectionSettings],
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
        self._minimum = min_size
        self._maximum = max_size
        self._max_idle = duration(max_idle, 'max_idle')
        self._gate = PoolGate(max_size, max_waiters)
        if 'sequential' in settings or (
            isinstance(dsn, ConnectionConfig) and dsn.sequential
        ):
            raise errors.ConfigurationError(
                'sequential is an option for standalone connections, not pools'
            )
        self._config = Connection(dsn, **settings)
        if configure is not None and self._config._pool_mode == 'transaction':
            raise errors.ConfigurationError(
                "configure is not supported when pool_mode='transaction'"
            )
        self._configure = configure
        self._signals = self._config._signals
        self._factory: Callable[[], SessionHandle] | None = None
        self._open = False
        self._closed = False
        self._idle: dict[SessionHandle, float] = {}
        self._alarm: asyncio.TimerHandle | None = None
        self._refill: asyncio.Task[None] | None = None
        self._retry_at = 0.0
        self._watchers: set[asyncio.Task[None]] = set()
        self._leases: dict[_Lease, PoolSlot] = {}
        self._cleanups: dict[_Lease, bool] = {}
        self._connecting: set[_Lease] = set()
        self._closing_idle = 0
        self._drain_task: asyncio.Task[None] | None = None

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
            f'<gres.Pool {state} idle={stats.idle} in_use={stats.in_use} '
            f'waiters={stats.waiters} max_size={self._maximum}>'
        )

    def _borrow(self, expires: float | None):
        return self.connection(timeout=remaining(expires))

    @asynccontextmanager
    async def _operation(
        self, timeout: float | InheritType | None
    ) -> AsyncGenerator[tuple[Connection, SessionHandle], None]:
        # Only acquisition spends time before admission. A held connection uses its
        # own operation guard directly without creating a lease or another deadline.
        expires = self._operation_deadline(timeout)
        lease = await self._acquire(remaining(expires))
        try:
            async with lease._use(None, expires=expires) as (_, backend):
                lease._reset_after = self._configure is None
                yield lease, backend
        except BaseException as primary:
            await lease._close_after(primary)
            raise
        else:
            await lease.aclose()

    def invalidate_types(self) -> None:
        """Refresh client type metadata for subsequent operations on this pool.

        Call on the pool's event loop after the migration commits. The call sends
        no SQL, does not disconnect borrowers, and does not change results already
        in flight. Other pools and processes must be notified separately.
        """
        self._config._check_loop()
        if not self._open or self._closed:
            raise errors.InterfaceError('pool is not open')
        for backend in self._idle:
            backend.invalidate_types()
        for lease in (*self._leases, *self._cleanups):
            if lease._backend is not None:
                lease._backend.invalidate_types()

    @property
    def stats(self) -> PoolStats:
        """Report session counts and waiting callers without checking out a session."""
        worker_resets = sum(session.resetting for session in self._idle)
        resetting = sum(self._cleanups.values()) + worker_resets
        cleanup = len(self._cleanups) + self._closing_idle + worker_resets
        return PoolStats(
            len(self._idle) - worker_resets,
            len(self._leases) - len(self._connecting),
            len(self._connecting),
            resetting,
            cleanup - resetting,
            self._gate.waiters,
        )

    async def open(self) -> None:
        """Open and authenticate `max(1, min_size)` sessions before returning."""
        loop = self._config._check_loop()
        if self._closed or self._config._opening:
            raise errors.InterfaceError('pool is closed or already opening')
        if self._open:
            return
        self._config._loop = loop
        self._config._opening = True
        try:
            async with deadline(self._config._open_timeout, unavailable=True):
                if self._drain_task is not None:
                    await asyncio.shield(self._drain_task)
                    if self._closed:
                        raise errors.InterfaceError('pool closed during opening')
                    self._drain_task = None
                self._factory = await self._config._session_factory()
                if self._signals is not None:
                    self._signals.open_pool()
                if self._closed:
                    raise errors.InterfaceError('pool closed during opening')
                for _ in range(max(1, self._minimum)):
                    await self._warm(await self._gate.acquire())
                self._open = True
                self._maintain()
        except BaseException as primary:
            self._open = False
            try:
                drain = self._drain()
                if not isinstance(
                    primary, (asyncio.CancelledError, errors.TimeoutError)
                ):
                    await observe_cleanup(
                        drain,
                        self._config._cleanup_timeout,
                        'pool_startup',
                        self._signals,
                    )
            except errors.Error as cleanup:
                primary.add_note(f'pool startup cleanup: {cleanup}')
            finally:
                self._factory = None
            raise
        finally:
            self._config._opening = False

    def _phase_time(self, phase: PoolPhase):
        signals = self._signals
        return (
            nullcontext()
            if signals is None or signals.pool_duration is None
            else signals.pool_phase(phase)
        )

    async def _warm(self, slot: PoolSlot) -> None:
        lease = await self._checkout(slot, fresh=True)
        self._publish(lease)
        self._leases.pop(lease).release()

    def _publish(self, lease: _Lease) -> None:
        self._idle[lease._detach()] = asyncio.get_running_loop().time()

    def _watch(self, session: SessionHandle) -> None:
        async def lost() -> None:
            await wait_closed(session, self._signals)
            if self._idle.pop(session, None) is not None:
                self._maintain()

        watcher = start_resource_task(lost(), name='gres pool connection watcher')
        self._watchers.add(watcher)
        watcher.add_done_callback(self._watchers.discard)

    def _maintain(self) -> None:
        """Expire only surplus idle sessions and reserve a vacant slot before replenishment."""
        if not self._open or self._closed:
            return
        if self._alarm is not None:
            self._alarm.cancel()
            self._alarm = None
        loop = asyncio.get_running_loop()
        healthy = len(self._idle) + len(self._leases) + sum(self._cleanups.values())
        if healthy < self._minimum:
            if (
                self._refill is not None
                or len(self._idle) + len(self._leases) + len(self._cleanups)
                >= self._maximum
            ):
                return
            if self._retry_at > loop.time():
                self._alarm = loop.call_at(self._retry_at, self._maintain)
                return
            slot = self._gate.try_acquire()
            if slot is None:
                return

            async def replenish() -> None:
                async with deadline(self._config._open_timeout, unavailable=True):
                    await self._warm(slot)

            self._refill = start_resource_task(replenish(), name='gres pool refill')
            self._refill.add_done_callback(self._refilled)
        elif healthy > self._minimum and self._idle and self._max_idle is not None:
            session = next(iter(self._idle))
            expires = self._idle[session] + self._max_idle
            if expires > loop.time():
                self._alarm = loop.call_at(expires, self._maintain)
                return
            slot = self._gate.try_acquire()
            if slot is not None:
                del self._idle[session]
                retiring = _Lease(self)
                retiring._backend = session
                self._leases[retiring] = slot
                retiring._retire()
                retiring._start_release()

    def _refilled(self, task: asyncio.Task[None]) -> None:
        self._refill = None
        if not task.cancelled() and task.exception() is not None:
            # Maintenance never spins on an unreachable server. Demand can still try immediately.
            self._retry_at = asyncio.get_running_loop().time() + 1.0
        self._maintain()

    async def _run_configure(self, lease: _Lease, session: SessionHandle) -> None:
        configure = self._configure
        if configure is None:
            return
        facade = _ConfigureConnection(self, session)
        try:
            await configure(facade)
            if facade._phase is not None or facade._producer is not None:
                raise errors.InterfaceError(
                    'configure callback left an unfinished operation'
                )
            if facade._closed or session.retiring:
                raise errors.InterfaceError('configure callback lost its session')
        finally:
            facade._closed = True
            facade._backend = None
            # On cancellation a native Arrow callback may still be unwinding.
            # The physical slot belongs to this lease until release completes.
            lease._producer = facade._producer
        if facade._owner is not None or session.in_transaction:
            raise errors.InterfaceError('configure callback left an open transaction')

    async def _checkout(self, slot: PoolSlot, *, fresh: bool = False) -> _Lease:
        if self._closed:
            slot.release()
            raise errors.InterfaceError('pool is closed')
        lease = _Lease(self)
        self._leases[lease] = slot
        self._connecting.add(lease)
        try:
            while self._idle and not fresh:
                session, _ = self._idle.popitem()
                lease._backend = session
                if not session.retiring:
                    return lease
                await wait_closed(session, self._signals)
                if self._closed:
                    raise errors.InterfaceError('pool closed during acquisition')
                lease._backend = None
            assert self._factory is not None
            with self._phase_time('create'):
                lease._backend = self._factory()
                await lease._backend.ready()
                if self._configure is not None:
                    await self._run_configure(lease, lease._backend)
            if self._closed:
                raise errors.InterfaceError('pool closed during acquisition')
            self._watch(lease._backend)
        except BaseException as primary:
            lease._retire()
            if isinstance(primary, (asyncio.CancelledError, errors.TimeoutError)):
                lease._start_release()
            else:
                await lease._close_after(primary)
            raise
        finally:
            if lease._backend is not None:
                report_observations(lease._backend, self._signals)
            self._connecting.discard(lease)
        return lease

    def _lease_idle(self, slot: PoolSlot) -> _Lease | None:
        """Lease the most recently returned idle session at once, unless it is retiring."""
        session = next(reversed(self._idle))
        if session.retiring:
            return None
        del self._idle[session]
        lease = _Lease(self)
        lease._backend = session
        self._leases[lease] = slot
        report_observations(session, self._signals)
        return lease

    async def _acquire(self, budget: float | None) -> _Lease:
        """Reserve a slot and a ready session within `budget` seconds."""
        self._config._check_loop()
        if not self._open or self._closed:
            raise errors.InterfaceError('pool is not open')
        # A free slot is only available when nobody queues for one, and an idle session
        # that is not retiring needs no I/O: nothing can wait, so no deadline is armed.
        if self._idle and (slot := self._gate.try_acquire()) is not None:
            if (lease := self._lease_idle(slot)) is not None:
                with self._phase_time('wait'):
                    pass
                return lease
            slot.release()
        # One timer covers both stages; only a caller still waiting for a slot
        # should receive pool-exhaustion remediation.
        connecting = False
        try:
            async with deadline(budget, waiting='pool checkout', unavailable=True):
                with self._phase_time('wait'):
                    slot = await self._gate.acquire()
                connecting = True
                return await self._checkout(slot)
        except errors.TimeoutError as exc:
            exc._phase = 'connect' if connecting else 'pool_wait'
            if connecting:
                exc.args = (
                    f'while opening a physical connection for pool checkout: {exc}',
                )
            else:
                exc.args = (
                    'pool checkout deadline expired; if you already hold a lease, use the '
                    'checked-out connection or transaction instead of calling the pool again',
                )
            raise

    @asynccontextmanager
    async def connection(
        self, *, timeout: float | InheritType | None = INHERIT
    ) -> AsyncGenerator[Connection, None]:
        """Check out one session until the block exits. The checkout timeout does not limit the block."""
        lease = await self._acquire(
            self._config._operation_timeout
            if isinstance(timeout, InheritType)
            else duration(timeout, 'timeout')
        )
        try:
            yield lease
        except BaseException as primary:
            await lease._close_after(primary)
            raise
        else:
            lease._check_loop()
            await lease._observe_release(lease._start_release(defer_idle_reset=True))

    def _release(
        self, lease: _Lease, *, defer_idle_reset: bool
    ) -> tuple[asyncio.Task[None] | None, bool]:
        """Return the physical cleanup task and whether this release needs to observe it."""
        slot = self._leases.pop(lease)
        self._connecting.discard(lease)
        reusable = not (
            self._closed
            or lease._closed
            or lease._phase is not None
            or lease._owner
            or lease._producer
        )
        if not reusable:
            lease._record_idle_loss()
        lease._closed = True
        session = lease._backend
        # The session worker accepted the reset of a clean one-operation lease; it resets the
        # session before serving the next borrower, who simply queues behind it.
        queued = session is not None and session.take_reset_queued()
        if not reusable and session is not None:
            session.retire()
        elif (
            session is not None
            and not session.retiring
            and (
                queued
                or (lease._pool_mode == 'transaction' and not session.in_transaction)
            )
        ):
            # An idle transaction proxy has released the backend. Its reset would
            # only wake the worker to rediscover that there is no session to scrub.
            report_observations(session, self._signals)
            self._publish(lease)
            slot.release()
            self._maintain()
            return None, False

        background = (
            defer_idle_reset
            and reusable
            and session is not None
            and not session.retiring
            and not session.in_transaction
        )

        async def cleanup() -> None:
            try:
                if session is None:
                    return
                if reusable and not session.retiring:
                    unfinished = session.in_transaction
                    try:
                        with self._phase_time('reset'):
                            await session.reset()
                    except errors.Error as failure:
                        if background and not unfinished:
                            # The lease already returned successfully. The pool owns this
                            # failure and retires the session before returning its slot.
                            with suppress(Exception):
                                _LOG.warning(
                                    'Retiring connection after pool reset failed (%s)',
                                    type(failure).__name__,
                                )
                            return
                        failure._connection_invalidated = True
                        if unfinished:
                            failure._transaction_outcome = 'rolled_back'
                        raise
                    if (
                        self._configure is not None
                        and not self._closed
                        and not session.retiring
                    ):
                        try:
                            async with deadline(self._config._cleanup_timeout):
                                await self._run_configure(lease, session)
                        except Exception as failure:
                            if background and not unfinished:
                                with suppress(Exception):
                                    _LOG.warning(
                                        'Retiring connection after pool configure failed (%s)',
                                        type(failure).__name__,
                                    )
                                return
                            if isinstance(failure, errors.Error):
                                failure._connection_invalidated = True
                            raise
                    report_observations(session, self._signals)
                    if not self._closed and not session.retiring:
                        self._publish(lease)
                    if unfinished:
                        error = errors.InterfaceError(
                            'session returned to the pool with an unfinished raw transaction; rolled back'
                        )
                        error._transaction_outcome = 'rolled_back'
                        error._dispatch_state = 'possibly_sent'
                        error._connection_invalidated = False
                        raise error
                    return
            finally:
                try:
                    self._cleanups[lease] = False
                    producer = lease._producer
                    released = None if producer is None else producer.stop()
                    try:
                        if lease._backend is not None:
                            session_to_close = lease._detach()
                            with self._phase_time('close'):
                                session_to_close.retire()
                                await wait_closed(session_to_close, self._signals)
                    finally:
                        if released is not None:
                            try:
                                await asyncio.shield(released)
                            finally:
                                if released.done():
                                    lease._producer = None
                finally:
                    self._cleanups.pop(lease, None)
                    slot.release()
                    self._maintain()

        self._cleanups[lease] = (
            reusable and session is not None and not session.retiring
        )
        return start_resource_task(
            cleanup(), name='gres pool connection cleanup'
        ), not background

    async def aclose(self) -> None:
        """Close the pool and its sessions; closing is terminal.

        New checkouts fail at once. Connections still checked out stop working, idle
        sessions close, and Gres waits up to `cleanup_timeout` for their cleanup.
        """
        self._config._check_loop()
        self._closed = True
        self._gate.close()
        self._config._closed = True
        await observe_cleanup(
            self._drain(), self._config._cleanup_timeout, 'pool', self._signals
        )

    def _drain(self) -> asyncio.Task[None]:
        """Observe disposal of the current inventory; the caller owns admission and retry policy."""
        if self._drain_task is None:
            for lease in tuple(self._leases):
                lease._start_release()
            if self._alarm is not None:
                self._alarm.cancel()
            sessions, self._idle = self._idle, {}
            self._closing_idle = len(sessions)
            for session in sessions:
                session.retire()
            pending = tuple(
                task
                for lease in self._cleanups
                if (task := lease._start_release()) is not None
            )

            async def retire_idle(session: SessionHandle) -> None:
                try:
                    await wait_closed(session, self._signals)
                finally:
                    self._closing_idle -= 1

            refill = self._refill

            async def finish() -> None:
                # The maintenance task may still own an admission permit or be unwinding
                # from interrupted authentication. Its opening failure is not a shutdown failure.
                if refill is not None:
                    await asyncio.gather(refill, return_exceptions=True)
                results = await asyncio.gather(
                    start_resource_task(
                        self._config._configuration_drained(),
                        name='gres pool configuration drain',
                    ),
                    *(
                        start_resource_task(retire_idle(s), name='gres pool idle close')
                        for s in sessions
                    ),
                    *pending,
                    *tuple(self._watchers),
                    return_exceptions=True,
                )
                for result in results:
                    if isinstance(result, BaseException):
                        raise result

            self._drain_task = start_resource_task(finish(), name='gres pool close')
        return self._drain_task

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await close_context(self.aclose, 'pool', exc)


class _ConfigureConnection(Connection):
    """Short-lived non-closing connection facade passed to `Pool(..., configure=...)`."""

    def __init__(self, pool: Pool, session: SessionHandle) -> None:
        cfg = pool._config
        self._backend = session
        self._pool_mode = cfg._pool_mode
        self._auto_prepare = cfg._auto_prepare
        self._decoding = cfg._decoding
        self._max_value_bytes = cfg._max_value_bytes
        self._operation_timeout = cfg._operation_timeout
        self._cleanup_timeout = cfg._cleanup_timeout
        self._pid = cfg._pid
        self._signals = cfg._signals
        self._adapters = cfg._adapters
        self._loop = cfg._loop

    async def open(self) -> None:
        raise errors.InterfaceError('cannot open connection inside configure hook')

    async def aclose(self) -> None:
        raise errors.InterfaceError('cannot close connection inside configure hook')


class _Lease(Connection):
    """A new Python capability per checkout. A returned capability never reattaches to another session."""

    def __init__(self, pool: Pool) -> None:
        cfg = pool._config
        # The physical session was opened by the pool. A fresh lease needs its
        # execution policy and owner identity, never credentials or a startup factory.
        self._pool_mode = cfg._pool_mode
        self._auto_prepare = cfg._auto_prepare
        self._decoding = cfg._decoding
        self._max_value_bytes = cfg._max_value_bytes
        self._operation_timeout = cfg._operation_timeout
        self._cleanup_timeout = cfg._cleanup_timeout
        self._pid = cfg._pid
        self._signals = cfg._signals
        self._adapters = cfg._adapters
        self._loop = cfg._loop
        self._pool: Pool | None = pool
        self._release_task: asyncio.Task[None] | None = None
        self._released = False

    async def open(self) -> None:
        self._check_loop()
        if self._closed or self._backend is None:
            raise errors.InterfaceError('pool connection is no longer checked out')

    def _detach(self) -> SessionHandle:
        session, self._backend = self._backend, None
        self._closed = True
        assert session is not None
        return session

    def _start_release(
        self, *, defer_idle_reset: bool = False
    ) -> asyncio.Task[None] | None:
        """Begin returning the session once, retaining cleanup for drain and explicit close."""
        if not self._released:
            assert self._pool is not None
            self._released = True
            task, observe = self._pool._release(self, defer_idle_reset=defer_idle_reset)
            self._release_task = task
            self._pool = None
            return task if observe else None
        return self._release_task

    async def _close_after(self, primary: BaseException) -> None:
        """Preserve the operation's failure while supervised release retains the physical slot."""
        await close_context(self.aclose, 'pool connection', primary)

    async def aclose(self) -> None:
        self._check_loop()
        await self._observe_release(self._start_release())

    async def _observe_release(self, cleanup: asyncio.Task[None] | None) -> None:
        if cleanup is not None:
            await observe_cleanup(
                cleanup, self._cleanup_timeout, 'pool_connection', self._signals
            )
