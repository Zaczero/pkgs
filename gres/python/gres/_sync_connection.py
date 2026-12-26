"""Dedicated synchronous PostgreSQL session backed by Gres's native protocol worker."""

import inspect
import math
import os
import time
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self

from gres import errors
from gres._adapters import BindingsByType, TypeBinding
from gres._authentication import KeyPasswordProvider, OAuthProvider, PasswordProvider
from gres._config import ConnectionConfig, expand_config
from gres._connection import report_observations, resolve_session_parts
from gres._deadline import InheritType, duration, earlier, sync_expires_after
from gres._decoding import Decoding
from gres._lib import SessionHandle, SessionTemplate, SyncConnFlags
from gres._resource import close_sync_context
from gres._sync_executor import _SyncSessionExecutor
from gres._sync_listener import _SyncListenSource
from gres._sync_transaction import SyncOperationTransaction, _SyncScope
from gres._types import (
    ChannelBinding,
    GSSLib,
    LoadBalanceHosts,
    PoolMode,
    ProtocolVersion,
    SessionMode,
    SSLCertMode,
    SSLMode,
    SSLNegotiation,
    TargetSessionAttrs,
    TLSVersion,
)

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider


def _reject_async_provider(name: str, provider: object) -> None:
    if provider is None or isinstance(provider, (str, bytes)):
        return
    if inspect.iscoroutinefunction(provider) or (
        callable(provider) and inspect.iscoroutinefunction(type(provider).__call__)
    ):
        raise TypeError(
            f'synchronous connections require a synchronous {name} provider, '
            'not an async coroutine function'
        )


class SyncConnection(_SyncSessionExecutor, _SyncListenSource):
    """A dedicated synchronous PostgreSQL session. Construction does not open a socket.

    Options use libpq names and match `Connection` (omitting async-only `sequential`),
    accepting only synchronous credential providers (`PasswordProvider[str]`,
    `KeyPasswordProvider[str | bytes]`, `OAuthProvider[str | None]`).
    """

    _backend: SessionHandle | None = None
    _opening = False
    _retiring_startup: SessionHandle | None = None
    _owner: _SyncScope | None = None
    _phase: Literal['discovery', 'wire', 'conversion', 'cleanup', 'settled'] | None = (
        None
    )
    _closed = False

    @expand_config(synchronous=True)
    def __init__(
        self,
        dsn: str | ConnectionConfig | None = None,
        *,
        service: str | None = None,
        servicefile: str | Path | None = None,
        host: str | Sequence[str] | None = None,
        hostaddr: str | Sequence[str] | None = None,
        port: int | str | Sequence[int] | None = None,
        target_session_attrs: TargetSessionAttrs | None = None,
        load_balance_hosts: LoadBalanceHosts | None = None,
        connect_timeout: float | None = None,
        keepalives: bool | None = None,
        keepalives_idle: int | None = None,
        keepalives_interval: int | None = None,
        keepalives_count: int | None = None,
        tcp_user_timeout: int | None = None,
        user: str | None = None,
        dbname: str | None = None,
        password: str | PasswordProvider[str] | None = None,
        oauth_token: str | OAuthProvider[str | None] | None = None,
        krbsrvname: str | None = None,
        gsslib: GSSLib | None = None,
        passfile: str | Path | None = None,
        sslmode: SSLMode | None = None,
        sslrootcert: str | Path | None = None,
        sslcert: str | Path | None = None,
        sslkey: str | Path | None = None,
        sslpassword: str | bytes | KeyPasswordProvider[str | bytes] | None = None,
        sslcertmode: SSLCertMode | None = None,
        sslnegotiation: SSLNegotiation | None = None,
        sslsni: bool | None = None,
        ssl_min_protocol_version: TLSVersion | None = None,
        ssl_max_protocol_version: TLSVersion | Literal[''] | None = None,
        sslcrl: str | Path | None = None,
        channel_binding: ChannelBinding | None = None,
        require_auth: str | None = None,
        min_protocol_version: ProtocolVersion | None = None,
        max_protocol_version: ProtocolVersion | None = None,
        application_name: str | None = None,
        options: str | None = None,
        client_encoding: str | None = None,
        server_settings: Mapping[str, str] | None = None,
        pool_mode: PoolMode = 'session',
        auto_prepare: bool | None = None,
        decoding: Decoding | None = None,
        adapters: Sequence[TypeBinding] = (),
        open_timeout: float | None = None,
        operation_timeout: float | None = None,
        max_value_bytes: int | None = None,
        cleanup_timeout: float = 5.0,
        tracer_provider: 'TracerProvider | None' = None,
        meter_provider: 'MeterProvider | None' = None,
        trace_query_text: bool = True,
    ) -> None:
        _reject_async_provider('password', password)
        _reject_async_provider('sslpassword', sslpassword)
        _reject_async_provider('oauth_token', oauth_token)
        if not math.isfinite(cleanup_timeout) or cleanup_timeout < 0:
            raise errors.ConfigurationError(
                'cleanup_timeout must be finite and nonnegative'
            )
        if tracer_provider is not None or meter_provider is not None:
            from gres._telemetry import Telemetry

            self._signals = Telemetry(tracer_provider, meter_provider, trace_query_text)
        assert not isinstance(
            dsn, ConnectionConfig
        )  # Expanded before applying defaults.
        self._dsn = dsn
        self._service = service
        self._servicefile = servicefile
        self._hostaddr = hostaddr
        self._attrs = target_session_attrs
        self._balance = load_balance_hosts
        self._connect_timeout = connect_timeout
        self._host = host
        self._port = port
        self._keepalives = keepalives
        self._keepalives_idle = keepalives_idle
        self._keepalives_interval = keepalives_interval
        self._keepalives_count = keepalives_count
        self._tcp_user_timeout = tcp_user_timeout
        self._user = user
        self._database = dbname
        self._oauth_token = oauth_token
        self._krbsrvname = krbsrvname
        self._gsslib = gsslib
        self._password = password
        self._passfile = passfile
        self._sslmode = sslmode
        self._sslrootcert = sslrootcert
        self._sslcert = sslcert
        self._sslkey = sslkey
        self._sslpassword = sslpassword
        self._sslcertmode = sslcertmode
        self._sslnegotiation = sslnegotiation
        self._sslsni = sslsni
        self._ssl_min_protocol_version = ssl_min_protocol_version
        self._ssl_max_protocol_version = ssl_max_protocol_version
        self._sslcrl = sslcrl
        self._channel_binding = channel_binding
        self._require_auth = require_auth
        self._protocol = (min_protocol_version, max_protocol_version)
        if pool_mode not in ('session', 'transaction'):
            raise errors.ConfigurationError(
                "pool_mode must be 'session' or 'transaction'"
            )
        self._pool_mode: PoolMode = pool_mode
        self._auto_prepare = auto_prepare
        self._app = application_name
        self._options = options
        self._encoding = client_encoding
        self._settings = server_settings
        self._adapters = BindingsByType(adapters)
        self._decoding = Decoding() if decoding is None else decoding
        self._open_timeout = duration(open_timeout, 'open_timeout')
        if max_value_bytes is not None and (
            type(max_value_bytes) is not int or max_value_bytes < 0
        ):
            raise errors.ConfigurationError(
                'max_value_bytes must be a nonnegative integer or None'
            )
        # No wire field can exceed a signed 32-bit length, even if the application allows more.
        self._max_value_bytes = (
            None if max_value_bytes is None else min(max_value_bytes, 2**31 - 1)
        )
        self._operation_timeout = duration(operation_timeout, 'operation_timeout')
        self._cleanup_timeout = cleanup_timeout
        self._pid = os.getpid()
        self._flags = SyncConnFlags()

    def _check_process(self) -> None:
        if self._pid != os.getpid():
            raise errors.InterfaceError('connection belongs to another process')

    def _session_mode(self) -> SessionMode:
        if self._pool_mode == 'transaction':
            return 'tracked' if self._auto_prepare else 'transaction'
        return 'session'

    def _set_owner(self, owner: _SyncScope | None) -> None:
        self._owner = owner
        self._flags.set_has_owner(owner is not None)

    def _build_template(self) -> SessionTemplate:
        if self._signals is not None:
            self._signals.open()
        parts = resolve_session_parts(self, None)
        return SessionTemplate(*parts)

    def __repr__(self) -> str:
        if self._closed:
            state = 'closed'
        elif self._backend is not None:
            state = 'in transaction' if self._owner is not None else 'open'
        else:
            state = 'opening' if self._opening else 'unopened'
        return f'<gres.SyncConnection {state}>'

    @property
    def is_open(self) -> bool:
        """Whether this connection currently holds an open, unclosed session."""
        return not self._closed and self._backend is not None

    @property
    def closed(self) -> bool:
        """Whether this connection has been closed or invalidated."""
        return self._closed

    @property
    def in_transaction(self) -> bool:
        """Whether the server session is currently inside a transaction block."""
        return (
            self._backend is not None
            and not self._closed
            and self._backend.in_transaction
        )

    @property
    def backend_pid(self) -> int | None:
        """Process ID of the connected PostgreSQL backend, or `None` when not open."""
        return (
            None if self._closed or self._backend is None else self._backend.backend_pid
        )

    @property
    def server_version(self) -> tuple[int, ...] | None:
        """Parsed server version tuple (e.g. `(18, 7)`), or `None` when not open."""
        return (
            None
            if self._closed or self._backend is None
            else self._backend.server_version
        )

    def parameter_status(self, name: str) -> str | None:
        """Return the latest server-reported `ParameterStatus` value for `name`, or `None`."""
        return (
            None
            if self._closed or self._backend is None
            else self._backend.parameter_status(name)
        )

    def open(self) -> None:
        """Open the session synchronously, or return if it is already open."""
        self._check_process()
        if self._closed or self._opening:
            raise errors.InterfaceError('connection is closed or already opening')
        if self._backend is not None:
            return
        self._opening = True
        try:
            expires = sync_expires_after(self._open_timeout)
            if self._retiring_startup is not None:
                rem = None if expires is None else max(0.0, expires - time.monotonic())
                if rem is not None and rem <= 0.0:
                    raise errors.TimeoutError('opening deadline expired', sent=False)
                done = self._retiring_startup.closed_sync(timeout=rem)
                report_observations(self._retiring_startup, self._signals)
                if not done:
                    raise errors.TimeoutError('opening deadline expired', sent=False)
                self._retiring_startup = None
                if self._closed:
                    raise errors.InterfaceError('closed during startup')
            if self._signals is not None:
                self._signals.open()
            parts = resolve_session_parts(self, None)
            if self._closed:
                raise errors.InterfaceError('closed during configuration')
            rem = None if expires is None else max(0.0, expires - time.monotonic())
            if rem is not None and rem <= 0.0:
                raise errors.TimeoutError(
                    'deadline expired before dispatch', sent=False
                )
            backend = SessionHandle.start(*parts, sync_callbacks=True)
            self._backend = backend
            try:
                backend.ready_sync(timeout=rem)
                if self._closed:
                    raise errors.InterfaceError('closed during startup')
            except BaseException:
                backend.retire()
                self._backend = None
                self._retiring_startup = backend
                raise
            finally:
                report_observations(backend, self._signals)
        except errors.TimeoutError as exc:
            exc._database_unavailable = True
            raise
        finally:
            self._opening = False

    @property
    def _connection(self) -> Self:
        return self

    @property
    def _active_scope(self) -> _SyncScope | None:
        return self._owner

    def _cleanup_budget(self) -> float:
        if isinstance(self._owner, SyncOperationTransaction):
            return self._owner._cleanup_budget()
        return self._cleanup_timeout

    @contextmanager
    def _cleanup(self, backend: SessionHandle) -> Generator[float, None, None]:
        """Transfer an admitted exchange from the work deadline to bounded cleanup."""
        scope = self._owner
        if scope is not None:
            scope._cancel_idle_timer()
        self._phase = 'cleanup'
        try:
            yield self._cleanup_budget()
        finally:
            if scope is not None and self._owner is scope:
                scope._resume_idle_timer(self, backend)
            self._phase = 'wire'

    def _enter_op(
        self,
        actor: _SyncSessionExecutor,
        timeout: float | InheritType | None,
        *,
        control: bool = False,
        expires: float | None = None,
        cleanup: bool = False,
    ) -> tuple[_SyncSessionExecutor, SessionHandle, float | None]:
        self._check_process()
        backend = self._backend
        if self._closed:
            raise errors.InterfaceError('connection is closed')
        if self._opening or backend is None:
            raise errors.InterfaceError('connection is not open')
        if not backend.try_enter_operation():
            raise errors.InterfaceError(
                'another operation is in progress on this connection'
            )
        try:
            # Pair with pool release. Recheck the originating capability, not just
            # the innermost scope: rollback can revoke it during admission.
            if (
                self._closed
                or self._backend is not backend
                or actor._connection is not self
            ):
                failure = errors.InterfaceError(
                    'connection scope changed during admission'
                )
                failure._mark_dispatch('not_sent')
                raise failure
            scope = self._owner
            if control and actor is not (scope or self):
                raise errors.InterfaceError(
                    'an inner transaction is still open on this session'
                )
            if scope is not None:
                scope._check_expiry(self)
                if scope._batch_failure is not None and not cleanup:
                    failure = errors.InterfaceError(
                        'incomplete batch: scope requires rollback'
                    )
                    failure._dispatch_state = 'not_sent'
                    failure._connection_invalidated = self._closed
                    failure._transaction_aborted = True
                    raise failure
            if cleanup:
                op_expires = sync_expires_after(self._cleanup_budget())
            else:
                budget = (
                    self._operation_timeout
                    if isinstance(timeout, InheritType)
                    else duration(timeout, 'timeout')
                )
                if scope is not None:
                    expires = earlier(expires, scope._expires)
                op_expires = earlier(expires, sync_expires_after(budget))
                if op_expires is not None and op_expires <= time.monotonic():
                    expired = errors.TimeoutError(
                        'deadline expired before dispatch', sent=False
                    )
                    if scope is not None and not control:
                        expired._transaction_aborted = scope._requires_rollback()
                    raise expired
            backend.begin_operation()
            self._phase = 'cleanup' if cleanup else 'wire'
        except BaseException:
            backend.exit_operation()
            raise
        return scope or self, backend, op_expires

    def _exit_op(
        self,
        actor: _SyncSessionExecutor,
        backend: SessionHandle,
        exc: BaseException | None,
        *,
        control: bool = False,
        batch: bool = False,
    ) -> None:
        scope = actor if isinstance(actor, _SyncScope) else None
        try:
            if (
                exc is not None
                and self._phase not in ('conversion', 'settled')
                and (backend.take_interrupted() or isinstance(exc, KeyboardInterrupt))
            ):
                if control:
                    self._retire()
                else:
                    try:
                        with self._cleanup(backend) as budget:
                            settled = backend.settle_sync(timeout=budget)
                    except KeyboardInterrupt:
                        self._retire()
                        raise
                    if not settled:
                        self._retire()
                if isinstance(exc, errors.TimeoutError):
                    exc._dispatch_state = (
                        'possibly_sent' if backend.possibly_sent else 'not_sent'
                    )
                    exc._connection_invalidated = backend.retiring
            if (
                not control
                and scope is not None
                and self._phase != 'conversion'
                and self._owner is scope
                and (ended := backend.transaction_end) is not None
            ):
                scope._unexpected(ended, primary=exc)
            # The first execution can be sent while a timed-out description
            # settles. Decide rollback here, before releasing the session.
            if (
                batch
                and exc is not None
                and scope is not None
                and not self._closed
                and backend.possibly_sent
            ):
                scope._batch_failure = exc
            if isinstance(exc, errors.Error):
                if self._phase == 'conversion' and exc.dispatch_state is None:
                    exc._dispatch_state = 'possibly_sent'
                    exc._connection_invalidated = backend.retiring
                if exc.connection_invalidated:
                    self._closed = True
                    self._flags.set_closed(True)
                    if scope is not None and scope._result is None:
                        if exc.sqlstate == '25P03':
                            scope._record_loss('rolled_back')
                        if not control:
                            exc._transaction_outcome = scope._lost_outcome or 'unknown'
                        # A settled COPY failure preceded the cleanup that
                        # crossed the deadline. Keep the producer's error.
                        if self._phase != 'settled':
                            scope._check_expiry(self, sent=backend.possibly_sent)
                elif not control and scope is not None:
                    exc._transaction_aborted = scope._requires_rollback()
        finally:
            try:
                if control and self._owner is not None:
                    self._owner._resume_idle_timer(self, backend)
                if backend.has_observations:
                    report_observations(backend, self._signals)
            finally:
                self._phase = None
                backend.exit_operation()
                if self._closed:
                    backend.retire()

    @contextmanager
    def _use(
        self,
        actor: _SyncSessionExecutor,
        timeout: float | InheritType | None,
        *,
        control: bool = False,
        expires: float | None = None,
        cleanup: bool = False,
        batch: bool = False,
    ) -> Generator[
        tuple[_SyncSessionExecutor, SessionHandle, float | None], None, None
    ]:
        resolved, backend, op_expires = self._enter_op(
            actor, timeout, control=control, expires=expires, cleanup=cleanup
        )
        exc: BaseException | None = None
        try:
            yield resolved, backend, op_expires
        except BaseException as err:
            exc = err
            raise
        finally:
            self._exit_op(resolved, backend, exc, control=control, batch=batch)

    def _begin_conversion(
        self,
        actor: _SyncSessionExecutor,
        backend: SessionHandle,
        expires: float | None,
    ) -> float | None:
        """ReadyForQuery ended wire work. Keep the exclusive lease and deadline for user factories."""
        if self._owner is not None and (ended := backend.transaction_end) is not None:
            self._owner._unexpected(ended)
        self._phase = 'conversion'
        return expires

    def _record_idle_loss(self) -> None:
        if (
            not self._closed
            and self._phase in (None, 'discovery')
            and self._owner is not None
        ):
            self._owner._record_loss('rolled_back')

    def _retire(self) -> None:
        self._record_idle_loss()
        self._closed = True
        self._flags.set_closed(True)
        if self._backend is not None:
            self._backend.retire()

    def _expire(self) -> None:
        if self._phase == 'cleanup':
            self._closed = True
            self._flags.set_closed(True)
        else:
            self._retire()

    def close(self) -> None:
        """Close the session synchronously and wait for it to end; closing is terminal."""
        self._check_process()
        self._record_idle_loss()
        self._closed = True
        self._flags.set_closed(True)
        backend = self._backend or self._retiring_startup
        if backend is None:
            return
        backend.retire()
        done = backend.closed_sync(timeout=self._cleanup_timeout)
        report_observations(backend, self._signals)
        if not done:
            if self._signals is not None:
                self._signals.cleanup_wait_expired('connection')
            exc = errors.TimeoutError('connection cleanup is still pending', sent=False)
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
        close_sync_context(self.close, 'connection', exc)
