"""Loop-affine connection ownership; the native worker owns the protocol exchange."""

import asyncio
import getpass
import logging
import math
import os
import sys
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from contextvars import Context, copy_context
from functools import partial
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self

from gres import errors
from gres._adapters import BindingsByType, TypeBinding
from gres._authentication import (
    AuthOptions,
    CredentialDispatch,
    KeyPasswordProvider,
    OAuthProvider,
    PasswordProvider,
    SyncCredentialDispatch,
)
from gres._config import ConnectionConfig, ConnectionSettings, expand_config
from gres._conninfo import Conninfo, nonnegative_int, protocol_minor, switch
from gres._deadline import INHERIT, InheritType, deadline, duration, observe_cleanup
from gres._decoding import Decoding
from gres._endpoints import endpoints
from gres._executor import _SessionExecutor
from gres._lib import Parameters, Route, SessionHandle, TcpOptions, Tls
from gres._listener import _ListenSource
from gres._resource import close_context, start_resource_task
from gres._tls import resolve_tls
from gres._transaction import OperationTransaction, Transaction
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

# 3.0 pickles resolve ConnectionSettings in this module.
__all__ = ['Connection', 'ConnectionSettings']

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider

    from gres._copy_arrow import ProducerLease
    from gres._sync_connection import SyncConnection
    from gres._telemetry import Telemetry


_NOTICE_LOG = logging.getLogger('gres.notice')
# Server severities a NoticeResponse can carry, as Python logging levels.
_NOTICE_LEVELS = {
    'WARNING': logging.WARNING,
    'NOTICE': logging.INFO,
    'INFO': logging.INFO,
    'LOG': logging.DEBUG,
    'DEBUG': logging.DEBUG,
}


def report_observations(backend: SessionHandle, signals: 'Telemetry | None') -> None:
    """Report a bounded group on the owning loop, never invoking handlers on the protocol worker."""
    if signals is not None and signals.metered:
        signals.report_counters(backend)
    if group := backend.take_notices():
        notices, unretained = group
        with suppress(Exception):
            for severity, sqlstate, message, detail, hint in notices:
                _NOTICE_LOG.log(
                    _NOTICE_LEVELS.get(severity, logging.INFO),
                    '%s',
                    message,
                    extra={
                        'severity': severity,
                        'sqlstate': sqlstate,
                        'detail': detail,
                        'hint': hint,
                    },
                )
            if unretained:
                _NOTICE_LOG.info(
                    'PostgreSQL sent %d more notice(s) during the operation',
                    unretained,
                    extra={'notice_count': unretained},
                )


async def wait_closed(backend: SessionHandle, signals: 'Telemetry | None') -> None:
    """Wait for the worker before draining diagnostics it may have received during retirement."""
    await backend.closed()
    report_observations(backend, signals)


def resolve_session_parts(
    cfg: 'Connection | SyncConnection',
    loop: asyncio.AbstractEventLoop | None,
) -> tuple[
    Route,
    Tls | None,
    Parameters,
    float,
    AuthOptions,
    SessionMode,
    tuple[object | None, object | None, object | None] | None,
    int | None,
    bool,
    bool | None,
]:
    """Freeze file, environment and endpoint selection once for either async or sync connections."""
    config = Conninfo(cfg._dsn, cfg._service, cfg._servicefile)
    get = config.get
    targets = endpoints(
        get('host', cfg._host),
        get('hostaddr', cfg._hostaddr),
        get('port', cfg._port),
    )
    attrs = get('target_session_attrs', cfg._attrs)
    if attrs is None:
        attrs = 'any'
    if attrs not in {
        'any',
        'read-write',
        'read-only',
        'primary',
        'standby',
        'prefer-standby',
    }:
        raise errors.ConfigurationError('unknown target_session_attrs')
    balance = get('load_balance_hosts', cfg._balance)
    if balance is None:
        balance = 'disable'
    if balance not in {'disable', 'random'}:
        raise errors.ConfigurationError('load_balance_hosts must be disable or random')
    try:
        seconds = get('connect_timeout', cfg._connect_timeout)
        budget = duration(
            None if seconds is None else float(seconds), 'connect_timeout'
        )
    except ValueError:
        raise errors.ConfigurationError('invalid connect_timeout') from None
    binding = get('channel_binding', cfg._channel_binding)
    if binding is None:
        binding = 'prefer'
    if binding not in {'require', 'prefer', 'disable'}:
        raise errors.ConfigurationError(
            'channel_binding must be require, prefer, or disable'
        )
    library = get('gsslib', cfg._gsslib)
    native_library = 'sspi' if os.name == 'nt' else 'gssapi'
    if library is not None and library != native_library:
        raise errors.ConfigurationError(
            f'gsslib must be {native_library} on this platform'
        )
    service = get('krbsrvname', cfg._krbsrvname)
    if service is None:
        service = 'postgres'
    if not service or '\0' in service:
        raise errors.ConfigurationError(
            'krbsrvname must be a nonempty service name without NUL'
        )
    key_password = get('sslpassword', cfg._sslpassword)
    tls = resolve_tls(
        files=config.files,
        mode=get('sslmode', cfg._sslmode),
        roots=get('sslrootcert', cfg._sslrootcert),
        cert=get('sslcert', cfg._sslcert),
        key=get('sslkey', cfg._sslkey),
        password=key_password,
        certmode=get('sslcertmode', cfg._sslcertmode),
        negotiation=get('sslnegotiation', cfg._sslnegotiation),
        sni=get('sslsni', cfg._sslsni),
        minimum=get('ssl_min_protocol_version', cfg._ssl_min_protocol_version),
        maximum=get('ssl_max_protocol_version', cfg._ssl_max_protocol_version),
        crl=get('sslcrl', cfg._sslcrl),
        tcp=any(
            address
            or os.name == 'nt'
            or not (
                os.path.isabs(host)
                or (sys.platform.startswith('linux') and host.startswith('@'))
            )
            for host, address, _ in targets
        ),
    )
    password = get('password', cfg._password)
    user = get('user', cfg._user)
    if not user:
        try:
            user = getpass.getuser()
        except (OSError, KeyError) as exc:
            raise errors.ConfigurationError(
                'set user or PGUSER when no operating-system account name is available'
            ) from exc
    db = get('dbname', cfg._database) or user
    if cfg._signals is not None:
        cfg._signals.describe(db, targets)
    app = get('application_name', cfg._app)
    if app is None:
        app = get('fallback_application_name', None)
    options = get('options', cfg._options)
    encoding = get('client_encoding', cfg._encoding)
    lowest, highest = cfg._protocol
    protocol = (
        protocol_minor(get('min_protocol_version', lowest), 'min_protocol_version', 0),
        protocol_minor(get('max_protocol_version', highest), 'max_protocol_version', 2),
    )
    if protocol[0] > protocol[1]:
        raise errors.ConfigurationError(
            'min_protocol_version is newer than max_protocol_version'
        )
    parameters = Parameters(
        user,
        db,
        'gres' if app is None else app,
        options or '',
        'UTF8' if encoding is None else encoding,
        dict(cfg._settings or {}),
        protocol,
    )
    passfile = None
    if password is None:
        selected = get('passfile', cfg._passfile)
        if selected is not None:
            passfile = Path(selected).absolute()
        else:
            passfile = config.files.password()
    callbacks: tuple[object | None, object | None, object | None] | None = None
    if callable(password) or callable(key_password) or callable(cfg._oauth_token):
        if loop is not None:
            dispatch: CredentialDispatch | SyncCredentialDispatch = CredentialDispatch(
                password if callable(password) else None,
                key_password if callable(key_password) else None,
                cfg._oauth_token if callable(cfg._oauth_token) else None,
                db,
                user,
                loop,
            )
        else:
            dispatch = SyncCredentialDispatch(
                password if callable(password) else None,  # pyright: ignore[reportArgumentType] - SyncConnection only accepts sync providers.
                key_password if callable(key_password) else None,  # pyright: ignore[reportArgumentType] - SyncConnection only accepts sync providers.
                cfg._oauth_token if callable(cfg._oauth_token) else None,  # pyright: ignore[reportArgumentType] - SyncConnection only accepts sync providers.
                db,
                user,
            )
        callbacks = (
            dispatch.password if callable(password) else None,
            dispatch.key_password if callable(key_password) else None,
            dispatch.oauth if callable(cfg._oauth_token) else None,
        )
    tcp = TcpOptions(
        switch(get('keepalives', cfg._keepalives), 'keepalives'),
        nonnegative_int(
            get('keepalives_idle', cfg._keepalives_idle), 'keepalives_idle'
        ),
        nonnegative_int(
            get('keepalives_interval', cfg._keepalives_interval),
            'keepalives_interval',
        ),
        nonnegative_int(
            get('keepalives_count', cfg._keepalives_count), 'keepalives_count'
        ),
        nonnegative_int(
            get('tcp_user_timeout', cfg._tcp_user_timeout), 'tcp_user_timeout'
        ),
    )
    return (
        Route(targets, attrs, balance == 'random', budget or None, tcp),
        tls,
        parameters,
        cfg._cleanup_timeout,
        AuthOptions(
            password if isinstance(password, str) else passfile,
            cfg._oauth_token if isinstance(cfg._oauth_token, str) else None,
            binding,
            service,
            get('require_auth', cfg._require_auth) or '',
        ),
        cfg._session_mode(),
        callbacks,
        cfg._max_value_bytes,
        cfg._signals is not None and cfg._signals.metered,
        cfg._auto_prepare,
    )


class Connection(_SessionExecutor, _ListenSource):
    """A dedicated PostgreSQL session. Construction does not open a socket.

    Options use libpq names. For each one, an explicit argument overrides the
    connection string, which overrides the selected service section, then the
    PostgreSQL environment variable where one exists, then the default.
    Credential providers run on the opening event loop. They can be async or
    synchronous; use an async function if obtaining the credential can block.

    Args:
        dsn: A `ConnectionConfig`, PostgreSQL URI or keyword connection string. Unsupported
            parameters are errors.
        service: Service section to read (`PGSERVICE`).
        servicefile: Service definitions file (`PGSERVICEFILE`); otherwise the
            per-user and system service files.
        host: Host name, or a Unix socket directory. A comma-separated string
            or a sequence lists hosts tried in order (`PGHOST`). Without one,
            the local Unix socket directories are tried.
        hostaddr: Numeric address to connect to, one per host. `host` remains
            the TLS certificate identity (`PGHOSTADDR`).
        port: One port for every host, or one per host (`PGPORT`). Defaults to
            5432.
        target_session_attrs: Session role required of an accepted host
            (`PGTARGETSESSIONATTRS`). `prefer-standby` falls back to any host.
        load_balance_hosts: `random` shuffles hosts and resolved addresses for
            each new physical connection (`PGLOADBALANCEHOSTS`).
        connect_timeout: Seconds allowed for each host attempt
            (`PGCONNECT_TIMEOUT`).
        keepalives: Enable TCP keepalives. Enabled by default.
        keepalives_idle: Idle seconds before the first keepalive probe.
        keepalives_interval: Seconds between keepalive probes.
        keepalives_count: Unanswered probes before the connection is dropped.
        tcp_user_timeout: Milliseconds transmitted data may stay
            unacknowledged. Linux only.
        user: Database role (`PGUSER`).
        dbname: Database name (`PGDATABASE`).
        password: Password, or a provider called only when the server
            requests a password mechanism (`PGPASSWORD`).
        oauth_token: Bearer token, or a provider that may first return
            `None` to request the server's discovery metadata.
        krbsrvname: Kerberos service name (`PGKRBSRVNAME`). Defaults to
            `postgres`.
        gsslib: System authentication provider (`PGGSSLIB`). `sspi` is
            available on Windows only.
        passfile: Password file consulted when no password is given
            (`PGPASSFILE`).
        sslmode: Transport policy (`PGSSLMODE`). Defaults to `verify-full`:
            TLS with a verified certificate chain and host name.
        sslrootcert: PEM CA file that verifies the server, or `system`
            (`PGSSLROOTCERT`).
        sslcert: PEM client certificate chain, leaf first (`PGSSLCERT`).
        sslkey: Private key for `sslcert` (`PGSSLKEY`).
        sslpassword: Passphrase for an encrypted PKCS#8 `sslkey`, or a
            provider called only for an encrypted key.
        sslcertmode: Whether to send a client certificate (`PGSSLCERTMODE`).
            `disable` also skips the conventional per-user certificate files.
        sslnegotiation: `direct` starts TLS immediately with PostgreSQL ALPN
            and never falls back to plaintext (`PGSSLNEGOTIATION`).
        sslsni: Send the host name in the TLS ClientHello (`PGSSLSNI`).
            Enabled by default; host name verification does not depend on it.
        ssl_min_protocol_version: Lowest TLS version accepted
            (`PGSSLMINPROTOCOLVERSION`).
        ssl_max_protocol_version: Highest TLS version accepted
            (`PGSSLMAXPROTOCOLVERSION`). Use `''` to clear an inherited maximum.
        sslcrl: PEM certificate revocation list for a file CA (`PGSSLCRL`).
        channel_binding: SCRAM channel binding policy (`PGCHANNELBINDING`).
            `require` refuses any authentication not bound to this TLS
            endpoint.
        require_auth: Allowed server authentication methods (`PGREQUIREAUTH`):
            comma-separated `password`, `md5`, `gss`, `sspi`, `scram-sha-256`,
            `oauth`, or `none`, or all prefixed with `!` to list refused methods
            (such as `!password,!md5`). Any other method fails with
            `ConfigurationError` before credentials are sent.
        min_protocol_version: Lowest accepted PostgreSQL protocol version:
            `3.0`, `3.2`, or `latest` (`PGMINPROTOCOLVERSION`). Defaults to
            `3.0`; `3.2` fails with `ConfigurationError` if the server negotiates
            down to `3.0`.
        max_protocol_version: PostgreSQL protocol version requested at startup:
            `3.0`, `3.2`, or `latest` (`PGMAXPROTOCOLVERSION`). Defaults to
            `latest` (`3.2`, giving 256-bit cancel keys on PostgreSQL 18+ while
            older servers negotiate down to `3.0`). Set `3.0` behind proxies
            that close the connection on a `3.2` startup packet.
        application_name: Name reported in `pg_stat_activity`
            (`PGAPPNAME`). Without one, a connection string's
            `fallback_application_name`, then `gres`.
        options: Server command-line options for the session (`PGOPTIONS`).
        client_encoding: Must resolve to `UTF8` (`PGCLIENTENCODING`).
        server_settings: Session parameters set at startup. They override
            `options` and are restored when a pooled session is reset. An
            `application_name` entry also overrides the resolved connection name.
        pool_mode: `'session'` for a direct connection or a session pooler;
            `'transaction'` behind a transaction pooler such as PgBouncer with
            `pool_mode = transaction`, which may run each transaction on a
            different server connection.
        auto_prepare: Prepare repeated statements and reuse their inferred
            types. `False` infers types afresh. Direct sessions prepare automatically.
            Transaction pooling uses no named statements by default, but repeated
            `execute()` calls outside a transaction can reuse built-in parameter types.
            Set `True` there only if every pooler tracks named statements
            (PgBouncer's `max_prepared_statements`).
        sequential: Let a dedicated event loop drive short lookups and managed
            transactions, including savepoints, to reduce thread handoffs.
            Keep the default `False` if the loop has other work. Gres detects
            the selected socket: only a Unix connection without a transaction
            pooler can use this path. TCP always uses background I/O. General
            commands, bulk work or large transfers move the session to background
            I/O for the rest of its life.
        decoding: Default result representations, overridable per call.
        adapters: Type bindings applied to every operation on this resource.
        open_timeout: Seconds allowed for opening, across all hosts. `None`
            leaves only `connect_timeout`.
        operation_timeout: Default budget in seconds for each operation. A
            call's `timeout` replaces it; `None` means no deadline.
        max_value_bytes: Largest encoded parameter, result field or typed COPY
            field accepted, in bytes. `None` is unlimited.
        cleanup_timeout: Seconds to wait for cancellation and close to finish
            before reporting them as still pending.
        tracer_provider: OpenTelemetry tracer provider for operation spans.
        trace_query_text: Record permitted SQL source text on recording spans. False
            omits SQL text without disabling tracing or changing span summaries.
        meter_provider: OpenTelemetry meter provider for operation and pool
            metrics.
    """

    # These immutable initial values are shared until a handle's first transition.
    _backend: SessionHandle | None = None
    _opening = False
    _retiring_startup: SessionHandle | None = None
    _owner: Transaction | None = None
    _clock: asyncio.Timeout | None = None
    _phase: Literal['discovery', 'wire', 'conversion', 'cleanup', 'settled'] | None = (
        None
    )
    _idle_waiter: asyncio.Event | None = None
    _producer: 'ProducerLease | None' = None
    _closed = False
    _close_task: asyncio.Task[None] | None = None

    @expand_config(synchronous=False)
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
        password: str | PasswordProvider | PasswordProvider[str] | None = None,
        oauth_token: str | OAuthProvider | OAuthProvider[str | None] | None = None,
        krbsrvname: str | None = None,
        gsslib: GSSLib | None = None,
        passfile: str | Path | None = None,
        sslmode: SSLMode | None = None,
        sslrootcert: str | Path | None = None,
        sslcert: str | Path | None = None,
        sslkey: str | Path | None = None,
        sslpassword: str
        | bytes
        | KeyPasswordProvider
        | KeyPasswordProvider[str | bytes]
        | None = None,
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
        sequential: bool = False,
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
        self._resolving: asyncio.Future[Callable[[], SessionHandle]] | None = None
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
        self._sequential = sequential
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
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid = os.getpid()

    def _check_loop(self) -> asyncio.AbstractEventLoop:
        if self._pid != os.getpid():
            raise errors.InterfaceError('connection belongs to another process')
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            raise errors.InterfaceError('connection belongs to another event loop')
        return loop

    def __repr__(self) -> str:
        if self._closed:
            state = 'closed'
        elif self._backend is not None:
            state = 'in transaction' if self._owner is not None else 'open'
        else:
            state = 'opening' if self._opening else 'unopened'
        return f'<gres.Connection {state}>'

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

    async def open(self) -> None:
        """Open the session, or return if it is already open on this loop."""
        self._loop = self._check_loop()
        if self._closed or self._opening:
            raise errors.InterfaceError('connection is closed or already opening')
        if self._backend is not None:
            return
        self._opening = True
        try:
            async with deadline(self._open_timeout, unavailable=True):
                if self._retiring_startup is not None:
                    await wait_closed(self._retiring_startup, self._signals)
                    self._retiring_startup = None
                    if self._closed:
                        raise errors.InterfaceError('closed during startup')
                await self._open()
        finally:
            self._opening = False

    async def _configuration_drained(self) -> None:
        if (pending := self._resolving) is not None:
            await asyncio.wait((pending,))

    async def _session_factory(self) -> Callable[[], SessionHandle]:
        # A retry may not start a second filesystem read while a cancelled attempt drains.
        if self._signals is not None:
            self._signals.open()
        await self._configuration_drained()
        if self._closed:
            raise errors.InterfaceError('closed during configuration')
        # A newly started executor thread may inherit context on free-threaded Python.
        # Propagate request state to this call, not to the lifetime of the worker.
        loop = asyncio.get_running_loop()
        context = copy_context()

        def resolve() -> Callable[[], SessionHandle]:
            return context.run(self._resolve_factory, loop)

        task = Context().run(loop.run_in_executor, None, resolve)
        self._resolving = task

        def finished(t: asyncio.Future[Callable[[], SessionHandle]]) -> None:
            if self._resolving is t:
                self._resolving = None
            if not t.cancelled():
                t.exception()

        task.add_done_callback(finished)
        return await asyncio.shield(task)

    def _resolve_factory(
        self, loop: asyncio.AbstractEventLoop
    ) -> Callable[[], SessionHandle]:
        """Freeze file, environment and endpoint selection once, outside the opening loop."""
        return partial(SessionHandle.start, *resolve_session_parts(self, loop))

    def _session_mode(self) -> SessionMode:
        # The worker never reuses a named statement across backend changes unless
        # the pooler declares that it tracks them.
        if self._pool_mode == 'transaction':
            return 'tracked' if self._auto_prepare else 'transaction'
        return 'sequential' if self._sequential else 'session'

    async def _open(self) -> None:
        start = await self._session_factory()
        if self._closed:
            raise errors.InterfaceError('closed during startup')
        backend = start()
        self._backend = backend
        try:
            await backend.ready()
            if self._closed:
                raise errors.InterfaceError('closed during startup')
        except BaseException:
            backend.retire()
            self._backend = None
            self._retiring_startup = backend
            raise
        finally:
            report_observations(backend, self._signals)

    @property
    def _connection(self) -> Self:
        return self

    @property
    def _active_scope(self) -> Transaction | None:
        return self._owner

    def _check_idle(self) -> None:
        self._check_loop()
        if self._phase is not None:
            raise errors.InterfaceError(
                'another operation is in progress on this connection'
            )

    def _check_available(self, *, cleanup: bool = False) -> SessionHandle:
        """Check exclusive access before touching the wire or pulling input."""
        self._check_idle()
        if (scope := self._owner) is not None:
            if scope._expires is not None:
                scope._check_expiry(self)
            if scope._batch_failure is not None and not cleanup:
                failure = errors.InterfaceError(
                    'incomplete batch: scope requires rollback'
                )
                failure._dispatch_state = 'not_sent'
                failure._connection_invalidated = self._closed
                failure._transaction_aborted = True
                raise failure
        backend = self._backend
        if self._closed:
            raise errors.InterfaceError('connection is closed')
        if self._opening or backend is None:
            raise errors.InterfaceError('connection is not open')
        return backend

    def _end_operation(self) -> None:
        self._phase = None
        if self._idle_waiter is not None:
            self._idle_waiter.set()
            self._idle_waiter = None

    def _use(
        self,
        timeout: float | InheritType | None,
        *,
        control: _SessionExecutor | None = None,
        expires: float | None = None,
        cleanup: bool = False,
    ) -> '_Operation':
        return _Operation(self, timeout, control, expires, cleanup)

    async def _wait_idle(self) -> None:
        """Wait for the admitted operation, not for its whole application task to finish."""
        while self._phase is not None and not self._closed:
            if self._idle_waiter is None:
                self._idle_waiter = asyncio.Event()
            await self._idle_waiter.wait()

    def _begin_conversion(self, backend: SessionHandle) -> float | None:
        """Keep the lease and deadline for factories after ReadyForQuery.

        Even a statement prepared outside this scope runs under the current
        owner. Check before exposing results or resuming a batch producer.
        """
        if self._owner is not None and (ended := backend.transaction_end) is not None:
            self._owner._unexpected(ended)
        self._phase = 'conversion'
        return None if self._clock is None else self._clock.when()

    def _cleanup_budget(self) -> float:
        if isinstance(self._owner, OperationTransaction):
            return self._owner._cleanup_budget()
        return self._cleanup_timeout

    @asynccontextmanager
    async def _cleanup(self) -> AsyncGenerator[None, None]:
        """Transfer an active operation from its work budget to its bounded cleanup budget."""
        clock = self._clock
        # A work timeout may itself have initiated cleanup. An expired asyncio
        # timer cannot be rescheduled and still owns the cancellation on exit.
        if clock is not None and not clock.expired():
            clock.reschedule(None)
        self._phase = 'cleanup'
        try:
            async with asyncio.timeout(self._cleanup_budget()):
                yield
        finally:
            self._phase = 'wire'

    async def _settle(self, backend: SessionHandle) -> bool:
        if self._phase in ('conversion', 'settled'):
            return True
        try:
            async with asyncio.timeout(self._cleanup_budget()):
                return await backend.settle()
        except (TimeoutError, asyncio.CancelledError):
            return False

    @property
    def _wire_idle(self) -> bool:
        """No SQL in flight, even if an operation already reserved this session."""
        return self._phase in (None, 'discovery')

    def _record_idle_loss(self) -> None:
        if not self._closed and self._wire_idle and self._owner is not None:
            # No wire exchange is in flight: the managed scope cannot have committed.
            self._owner._record_loss('rolled_back')

    def _retire(self) -> None:
        self._record_idle_loss()
        self._closed = True
        if self._backend is not None:
            self._backend.retire()

    def _expire(self) -> None:
        if self._phase == 'cleanup':
            self._closed = True
        else:
            self._retire()

    async def aclose(self) -> None:
        """Close the session and wait for it to end; closing is terminal."""
        self._check_loop()
        self._record_idle_loss()
        self._closed = True
        backend = self._backend or self._retiring_startup
        lease = self._producer
        if self._close_task is None:
            if backend is None and lease is None and self._resolving is None:
                return
            release = None if lease is None else lease.stop()
            if backend is not None:
                backend.retire()

            async def finish() -> None:
                await self._configuration_drained()
                if backend is not None:
                    await wait_closed(backend, self._signals)
                if release is not None:
                    await release
                    self._producer = None

            self._close_task = start_resource_task(
                finish(), name='gres connection close'
            )
        action = 'arrow_producer' if lease is not None else 'connection'
        await observe_cleanup(
            self._close_task, self._cleanup_timeout, action, self._signals
        )

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await close_context(self.aclose, 'connection', exc)


class _Operation:
    """One exclusive use on the caller's event loop, not a second transaction.

    Resolve ownership on entry. Only timed operations create a task timer;
    only interrupted statements suspend during cleanup. The worker owns the
    dispatch fence and transaction evidence until completion or retirement.
    """

    __slots__ = (
        'backend',
        'cleanup',
        'control',
        'db',
        'expires',
        'scope',
        'timeout',
        'timer',
    )

    def __init__(
        self,
        db: Connection,
        timeout: float | InheritType | None,
        control: _SessionExecutor | None,
        expires: float | None,
        cleanup: bool,
    ) -> None:
        self.db = db
        self.timeout = timeout
        self.control = control
        self.expires = expires
        self.cleanup = cleanup
        self.timer: AbstractAsyncContextManager[asyncio.Timeout | None] | None = None

    async def __aenter__(self) -> tuple[_SessionExecutor, SessionHandle]:
        db = self.db
        scope = db._owner
        if self.control is not None and self.control is not (scope or db):
            raise errors.InterfaceError(
                'an inner transaction is still open on this session'
            )
        backend = db._check_available(cleanup=self.cleanup)
        if self.timeout is INHERIT:
            budget = db._operation_timeout
        elif self.timeout is None:
            budget = None
        else:
            budget = duration(self.timeout, 'timeout')
        expires = self.expires
        if scope is not None and scope._expires is not None:
            expires = (
                scope._expires if expires is None else min(expires, scope._expires)
            )
        if self.cleanup:
            budget = db._cleanup_budget()
        elif expires is not None:
            remaining = max(0.0, expires - asyncio.get_running_loop().time())
            budget = remaining if budget is None else min(budget, remaining)
        if budget is not None:
            self.timer = deadline(
                budget,
                backend=backend,
                scope=None if self.control is not None else scope,
            )
            db._clock = await self.timer.__aenter__()
        # Timer entry does not yield to another task. An expired deadline
        # must not reset dispatch evidence for an operation it never admitted.
        self.scope = scope
        self.backend = backend
        backend.begin_operation()
        db._phase = 'cleanup' if self.cleanup else 'wire'
        return scope or db, backend

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        db = self.db
        backend = self.backend
        scope = self.scope
        try:
            # A statement can resynchronize. Never resume a cancelled
            # BEGIN or COMMIT: retirement collects any late receipt.
            if isinstance(exc, asyncio.CancelledError) and (
                self.control is not None or not await db._settle(backend)
            ):
                db._retire()
            # Always check the last synchronized exchange, even when the
            # waiter left early. Conversion already did so before callbacks;
            # a batch switches back to wire phase for each new exchange.
            if (
                scope is not None
                and self.control is None
                and db._phase != 'conversion'
                and db._owner is scope
                and (ended := backend.transaction_end) is not None
            ):
                scope._unexpected(ended, primary=exc)
            if isinstance(exc, errors.Error):
                if db._phase == 'conversion' and exc.dispatch_state is None:
                    exc._dispatch_state = 'possibly_sent'
                    exc._connection_invalidated = backend.retiring
                if exc.connection_invalidated:
                    db._closed = True
                    if scope is not None:
                        if exc.sqlstate == '25P03':
                            scope._record_loss('rolled_back')
                        if self.control is None:
                            exc._transaction_outcome = scope._lost_outcome or 'unknown'
                        # A settled COPY failure preceded the cleanup that
                        # crossed the deadline. Keep the producer's error.
                        if db._phase != 'settled':
                            scope._check_expiry(db, sent=backend.possibly_sent)
                elif scope is not None and self.control is None:
                    exc._transaction_aborted = scope._requires_rollback()
        finally:
            try:
                # Keep the lease exclusive while invoking log/metric callbacks.
                if backend.has_observations:
                    report_observations(backend, db._signals)
            finally:
                db._end_operation()
                if db._closed:
                    backend.retire()
                if self.timer is not None:
                    db._clock = None
                    await self.timer.__aexit__(exc_type, exc, traceback)
