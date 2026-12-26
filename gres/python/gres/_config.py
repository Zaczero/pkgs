"""Immutable connection configuration and typed setting dictionaries."""

import dataclasses
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypeVar, Unpack, cast, overload

from gres import errors
from gres._adapters import TypeBinding
from gres._authentication import KeyPasswordProvider, OAuthProvider, PasswordProvider
from gres._decoding import Decoding
from gres._types import (
    ChannelBinding,
    GSSLib,
    LoadBalanceHosts,
    PoolMode,
    ProtocolVersion,
    SSLCertMode,
    SSLMode,
    SSLNegotiation,
    TargetSessionAttrs,
    TLSVersion,
)

if TYPE_CHECKING:
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider

if sys.version_info >= (3, 15):
    from typing import TypedDict
else:
    from typing_extensions import TypedDict


class _BaseConnectionSettings(TypedDict, total=False):
    """Options whose types are the same for async and synchronous handles."""

    service: str | None
    servicefile: str | Path | None
    host: str | Sequence[str] | None
    hostaddr: str | Sequence[str] | None
    port: int | str | Sequence[int] | None
    target_session_attrs: TargetSessionAttrs | None
    load_balance_hosts: LoadBalanceHosts | None
    connect_timeout: float | None
    keepalives: bool | None
    keepalives_idle: int | None
    keepalives_interval: int | None
    keepalives_count: int | None
    tcp_user_timeout: int | None
    user: str | None
    dbname: str | None
    krbsrvname: str | None
    gsslib: GSSLib | None
    passfile: str | Path | None
    sslmode: SSLMode | None
    sslrootcert: str | Path | None
    sslcert: str | Path | None
    sslkey: str | Path | None
    sslcertmode: SSLCertMode | None
    sslnegotiation: SSLNegotiation | None
    sslsni: bool | None
    ssl_min_protocol_version: TLSVersion | None
    ssl_max_protocol_version: TLSVersion | Literal[''] | None
    sslcrl: str | Path | None
    channel_binding: ChannelBinding | None
    require_auth: str | None
    min_protocol_version: ProtocolVersion | None
    max_protocol_version: ProtocolVersion | None
    application_name: str | None
    options: str | None
    client_encoding: str | None
    server_settings: Mapping[str, str] | None
    pool_mode: PoolMode
    auto_prepare: bool | None
    decoding: Decoding | None
    adapters: Sequence[TypeBinding]
    open_timeout: float | None
    operation_timeout: float | None
    max_value_bytes: int | None
    cleanup_timeout: float
    tracer_provider: 'TracerProvider | None'
    meter_provider: 'MeterProvider | None'
    trace_query_text: bool


class ConnectionSettings(_BaseConnectionSettings, total=False, closed=True):
    """Keyword arguments shared by `Connection(**settings)` and `Pool(**settings)`.

    Pass `dsn`, `Connection`'s `sequential` flag and pool-specific options separately.
    """

    password: str | PasswordProvider | PasswordProvider[str] | None
    oauth_token: str | OAuthProvider | OAuthProvider[str | None] | None
    sslpassword: (
        str | bytes | KeyPasswordProvider | KeyPasswordProvider[str | bytes] | None
    )


# Only the synchronous handle modules use this.
class _SyncConnectionSettings(_BaseConnectionSettings, total=False, closed=True):  # pyright: ignore[reportUnusedClass]
    """`ConnectionSettings` for `SyncConnection` and `SyncPool`: synchronous providers only."""

    password: str | PasswordProvider[str] | None
    oauth_token: str | OAuthProvider[str | None] | None
    sslpassword: str | bytes | KeyPasswordProvider[str | bytes] | None


@dataclass(frozen=True, slots=True, kw_only=True)
class ConnectionConfig:
    """Immutable, secret-safe connection configuration shared across connections and pools.

    Pass a `ConnectionConfig` as the first argument to `Connection`, `SyncConnection`,
    `Pool`, or `SyncPool`. Any explicit keyword argument passed alongside it overrides
    the corresponding field, including explicit `None` or `False`. Credential-bearing
    fields (`dsn`, `password`, `oauth_token`, `sslpassword`) are omitted from `repr()`.
    """

    dsn: str | None = field(default=None, repr=False)
    service: str | None = None
    servicefile: str | Path | None = None
    host: str | Sequence[str] | None = None
    hostaddr: str | Sequence[str] | None = None
    port: int | str | Sequence[int] | None = None
    target_session_attrs: TargetSessionAttrs | None = None
    load_balance_hosts: LoadBalanceHosts | None = None
    connect_timeout: float | None = None
    keepalives: bool | None = None
    keepalives_idle: int | None = None
    keepalives_interval: int | None = None
    keepalives_count: int | None = None
    tcp_user_timeout: int | None = None
    user: str | None = None
    dbname: str | None = None
    password: str | PasswordProvider | PasswordProvider[str] | None = field(
        default=None, repr=False
    )
    oauth_token: str | OAuthProvider | OAuthProvider[str | None] | None = field(
        default=None, repr=False
    )
    krbsrvname: str | None = None
    gsslib: GSSLib | None = None
    passfile: str | Path | None = None
    sslmode: SSLMode | None = None
    sslrootcert: str | Path | None = None
    sslcert: str | Path | None = None
    sslkey: str | Path | None = None
    sslpassword: (
        str | bytes | KeyPasswordProvider | KeyPasswordProvider[str | bytes] | None
    ) = field(default=None, repr=False)
    sslcertmode: SSLCertMode | None = None
    sslnegotiation: SSLNegotiation | None = None
    sslsni: bool | None = None
    ssl_min_protocol_version: TLSVersion | None = None
    ssl_max_protocol_version: TLSVersion | Literal[''] | None = None
    sslcrl: str | Path | None = None
    channel_binding: ChannelBinding | None = None
    require_auth: str | None = None
    min_protocol_version: ProtocolVersion | None = None
    max_protocol_version: ProtocolVersion | None = None
    application_name: str | None = None
    options: str | None = None
    client_encoding: str | None = None
    server_settings: Mapping[str, str] | None = None
    pool_mode: PoolMode = 'session'
    auto_prepare: bool | None = None
    sequential: bool = False
    decoding: Decoding | None = None
    adapters: Sequence[TypeBinding] = ()
    open_timeout: float | None = None
    operation_timeout: float | None = None
    max_value_bytes: int | None = None
    cleanup_timeout: float = 5.0
    tracer_provider: 'TracerProvider | None' = None
    meter_provider: 'MeterProvider | None' = None
    trace_query_text: bool = True

    @overload
    def replace(
        self,
        *,
        dsn: str | None,
        sequential: bool = ...,
        **changes: Unpack[ConnectionSettings],
    ) -> 'ConnectionConfig': ...

    @overload
    def replace(
        self,
        *,
        sequential: bool,
        **changes: Unpack[ConnectionSettings],
    ) -> 'ConnectionConfig': ...

    @overload
    def replace(self, **changes: Unpack[ConnectionSettings]) -> 'ConnectionConfig': ...

    def replace(self, **changes: Any) -> 'ConnectionConfig':
        """Return a new `ConnectionConfig` with the specified fields replaced."""
        return dataclasses.replace(self, **changes)


_Init = TypeVar('_Init', bound=Callable[..., None])


def expand_config(*, synchronous: bool) -> Callable[[_Init], _Init]:
    """Apply explicit overrides before Python fills in the constructor defaults."""

    def decorate(init: _Init) -> _Init:
        @wraps(init)
        def construct(
            self: object, dsn: str | ConnectionConfig | None = None, **settings: Any
        ) -> None:
            if isinstance(dsn, ConnectionConfig):
                if synchronous and dsn.sequential:
                    raise errors.ConfigurationError(
                        'sequential is an option for standalone async connections, not SyncConnection'
                    )
                for option in dataclasses.fields(ConnectionConfig):
                    if option.name != 'dsn' and (
                        not synchronous or option.name != 'sequential'
                    ):
                        settings.setdefault(option.name, getattr(dsn, option.name))
                dsn = dsn.dsn
            init(self, dsn, **settings)

        return cast('_Init', construct)

    return decorate
