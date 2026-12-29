"""Validate all direct routes before installing a blocking or async connector."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import cast

# Private transport layout is checked before any pool changes.
# pyright: reportPrivateUsage=false
from anyio import CancelScope, current_time, move_on_after

from httpx_secure._sync import SyncBackend, SyncPolicy

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Iterable
    from ssl import SSLContext
    from types import ModuleType
    from typing import Protocol

    import httpcore
    import httpcore2
    import httpx
    import httpx2

    from httpx_secure import _AddressPolicy
    from httpx_secure._policy import DenialType

    _Client = httpx.Client | httpx2.Client | httpx.AsyncClient | httpx2.AsyncClient
    _Transport = (
        httpx.HTTPTransport
        | httpx2.HTTPTransport
        | httpx.AsyncHTTPTransport
        | httpx2.AsyncHTTPTransport
    )
    _Backend = httpcore.AsyncNetworkBackend | httpcore2.AsyncNetworkBackend
    _Stream = httpcore.AsyncNetworkStream | httpcore2.AsyncNetworkStream
    _Pool = (
        httpcore.ConnectionPool
        | httpcore2.ConnectionPool
        | httpcore.AsyncConnectionPool
        | httpcore2.AsyncConnectionPool
    )

    class _ConnectorSlot(Protocol):
        _network_backend: _ProtectedBackend | SyncBackend

    class _ExpirableProtocol(Protocol):
        _expire_at: float | None


@dataclass(frozen=True, slots=True)
class Stack:
    client: ModuleType
    core: ModuleType
    auto_backend: type[object]
    denial: DenialType


def client_stack(client: object) -> tuple[_Client, Stack]:
    # A client already owns its imports. Never load the other stack or
    # choose by installation order. Check HTTPX2 first for alias_httpx().
    if sys.modules.get('httpx2') is not None:
        import httpx2

        if isinstance(client, (httpx2.Client, httpx2.AsyncClient)):
            from httpx_secure._httpx2 import STACK

            return client, STACK
    if sys.modules.get('httpx') is not None:
        import httpx

        if isinstance(client, (httpx.Client, httpx.AsyncClient)):
            from httpx_secure._httpx import STACK

            return client, STACK
    raise TypeError(
        f'client must be an HTTPX or HTTPX2 Client or AsyncClient, got {type(client).__name__}'
    )


class _ProtectedStream:
    __slots__ = ('_stream',)

    def __init__(self, stream: _Stream) -> None:
        self._stream = stream

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return await self._stream.read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        await self._stream.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._stream.aclose()

    async def start_tls(
        self,
        ssl_context: SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> _ProtectedStream:
        try:
            stream = await self._stream.start_tls(
                ssl_context, server_hostname=server_hostname, timeout=timeout
            )
        except BaseException:
            # Stock HTTPcore streams close on Exception, which excludes cancellation.
            with CancelScope(shield=True):
                await self._stream.aclose()
            raise
        return _ProtectedStream(stream)

    def get_extra_info(self, info: str) -> object:
        return self._stream.get_extra_info(info)


class _ProtectedBackend:
    __slots__ = ('_backend', '_policy', '_timeout')

    def __init__(
        self, backend: _Backend, policy: _AddressPolicy, timeout: type[Exception]
    ) -> None:
        self._backend = backend
        self._policy = policy
        self._timeout = timeout

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> _ProtectedStream:
        if timeout is not None and timeout <= 0:
            raise self._timeout('connection establishment timed out')
        with move_on_after(timeout) as scope:
            endpoint = await self._policy.admit(host, port, local_address, scope)
            remaining = None if timeout is None else scope.deadline - current_time()
            if remaining is not None and remaining <= 0:
                raise self._timeout('connection establishment timed out')
            stream = await self._backend.connect_tcp(
                endpoint.address,
                endpoint.port,
                timeout=remaining,
                local_address=endpoint.local_address,
                socket_options=socket_options,
            )
            return _ProtectedStream(stream)
        raise self._timeout('connection establishment timed out')

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)


def protect_client(
    client: _Client, stack: Stack, policy: _AddressPolicy | SyncPolicy
) -> None:
    api, core = stack.client, stack.core
    if isinstance(policy, SyncPolicy):
        client_type, transport_type = api.Client, api.HTTPTransport
        pool_type, backend_type = core.ConnectionPool, core.SyncBackend
        connection_type = core.HTTPConnection
        protocols = (core.HTTP11Connection, core.HTTP2Connection)
    else:
        client_type, transport_type = api.AsyncClient, api.AsyncHTTPTransport
        pool_type, backend_type = core.AsyncConnectionPool, stack.auto_backend
        connection_type = core.AsyncHTTPConnection
        protocols = (core.AsyncHTTP11Connection, core.AsyncHTTP2Connection)
    if client.is_closed:
        raise RuntimeError(f'cannot protect a closed {client_type.__name__}')
    if type(client)._transport_for_url is not client_type._transport_for_url:
        raise ValueError(f'custom {client_type.__name__} routing is not supported')

    pools: dict[int, _Pool] = {}
    expired: list[_ExpirableProtocol] = []
    transports = [client._transport, *client._mounts.values()]
    try:
        for transport in transports:
            if transport is None:
                continue
            if type(transport) is not transport_type:
                raise ValueError(
                    f'unsupported transport: {type(transport).__name__}; '
                    f'standard direct {transport_type.__name__} is required'
                )
            raw_pool = cast('_Transport', transport)._pool
            pool = cast('_Pool', raw_pool)
            if type(raw_pool) is not pool_type or pool._proxy is not None:
                raise ValueError(
                    'proxy transports are not supported; remove explicit proxies or '
                    'set trust_env=False for environment proxies'
                )
            if pool._uds is not None:
                raise ValueError('Unix-domain socket transports are not supported')
            if id(pool) in pools:
                continue
            backend = pool._network_backend
            if isinstance(backend, (_ProtectedBackend, SyncBackend)):
                raise RuntimeError('SSRF protection is already configured')  # ruff: ignore[type-check-without-type-error] - Installation state, not an invalid caller type.
            if type(backend) is not backend_type:
                raise ValueError('custom network backends are not supported')
            if backend_type is stack.auto_backend:
                initialized: object = getattr(backend, '_backend', None)
                if initialized is not None and type(initialized) not in (
                    core.AnyIOBackend,
                    core.TrioBackend,
                ):
                    raise ValueError('custom network backends are not supported')
            if pool._requests:
                raise RuntimeError(
                    'client has pending requests; '
                    'finish or close outstanding responses first'
                )
            for connection in pool._connections:
                if type(connection) is not connection_type:
                    raise ValueError('unsupported HTTPcore connection layout')
                if connection.is_closed():
                    continue
                if not connection.is_idle():
                    raise RuntimeError(
                        'cannot protect an active connection; finish or close outstanding responses first'
                    )
                protocol = getattr(connection, '_connection', None)
                if (
                    protocol is None
                    or type(protocol) not in protocols
                    or not hasattr(protocol, '_expire_at')
                ):
                    raise ValueError('unsupported HTTPcore protocol layout')
                expired.append(protocol)
            pools[id(pool)] = pool
    except AttributeError as error:
        raise ValueError(
            f'unsupported {stack.client.__name__}/{core.__name__} transport layout; '
            'check the installed client and transport versions'
        ) from error

    backends: list[tuple[_Pool, SyncBackend | _ProtectedBackend]] = []
    for pool in pools.values():
        if isinstance(policy, SyncPolicy):
            connector = SyncBackend(
                cast(
                    'httpcore.NetworkBackend | httpcore2.NetworkBackend',
                    pool._network_backend,
                ),
                policy,
            )
        else:
            connector = _ProtectedBackend(
                cast('_Backend', pool._network_backend), policy, core.ConnectTimeout
            )
        backends.append((pool, connector))
    # Keep idle sockets in their pool: its next assignment or close retires them.
    # Neither active streams nor any route change until every route passes admission.
    for protocol in expired:
        protocol._expire_at = float('-inf')
    for pool, connector in backends:
        cast('_ConnectorSlot', pool)._network_backend = connector
