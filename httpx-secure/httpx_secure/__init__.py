"""Authorize endpoints for direct HTTPX and HTTPX2 clients."""

from __future__ import annotations

from inspect import isawaitable, iscoroutinefunction
from math import isfinite
from typing import Generic, TypeVar, overload
from weakref import WeakValueDictionary

from anyio import CancelScope, Lock, connect_tcp, current_time
from anyio.abc import SocketAttribute
from anyio.lowlevel import checkpoint_if_cancelled

from httpx_secure import _policy
from httpx_secure._network import client_stack as _client_stack
from httpx_secure._network import protect_client as _protect_client
from httpx_secure._sync import SyncPolicy as _SyncPolicy

TYPE_CHECKING = False
if TYPE_CHECKING:
    import sys
    from collections.abc import Callable, Mapping
    from typing import Protocol, Self

    if sys.version_info >= (3, 13):
        from typing import TypeVar as _TypeVar
    else:
        from typing_extensions import TypeVar as _TypeVar

    # A union containing an uninstalled optional client leaks Unknown into
    # callers. Describe the shared surface, then check class identity at setup.
    class _URL(Protocol):
        @property
        def scheme(self) -> str: ...
        @property
        def host(self) -> str: ...
        @property
        def port(self) -> int | None: ...
        @property
        def path(self) -> str: ...
        @property
        def raw_path(self) -> bytes: ...
        @property
        def query(self) -> bytes: ...

    class _Request(Protocol):
        @property
        def method(self) -> str: ...
        @property
        def url(self) -> _URL: ...
        @property
        def headers(self) -> Mapping[str, str]: ...
        @property
        def extensions(self) -> Mapping[str, object]: ...

    class _SyncClient(Protocol):
        def build_request(self, method: str, url: str, /) -> _Request: ...
        def close(self) -> None: ...

    class _AsyncClient(Protocol):
        def build_request(self, method: str, url: str, /) -> _Request: ...
        async def aclose(self) -> None: ...

    _RequestT = _TypeVar('_RequestT', bound=_Request, default=_Request)

    _SyncClientT = TypeVar('_SyncClientT', bound=_SyncClient)
    _AsyncClientT = TypeVar('_AsyncClientT', bound=_AsyncClient)
    _ClientT = TypeVar('_ClientT', bound=_SyncClient | _AsyncClient)
else:
    _RequestT = TypeVar('_RequestT')

__all__ = ('SSRFProtectionError', 'httpx_ssrf_protection')
__version__ = '3.0.0'


def _reconstruct_ssrf_error(
    message: str,
    hostname: str,
    ip_addr: _policy.IPAddress | None,
    port: int,
    error_type: type[SSRFProtectionError] | None = None,
    reason: _policy.DenialReason | None = None,
) -> SSRFProtectionError:
    # Older pickles predate client-specific subclasses.
    if error_type is None:
        error_type = SSRFProtectionError
    return error_type(
        message,
        reason=reason,
        hostname=hostname,
        ip_addr=ip_addr,
        port=port,
    )


class SSRFProtectionError(Exception, Generic[_RequestT]):
    """A destination was denied. Branch on ``reason`` rather than message text.

    ``reason`` is None for unclassified errors (including older pickles).
    Treat request and endpoint attributes as sensitive diagnostic context.
    """

    def __init__(
        self,
        message: str,
        *,
        request: _RequestT | None = None,
        reason: _policy.DenialReason | None = None,
        hostname: str,
        ip_addr: _policy.IPAddress | None,
        port: int,
    ) -> None:
        super().__init__(message)
        self.reason: _policy.DenialReason | None = reason
        self._request = request
        self.hostname = hostname
        self.ip_addr = ip_addr
        self.port = port

    @property
    def request(self) -> _RequestT:
        """Request that triggered this denial, if bound by the client."""
        if self._request is None:
            raise RuntimeError('No request is attached to this denial.')
        return self._request

    @request.setter
    def request(self, request: _RequestT) -> None:
        self._request = request

    def __reduce__(
        self,
    ) -> tuple[Callable[..., SSRFProtectionError], tuple[object, ...]]:
        # Live HTTPX requests/streams are not serializable; preserve endpoint context.
        return (
            _reconstruct_ssrf_error,
            (
                str(self),
                self.hostname,
                self.ip_addr,
                self.port,
                type(self),
                self.reason,
            ),
        )

    # Keep the 2.x factory signatures, but never interpolate raw peer text.
    @classmethod
    def invalid_ip(
        cls,
        ip_str: str = '',
        *,
        hostname: str,
        port: int,
    ) -> Self:
        del ip_str
        return cls(
            f'invalid peer IP address on port {port}',
            reason='invalid_ip',
            hostname=hostname,
            ip_addr=None,
            port=port,
        )

    @classmethod
    def non_global(
        cls,
        ip_str: str = '',
        *,
        hostname: str,
        ip_addr: _policy.IPAddress,
        port: int,
    ) -> Self:
        del ip_str
        return cls(
            f'destination is not a globally reachable unicast address (port {port})',
            reason='non_global',
            hostname=hostname,
            ip_addr=ip_addr,
            port=port,
        )

    @classmethod
    def custom_validation_failed(
        cls,
        ip_str: str = '',
        *,
        hostname: str,
        ip_addr: _policy.IPAddress,
        port: int,
    ) -> Self:
        del ip_str
        return cls(
            f'custom_validator returned False (port {port})',
            reason='custom_validation_failed',
            hostname=hostname,
            ip_addr=ip_addr,
            port=port,
        )


async def _check_deadline(scope: CancelScope) -> None:
    # A synchronous validator can outlast the deadline without giving the event
    # loop a chance to run its timer. Honor outer cancellations as well.
    if current_time() >= scope.deadline:
        scope.cancel()
    await checkpoint_if_cancelled()


class _AddressPolicy:
    __slots__ = (
        '_cache',
        '_connect_error',
        '_locks',
        '_rules',
        'happy_eyeballs_delay',
    )

    def __init__(
        self,
        *,
        cache: _policy.DNSCache,
        connect_error: type[Exception],
        rules: _policy.Rules,
        happy_eyeballs_delay: float,
    ) -> None:
        self._cache = cache
        self._connect_error = connect_error
        self._rules = rules
        self._locks: WeakValueDictionary[_policy.CacheKey, Lock] = WeakValueDictionary()
        self.happy_eyeballs_delay = happy_eyeballs_delay

    async def _resolve(
        self,
        hostname: str,
        port: int,
        local_address: str | None,
    ) -> str:
        """Select a hostname's address via a plain TCP probe, never a data stream."""
        try:
            stream = await connect_tcp(
                hostname,
                port,
                local_host=local_address,
                happy_eyeballs_delay=self.happy_eyeballs_delay,
            )
            try:
                remote_address = stream.extra(SocketAttribute.remote_address)
                if isinstance(remote_address, str):
                    return remote_address
                return remote_address[0]
            finally:
                with CancelScope(shield=True):
                    await stream.aclose()
        except OSError as e:
            raise self._connect_error(str(e)) from e

    async def _select(
        self, key: _policy.CacheKey, scope: CancelScope
    ) -> _policy.Decision:
        hostname, port, local_address = key
        ip_addr = _policy.literal_ip(hostname)
        if ip_addr is None:
            peer = await self._resolve(hostname, port, local_address)
            ip_addr = _policy.literal_ip(peer)
            if ip_addr is None:
                return _policy.DeniedAddress.from_exception(
                    self._rules.denial.invalid_ip(hostname=hostname, port=port)
                )

        await _check_deadline(scope)
        result = self._rules.check(key, ip_addr)
        if isawaitable(result):
            result = await result
        if self._rules.custom_validator is not None:
            await _check_deadline(scope)
        return self._rules.decide(key, ip_addr, result)

    async def admit(
        self,
        hostname: str,
        port: int,
        local_address: str | None,
        scope: CancelScope,
    ) -> _policy.AdmittedEndpoint:
        cache_key = (hostname, port, local_address)
        if not self._cache.enabled:
            return self._rules.require(await self._select(cache_key, scope))
        result = self._cache.get(cache_key)
        if result is None:
            lock = self._locks.get(cache_key)
            if lock is None:
                lock = self._locks[cache_key] = Lock()

            async with lock:
                result = self._cache.get(cache_key)
                if result is None:
                    result = await self._select(cache_key, scope)
                    self._cache.put(cache_key, result)

        return self._rules.require(result)


def _check_seconds(name: str, value: float) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError(
            f'{name} must be a number of seconds, got {type(value).__name__}'
        )
    try:
        if isfinite(value) and value >= 0:
            return
    except OverflowError:
        pass
    raise ValueError(f'{name} must be a finite non-negative number of seconds')


@overload
def httpx_ssrf_protection(
    client: _SyncClientT,
    *,
    check_globally_reachable: bool = True,
    custom_validator: _policy.SyncValidator | None = None,
    dns_cache_size: int = 1000,
    dns_cache_ttl: float = 600,
) -> _SyncClientT: ...


@overload
def httpx_ssrf_protection(
    client: _AsyncClientT,
    *,
    check_globally_reachable: bool = True,
    custom_validator: _policy.Validator | None = None,
    dns_cache_size: int = 1000,
    dns_cache_ttl: float = 600,
    happy_eyeballs_delay: float = 0.25,
) -> _AsyncClientT: ...


def httpx_ssrf_protection(
    client: _ClientT,
    *,
    check_globally_reachable: bool = True,
    custom_validator: _policy.Validator | None = None,
    dns_cache_size: int = 1000,
    dns_cache_ttl: float = 600,
    happy_eyeballs_delay: float | None = None,
) -> _ClientT:
    """
    Protect new connections of an existing HTTPX or HTTPX2 Client or AsyncClient.

    Standard direct transports and direct mounts are supported. Existing idle
    connections are retired before reuse. URLs, Host headers, TLS names, cookies
    and redirects retain the client's normal origin semantics. Configure the
    client exclusively before sharing it with other threads or async tasks.

    Selecting a hostname may open TCP even to a denied address. The blocking
    connector checks the connected peer before returning the stream; the async
    connector probes and reconnects to the approved numeric IP. Neither sends
    TLS or HTTP data to a denied peer. Authorization lasts for the connection's
    lifetime; cache expiry affects new connections only.
    Close and recreate the client to apply changed custom policy immediately.

    Requests can raise ``SSRFProtectionError`` with the current request,
    hostname, selected IP, and port. DNS/connect failures and connect deadlines
    retain the client's ``ConnectError``/``ConnectTimeout`` behavior. Blocking
    operations can delay timeout delivery. Validator exceptions propagate.

    Args:
        client: Existing client with no pending requests or open response streams.
        check_globally_reachable: Block non-global IPs, including non-global IPv4
            destinations embedded in the well-known NAT64 prefix, multicast,
            site-local, and scoped addresses.
        custom_validator: Optional ``(hostname, ip, port) -> bool`` hook run after
            the global check. Only AsyncClient accepts awaitable results. Use a
            thread-safe hook for a shared Client. Required when
            ``check_globally_reachable`` is ``False``.
        dns_cache_size: Maximum cached address selections or denials, as a
            nonnegative integer. Zero disables retention. Entries distinguish
            hostname, port, and local bind address.
        dns_cache_ttl: Cache lifetime in seconds. Zero disables retention.
            Expiry does not revoke established connections.
        happy_eyeballs_delay: AsyncClient only. Probe connection-attempt delay
            in seconds (default 0.25).

    Returns:
        The same client instance with SSRF protection configured.

    Raises:
        TypeError: Unsupported client, invalid validator or wrong option type.
        ValueError: No policy is enabled, or a proxy, Unix socket, custom routing,
            custom transport/backend, or unsupported transport layout is present.
        RuntimeError: The client is closed, already protected, or has active or
            pending requests. Finish or close outstanding responses before retrying.
    """
    native_client, stack = _client_stack(client)
    if custom_validator is not None and not callable(custom_validator):
        raise TypeError(
            'custom_validator must be callable or None, '
            f'got {type(custom_validator).__name__}'
        )
    if type(check_globally_reachable) is not bool:
        raise TypeError(
            f'check_globally_reachable must be a bool, got {type(check_globally_reachable).__name__}'
        )
    if not check_globally_reachable and custom_validator is None:
        raise ValueError(
            'custom_validator must be provided when check_globally_reachable is False'
        )
    if not isinstance(dns_cache_size, int) or isinstance(dns_cache_size, bool):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError(
            f'dns_cache_size must be an int, got {type(dns_cache_size).__name__}'
        )
    if dns_cache_size < 0:
        raise ValueError('dns_cache_size must be a non-negative int')
    _check_seconds('dns_cache_ttl', dns_cache_ttl)
    rules = _policy.Rules(check_globally_reachable, custom_validator, stack.denial)
    cache = _policy.DNSCache(dns_cache_size, dns_cache_ttl)
    if isinstance(native_client, stack.client.Client):
        if happy_eyeballs_delay is not None:
            raise ValueError('happy_eyeballs_delay is only supported with AsyncClient')
        if custom_validator is not None and (
            iscoroutinefunction(custom_validator)
            or iscoroutinefunction(type(custom_validator).__call__)
        ):
            raise TypeError('Client requires a synchronous custom_validator')
        policy = _SyncPolicy(
            cache, rules, stack.core.ConnectTimeout, stack.core.ConnectError
        )
    else:
        if happy_eyeballs_delay is None:
            happy_eyeballs_delay = 0.25
        else:
            _check_seconds('happy_eyeballs_delay', happy_eyeballs_delay)
        policy = _AddressPolicy(
            cache=cache,
            connect_error=stack.core.ConnectError,
            rules=rules,
            happy_eyeballs_delay=happy_eyeballs_delay,
        )
    _protect_client(native_client, stack, policy)
    return client
