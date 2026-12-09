from __future__ import annotations

import socket
from collections import OrderedDict
from dataclasses import dataclass
from inspect import isawaitable
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from math import isfinite
from time import monotonic
from weakref import WeakValueDictionary

from anyio import (
    CancelScope,
    Event,
    Lock,
    create_task_group,
    current_time,
    getaddrinfo,
    move_on_after,
)
from httpcore import AsyncNetworkBackend, AsyncNetworkStream, ConnectError
from httpx import AsyncClient, RequestError

from httpx_secure._network import _ProtectedStream
from httpx_secure._network import protect_client as _protect_client

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable
    from typing import Self, TypeVar

    import httpcore
    from httpx import Request

    _IPAddress = IPv4Address | IPv6Address

    _CacheKey = tuple[str, int, str | None]  # hostname, port, local address

    _AsyncClientT = TypeVar('_AsyncClientT', bound=AsyncClient)

__all__ = ('SSRFProtectionError', 'httpx_ssrf_protection')
__version__ = '2.0.1'

_NAT64_WELL_KNOWN_PREFIX = IPv6Network('64:ff9b::/96')


def _reconstruct_ssrf_error(
    message: str,
    hostname: str,
    ip_addr: _IPAddress | None,
    port: int,
) -> SSRFProtectionError:
    return SSRFProtectionError(
        message,
        hostname=hostname,
        ip_addr=ip_addr,
        port=port,
    )


def _is_public_unicast(ip_addr: _IPAddress) -> bool:
    if isinstance(ip_addr, IPv4Address):
        return ip_addr.is_global and not ip_addr.is_multicast
    if ip_addr.scope_id is not None or ip_addr.is_multicast or ip_addr.is_site_local:
        return False
    if not ip_addr.is_global:
        return False
    if ip_addr.ipv4_mapped is not None:
        return _is_public_unicast(ip_addr.ipv4_mapped)
    if ip_addr in _NAT64_WELL_KNOWN_PREFIX:
        return _is_public_unicast(IPv4Address(ip_addr.packed[-4:]))
    return True


class SSRFProtectionError(RequestError):
    """Raised when a request would access restricted network resources."""

    def __init__(
        self,
        message: str,
        *,
        request: Request | None = None,
        hostname: str,
        ip_addr: _IPAddress | None,
        port: int,
    ) -> None:
        super().__init__(message, request=request)
        self.hostname = hostname
        self.ip_addr = ip_addr
        self.port = port

    def __reduce__(
        self,
    ) -> tuple[Callable[..., SSRFProtectionError], tuple[object, ...]]:
        # Live HTTPX requests/streams are not serializable; preserve endpoint context.
        return (_reconstruct_ssrf_error, (str(self), self.hostname, self.ip_addr, self.port))

    @classmethod
    def invalid_ip(
        cls,
        ip_str: str,
        *,
        hostname: str,
        port: int,
    ) -> Self:
        return cls(
            f'ip_str must be a valid IP address, got {ip_str!r}',
            hostname=hostname,
            ip_addr=None,
            port=port,
        )

    @classmethod
    def non_global(
        cls,
        ip_str: str,
        *,
        hostname: str,
        ip_addr: _IPAddress,
        port: int,
    ) -> Self:
        return cls(
            f'access denied: IP address {ip_str!r} is not globally reachable',
            hostname=hostname,
            ip_addr=ip_addr,
            port=port,
        )

    @classmethod
    def custom_validation_failed(
        cls,
        ip_str: str,
        *,
        hostname: str,
        ip_addr: _IPAddress,
        port: int,
    ) -> Self:
        return cls(
            f'access denied: IP address {ip_str!r} failed custom validation',
            hostname=hostname,
            ip_addr=ip_addr,
            port=port,
        )


@dataclass(frozen=True, slots=True)
class _DeniedAddress:
    message: str
    hostname: str
    ip_addr: _IPAddress | None
    port: int

    @classmethod
    def from_exception(cls, error: SSRFProtectionError) -> Self:
        return cls(
            message=str(error),
            hostname=error.hostname,
            ip_addr=error.ip_addr,
            port=error.port,
        )

    def exception(self) -> SSRFProtectionError:
        return SSRFProtectionError(
            self.message,
            hostname=self.hostname,
            ip_addr=self.ip_addr,
            port=self.port,
        )


@dataclass(frozen=True, slots=True)
class _AdmittedEndpoint:
    """The validated numeric destination and the connection parameters it admits."""

    address: str
    port: int
    local_address: str | None


class _DNSCache:
    __slots__ = ('_cache', '_max_size', '_ttl')

    def __init__(self, max_size: int, ttl: float) -> None:
        self._cache: OrderedDict[
            _CacheKey,
            tuple[float, _AdmittedEndpoint | _DeniedAddress],
        ] = OrderedDict()
        self._max_size = max_size
        self._ttl = ttl

    def get(
        self,
        key: _CacheKey,
        /,
    ) -> _AdmittedEndpoint | _DeniedAddress | None:
        cached_value = self._cache.get(key)
        if cached_value is None:
            return None

        timestamp, value = cached_value

        current_time = monotonic()
        if current_time - timestamp > self._ttl:
            del self._cache[key]
            return None

        self._cache.move_to_end(key)
        return value

    def put(
        self,
        key: _CacheKey,
        value: _AdmittedEndpoint | _DeniedAddress,
        /,
    ) -> None:
        if self._max_size == 0:
            return
        current_time = monotonic()
        cache_hit = key in self._cache
        self._cache[key] = (current_time, value)

        if cache_hit:
            self._cache.move_to_end(key)
        elif len(self._cache) > self._max_size:
            self._cache.popitem(last=False)


def _interleave_candidates(candidates: list[str]) -> list[str]:
    """RFC 8305 address-family interleaving preserving OS preference."""
    if len(candidates) <= 1:
        return candidates
    first_is_v6 = ':' in candidates[0]
    primary: list[str] = []
    secondary: list[str] = []
    for addr in candidates:
        if (':' in addr) == first_is_v6:
            primary.append(addr)
        else:
            secondary.append(addr)
    if not secondary:
        return candidates
    ordered: list[str] = []
    for i in range(max(len(primary), len(secondary))):
        if i < len(primary):
            ordered.append(primary[i])
        if i < len(secondary):
            ordered.append(secondary[i])
    return ordered


def _local_address_family(local_address: str | None) -> int:
    if local_address is None:
        return 0
    try:
        parsed = ip_address(local_address)
    except ValueError:
        return 0
    return socket.AF_INET6 if isinstance(parsed, IPv6Address) else socket.AF_INET


class _AddressPolicy:
    __slots__ = (
        '_cache',
        '_locks',
        'check_globally_reachable',
        'custom_validator',
        'happy_eyeballs_delay',
    )

    def __init__(
        self,
        *,
        cache: _DNSCache,
        check_globally_reachable: bool,
        custom_validator: (
            Callable[
                [str, _IPAddress, int],
                bool | Awaitable[bool],
            ]
            | None
        ),
        happy_eyeballs_delay: float,
    ) -> None:
        self._cache = cache
        self._locks: WeakValueDictionary[_CacheKey, Lock] = WeakValueDictionary()
        self.check_globally_reachable = check_globally_reachable
        self.custom_validator = custom_validator
        self.happy_eyeballs_delay = happy_eyeballs_delay

    async def _resolve_candidates(
        self,
        hostname: str,
        port: int,
        local_address: str | None,
    ) -> list[str]:
        try:
            return [str(ip_address(hostname))]
        except ValueError:
            pass

        try:
            infos = await getaddrinfo(
                hostname,
                port,
                family=_local_address_family(local_address),
                type=socket.SOCK_STREAM,
            )
        except OSError as e:
            raise ConnectError(str(e)) from e

        candidates: list[str] = []
        seen: set[str] = set()
        for _family, _socktype, _proto, _canonname, sockaddr in infos:
            ip_str = str(sockaddr[0])
            if ip_str not in seen:
                seen.add(ip_str)
                candidates.append(ip_str)
        if not candidates:
            raise ConnectError(f'no addresses resolved for {hostname!r}')
        return _interleave_candidates(candidates)

    async def _validate(
        self,
        ip_str: str,
        port: int,
        hostname: str,
        local_address: str | None,
    ) -> _AdmittedEndpoint | _DeniedAddress:
        try:
            ip_addr = ip_address(ip_str)
        except ValueError:
            return _DeniedAddress.from_exception(
                SSRFProtectionError.invalid_ip(
                    ip_str,
                    hostname=hostname,
                    port=port,
                )
            )

        if self.check_globally_reachable and not _is_public_unicast(ip_addr):
            return _DeniedAddress.from_exception(
                SSRFProtectionError.non_global(
                    ip_str,
                    hostname=hostname,
                    ip_addr=ip_addr,
                    port=port,
                )
            )

        if self.custom_validator is not None:
            result = self.custom_validator(hostname, ip_addr, port)
            if isawaitable(result):
                result = await result
            if not result:
                return _DeniedAddress.from_exception(
                    SSRFProtectionError.custom_validation_failed(
                        ip_str,
                        hostname=hostname,
                        ip_addr=ip_addr,
                        port=port,
                    )
                )
        return _AdmittedEndpoint(ip_str, port, local_address)

    async def _dial_candidates(
        self,
        backend: AsyncNetworkBackend,
        candidates: list[str],
        hostname: str,
        port: int,
        local_address: str | None,
        deadline: float | None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None,
    ) -> tuple[_AdmittedEndpoint, AsyncNetworkStream] | _DeniedAddress:
        def remaining_timeout() -> float | None:
            if deadline is None:
                return None
            return max(0.0, deadline - current_time())

        if len(candidates) == 1:
            decision = await self._validate(
                candidates[0], port, hostname, local_address
            )
            if isinstance(decision, _DeniedAddress):
                return decision
            stream = await backend.connect_tcp(
                decision.address,
                decision.port,
                timeout=remaining_timeout(),
                local_address=decision.local_address,
                socket_options=socket_options,
            )
            return decision, stream

        # Happy Eyeballs over validated candidates only: never dial a denied IP.
        winning: tuple[_AdmittedEndpoint, AsyncNetworkStream] | None = None
        first_denial: _DeniedAddress | None = None
        last_connect_error: Exception | None = None
        validator_error: BaseException | None = None
        events = [Event() for _ in candidates]

        async def try_candidate(index: int, ip_str: str) -> None:
            nonlocal winning, first_denial, last_connect_error, validator_error
            try:
                decision = await self._validate(ip_str, port, hostname, local_address)
            except BaseException as exc:
                if validator_error is None:
                    validator_error = exc
                tg.cancel_scope.cancel()
                return

            if isinstance(decision, _DeniedAddress):
                if first_denial is None:
                    first_denial = decision
                events[index].set()
                return

            try:
                stream = await backend.connect_tcp(
                    decision.address,
                    decision.port,
                    timeout=remaining_timeout(),
                    local_address=decision.local_address,
                    socket_options=socket_options,
                )
            except (OSError, ConnectError) as exc:
                last_connect_error = exc
                events[index].set()
                return

            if winning is None:
                winning = (decision, stream)
                tg.cancel_scope.cancel()
            else:
                with CancelScope(shield=True):
                    await stream.aclose()

        async with create_task_group() as tg:
            for index, ip_str in enumerate(candidates):
                if winning is not None or validator_error is not None:
                    break
                tg.start_soon(try_candidate, index, ip_str)
                if index + 1 < len(candidates):
                    with move_on_after(self.happy_eyeballs_delay):
                        await events[index].wait()

        if validator_error is not None:
            if winning is not None:
                with CancelScope(shield=True):
                    await winning[1].aclose()
            raise validator_error
        if winning is not None:
            return winning
        if last_connect_error is not None:
            if isinstance(last_connect_error, ConnectError):
                raise last_connect_error
            raise ConnectError(str(last_connect_error)) from last_connect_error
        assert first_denial is not None
        return first_denial

    async def connect(
        self,
        backend: AsyncNetworkBackend,
        hostname: str,
        port: int,
        *,
        deadline: float | None,
        local_address: str | None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None,
    ) -> AsyncNetworkStream:
        def remaining_timeout() -> float | None:
            if deadline is None:
                return None
            return max(0.0, deadline - current_time())

        cache_key = (hostname, port, local_address)
        cached = self._cache.get(cache_key)
        if cached is not None:
            if isinstance(cached, _DeniedAddress):
                raise cached.exception()
            stream = await backend.connect_tcp(
                cached.address,
                cached.port,
                timeout=remaining_timeout(),
                local_address=cached.local_address,
                socket_options=socket_options,
            )
            return _ProtectedStream(stream)

        lock = self._locks.get(cache_key)
        if lock is None:
            lock = self._locks[cache_key] = Lock()

        async with lock:
            cached = self._cache.get(cache_key)
            if cached is not None:
                if isinstance(cached, _DeniedAddress):
                    raise cached.exception()
                stream = await backend.connect_tcp(
                    cached.address,
                    cached.port,
                    timeout=remaining_timeout(),
                    local_address=cached.local_address,
                    socket_options=socket_options,
                )
                return _ProtectedStream(stream)

            candidates = await self._resolve_candidates(hostname, port, local_address)
            outcome = await self._dial_candidates(
                backend,
                candidates,
                hostname,
                port,
                local_address,
                deadline,
                socket_options,
            )
            if isinstance(outcome, _DeniedAddress):
                self._cache.put(cache_key, outcome)
                raise outcome.exception()
            endpoint, stream = outcome
            self._cache.put(cache_key, endpoint)
            return _ProtectedStream(stream)

    async def admit(
        self,
        hostname: str,
        port: int,
        local_address: str | None,
    ) -> _AdmittedEndpoint:
        cache_key = (hostname, port, local_address)
        result = self._cache.get(cache_key)
        if result is not None:
            if isinstance(result, _DeniedAddress):
                raise result.exception()
            return result

        lock = self._locks.get(cache_key)
        if lock is None:
            lock = self._locks[cache_key] = Lock()

        async with lock:
            result = self._cache.get(cache_key)
            if result is not None:
                if isinstance(result, _DeniedAddress):
                    raise result.exception()
                return result

            candidates = await self._resolve_candidates(hostname, port, local_address)
            first_denial: _DeniedAddress | None = None
            for ip_str in candidates:
                decision = await self._validate(ip_str, port, hostname, local_address)
                if isinstance(decision, _AdmittedEndpoint):
                    self._cache.put(cache_key, decision)
                    return decision
                if first_denial is None:
                    first_denial = decision
            assert first_denial is not None
            self._cache.put(cache_key, first_denial)
            raise first_denial.exception()


def httpx_ssrf_protection(
    client: _AsyncClientT,
    *,
    check_globally_reachable: bool = True,
    custom_validator: (
        Callable[
            [str, _IPAddress, int],
            bool | Awaitable[bool],
        ]
        | None
    ) = None,
    dns_cache_size: int = 1000,
    dns_cache_ttl: float = 600,
    happy_eyeballs_delay: float = 0.25,
) -> _AsyncClientT:
    """
    Protect new connections of an existing, quiescent HTTPX AsyncClient.

    Standard direct transports and direct mounts are supported. Existing idle
    connections are retired before reuse. URLs, Host headers, TLS names, cookies
    and redirects retain HTTPX's normal origin semantics. Configure the client
    exclusively on its owning async runtime, before sharing it with other tasks.

    Hostnames are resolved asynchronously and each candidate IP is validated
    before any TCP connection attempt is made. Only validated numeric IPs are
    dialed. Authorization lasts for that connection's lifetime; cache expiry
    affects new connections only. Close and recreate the client to apply
    changed custom policy immediately.

    Requests can raise ``SSRFProtectionError`` with the current request,
    hostname, selected IP, and port. DNS/connect failures and connect deadlines
    retain HTTPX's ``ConnectError``/``ConnectTimeout`` behavior. Custom-validator
    exceptions propagate.

    Args:
        client: Existing client with no pending requests or open response streams.
        check_globally_reachable: Block non-global IPs, including non-global IPv4
            destinations embedded in the well-known NAT64 prefix, multicast,
            site-local, and scoped addresses.
        custom_validator: Optional sync or async ``(hostname, ip, port) -> bool``
            hook run after the global check. Required when
            ``check_globally_reachable`` is ``False``.
        dns_cache_size: Maximum cached address selections or denials. Entries
            distinguish hostname, port, and local bind address.
        dns_cache_ttl: Cache lifetime in seconds. Expiry does not revoke
            established connections.
        happy_eyeballs_delay: Delay in seconds between Happy Eyeballs attempts.

    Returns:
        The same client instance with SSRF protection configured.

    Raises:
        TypeError: The client is not an HTTPX ``AsyncClient`` or
            ``custom_validator`` is neither callable nor ``None``.
        ValueError: No policy is enabled, or a proxy, Unix socket, custom routing,
            custom transport/backend, or unsupported transport layout is present.
        RuntimeError: The client is closed, already protected, or has active or
            pending requests. Finish or close outstanding responses before retrying.
    """
    if not isinstance(client, AsyncClient):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError(
            f'client must be an HTTPX AsyncClient, got {type(client).__name__}'
        )
    if custom_validator is not None and not callable(custom_validator):
        raise TypeError(
            'custom_validator must be callable or None, '
            f'got {type(custom_validator).__name__}'
        )
    if not check_globally_reachable and custom_validator is None:
        raise ValueError(
            'custom_validator must be provided when check_globally_reachable is False'
        )
    if isinstance(dns_cache_size, bool) or not isinstance(dns_cache_size, int) or dns_cache_size < 0:
        raise ValueError(
            f'dns_cache_size must be a non-negative int, got {dns_cache_size!r}'
        )
    if (
        isinstance(dns_cache_ttl, bool)
        or not isinstance(dns_cache_ttl, (int, float))
        or not isfinite(dns_cache_ttl)
        or dns_cache_ttl < 0
    ):
        raise ValueError(
            f'dns_cache_ttl must be a finite non-negative number, got {dns_cache_ttl!r}'
        )
    if (
        isinstance(happy_eyeballs_delay, bool)
        or not isinstance(happy_eyeballs_delay, (int, float))
        or not isfinite(happy_eyeballs_delay)
        or happy_eyeballs_delay < 0
    ):
        raise ValueError(
            f'happy_eyeballs_delay must be a finite non-negative number, got {happy_eyeballs_delay!r}'
        )

    _protect_client(
        client,
        _AddressPolicy(
            cache=_DNSCache(dns_cache_size, dns_cache_ttl),
            check_globally_reachable=check_globally_reachable,
            custom_validator=custom_validator,
            happy_eyeballs_delay=happy_eyeballs_delay,
        ),
    )
    return client
