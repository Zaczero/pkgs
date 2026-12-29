"""Endpoint rules and bounded decision storage shared by both connectors."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from inspect import iscoroutine
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from time import monotonic
from typing import TYPE_CHECKING, Literal

DenialReason = Literal['invalid_ip', 'non_global', 'custom_validation_failed']

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from typing import Self

    import httpx
    import httpx2

    from httpx_secure import SSRFProtectionError

    IPAddress = IPv4Address | IPv6Address
    CacheKey = tuple[str, int, str | None]  # hostname, port, local address
    SyncValidator = Callable[[str, IPAddress, int], bool]
    Validator = Callable[[str, IPAddress, int], bool | Awaitable[bool]]
    _ClientDenial = (
        SSRFProtectionError[httpx.Request] | SSRFProtectionError[httpx2.Request]
    )
    DenialType = type[_ClientDenial]


_NAT64_WELL_KNOWN_PREFIX = IPv6Network('64:ff9b::/96')


def literal_ip(host: str) -> IPAddress | None:
    """Recognize numeric destinations before either connector opens a socket."""
    try:
        return ip_address(host)
    except ValueError:
        return None


def _is_public_unicast(ip_addr: IPAddress) -> bool:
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


@dataclass(frozen=True, slots=True)
class DeniedAddress:
    message: str
    reason: DenialReason | None
    hostname: str
    ip_addr: IPAddress | None
    port: int

    @classmethod
    def from_exception(cls, error: _ClientDenial) -> Self:
        return cls(
            message=str(error),
            reason=error.reason,
            hostname=error.hostname,
            ip_addr=error.ip_addr,
            port=error.port,
        )

    def exception(self, error_type: DenialType) -> _ClientDenial:
        return error_type(
            self.message,
            reason=self.reason,
            hostname=self.hostname,
            ip_addr=self.ip_addr,
            port=self.port,
        )


@dataclass(frozen=True, slots=True)
class AdmittedEndpoint:
    """The validated numeric destination and the connection parameters it admits."""

    address: str
    port: int
    local_address: str | None


if TYPE_CHECKING:
    Decision = AdmittedEndpoint | DeniedAddress


@dataclass(frozen=True, slots=True)
class Rules:
    """The same endpoint and denial semantics for both connection models."""

    check_globally_reachable: bool
    custom_validator: Validator | None
    denial: DenialType

    def check(
        self, key: CacheKey, ip: IPAddress
    ) -> DeniedAddress | bool | Awaitable[bool]:
        host, port, _ = key
        if self.check_globally_reachable and not _is_public_unicast(ip):
            return DeniedAddress.from_exception(
                self.denial.non_global(hostname=host, ip_addr=ip, port=port)
            )
        if self.custom_validator is None:
            return True
        return self.custom_validator(host, ip, port)

    def decide(self, key: CacheKey, ip: IPAddress, result: object) -> Decision:
        host, port, local_address = key
        if result is True:
            return AdmittedEndpoint(str(ip), port, local_address)
        if result is False:
            return DeniedAddress.from_exception(
                self.denial.custom_validation_failed(
                    hostname=host, ip_addr=ip, port=port
                )
            )
        if isinstance(result, DeniedAddress):
            return result
        # A sync wrapper can return a coroutine despite passing setup checks.
        if iscoroutine(result):
            result.close()
        raise TypeError(
            f'custom_validator must return a bool, got {type(result).__name__}'
        )

    def require(self, decision: Decision) -> AdmittedEndpoint:
        if isinstance(decision, DeniedAddress):
            raise decision.exception(self.denial)
        return decision


class DNSCache:
    """Bounded LRU. The connector coordinates misses and owns synchronization."""

    __slots__ = ('_cache', '_max_size', '_ttl', 'enabled')

    def __init__(self, max_size: int, ttl: float) -> None:
        self._cache: OrderedDict[CacheKey, tuple[float, Decision]] = OrderedDict()
        self._max_size = max_size
        self._ttl = ttl
        self.enabled = max_size > 0 and ttl > 0

    def get(self, key: CacheKey, /) -> Decision | None:
        entry = self._cache.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if monotonic() >= expires_at:
            del self._cache[key]
            return None
        self._cache.move_to_end(key)
        return value

    def put(self, key: CacheKey, value: Decision, /) -> None:
        """Publish a miss held exclusively by this caller."""
        self._cache[key] = (monotonic() + self._ttl, value)
        if len(self._cache) > self._max_size:
            self._cache.popitem(last=False)
