"""Check a blocking connection before HTTPcore can start TLS or send data."""

from __future__ import annotations

from ipaddress import IPv6Address, ip_address
from threading import Condition, Lock, get_ident
from time import monotonic
from typing import TYPE_CHECKING, cast

from httpx_secure._policy import literal_ip

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    import httpcore
    import httpcore2

    from httpx_secure._policy import (
        AdmittedEndpoint,
        CacheKey,
        Decision,
        DNSCache,
        IPAddress,
        Rules,
    )

    _Stream = httpcore.NetworkStream | httpcore2.NetworkStream
    _Backend = httpcore.NetworkBackend | httpcore2.NetworkBackend


class SyncPolicy:
    """Share decisions across mounted pools, never streams or exception objects."""

    __slots__ = ('_cache', '_lock', '_pending', '_rules', '_timeout', 'connect_error')

    def __init__(
        self,
        cache: DNSCache,
        rules: Rules,
        timeout: type[Exception],
        connect_error: type[Exception],
    ) -> None:
        self._cache = cache
        self._rules = rules
        self._timeout = timeout
        self.connect_error = connect_error
        self._lock = Lock()
        self._pending: dict[CacheKey, tuple[int, Condition]] = {}

    def remaining(self, deadline: float | None) -> float | None:
        if deadline is None:
            return None
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise self._timeout('connection establishment timed out')
        return remaining

    def _lookup(self, key: CacheKey, deadline: float | None) -> Decision | None:
        """Return a cached decision or reserve this key for the calling thread."""
        with self._lock:
            while True:
                self.remaining(deadline)
                cached = self._cache.get(key)
                if cached is not None:
                    return cached
                pending = self._pending.get(key)
                if pending is None:
                    self._pending[key] = get_ident(), Condition(self._lock)
                    return None
                owner, ready = pending
                if owner == get_ident():
                    raise RuntimeError(
                        'recursive connection admission for the same destination'
                    )
                if not ready.wait(self.remaining(deadline)):
                    raise self._timeout('timed out waiting for connection admission')

    def _finish(
        self, key: CacheKey, deadline: float | None, decision: Decision | None
    ) -> None:
        """Publish only timely decisions. On failure a waiter can take over."""
        with self._lock:
            try:
                if decision is not None:
                    self.remaining(deadline)
                    self._cache.put(key, decision)
            finally:
                self._pending.pop(key)[1].notify_all()

    def admit(
        self, key: CacheKey, deadline: float | None, select: Callable[[], IPAddress]
    ) -> AdmittedEndpoint:
        """Reserve only for cacheable work. Never hold the lock during I/O or callbacks."""
        cacheable = self._cache.enabled
        if cacheable:
            cached = self._lookup(key, deadline)
            if cached is not None:
                return self._rules.require(cached)
        try:
            ip = select()
            self.remaining(deadline)
            result = self._rules.check(key, ip)
            decision = self._rules.decide(key, ip, result)
        except BaseException:
            if cacheable:
                self._finish(key, deadline, None)
            raise
        if cacheable:
            self._finish(key, deadline, decision)
        else:
            self.remaining(deadline)
        return self._rules.require(decision)


class SyncBackend:
    __slots__ = ('_backend', '_policy')

    def __init__(self, backend: _Backend, policy: SyncPolicy) -> None:
        self._backend = backend
        self._policy = policy

    def _peer(self, stream: _Stream, port: int) -> IPAddress:
        try:
            address: object = stream.get_extra_info('server_addr')
            if not isinstance(address, tuple):
                raise self._policy.connect_error('unexpected TCP peer address')
            peer = cast('tuple[object, ...]', address)
            if (
                len(peer) not in (2, 4)
                or not isinstance(peer[0], str)
                or peer[1] != port
            ):
                raise self._policy.connect_error('unexpected TCP peer address')
            if len(peer) == 4 and peer[3]:
                return IPv6Address(f'{peer[0]}%{peer[3]}')
            return ip_address(peer[0])
        except (OSError, ValueError) as error:
            raise self._policy.connect_error('could not identify TCP peer') from error

    def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> _Stream:
        policy = self._policy
        deadline = None if timeout is None else monotonic() + timeout
        key = (host, port, local_address)
        stream: _Stream | None = None

        def select() -> IPAddress:
            nonlocal stream
            literal = literal_ip(host)
            if literal is not None:
                return literal
            # Keep the selected socket private until the policy admits its peer.
            # No second DNS lookup or TCP handshake is needed on a hostname miss.
            stream = self._backend.connect_tcp(
                host, port, policy.remaining(deadline), local_address, socket_options
            )
            return self._peer(stream, port)

        try:
            endpoint = policy.admit(key, deadline, select)
            if stream is None:
                stream = self._backend.connect_tcp(
                    endpoint.address,
                    endpoint.port,
                    policy.remaining(deadline),
                    endpoint.local_address,
                    socket_options,
                )
            policy.remaining(deadline)
        except BaseException:
            if stream is not None:
                stream.close()
            raise
        return stream

    def sleep(self, seconds: float) -> None:
        self._backend.sleep(seconds)
