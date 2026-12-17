"""Typed password challenges and event-loop ownership of application credential providers."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Coroutine
from contextvars import copy_context
from dataclasses import dataclass
from pathlib import Path  # ruff: ignore[typing-only-standard-library-import] - get_type_hints(KeyPasswordRequest)
from typing import TYPE_CHECKING, Any, TypeAlias

from gres._types import PasswordMechanism  # ruff: ignore[typing-only-first-party-import] - get_type_hints(PasswordRequest)

if TYPE_CHECKING:
    import asyncio

    from gres._lib import CredentialReply


@dataclass(frozen=True, slots=True, repr=False)
class AuthOptions:
    """Resolved login settings for a physical opening; never represent secret values."""

    password: str | Path | None
    oauth_token: str | None
    binding: str
    krbsrvname: str
    require_auth: str


@dataclass(frozen=True, slots=True)
class ConnectionTarget:
    """Selected PostgreSQL identity and actual TCP address (`None` for a Unix socket)."""

    host: str
    hostaddr: str | None
    port: int
    dbname: str
    user: str


@dataclass(frozen=True, slots=True)
class PasswordRequest:
    """The server's password challenge before Gres sends credentials."""

    target: ConnectionTarget
    mechanism: PasswordMechanism


@dataclass(frozen=True, slots=True)
class OAuthDiscovery:
    """Metadata supplied by PostgreSQL; validate the issuer before contacting an identity service."""

    discovery_url: str
    scope: str | None


@dataclass(frozen=True, slots=True)
class OAuthRequest:
    """A bearer token request for one endpoint.

    `discovery` is `None` at the start of an authentication attempt. Return
    `None` to request discovery from PostgreSQL. If the server supplies valid
    metadata, Gres calls the provider again with the discovery URL and optional
    scope. Returning `None` again fails the connection with `ConfigurationError`.
    """

    target: ConnectionTarget
    discovery: OAuthDiscovery | None


@dataclass(frozen=True, slots=True)
class KeyPasswordRequest:
    """The selected encrypted local private key, before TLS negotiation."""

    keyfile: Path


KeyPasswordProvider: TypeAlias = Callable[[KeyPasswordRequest], Awaitable[str | bytes]]
"""Async callback returning the passphrase for an encrypted `sslkey`."""
OAuthProvider: TypeAlias = Callable[[OAuthRequest], Awaitable[str | None]]
"""Async callback returning a bearer token, or `None` on a request without discovery metadata to start discovery."""
PasswordProvider: TypeAlias = Callable[[PasswordRequest], Awaitable[str]]
"""Async callback supplying a password in response to a server challenge."""


class CredentialDispatch:
    """Run providers on the opening loop in isolated copies of the opening context."""

    def __init__(
        self,
        password: PasswordProvider | None,
        key_password: KeyPasswordProvider | None,
        oauth: OAuthProvider | None,
        dbname: str,
        user: str,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._oauth = oauth
        self._password = password
        self._key_password = key_password
        self.dbname = dbname
        self.user = user
        self.loop = loop
        self.context = copy_context()
        self.tasks: set[asyncio.Task[bytes | None]] = set()

    def password(
        self,
        reply: CredentialReply,
        host: str,
        address: str | None,
        port: int,
        mechanism: PasswordMechanism,
    ) -> Callable[[], None]:
        async def invoke() -> bytes:
            assert self._password is not None
            result = await self._password(
                PasswordRequest(
                    ConnectionTarget(host, address, port, self.dbname, self.user),
                    mechanism,
                )
            )
            return str.encode(result)

        return self._schedule(reply, invoke)

    def oauth(
        self,
        reply: CredentialReply,
        host: str,
        address: str | None,
        port: int,
        discovery_url: str | None,
        scope: str | None,
    ) -> Callable[[], None]:
        async def invoke() -> bytes | None:
            assert self._oauth is not None
            target = ConnectionTarget(host, address, port, self.dbname, self.user)
            discovery = (
                None if discovery_url is None else OAuthDiscovery(discovery_url, scope)
            )
            value = await self._oauth(OAuthRequest(target, discovery))
            return None if value is None else str.encode(value)

        return self._schedule(reply, invoke)

    def key_password(self, reply: CredentialReply, keyfile: Path) -> Callable[[], None]:
        async def invoke() -> bytes:
            assert self._key_password is not None
            value = await self._key_password(KeyPasswordRequest(keyfile))
            if isinstance(value, bytes):
                return value
            return str.encode(value)

        return self._schedule(reply, invoke)

    def _schedule(
        self,
        reply: CredentialReply,
        invoke: Callable[[], Coroutine[Any, Any, bytes | None]],
    ) -> Callable[[], None]:
        task: asyncio.Task[bytes | None] | None = None

        def done(finished: asyncio.Task[bytes | None]) -> None:
            self.tasks.discard(finished)
            try:
                result = finished.result()
                if reply.abandoned:
                    reply.cancelled()
                else:
                    reply.complete(result)
            except BaseException as exc:
                reply.failed(exc)

        def start() -> None:
            nonlocal task
            if reply.abandoned:
                reply.cancelled()
                return
            coro = invoke()
            try:
                task = self.loop.create_task(coro, name='gres credential provider')
            except BaseException as exc:
                coro.close()
                reply.failed(exc)
                return
            self.tasks.add(task)
            task.add_done_callback(done)

        def cancel() -> None:
            if task is not None:
                task.cancel()

        self.loop.call_soon_threadsafe(start, context=self.context.copy())

        def request_cancel() -> None:
            self.loop.call_soon_threadsafe(cancel)

        return request_cancel
