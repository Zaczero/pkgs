"""Session-affine LISTEN registration and exclusive asynchronous delivery."""

from __future__ import annotations

import sys
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from gres import errors
from gres._executor import Executor
from gres._identifier import Identifier
from gres._stream import open_stream

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator
    from contextlib import AbstractAsyncContextManager

    from gres._executor import _SessionExecutor
    from gres._lib import Notification, SessionHandle, Subscription


class _ListenSource(Executor):
    """A connection or pool, which can reserve a session for notifications."""

    def listen(
        self,
        channel: str,
        *channels: str,
        buffer_bytes: int = 1024 * 1024,
        timeout: float | None = None,
    ) -> AbstractAsyncContextManager[AsyncIterator[Notification]]:
        """Reserve a session for committed notifications on one or more channels.

        Queue overflow (`buffer_bytes` exceeded) raises `NotificationOverflowError`;
        overflow or connection loss ends delivery without reconnecting. `timeout`
        limits the subscription lifetime in seconds; `None` (default) sets no
        deadline and does not inherit `operation_timeout`. Expiry ends delivery
        and retires the session. A `TimeoutError` already reported by a read is
        not raised again at context exit.
        """
        return open_listener(self, (channel, *channels), buffer_bytes, timeout)


@asynccontextmanager
async def open_listener(
    resource: _ListenSource, names: tuple[str, ...], budget: int, timeout: float | None
) -> AsyncGenerator[AsyncIterator[Notification], None]:
    if type(budget) is not int or budget <= 0:
        raise ValueError('buffer_bytes must be a positive integer')
    quoted: dict[str, str] = {}
    for index, name in enumerate(names):
        try:
            quoted[name] = Identifier(name)._sql()
            str.encode(name, 'utf-8')
        except TypeError as exc:
            parameter = 'channel' if index == 0 else f'channels[{index - 1}]'
            raise TypeError(f'{parameter} must be a string') from exc
        except ValueError as exc:
            parameter = 'channel' if index == 0 else f'channels[{index - 1}]'
            raise ValueError(
                f'{parameter} must be nonempty UTF-8 text without NUL'
            ) from exc

    async def start(
        actor: _SessionExecutor, backend: SessionHandle
    ) -> tuple[Subscription, None]:
        if actor._connection._pool_mode != 'session':
            raise errors.ConfigurationError(
                "LISTEN requires pool_mode='session'; a transaction pooler can move"
                ' the session to another server connection'
            )
        if backend.in_transaction:
            raise errors.InterfaceError(
                'LISTEN requires a session outside a transaction'
            )
        state = await backend.catalog(
            "SELECT pg_catalog.current_setting('max_identifier_length'), channel FROM (VALUES (1)) AS s(x) LEFT JOIN pg_catalog.pg_listening_channels() AS channel ON true"
        )
        limit = state[0][0]
        assert limit is not None
        for index, name in enumerate(names):
            if len(str.encode(name, 'utf-8')) > int(limit):
                parameter = 'channel' if index == 0 else f'channels[{index - 1}]'
                raise ValueError(
                    f'notification {parameter} exceeds the server limit of {limit} UTF-8 bytes'
                )
        existing = {channel for _, channel in state}
        register = ';'.join('LISTEN ' + name for name in quoted.values())
        unregister = ';'.join(
            'UNLISTEN ' + identifier
            for channel, identifier in quoted.items()
            if channel not in existing
        )
        return await backend.listen(
            set(quoted), register, unregister or None, min(budget, sys.maxsize)
        ), None

    async with open_stream(resource, start, timeout, idle_subscription=True) as (
        reader,
        _,
    ):
        yield reader
