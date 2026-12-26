"""Synchronous LISTEN registration and exclusive notification delivery."""

from __future__ import annotations

import sys
from contextlib import AbstractContextManager, contextmanager
from typing import TYPE_CHECKING

from gres._deadline import sync_remaining
from gres._listener import (
    _LISTEN_STATE_SQL,
    _check_listen_session,
    _listen_sql,
    _quote_channels,
)
from gres._sync_executor import SyncExecutor
from gres._sync_stream import open_sync_stream

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

    from gres._lib import Notification, SessionHandle, Subscription
    from gres._sync_executor import _SyncSessionExecutor


class _SyncListenSource(SyncExecutor):
    """A synchronous connection or pool, which can reserve a session for notifications."""

    def listen(
        self,
        channel: str,
        *channels: str,
        buffer_bytes: int = 1024 * 1024,
        timeout: float | None = None,
    ) -> AbstractContextManager[Iterator[Notification]]:
        """Reserve a session for committed notifications on one or more channels.

        Queue overflow (`buffer_bytes` exceeded) raises `NotificationOverflowError`;
        overflow or connection loss ends delivery without reconnecting. `timeout`
        limits the subscription lifetime in seconds; `None` (default) sets no
        deadline and does not inherit `operation_timeout`. Expiry ends delivery
        and retires the session. A `TimeoutError` already reported by a read is
        not raised again at context exit.
        """
        return open_sync_listener(self, (channel, *channels), buffer_bytes, timeout)


@contextmanager
def open_sync_listener(
    resource: _SyncListenSource,
    names: tuple[str, ...],
    budget: int,
    timeout: float | None,
) -> Generator[Iterator[Notification], None, None]:
    if type(budget) is not int or budget <= 0:
        raise ValueError('buffer_bytes must be a positive integer')
    quoted = _quote_channels(names)

    def start(
        actor: _SyncSessionExecutor, backend: SessionHandle, op_expires: float | None
    ) -> tuple[Subscription, None]:
        _check_listen_session(actor._connection._pool_mode, backend.in_transaction)
        state = backend.catalog_sync(
            _LISTEN_STATE_SQL, timeout=sync_remaining(op_expires)
        )
        register, unregister = _listen_sql(names, quoted, state)
        return backend.listen_sync(
            set(quoted),
            register,
            unregister,
            min(budget, sys.maxsize),
            timeout=sync_remaining(op_expires),
        ), None

    with open_sync_stream(resource, start, timeout, idle_subscription=True) as (
        reader,
        _,
    ):
        yield reader
