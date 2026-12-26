"""An interrupted transfer must not put an ownerless COPY back in the session."""

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING

import pytest
from gres import SyncConnection, errors

if TYPE_CHECKING:
    from conftest import Postgres


def test_late_copy_start_retires_session(postgres: Postgres) -> None:
    def run(port: int) -> None:
        with SyncConnection(
            host='127.0.0.1',
            port=port,
            sslmode='disable',
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            cleanup_timeout=2,
        ) as db:
            with (
                pytest.raises(errors.TimeoutError) as timeout,
                db.copy_out('COPY (SELECT 1) TO STDOUT', timeout=0.25),
            ):
                pytest.fail('opened a COPY after its deadline')
            assert timeout.value.dispatch_state == 'possibly_sent'
            assert timeout.value.connection_invalidated
            assert db.closed

    async def proxy() -> None:
        delayed = False
        cancelled = asyncio.Event()

        def requests(_size: int) -> None:
            if delayed:
                cancelled.set()

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal delayed
            if tag == b'H':  # CopyOutResponse, not ReadyForQuery.
                delayed = True
                await asyncio.sleep(0.45)
            return True, True

        async with postgres.intercept_port(
            forward, count_request_bytes=requests
        ) as port:
            await asyncio.to_thread(run, port)
            if os.name == 'posix':
                # Direct COPY startup sends CancelRequest on a separate socket
                # in the background. Don't close the proxy mid-accept.
                await asyncio.wait_for(cancelled.wait(), 5)
        assert delayed

    asyncio.run(proxy())
