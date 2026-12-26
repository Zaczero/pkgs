"""A stalled cleanup cannot spend another cleanup allowance on a direct session."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from typing import TYPE_CHECKING

import pytest
from gres import SyncPool, errors

if TYPE_CHECKING:
    from conftest import Postgres

pytestmark = pytest.mark.skipif(os.name == 'nt', reason='Unix direct transport')


def test_stalled_pool_reset_retires_without_cancel(postgres: Postgres) -> None:
    def run(port: int) -> None:
        with SyncPool(
            host='127.0.0.1',
            port=port,
            sslmode='disable',
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            cleanup_timeout=0.25,
        ) as pool:
            # Returning a raw transaction forces a foreground reset.
            with (
                pytest.raises(errors.TimeoutError) as timeout,
                pool.connection() as conn,
            ):
                conn.execute('BEGIN')
            assert timeout.value.connection_invalidated
            assert timeout.value.transaction_outcome == 'rolled_back'
            assert pool.stats.idle == 0

    async def proxy() -> None:
        blocked = False
        extra_bytes = 0

        def requests(size: int) -> None:
            nonlocal extra_bytes
            if blocked:
                extra_bytes += size

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            nonlocal blocked
            if tag == b'C' and body == b'ROLLBACK\0':
                blocked = True
            return not blocked, True

        async with postgres.intercept_port(
            forward, count_request_bytes=requests
        ) as port:
            await asyncio.to_thread(run, port)
        assert blocked
        assert extra_bytes == 0  # No CancelRequest for an interrupted cleanup.

    asyncio.run(proxy())


@pytest.mark.parametrize('command', ['COMMIT', 'ROLLBACK', 'late COMMIT'])
def test_sigint_interrupts_stalled_control(postgres: Postgres, command: str) -> None:
    script = """
import os, sys
from gres import SyncConnection

with SyncConnection(
    host='127.0.0.1', port=int(sys.argv[1]), sslmode='disable',
    user='gres_test', dbname='postgres', password=os.environ['PG_PW'],
    cleanup_timeout=60,
) as db:
    tx = db.transaction(timeout=0.5 if sys.argv[2] == 'late COMMIT' else None)
    rollback = sys.argv[2] == 'ROLLBACK'
    try:
        with tx:
            if rollback:
                tx.rollback()
    except KeyboardInterrupt:
        assert db.closed
        assert tx.outcome == ('rolled_back' if rollback else 'unknown')
    else:
        raise AssertionError('expected KeyboardInterrupt')
"""

    async def proxy() -> None:
        blocked = asyncio.Event()
        completion = command.removeprefix('late ').encode() + b'\0'

        async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
            if tag == b'C' and body == completion:
                blocked.set()
            return not blocked.is_set(), True

        async with postgres.intercept_port(forward) as port:
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                '-c',
                script,
                str(port),
                command,
                env={**os.environ, 'PG_PW': postgres.password},
            )
            try:
                await asyncio.wait_for(blocked.wait(), 10)
                if command == 'late COMMIT':
                    # Wait until the commit deadline has passed: the signal
                    # interrupts the late-receipt wait, not the initial poll.
                    await asyncio.sleep(0.6)
                child.send_signal(signal.SIGINT)
                assert await asyncio.wait_for(child.wait(), 5) == 0
            finally:
                if child.returncode is None:
                    child.kill()
                    await child.wait()

    asyncio.run(proxy())
