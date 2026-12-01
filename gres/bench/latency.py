"""Measure user-visible Gres operation boundaries on a disposable, socket-local database."""

import asyncio
import json
import os
import sys
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from statistics import median, quantiles
from time import perf_counter_ns

from arro3.core import Array, DataType, RecordBatch
from gres import Connection, Pool, scalar


async def measure():
    if not __debug__:
        raise RuntimeError('latency sampling requires enabled correctness assertions')
    if not Path(os.environ['PGHOST']).is_absolute():
        raise ValueError('set PGHOST to an absolute Unix socket directory')
    samples = defaultdict(list)

    @contextmanager
    def phase(name):
        start = perf_counter_ns()
        try:
            yield
        finally:
            samples[name].append(perf_counter_ns() - start)

    for _ in range(32):
        db = Connection()
        with phase('connection.open'):
            await db.open()
        with phase('connection.first_read'):
            assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1
        with phase('connection.close'):
            await db.aclose()
    batch = RecordBatch.from_arrays(
        [Array(list(range(256)), type=DataType.int32())], names=['n']
    )
    async with Connection() as db:
        await db.execute('CREATE TEMP TABLE stage(n integer)')
        for i in range(128):
            with phase('execute'):
                assert (await db.execute('SELECT 1')).tag == 'SELECT 1'
            with phase('fetch_optional.empty'):
                assert await db.fetch_optional('SELECT 1 WHERE false') is None
            tx = db.transaction()
            with phase('transaction.begin'):
                await tx.__aenter__()  # ruff: ignore[unnecessary-dunder-call] - measure entry independently of release.
            sp = tx.savepoint()
            with phase('savepoint.begin'):
                await sp.__aenter__()  # ruff: ignore[unnecessary-dunder-call] - measure entry independently of release.
            with phase('fetch_one.bound'):
                assert await sp.fetch_one('SELECT $1::int', (i,), row=scalar(int)) == i
            with phase('savepoint.release'):
                await sp.__aexit__(None, None, None)
            with phase('execute_many.16'):
                assert (
                    await tx.execute_many(
                        'INSERT INTO stage VALUES ($1)', [(j,) for j in range(16)]
                    )
                ).commands == 16
            if i % 2:
                with phase('transaction.rollback'):
                    await tx.rollback()
                await tx.__aexit__(None, None, None)
            else:
                with phase('transaction.commit'):
                    await tx.__aexit__(None, None, None)
            await db.execute('TRUNCATE pg_temp.stage')
            with phase('copy_from_arrow.256'):
                assert (
                    await db.copy_from_arrow('stage', batch, columns=('n',))
                ).row_count == 256
            with phase('copy_in.1'):
                assert (
                    await db.copy_in('COPY stage FROM STDIN', [b'256\n'])
                ).row_count == 1
            with phase('copy_out.257'):
                async with db.copy_out(
                    'COPY (SELECT n FROM stage ORDER BY n) TO STDOUT'
                ) as chunks:
                    data = b''.join([chunk async for chunk in chunks])
            assert [int(n) for n in data.splitlines()] == list(range(257))
            for kind in ('rows', 'arrow'):
                ctx = (
                    db.stream('SELECT n FROM stage ORDER BY n', row=scalar(int))
                    if kind == 'rows'
                    else db.stream_arrow('SELECT n FROM stage ORDER BY n')
                )
                with phase(f'{kind}.first_from_entry'):
                    stream = await ctx.__aenter__()  # ruff: ignore[unnecessary-dunder-call] - measure entry independently of release.
                    first = await anext(stream)
                with phase(f'{kind}.consume_remaining'):
                    tail = [item async for item in stream]
                with phase(f'{kind}.close'):
                    await ctx.__aexit__(None, None, None)
                records = [first, *tail]
                actual = (
                    records
                    if kind == 'rows'
                    else [n for item in records for n in item.column(0).to_pylist()]
                )
                assert actual == list(range(257))
            await db.execute('TRUNCATE pg_temp.stage')
    async with Pool(min_size=4, max_size=4) as pool:

        async def client(offset):
            for j in range(32):
                ctx = pool.connection()
                with phase('pool.contended.checkout'):
                    db = await ctx.__aenter__()  # ruff: ignore[unnecessary-dunder-call] - measure entry independently of release.
                try:
                    with phase('pool.contended.read'):
                        value = await db.fetch_one(
                            'SELECT $1::int', (offset + j,), row=scalar(int)
                        )
                    assert value == offset + j
                finally:
                    with phase('pool.contended.reset_release'):
                        await ctx.__aexit__(None, None, None)

        await asyncio.gather(*(client(i * 32) for i in range(32)))
        assert pool.stats.idle == 4 and pool.stats.pending_cleanup == 0
    # A real lock wait witnesses dispatch; cancelling a task merely scheduled
    # to run would not exercise PostgreSQL cancellation or physical retirement.
    async with Pool(max_size=1, max_waiters=1) as pool, Connection() as monitor:
        async with monitor.transaction() as guard:
            key = await guard.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            await guard.execute('SELECT pg_advisory_xact_lock($1::bigint)', (key,))
            for _ in range(24):
                async with pool.connection() as lease:
                    pid = await lease.fetch_one(
                        'SELECT pg_backend_pid()', row=scalar(int)
                    )
                    blocked = asyncio.create_task(
                        lease.execute(
                            'SELECT pg_advisory_xact_lock($1::bigint)', (key,)
                        )
                    )
                    async with asyncio.timeout(3):
                        while not await guard.fetch_one(
                            'SELECT $2::integer = ANY(pg_blocking_pids($1))',
                            (pid, key),
                            row=scalar(bool),
                        ):
                            pass  # Each lock-status query already yields to the server.
                    with phase('cancel.inflight_to_caller'):
                        blocked.cancel()
                        try:
                            await blocked
                        except asyncio.CancelledError:
                            pass
                        else:
                            raise AssertionError(
                                'cancelled blocked statement returned normally'
                            )
                with phase('cancel.replacement_read'):
                    replacement = await pool.fetch_one(
                        'SELECT pg_backend_pid()', row=scalar(int)
                    )
                assert replacement != pid
                async with asyncio.timeout(3):
                    while await guard.fetch_one(
                        'SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid=$1)',
                        (pid,),
                        row=scalar(bool),
                    ):
                        await guard.execute('SELECT pg_stat_clear_snapshot()')
        async with Connection() as sender, pool.listen('gres_bench_latency') as events:
            for i in range(64):
                with phase('notify.send_to_delivery'):
                    await sender.execute(
                        "SELECT pg_notify('gres_bench_latency',$1)", (str(i),)
                    )
                    notice = await anext(events)
                assert notice.payload == str(i)
    return samples


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('usage: python latency.py NEW_OUTPUT.json')
    with Path(sys.argv[1]).open('x') as target:
        readings = asyncio.run(asyncio.wait_for(measure(), 120))
        json.dump(readings, target)
    print(
        'Operation                                 N   median us      p95 us      max us'
    )
    for key, values in readings.items():
        print(
            f'{key:38} {len(values):4d} {median(values) / 1000:11.1f} {quantiles(values, n=20, method="inclusive")[-1] / 1000:11.1f} {max(values) / 1000:11.1f}'
        )
