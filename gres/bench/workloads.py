"""Matched application results for installed drivers on one local PostgreSQL server."""

import asyncio
import hashlib
import json
import os
import platform
import resource
import struct
import sys
from contextlib import AsyncExitStack
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from time import perf_counter_ns
from uuid import UUID

DEPLOYMENTS = ('reservation-direct', 'reservation-pgbouncer')
DRIVERS = ('gres', 'asyncpg', 'psycopg')
CASES = (
    'lookup',
    'uuid-lookup',
    'uncached-lookup',
    'prepared-lookup',
    'pool',
    'large-fetch',
    'repeated-insert',
    'row-copy',
    'spatial-export',
    'geoarrow',
)


def file_sha256(path):
    with Path(path).open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def resident_kib(field):
    for line in Path('/proc/self/status').read_text().splitlines():
        if line.startswith(field + ':'):
            value, unit = line.split()[1:]
            if unit == 'kB':
                return int(value)
    raise ValueError(f'missing Linux resident memory field: {field}')


@dataclass(frozen=True, slots=True)
class Station:
    id: int
    tags: dict[str, str]
    longitude: float


async def sample(driver: str, case: str):
    """One fresh process, session-private fixture, one warm-up, three checked samples."""
    if driver not in DRIVERS or case not in (*CASES, *DEPLOYMENTS, 'lookup-latency'):
        raise ValueError(f'unknown driver or workload: {driver}, {case}')
    host = os.environ['PGHOST']
    if not Path(host).is_absolute():
        raise ValueError('PGHOST must be an absolute local PostgreSQL socket directory')
    opts = {
        'host': host,
        'port': int(os.environ['PGPORT']),
        'user': os.environ['PGUSER'],
    }
    database = os.environ['PGDATABASE']
    async with AsyncExitStack() as stack:
        if driver == 'gres':
            import gres
            import gres._lib as native

            db = await stack.enter_async_context(
                gres.Connection(
                    **opts,
                    dbname=database,
                    **({'auto_prepare': False} if case == 'uncached-lookup' else {}),
                )
            )

            async def rows(sql):
                return await db.fetch_all(sql, row=tuple)

        elif driver == 'asyncpg':
            import asyncpg
            import asyncpg.protocol.protocol as native

            db = await asyncpg.connect(
                **opts,
                database=database,
                ssl=False,
                **({'statement_cache_size': 0} if case == 'uncached-lookup' else {}),
            )
            stack.push_async_callback(db.close)

            async def rows(sql):
                return [tuple(record) for record in await db.fetch(sql)]

        else:
            import psycopg
            from psycopg import pq
            from psycopg.rows import class_row

            if pq.__impl__ not in ('c', 'binary'):
                raise RuntimeError('the benchmark requires native Psycopg')
            native = sys.modules[pq.PGconn.__module__]
            db = await stack.enter_async_context(
                await psycopg.AsyncConnection.connect(
                    **opts, dbname=database, autocommit=True
                )
            )

            async def rows(sql):
                async with db.cursor(binary=True) as cursor:
                    await cursor.execute(sql)
                    return await cursor.fetchall()

        server, port, started, transport = (
            await rows(
                "SELECT version(), current_setting('port'), extract(epoch from pg_postmaster_start_time())::text, inet_client_addr() IS NULL"
            )
        )[0]
        if not transport:
            raise RuntimeError('the comparison requires a local socket')
        fixture = {}
        if case in ('geoarrow', 'spatial-export'):
            fixture['postgis'] = (await rows('SELECT postgis_full_version()'))[0][0]
        if case in (
            'lookup',
            'lookup-latency',
            'uuid-lookup',
            'uncached-lookup',
            'prepared-lookup',
        ):
            await db.execute(
                "CREATE TEMP TABLE station AS SELECT i AS id, jsonb_build_object('ref',i::text) AS tags,i::float8/2048 AS longitude FROM generate_series(1,2048)i"
            )
            key_column = 'id'
            if case == 'uuid-lookup':
                await db.execute(
                    "ALTER TABLE pg_temp.station ADD COLUMN station_uuid uuid GENERATED ALWAYS AS (lpad(to_hex(id),32,'0')::uuid) STORED"
                )
                key_column = 'station_uuid'
            await db.execute(
                f'ALTER TABLE pg_temp.station ADD PRIMARY KEY({key_column})'
            )
            await db.execute('ANALYZE pg_temp.station')
            sql = f'SELECT id,tags,longitude FROM pg_temp.station WHERE {key_column}='
            indices = [1 + i * 7919 % 2048 for i in range(128)]
            expected = [Station(i, {'ref': str(i)}, i / 2048) for i in indices]
            keys = [UUID(int=i) for i in indices] if case == 'uuid-lookup' else indices
            if driver == 'gres':
                if case == 'prepared-lookup':
                    query = await stack.enter_async_context(
                        db.prepare(sql + '$1', row=Station)
                    )

                    async def get(i):
                        return await query.fetch_one((i,))

                else:

                    async def get(i):
                        return await db.fetch_one(sql + '$1', (i,), row=Station)

            elif driver == 'asyncpg':
                if case == 'prepared-lookup':
                    fetch = (await db.prepare(sql + '$1')).fetchrow

                    async def record(i):
                        return await fetch(i)

                else:

                    async def record(i):
                        return await db.fetchrow(sql + '$1', i)

                async def get(i):
                    r = await record(i)
                    return Station(r[0], json.loads(r[1]), r[2])

            else:
                cur = await stack.enter_async_context(
                    db.cursor(binary=True, row_factory=class_row(Station))
                )
                prepare = {'prepared-lookup': True, 'uncached-lookup': False}.get(case)

                async def get(i):
                    await cur.execute(sql + '%s', (i,), prepare=prepare)
                    return await cur.fetchone()

            async def run():
                return [await get(i) for i in keys]

        elif case in DEPLOYMENTS:
            import reservations

            settings = (
                await rows(
                    "SELECT current_setting('fsync'),current_setting('synchronous_commit'),current_setting('full_page_writes')"
                )
            )[0]
            if settings != ('on', 'on', 'on'):
                raise ValueError('reservation workload requires durable commits')
            fixture['durability'] = settings
            run, verify = await reservations.prepare(
                driver, stack, opts, database, db, rows, case == 'reservation-pgbouncer'
            )
            expected = range(128)
            if driver == 'psycopg':
                fixture['pool_version'] = metadata.version('psycopg-pool')
        elif case == 'pool':
            import pooled

            run, expected = await pooled.prepare(driver, stack, opts, database)
            if driver == 'psycopg':
                fixture['pool_version'] = metadata.version('psycopg-pool')
        elif case == 'large-fetch':
            expected = range(1, 524289)
            sql = 'SELECT i,CASE WHEN i%13<>0 THEN int4send(i) END FROM generate_series(1,524288)i ORDER BY i'

            async def run():
                return await rows(sql)

        elif case == 'repeated-insert':
            await db.execute('CREATE TEMP TABLE events(id int PRIMARY KEY, label text)')
            expected = [(i, None if i % 7 == 0 else f'event-{i}') for i in range(2048)]
            sql = 'INSERT INTO pg_temp.events(id,label) VALUES ($1,$2)'

            async def run():
                async with db.transaction() as tx:
                    if driver == 'gres':
                        await tx.execute_many(sql, expected)
                    elif driver == 'asyncpg':
                        await db.executemany(sql, expected)
                    else:
                        async with db.cursor() as cur:
                            await cur.executemany(
                                'INSERT INTO pg_temp.events(id,label) VALUES (%s,%s)',
                                expected,
                            )

        elif case == 'row-copy':
            await db.execute(
                'CREATE TEMP TABLE events(id bigint, label text, related int[])'
            )
            expected = [
                (i, None if i % 7 == 0 else f'event-{i}', [i, None, -i])
                for i in range(8192)
            ]

            async def run():
                async with db.transaction() as tx:
                    if driver == 'gres':
                        await tx.copy_from_rows(
                            gres.Identifier('pg_temp', 'events'),
                            expected,
                            columns=('id', 'label', 'related'),
                        )
                    elif driver == 'asyncpg':
                        await db.copy_records_to_table(
                            'events',
                            schema_name='pg_temp',
                            records=expected,
                            columns=('id', 'label', 'related'),
                        )
                    else:
                        async with (
                            db.cursor() as cur,
                            cur.copy(
                                'COPY pg_temp.events FROM STDIN (FORMAT binary)'
                            ) as cp,
                        ):
                            cp.set_types(['int8', 'text', 'int4[]'])
                            for row in expected:
                                await cp.write_row(row)

        elif case == 'geoarrow':
            import gometry._lib as geometry
            from geoarrow import prepare

            run, unpack, expected = await prepare(driver, db)
            fixture.update(
                gometry=metadata.version('gometry'),
                gometry_sha256=file_sha256(geometry.__file__),
                arro3=metadata.version('arro3-core'),
            )
        else:
            await db.execute(
                'CREATE TEMP TABLE points AS SELECT i AS id,CASE WHEN i%13<>0 THEN ST_SetSRID(ST_Point(i/8192.0,-i/8192.0),4326) END AS p FROM generate_series(1,8192)i'
            )
            # EWKB XDR: byte order, Point with SRID flag, SRID, longitude, latitude.
            expected = [
                (
                    i,
                    None
                    if i % 13 == 0
                    else struct.pack(
                        '>BIIdd', 0, 0x20000001, 4326, i / 8192, -i / 8192
                    ),
                )
                for i in range(1, 8193)
            ]
            sql = "SELECT id,ST_AsEWKB(p,'XDR') AS ewkb FROM pg_temp.points ORDER BY id"

            async def run():
                return await rows(sql)

        readings = []
        resources = []
        for iteration in range(4):
            if case in ('repeated-insert', 'row-copy'):
                await db.execute('TRUNCATE pg_temp.events')
            measure_memory = (
                case == 'large-fetch' and iteration == 0 and sys.platform == 'linux'
            )
            if measure_memory:
                try:
                    Path('/proc/self/clear_refs').write_text('5\n')
                except OSError:
                    measure_memory = False
                else:
                    fixture['start_rss_kib'] = resident_kib('VmRSS')
            before = resource.getrusage(resource.RUSAGE_SELF)
            start = perf_counter_ns()
            actual = await run()
            elapsed = perf_counter_ns() - start
            after = resource.getrusage(resource.RUSAGE_SELF)
            if measure_memory:
                fixture['peak_rss_kib'] = resident_kib('VmHWM')
            resources.append({
                'user_s': after.ru_utime - before.ru_utime,
                'system_s': after.ru_stime - before.ru_stime,
                'voluntary_switches': after.ru_nvcsw - before.ru_nvcsw,
                'involuntary_switches': after.ru_nivcsw - before.ru_nivcsw,
            })
            if case == 'repeated-insert':
                actual = await rows('SELECT id,label FROM pg_temp.events ORDER BY id')
            elif case == 'row-copy':
                actual = await rows(
                    'SELECT id,label,related FROM pg_temp.events ORDER BY id'
                )
            elif case == 'geoarrow':
                actual = unpack(actual)
            if case in DEPLOYMENTS:
                await verify(iteration, actual)
                correct = True
            elif case == 'large-fetch':
                correct = len(actual) == len(expected) and all(
                    type(row) is tuple
                    and row == (i, i.to_bytes(4, 'big') if i % 13 else None)
                    for i, row in zip(expected, actual, strict=True)
                )
            else:
                correct = actual == expected
            if not correct:
                raise ValueError(
                    f'{driver} {case}: result differs from the complete ordered fixture'
                )
            del actual
            readings.append(elapsed)
        if case == 'lookup-latency':
            # Sample individual await boundaries separately from the uninstrumented batch.
            latencies = []
            for _ in range(3):
                for key, wanted in zip(keys, expected, strict=True):
                    start = perf_counter_ns()
                    value = await get(key)
                    elapsed = perf_counter_ns() - start
                    if value != wanted:
                        raise ValueError(f'{driver} lookup: unexpected typed row')
                    latencies.append(elapsed)
            fixture['read_latency_ns'] = latencies
        return dict(
            case=case,
            driver=driver,
            version=metadata.version(driver),
            module=native.__name__,
            native_sha256=file_sha256(native.__file__),
            python=sys.version,
            gil=getattr(sys, '_is_gil_enabled', lambda: True)(),
            machine=platform.platform(),
            server=server,
            port=port,
            server_started=started,
            items=len(expected),
            warmup_ns=readings[0],
            elapsed_ns=readings[1:],
            client_resources=resources[1:],
            **fixture,
        )


if __name__ == '__main__':
    print(json.dumps(asyncio.run(sample(*sys.argv[1:]))))
