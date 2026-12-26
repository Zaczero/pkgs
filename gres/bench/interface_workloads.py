"""Synchronous and asynchronous application work for the interface comparison.

One fresh process runs one (driver, case) pair: `python interface_workloads.py DRIVER CASE`.
It prints one JSON record with a warm-up, three checked samples and, for single-row
reads, individual call latencies. `interfaces.py` collects and summarizes the records.

The collector reuses `workloads.py` for cases and drivers already covered there.
"""

import asyncio
import json
import os
import platform
import sys
import threading
from contextlib import AsyncExitStack, ExitStack, closing
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from time import perf_counter_ns

from workloads import DRIVERS, Station, file_sha256

ASYNC_DRIVERS = (*DRIVERS, 'psqlpy')
SYNC_POOL_DRIVERS = ('gres-sync', 'psycopg-sync')
SYNC_DRIVERS = (*SYNC_POOL_DRIVERS, 'psycopg2-sync', 'pg8000-sync')
ALL_DRIVERS = (*ASYNC_DRIVERS, *SYNC_DRIVERS)
SQLALCHEMY_DRIVERS = (*DRIVERS, *SYNC_DRIVERS)
# PSQLPy 0.13.1 did not consistently complete copy_records_to_table.
COPY_DRIVERS = (*DRIVERS, 'gres-sync', 'psycopg-sync')

# Cases whose original DRIVERS arms already exist in workloads.py.
SHARED_CASES = {
    'lookup': ALL_DRIVERS,
    'lookup-latency': ALL_DRIVERS,
    'prepared-lookup': ALL_DRIVERS,
    'large-fetch': ALL_DRIVERS,
    'repeated-insert': (*ASYNC_DRIVERS, *SYNC_POOL_DRIVERS, 'psycopg2-sync'),
    'row-copy': COPY_DRIVERS,
    'pool': (*ASYNC_DRIVERS, *SYNC_POOL_DRIVERS),
}
NEW_CASES = {
    'fetch-tuple': ALL_DRIVERS,
    'fetch-dict': ALL_DRIVERS,
    'fetch-dataclass': ALL_DRIVERS,
    'arrow-fetch': ALL_DRIVERS,
    'arrow-stream': (*DRIVERS, *SYNC_POOL_DRIVERS),
    'arrow-copy': COPY_DRIVERS,
    'sa-lookup': SQLALCHEMY_DRIVERS,
    'sa-fetch': SQLALCHEMY_DRIVERS,
    # Threads equal pool size, from BENCH_THREADS; only threaded interfaces take part.
    'pool-scale': SYNC_POOL_DRIVERS,
    'pool-scale-rows': SYNC_POOL_DRIVERS,
}
CASES = SHARED_CASES | NEW_CASES

FETCH_ROWS = 10_000
FETCH_REPEAT = 4
ARROW_ROWS = 262_144
COPY_ROWS = 65_536
BATCH = 8192

FETCH_SQL = (
    'SELECT i AS id, CASE WHEN i%7<>0 THEN $$station-$$||i END AS label,'
    f' i::float8/2048 AS longitude FROM generate_series(1,{FETCH_ROWS})i ORDER BY i'
)
ARROW_SQL = (
    'SELECT i::int8 AS id, CASE WHEN i%7<>0 THEN $$station-$$||i END AS label,'
    f' i::float8/2048 AS longitude FROM generate_series(1,{ARROW_ROWS})i ORDER BY i'
)


@dataclass(frozen=True, slots=True)
class Row:
    id: int
    label: str | None
    longitude: float


def label(i):
    return None if i % 7 == 0 else f'station-{i}'


def connection_options():
    if not Path(os.environ['PGHOST']).is_absolute():
        raise ValueError('PGHOST must be an absolute local PostgreSQL socket directory')
    return {
        'host': os.environ['PGHOST'],
        'port': int(os.environ['PGPORT']),
        'user': os.environ['PGUSER'],
    }


def pg8000_socket(opts):
    return f'{opts["host"]}/.s.PGSQL.{opts["port"]}'


SERVER_SQL = (
    "SELECT version(), current_setting('port'),"
    ' extract(epoch from pg_postmaster_start_time())::text, inet_client_addr() IS NULL'
)


def server_info(row):
    server, port, started, local = row
    if not local:
        raise ValueError('the comparison requires a local socket')
    return {'server': server, 'port': port, 'server_started': started}


def check(condition, what):
    if not condition:
        raise ValueError(f'result differs from the fixture: {what}')


def check_large_fetch(actual):
    check(
        len(actual) == 524288
        and all(
            type(r) is tuple
            and (r[1] is None or type(r[1]) is bytes)
            and r == (i, i.to_bytes(4, 'big') if i % 13 else None)
            for i, r in enumerate(actual, 1)
        ),
        'large-fetch',
    )


def station_fixture():
    indices = [1 + i * 7919 % 2048 for i in range(128)]
    return indices, [Station(i, {'ref': str(i)}, i / 2048) for i in indices]


STATION_SETUP = (
    "CREATE TEMP TABLE station AS SELECT i AS id, jsonb_build_object('ref',i::text) AS tags,"
    'i::float8/2048 AS longitude FROM generate_series(1,2048)i',
    'ALTER TABLE pg_temp.station ADD PRIMARY KEY(id)',
    'ANALYZE pg_temp.station',
)
LOOKUP_SQL = 'SELECT id,tags,longitude FROM pg_temp.station WHERE id='

COPY_COLUMNS = ('id', 'label', 'longitude')
COPY_SETUP = 'CREATE TEMP TABLE events(id bigint, label text, longitude float8)'
COPY_CHECK_SQL = 'SELECT id,label,longitude FROM pg_temp.events ORDER BY id'


def arrow_types():
    from arro3.core import DataType

    return DataType.int64(), DataType.large_string(), DataType.float64()


def arrow_batch(records):
    """Build a record batch from row sequences; the peer drivers have no Arrow output."""
    from arro3.core import Array, RecordBatch

    columns = [
        Array([r[n] for r in records], type=kind)
        for n, kind in enumerate(arrow_types())
    ]
    return RecordBatch.from_arrays(columns, names=list(COPY_COLUMNS))


def verify_arrow(batches, rows):
    """Compare every delivered value, outside the timer."""
    ids, labels, longitudes = [], [], []
    for batch in batches:
        check(tuple(batch.schema.names) == COPY_COLUMNS, 'arrow column names')
        check(
            tuple(batch.column(i).type for i in range(3)) == arrow_types(),
            'arrow column types',
        )
        ids += batch.column(0).to_pylist()
        labels += batch.column(1).to_pylist()
        longitudes += batch.column(2).to_pylist()
    check(ids == list(range(1, rows + 1)), 'arrow ids')
    check(labels == [label(i) for i in ids], 'arrow labels')
    check(longitudes == [i / 2048 for i in ids], 'arrow longitudes')


def copy_fixture(case):
    if case == 'repeated-insert':
        return [(i, None if i % 7 == 0 else f'event-{i}') for i in range(2048)]
    if case == 'row-copy':
        return [
            (i, None if i % 7 == 0 else f'event-{i}', [i, None, -i])
            for i in range(8192)
        ]
    return [(i, label(i), i / 2048) for i in range(1, COPY_ROWS + 1)]


def fetch_expected(case):
    rows = [(i, label(i), i / 2048) for i in range(1, FETCH_ROWS + 1)]
    if case == 'fetch-dict':
        return [dict(zip(COPY_COLUMNS, r, strict=True)) for r in rows]
    if case == 'fetch-dataclass':
        return [Row(*r) for r in rows]
    return rows


def sa_url(driver):
    from sqlalchemy import URL

    opts = connection_options()
    dialect = driver.removesuffix('-sync')
    return URL.create(
        f'postgresql+{dialect}',
        username=opts['user'],
        database=os.environ['PGDATABASE'],
        query={'unix_sock': pg8000_socket(opts)}
        if dialect == 'pg8000'
        else {'host': opts['host'], 'port': str(opts['port'])},
    )


def sa_statements():
    import sqlalchemy as sa

    station = sa.table(
        'station', sa.column('id'), sa.column('tags'), sa.column('longitude')
    )
    lookup = sa.select(station).where(
        station.c.id == sa.bindparam('key', type_=sa.Integer)
    )
    fetch = sa.text(FETCH_SQL.replace('$$', "'"))
    return sa, lookup, fetch


class Timer:
    """Run one warm-up and three timed samples, verifying each outside the timer."""

    def __init__(self):
        self.readings = []

    def add(self, start):
        self.readings.append(perf_counter_ns() - start)


def native_identity(driver):
    package = driver.removesuffix('-sync')
    if package == 'gres':
        import gres._lib as native
    elif package == 'asyncpg':
        import asyncpg.protocol.protocol as native
    elif package == 'psqlpy':
        import psqlpy._internal as native
    elif package == 'psycopg2':
        import psycopg2._psycopg as native

        package = 'psycopg2-binary'
    elif package == 'pg8000':
        from pg8000 import core

        return {
            'version': metadata.version(package),
            'module': core.__name__,
            'module_sha256': file_sha256(core.__file__),
        }
    else:
        from psycopg import pq

        if pq.__impl__ not in ('c', 'binary'):
            raise RuntimeError('the benchmark requires native Psycopg')
        native = sys.modules[pq.PGconn.__module__]
    identity = {
        'version': metadata.version(package),
        'module': native.__name__,
        'native_sha256': file_sha256(native.__file__),
    }
    if package == 'psycopg':
        identity['pq_impl'] = pq.__impl__
    return identity


# --- synchronous drivers ---------------------------------------------------


def sync_case(driver, case, stack, extra):
    """Return (run, verify, reset) for one synchronous arm."""
    gres_driver = driver == 'gres-sync'
    pg8000_driver = driver == 'pg8000-sync'
    psycopg2_driver = driver == 'psycopg2-sync'
    opts = connection_options()
    database = os.environ['PGDATABASE']
    if gres_driver:
        import gres
    elif pg8000_driver:
        import pg8000.native
    elif psycopg2_driver:
        import psycopg2
        from psycopg2.extras import execute_batch
    else:
        import psycopg
        from psycopg.rows import class_row, dict_row
        from psycopg_pool import ConnectionPool

    def reset():
        pass

    if case in ('pool', 'pool-scale', 'pool-scale-rows'):
        threads = int(os.environ.get('BENCH_THREADS', '16'))
        size = 4 if case == 'pool' else threads
        workers = 16 if case == 'pool' else threads
        requests = {'pool': 16, 'pool-scale': 2000, 'pool-scale-rows': 200}[case]
        sizes = {'min_size': size, 'max_size': size}
        rows_sql = (
            'SELECT i AS id, $$station$$ AS label, i::float8 AS longitude'
            ' FROM generate_series(1,200)i WHERE $1::int >= 0'
        )
        if gres_driver:
            pool = stack.enter_context(gres.SyncPool(**opts, dbname=database, **sizes))
            extra.update(server_info(pool.fetch_one(SERVER_SQL, row=tuple)))
            integer = gres.scalar(int)

            def read(key):
                if case == 'pool-scale-rows':
                    return len(pool.fetch_all(rows_sql, (key,), row=Row))
                return pool.fetch_one('SELECT $1::integer', (key,), row=integer)

        else:
            pool = stack.enter_context(
                ConnectionPool(
                    kwargs={**opts, 'dbname': database, 'autocommit': True},
                    open=False,
                    **sizes,
                )
            )
            pool.wait()
            with pool.connection() as db:
                extra.update(server_info(db.execute(SERVER_SQL).fetchone()))
            sql = rows_sql.replace('$1', '%s')

            def read(key):
                with pool.connection() as db, db.cursor(binary=True) as cursor:
                    if case == 'pool-scale-rows':
                        cursor.row_factory = class_row(Row)
                        cursor.execute(sql, (key,))
                        return len(cursor.fetchall())
                    cursor.execute('SELECT %s::integer', (key,))
                    return cursor.fetchone()[0]

        # Long-lived workers so samples do not include thread creation.
        start, done = threading.Barrier(workers + 1), threading.Barrier(workers + 1)
        results = [None] * workers
        stop = threading.Event()

        def worker(index):
            while True:
                start.wait()
                if stop.is_set():
                    return
                try:
                    results[index] = [
                        read(key)
                        for key in range(index * requests, (index + 1) * requests)
                    ]
                except BaseException as error:
                    results[index] = error
                done.wait()

        pool_threads = [
            threading.Thread(target=worker, args=(i,), daemon=True)
            for i in range(workers)
        ]
        for thread in pool_threads:
            thread.start()

        def shutdown():
            stop.set()
            start.wait()
            for thread in pool_threads:
                thread.join()

        stack.callback(shutdown)

        def run():
            start.wait()
            done.wait()
            for group in results:
                if isinstance(group, BaseException):
                    raise group
            return [value for group in results for value in group]

        total = workers * requests

        def verify(values):
            wanted = [200] * total if case == 'pool-scale-rows' else list(range(total))
            check(values == wanted, case)

        extra.update(items=total, threads=workers, pool_size=size)
        if not gres_driver:
            extra['pool_version'] = metadata.version('psycopg-pool')
        return run, verify, reset

    if case.startswith('sa-'):
        sa, lookup, fetch = sa_statements()
        engine = sa.create_engine(sa_url(driver))
        stack.callback(engine.dispose)
        con = stack.enter_context(engine.connect())
        extra.update(server_info(con.exec_driver_sql(SERVER_SQL).one()))
        for statement in STATION_SETUP:
            con.exec_driver_sql(statement)
        con.commit()
        keys, expected = station_fixture()
        if case == 'sa-lookup':

            def run():
                with con.begin():
                    return [con.execute(lookup, {'key': k}).one() for k in keys]

            def verify(rows):
                check([Station(*r) for r in rows] == expected, case)

            extra['items'] = len(keys)
        else:
            wanted = fetch_expected('fetch-tuple')

            def run():
                with con.begin():
                    return [con.execute(fetch).all() for _ in range(FETCH_REPEAT)]

            def verify(results):
                check(len(results) == FETCH_REPEAT, case)
                for rows in results:
                    check([tuple(r) for r in rows] == wanted, case)

            extra['items'] = FETCH_ROWS * FETCH_REPEAT
        extra['sqlalchemy'] = metadata.version('sqlalchemy')
        return run, verify, reset

    if gres_driver:
        db = stack.enter_context(gres.SyncConnection(**opts, dbname=database))
    elif pg8000_driver:
        db = stack.enter_context(
            closing(
                pg8000.native.Connection(
                    user=opts['user'], database=database, unix_sock=pg8000_socket(opts)
                )
            )
        )
    elif psycopg2_driver:
        db = stack.enter_context(closing(psycopg2.connect(**opts, dbname=database)))
        db.autocommit = True
    else:
        db = stack.enter_context(
            psycopg.connect(**opts, dbname=database, autocommit=True)
        )

    def execute(sql):
        if pg8000_driver:
            db.run(sql)
        elif psycopg2_driver:
            with db.cursor() as cursor:
                cursor.execute(sql)
        else:
            db.execute(sql)

    def rows(sql):
        if gres_driver:
            return db.fetch_all(sql, row=tuple)
        if pg8000_driver:
            return db.run(sql)
        if psycopg2_driver:
            with db.cursor() as cursor:
                cursor.execute(sql)
                return cursor.fetchall()
        with db.cursor(binary=True) as cursor:
            cursor.execute(sql)
            return cursor.fetchall()

    extra.update(server_info(rows(SERVER_SQL)[0]))
    if case in ('lookup', 'lookup-latency', 'prepared-lookup'):
        for statement in STATION_SETUP:
            execute(statement)
        keys, expected = station_fixture()
        if gres_driver:
            if case == 'prepared-lookup':
                query = stack.enter_context(db.prepare(LOOKUP_SQL + '$1', row=Station))

                def get(i):
                    return query.fetch_one((i,))

            else:

                def get(i):
                    return db.fetch_one(LOOKUP_SQL + '$1', (i,), row=Station)

        elif pg8000_driver:
            sql = LOOKUP_SQL + ':key'
            if case == 'prepared-lookup':
                query = stack.enter_context(closing(db.prepare(sql)))

                def get(i):
                    return Station(*query.run(key=i)[0])

            else:

                def get(i):
                    return Station(*db.run(sql, key=i)[0])

        elif psycopg2_driver:
            cursor = stack.enter_context(db.cursor())
            sql = LOOKUP_SQL + '%s'
            if case == 'prepared-lookup':
                cursor.execute('PREPARE station_lookup AS ' + LOOKUP_SQL + '$1')
                sql = 'EXECUTE station_lookup(%s)'

            def get(i):
                cursor.execute(sql, (i,))
                return Station(*cursor.fetchone())

        else:
            cursor = stack.enter_context(
                db.cursor(binary=True, row_factory=class_row(Station))
            )
            prepare = True if case == 'prepared-lookup' else None

            def get(i):
                cursor.execute(LOOKUP_SQL + '%s', (i,), prepare=prepare)
                return cursor.fetchone()

        def run():
            return [get(i) for i in keys]

        def verify(actual):
            check(actual == expected, case)

        extra['items'] = len(keys)
        if case == 'lookup-latency':
            extra['latency_probe'] = (get, keys, expected)
    elif case == 'large-fetch':
        sql = 'SELECT i,CASE WHEN i%13<>0 THEN int4send(i) END FROM generate_series(1,524288)i ORDER BY i'

        def run():
            if pg8000_driver:
                return [tuple(row) for row in rows(sql)]
            if psycopg2_driver:
                # Psycopg 2 returns memoryviews; the application needs owned bytes.
                return [(i, None if v is None else bytes(v)) for i, v in rows(sql)]
            return rows(sql)

        verify = check_large_fetch

        extra['items'] = 524288
    elif case.startswith('fetch-'):
        wanted = fetch_expected(case)
        sql = FETCH_SQL.replace('$$', "'")
        if gres_driver:
            target = {'fetch-tuple': tuple, 'fetch-dict': dict, 'fetch-dataclass': Row}[
                case
            ]

            def one():
                return db.fetch_all(sql, row=target)

        elif pg8000_driver or psycopg2_driver:

            def one():
                records = rows(sql)
                if case == 'fetch-dict':
                    return [dict(zip(COPY_COLUMNS, r, strict=True)) for r in records]
                if case == 'fetch-dataclass':
                    return [Row(*r) for r in records]
                return [tuple(r) for r in records] if pg8000_driver else records

        else:
            factory = {
                'fetch-tuple': None,
                'fetch-dict': dict_row,
                'fetch-dataclass': class_row(Row),
            }[case]
            kwargs = {} if factory is None else {'row_factory': factory}

            def one():
                with db.cursor(binary=True, **kwargs) as cursor:
                    cursor.execute(sql)
                    return cursor.fetchall()

        def run():
            return [one() for _ in range(FETCH_REPEAT)]

        def verify(results):
            check(len(results) == FETCH_REPEAT, case)
            for actual in results:
                check(actual == wanted, case)

        extra['items'] = FETCH_ROWS * FETCH_REPEAT
    elif case in ('arrow-fetch', 'arrow-stream'):
        from arro3.core import Table

        sql = ARROW_SQL.replace('$$', "'")
        if gres_driver and case == 'arrow-fetch':

            def run():
                return db.fetch_arrow(sql).to_batches()

        elif gres_driver:
            # The C stream interface is how Arrow consumers read a SyncArrowStream.
            def run():
                with db.stream_arrow(sql, fetch_size=BATCH) as stream:
                    return Table.from_arrow(stream).to_batches()

        elif case == 'arrow-fetch':

            def run():
                return [arrow_batch(rows(sql))]

        else:

            def run():
                batches = []
                with db.transaction(), db.cursor(name='export', binary=True) as cursor:
                    cursor.execute(sql)
                    while records := cursor.fetchmany(BATCH):
                        batches.append(arrow_batch(records))
                return batches

        def verify(batches):
            verify_arrow(batches, ARROW_ROWS)

        extra['items'] = ARROW_ROWS
    elif case in ('arrow-copy', 'row-copy', 'repeated-insert'):
        data = copy_fixture(case)
        if case == 'repeated-insert':
            execute('CREATE TEMP TABLE events(id int PRIMARY KEY, label text)')
            columns, types, check_sql = (
                ('id', 'label'),
                None,
                'SELECT id,label FROM pg_temp.events ORDER BY id',
            )
        elif case == 'row-copy':
            execute('CREATE TEMP TABLE events(id bigint, label text, related int[])')
            columns, types, check_sql = (
                ('id', 'label', 'related'),
                ['int8', 'text', 'int4[]'],
                'SELECT id,label,related FROM pg_temp.events ORDER BY id',
            )
        else:
            execute(COPY_SETUP)
            columns, types, check_sql = (
                COPY_COLUMNS,
                ['int8', 'text', 'float8'],
                COPY_CHECK_SQL,
            )
            batch = arrow_batch(data)

        def reset():
            execute('TRUNCATE pg_temp.events')

        def copy_rows(records):
            with (
                db.cursor() as cursor,
                cursor.copy('COPY pg_temp.events FROM STDIN (FORMAT binary)') as copy,
            ):
                copy.set_types(types)
                for record in records:
                    copy.write_row(record)

        def run():
            if psycopg2_driver:
                with db, db.cursor() as cursor:
                    execute_batch(
                        cursor,
                        'INSERT INTO pg_temp.events(id,label) VALUES (%s,%s)',
                        data,
                    )
                return
            with db.transaction() as tx:
                if case == 'repeated-insert':
                    if gres_driver:
                        tx.execute_many(
                            'INSERT INTO pg_temp.events(id,label) VALUES ($1,$2)', data
                        )
                    else:
                        with db.cursor() as cursor:
                            cursor.executemany(
                                'INSERT INTO pg_temp.events(id,label) VALUES (%s,%s)',
                                data,
                            )
                elif case == 'row-copy' and gres_driver:
                    tx.copy_from_rows(
                        gres.Identifier('pg_temp', 'events'), data, columns=columns
                    )
                elif case == 'row-copy':
                    copy_rows(data)
                elif gres_driver:
                    tx.copy_from_arrow(
                        gres.Identifier('pg_temp', 'events'), batch, columns=columns
                    )
                else:
                    # Psycopg has no Arrow input: the application converts columns to rows.
                    copy_rows(
                        zip(
                            *(batch.column(n).to_pylist() for n in range(3)),
                            strict=True,
                        )
                    )

        def verify(_):
            check(rows(check_sql) == data, case)

        extra['items'] = len(data)
    else:
        raise ValueError(f'unsupported synchronous case: {case}')
    return run, verify, reset


def sample_sync(driver, case):
    extra = {}
    with ExitStack() as stack:
        run, verify, reset = sync_case(driver, case, stack, extra)
        probe = extra.pop('latency_probe', None)
        timer = Timer()
        for _ in range(4):
            reset()
            start = perf_counter_ns()
            actual = run()
            timer.add(start)
            verify(actual)
            del actual
        if probe is not None:
            get, keys, expected = probe
            latencies = []
            for _ in range(3):
                for key, wanted in zip(keys, expected, strict=True):
                    start = perf_counter_ns()
                    value = get(key)
                    latencies.append(perf_counter_ns() - start)
                    check(value == wanted, case)
            extra['read_latency_ns'] = latencies
    return timer.readings, extra


# --- asynchronous drivers --------------------------------------------------


async def sample_async(driver, case):
    """Cases that workloads.py does not already cover."""
    opts = connection_options()
    database = os.environ['PGDATABASE']
    extra = {}
    async with AsyncExitStack() as stack:
        if case.startswith('sa-'):
            from sqlalchemy.ext.asyncio import create_async_engine

            _sa, lookup, fetch = sa_statements()
            engine = create_async_engine(sa_url(driver))
            stack.push_async_callback(engine.dispose)
            con = await stack.enter_async_context(engine.connect())
            extra.update(server_info((await con.exec_driver_sql(SERVER_SQL)).one()))
            for statement in STATION_SETUP:
                await con.exec_driver_sql(statement)
            await con.commit()
            keys, expected = station_fixture()
            if case == 'sa-fetch':
                wanted = fetch_expected('fetch-tuple')

            async def run():
                async with con.begin():
                    if case == 'sa-lookup':
                        return [
                            (await con.execute(lookup, {'key': k})).one() for k in keys
                        ]
                    return [
                        (await con.execute(fetch)).all() for _ in range(FETCH_REPEAT)
                    ]

            def verify(results):
                if case == 'sa-lookup':
                    check([Station(*r) for r in results] == expected, case)
                else:
                    check(len(results) == FETCH_REPEAT, case)
                    for rows in results:
                        check([tuple(r) for r in rows] == wanted, case)

            extra.update(
                items=len(keys) if case == 'sa-lookup' else FETCH_ROWS * FETCH_REPEAT,
                sqlalchemy=metadata.version('sqlalchemy'),
            )
            reset = None
        else:
            run, verify, reset = await _driver_case(
                driver, case, stack, opts, database, extra
            )
        readings = []
        for _ in range(4):
            if reset is not None:
                await reset()
            start = perf_counter_ns()
            actual = await run()
            readings.append(perf_counter_ns() - start)
            result = verify(actual)
            if asyncio.iscoroutine(result):
                await result
            del actual
        if probe := extra.pop('latency_probe', None):
            get, keys, expected = probe
            latencies = []
            for _ in range(3):
                for key, wanted in zip(keys, expected, strict=True):
                    start = perf_counter_ns()
                    value = await get(key)
                    latencies.append(perf_counter_ns() - start)
                    check(value == wanted, case)
            extra['read_latency_ns'] = latencies
    return readings, extra


async def psqlpy_case(db, case, stack, opts, extra):
    """PSQLPy counterparts of the shared asynchronous workloads."""
    import psqlpy

    reset = None
    if case in ('lookup', 'lookup-latency', 'prepared-lookup'):
        for statement in STATION_SETUP:
            await db.execute(statement)
        keys, expected = station_fixture()

        if case == 'prepared-lookup':
            # PreparedStatement.execute() cannot rebind the key. Prepare once,
            # then fetch_row(prepared=True) reuses the same session statement.
            sql = LOOKUP_SQL + '$1'
            await db.prepare(sql)

            async def get(i):
                return (await db.fetch_row(sql, (i,), prepared=True)).as_class(Station)

        else:

            async def get(i):
                return (await db.fetch_row(LOOKUP_SQL + '$1', (i,))).as_class(Station)

        async def run():
            return [await get(i) for i in keys]

        if case == 'lookup-latency':
            extra['latency_probe'] = get, keys, expected

    elif case == 'pool':
        pool = psqlpy.ConnectionPool(**opts, max_db_pool_size=4)
        stack.callback(pool.close)
        expected = list(range(256))

        async def read(key):
            async with pool.acquire() as connection:
                return await connection.fetch_val('SELECT $1::integer', (key,))

        async def requests(i):
            return [await read(key) for key in range(i * 16, (i + 1) * 16)]

        async def run():
            groups = await asyncio.gather(*(requests(i) for i in range(16)))
            return [v for group in groups for v in group]

    elif case == 'large-fetch':
        sql = 'SELECT i,CASE WHEN i%13<>0 THEN int4send(i) END FROM generate_series(1,524288)i ORDER BY i'

        async def run():
            return (await db.fetch(sql)).result(as_tuple=True)

        extra['items'] = 524288
        return run, check_large_fetch, reset
    elif case == 'repeated-insert':
        expected = copy_fixture(case)
        await db.execute('CREATE TEMP TABLE events(id int PRIMARY KEY, label text)')
        query = 'SELECT id,label FROM pg_temp.events ORDER BY id'

        async def run():
            async with db.transaction() as tx:
                await tx.execute_many(
                    'INSERT INTO pg_temp.events(id,label) VALUES ($1,$2)', expected
                )

        async def reset():
            await db.execute('TRUNCATE pg_temp.events')

        async def verify(_):
            check((await db.fetch(query)).result(as_tuple=True) == expected, case)

        extra['items'] = len(expected)
        return run, verify, reset

    def verify(actual):
        check(actual == expected, case)

    extra['items'] = len(expected)
    return run, verify, reset


async def _driver_case(driver, case, stack, opts, database, extra):
    reset = None
    if driver == 'gres':
        import gres

        db = await stack.enter_async_context(gres.Connection(**opts, dbname=database))

        async def rows(sql):
            return await db.fetch_all(sql, row=tuple)

    elif driver == 'asyncpg':
        import asyncpg

        db = await asyncpg.connect(**opts, database=database, ssl=False)
        stack.push_async_callback(db.close)

        async def rows(sql):
            return await db.fetch(sql)

    elif driver == 'psqlpy':
        import psqlpy

        options = {
            'username': opts['user'],
            'host': opts['host'],
            'port': opts['port'],
            'db_name': database,
        }
        db = await psqlpy.connect(**options)
        stack.callback(db.close)

        async def rows(sql):
            return (await db.fetch(sql)).result(as_tuple=True)

    else:
        import psycopg
        from psycopg.rows import class_row, dict_row

        db = await stack.enter_async_context(
            await psycopg.AsyncConnection.connect(
                **opts, dbname=database, autocommit=True
            )
        )

        async def rows(sql):
            async with db.cursor(binary=True) as cursor:
                await cursor.execute(sql)
                return await cursor.fetchall()

    extra.update(server_info((await rows(SERVER_SQL))[0]))
    if driver == 'psqlpy' and case in SHARED_CASES:
        return await psqlpy_case(db, case, stack, options, extra)
    if case.startswith('fetch-'):
        wanted = fetch_expected(case)
        sql = FETCH_SQL.replace('$$', "'")
        if driver == 'gres':
            target = {'fetch-tuple': tuple, 'fetch-dict': dict, 'fetch-dataclass': Row}[
                case
            ]

            async def one():
                return await db.fetch_all(sql, row=target)

        elif driver == 'psqlpy':

            async def one():
                result = await db.fetch(sql)
                if case == 'fetch-dataclass':
                    return result.as_class(Row)
                return result.result(as_tuple=case == 'fetch-tuple')

        elif driver == 'asyncpg':
            make = {
                'fetch-tuple': tuple,
                'fetch-dict': dict,
                'fetch-dataclass': lambda r: Row(*r),
            }[case]

            async def one():
                return [make(r) for r in await db.fetch(sql)]

        else:
            kwargs = {
                'fetch-tuple': {},
                'fetch-dict': {'row_factory': dict_row},
                'fetch-dataclass': {'row_factory': class_row(Row)},
            }[case]

            async def one():
                async with db.cursor(binary=True, **kwargs) as cursor:
                    await cursor.execute(sql)
                    return await cursor.fetchall()

        async def run():
            return [await one() for _ in range(FETCH_REPEAT)]

        def verify(results):
            check(len(results) == FETCH_REPEAT, case)
            for actual in results:
                check(actual == wanted, case)

        extra['items'] = FETCH_ROWS * FETCH_REPEAT
    elif case in ('arrow-fetch', 'arrow-stream'):
        sql = ARROW_SQL.replace('$$', "'")
        if driver == 'gres' and case == 'arrow-fetch':

            async def run():
                return (await db.fetch_arrow(sql)).to_batches()

        elif driver == 'gres':

            async def run():
                async with db.stream_arrow(sql, fetch_size=BATCH) as stream:
                    return [batch async for batch in stream]

        elif case == 'arrow-fetch':

            async def run():
                return [arrow_batch(await rows(sql))]

        elif driver == 'asyncpg':

            async def run():
                batches = []
                async with db.transaction():
                    cursor = await db.cursor(sql)
                    while records := await cursor.fetch(BATCH):
                        batches.append(arrow_batch(records))
                return batches

        else:

            async def run():
                batches = []
                async with (
                    db.transaction(),
                    db.cursor(name='export', binary=True) as cursor,
                ):
                    await cursor.execute(sql)
                    while records := await cursor.fetchmany(BATCH):
                        batches.append(arrow_batch(records))
                return batches

        def verify(batches):
            verify_arrow(batches, ARROW_ROWS)

        extra['items'] = ARROW_ROWS
    elif case == 'arrow-copy':
        data = copy_fixture(case)
        batch = arrow_batch(data)
        await db.execute(COPY_SETUP)

        async def reset():
            await db.execute('TRUNCATE pg_temp.events')

        def records():
            return zip(*(batch.column(n).to_pylist() for n in range(3)), strict=True)

        async def run():
            async with db.transaction() as tx:
                if driver == 'gres':
                    await tx.copy_from_arrow(
                        gres.Identifier('pg_temp', 'events'),
                        batch,
                        columns=COPY_COLUMNS,
                    )
                elif driver == 'asyncpg':
                    await db.copy_records_to_table(
                        'events',
                        schema_name='pg_temp',
                        records=records(),
                        columns=COPY_COLUMNS,
                    )
                else:
                    async with (
                        db.cursor() as cursor,
                        cursor.copy(
                            'COPY pg_temp.events FROM STDIN (FORMAT binary)'
                        ) as copy,
                    ):
                        copy.set_types(['int8', 'text', 'float8'])
                        for record in records():
                            await copy.write_row(record)

        async def verify(_):
            check([tuple(r) for r in await rows(COPY_CHECK_SQL)] == data, case)

        extra['items'] = len(data)
    else:
        raise ValueError(f'workloads.py owns the asynchronous {case} arm')
    return run, verify, reset


def sample(driver, case):
    if case not in CASES or driver not in CASES[case]:
        raise ValueError(f'unsupported driver or workload: {driver}, {case}')
    if driver in SYNC_DRIVERS:
        readings, extra = sample_sync(driver, case)
    else:
        readings, extra = asyncio.run(sample_async(driver, case))
    return dict(
        case=case,
        driver=driver,
        **native_identity(driver),
        python=sys.version,
        gil=getattr(sys, '_is_gil_enabled', lambda: True)(),
        machine=platform.platform(),
        warmup_ns=readings[0],
        elapsed_ns=readings[1:],
        **extra,
    )


if __name__ == '__main__':
    print(json.dumps(sample(*sys.argv[1:])))
