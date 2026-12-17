"""Statement identity and lease release across real transaction-pooler backend switches."""

from __future__ import annotations

import asyncio
import shutil
import socket
import subprocess
import time
from dataclasses import replace
from decimal import Decimal
from typing import TYPE_CHECKING

import pytest
from gres import (
    Connection,
    Decoding,
    EwkbGeometry,
    Identifier,
    Literal,
    PgValue,
    Pool,
    cast,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path
    from typing import Any, LiteralString

    from conftest import Postgres, RecordedMetrics


@pytest.fixture(params=[0, 16])
def proxy(
    postgres: Postgres, tmp_path: Path, request: pytest.FixtureRequest
) -> Iterator[tuple[Postgres, bool]]:
    binary = shutil.which('pgbouncer')
    if not binary:
        pytest.skip('PgBouncer executable required for proxy integration tests')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    auth = tmp_path / 'users.txt'
    auth.write_text(f'"gres_test" "{postgres.password}"\n')
    config = tmp_path / 'pgbouncer.ini'
    config.write_text(f"""[databases]
postgres = host=127.0.0.1 port={postgres.port} dbname=postgres
[pgbouncer]
listen_addr=127.0.0.1
listen_port={port}
unix_socket_dir=
auth_type=scram-sha-256
auth_file={auth}
pool_mode=transaction
max_prepared_statements={request.param}
default_pool_size=2
""")
    with (
        (tmp_path / 'pgbouncer.log').open('w+') as log,
        subprocess.Popen([binary, str(config)], stdout=log, stderr=log) as proc,
    ):
        try:
            until = time.monotonic() + 5
            while True:
                try:
                    with socket.create_connection(('127.0.0.1', port), timeout=0.25):
                        break
                except OSError:
                    if proc.poll() is not None or time.monotonic() >= until:
                        log.seek(0)
                        pytest.fail(log.read())
                    time.sleep(0.02)
            # The flag says whether PgBouncer tracks prepared statements. Untracked
            # runs leave auto_prepare unset to exercise the transaction-pooling default.
            yield replace(postgres, port=port), request.param > 0
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)


def test_backend_reassignment(proxy: tuple[Postgres, bool]) -> None:
    endpoint, tracked = proxy

    def connect(port: int) -> Connection:
        return Connection(
            host='127.0.0.1',
            port=port,
            user='gres_test',
            dbname='postgres',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=tracked or None,
        )

    async def run() -> None:
        armed = False
        described = False
        witness: bytes | None = None
        initial = 0
        pid = 'SELECT pg_backend_pid()'
        async with connect(endpoint.port) as contender, connect(endpoint.port) as spare:

            async def arrange(
                setup: LiteralString | None = None,
                *,
                alternate: LiteralString | None = None,
                target: bytes | None = None,
            ) -> None:
                nonlocal initial, armed, described, witness
                witness = target
                # Keep the alternate backend occupied until the app has described the
                # target. Never depend on the proxy's idle backend selection order.
                await spare.execute('BEGIN')
                if alternate is not None:
                    await spare.execute(alternate)
                await contender.execute('BEGIN')
                if setup is not None:
                    await contender.execute(setup)
                initial = await contender.fetch_one(pid, row=scalar(int))
                await contender.execute('COMMIT')
                armed, described = True, False

            async def occupy(tag: bytes, body: bytes) -> tuple[bool, bool]:
                nonlocal armed, described
                if armed and tag == b'T' and (witness is None or witness in body):
                    described = True
                if armed and described and tag == b'Z':
                    # A tracked-statement eviction also emits ReadyForQuery, but it
                    # has no RowDescription and does not finish target admission.
                    armed = False
                    await contender.execute('BEGIN')
                    assert await contender.fetch_one(pid, row=scalar(int)) == initial
                    await spare.execute('COMMIT')
                return True, True

            async with endpoint.intercept_port(occupy) as port, connect(port) as client:
                await arrange()
                other = await client.fetch_one(
                    'SELECT pg_backend_pid(), $1',
                    [cast(73, Identifier('pg_catalog', 'int4'))],
                    row=tuple,
                )
                # The native scalar path keeps the described backend through Execute.
                assert not armed and other == (initial, 73)
                await contender.execute('ROLLBACK')
                # An opaque parameter and result also need catalog discovery between
                # Describe and Execute; both formats must survive backend reassignment.
                await arrange()
                snapshot = PgValue('1:2:', type=Identifier('pg_catalog', 'pg_snapshot'))
                other = await client.fetch_one(
                    'SELECT pg_backend_pid(), $1::pg_snapshot, $2::int',
                    (snapshot, 91),
                    row=tuple,
                )
                assert not armed and other[0] != initial and other[1:] == (snapshot, 91)
                await contender.execute('ROLLBACK')
                # Unqualified SQL can resolve to different valid types on the new backend.
                # If Gres merely re-parses and executes, INSERT has effects before a decoding error.
                await arrange(
                    'CREATE TABLE shadow_target(n int); CREATE TEMP TABLE shadow_target(n text)'
                )
                try:
                    with pytest.raises(errors.QueryShapeError) as changed:
                        await client.fetch_one(
                            'INSERT INTO shadow_target(n) SELECT NULL WHERE $1::numeric=1 RETURNING n',
                            (Decimal(1),),
                            row=tuple,
                        )
                    assert not armed and changed.value.dispatch_state == 'not_sent'
                    assert (
                        await client.fetch_one(
                            'SELECT count(*) FROM public.shadow_target', row=scalar(int)
                        )
                        == 0
                    )
                    assert (
                        await contender.fetch_one(
                            'SELECT count(*) FROM pg_temp.shadow_target',
                            row=scalar(int),
                        )
                        == 0
                    )
                finally:
                    await contender.execute('ROLLBACK; DROP TABLE public.shadow_target')

                # A conversion learned inside a transaction must not bind on a
                # new idle backend after Sync released the described session.
                async with client.transaction() as tx:
                    assert await tx.fetch_one("SELECT '42' AS n", row=scalar(int)) == 42
                await arrange(
                    'CREATE TABLE plan_target(n int); CREATE TEMP TABLE plan_target(n text)'
                )
                try:
                    with pytest.raises(errors.QueryShapeError) as changed:
                        await client.fetch_one(
                            "INSERT INTO plan_target VALUES ('7') RETURNING n",
                            row=scalar(int),
                        )
                    assert not armed and changed.value.dispatch_state == 'not_sent'
                    assert (
                        await client.fetch_one(
                            'SELECT count(*) FROM public.plan_target', row=scalar(int)
                        )
                        == 0
                    )
                    assert (
                        await contender.fetch_one(
                            'SELECT count(*) FROM pg_temp.plan_target', row=scalar(int)
                        )
                        == 0
                    )
                finally:
                    await contender.execute('ROLLBACK; DROP TABLE public.plan_target')

                # Both type expressions describe bytea storage and the INSERT returns no
                # columns. Only the declared domain OID reveals this backend switch.
                await arrange(
                    'CREATE DOMAIN public.shadow_literal AS bytea; CREATE DOMAIN pg_temp.shadow_literal AS bytea; CREATE TABLE literal_sink(payload bytea)'
                )
                try:
                    with pytest.raises(errors.QueryShapeError) as mismatch:
                        await client.execute(
                            'INSERT INTO literal_sink VALUES ($payload)',
                            {'payload': Literal(b'abc', type='shadow_literal')},
                        )
                    assert not armed and mismatch.value.dispatch_state == 'not_sent'
                    assert (
                        await client.fetch_one(
                            'SELECT count(*) FROM literal_sink', row=scalar(int)
                        )
                        == 0
                    )
                finally:
                    await contender.execute(
                        'ROLLBACK; DROP TABLE literal_sink; DROP DOMAIN public.shadow_literal'
                    )

                if await client.fetch_one(
                    "SELECT current_setting('array_nulls',true) IS NOT NULL",
                    row=scalar(bool),
                ):
                    # Switch only after admission of the real INSERT, not at a type probe.
                    await arrange(
                        'CREATE TABLE null_witness(a text[])',
                        alternate='SET SESSION array_nulls=off',
                        target=b'array_write_result',
                    )
                    try:
                        with pytest.raises(
                            errors.EncodingError, match='array_nulls'
                        ) as disabled:
                            await client.fetch_one(
                                'INSERT INTO null_witness VALUES ($a) RETURNING a AS array_write_result',
                                {'a': Literal([None, 'NULL'], type='text[]')},
                                row=tuple,
                            )
                        assert not armed and disabled.value.dispatch_state == 'not_sent'
                        assert (
                            await client.fetch_one(
                                'SELECT count(*) FROM null_witness', row=scalar(int)
                            )
                            == 0
                        )
                    finally:
                        await client.execute(
                            'RESET array_nulls; DROP TABLE null_witness'
                        )
                        await contender.execute('ROLLBACK')

                async with client.copy_out('COPY (SELECT 731) TO STDOUT') as chunks:
                    assert b''.join([part async for part in chunks]) == b'731\n'

    asyncio.run(run())


def test_named_statement_reuse(
    proxy: tuple[Postgres, bool], recorded_metrics: RecordedMetrics
) -> None:
    """One effect per successful call; no Parse on a warm hit, no retry if tracking is absent."""
    endpoint, deployed = proxy

    def connect(port: int, *, tracked: bool) -> Connection:
        return Connection(
            host='127.0.0.1',
            port=port,
            dbname='postgres',
            user='gres_test',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=tracked,
            meter_provider=recorded_metrics.provider if tracked else None,
        )

    async def run() -> None:
        parses = 0

        async def count_parse(tag: bytes, _body: bytes) -> tuple[bool, bool]:
            nonlocal parses
            parses += tag == b'1'
            return True, True

        async with (
            connect(endpoint.port, tracked=False) as holder,
            endpoint.intercept_port(count_parse) as port,
            connect(port, tracked=True) as app,
        ):
            parses = 0  # Count the user statement, not opening verification.
            await holder.execute('CREATE TABLE named_writes(n int)')
            write = 'INSERT INTO named_writes VALUES ($1) RETURNING pg_backend_pid()'
            try:
                first = await app.fetch_one(write, (1,), row=scalar(int))
                assert parses == 1
                async with holder.transaction() as tx:
                    assert (
                        await tx.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                        == first
                    )
                    if deployed:
                        assert (
                            await app.fetch_one(write, (2,), row=scalar(int)) != first
                        )
                    else:
                        with pytest.raises(errors.ServerError) as missing:
                            await app.fetch_one(write, (2,), row=scalar(int))
                        assert missing.value.sqlstate == '26000'
                        assert missing.value.dispatch_state == 'not_sent'
                    assert parses == 1
                expected = [1, 2] if deployed else [1]
                assert (
                    await holder.fetch_all(
                        'SELECT n FROM named_writes ORDER BY n', row=scalar(int)
                    )
                    == expected
                )
            finally:
                await holder.execute('DROP TABLE named_writes')

    asyncio.run(run())
    assert recorded_metrics.counts(
        'gres.statement_cache.events', 'gres.cache.event'
    ) == {
        'miss': 1,
        ('hit' if deployed else 'stale'): 1,
    }


def test_sqlalchemy_transaction_options_follow_backend_switch(
    proxy: tuple[Postgres, bool],
) -> None:
    pytest.importorskip('sqlalchemy')
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    endpoint, tracked = proxy

    async def run() -> None:
        settings: dict[str, Any] = {
            'host': '127.0.0.1',
            'port': endpoint.port,
            'user': 'gres_test',
            'dbname': 'postgres',
            'password': endpoint.password,
            'sslmode': 'disable',
            'pool_mode': 'transaction',
            'auto_prepare': tracked or None,
        }
        engine = create_async_engine(
            'postgresql+gres://', connect_args=settings, pool_size=1, max_overflow=0
        )
        query = text(
            "SELECT pg_backend_pid(), current_setting('transaction_isolation'), current_setting('transaction_read_only')"
        )
        try:
            async with (
                Connection(**settings) as spare,
                Connection(**settings) as holder,
                engine.connect() as db,
            ):
                await db.execution_options(
                    isolation_level='SERIALIZABLE', postgresql_readonly=True
                )
                await spare.execute('BEGIN')
                spare_pid = await spare.fetch_one(
                    'SELECT pg_backend_pid()', row=scalar(int)
                )
                async with db.begin():
                    first, isolation, readonly = tuple((await db.execute(query)).one())
                    assert first != spare_pid and (isolation, readonly) == (
                        'serializable',
                        'on',
                    )
                # Occupy the released backend before freeing the other one.
                await holder.execute('BEGIN')
                assert (
                    await holder.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                    == first
                )
                await spare.execute('ROLLBACK')
                async with db.begin():
                    assert tuple((await db.execute(query)).one()) == (
                        spare_pid,
                        'serializable',
                        'on',
                    )
                await holder.execute('ROLLBACK')
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_repeated_dml_savepoint_on_proxy(proxy: tuple[Postgres, bool]) -> None:
    endpoint, tracked = proxy

    async def run() -> None:
        async with (
            Connection(
                host='127.0.0.1',
                port=endpoint.port,
                user='gres_test',
                dbname='postgres',
                password=endpoint.password,
                sslmode='disable',
                pool_mode='transaction',
                auto_prepare=tracked or None,
            ) as db,
            db.transaction() as tx,
        ):
            await tx.execute(
                'CREATE TEMP TABLE group_items(id int PRIMARY KEY, label text) ON COMMIT DROP'
            )
            insert = 'INSERT INTO group_items VALUES ($1,$2)'
            assert (
                await tx.execute_many(insert, [(i, 'é' * 512) for i in range(151)])
            ).row_count == 151
            with pytest.raises(errors.UniqueViolation):
                async with tx.transaction() as sp:
                    await sp.execute_many(
                        insert,
                        [
                            (200, 'first'),
                            (201, 'prefix'),
                            (0, 'conflict'),
                            (202, 'not executed'),
                        ],
                    )
            assert await tx.fetch_one(
                'SELECT count(*), max(id) FROM group_items', row=tuple
            ) == (151, 150)

    asyncio.run(run())


def test_no_cross_backend_reset(proxy: tuple[Postgres, bool]) -> None:
    endpoint, tracked = proxy

    async def run() -> None:
        async with Pool(
            host='127.0.0.1',
            port=endpoint.port,
            user='gres_test',
            dbname='postgres',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=tracked or None,
            max_size=1,
        ) as pool:
            with pytest.raises(
                errors.InterfaceError, match='unfinished raw transaction'
            ) as unfinished:
                await pool.execute('BEGIN; CREATE TEMP TABLE rollback_probe(n int)')
            assert unfinished.value.transaction_outcome == 'rolled_back'
            async with pool.connection() as lease:
                assert await lease.fetch_one(
                    "SELECT to_regclass('pg_temp.rollback_probe') IS NULL",
                    row=scalar(bool),
                )
                # Deliberately leave a server-side witness to distinguish no reset from DISCARD ALL.
                await lease.execute('CREATE TEMP TABLE reset_witness(n int)')
            async with pool.connection() as lease:
                assert await lease.fetch_one(
                    "SELECT to_regclass('pg_temp.reset_witness') IS NOT NULL",
                    row=scalar(bool),
                )

    asyncio.run(run())


def test_cancel_waiting_query(proxy: tuple[Postgres, bool], postgres: Postgres) -> None:
    endpoint, tracked = proxy

    async def run() -> None:
        async with (
            postgres.connect() as observer,
            Connection(
                host='127.0.0.1',
                port=endpoint.port,
                dbname='postgres',
                user='gres_test',
                password=endpoint.password,
                sslmode='disable',
                pool_mode='transaction',
                auto_prepare=tracked or None,
            ) as client,
            observer.transaction() as holder,
        ):
            await holder.execute('SELECT pg_advisory_xact_lock(74103)')

            async def wait_for_lock(pid: int, *, waiting: bool) -> None:
                async with asyncio.timeout(5):
                    while (
                        await holder.fetch_one(
                            "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND NOT granted)",
                            (pid,),
                            row=scalar(bool),
                        )
                        != waiting
                    ):
                        pass

            await client.execute('BEGIN')
            pid = await client.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            blocked = asyncio.create_task(
                client.execute('SELECT pg_advisory_xact_lock(74103)')
            )
            try:
                await wait_for_lock(pid, waiting=True)
            finally:
                blocked.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await blocked
            await client.aclose()
            # Still holding the conflicting lock: voluntary unlock cannot explain the end of the wait.
            await wait_for_lock(pid, waiting=False)
            assert await holder.fetch_one('SELECT 42', row=scalar(int)) == 42

    asyncio.run(run())


def test_catalog_checkpoint_preserves_procedure_commit(
    proxy: tuple[Postgres, bool],
) -> None:
    endpoint, tracked = proxy

    async def run() -> None:
        async with Connection(
            host='127.0.0.1',
            port=endpoint.port,
            user='gres_test',
            dbname='postgres',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=tracked or None,
            decoding=Decoding(geometry='exact'),
        ) as client:
            await client.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; CREATE OR REPLACE PROCEDURE proxy_point(OUT g spatial.geometry) LANGUAGE plpgsql AS $$ BEGIN g := spatial.ST_Point(1,2); COMMIT; END $$'
            )
            value = await client.fetch_one(
                'CALL proxy_point(NULL)', row=scalar(EwkbGeometry)
            )
            assert isinstance(value, EwkbGeometry) and bytes(value)

    asyncio.run(run())


def test_unnamed_command_inference(proxy: tuple[Postgres, bool]) -> None:
    """Only a discard-only call can reuse inputs without admitting the new backend's result."""
    endpoint, _ = proxy

    def connect(port: int, *, fresh: bool = False) -> Connection:
        return Connection(
            host='127.0.0.1',
            port=port,
            dbname='postgres',
            user='gres_test',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=False if fresh else None,
        )

    async def run() -> None:
        descriptions = 0

        async def count(tag: bytes, _body: bytes) -> tuple[bool, bool]:
            nonlocal descriptions
            descriptions += tag == b't'
            return True, True

        sql = 'INSERT INTO pg_temp.cmd_probe(v) VALUES ($1) RETURNING *, v AS label'
        async with (
            endpoint.intercept_port(count) as port,
            connect(port) as app,
            connect(endpoint.port) as first,
            connect(endpoint.port) as second,
        ):
            await first.execute(
                'BEGIN; CREATE TEMP TABLE cmd_probe(v integer, extra integer)'
            )
            await second.execute(
                'BEGIN; CREATE TEMP TABLE cmd_probe(v bigint, label integer)'
            )
            await first.execute('COMMIT')
            assert (await app.execute(sql, (1,))).row_count == 1
            assert (await app.fetch_one(sql, (2,)))['label'] == 2
            await first.execute('BEGIN')
            await second.execute('COMMIT')
            # This backend has a wider input type and a duplicate RETURNING name. The
            # command ignores the layout; a fetch must reject it without inserting.
            before = descriptions
            assert (await app.execute(sql, (3,))).row_count == 1
            assert descriptions == before
            with pytest.raises(errors.QueryShapeError) as duplicate:
                await app.fetch_one(sql, (4,))
            assert duplicate.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.EncodingError) as narrow:
                await app.execute(sql, (2**40,))
            assert narrow.value.dispatch_state == 'not_sent'
            assert (await app.execute(sql, (2**40,), prepare=False)).row_count == 1
            app.invalidate_types()
            assert (await app.execute(sql, (2**40 + 1,))).row_count == 1
            assert (
                await app.fetch_one(
                    'SELECT count(*) FROM pg_temp.cmd_probe', row=scalar(int)
                )
                == 3
            )
            async with connect(port, fresh=True) as fresh:
                for n in (5, 6):
                    before = descriptions
                    await fresh.execute(sql, (n,))
                    assert descriptions > before
            await second.execute('BEGIN; DROP TABLE pg_temp.cmd_probe')
            await first.execute('DROP TABLE pg_temp.cmd_probe; COMMIT')
            await second.execute('COMMIT')

    asyncio.run(run())


def test_unnamed_command_after_server_type_error(
    proxy: tuple[Postgres, bool], postgres: Postgres
) -> None:
    """The server's error reaches the caller; a later call on that session infers afresh."""
    from uuid import UUID

    endpoint, _ = proxy

    async def run() -> None:
        async with (
            postgres.connect() as admin,
            Pool(
                host='127.0.0.1',
                port=endpoint.port,
                dbname='postgres',
                user='gres_test',
                password=endpoint.password,
                sslmode='disable',
                pool_mode='transaction',
                max_size=1,
            ) as app,
        ):
            await admin.execute('CREATE TABLE type_retry_witness(v text)')
            value = ('98d17a79-4297-4452-bdfd-a29e56e1f048',)
            sql = 'INSERT INTO type_retry_witness VALUES ($1)'
            try:
                for _ in range(2):
                    await app.execute(sql, value)
                await admin.execute(
                    'ALTER TABLE type_retry_witness ALTER v TYPE uuid USING v::uuid'
                )
                with pytest.raises(errors.ServerError) as stale:
                    await app.execute(sql, value)
                assert stale.value.sqlstate == '42804'
                count = 'SELECT count(*) FROM type_retry_witness'
                assert await admin.fetch_one(count, row=scalar(int)) == 2
                assert (await app.execute(sql, value)).row_count == 1
                assert await admin.fetch_one(count, row=scalar(int)) == 3

                class RefreshingUUID(UUID):
                    def __getattribute__(self, name: str) -> object:
                        if name == 'int':
                            app.invalidate_types()
                        return super().__getattribute__(name)

                # The pool refresh overlaps conversion on its checked-out session. Do not
                # publish those bytes as though they belonged to the new generation.
                with pytest.raises(errors.QueryShapeError) as changed:
                    await app.execute(sql, (RefreshingUUID(int=4),))
                assert changed.value.dispatch_state == 'not_sent'
                assert (await app.execute(sql, (UUID(int=4),))).row_count == 1
                assert await admin.fetch_one(count, row=scalar(int)) == 4
            finally:
                await admin.execute('DROP TABLE type_retry_witness')

    asyncio.run(run())


def test_temporary_array_binding_is_not_retained_after_backend_switch(
    proxy: tuple[Postgres, bool],
) -> None:
    from enum import Enum

    from gres import EnumBinding

    class Mood(Enum):
        BUSY = 42

    endpoint, tracked = proxy
    binding = EnumBinding(
        Identifier('pg_temp', 'array_binding_mood'), Mood, labels={Mood.BUSY: 'short'}
    )
    pid = 'SELECT pg_backend_pid()'
    select = 'SELECT $1::public.array_binding_domain::text'

    def connect() -> Connection:
        return Connection(
            host='127.0.0.1',
            port=endpoint.port,
            user='gres_test',
            dbname='postgres',
            password=endpoint.password,
            sslmode='disable',
            pool_mode='transaction',
            auto_prepare=tracked or None,
            adapters=(binding,),
        )

    async def run() -> None:
        async with connect() as db, connect() as spare, connect() as holder:
            # Keep the second backend occupied through DDL and a later read-only
            # transaction, so the first backend's catalog can outlive that read.
            async with db.transaction() as tx:
                own = await tx.fetch_one(pid, row=scalar(int))
                await spare.execute('BEGIN')
                other = await spare.fetch_one(pid, row=scalar(int))
                await tx.execute(
                    "CREATE TYPE pg_temp.array_binding_mood AS ENUM ('short'); "
                    'CREATE DOMAIN public.array_binding_domain AS pg_temp.array_binding_mood[]'
                )
            try:
                assert own != other
                async with db.transaction() as tx:
                    assert await tx.fetch_one(pid, row=scalar(int)) == own
                    assert (
                        await tx.fetch_one(select, ([Mood.BUSY],), row=scalar(str))
                        == '{short}'
                    )
                async with holder.transaction() as locked:
                    assert await locked.fetch_one(pid, row=scalar(int)) == own
                    await spare.execute('ROLLBACK')
                    async with db.transaction() as tx:
                        assert await tx.fetch_one(pid, row=scalar(int)) == other
                        # The declared domain is visible in both backends. Its array
                        # element must now be unbound because it belongs to the first.
                        assert (
                            await tx.fetch_one(select, (['short'],), row=scalar(str))
                            == '{short}'
                        )
            finally:
                # The public domain is shared with the next proxy on this database.
                await db.execute('DROP DOMAIN public.array_binding_domain')

    asyncio.run(run())
