"""Session lifecycle, commands, value limits, cancellation and deadlines on one connection."""

from __future__ import annotations

import asyncio
import sys
from typing import TYPE_CHECKING

import pytest
from gres import Connection, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres, RecordedMetrics


@pytest.mark.parametrize('reader', ['system', 'unsupported', 'discarded'])
def test_query_completion_releases_caller_context(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch, reader: str
) -> None:
    import gc
    import weakref
    from contextvars import ContextVar

    class Request:
        pass

    current: ContextVar[Request] = ContextVar('current')

    async def query() -> weakref.ReferenceType[Request]:
        request = Request()
        current.set(request)
        async with postgres.connect() as db:
            assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1
            assert current.get() is request
        return weakref.ref(request)

    async def run() -> None:
        if reader != 'system':

            def no_readers(*_: object) -> None:
                if reader == 'unsupported':
                    raise NotImplementedError

            monkeypatch.setattr(asyncio.get_running_loop(), 'add_reader', no_readers)
        async with asyncio.timeout(5):
            reference = await asyncio.create_task(query())
        # Allow callbacks retaining the completed task to return.
        await asyncio.sleep(0)
        gc.collect()
        assert reference() is None

    asyncio.run(run())


def test_match_returned_values(postgres: Postgres) -> None:
    from gres import PgCircle, PgPoint, Vector

    async def run() -> None:
        async with postgres.connect() as db:
            row = await db.fetch_one(
                "SELECT circle(point(2,3),4) AS region, 'tag'::text AS label"
            )
        match row:
            case {'region': PgCircle(PgPoint(x, y), radius), 'label': 'tag'}:
                assert (x, y, radius) == (2, 3, 4)
            case _:
                pytest.fail('fetched circle did not match its public coordinates')
        match Vector([2, 3]):
            case [x, y]:
                assert (x, y) == (2, 3)
            case _:
                pytest.fail('dense vector did not match as a sequence')

    asyncio.run(run())


@pytest.mark.skipif(sys.platform != 'win32', reason='requires native Windows SSPI')
def test_sspi_unregistered_service(postgres: Postgres) -> None:
    """An SSPI challenge cannot authenticate a made-up service with the runner's logon."""
    import sysconfig
    from uuid import uuid4

    async def run() -> None:
        async with postgres.connect() as admin:
            await admin.execute('CREATE ROLE gres_sspi_reader LOGIN')
        db = Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_sspi_reader',
            dbname='postgres',
            sslrootcert=postgres.cert,
            krbsrvname='gres-' + uuid4().hex,
        )
        try:
            with pytest.raises(errors.ConfigurationError) as rejected:
                await db.open()
            # A missing provider, API mismatch, TLS failure or server-side HBA denial
            # does not demonstrate that the native client attempted the exchange.
            assert isinstance(rejected.value.__cause__, OSError)
            code = getattr(rejected.value.__cause__, 'winerror', None)
            assert isinstance(code, int) and (code & 0xFFFFFFFF) in {
                0x80090303,  # SEC_E_TARGET_UNKNOWN
                0x8009030E,  # SEC_E_NO_CREDENTIALS
                0x80090311,  # SEC_E_NO_AUTHENTICATING_AUTHORITY
                0x80090322,  # SEC_E_WRONG_PRINCIPAL
            }
        finally:
            await db.aclose()

    asyncio.run(run())
    assert 'sspilib.raw' in sys.modules
    if sys.version_info >= (3, 13) and sysconfig.get_config_var('Py_GIL_DISABLED'):
        assert not sys._is_gil_enabled()


def test_notices_are_logged(
    postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    async def run() -> None:
        async with postgres.connect() as db:
            with caplog.at_level(logging.DEBUG, logger='gres.notice'):
                await db.execute(
                    "DO $$ BEGIN RAISE WARNING 'disk %', 'low' USING DETAIL = 'd', HINT = 'h'; END $$"
                )
                await db.execute(
                    "DO $$ BEGIN FOR n IN 1..128 LOOP RAISE NOTICE 'step %', n USING ERRCODE = '01000'; END LOOP; END $$"
                )
                assert await db.fetch_one('SELECT 42', row=tuple) == (42,)
        records = [r for r in caplog.records if r.name == 'gres.notice']
        warning = records[0]
        assert (warning.levelno, warning.getMessage()) == (logging.WARNING, 'disk low')
        assert (vars(warning)['severity'], vars(warning)['sqlstate']) == (
            'WARNING',
            '01000',
        )
        assert (vars(warning)['detail'], vars(warning)['hint']) == ('d', 'h')
        # One operation retains a bounded number of notices and counts the rest.
        steps, summary = records[1:-1], records[-1]
        assert [r.getMessage() for r in steps] == [f'step {n}' for n in range(1, 33)]
        assert all(r.levelno == logging.INFO for r in steps)
        assert vars(summary)['notice_count'] == 96

    asyncio.run(run())


def test_login_warnings_are_logged(
    postgres: Postgres, caplog: pytest.LogCaptureFixture
) -> None:
    """PostgreSQL 19 warns at login about MD5 passwords and passwords about to expire."""
    import logging

    async def run() -> None:
        async with postgres.connect() as admin:
            if (
                await admin.fetch_one('SHOW server_version_num', row=scalar(int))
                < 190000
            ):
                pytest.skip('requires PostgreSQL 19')
            await admin.execute("SET password_encryption = 'md5'")
            await admin.execute(
                "CREATE ROLE gres_md5_reader LOGIN PASSWORD 'md5-secret'"
            )
            await admin.execute('RESET password_encryption')
            await admin.execute(
                "DO $$ BEGIN EXECUTE format('CREATE ROLE gres_expiring_reader LOGIN "
                "PASSWORD %L VALID UNTIL %L', 'expiring-secret', now() + interval '1 day'); END $$"
            )
        logins = {}
        for user, password in (
            ('gres_md5_reader', 'md5-secret'),
            ('gres_expiring_reader', 'expiring-secret'),
        ):
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger='gres.notice'):
                async with Connection(
                    host='localhost',
                    hostaddr='127.0.0.1',
                    port=postgres.port,
                    user=user,
                    password=password,
                    dbname='postgres',
                    sslrootcert=postgres.cert,
                ):
                    pass
            logins[user] = [
                (r.levelno, r.getMessage())
                for r in caplog.records
                if r.name == 'gres.notice'
            ]
        # The warnings arrive during startup and are logged once the session opens.
        [(level, message)] = logins['gres_md5_reader']
        assert level == logging.WARNING and 'MD5' in message
        [(level, message)] = logins['gres_expiring_reader']
        assert level == logging.WARNING and 'expire' in message

    asyncio.run(run())


def test_commands(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.open()
            cmd = await db.execute(
                'CREATE TEMP TABLE t (n int); INSERT INTO t VALUES (1),(2)'
            )
            assert cmd.tag == 'INSERT 0 2'
            assert cmd.row_count == 2
            assert (await db.execute('SELECT * FROM t')).tag == 'SELECT 2'
            assert (await db.execute(';')).row_count is None
            with pytest.raises(errors.ServerError) as failure:
                await db.execute('SELECT 1; SELECT 1/0')
            assert failure.value.sqlstate == '22012'
            for field in (
                'sqlstate',
                'message',
                'column_name',
                'dispatch_state',
                'connection_invalidated',
            ):
                with pytest.raises(AttributeError):
                    setattr(failure.value, field, None)
            failure.value.add_note('statement failed')
            assert failure.value.__notes__[-1] == 'statement failed'
            assert failure.value.sqlstate == '22012'
            with pytest.raises(errors.QueryShapeError):
                await db.execute('COPY t FROM STDIN')
            assert (await db.execute('DELETE FROM t')).row_count == 2
        with pytest.raises(errors.InterfaceError):
            await db.open()

    asyncio.run(run())


def test_value_limit_counts_fields_not_rows(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect(max_value_bytes=4) as db:
            await db.execute('CREATE TEMP TABLE accepted(v text)')
            assert await db.fetch_one(
                'SELECT $1::text, $2::text', ('éé', 'abcd'), row=tuple
            ) == ('éé', 'abcd')
            with pytest.raises(errors.EncodingError, match='max_value_bytes') as before:
                await db.execute('INSERT INTO accepted VALUES ($1)', ('abcde',))
            assert before.value.dispatch_state == 'not_sent'
            with pytest.raises(errors.DecodingError, match='max_value_bytes'):
                await db.execute("INSERT INTO accepted VALUES ('abcde') RETURNING v")
            sql = "SELECT 'x' AS small, 'abcde' AS oversized"
            with pytest.raises(errors.DecodingError) as fetch_failure:
                await db.fetch_one(sql, row=tuple)
            async with db.stream(sql, row=tuple) as rows:
                with pytest.raises(errors.DecodingError) as row_failure:
                    await anext(rows)
            async with db.stream_arrow(sql) as batches:
                with pytest.raises(errors.DecodingError) as arrow_failure:
                    await anext(batches)
            for failure in (fetch_failure, row_failure, arrow_failure):
                assert (
                    failure.value.phase,
                    failure.value.column_index,
                    failure.value.column_name,
                ) == ('decode', 1, 'oversized')
            assert await db.fetch_one('SELECT length(v) FROM accepted', row=tuple) == (
                5,
            )

    asyncio.run(run())


def test_record_limit_is_the_complete_parameter(postgres: Postgres) -> None:
    async def run() -> None:
        # Two text attributes: 4 bytes for arity, then an OID and length per attribute.
        async with postgres.connect(max_value_bytes=24) as db:
            await db.execute('CREATE TEMP TABLE pairs(a text, b text)')
            insert = 'INSERT INTO pairs SELECT ($1::pg_temp.pairs).*'
            await db.execute(insert, ({'a': 'ab', 'b': 'cd'},))
            with pytest.raises(
                errors.EncodingError, match='max_value_bytes'
            ) as rejected:
                await db.execute(insert, ({'a': 'ab', 'b': 'cde'},))
            assert rejected.value.dispatch_state == 'not_sent'
            assert await db.fetch_all('SELECT a,b FROM pairs', row=tuple) == [
                ('ab', 'cd')
            ]

    asyncio.run(run())


@pytest.mark.parametrize('operation', ['transaction', 'large_row'])
def test_sequential_lookup_keeps_prepared_session(
    postgres: Postgres, operation: str
) -> None:
    async def run() -> None:
        async with (
            postgres.connect(sequential=True) as db,
            db.prepare('SELECT pg_backend_pid(), $1::int', row=tuple) as st,
        ):
            pid, first = await st.fetch_one((21,))
            assert first == 21
            if operation == 'transaction':
                async with db.transaction() as tx:
                    assert (
                        await tx.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
                        == pid
                    )
            else:
                data = await db.fetch_one(
                    "SELECT repeat('ab', 262144)", row=scalar(str)
                )
                assert data == 'ab' * 262144
            assert await st.fetch_one((43,)) == (pid, 43)

    asyncio.run(run())


@pytest.mark.parametrize('prepared', [False, True], ids=['inferred', 'prepared'])
def test_sequential_large_bind_keeps_session(
    postgres: Postgres, prepared: bool
) -> None:
    sql = 'SELECT pg_backend_pid(), octet_length($1::bytea)'
    small = b'value'
    large = b'\x08\x42' * (4 * 1024 * 1024)

    async def run() -> None:
        async with postgres.connect(sequential=True) as db:
            if prepared:
                async with db.prepare(sql, row=tuple[int, int]) as statement:
                    pid, size = await statement.fetch_one((small,))
                    assert size == len(small)
                    assert await statement.fetch_one((large,)) == (pid, len(large))
                    assert await statement.fetch_one((small,)) == (pid, size)
            else:
                row = tuple[int, int]
                pid, size = await db.fetch_one(sql, (small,), row=row)
                assert size == len(small)
                assert await db.fetch_one(sql, (large,), row=row) == (pid, len(large))
                assert await db.fetch_one(sql, (small,), row=row) == (pid, size)

    asyncio.run(run())


@pytest.mark.parametrize('sequential', [False, True], ids=['worker', 'sequential'])
def test_cancel_waiting_commit(postgres: Postgres, sequential: bool) -> None:
    async def run() -> None:
        async with asyncio.timeout(10), postgres.connect() as observer:
            await observer.execute(
                'CREATE TABLE commit_wait(n int UNIQUE DEFERRABLE INITIALLY DEFERRED)'
            )
            try:
                async with (
                    postgres.connect(sequential=sequential) as writer,
                    observer.transaction() as holder,
                    asyncio.TaskGroup() as group,
                ):
                    # The duplicate can be inserted, but COMMIT must wait for us.
                    await holder.execute('INSERT INTO commit_wait VALUES (42)')
                    tx = writer.transaction()
                    inserted: asyncio.Future[int] = (
                        asyncio.get_running_loop().create_future()
                    )

                    async def insert() -> None:
                        async with tx:
                            pid = await tx.fetch_one(
                                'INSERT INTO commit_wait VALUES ($1) RETURNING pg_backend_pid()',
                                (42,),
                                row=scalar(int),
                            )
                            inserted.set_result(pid)

                    task = group.create_task(insert())
                    pid = await inserted
                    while not await holder.fetch_one(
                        'SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))',
                        (pid,),
                        row=scalar(bool),
                    ):
                        pass
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    assert tx.outcome == 'unknown'
                    await holder.rollback()
                assert tx.outcome == 'committed'
                assert (
                    await observer.fetch_one(
                        'SELECT n FROM commit_wait', row=scalar(int)
                    )
                    == 42
                )
            finally:
                await observer.execute('DROP TABLE commit_wait')

    asyncio.run(run())


@pytest.mark.parametrize('sequential', [False, True], ids=['worker', 'sequential'])
def test_cancel_running_operation(
    postgres: Postgres, recorded_metrics: RecordedMetrics, sequential: bool
) -> None:
    async def run() -> None:
        async with (
            postgres.connect() as holder,
            postgres.connect(
                application_name='gres-cancel',
                sequential=sequential,
                meter_provider=recorded_metrics.provider,
            ) as waiter,
        ):
            await holder.execute('SELECT pg_advisory_lock(17)')
            task = asyncio.create_task(
                waiter.fetch_one('SELECT 1 FROM pg_advisory_lock(17)', row=tuple)
            )
            async with asyncio.timeout(10):
                while (
                    await holder.execute(
                        "SELECT 1 FROM pg_stat_activity WHERE application_name='gres-cancel' AND wait_event='advisory'"
                    )
                ).row_count != 1:
                    pass
            with pytest.raises(errors.InterfaceError):
                await waiter.execute('SELECT 2')
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await waiter.aclose()
            async with asyncio.timeout(10):
                while (
                    await holder.execute(
                        "SELECT 1 FROM pg_stat_activity WHERE application_name='gres-cancel'"
                    )
                ).row_count:
                    pass

    asyncio.run(run())
    assert recorded_metrics.counts('gres.cancel.requests', 'gres.cancel.outcome') == {
        'delivered': 1
    }


def test_deadline_and_transport_loss(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect(
            operation_timeout=0,
        ) as db:
            with pytest.raises(errors.TimeoutError) as early:
                await db.execute('CREATE TEMP TABLE not_sent(n int)')
            assert isinstance(early.value, TimeoutError)
            assert early.value.dispatch_state == 'not_sent'
            assert (
                await db.execute(
                    "SELECT 1 WHERE to_regclass('pg_temp.not_sent') IS NULL",
                    timeout=None,
                )
            ).row_count == 1
            with pytest.raises(errors.ConnectionError) as lost:
                await db.execute(
                    'SELECT pg_terminate_backend(pg_backend_pid())', timeout=None
                )
            assert isinstance(lost.value, ConnectionError)
            assert lost.value.dispatch_state == 'possibly_sent'
            assert lost.value.connection_invalidated is True
            with pytest.raises(errors.InterfaceError):
                await db.execute('SELECT 1')

    asyncio.run(run())


def test_interrupted_open(postgres: Postgres, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        connected = asyncio.Event()
        terminated = asyncio.Event()

        async def hold(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                size = int.from_bytes(await reader.readexactly(4), 'big')
                await reader.readexactly(size - 4)
                connected.set()
                assert not await reader.read(1)
            finally:
                writer.close()
                await writer.wait_closed()
                terminated.set()

        async with await asyncio.start_server(hold, '127.0.0.1', 0) as stalled:
            monkeypatch.setenv('PGHOST', '127.0.0.1')
            monkeypatch.setenv('PGPORT', str(stalled.sockets[0].getsockname()[1]))
            db = Connection(sslmode='disable', user='gres_test', dbname='postgres')
            opening = asyncio.create_task(db.open())
            await connected.wait()
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening
            monkeypatch.setenv('PGHOST', postgres.host)
            monkeypatch.setenv('PGPASSWORD', postgres.password)
            monkeypatch.setenv('PGPORT', str(postgres.port))
            async with db:
                assert (await db.execute('SELECT 1')).row_count == 1
            await terminated.wait()

    asyncio.run(run())


def test_startup_settings_and_decoding_baseline(postgres: Postgres) -> None:
    from gres import Pool

    async def run() -> None:
        settings = {
            'application_name': 'startup-setting',
            'TimeZone': 'Europe/Paris',
            'DateStyle': 'ISO, DMY',
            'extra_float_digits': '2',
        }
        async with Pool(
            host=postgres.host,
            port=postgres.port,
            dbname='postgres',
            user='gres_test',
            password=postgres.password,
            sslrootcert=postgres.cert,
            max_size=1,
            application_name='connection-keyword',
            options='-c application_name=option -c TimeZone=UTC -c DateStyle=SQL,MDY -c extra_float_digits=0',
            server_settings=settings,
        ) as pool:
            sql = "SELECT current_setting('TimeZone'), current_setting('DateStyle'), current_setting('extra_float_digits'), current_setting('application_name'), pg_backend_pid()"
            async with pool.connection() as lease:
                initial = await lease.fetch_one(sql, row=tuple)
                assert initial[:4] == (
                    'Europe/Paris',
                    'ISO, DMY',
                    '2',
                    'startup-setting',
                )
                await lease.execute("SET TimeZone='UTC'; SET application_name='lease'")
            assert await pool.fetch_one(sql, row=tuple) == initial
        for options, expected in [
            ('-c DateStyle=SQL', 'DateStyle'),
            ('-c IntervalStyle=iso_8601', 'IntervalStyle'),
            ('-c extra_float_digits=0', 'extra_float_digits'),
        ]:
            with pytest.raises(errors.ConfigurationError, match=expected):
                await postgres.connect(options=options).open()
        with pytest.raises(errors.ConfigurationError, match='IntervalStyle'):
            async with postgres.connect() as db:
                await db.execute('SET IntervalStyle=iso_8601')

    asyncio.run(run())


def test_client_encoding_change_retires_connection(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            with pytest.raises(errors.ConfigurationError, match='UTF8') as change:
                await db.execute("SET client_encoding TO 'LATIN1'")
            assert (
                change.value.connection_invalidated
                and change.value.dispatch_state == 'possibly_sent'
            )
            with pytest.raises(errors.InterfaceError):
                await db.fetch_all('SELECT 1')

    asyncio.run(run())


def test_cancel_during_result_conversion_keeps_transaction(postgres: Postgres) -> None:
    async def run() -> None:
        entered = asyncio.Event()
        calls = 0

        def factory(n: int) -> int:
            nonlocal calls
            calls += 1
            if calls == 1:
                entered.set()
            return n

        async with postgres.connect() as db, db.transaction() as tx:
            await tx.execute('CREATE TEMP TABLE inserted(n int)')
            task = asyncio.create_task(
                tx.fetch_all(
                    'INSERT INTO inserted SELECT generate_series(1,8000) RETURNING n',
                    row=factory,
                )
            )
            await entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert 0 < calls < 8000
            assert await tx.fetch_one('SELECT count(*) AS n FROM inserted') == {
                'n': 8000
            }
        assert tx.outcome == 'committed'

    asyncio.run(run())


@pytest.mark.parametrize('scope_deadline', [False, True])
def test_slow_factory_observes_operation_and_scope_deadlines(
    postgres: Postgres, scope_deadline: bool
) -> None:
    from time import sleep

    calls = []

    def slow(n: int) -> int:
        calls.append(n)
        sleep(0.16)
        return n

    async def run() -> None:
        async with postgres.connect() as db:
            if scope_deadline:
                with pytest.raises(errors.TimeoutError) as expired:
                    async with db.transaction(timeout=0.1) as tx:
                        await tx.fetch_one('SELECT 1 AS n', row=slow)
                assert expired.value.connection_invalidated
            else:
                async with db.transaction() as tx:
                    with pytest.raises(errors.TimeoutError) as expired:
                        await tx.fetch_one('SELECT 1 AS n', row=slow, timeout=0.1)
                    assert expired.value.connection_invalidated is False
                    assert await tx.fetch_one('SELECT 2 AS n') == {'n': 2}
                assert tx.outcome == 'committed'
            assert calls == [1]

    asyncio.run(run())


def test_idle_disconnect_reports_server_cause_before_dispatch(
    postgres: Postgres,
) -> None:
    async def run() -> None:
        async with postgres.connect() as observer, postgres.connect() as victim:
            pid = await victim.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
            assert await observer.fetch_one(
                'SELECT pg_terminate_backend($1, 5000)', (pid,), row=scalar(bool)
            )
            with pytest.raises(errors.ServerError) as lost:
                await victim.execute('SELECT 1')
            assert (
                lost.value.sqlstate == '57P01'
                and lost.value.dispatch_state == 'not_sent'
            )
            assert lost.value.connection_invalidated

    asyncio.run(run())
