"""Availability is an operation diagnostic, not a retry or server health check."""

from __future__ import annotations

import asyncio
from pickle import dumps, loads
from typing import TYPE_CHECKING

import pytest
from gres import Query, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres
    from gres import SyncConnection


def test_database_unavailable(postgres: Postgres) -> None:
    async def run() -> None:
        for resource in (
            postgres.connect(open_timeout=0),
            postgres.pool(open_timeout=0),
        ):
            with pytest.raises(errors.TimeoutError) as opening:
                await resource.open()
            assert opening.value.database_unavailable
            await resource.aclose()

        async with (
            postgres.pool(max_size=1, max_waiters=0) as pool,
            pool.connection() as db,
        ):
            with pytest.raises(errors.PoolBusyError) as busy:
                await pool.execute('SELECT 1')
            assert busy.value.database_unavailable

            with pytest.raises(errors.TimeoutError) as wait:
                await pool.execute('SELECT 1', timeout=0)
            assert wait.value.database_unavailable
            with pytest.raises(errors.TimeoutError) as query:
                await db.execute('SELECT 1', timeout=0)
            assert not query.value.database_unavailable

            # A normal statement can raise the same code as a startup refusal.
            with pytest.raises(errors.OperationalError) as raised:
                await db.execute("DO $$ BEGIN RAISE SQLSTATE '57P03'; END $$")
            assert not raised.value.database_unavailable
            with pytest.raises(errors.ConnectionError) as shutdown:
                await db.execute('SELECT pg_terminate_backend(pg_backend_pid())')
            assert shutdown.value.database_unavailable

    asyncio.run(run())


def test_sync_database_unavailable(postgres: Postgres) -> None:
    for resource in (
        postgres.sync_connect(open_timeout=0),
        postgres.sync_pool(open_timeout=0),
    ):
        with pytest.raises(errors.TimeoutError) as opening:
            resource.open()
        assert opening.value.database_unavailable
        resource.close()

    # A callback's own statement timeout during open is not an admission failure.
    def configure(session: SyncConnection) -> None:
        session.execute('SELECT 1', timeout=0)

    with pytest.raises(errors.TimeoutError) as callback:
        postgres.sync_pool(configure=configure).open()
    assert not callback.value.database_unavailable

    with postgres.sync_pool(max_size=1, max_waiters=0) as pool, pool.connection() as db:
        with pytest.raises(errors.PoolBusyError) as busy:
            pool.execute('SELECT 1')
        assert busy.value.database_unavailable
        with pytest.raises(errors.TimeoutError) as wait:
            pool.execute('SELECT 1', timeout=0)
        assert wait.value.database_unavailable
        with pytest.raises(errors.TimeoutError) as query:
            db.execute('SELECT 1', timeout=0)
        assert not query.value.database_unavailable


def test_writable_session_requirement_vs_read_only_statement(
    postgres: Postgres,
) -> None:
    options = '-c default_transaction_read_only=on'
    with pytest.raises(errors.ConnectionError) as rejected:
        postgres.sync_connect(options=options, target_session_attrs='read-write').open()
    assert rejected.value.database_unavailable

    with postgres.sync_connect(options=options) as db:
        with pytest.raises(errors.ReadOnlySqlTransaction) as read_only:
            db.execute('CREATE TABLE unexpected_write (id int)')
        assert read_only.value.sqlstate == '25006'
        assert not read_only.value.database_unavailable


def test_template_legacy_capture(postgres: Postgres) -> None:
    # Gres 3.0.0, protocol 3: Query(t'SELECT {n}::int') with n=7, no source names.
    saved = (
        b'\x80\x03cgres._query\nQuery\nq\x00)\x81q\x01(X\r\x00\x00\x00'
        b'SELECT \x00::intq\x02K\x07\x85q\x03\x88\x89tq\x04b.'
    )
    query = loads(saved)  # ruff: ignore[suspicious-pickle-usage] - fixed fixture.
    with postgres.sync_connect() as db:
        assert db.fetch_one(query, row=scalar(int)) == 7


def test_sync_template_labels(postgres: Postgres) -> None:
    templates = pytest.importorskip('string.templatelib')
    with postgres.sync_connect() as db:
        for expression, prefix in (
            ('station.id', '$1 {station.id}: '),
            ('True', '$1: '),
            ("lookup('private-key')", '$1: '),
        ):
            source = templates.Template(
                'SELECT ', templates.Interpolation(object(), expression), '::int'
            )
            saved = dumps(Query(source))
            assert b'private-key' not in saved
            query = loads(saved)  # ruff: ignore[suspicious-pickle-usage] - in-process round trip.
            with (
                db.prepare(query) as statement,
                pytest.raises(errors.EncodingError) as caught,
            ):
                statement.fetch_one()
            assert str(caught.value).startswith(prefix)
            assert caught.value.parameter_position == 1
            assert caught.value.parameter_name is None
