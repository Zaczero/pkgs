"""Prepared synchronous calls keep the same binding and failure semantics as ordinary queries."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from gres import Identifier, PgValue, errors, scalar

if TYPE_CHECKING:
    from conftest import Postgres


def test_carrier_fallback_binds_once(postgres: Postgres) -> None:
    class Params(dict[str, PgValue]):
        def __getitem__(self, key: str) -> PgValue:
            return self.pop(key)

    with (
        postgres.sync_connect() as db,
        db.prepare('SELECT $n::int', row=scalar(int)) as stmt,
    ):
        params = Params(n=PgValue('12', type=Identifier('pg_catalog', 'int4')))
        assert stmt.fetch_one(params) == 12
        assert not params


def test_session_loss_closes_connection(postgres: Postgres) -> None:
    with (
        postgres.sync_connect() as db,
        db.prepare('SELECT pg_terminate_backend(pg_backend_pid())') as stmt,
    ):
        with pytest.raises(errors.ConnectionError) as lost:
            stmt.execute()
        assert lost.value.connection_invalidated
        assert db.closed and not db.is_open


def test_factory_failure_records_dispatch(postgres: Postgres) -> None:
    def fail(n: int) -> int:
        raise errors.DecodingError(f'bad row: {n}')

    with postgres.sync_connect() as db:
        db.execute('CREATE TEMP TABLE prepared_write(n int)')
        with db.prepare(
            'INSERT INTO prepared_write VALUES (1) RETURNING n', row=fail
        ) as stmt:
            with pytest.raises(errors.DecodingError) as rejected:
                stmt.fetch_one()
            assert rejected.value.dispatch_state == 'possibly_sent'
            assert rejected.value.connection_invalidated is False
        assert db.fetch_all('SELECT n FROM prepared_write', row=scalar(int)) == [1]
