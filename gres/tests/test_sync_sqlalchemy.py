"""Exercise the synchronous postgresql+gres SQLAlchemy 2.1 dialect (zero greenlet) and Alembic."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from pathlib import Path

    from conftest import Postgres
    from sqlalchemy.engine import Engine


def sync_engine_for(
    postgres: Postgres, *, connect_args: dict[str, Any] | None = None, **options: Any
) -> Engine:
    pytest.importorskip('sqlalchemy')
    from sqlalchemy import create_engine

    return create_engine(
        'postgresql+gres://',
        pool_size=1,
        max_overflow=0,
        connect_args={
            'host': postgres.host,
            'port': postgres.port,
            'user': 'gres_test',
            'dbname': 'postgres',
            'password': postgres.password,
            'sslrootcert': postgres.cert,
            **(connect_args or {}),
        },
        **options,
    )


def test_sync_sqlalchemy_buffered_streaming_and_pool_reset(
    postgres: Postgres,
) -> None:
    from sqlalchemy import text

    engine = sync_engine_for(postgres)
    try:
        assert engine.dialect.is_async is False
        with engine.begin() as db:
            pid = db.scalar(text('SELECT pg_backend_pid()'))
            db.exec_driver_sql('CREATE TEMP TABLE sync_sa_temp (n int)')
            db.exec_driver_sql('DROP TABLE IF EXISTS sync_sa_rows')
            db.exec_driver_sql('CREATE TABLE sync_sa_rows (n int)')
            db.execute(
                text('INSERT INTO sync_sa_rows VALUES (:n)'),
                [{'n': 1}, {'n': 2}, {'n': 3}, {'n': 4}],
            )
            with db.execution_options(stream_results=True, yield_per=2).execute(
                text('SELECT n FROM sync_sa_rows ORDER BY n')
            ) as result:
                assert result.fetchone() == (1,)
            # Early close preserves transaction and allows another query
            assert db.scalar(text('SELECT count(*) FROM sync_sa_rows')) == 4

        # Pool return resets temp tables and reuses backend session
        with engine.connect() as db:
            assert db.scalar(text('SELECT pg_backend_pid()')) == pid
            assert (
                db.scalar(text("SELECT to_regclass('pg_temp.sync_sa_temp') IS NULL"))
                is True
            )
            db.execute(text('INSERT INTO sync_sa_rows VALUES (99)'))
            db.rollback()
            assert db.scalars(text('SELECT n FROM sync_sa_rows ORDER BY n')).all() == [
                1,
                2,
                3,
                4,
            ]
        with engine.begin() as db:
            db.exec_driver_sql('DROP TABLE IF EXISTS sync_sa_rows')
    finally:
        engine.dispose()


def test_sync_sqlalchemy_isolation_characteristics_and_types(
    postgres: Postgres,
) -> None:
    from sqlalchemy import JSON, Interval, Uuid, bindparam, text
    from sqlalchemy.dialects.postgresql import INT4RANGE, JSONB
    from sqlalchemy.dialects.postgresql import Range as SARange

    reads: list[str] = []

    def decode(doc: str) -> object:
        reads.append(doc)
        return json.loads(doc)

    engine = sync_engine_for(postgres, json_deserializer=decode)
    try:
        with engine.connect().execution_options(
            isolation_level='SERIALIZABLE',
            postgresql_readonly=True,
            postgresql_deferrable=True,
        ) as db:
            assert (
                db.scalar(text("SELECT current_setting('transaction_isolation')"))
                == 'serializable'
            )
            assert (
                db.scalar(text("SELECT current_setting('transaction_read_only')"))
                == 'on'
            )
            assert (
                db.scalar(text("SELECT current_setting('transaction_deferrable')"))
                == 'on'
            )
            dialect: Any = engine.dialect
            assert dialect.get_readonly(db.connection.dbapi_connection) is True
            assert dialect.get_deferrable(db.connection.dbapi_connection) is True

        with engine.begin() as db:
            uid = uuid.uuid4()
            row = db.execute(
                text(
                    'SELECT :j AS j, :jb AS jb, CAST(:u AS uuid) AS u, CAST(:iv AS interval) AS iv, :r AS r'
                ).bindparams(
                    bindparam('j', type_=JSON()),
                    bindparam('jb', type_=JSONB()),
                    bindparam('u', type_=Uuid()),
                    bindparam('iv', type_=Interval()),
                    bindparam('r', type_=INT4RANGE()),
                ).columns(
                    j=JSON(),
                    jb=JSONB(),
                    u=Uuid(),
                    iv=Interval(),
                    r=INT4RANGE(),
                ),
                {
                    'j': {'k': 1},
                    'jb': [1, 2],
                    'u': uid,
                    'iv': timedelta(hours=2),
                    'r': SARange(1, 5),
                },
            ).one()
            assert row.j == {'k': 1}
            assert row.jb == [1, 2]
            assert row.u == uid
            assert row.iv == timedelta(hours=2)
            assert row.r == SARange(1, 5)
            assert len(reads) == 2
    finally:
        engine.dispose()


def test_sync_sqlalchemy_never_imports_greenlet(postgres: Postgres) -> None:
    script = """
import os, sys
from sqlalchemy import create_engine, text

engine = create_engine(
    'postgresql+gres://',
    connect_args={
        'host': os.environ['PG_H'],
        'port': int(os.environ['PG_P']),
        'user': 'gres_test',
        'dbname': 'postgres',
        'password': os.environ['PG_PW'],
        'sslrootcert': os.environ['PG_CERT'],
    },
)
try:
    with engine.begin() as db:
        assert db.scalar(text('SELECT 123')) == 123
finally:
    engine.dispose()
assert 'greenlet' not in sys.modules, 'greenlet must not be imported for sync engine'
print('ZERO_GREENLET_OK')
"""
    env = {
        **os.environ,
        'PG_H': postgres.host,
        'PG_P': str(postgres.port),
        'PG_PW': postgres.password,
        'PG_CERT': str(postgres.cert),
    }
    proc = subprocess.run(
        [sys.executable, '-c', script],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert 'ZERO_GREENLET_OK' in proc.stdout


def test_sync_sqlalchemy_alembic_migration(
    postgres: Postgres, tmp_path: Path
) -> None:
    pytest.importorskip('alembic')
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import text

    migrations = tmp_path / 'migrations'
    versions = migrations / 'versions'
    versions.mkdir(parents=True)
    (migrations / 'env.py').write_text(
        """from alembic import context
from sqlalchemy import engine_from_config, pool

config = context.config
connectable = config.attributes['connection']
context.configure(connection=connectable, target_metadata=None)
with context.begin_transaction():
    context.run_migrations()
""",
        encoding='utf-8',
    )
    (versions / '0001_init.py').write_text(
        """from alembic import op
import sqlalchemy as sa

revision = '0001'
down_revision = None
branch_labels = None
depends_on = None

def upgrade() -> None:
    op.create_table(
        'alembic_sync_items',
        sa.Column('id', sa.Integer(), primary_key=True),
        sa.Column('name', sa.String(64), nullable=False),
    )

def downgrade() -> None:
    op.drop_table('alembic_sync_items')
""",
        encoding='utf-8',
    )

    engine = sync_engine_for(postgres)
    try:
        with engine.begin() as conn:
            cfg = Config()
            cfg.set_main_option('script_location', str(migrations))
            cfg.attributes['connection'] = conn
            command.upgrade(cfg, 'head')
            conn.execute(
                text("INSERT INTO alembic_sync_items (id, name) VALUES (1, 'ok')")
            )
            assert (
                conn.scalar(text('SELECT name FROM alembic_sync_items WHERE id = 1'))
                == 'ok'
            )
            command.downgrade(cfg, 'base')
            assert (
                conn.scalar(text("SELECT to_regclass('public.alembic_sync_items')"))
                is None
            )
    finally:
        engine.dispose()
