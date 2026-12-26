"""Each worker owns a loopback PostgreSQL server, its credentials and its trust root."""

import asyncio
import os
import secrets
import shutil
import socket
import subprocess
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

import pytest
from gres import (
    Command,
    Connection,
    Identifier,
    Pool,
    Query,
    SyncConnection,
    SyncPool,
    scalar,
)

if TYPE_CHECKING:
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader


@dataclass(frozen=True)
class RecordedMetrics:
    """One application's recording SDK, independent of process-global providers."""

    provider: 'MeterProvider'
    reader: 'InMemoryMetricReader'

    def counts(self, name: str, key: str | None = None) -> dict[str, int | float]:
        from opentelemetry.sdk.metrics.export import Sum

        data = self.reader.get_metrics_data()
        if data is None:
            return {}
        return {
            str(p.attributes[key]) if key and p.attributes else '': p.value
            for resource in data.resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == name and isinstance(metric.data, Sum)
            for p in metric.data.data_points
        }


@pytest.fixture
def recorded_metrics() -> Iterator[RecordedMetrics]:
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    try:
        yield RecordedMetrics(provider, reader)
    finally:
        provider.shutdown()


@dataclass(frozen=True)
class Postgres:
    directory: str
    port: int
    cert: Path
    password: str
    log: Path

    @property
    def host(self) -> str:
        return 'localhost' if os.name == 'nt' else self.directory

    def connect(self, **settings: Any) -> Connection:
        settings.setdefault('dbname', 'postgres')
        return Connection(
            host=self.host,
            port=self.port,
            user='gres_test',
            sslrootcert=self.cert,
            password=self.password,
            **settings,
        )

    def pool(self, **settings: Any) -> Pool:
        settings.setdefault('dbname', 'postgres')
        return Pool(
            host=self.host,
            port=self.port,
            user='gres_test',
            sslrootcert=self.cert,
            password=self.password,
            **settings,
        )

    def sync_connect(self, **settings: Any) -> SyncConnection:
        settings.setdefault('dbname', 'postgres')
        return SyncConnection(
            host=self.host,
            port=self.port,
            user='gres_test',
            sslrootcert=self.cert,
            password=self.password,
            **settings,
        )

    @contextmanager
    def blocked_query(
        self, conn: SyncConnection
    ) -> Generator[Future[Command], None, None]:
        """Yield only when PostgreSQL confirms the worker owns the session."""
        pid = conn.backend_pid
        with (
            ThreadPoolExecutor(max_workers=1) as worker,
            self.sync_connect() as observer,
        ):
            observer.execute('SELECT pg_advisory_lock($1::bigint)', (pid,))
            query = worker.submit(
                conn.execute,
                'SELECT pg_advisory_xact_lock($1::bigint)',
                (pid,),
                timeout=10,
            )
            deadline = time.monotonic() + 3
            while not observer.fetch_one(
                'SELECT EXISTS (SELECT FROM pg_locks WHERE pid = $1 AND NOT granted)',
                (pid,),
                row=scalar(bool),
            ):
                if query.done():
                    query.result()
                    pytest.fail('query finished before the lock was released')
                if time.monotonic() >= deadline:
                    pytest.fail('query did not reach the lock wait')
                time.sleep(0.01)
            yield query

    def sync_pool(self, **settings: Any) -> SyncPool:
        settings.setdefault('dbname', 'postgres')
        return SyncPool(
            host=self.host,
            port=self.port,
            user='gres_test',
            sslrootcert=self.cert,
            password=self.password,
            **settings,
        )

    async def install_pgvector(self, db: Connection) -> None:
        """Install the extension in a nondefault schema, skipping only optional local coverage."""
        (available,) = await db.fetch_one(
            "SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name='vector')",
            row=tuple,
        )
        if not available:
            if os.environ.get('GRES_TEST_REQUIRE_PGVECTOR') == '1':
                pytest.fail(
                    'pgvector is required by this test run but is unavailable on the selected server'
                )
            pytest.skip('requires the pgvector server extension')
        await db.execute(
            'CREATE SCHEMA IF NOT EXISTS embedding; CREATE EXTENSION IF NOT EXISTS vector SCHEMA embedding'
        )

    async def create_opaque_text_type(
        self, name: Identifier, *, binary_input: bool = True
    ) -> None:
        """Install an application base type with UTF-8 wire I/O but no known driver codec."""
        *schema, local = name.parts
        args = {
            kind: Identifier(*schema, f'{local}_{kind}')
            for kind in ('input', 'output', 'receive', 'send')
        }
        receive_clause = Query('RECEIVE=$receive,', args) if binary_input else Query('')
        async with self.connect() as admin:
            await admin.execute(
                'CREATE TYPE $t; '
                "CREATE FUNCTION $input(cstring) RETURNS $t AS 'textin' LANGUAGE internal IMMUTABLE STRICT; "
                "CREATE FUNCTION $output($t) RETURNS cstring AS 'textout' LANGUAGE internal IMMUTABLE STRICT; "
                "CREATE FUNCTION $receive(internal) RETURNS $t AS 'textrecv' LANGUAGE internal IMMUTABLE STRICT; "
                "CREATE FUNCTION $send($t) RETURNS bytea AS 'textsend' LANGUAGE internal IMMUTABLE STRICT; "
                'CREATE TYPE $t (INPUT=$input, OUTPUT=$output, $binary SEND=$send, INTERNALLENGTH=VARIABLE)',
                {'t': name, 'binary': receive_clause, **args},
            )

    async def drop_hstore(self) -> None:
        """Remove every hstore installation and shadow type a test left in the shared database."""
        async with self.connect() as admin:
            await admin.execute(
                'DROP EXTENSION IF EXISTS hstore CASCADE; '
                'DROP SCHEMA IF EXISTS tags_ext CASCADE; '
                'DROP TYPE IF EXISTS public.hstore CASCADE'
            )

    @asynccontextmanager
    async def intercept(
        self,
        forward: Callable[[bytes, bytes], Awaitable[tuple[bool, bool]]],
        **settings: Any,
    ) -> AsyncGenerator[Connection, None]:
        """Intercept backend frames; the hook chooses delivery and whether to keep the socket open."""
        async with (
            self.intercept_port(forward) as port,
            Connection(
                host='127.0.0.1',
                port=port,
                sslmode='disable',
                user='gres_test',
                dbname='postgres',
                password=self.password,
                **settings,
            ) as db,
        ):
            yield db

    @asynccontextmanager
    async def intercept_port(
        self,
        forward: Callable[[bytes, bytes], Awaitable[tuple[bool, bool]]],
        *,
        listen: str = '127.0.0.1',
        port: int = 0,
        count_request_bytes: Callable[[int], None] | None = None,
    ) -> AsyncGenerator[int, None]:
        """Proxy endpoint shared by all physical sessions of a test resource."""

        # PostgreSQL cancellation opens a *second* socket. Join all handlers,
        # not a single Event that either connection could set before the other exits.
        async def proxy(
            client: asyncio.StreamReader, down: asyncio.StreamWriter
        ) -> None:
            try:
                server, up = await asyncio.open_connection('127.0.0.1', self.port)

                async def requests() -> None:
                    while chunk := await client.read(8192):
                        if count_request_bytes is not None:
                            count_request_bytes(len(chunk))
                        up.write(chunk)
                        await up.drain()
                    up.write_eof()

                sender = asyncio.create_task(requests())
                try:
                    while True:
                        tag = await server.readexactly(1)
                        size = await server.readexactly(4)
                        body = await server.readexactly(int.from_bytes(size, 'big') - 4)
                        send, keep = await forward(tag, body)
                        if send:
                            down.write(tag + size + body)
                            await down.drain()
                        if not keep:
                            break
                finally:
                    up.close()
                    sender.cancel()
                    await asyncio.gather(
                        sender, up.wait_closed(), return_exceptions=True
                    )
            except (asyncio.IncompleteReadError, ConnectionError):
                pass
            finally:
                down.close()
                await asyncio.gather(down.wait_closed(), return_exceptions=True)

        handlers: dict[asyncio.Task[None], asyncio.StreamWriter] = {}
        async with asyncio.TaskGroup() as group:

            def accept(
                client: asyncio.StreamReader, writer: asyncio.StreamWriter
            ) -> None:
                task = group.create_task(proxy(client, writer))
                handlers[task] = writer
                task.add_done_callback(handlers.pop)

            service = await asyncio.start_server(accept, listen, port)
            try:
                yield service.sockets[0].getsockname()[1]
            finally:
                service.close()
                for task, writer in handlers.items():
                    writer.close()
                    task.cancel()
                await service.wait_closed()


@pytest.fixture(scope='session')
def postgres(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Postgres]:
    yield from _postgres_server(tmp_path_factory.getbasetemp() / 'postgres.log')


@pytest.fixture(scope='session', params=['digest', '32'])
def postgres_pss(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[Postgres, bool]]:
    """The server leaf uses RSA-PSS with SHA-384; its issuer uses ordinary RSA."""
    salt = request.param
    for server in _postgres_server(
        tmp_path_factory.getbasetemp() / f'postgres-pss-{salt}.log',
        '-sha384',
        '-sigopt',
        'rsa_padding_mode:pss',
        '-sigopt',
        f'rsa_pss_saltlen:{salt}',
    ):
        yield server, salt == 'digest'


def _postgres_server(log: Path, *leaf_signature: str) -> Iterator[Postgres]:
    initdb = shutil.which('initdb')
    if initdb is None:
        pytest.fail(
            'PostgreSQL server binaries (initdb and pg_ctl) are required on PATH'
        )
    pg_ctl = str(Path(initdb).with_name('pg_ctl' + Path(initdb).suffix))
    with TemporaryDirectory(prefix='gres-') as directory:
        data = Path(directory) / 'data'
        env = {'PATH': os.environ['PATH'], 'LC_ALL': 'C', 'HOME': directory}
        if os.name == 'nt':
            env.update({
                k: os.environ[k]
                for k in ('SYSTEMROOT', 'TEMP', 'TMP')
                if k in os.environ
            })
        cert = Path(directory) / 'server.crt'
        key = Path(directory) / 'server.key'
        root = Path(directory) / 'ca.crt'

        def openssl(*args: str | Path) -> None:
            subprocess.run(
                ['openssl', *args],
                cwd=directory,
                check=True,
                capture_output=True,
                timeout=15,
            )

        openssl(
            'req',
            '-x509',
            '-newkey',
            'rsa:2048',
            '-nodes',
            '-days',
            '1',
            '-subj',
            '/CN=Gres Test CA',
            '-addext',
            'basicConstraints=critical,CA:TRUE',
            '-keyout',
            'ca.key',
            '-out',
            root,
        )
        openssl(
            'req',
            '-new',
            '-newkey',
            'rsa:2048',
            '-nodes',
            '-subj',
            '/CN=localhost',
            '-keyout',
            key,
            '-out',
            'server.csr',
        )
        extensions = Path(directory) / 'server.extensions'
        extensions.write_text(
            'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n'
        )
        openssl(
            'x509',
            '-req',
            '-days',
            '1',
            '-in',
            'server.csr',
            '-CA',
            root,
            '-CAkey',
            'ca.key',
            '-extfile',
            extensions,
            *leaf_signature,
            '-out',
            cert,
        )
        password = secrets.token_hex(24)
        pwfile = Path(directory) / 'initdb.password'
        pwfile.write_text(password + '\n')
        subprocess.run(
            [
                initdb,
                '-D',
                data,
                '--no-locale',
                '--encoding=UTF8',
                '--auth-local=trust',
                '--auth-host=scram-sha-256',
                f'--pwfile={pwfile}',
                '-U',
                'gres_test',
            ],
            env=env,
            check=True,
            capture_output=True,
            timeout=30,
        )
        pwfile.unlink()
        # One database requires TLS before HBA authentication. The default database allows
        # either transport so tests can distinguish pre-auth retry from credential replay.
        hba = data / 'pg_hba.conf'
        validator = os.environ.get('GRES_TEST_OAUTH_VALIDATOR')
        auth_rules = 'hostnossl gres_tls_only all 127.0.0.1/32 reject\n'
        auth_rules += 'hostssl postgres gres_trust_reader 127.0.0.1/32 trust\n'
        auth_rules += 'host postgres gres_md5_reader 127.0.0.1/32 md5\n'
        if os.name == 'nt':
            auth_rules += 'hostssl postgres gres_sspi_reader 127.0.0.1/32 sspi\n'
        if validator:
            auth_rules += 'host gres_oauth gres_reader 127.0.0.1/32 oauth issuer="https://issuer.invalid" scope="database"\n'
        hba.write_text(auth_rules + hba.read_text())

        def quote(path: Path) -> str:
            return "'" + path.as_posix().replace("'", "''") + "'"

        with socket.socket() as reserved:
            reserved.bind(('127.0.0.1', 0))
            port = reserved.getsockname()[1]
        with (data / 'postgresql.conf').open('a') as config:
            config.write(
                f"\nlisten_addresses='127.0.0.1'\nport={port}\nssl=on\nssl_cert_file={quote(cert)}\nssl_key_file={quote(key)}\nssl_ca_file={quote(root)}\n"
            )
            if validator:
                config.write(
                    f'oauth_validator_libraries={quote(Path(validator).resolve(strict=True))}\n'
                    "log_connections='receipt'\n"
                )
            if os.name != 'nt':
                config.write(f'unix_socket_directories={quote(Path(directory))}\n')
        started = False
        try:
            subprocess.run(
                [pg_ctl, '-D', data, '-l', str(log), '-w', '-t', '15', 'start'],
                env=env,
                check=True,
            )
            started = True
            yield Postgres(directory, port, root, password, log)
        finally:
            # pg_ctl can time out while the postmaster is still starting.
            if started or (data / 'postmaster.pid').exists():
                subprocess.run(
                    [pg_ctl, '-D', data, '-w', '-t', '15', '-m', 'immediate', 'stop'],
                    env=env,
                    check=True,
                )


@pytest.fixture(scope='module')
def standby_port(
    postgres: Postgres, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[int]:
    """Share one read-only replica of this worker's primary across the opening tests."""
    # The copy lives only as long as the test cluster. Don't sync the entire
    # backup to disk here or again at recovery startup. Keep the primary durable.
    directory = tmp_path_factory.mktemp('standby')
    data = directory / 'replica'
    subprocess.run(
        [
            'pg_basebackup',
            '-D',
            data,
            '-h',
            'localhost',
            '-p',
            str(postgres.port),
            '-U',
            'gres_test',
            '-w',
            '--checkpoint=fast',
            '--no-estimate-size',
            '--no-sync',
            '--verbose',
            '--write-recovery-conf',
        ],
        env={
            **os.environ,
            'PGPASSWORD': postgres.password,
            'PGSSLMODE': 'verify-full',
            'PGHOSTADDR': '127.0.0.1',
            'PGSSLROOTCERT': str(postgres.cert),
        },
        check=True,
        # Cold Windows runners can take over 40s to copy the cluster. Bound
        # the setup subprocess separately from the driver's own deadlines.
        timeout=120 if os.environ.get('RUNNER_OS') == 'Windows' else 40,
    )
    with socket.socket() as reserved:
        reserved.bind(('127.0.0.1', 0))
        port = reserved.getsockname()[1]
    ctl = ['pg_ctl', '-D', str(data), '-w', '-t', '15']
    started = False
    try:
        subprocess.run(
            [
                *ctl,
                '-l',
                str(directory / 'standby.log'),
                '-o',
                f'-F -p {port}',
                'start',
            ],
            check=True,
            timeout=20,
        )
        started = True
        yield port
    finally:
        if started or (data / 'postmaster.pid').exists():
            subprocess.run([*ctl, '-m', 'immediate', 'stop'], check=True, timeout=20)
        shutil.rmtree(data)
