"""Opening a session: endpoints, transport security, credentials and host selection."""

from __future__ import annotations

import asyncio
import sys
from typing import TYPE_CHECKING, Any

import pytest
from gres import Connection, Literal, errors, scalar

if TYPE_CHECKING:
    import typing
    from pathlib import Path

    from conftest import Postgres
    from gres import (
        ChannelBinding,
        KeyPasswordProvider,
        KeyPasswordRequest,
        OAuthProvider,
        PasswordMechanism,
        PasswordRequest,
        SSLMode,
        TargetSessionAttrs,
        TLSVersion,
    )


@pytest.mark.skipif(
    sys.platform != 'linux', reason='inspects Linux client socket options'
)
def test_tcp_options_reach_client_socket(postgres: Postgres) -> None:
    import os
    import socket

    user_timeout = getattr(socket, 'TCP_USER_TIMEOUT', None)
    assert isinstance(user_timeout, int), 'Linux socket module lacks TCP_USER_TIMEOUT'

    def options(port: int) -> tuple[int, ...]:
        # Duplicate the process-owned TCP socket that PostgreSQL identified. Closing the
        # duplicate does not close the live driver session or expose its fd in the API.
        for fd in os.listdir('/proc/self/fd'):
            try:
                sock = socket.fromfd(int(fd), socket.AF_INET, socket.SOCK_STREAM)
            except OSError:
                continue
            with sock:
                try:
                    addr = sock.getsockname()
                except OSError:
                    continue
                if not isinstance(addr, tuple) or addr != ('127.0.0.1', port):
                    continue
                return (
                    sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE),
                    *(
                        sock.getsockopt(socket.IPPROTO_TCP, opt)
                        for opt in (
                            socket.TCP_KEEPIDLE,
                            socket.TCP_KEEPINTVL,
                            socket.TCP_KEEPCNT,
                            user_timeout,
                        )
                    ),
                )
        raise AssertionError('could not identify the connected client socket')

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as fresh:
        system_idle, system_interval = (
            fresh.getsockopt(socket.IPPROTO_TCP, opt)
            for opt in (socket.TCP_KEEPIDLE, socket.TCP_KEEPINTVL)
        )

    async def run() -> None:
        from gres import Pool

        async with Pool(
            'keepalives_idle=37 keepalives_interval=8 keepalives_count=4 tcp_user_timeout=1501',
            host='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslmode='disable',
            password=postgres.password,
            keepalives_interval=9,
        ) as db:
            assert options(
                await db.fetch_one('SELECT inet_client_port()', row=scalar(int))
            ) == (1, 37, 9, 4, 1501)
        async with Connection(
            'keepalives=0',
            host='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslmode='disable',
            password=postgres.password,
        ) as db:
            assert (
                options(
                    await db.fetch_one('SELECT inet_client_port()', row=scalar(int))
                )[0]
                == 0
            )
        # Zero selects the system default for each option independently.
        async with Connection(
            'keepalives_idle=0 keepalives_interval=0 keepalives_count=3 tcp_user_timeout=0',
            host='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslmode='disable',
            password=postgres.password,
        ) as db:
            assert options(
                await db.fetch_one('SELECT inet_client_port()', row=scalar(int))
            ) == (1, system_idle, system_interval, 3, 0)

    asyncio.run(run())


def test_scram_binding_uses_rsa_pss_signature_parameters(
    postgres_pss: tuple[Postgres, bool],
) -> None:
    async def run() -> None:
        server, webpki_verifiable = postgres_pss
        async with Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=server.port,
            user='gres_test',
            dbname='postgres',
            password=server.password,
            sslmode='verify-full' if webpki_verifiable else 'require',
            sslrootcert=server.cert if webpki_verifiable else None,
            channel_binding='require',
        ) as db:
            assert await db.fetch_one('SELECT current_user', row=tuple) == (
                'gres_test',
            )

    asyncio.run(run())


def test_tls_authentication(postgres: Postgres) -> None:
    def remote(host: str, password: str) -> Connection:
        return Connection(
            host=host,
            port=postgres.port,
            dbname='postgres',
            user='gres_test',
            password=password,
            sslrootcert=postgres.cert,
            channel_binding='require',
        )

    async def run() -> None:
        async with remote('localhost', postgres.password) as db:
            assert (
                await db.execute(
                    'SELECT 1 FROM pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl'
                )
            ).row_count == 1
        with pytest.raises(errors.ConnectionError):
            await remote('127.0.0.1', postgres.password).open()
        with pytest.raises(errors.ServerError) as rejection:
            await remote('localhost', postgres.password + 'x').open()
        assert rejection.value.sqlstate == '28P01'
        with pytest.raises(errors.ConfigurationError, match='SCRAM'):
            await Connection(
                host='127.0.0.1',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                channel_binding='require',
                sslmode='disable',
            ).open()

    asyncio.run(run())


def test_tls_policy_and_revocation(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import subprocess
    from pathlib import Path

    ca_dir = Path(postgres.directory)
    crl = tmp_path / 'revocation.pem'
    config = tmp_path / 'ca.cnf'
    config.write_text(
        f'[ca]\ndefault_ca=issuer\n[issuer]\ndatabase={tmp_path.as_posix()}/index\ncertificate={postgres.cert.as_posix()}\nprivate_key={ca_dir.as_posix()}/ca.key\ndefault_md=sha256\ndefault_crl_days=1\ncrlnumber={tmp_path.as_posix()}/number\n'
    )
    (tmp_path / 'index').touch()
    (tmp_path / 'number').write_text('01\n')

    def ca(*args: str) -> None:
        subprocess.run(
            ['openssl', 'ca', '-batch', '-config', str(config), *args],
            check=True,
            capture_output=True,
            timeout=10,
        )

    ca('-gencrl', '-out', str(crl))

    def remote(
        host: str = 'localhost',
        *,
        sslsni: bool | None = None,
        sslmode: SSLMode | None = None,
        ssl_min_protocol_version: TLSVersion | None = None,
        ssl_max_protocol_version: TLSVersion | typing.Literal[''] | None = None,
    ) -> Connection:
        return Connection(
            host=host,
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            sslcrl=crl,
            sslsni=sslsni,
            sslmode=sslmode,
            ssl_min_protocol_version=ssl_min_protocol_version,
            ssl_max_protocol_version=ssl_max_protocol_version,
        )

    async def run() -> None:
        monkeypatch.setenv('PGSSLMAXPROTOCOLVERSION', 'TLSv1.2')
        query = 'SELECT version FROM pg_stat_ssl WHERE pid=pg_backend_pid()'
        async with remote(sslsni=False) as db:
            assert await db.fetch_one(query, row=scalar(str)) == 'TLSv1.2'
        for maximum in ('TLSv1.3', ''):
            async with remote(
                ssl_min_protocol_version='TLSv1.3', ssl_max_protocol_version=maximum
            ) as db:
                assert await db.fetch_one(query, row=scalar(str)) == 'TLSv1.3'
        with pytest.raises(errors.ConfigurationError, match='exceeds'):
            await remote(ssl_min_protocol_version='TLSv1.3').open()
        with pytest.raises(errors.ConnectionError):
            await remote('not-on-certificate.invalid', sslsni=False).open()
        async with remote('not-on-certificate.invalid', sslmode='verify-ca') as db:
            assert await db.fetch_one(query, row=scalar(str)) == 'TLSv1.2'
        # Encryption-only is explicitly selected; it does not acquire CA or hostname checks.
        async with Connection(
            host='not-on-certificate.invalid',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslmode='require',
            channel_binding='require',
        ) as db:
            assert await db.fetch_one(query, row=scalar(str)) == 'TLSv1.2'
        ca('-revoke', str(ca_dir / 'server.crt'))
        ca('-gencrl', '-out', str(crl))
        for mode in ('verify-ca', 'verify-full'):
            with pytest.raises(errors.ConnectionError, match=r'[Rr]evoked'):
                await remote(sslmode=mode).open()

    asyncio.run(run())


def test_transport_selection_and_no_password_replay(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE DATABASE gres_tls_only')
        requests: list[PasswordMechanism] = []
        password = postgres.password

        async def supply(request: PasswordRequest) -> str:
            requests.append(request.mechanism)
            return password

        def remote(
            mode: SSLMode,
            database: str = 'postgres',
            binding: ChannelBinding = 'prefer',
        ) -> Connection:
            return Connection(
                host='localhost',
                hostaddr='127.0.0.1',
                port=postgres.port,
                user='gres_test',
                dbname=database,
                password=supply,
                sslmode=mode,
                channel_binding=binding,
            )

        sql = 'SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()'
        cases: list[tuple[SSLMode, str, ChannelBinding, bool]] = [
            ('allow', 'postgres', 'prefer', False),
            ('allow', 'gres_tls_only', 'prefer', True),
            ('prefer', 'postgres', 'prefer', True),
            ('allow', 'postgres', 'require', True),
        ]
        for mode, database, binding, expected in cases:
            requests.clear()
            async with remote(mode, database, binding) as db:
                assert await db.fetch_one(sql, row=scalar(bool)) is expected
            assert requests == ['scram-sha-256-plus' if expected else 'scram-sha-256']
        password += 'wrong'
        requests.clear()
        with pytest.raises(errors.ServerError) as err:
            await remote('allow').open()
        assert err.value.sqlstate == '28P01' and requests == ['scram-sha-256']

    asyncio.run(run())


@pytest.mark.parametrize('answer', [b'N', b'!', b'S'])
def test_prefer_only_retries_plaintext_on_explicit_refusal(answer: bytes) -> None:
    async def run() -> None:
        requests: list[bytes] = []
        after_reply: list[bytes] = []

        async def handle(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                requests.append(await reader.readexactly(8))
                writer.write(answer)
                await writer.drain()
                if answer == b'S':
                    # A TLS ClientHello follows S. Close before the handshake completes.
                    after_reply.append(await reader.readexactly(1))
                elif answer == b'N':
                    length = int.from_bytes(await reader.readexactly(4), 'big')
                    after_reply.append(await reader.readexactly(length - 4))
                else:
                    after_reply.append(await reader.read(1))
            finally:
                writer.close()
                await writer.wait_closed()

        async with asyncio.TaskGroup() as group:

            def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
                group.create_task(handle(r, w))

            async with await asyncio.start_server(accept, '127.0.0.1', 0) as server:
                port = server.sockets[0].getsockname()[1]
                with pytest.raises(errors.ConnectionError):
                    await Connection(
                        host='127.0.0.1',
                        port=port,
                        user='gres_probe',
                        dbname='postgres',
                        sslmode='prefer',
                    ).open()
        assert requests == [bytes.fromhex('0000000804d2162f')]
        if answer == b'N':
            assert b'user\0gres_probe\0' in after_reply[0]
        else:
            assert after_reply == ([b'\x16'] if answer == b'S' else [b''])

    asyncio.run(run())


def test_oauth_discovery_on_verified_endpoint(
    postgres: Postgres, tmp_path: Path
) -> None:
    import os

    from gres import OAuthRequest

    if not os.environ.get('GRES_TEST_OAUTH_VALIDATOR'):
        pytest.skip('requires PostgreSQL OAuth test validator')

    async def run() -> None:
        async with postgres.connect() as admin:
            await admin.execute('CREATE DATABASE gres_oauth')
            await admin.execute('CREATE ROLE gres_reader LOGIN')
        root = tmp_path / 'ca.pem'
        root.write_bytes(postgres.cert.read_bytes())
        requests: list[OAuthRequest] = []

        async def token(request: OAuthRequest) -> str | None:
            requests.append(request)
            if request.discovery is None:
                return None
            assert (
                request.discovery.discovery_url
                == 'https://issuer.invalid/.well-known/openid-configuration'
                and request.discovery.scope == 'database'
            )
            root.unlink()  # The second socket must reuse the originally loaded trust policy.
            return 'gres-probe-token'

        def remote(
            credential: str | OAuthProvider,
            *,
            mode: SSLMode = 'verify-full',
            binding: ChannelBinding = 'prefer',
            attrs: TargetSessionAttrs = 'any',
        ) -> Connection:
            return Connection(
                host='localhost',
                hostaddr='127.0.0.1',
                port=postgres.port,
                user='gres_reader',
                dbname='gres_oauth',
                sslmode=mode,
                sslrootcert=root if mode == 'verify-full' else None,
                target_session_attrs=attrs,
                cleanup_timeout=0.1,
                oauth_token=credential,
                channel_binding=binding,
            )

        async with remote(token) as db:
            assert await db.fetch_one(
                'SELECT current_user,current_database()', row=tuple
            ) == ('gres_reader', 'gres_oauth')
        assert (
            len(requests) == 2
            and requests[0].target == requests[1].target
            and requests[0].target.hostaddr == '127.0.0.1'
        )
        root.write_bytes(postgres.cert.read_bytes())
        async with remote('gres-probe-token') as db:
            assert await db.fetch_one('SELECT 42', row=scalar(int)) == 42
        for supplied in ('', 'rejected-token'):
            with pytest.raises(errors.ServerError) as rejected:
                await remote(supplied).open()
            assert rejected.value.sqlstate == '28000'
        requests.clear()
        incompatible: list[tuple[SSLMode, ChannelBinding]] = [
            ('disable', 'prefer'),
            ('require', 'prefer'),
            ('verify-full', 'require'),
        ]
        for mode, binding in incompatible:
            with pytest.raises(errors.ConfigurationError):
                await remote(token, mode=mode, binding=binding).open()
        assert not requests

        async def cached(request: OAuthRequest) -> str:
            requests.append(request)
            assert request.discovery is None
            return 'gres-probe-token'

        # Only a primary is configured. prefer-standby must make a fresh attempt
        # after rejecting that primary on the first pass, not reuse its token.
        async with remote(cached, attrs='prefer-standby') as db:
            assert (
                await db.fetch_one('SELECT current_user', row=scalar(str))
                == 'gres_reader'
            )
        assert len(requests) == 2

        entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def late(request: OAuthRequest) -> str | None:
            if request.discovery is None:
                return None
            entered.set()
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
            return 'gres-probe-token'

        db = remote(late)
        opening = asyncio.create_task(db.open())
        log = postgres.log
        try:
            await asyncio.wait_for(entered.wait(), 3)
            receipts = log.read_bytes().count(b'connection received:')
            assert receipts > 0
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening
            await asyncio.wait_for(cancelled.wait(), 3)
            with pytest.raises(errors.TimeoutError, match='cleanup'):
                await db.aclose()
        finally:
            release.set()
            await db.aclose()
        assert log.read_bytes().count(b'connection received:') == receipts

    asyncio.run(run())


def test_connection_string_and_service(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from gres import Pool

    servicefile = tmp_path / 'services.conf'
    profile = (
        f'[catalog]\nhost=localhost\nhostaddr=127.0.0.1\nport={postgres.port}\n'
        f'sslrootcert={postgres.cert}\npassword={postgres.password}\nuser=gres_test\n'
        'user=wrong\ndbname=postgres\napplication_name=profile\n'
    )
    servicefile.write_text('[unrelated]\nunknown=ignored\n' + profile)
    monkeypatch.setenv('PGSERVICEFILE', str(servicefile))
    monkeypatch.setenv('PGSERVICE', 'no-such-service')
    monkeypatch.setenv('PGUSER', 'wrong')
    monkeypatch.setenv('PGAPPNAME', 'environment')

    async def run() -> None:
        sql = "SELECT current_user, current_database(), current_setting('application_name')"
        async with (
            Pool(
                'postgresql:///postgres?service=catalog&application_name=uri%20literal+plus',
                max_size=2,
            ) as pool,
            pool.connection() as first,
        ):
            assert await first.fetch_one(sql, row=tuple) == (
                'gres_test',
                'postgres',
                'uri literal+plus',
            )
            servicefile.write_text('[catalog]\nunknown=refuse\n')
            assert await pool.fetch_one(sql, row=tuple) == (
                'gres_test',
                'postgres',
                'uri literal+plus',
            )
        retry = Connection(
            r"service=ignored application_name='keyword \'quoting\' and \\ slash'",
            service='catalog',
        )
        with pytest.raises(errors.ConfigurationError, match='unknown'):
            await retry.open()
        servicefile.write_text(profile)
        async with retry:
            assert await retry.fetch_one(sql, row=tuple) == (
                'gres_test',
                'postgres',
                "keyword 'quoting' and \\ slash",
            )
        async with Connection(
            'postgresql://wrong:wrong@localhost:1/postgres?service=catalog',
            port=postgres.port,
            user='gres_test',
            password=postgres.password,
            application_name='explicit',
        ) as db:
            assert await db.fetch_one(sql, row=tuple) == (
                'gres_test',
                'postgres',
                'explicit',
            )
        for malformed in [
            'postgresql://u:private@localhost/db?options=%GG',
            "password='private",
            'postgresql:///db?sslenable=private',
        ]:
            with pytest.raises(errors.ConfigurationError) as err:
                await Connection(malformed).open()
            assert 'private' not in str(err.value)
        # A standard libpq keyword that Gres does not implement is named in the error.
        with pytest.raises(errors.ConfigurationError, match='OAuthProvider') as err:
            await Connection('postgresql:///db?oauth_ca_file=/etc/ca.pem').open()
        assert 'oauth_ca_file' in str(err.value)
        with pytest.raises(
            errors.ConfigurationError, match='libpq parameter sslcrldir'
        ):
            await Connection('dbname=db sslcrldir=/etc/crl').open()
        # Settings Gres already satisfies are accepted; a demand it cannot meet is not.
        monkeypatch.delenv('PGSERVICE')
        for inert in ('gssencmode=require', 'gssdelegation=1', 'sslcompression=yes'):
            with pytest.raises(errors.ConfigurationError, match=inert.split('=')[0]):
                await Connection(f'dbname=db {inert}').open()
        async with Connection(
            'gssencmode=disable gssdelegation=0 sslcompression=0',
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            password=postgres.password,
            sslrootcert=postgres.cert,
            dbname='postgres',
        ) as db:
            assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1
        # An unimplemented security setting in the environment is not dropped.
        monkeypatch.setenv('PGSSLCRLDIR', '/etc/crl')
        with pytest.raises(errors.ConfigurationError, match='PGSSLCRLDIR'):
            await Connection('dbname=db').open()
        monkeypatch.delenv('PGSSLCRLDIR')

    asyncio.run(run())


def test_connection_without_user_profile(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pathlib import Path

    def no_home(_cls: type[Path]) -> Path:
        raise RuntimeError('no account directory')

    monkeypatch.setattr(Path, 'home', classmethod(no_home))
    monkeypatch.delenv('APPDATA', raising=False)
    monkeypatch.setenv('PGSERVICEFILE', '')
    monkeypatch.setenv('PGSYSCONFDIR', str(tmp_path))
    (tmp_path / 'pg_service.conf').write_text(
        '[gres_profileless]\napplication_name=system-service\n'
    )

    async def run() -> None:
        async with Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
            sslcertmode='disable',
            service='gres_profileless',
        ) as db:
            assert await db.fetch_one('SHOW application_name', row=tuple) == (
                'system-service',
            )

    asyncio.run(run())


@pytest.mark.parametrize('pooled', [False, True])
def test_cancel_configuration_read(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pooled: bool
) -> None:
    import os
    import threading

    from gres import Pool

    path = tmp_path / 'services.conf'
    path.write_text(
        f'[local]\nhost={postgres.host}\nport={postgres.port}\nuser=gres_test\ndbname=postgres\nsslrootcert={postgres.cert}\n'
    )

    async def run() -> None:
        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        opens = 0
        native_open = os.open

        def delayed(
            name: str | bytes | os.PathLike[str] | os.PathLike[bytes],
            flags: int,
            mode: int = 0o777,
            *,
            dir_fd: int | None = None,
        ) -> int:
            nonlocal opens
            if name == str(path):
                opens += 1
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise AssertionError('configuration reader not released')
            return native_open(name, flags, mode, dir_fd=dir_fd)

        monkeypatch.setattr(os, 'open', delayed)
        resource = (Pool if pooled else Connection)(
            'service=local',
            servicefile=path,
            password=postgres.password,
            open_timeout=0.2,
            cleanup_timeout=0.04,
        )
        opening = asyncio.create_task(resource.open())
        try:
            await asyncio.wait_for(entered.wait(), 2)
            opening.cancel()
            with pytest.raises(asyncio.CancelledError):
                await opening
            with pytest.raises(errors.TimeoutError):
                await resource.open()
            assert opens == 1
            with pytest.raises(errors.TimeoutError, match='pending'):
                await resource.aclose()
        finally:
            release.set()
            await asyncio.gather(opening, return_exceptions=True)
            await resource.aclose()
        with pytest.raises(errors.InterfaceError):
            await resource.open()

    asyncio.run(run())


def test_password_file(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    path = tmp_path / 'pgpass'
    monkeypatch.delenv('PGPASSWORD', raising=False)
    monkeypatch.setenv('PGPASSFILE', str(path))

    def connect(password: str | None = None) -> Connection:
        return Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslrootcert=postgres.cert,
            password=password,
        )

    async def run() -> None:
        prefix = f'localhost:{postgres.port}:postgres:gres_test:'
        path.write_text(
            f'# ignored\n127.0.0.1:*:*:*:wrong\n{prefix}{postgres.password}\r\n*:*:*:*:wrong\n',
            newline='',
        )
        path.chmod(0o600)
        async with connect() as db:
            assert (
                await db.fetch_one('SELECT current_user', row=scalar()) == 'gres_test'
            )
        with pytest.raises(errors.ServerError) as explicit:
            await connect(postgres.password + '!').open()
        assert explicit.value.sqlstate == '28P01'
        path.write_text(f'*:*:*:*:wrong\n{prefix}{postgres.password}\n')
        with pytest.raises(errors.ServerError) as rotated:
            await connect().open()
        assert rotated.value.sqlstate == '28P01'
        if os.name != 'nt':
            path.chmod(0o640)
            with pytest.raises(errors.ConfigurationError, match='permissions'):
                await connect().open()
            async with connect(postgres.password) as db:
                assert await db.fetch_one('SELECT 1', row=scalar()) == 1

    asyncio.run(run())


def test_password_provider(postgres: Postgres) -> None:
    import os
    from contextvars import ContextVar

    async def run() -> None:
        marker = ContextVar[str]('marker')
        marker.set('opening')
        loop = asyncio.get_running_loop()
        seen: list[PasswordRequest] = []

        async def provider(request: PasswordRequest) -> str:
            assert asyncio.get_running_loop() is loop
            assert marker.get() == 'opening'
            seen.append(request)
            return postgres.password

        async with Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            sslrootcert=postgres.cert,
            channel_binding='require',
            password=provider,
        ) as db:
            assert (
                await db.fetch_one('SELECT current_user::text', row=scalar(str))
                == 'gres_test'
            )
        (challenge,) = seen
        assert challenge.mechanism == 'scram-sha-256-plus'
        assert (
            challenge.target.host,
            challenge.target.hostaddr,
            challenge.target.port,
            challenge.target.user,
            challenge.target.dbname,
        ) == ('localhost', '127.0.0.1', postgres.port, 'gres_test', 'postgres')
        if os.name != 'nt':
            async with Connection(
                host=postgres.host,
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                password=provider,
            ) as db:
                assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1
            assert len(seen) == 1

        class SecretStoreUnavailableError(Exception):
            pass

        async def refused(_: PasswordRequest) -> str:
            raise SecretStoreUnavailableError

        with pytest.raises(
            errors.ConfigurationError, match='credential provider failed'
        ) as failed:
            await Connection(
                host='localhost',
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=refused,
            ).open()
        assert isinstance(failed.value.__cause__, SecretStoreUnavailableError)

    asyncio.run(run())


def test_host_timeout_does_not_wait_for_provider_cleanup(postgres: Postgres) -> None:
    async def run() -> None:
        cancelled, release = asyncio.Event(), asyncio.Event()

        async def provider(_: PasswordRequest) -> str:
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
            return postgres.password

        connection = Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=provider,
            sslrootcert=postgres.cert,
            connect_timeout=0.3,
            cleanup_timeout=0.05,
        )
        opening = asyncio.create_task(connection.open())
        try:
            await asyncio.wait_for(cancelled.wait(), 3)
            done, _ = await asyncio.wait({opening}, timeout=1)
            assert opening in done, (
                'connect_timeout waited for a cancelled provider to finish'
            )
            with pytest.raises(errors.TimeoutError, match='timed out'):
                await opening
            with pytest.raises(
                errors.TimeoutError, match='cleanup is still pending'
            ) as pending:
                await connection.aclose()
            assert pending.value.dispatch_state is None
        finally:
            release.set()
            await asyncio.gather(opening, return_exceptions=True)
            await connection.aclose()

    asyncio.run(run())


def test_credential_free_failover_during_provider_retirement(
    postgres: Postgres,
) -> None:
    import os

    if os.name == 'nt':
        pytest.skip('requires the trusted local Unix socket')

    async def run() -> None:
        release = asyncio.Event()
        calls: list[str] = []

        async def provider(request: PasswordRequest) -> str:
            calls.append(request.target.host)
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                await release.wait()
            return postgres.password

        db = Connection(
            host=('localhost', postgres.host),
            hostaddr=('127.0.0.1', ''),
            port=postgres.port,
            dbname='postgres',
            user='gres_test',
            sslrootcert=postgres.cert,
            password=provider,
            connect_timeout=0.3,
            cleanup_timeout=0.05,
        )
        try:
            await db.open()
            assert await db.fetch_one(
                'SELECT inet_client_addr() IS NULL', row=scalar(bool)
            )
            assert calls == ['localhost']
            with pytest.raises(errors.TimeoutError, match='cleanup'):
                await db.aclose()
        finally:
            release.set()
            await db.aclose()

    asyncio.run(run())


def test_client_certificate(
    postgres: Postgres, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import subprocess
    from secrets import token_hex

    passphrase = token_hex(16)
    cert = tmp_path / 'client.crt'
    key = tmp_path / 'client.key'

    def openssl(*args: str | Path) -> None:
        subprocess.run(
            ['openssl', *args],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            timeout=15,
        )

    openssl(
        'req',
        '-new',
        '-newkey',
        'ec',
        '-pkeyopt',
        'ec_paramgen_curve:P-256',
        '-subj',
        '/CN=Gres Client',
        '-keyout',
        key,
        '-passout',
        f'pass:{passphrase}',
        '-out',
        'client.csr',
    )
    openssl(
        'x509',
        '-req',
        '-in',
        'client.csr',
        '-CA',
        postgres.cert,
        '-CAkey',
        postgres.cert.with_name('ca.key'),
        '-days',
        '1',
        '-out',
        cert,
    )

    async def read_identity(
        *,
        secret: str | bytes | KeyPasswordProvider,
        direct: bool = False,
        disable: bool = False,
        database_password: str | None = postgres.password,
        keyfile: Path = key,
    ) -> str | None:
        async with Connection(
            host='localhost',
            port=postgres.port,
            user='gres_test',
            dbname='postgres',
            password=database_password,
            sslrootcert=postgres.cert,
            sslcert=cert,
            sslkey=keyfile,
            sslpassword=secret,
            sslcertmode='disable' if disable else 'require',
            sslnegotiation='direct' if direct else 'postgres',
        ) as db:
            (dn,) = await db.fetch_one(
                'SELECT client_dn FROM pg_stat_ssl WHERE pid=pg_backend_pid()',
                row=tuple[str | None],
            )
            return dn

    async def run() -> None:
        calls: list[Path] = []

        async def unlock(request: KeyPasswordRequest) -> bytes:
            calls.append(request.keyfile)
            return passphrase.encode()

        assert await read_identity(secret=unlock) == '/CN=Gres Client'
        assert calls == [key]
        assert await read_identity(secret=unlock, disable=True) is None
        plain = tmp_path / 'plain.key'
        openssl('pkey', '-in', key, '-passin', f'pass:{passphrase}', '-out', plain)
        assert await read_identity(secret=unlock, keyfile=plain) == '/CN=Gres Client'
        assert calls == [key]
        monkeypatch.delenv('PGPASSWORD', raising=False)
        with pytest.raises(
            errors.ConfigurationError, match='server requires a password'
        ):
            await read_identity(secret=unlock, database_password=None)
        assert calls == [key, key]
        assert await read_identity(secret=passphrase.encode()) == '/CN=Gres Client'
        assert await read_identity(secret=passphrase, direct=True) == '/CN=Gres Client'
        assert await read_identity(secret=passphrase + '!', disable=True) is None
        with pytest.raises(errors.ConfigurationError, match='decrypt'):
            await read_identity(secret=passphrase + '!')
        if os.name != 'nt':
            key.chmod(0o644)
            with pytest.raises(errors.ConfigurationError, match='permissions'):
                await read_identity(secret=passphrase)

    asyncio.run(run())


def test_multi_host_opening(postgres: Postgres) -> None:
    import socket

    async def run() -> None:
        # Reserve an unlistened TCP port: nobody can claim the refused first endpoint.
        with socket.socket() as unused:
            unused.bind(('127.0.0.1', 0))
            async with Connection(
                host=('localhost', 'localhost'),
                hostaddr='127.0.0.1,127.0.0.1',
                port=(unused.getsockname()[1], postgres.port),
                target_session_attrs='read-write',
                user='gres_test',
                dbname='postgres',
                password=postgres.password,
                sslrootcert=postgres.cert,
                channel_binding='require',
            ) as db:
                assert (
                    await db.fetch_one('SELECT inet_server_port()', row=scalar(int))
                    == postgres.port
                )
        # The second Unix socket trusts local clients. It must not mask a TCP password rejection.
        with pytest.raises(errors.ServerError) as rejected:
            await Connection(
                host=['localhost', postgres.host],
                port=postgres.port,
                user='gres_test',
                dbname='postgres',
                sslrootcert=postgres.cert,
                password=postgres.password + '!',
            ).open()
        assert rejected.value.sqlstate == '28P01'
        async with postgres.connect(
            target_session_attrs='prefer-standby', load_balance_hosts='random'
        ) as primary:
            assert not await primary.fetch_one(
                'SELECT pg_is_in_recovery()', row=scalar(bool)
            )
        with pytest.raises(errors.ConnectionError, match='target_session_attrs'):
            await postgres.connect(target_session_attrs='standby').open()
        with pytest.raises(errors.ConfigurationError, match='list lengths'):
            await Connection(host=['localhost', 'localhost'], port=[1, 2, 3]).open()

    asyncio.run(run())


def test_select_hot_standby(postgres: Postgres, standby_port: int) -> None:
    async def selected(
        ports: tuple[int, int], attrs: TargetSessionAttrs
    ) -> tuple[bool, str, int]:
        async with Connection(
            host=('localhost', 'localhost'),
            hostaddr=('127.0.0.1', '127.0.0.1'),
            port=ports,
            target_session_attrs=attrs,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
        ) as db:
            return await db.fetch_one(
                "SELECT pg_is_in_recovery(), current_setting('default_transaction_read_only'), inet_server_port()",
                row=tuple[bool, str, int],
            )

    async def run() -> None:
        primary_first = postgres.port, standby_port
        for attrs in ('standby', 'read-only', 'prefer-standby'):
            assert await selected(primary_first, attrs) == (True, 'off', standby_port)
        assert await selected((standby_port, postgres.port), 'read-write') == (
            False,
            'off',
            postgres.port,
        )

    asyncio.run(run())


def test_wait_for_lsn_reads_own_writes_on_standby(
    postgres: Postgres, standby_port: int
) -> None:
    """PostgreSQL 19's WAIT FOR LSN makes a primary's commit visible on a hot standby."""

    async def run() -> None:
        async with postgres.connect() as primary:
            version = await primary.fetch_one(
                'SHOW server_version_num', row=scalar(int)
            )
            if version < 190000:
                pytest.skip('requires PostgreSQL 19')
            await primary.execute('CREATE TABLE wait_lsn (n int)')
            await primary.execute('INSERT INTO wait_lsn VALUES (1)')
            lsn = await primary.fetch_one(
                'SELECT pg_current_wal_insert_lsn()::text', row=scalar(str)
            )
        async with Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=standby_port,
            user='gres_test',
            dbname='postgres',
            password=postgres.password,
            sslrootcert=postgres.cert,
        ) as standby:
            status = await standby.fetch_one(
                "WAIT FOR LSN $lsn WITH (TIMEOUT '10s')",
                {'lsn': Literal(lsn)},
                row=scalar(str),
            )
            assert status == 'success'
            assert (
                await standby.fetch_one('SELECT n FROM wait_lsn', row=scalar(int)) == 1
            )
            # An unreached LSN raises on timeout, or reports it with NO_THROW.
            future = "WAIT FOR LSN 'FFFFFFFF/0' WITH (TIMEOUT '10ms'{})"
            with pytest.raises(errors.ServerError, match='timed out'):
                await standby.execute(future.format(''))
            assert (
                await standby.fetch_one(future.format(', NO_THROW'), row=scalar(str))
                == 'timeout'
            )

    asyncio.run(run())


def test_single_host_continues_after_authenticated_role_mismatch(
    postgres: Postgres, standby_port: int
) -> None:
    import socket
    from dataclasses import replace

    addresses = {
        a[4][0] for a in socket.getaddrinfo('localhost', 0, type=socket.SOCK_STREAM)
    }
    if not {'127.0.0.1', '::1'} <= addresses:
        pytest.skip('requires dual-stack localhost resolution')

    async def run() -> None:
        authenticated: list[bool] = []

        def observe(standby: bool):
            async def forward(tag: bytes, body: bytes) -> tuple[bool, bool]:
                if tag == b'R' and body == bytes(4):
                    authenticated.append(standby)
                return True, True

            return forward

        replica = replace(postgres, port=standby_port)
        async with (
            postgres.intercept_port(observe(False)) as port,
            replica.intercept_port(observe(True), listen='::1', port=port),
        ):

            async def selected(role: TargetSessionAttrs) -> bool:
                async with Connection(
                    host='localhost',
                    port=port,
                    target_session_attrs=role,
                    load_balance_hosts='disable',
                    user='gres_test',
                    dbname='postgres',
                    password=postgres.password,
                    sslmode='disable',
                ) as db:
                    return await db.fetch_one(
                        'SELECT pg_is_in_recovery()', row=scalar(bool)
                    )

            first = await selected('any')
            assert authenticated == [first]
            authenticated.clear()
            assert await selected('primary' if first else 'standby') is not first
            assert authenticated == [first, not first]

    asyncio.run(run())


def test_protocol_version_settings(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        requested: list[int] = []
        downgrade = False

        async def handle(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                length = int.from_bytes(await reader.readexactly(4), 'big')
                body = await reader.readexactly(length - 4)
                requested.append(int.from_bytes(body[:4], 'big'))
                if downgrade:
                    # NegotiateProtocolVersion: newest minor 0, no unrecognized options.
                    writer.write(b'v' + (12).to_bytes(4, 'big') + bytes(8))
                    await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with asyncio.TaskGroup() as group:

            def accept(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
                group.create_task(handle(r, w))

            async with await asyncio.start_server(accept, '127.0.0.1', 0) as server:
                port = server.sockets[0].getsockname()[1]

                def stub(dsn: str | None = None, **settings: Any) -> Connection:
                    return Connection(
                        dsn,
                        host='127.0.0.1',
                        port=port,
                        user='gres_probe',
                        dbname='postgres',
                        sslmode='disable',
                        **settings,
                    )

                # A pooler that closes on an unknown minor version sees each request.
                for connection in (
                    stub(),
                    stub(max_protocol_version='3.0'),
                    stub('max_protocol_version=3.0'),
                    stub(max_protocol_version='latest'),
                ):
                    with pytest.raises(errors.ConnectionError):
                        await connection.open()
                monkeypatch.setenv('PGMAXPROTOCOLVERSION', '3.0')
                with pytest.raises(errors.ConnectionError):
                    await stub().open()
                monkeypatch.delenv('PGMAXPROTOCOLVERSION')
                assert requested == [0x30002, 0x30000, 0x30000, 0x30002, 0x30000]

                downgrade = True
                with pytest.raises(errors.ConfigurationError, match=r'protocol 3\.0'):
                    await stub(min_protocol_version='3.2').open()
                with pytest.raises(errors.ConnectionError):
                    await stub().open()
                assert requested[-2:] == [0x30002, 0x30002]

                for settings, message in (
                    (
                        {'min_protocol_version': '3.2', 'max_protocol_version': '3.0'},
                        'newer',
                    ),
                    ({'max_protocol_version': '3.1'}, 'max_protocol_version must be'),
                ):
                    with pytest.raises(errors.ConfigurationError, match=message):
                        await stub(**settings).open()
                assert len(requested) == 7

        # PostgreSQL 18 and newer accept either version; older servers negotiate 3.0.
        async with postgres.connect(max_protocol_version='3.0') as db:
            modern = await db.fetch_one(
                "SELECT current_setting('server_version_num')::int >= 180000",
                row=scalar(bool),
            )
        if modern:
            async with postgres.connect(min_protocol_version='3.2') as db:
                assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1
        else:
            with pytest.raises(errors.ConfigurationError, match=r'protocol 3\.0'):
                await postgres.connect(min_protocol_version='3.2').open()

    asyncio.run(run())


def test_require_auth(postgres: Postgres, monkeypatch: pytest.MonkeyPatch) -> None:
    async def opens(user: str, *, require_auth: str | None = None) -> None:
        async with Connection(
            host='localhost',
            hostaddr='127.0.0.1',
            port=postgres.port,
            dbname='postgres',
            user=user,
            password=postgres.password,
            sslrootcert=postgres.cert,
            require_auth=require_auth,
        ) as db:
            assert await db.fetch_one('SELECT 1', row=scalar(int)) == 1

    async def run() -> None:
        async with postgres.connect() as admin:
            await admin.execute('CREATE ROLE gres_trust_reader LOGIN')
        scram, trusted = 'gres_test', 'gres_trust_reader'
        await opens(scram, require_auth='scram-sha-256')
        await opens(scram, require_auth='!password,!md5')
        await opens(trusted, require_auth='none')
        for user, refused, method in (
            (scram, 'password,md5', 'SCRAM'),
            (scram, '!scram-sha-256', 'SCRAM'),
            (trusted, 'scram-sha-256', 'did not request authentication'),
        ):
            with pytest.raises(errors.ConfigurationError, match=method):
                await opens(user, require_auth=refused)
        for invalid in ('scram-sha-256,!md5', 'kerberos', 'md5,md5'):
            with pytest.raises(errors.ConfigurationError, match='require_auth'):
                await opens(trusted, require_auth=invalid)
        monkeypatch.setenv('PGREQUIREAUTH', 'md5')
        with pytest.raises(errors.ConfigurationError, match='refuses SCRAM'):
            await opens(scram)

    asyncio.run(run())
