"""A disposable socket-only PostgreSQL/PostGIS server for native wheel qualification."""

import os
import shutil
import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

ROLE = 'gres_pgo'
PORT = '5432'  # Private socket directory, never a TCP listener.


@contextmanager
def server(socket: Path, *, postgis: bool = True) -> Generator[Path, None, None]:
    """Expose only a socket for a nonsuperuser; the data directory stays on the host."""
    initdb = shutil.which('initdb')
    if not initdb:
        raise RuntimeError('put PostgreSQL initdb on PATH')
    bindir = Path(initdb).parent
    socket.mkdir(mode=0o700)
    try:
        with TemporaryDirectory(prefix='gres-pgo-data-') as tmp:
            data = Path(tmp) / 'data'
            env = {k: v for k, v in os.environ.items() if not k.startswith('PG')}

            def run(tool, *args, **kwargs):
                return subprocess.run(
                    [bindir / tool, *args], env=env, check=True, timeout=60, **kwargs
                )

            run(
                'initdb',
                '-D',
                data,
                '--no-locale',
                '--encoding=UTF8',
                '--auth-local=peer',
                '--auth-host=reject',
                stdout=subprocess.DEVNULL,
            )
            # Bootstrap before listening. The only role accepted through the socket
            # cannot change server configuration or create extensions.
            extension = 'CREATE EXTENSION postgis;\n' if postgis else ''
            run(
                'postgres',
                '--single',
                '-D',
                data,
                'postgres',
                input=f'CREATE ROLE {ROLE} LOGIN;\n{extension}',
                text=True,
                stdout=subprocess.DEVNULL,
            )
            (data / 'pg_hba.conf').write_text(f'local postgres {ROLE} trust\n')
            conf = (
                "listen_addresses = ''\nport = 5432\nunix_socket_directories = '"
                + str(socket).replace("'", "''")
                + "'\n"
            )
            with (data / 'postgresql.conf').open('a') as f:
                f.write(conf)
            try:
                run(
                    'pg_ctl',
                    '-D',
                    data,
                    '-l',
                    Path(tmp) / 'server.log',
                    '-w',
                    'start',
                    stdout=subprocess.DEVNULL,
                )
                run(
                    'psql',
                    '-XAt',
                    '-v',
                    'ON_ERROR_STOP=1',
                    '-h',
                    socket,
                    '-p',
                    PORT,
                    '-U',
                    ROLE,
                    '-d',
                    'postgres',
                    '-c',
                    'SELECT postgis_version()' if postgis else 'SELECT 1',
                    stdout=subprocess.DEVNULL,
                )
                yield socket
            finally:
                if (data / 'postmaster.pid').exists():
                    run(
                        'pg_ctl',
                        '-D',
                        data,
                        '-m',
                        'fast',
                        '-w',
                        'stop',
                        stdout=subprocess.DEVNULL,
                    )
    finally:
        socket.rmdir()


@contextmanager
def endpoint() -> Generator[Path, None, None]:
    # The release builder bind-mounts its work directory at /pgo. For native
    # qualification start a separate local cluster; never consult a user's DSN.
    if Path('/pgo/build-spec.json').is_file():
        socket = Path('/pgo/socket')
        if not (socket / f'.s.PGSQL.{PORT}').is_socket():
            raise RuntimeError('missing release PostgreSQL socket')
        yield socket
    else:
        with (
            TemporaryDirectory(prefix='gres-pgo-') as tmp,
            server(Path(tmp) / 's') as socket,
        ):
            yield socket


def client_env(socket: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith('PG')}
    return {
        **env,
        'PGHOST': str(socket),
        'PGPORT': PORT,
        'PGDATABASE': 'postgres',
        'PGUSER': ROLE,
        'PGSSLMODE': 'disable',
    }
