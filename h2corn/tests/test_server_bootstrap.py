import asyncio
import errno
import importlib
import io
import json
import os
import queue
import select
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import warnings
from collections.abc import Callable, Coroutine
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from h2corn import Config, Server, _lib

from tests._support import HANG_BOUND, gil_is_disabled, open_fd_count, server_port

if TYPE_CHECKING:
    from h2corn._socket import ListenerLease

_posix_supervisor = pytest.mark.skipif(
    sys.platform == 'win32', reason='POSIX worker supervisor'
)
_unix_sockets = pytest.mark.skipif(
    not hasattr(socket, 'AF_UNIX'), reason='unix sockets are not supported'
)
_posix_fd_bind = pytest.mark.skipif(
    sys.platform == 'win32', reason='fd:// uses POSIX descriptor semantics'
)


def _ipv6_loopback_is_bindable() -> bool:
    """Whether this kernel namespace has IPv6 enabled, not merely compiled."""
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as probe:
            probe.bind(('::1', 0))
    except OSError:
        return False
    return True


def _assert_listener_accepts(listener: socket.socket) -> None:
    with socket.socket(listener.family, socket.SOCK_STREAM) as client:
        client.connect(listener.getsockname())
        # Adoption puts O_NONBLOCK on the open file description, which `os.dup`
        # shares with the caller's descriptor (`_socket._adopt_listener`), so
        # this listener is non-blocking however it was created. Waiting for
        # readability is what makes the accept deterministic: Darwin returns
        # from connect() before the connection reaches the accept queue, where
        # Linux happens to queue it synchronously. The timeout bounds a hang
        # and nothing else.
        readable, _, _ = select.select([listener], [], [], HANG_BOUND)
        assert readable, 'listener never became readable'
        accepted, _ = listener.accept()
        accepted.close()


def _run_with_eager_task_factory(
    scenario: Callable[[], Coroutine[Any, Any, None]],
) -> None:
    eager_task_factory = getattr(asyncio, 'eager_task_factory', None)
    if eager_task_factory is None:
        pytest.skip('asyncio.eager_task_factory requires Python 3.12 or newer')

    with asyncio.Runner() as runner:
        runner.get_loop().set_task_factory(eager_task_factory)
        runner.run(scenario())


@_posix_fd_bind
@pytest.mark.parametrize('log_format', ['text', 'json'])
def test_startup_banner_allows_python_to_drain_full_stderr(log_format: str) -> None:
    result = subprocess.run(
        [
            sys.executable,
            '-c',
            """
import json
import os
import sys
import threading

from h2corn import Config, _lib

config = Config(bind='127.0.0.1:0', log_format=sys.argv[1], access_log=False)
tls = _lib.prepare_config(config)
read_fd, write_fd = os.pipe()
saved_stderr = os.dup(2)
captured = bytearray()
go = threading.Event()

def drain():
    go.wait()
    while chunk := os.read(read_fd, 65536):
        captured.extend(chunk)

thread = threading.Thread(target=drain)
thread.start()
try:
    os.set_blocking(write_fd, False)
    filled = 0
    try:
        while True:
            filled += os.write(write_fd, b'x' * 4096)
    except BlockingIOError:
        pass
    os.set_blocking(write_fd, True)
    os.dup2(write_fd, 2)
    os.close(write_fd)
    # The waiting Python thread must run during the native write, rather than
    # being scheduled between opening its gate and entering emit_banner.
    sys.setswitchinterval(1000)
    go.set()
    _lib.emit_banner(config.bind, tls)
finally:
    os.dup2(saved_stderr, 2)
    os.close(saved_stderr)
    thread.join()
    os.close(read_fd)

banner = captured[filled:].decode()
if sys.argv[1] == 'json':
    assert [json.loads(line)['event'] for line in banner.splitlines()] == [
        'starting', 'listening', 'http1_enabled',
    ]
else:
    assert 'h2corn' in banner
assert len(captured) > filled
print('banner drained')
""",
            log_format,
        ],
        capture_output=True,
        text=True,
        timeout=HANG_BOUND,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout == 'banner drained\n'


@pytest.mark.skipif(
    not gil_is_disabled(),
    reason='requires a free-threaded interpreter with the GIL disabled',
)
@pytest.mark.parametrize('fail_startup', [False, True])
def test_secondary_loop_collection_during_startup_and_rollback(
    fail_startup: bool,
) -> None:
    result = subprocess.run(
        [
            sys.executable,
            '-c',
            """
import asyncio
import gc
import sys
import threading

from h2corn import Config, Server

assert not sys._is_gil_enabled()
fail_startup = sys.argv[1] == 'True'
create_loop = asyncio.new_event_loop
loops = []
thread_ids = []

def collecting_loop():
    gc.collect()
    thread_ids.append(threading.get_ident())
    if fail_startup and len(thread_ids) == 2:
        raise RuntimeError('secondary initialization failed')
    loop = create_loop()
    loops.append(loop)
    return loop

async def app(scope, receive, send):
    assert scope['type'] == 'lifespan'
    assert (await receive())['type'] == 'lifespan.startup'
    await send({'type': 'lifespan.startup.complete'})
    assert (await receive())['type'] == 'lifespan.shutdown'
    await send({'type': 'lifespan.shutdown.complete'})

async def run():
    asyncio.new_event_loop = collecting_loop
    server = Server(
        app, Config(bind='127.0.0.1:0', loop_threads=3, lifespan='on', access_log=False),
    )
    if fail_startup:
        try:
            await server.serve()
        except RuntimeError as error:
            assert str(error) == 'secondary initialization failed'
        else:
            raise AssertionError('secondary initialization must fail')
    else:
        task = asyncio.create_task(server.serve())
        await server.wait_started()
        server.shutdown()
        await task
    assert server.addresses == ()

asyncio.run(run())
assert len(thread_ids) == 2
assert not set(thread_ids).intersection(sys._current_frames())
assert len(loops) == (1 if fail_startup else 2)
assert all(loop.is_closed() for loop in loops)
assert not sys._is_gil_enabled()
print('secondary loops released')
""",
            str(fail_startup),
        ],
        capture_output=True,
        text=True,
        timeout=HANG_BOUND,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout == 'secondary loops released\n'


def test_server_starts_and_stops_with_eager_task_factory() -> None:
    async def scenario() -> None:
        lifecycle: list[str] = []

        async def app(scope, receive, send):
            assert scope['type'] == 'lifespan'
            startup = await receive()
            assert startup['type'] == 'lifespan.startup'
            lifecycle.append('startup')
            await send({'type': 'lifespan.startup.complete'})
            shutdown = await receive()
            assert shutdown['type'] == 'lifespan.shutdown'
            lifecycle.append('shutdown')
            await send({'type': 'lifespan.shutdown.complete'})

        server = Server(
            app,
            Config(
                bind=('127.0.0.1:0',),
                access_log=False,
                lifespan='on',
            ),
        )
        serving = asyncio.create_task(server.serve())
        await asyncio.wait_for(server.wait_started(), timeout=HANG_BOUND)
        server.shutdown()
        await asyncio.wait_for(serving, timeout=HANG_BOUND)

        assert lifecycle == ['startup', 'shutdown']
        assert server.addresses == ()

    _run_with_eager_task_factory(scenario)


def test_server_startup_failure_with_eager_task_factory() -> None:
    async def scenario() -> None:
        async def app(scope, receive, send):
            assert scope['type'] == 'lifespan'
            startup = await receive()
            assert startup['type'] == 'lifespan.startup'
            await send({
                'type': 'lifespan.startup.failed',
                'message': 'eager startup failure',
            })

        server = Server(
            app,
            Config(
                bind=('127.0.0.1:0',),
                access_log=False,
                lifespan='on',
            ),
        )

        with pytest.raises(RuntimeError, match='eager startup failure'):
            await asyncio.wait_for(server.serve(), timeout=HANG_BOUND)
        assert server.addresses == ()

    _run_with_eager_task_factory(scenario)


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX pump reader registration')
def test_native_serve_completion_releases_its_event_loop_readers() -> None:
    readers: set[int] = set()

    class ReaderLoop(asyncio.SelectorEventLoop):
        def add_reader(self, fd, callback, *args):
            super().add_reader(fd, callback, *args)
            readers.add(fd if isinstance(fd, int) else fd.fileno())

        def remove_reader(self, fd):
            removed = super().remove_reader(fd)
            readers.discard(fd if isinstance(fd, int) else fd.fileno())
            return removed

    async def scenario() -> None:
        async def app(scope, receive, send):
            await send({'type': 'http.response.start', 'status': 204, 'headers': []})
            await send({'type': 'http.response.body', 'body': b''})

        config = Config(access_log=False, lifespan='off')
        from h2corn._lifespan import PreparedApplication

        prepared = PreparedApplication(app, 'off')
        await prepared.startup(required=False)
        ready = asyncio.Event()
        shutdown: asyncio.Future[str] = asyncio.Future()

        async def stop_when_ready() -> None:
            await ready.wait()
            try:
                assert readers, 'serving registered an event-loop reader'
            finally:
                shutdown.set_result('shutdown')

        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen()
            listener.setblocking(False)
            serving = _lib.serve_fds(
                prepared,
                [listener.fileno()],
                _lib.prepare_config(config),
                shutdown,
                ready_trigger=lambda _error: ready.set(),
            )
            stopping = asyncio.create_task(stop_when_ready())
            try:
                async with asyncio.timeout(HANG_BOUND):
                    await serving
                assert readers == set(), 'serve completed before removing its reader'
            finally:
                if not shutdown.done():
                    shutdown.set_result('shutdown')
                stopping.cancel()
                with suppress(asyncio.CancelledError):
                    await stopping

    with asyncio.Runner(loop_factory=ReaderLoop) as runner:
        runner.run(scenario())


def test_event_loop_factory_selection_is_explicit() -> None:
    from h2corn._server import event_loop_factory

    # Own the current loop in these synchronous tests. Reading an unset loop
    # to restore it later can implicitly create one on Python 3.11.
    previous_loop = asyncio.new_event_loop()
    asyncio.set_event_loop(previous_loop)
    created_loops = []
    try:
        standard_loop = event_loop_factory('asyncio')()
        created_loops.append(standard_loop)
        assert isinstance(standard_loop, asyncio.BaseEventLoop)
        assert asyncio.get_event_loop() is standard_loop

        try:
            import uvloop
        except ImportError:
            automatic_loop = event_loop_factory('auto')()
            created_loops.append(automatic_loop)
            assert asyncio.get_event_loop() is automatic_loop
            assert isinstance(automatic_loop, asyncio.BaseEventLoop)
            if sys.platform == 'win32':
                with pytest.raises(
                    NotImplementedError, match='not supported on Windows'
                ):
                    event_loop_factory('uvloop')
            else:
                with pytest.raises(ModuleNotFoundError, match="loop='uvloop' requires"):
                    event_loop_factory('uvloop')
        else:
            automatic_loop = event_loop_factory('auto')()
            created_loops.append(automatic_loop)
            assert asyncio.get_event_loop() is automatic_loop
            assert isinstance(automatic_loop, uvloop.Loop)
            uvloop_loop = event_loop_factory('uvloop')()
            created_loops.append(uvloop_loop)
            assert isinstance(uvloop_loop, uvloop.Loop)
            assert asyncio.get_event_loop() is uvloop_loop
    finally:
        asyncio.set_event_loop(None)
        for loop in created_loops:
            loop.close()
        previous_loop.close()


@pytest.mark.parametrize(
    'current_loop_before',
    [False, True],
    ids=['unset-current-loop', 'existing-current-loop'],
)
def test_run_registers_and_clears_current_loop(
    monkeypatch: pytest.MonkeyPatch,
    current_loop_before: bool,
) -> None:
    from h2corn import _server as server_module

    factory_loops: list[asyncio.AbstractEventLoop] = []
    serving_loops: list[asyncio.AbstractEventLoop] = []

    class RecordingServer:
        def __init__(self, _app, _config) -> None:
            factory_loops.append(asyncio.get_event_loop())

        async def serve(self) -> None:
            serving_loops.append(asyncio.get_running_loop())

    previous_loop = asyncio.new_event_loop() if current_loop_before else None
    asyncio.set_event_loop(previous_loop)

    async def app(*_args: Any) -> None:
        return None

    monkeypatch.setattr(server_module.sys, 'platform', 'win32')
    monkeypatch.setattr(server_module, 'Server', RecordingServer)
    try:
        server_module.run(app, Config(loop='asyncio'))
        with pytest.raises(RuntimeError):
            asyncio.get_event_loop()
    finally:
        asyncio.set_event_loop(None)
        if previous_loop is not None:
            previous_loop.close()

    assert len(factory_loops) == 1
    assert len(serving_loops) == 1
    assert factory_loops[0] is serving_loops[0]


def test_python_m_h2corn_runs_cli_without_target() -> None:
    result = subprocess.run(
        [sys.executable, '-Werror', '-m', 'h2corn', '--check-config'],
        check=False,
        stderr=subprocess.PIPE,
        text=True,
    )

    assert result.returncode == 0
    assert 'RuntimeWarning' not in result.stderr


def test_python_m_h2corn_accepts_target_before_arguments() -> None:
    result = subprocess.run(
        [sys.executable, '-Werror', '-m', 'h2corn', 'example:app', '--check-config'],
        check=False,
        stderr=subprocess.PIPE,
        text=True,
    )

    assert result.returncode == 0
    assert 'RuntimeWarning' not in result.stderr


def test_python_m_h2corn_server_runs_without_runpy_warning() -> None:
    result = subprocess.run(
        [sys.executable, '-Werror', '-m', 'h2corn._server', '--check-config'],
        check=False,
        stderr=subprocess.PIPE,
        text=True,
    )

    assert result.returncode == 0
    assert 'RuntimeWarning' not in result.stderr


@pytest.fixture
def bind_listeners():
    """Build real bound listeners from a Config and close them at teardown.

    These tests exercise the actual socket setup against the running kernel
    rather than mocking the platform and asserting setsockopt call sequences —
    the listener's observable end state (non-blocking, port, options) is what
    matters and it stays meaningful on every OS.
    """
    from h2corn import _socket

    opened_leases: list[Any] = []

    def _bind(**config_kwargs: Any) -> tuple[Config, list[socket.socket]]:
        config = Config(**config_kwargs)
        leases = _socket._build_sockets(config)
        opened_leases.extend(leases)
        sockets: list[socket.socket] = []
        for lease in leases:
            assert lease.socket is not None
            sockets.append(lease.socket)
        return config, sockets

    yield _bind
    for lease in opened_leases:
        lease.release()


def test_listener_is_nonblocking(bind_listeners) -> None:
    # Whichever way it is made non-blocking (SOCK_NONBLOCK at creation on Linux,
    # setblocking(False) afterwards elsewhere), the listener must end up so.
    _config, sockets = bind_listeners(bind=('127.0.0.1:0',))
    assert sockets
    assert all(not sock.getblocking() for sock in sockets)


def test_listener_sets_reuseaddr(bind_listeners) -> None:
    _config, sockets = bind_listeners(bind=('127.0.0.1:0',))
    assert sockets[0].getsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR)


def test_build_sockets_keeps_config_stable_and_reports_allocated_port(
    bind_listeners,
) -> None:
    from h2corn._socket import bound_addresses

    config, sockets = bind_listeners(bind=('127.0.0.1:0',))
    bound_port = sockets[0].getsockname()[1]
    assert bound_port > 0
    assert config.bind == ('127.0.0.1:0',)
    assert bound_addresses(sockets) == (f'127.0.0.1:{bound_port}',)


@pytest.mark.skipif(
    not _ipv6_loopback_is_bindable(),
    reason='IPv6 loopback is disabled in this kernel namespace',
)
def test_build_sockets_shares_kernel_port_across_zero_binds(bind_listeners) -> None:
    _config, sockets = bind_listeners(bind=('127.0.0.1:0', '[::1]:0'))
    assert len(sockets) == 2
    assert len({sock.getsockname()[1] for sock in sockets}) == 1


def test_build_sockets_rolls_back_listeners_on_partial_failure() -> None:
    from h2corn import _socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(('127.0.0.1', 0))
        free_port = probe.getsockname()[1]

    # The first listener binds the free port; the second targets a non-local
    # address (TEST-NET-1, RFC 5737) that no host can bind, so the build fails
    # partway and must roll back — leaving the first port bindable again.
    config = Config(bind=(f'127.0.0.1:{free_port}', f'192.0.2.1:{free_port}'))
    with pytest.raises(
        OSError,
        check=lambda error: (
            isinstance(error.__cause__, OSError)
            and error.__cause__.errno
            == (10049 if sys.platform == 'win32' else errno.EADDRNOTAVAIL)
        ),
    ):
        _socket._build_sockets(config)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as rebind:
        rebind.bind(('127.0.0.1', free_port))


@pytest.mark.skipif(sys.platform != 'linux', reason='TCP_DEFER_ACCEPT is Linux-only')
def test_listener_sets_tcp_defer_accept_on_linux(bind_listeners) -> None:
    _config, sockets = bind_listeners(bind=('127.0.0.1:0',))
    assert sockets[0].getsockopt(socket.IPPROTO_TCP, socket.TCP_DEFER_ACCEPT) > 0


@pytest.mark.skipif(
    sys.platform != 'linux',
    reason='server-side TCP Fast Open via setsockopt is Linux-only',
)
def test_listener_enables_tcp_fastopen_on_linux(bind_listeners) -> None:
    _config, sockets = bind_listeners(bind=('127.0.0.1:0',))
    assert sockets[0].getsockopt(socket.IPPROTO_TCP, socket.TCP_FASTOPEN) > 0


@pytest.mark.skipif(sys.platform == 'win32', reason='unix sockets are not supported')
def test_socket_path_cleanup_never_unlinks_a_replacement(
    unix_socket_dir: Path,
) -> None:
    """Cleanup must delete the inode it bound, not whatever holds the name.

    Generations overlap during a restart: the new one rebinds the path before
    the old one finishes cleaning up. Unlinking by name would take the live
    endpoint out from under it.
    """
    from h2corn import _socket

    socket_path = unix_socket_dir / 'generation.sock'
    config = Config(bind=(f'unix:{socket_path}',))

    old_listener = _socket._build_unix_listener(socket_path, config)
    # The next generation rebinds the same path, replacing the inode.
    new_listener = _socket._build_unix_listener(socket_path, config)
    try:
        old_listener.release()
        assert socket_path.is_socket(), 'the live socket must survive'
        entry = socket_path.lstat()
        assert new_listener.path is not None
        assert (entry.st_dev, entry.st_ino) == (
            new_listener.path.device,
            new_listener.path.inode,
        )

        new_listener.release()
        assert not socket_path.exists()
    finally:
        old_listener.release()
        new_listener.release()


@_unix_sockets
def test_unix_socket_failure_after_bind_leaves_no_path_behind(
    monkeypatch: pytest.MonkeyPatch,
    unix_socket_dir: Path,
) -> None:
    """A path is owned from the moment it exists, not once it is returned."""
    from h2corn import _socket

    socket_path = unix_socket_dir / 'partial.sock'
    config = Config(bind=(f'unix:{socket_path}',))
    monkeypatch.setattr(
        _socket.socket.socket,
        'listen',
        lambda *_args: (_ for _ in ()).throw(OSError('listen failed')),
    )

    with pytest.raises(OSError, match='listen failed'):
        _socket._build_unix_listener(socket_path, config)

    assert not socket_path.exists()


@_unix_sockets
def test_build_unix_socket_applies_owner_ids(
    monkeypatch: pytest.MonkeyPatch,
    unix_socket_dir: Path,
) -> None:
    from h2corn import _socket

    socket_path = unix_socket_dir / 'owned.sock'
    config = Config(bind=(f'unix:{socket_path}',))

    # chown(2) needs privileges we lack in CI, so record the request rather than
    # perform it; everything else — creating and binding the socket — is real.
    chowns = []
    monkeypatch.setattr(_socket.os, 'chown', lambda *args: chowns.append(args))

    listener = _socket._build_unix_listener(
        socket_path,
        config,
        owner_uid=1000,
        owner_gid=1001,
    )
    try:
        assert socket_path.is_socket()
        assert chowns == [(str(socket_path), 1000, 1001)]
        # Ownership is the inode that was bound, not the name.
        entry = socket_path.lstat()
        assert listener.path is not None
        assert (listener.path.device, listener.path.inode) == (
            entry.st_dev,
            entry.st_ino,
        )
    finally:
        listener.release()


def test_resolve_process_identity_uses_user_primary_group(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    monkeypatch.setattr(_server.sys, 'platform', 'linux')
    monkeypatch.setitem(
        sys.modules,
        'pwd',
        SimpleNamespace(
            getpwnam=lambda value: SimpleNamespace(
                pw_name=value,
                pw_uid=1000,
                pw_gid=1001,
            ),
            getpwuid=lambda value: SimpleNamespace(
                pw_name='www-data',
                pw_uid=value,
                pw_gid=1001,
            ),
        ),
    )
    monkeypatch.setitem(
        sys.modules,
        'grp',
        SimpleNamespace(
            getgrnam=lambda _value: SimpleNamespace(gr_gid=2001),
            getgrgid=lambda value: SimpleNamespace(gr_gid=value),
        ),
    )

    identity = _server.resolve_process_identity(Config(user='www-data'))

    assert identity == _server.ProcessIdentity(
        uid=1000,
        gid=1001,
        username='www-data',
    )


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX privilege drop')
def test_drop_process_privileges_sets_groups_before_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    calls = []
    monkeypatch.setattr(_server.os, 'geteuid', lambda: 0)
    monkeypatch.setattr(_server.os, 'getegid', lambda: 0)
    monkeypatch.setattr(
        _server.os,
        'initgroups',
        lambda *args: calls.append(('initgroups', args)),
    )
    monkeypatch.setattr(
        _server.os,
        'setgid',
        lambda *args: calls.append(('setgid', args)),
    )
    monkeypatch.setattr(
        _server.os,
        'setuid',
        lambda *args: calls.append(('setuid', args)),
    )

    _server.drop_process_privileges(
        _server.ProcessIdentity(uid=1000, gid=1001, username='www-data')
    )

    assert calls == [
        ('initgroups', ('www-data', 1001)),
        ('setgid', (1001,)),
        ('setuid', (1000,)),
    ]


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX worker supervisor')
def test_launch_defers_import_when_privilege_drop_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    captured = {}
    imported = False

    def fake_import_target(_import_settings):
        nonlocal imported
        imported = True
        return object()

    monkeypatch.setattr(_server.sys, 'platform', 'linux')
    monkeypatch.setattr(_server, 'import_target', fake_import_target)

    from h2corn import _supervisor

    monkeypatch.setattr(
        _supervisor,
        'serve_with_supervisor',
        lambda app, config, **_kwargs: captured.setdefault('supervisor', (app, config)),
    )

    import_settings = ImportSettings(target='example:app')
    config = Config(user='www-data')

    _server.run('example:app', config)

    assert imported is False
    assert captured['supervisor'] == (import_settings, config)


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX worker supervisor')
def test_worker_entry_imports_after_privilege_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server, _supervisor
    from h2corn._cli import ImportSettings

    order: list[str] = []
    captured = {}

    async def imported_app(_scope, _receive, _send):
        return None

    monkeypatch.setattr(
        _server,
        'drop_process_privileges',
        lambda _identity: order.append('drop'),
    )
    monkeypatch.setattr(
        _server,
        'import_target',
        lambda _import_settings: order.append('import') or imported_app,
    )

    class FakeServer:
        def __init__(self, app, config):
            captured['app'] = app
            self.app = app
            self.config = config
            self.is_draining = False

        async def _serve_worker_fds(self, *_args, **_kwargs):
            return None

        def shutdown(self):
            return None

        def _request_restart(self):
            return None

    monkeypatch.setattr(_server, 'Server', FakeServer)

    import_settings = ImportSettings(target='example:app')
    config = Config(loop='asyncio')
    closed_fds: list[int] = []
    real_close = os.close

    def recording_close(fd: int) -> None:
        closed_fds.append(fd)
        real_close(fd)

    monkeypatch.setattr(_supervisor.os, 'close', recording_close)
    inherited_control_fd, inherited_control_peer = os.pipe()
    inherited_quiesce_peer, inherited_quiesce_fd = os.pipe()
    try:
        from h2corn._lib import prepare_config

        _supervisor._worker_entry(
            import_settings,
            config=config,
            sockets=(),
            identity=_server.ProcessIdentity(),
            prepared_config=prepare_config(config),
            expected_supervisor_pid=os.getppid(),
            inherited_supervisor_fds=(inherited_control_fd, inherited_quiesce_fd),
        )
        assert {inherited_control_fd, inherited_quiesce_fd} <= set(closed_fds)
    finally:
        real_close(inherited_control_peer)
        real_close(inherited_quiesce_peer)

    assert order == ['drop', 'import']
    assert captured['app'] is imported_app


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX worker supervisor')
def test_worker_ready_is_emitted_only_by_serve_fds_ready_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server, _supervisor

    messages: list[bytes] = []
    ready_attempts = 0

    async def app(_scope, _receive, _send):
        return None

    class FakeServer:
        def __init__(self, app, config):
            self.app = app
            self.config = config
            self.is_draining = False

        async def _serve_worker_fds(self, *_args, **kwargs):
            assert _supervisor._CONTROL_READY not in messages
            assert kwargs['quiesce_fd'] == quiesce_read_fd
            os.close(quiesce_read_fd)
            kwargs['ready_trigger']()
            await asyncio.sleep(0.05)

        def shutdown(self):
            return None

        def _request_restart(self):
            return None

    control_read_fd, control_write_fd = os.pipe()
    quiesce_read_fd, quiesce_write_fd = os.pipe()
    config = Config(loop='asyncio', timeout_worker_healthcheck=0.03)
    monkeypatch.setattr(_server, 'Server', FakeServer)
    monkeypatch.setattr(_server, 'drop_process_privileges', lambda _identity: None)

    def _write(_fd: int, message: bytes) -> int:
        nonlocal ready_attempts
        if message == _supervisor._CONTROL_READY:
            ready_attempts += 1
            if ready_attempts == 1:
                raise BlockingIOError
        messages.append(message)
        return len(message)

    monkeypatch.setattr(_supervisor.os, 'write', _write)
    try:
        from h2corn._lib import prepare_config

        _supervisor._worker_entry(
            app,
            config=config,
            sockets=(),
            identity=_server.ProcessIdentity(),
            prepared_config=prepare_config(config),
            expected_supervisor_pid=os.getppid(),
            control_write_fd=control_write_fd,
            quiesce_read_fd=quiesce_read_fd,
        )
    finally:
        os.close(control_read_fd)
        os.close(quiesce_write_fd)

    assert ready_attempts >= 2
    assert _supervisor._CONTROL_READY in messages


@_posix_supervisor
def test_disabled_worker_healthcheck_never_creates_a_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    os.set_blocking(read_fd, False)
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: 10.0)
    disabled = _supervisor_state(Config(timeout_worker_healthcheck=None))
    enabled = _supervisor_state(Config(timeout_worker_healthcheck=3.5))
    process = _FakeWorkerProcess(7)
    disabled.workers[7] = _supervisor._Worker(process, read_fd, None)
    enabled.workers[7] = _supervisor._Worker(process, read_fd, None)
    try:
        os.write(write_fd, _supervisor._CONTROL_HEARTBEAT)
        disabled.drain_control_messages(7)
        assert disabled.workers[7].health_deadline is None

        os.write(write_fd, _supervisor._CONTROL_HEARTBEAT)
        enabled.drain_control_messages(7)
        assert enabled.workers[7].health_deadline == 13.5
    finally:
        os.close(read_fd)
        os.close(write_fd)


@_posix_supervisor
def test_worker_retirement_gives_request_cleanup_and_lifespan_separate_deadlines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _supervisor

    now = 10.0
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now)
    supervisor = _supervisor_state(
        Config(timeout_graceful_shutdown=3.0, timeout_lifespan_shutdown=5.0)
    )
    read_fd, write_fd = os.pipe()
    os.set_blocking(read_fd, False)
    supervisor.workers[7] = _supervisor._Worker(_FakeWorkerProcess(7), read_fd, None)
    supervisor.begin_worker_retirement(7, restart=False)
    now = 11.0
    assert not supervisor.begin_worker_retirement(7, restart=False)
    # The native request wait consumes one grace interval; cancellation and
    # ASGI cleanup receive the second. Repeated retirement reasons cannot
    # silently move either boundary.
    assert supervisor.wait_timeout() == 5.0
    supervisor.kill_expired_retirements()
    assert supervisor.workers[7].retirement is not None

    now = 16.0
    os.write(write_fd, _supervisor._CONTROL_LIFESPAN)
    supervisor.drain_control_messages(7)
    # This acknowledgement, not the original retirement clock, starts the
    # shared lifespan deadline.
    assert supervisor.wait_timeout() == 5.0
    now = 20.99
    supervisor.kill_expired_retirements()
    assert supervisor.workers[7].retirement is not None
    now = 21.0
    supervisor.kill_expired_retirements()
    assert supervisor.workers[7].retirement is None
    os.close(read_fd)
    os.close(write_fd)


@_posix_supervisor
@pytest.mark.parametrize('handoff', ['early', 'pending', 'missing'])
def test_unlimited_lifespan_needs_a_drain_acknowledgement(
    monkeypatch: pytest.MonkeyPatch, handoff: str
) -> None:
    from h2corn import _supervisor

    now = 10.0
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now)
    supervisor = _supervisor_state(
        Config(timeout_graceful_shutdown=0, timeout_lifespan_shutdown=None)
    )
    read_fd, write_fd = _supervisor.nonblocking_pipe()
    worker = _supervisor._Worker(_FakeWorkerProcess(7), read_fd, None)
    supervisor.workers[7] = worker
    try:
        if handoff == 'early':
            os.write(write_fd, _supervisor._CONTROL_LIFESPAN)
            supervisor.drain_control_messages(7)
        supervisor.begin_worker_retirement(7, restart=False)
        if handoff == 'pending':
            # The worker answered while the supervisor was handling other events.
            os.write(write_fd, _supervisor._CONTROL_LIFESPAN)
        now += 1
        supervisor.kill_expired_retirements()
        assert worker.forced_retirement_reap == (handoff == 'missing')
        assert supervisor.wait_timeout() is None
    finally:
        os.close(read_fd)
        os.close(write_fd)
        supervisor.selector.close()


@_posix_supervisor
def test_worker_retirement_capacity_evicts_the_oldest_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _supervisor

    now = 10.0
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now)
    supervisor = _supervisor_state(Config(workers=1))
    supervisor.workers[7] = _supervisor._Worker(
        _FakeWorkerProcess(7),
        -1,
        None,
        expected_exit=True,
        retirement=_supervisor._WorkerRetirement(
            _supervisor._RetirementPhase.REQUEST_CLEANUP, 70.0
        ),
    )
    now = 11.0
    supervisor.workers[8] = _supervisor._Worker(
        _FakeWorkerProcess(8),
        -1,
        None,
        expected_exit=True,
        retirement=_supervisor._WorkerRetirement(
            _supervisor._RetirementPhase.REQUEST_CLEANUP, 71.0
        ),
    )

    supervisor.reconcile()

    assert supervisor.workers[7].forced_retirement_reap
    assert supervisor.workers[7].retirement is None
    assert supervisor.workers[8].retirement is not None


@pytest.mark.skipif(sys.platform == 'win32', reason='the supervisor is POSIX-only')
def test_supervisor_keeps_worker_alive_from_request_cleanup_through_lifespan(
    tmp_path: Path,
) -> None:
    """SIGTERM must traverse the worker's acknowledged lifecycle phases.

    The pipes are explicit cross-process synchronisation points.  In
    particular, the test releases request cleanup only after cancellation was
    observed; a supervisor that starts and spends its only deadline before
    native cancellation can never reach the lifespan marker.
    """

    def wait_for_marker(fd: int, name: str) -> None:
        readable, _writable, _exceptional = select.select([fd], [], [], HANG_BOUND)
        assert readable, f'worker never reached {name}'
        # A readable pipe yielding nothing is EOF rather than the marker:
        # the worker died on its way there. Say which, or this reads as an
        # inscrutable b'' mismatch.
        assert os.read(fd, 1) == b'x', f'worker exited before {name}'

    module = tmp_path / 'supervisor_lifecycle_app.py'
    module.write_text(
        """
import asyncio
import os


def marker(name):
    os.write(int(os.environ[f'H2CORN_MARK_{name}_FD']), b'x')


async def app(scope, receive, send):
    if scope['type'] == 'lifespan':
        while True:
            message = await receive()
            if message['type'] == 'lifespan.startup':
                marker('STARTUP')
                await send({'type': 'lifespan.startup.complete'})
            elif message['type'] == 'lifespan.shutdown':
                marker('LIFESPAN')
                await send({'type': 'lifespan.shutdown.complete'})
                return
    if scope['type'] == 'http':
        marker('REQUEST')
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            marker('CANCELLED')
            await asyncio.to_thread(os.read, int(os.environ['H2CORN_CLEANUP_FD']), 1)
            raise
"""
    )
    startup_read, startup_write = os.pipe()
    request_read, request_write = os.pipe()
    cancelled_read, cancelled_write = os.pipe()
    lifespan_read, lifespan_write = os.pipe()
    cleanup_read, cleanup_write = os.pipe()
    process: subprocess.Popen[bytes] | None = None
    request: socket.socket | None = None
    open_fds = {
        startup_read,
        startup_write,
        request_read,
        request_write,
        cancelled_read,
        cancelled_write,
        lifespan_read,
        lifespan_write,
        cleanup_read,
        cleanup_write,
    }
    try:
        environment = os.environ.copy()
        environment['PYTHONPATH'] = os.pathsep.join(
            filter(None, (str(tmp_path), environment.get('PYTHONPATH')))
        )
        environment.update({
            'H2CORN_MARK_STARTUP_FD': str(startup_write),
            'H2CORN_MARK_REQUEST_FD': str(request_write),
            'H2CORN_MARK_CANCELLED_FD': str(cancelled_write),
            'H2CORN_MARK_LIFESPAN_FD': str(lifespan_write),
            'H2CORN_CLEANUP_FD': str(cleanup_read),
        })
        with socket.create_server(('127.0.0.1', 0)) as listener:
            port = listener.getsockname()[1]
            command = (
                'from h2corn import Config, run; '
                'from supervisor_lifecycle_app import app; '
                f"run(app, Config(bind=('fd://{listener.fileno()}',), access_log=False, "
                "lifespan='on', timeout_graceful_shutdown=1, "
                'timeout_lifespan_shutdown=5))'
            )
            process = subprocess.Popen(
                [sys.executable, '-c', command],
                env=environment,
                stderr=subprocess.PIPE,
                pass_fds=(
                    listener.fileno(),
                    startup_write,
                    request_write,
                    cancelled_write,
                    lifespan_write,
                    cleanup_read,
                ),
                start_new_session=True,
            )
        for fd in (
            startup_write,
            request_write,
            cancelled_write,
            lifespan_write,
            cleanup_read,
        ):
            os.close(fd)
            open_fds.remove(fd)

        wait_for_marker(startup_read, 'lifespan startup')
        request = socket.create_connection(('127.0.0.1', port), timeout=HANG_BOUND)
        request.sendall(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
        wait_for_marker(request_read, 'request start')

        process.send_signal(signal.SIGTERM)
        wait_for_marker(cancelled_read, 'request cancellation')
        os.write(cleanup_write, b'x')
        wait_for_marker(lifespan_read, 'lifespan shutdown')
        exit_code = process.wait(timeout=HANG_BOUND)
        assert process.stderr is not None
        assert exit_code == 0, process.stderr.read().decode()
    finally:
        if request is not None:
            request.close()
        if process is not None and process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=HANG_BOUND)
        if process is not None and process.stderr is not None:
            process.stderr.close()
        for fd in open_fds:
            try:
                os.close(fd)
            except OSError:
                pass


@pytest.mark.parametrize(
    ('restart', 'message'),
    [(False, b'S'), (True, b'R')],
)
@_posix_supervisor
def test_worker_quiesce_message_transfers_kind_and_closes_writer(
    restart: bool,
    message: bytes,
) -> None:
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    try:
        assert _supervisor._send_worker_quiesce(write_fd, restart=restart) is None
        assert os.read(read_fd, 1) == message
        with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
            os.fstat(write_fd)
    finally:
        os.close(read_fd)


@_posix_supervisor
def test_worker_quiesce_reports_nothing_when_the_worker_already_left() -> None:
    """A worker that closed its read end is already in the asked-for state."""
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    os.close(read_fd)

    assert _supervisor._send_worker_quiesce(write_fd, restart=True) is None
    with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
        os.fstat(write_fd)


@_posix_supervisor
def test_worker_quiesce_reports_an_unexpected_failure_and_closes_the_channel() -> None:
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    try:
        # Writing to the *read* end fails with EBADF, which is not the ordinary
        # shutdown race and must still reach the operator.
        failure = _supervisor._send_worker_quiesce(read_fd, restart=True)
        assert isinstance(failure, OSError)
        assert not isinstance(failure, BrokenPipeError)
        with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
            os.fstat(read_fd)
    finally:
        os.close(write_fd)


def _supervisor_state(config: Config):
    """A `_Supervisor` whose worker state the test populates by hand."""
    from h2corn import _server, _supervisor
    from h2corn._cli import ImportSettings
    from h2corn._lib import prepare_config

    return _supervisor._Supervisor(
        app=ImportSettings(target='example:app'),
        config=config,
        sockets=(),
        identity=_server.ProcessIdentity(),
        prepared_config=prepare_config(config),
    )


class _FakeWorkerProcess:
    """Stands in for a worker process.

    Structural against `_supervisor._WorkerProcess`, so the members the
    supervisor actually uses are checked rather than assumed -- this double
    was missing `start` entirely and took no timeout on `join`.
    """

    def __init__(self, sentinel: int, *, alive: bool = False) -> None:
        self.sentinel = sentinel
        self.pid: int | None = sentinel + 1000
        self.exitcode: int | None = 0
        self._alive = alive
        self.closed = False
        self.started = False

    def start(self) -> None:
        self.started = True
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    def terminate(self) -> None:
        self._alive = False

    def kill(self) -> None:
        self._alive = False

    def join(self, timeout: float | None = None) -> None:
        del timeout

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    'failure',
    [
        'second-pipe',
        'process-construction',
        'process-start',
        'process-start-after-child',
        'parent-close',
        'sentinel-registration',
        'control-registration',
        'startup-log',
    ],
)
@_posix_supervisor
def test_supervisor_spawn_rolls_back_every_partial_registration_failure(
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """No failed spawn leaves a child or a supervisor-owned descriptor behind."""
    from h2corn import _log, _supervisor

    real_close = os.close
    real_pipe = _supervisor.nonblocking_pipe
    pipe_pairs: list[tuple[int, int]] = []

    class FakeProcess:
        def __init__(self) -> None:
            self.pid = 5000
            self._sentinel, self._sentinel_write = os.pipe()
            self.started = False
            self.closed = False

        @property
        def sentinel(self) -> int:
            return self._sentinel

        def start(self) -> None:
            if failure == 'process-start':
                raise OSError('planned failure')
            self.started = True
            if failure == 'process-start-after-child':
                raise OSError('planned failure')

        def is_alive(self) -> bool:
            return self.started

        def terminate(self) -> None:
            self.started = False

        def kill(self) -> None:
            self.started = False

        def join(self, timeout: float | None = None) -> None:
            return None

        def close(self) -> None:
            self.closed = True
            for fd in (self._sentinel, self._sentinel_write):
                try:
                    real_close(fd)
                except OSError:
                    pass

    processes: list[FakeProcess] = []

    class Context:
        def Process(self, **_kwargs):  # ruff: ignore[non-lowercase-function-name]
            if failure == 'process-construction':
                raise OSError('planned failure')
            process = FakeProcess()
            processes.append(process)
            return process

    pipe_calls = 0

    def make_pipe() -> tuple[int, int]:
        nonlocal pipe_calls
        pipe_calls += 1
        if failure == 'second-pipe' and pipe_calls == 2:
            raise OSError('planned failure')
        pair = real_pipe()
        pipe_pairs.append(pair)
        return pair

    monkeypatch.setattr(_supervisor, 'nonblocking_pipe', make_pipe)
    monkeypatch.setattr(
        _supervisor.multiprocessing,
        'get_context',
        lambda _name: Context(),
    )
    supervisor = _supervisor_state(Config())
    before = open_fd_count()
    if failure == 'parent-close':
        failed_close = False

        def close_once(fd: int) -> None:
            nonlocal failed_close
            if not failed_close and fd == pipe_pairs[0][1]:
                failed_close = True
                raise OSError('planned failure')
            real_close(fd)

        monkeypatch.setattr(_supervisor.os, 'close', close_once)
    if failure in {'sentinel-registration', 'control-registration'}:
        real_register = supervisor.selector.register
        registrations = 0

        def register(*args, **kwargs):
            nonlocal registrations
            registrations += 1
            if failure == 'sentinel-registration' or registrations == 2:
                raise OSError('planned failure')
            return real_register(*args, **kwargs)

        monkeypatch.setattr(supervisor.selector, 'register', register)
    if failure == 'startup-log':
        monkeypatch.setattr(
            _log.Event,
            'log',
            lambda *_args, **_fields: (_ for _ in ()).throw(OSError('planned failure')),
        )
    try:
        with pytest.raises(OSError, match='planned failure'):
            supervisor.spawn_worker()
        assert supervisor.workers == {}
        assert all(process.closed for process in processes)
        assert open_fd_count() == before
    finally:
        supervisor.selector.close()


@_posix_supervisor
def test_supervisor_reap_closes_each_owned_fd_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A duplicate readiness from one dead child cannot close a reused fd."""
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    control_read, control_write = os.pipe()
    quiesce_read, quiesce_write = os.pipe()
    sentinel, sentinel_write = os.pipe()
    closed: list[int] = []
    real_close = os.close

    class Process:
        pid: int | None = 9876
        exitcode: int | None = 0
        _alive = False

        @property
        def sentinel(self) -> int:
            return sentinel

        def start(self) -> None:
            self._alive = True

        def is_alive(self) -> bool:
            return self._alive

        def terminate(self) -> None:
            self._alive = False

        def kill(self) -> None:
            self._alive = False

        def join(self, timeout: float | None = None) -> None:
            del timeout

        def close(self) -> None:
            real_close(sentinel)
            real_close(sentinel_write)

    def record_close(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    supervisor.workers[sentinel] = _supervisor._Worker(
        Process(),
        control_read,
        quiesce_write,
        expected_exit=True,
    )
    monkeypatch.setattr(_supervisor.os, 'close', record_close)
    try:
        supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, sentinel)
        supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, sentinel)
        assert closed.count(control_read) == 1
        assert closed.count(quiesce_write) == 1
    finally:
        real_close(control_write)
        real_close(quiesce_read)
        supervisor.selector.close()


@_posix_supervisor
def test_worker_control_eof_waits_for_exit_without_spinning() -> None:
    import selectors

    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    read_fd, write_fd = os.pipe()
    sentinel, exit_fd = os.pipe()
    process = _FakeWorkerProcess(sentinel)
    supervisor.workers[sentinel] = _supervisor._Worker(
        process, read_fd, None, expected_exit=True
    )
    supervisor.selector.register(read_fd, selectors.EVENT_READ)
    supervisor.selector.register(sentinel, selectors.EVENT_READ)
    os.close(write_fd)
    try:
        supervisor.drain_control_messages(sentinel)
        assert not supervisor.selector.select(0)
        os.fstat(read_fd)  # Owned until the process is reaped.
        os.write(exit_fd, b'x')
        assert [key.fd for key, _ in supervisor.selector.select(0)] == [sentinel]
    finally:
        supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, sentinel)
        os.close(sentinel)
        os.close(exit_fd)
        supervisor.selector.close()
    assert process.closed


@_posix_supervisor
def test_parent_eof_stops_watching_before_retirement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    read_fd, write_fd = os.pipe()
    supervisor.parent_liveness_fd = read_fd
    os.close(write_fd)
    supervisor.workers[11] = _supervisor._Worker(_FakeWorkerProcess(11), -1, None)

    def wait_for_retired_workers(state, _wakeup):
        assert state.stopping
        assert not state.selector.select(0)

    monkeypatch.setattr(
        _supervisor._Supervisor, 'wait_for_retired_workers', wait_for_retired_workers
    )
    try:
        supervisor.run()
    finally:
        os.close(read_fd)
        supervisor.selector.close()


@_posix_supervisor
def test_supervisor_wait_never_exceeds_what_the_selector_accepts() -> None:
    """A far-off deadline must not become an `OverflowError` in the loop.

    `epoll_wait` takes signed 32-bit milliseconds, so a healthcheck deadline a
    few thousand years out cannot be handed over as-is. Waking early is free —
    the loop simply runs again.
    """
    import selectors

    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=1))
    supervisor.workers[3] = _supervisor._Worker(
        _FakeWorkerProcess(3), -1, None, health_deadline=time.monotonic() + 1e12
    )

    timeout = supervisor.wait_timeout()

    assert timeout is not None
    assert timeout == _supervisor._MAX_SELECT_TIMEOUT
    # And the value is one the selector will really take.
    selector = selectors.DefaultSelector()
    read_fd, write_fd = os.pipe()
    try:
        selector.register(read_fd, selectors.EVENT_READ)
        os.write(write_fd, b'x')
        assert selector.select(timeout)
    finally:
        selector.close()
        os.close(read_fd)
        os.close(write_fd)


@_posix_supervisor
def test_worker_replacement_capacity_allows_one_bounded_retiring_generation() -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=4))

    def can_spawn(*, process_count: int, active_workers: int) -> bool:
        supervisor.workers = {
            sentinel: _supervisor._Worker(
                _FakeWorkerProcess(sentinel),
                -1,
                None,
                expected_exit=sentinel < process_count - active_workers,
            )
            for sentinel in range(process_count)
        }
        return supervisor.can_spawn_worker()

    target = 4
    assert can_spawn(process_count=target, active_workers=0)
    assert can_spawn(process_count=target * 2 - 1, active_workers=target - 1)
    assert not can_spawn(process_count=target * 2, active_workers=0)
    assert not can_spawn(process_count=target, active_workers=target)


@_posix_supervisor
def test_scale_down_during_reload_preserves_the_unready_replacement() -> None:
    # Insertion order mirrors two serving workers followed by their unready
    # rolling replacement. Reducing the target from two to one must retire the
    # other old worker, not consume the scale-down by killing the replacement.
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    supervisor.workers = {
        sentinel: _supervisor._Worker(_FakeWorkerProcess(sentinel), -1, None)
        for sentinel in (11, 12, 13)
    }
    supervisor.reload_cycle = _supervisor._ReloadCycle(target=11, replacement=13)

    assert supervisor.active_worker_capacity() == 2
    assert supervisor.scale_down_candidate() == 12


@_posix_supervisor
def test_health_retired_reload_replacement_cannot_retire_healthy_target() -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    supervisor.workers = {
        sentinel: _supervisor._Worker(_FakeWorkerProcess(sentinel), -1, None)
        for sentinel in (11, 13)
    }
    supervisor.reload_cycle = _supervisor._ReloadCycle(target=11, replacement=13)

    assert supervisor.is_viable_reload_replacement(13)
    supervisor.workers[13].expected_exit = True
    assert not supervisor.is_viable_reload_replacement(13)
    supervisor.workers[13].expected_exit = False
    assert not supervisor.is_viable_reload_replacement(12)


@_posix_supervisor
def test_failed_reload_replacement_spawn_leaves_no_cycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed spawn cannot leave a target without a real replacement."""
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config())
    supervisor.workers = {
        11: _supervisor._Worker(_FakeWorkerProcess(11), -1, None, ready=True)
    }
    supervisor.schedule_worker_retire(11)

    def fail_spawn(_self: object) -> int:
        raise OSError('planned replacement failure')

    monkeypatch.setattr(_supervisor._Supervisor, 'spawn_worker', fail_spawn)
    with pytest.raises(OSError, match='planned replacement failure'):
        supervisor.reconcile()

    assert supervisor.reload_cycle is None


@_posix_supervisor
def test_expected_retirement_does_not_count_as_a_worker_failure() -> None:
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    supervisor = _supervisor_state(Config())
    worker = _supervisor._Worker(
        _FakeWorkerProcess(11), read_fd, write_fd, expected_exit=True
    )
    supervisor.retire_worker(11, worker)

    assert supervisor.unready_failures == 0


def _startup_failed_worker(sentinel: int, **fields: Any) -> Any:
    from h2corn import _supervisor

    read_fd, write_fd = os.pipe()
    process = _FakeWorkerProcess(sentinel)
    process.exitcode = _supervisor._EXIT_STARTUP_FAILED
    return _supervisor._Worker(process, read_fd, write_fd, **fields)


@pytest.mark.skipif(not gil_is_disabled(), reason='requires private secondary loops')
@pytest.mark.asyncio
@pytest.mark.parametrize('secondary_fails', [False, True])
async def test_lifespan_crash_during_secondary_startup(
    secondary_fails: bool,
) -> None:
    """Publish the first failure without waiting for a peer to finish rollback."""
    from h2corn._lifespan import LifespanStartupError

    primary = asyncio.get_running_loop()
    pending = threading.Event()
    release = threading.Event()
    crash = asyncio.Event()
    first = LookupError('pool closed')
    late = LookupError('peer closed')
    reports: list[BaseException] = []
    reported = asyncio.Event()
    roles = queue.SimpleQueue[bool]()
    roles.put(False)
    roles.put(True)

    async def app(_scope, receive, send):
        await receive()
        if asyncio.get_running_loop() is primary:
            await send({'type': 'lifespan.startup.complete'})
            await crash.wait()
            raise late if secondary_fails else first
        if roles.get_nowait():
            assert await asyncio.to_thread(pending.wait, HANG_BOUND)
            await send({'type': 'lifespan.startup.complete'})
            raise first
        pending.set()
        if not secondary_fails:
            primary.call_soon_threadsafe(crash.set)
        try:
            await asyncio.Future()
        finally:
            assert await asyncio.to_thread(release.wait, HANG_BOUND)

    server = Server(
        app,
        Config(
            bind='127.0.0.1:0',
            loop_threads=3 if secondary_fails else 2,
            lifespan='on',
            timeout_lifespan_startup=None,
        ),
    )

    def report(_loop, context):
        reports.append(context['exception'])
        reported.set()

    handler = primary.get_exception_handler()
    primary.set_exception_handler(report)
    serving = asyncio.create_task(server.serve())
    try:
        with pytest.raises(LifespanStartupError) as ready:
            await asyncio.wait_for(server.wait_started(), HANG_BOUND)
        with pytest.raises(LifespanStartupError) as failed:
            await asyncio.wait_for(asyncio.shield(serving), HANG_BOUND)
        assert ready.value is failed.value
        assert failed.value.__cause__ is first
        assert server.addresses == ()
        assert server.is_draining
        if secondary_fails:
            crash.set()
            await asyncio.wait_for(reported.wait(), HANG_BOUND)
    finally:
        release.set()
        server.shutdown()
        try:
            await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
            await asyncio.gather(serving, return_exceptions=True)
        finally:
            primary.set_exception_handler(handler)
    assert [error.__cause__ for error in reports] == ([late] if secondary_fails else [])


@_posix_supervisor
@pytest.mark.asyncio
@pytest.mark.parametrize('replacement', [False, True])
async def test_supervisor_rejects_lifespan_crash_before_readiness_once(
    unix_socket_dir: Path, replacement: bool
) -> None:
    """startup.complete alone is not permission to retry a broken boot."""
    module = unix_socket_dir / 'broken_boot.py'
    module.write_text("""
from pathlib import Path

async def app(scope, receive, send):
    await receive()
    await send({'type': 'lifespan.startup.complete'})
    if Path('reject').exists():
        raise LookupError('pool closed')
    await receive()
    await send({'type': 'lifespan.shutdown.complete'})
""")
    reject = unix_socket_dir / 'reject'
    if not replacement:
        reject.touch()
    address = str(unix_socket_dir / 'notify')
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notify:
        notify.bind(address)
        notify.settimeout(HANG_BOUND)
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            '-m',
            'h2corn',
            'broken_boot:app',
            '--port',
            '0',
            '--workers',
            '1',
            cwd=unix_socket_dir,
            env={**os.environ, 'NOTIFY_SOCKET': address},
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        try:
            async with asyncio.timeout(HANG_BOUND):
                if replacement:
                    assert await asyncio.to_thread(notify.recv, 64) == b'READY=1'
                    reject.touch()
                    process.send_signal(signal.SIGHUP)
                assert process.stderr is not None
                lines = bytearray()
                attempts = 2 if replacement else 1
                async for line in process.stderr:
                    lines.extend(line)
                    assert lines.count(b'Started worker') <= attempts, lines.decode()
                    if replacement and b'Send SIGHUP to retry' in line:
                        process.terminate()
                assert await process.wait() == (0 if replacement else 1), lines.decode()
        finally:
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                await process.wait()
    assert lines.count(b'Started worker') == attempts
    assert lines.count(b'LookupError: pool closed') == 1
    assert b']: lifespan crashed after startup' in lines
    if replacement:
        assert b'Reload stopped: 0 of 1 replaced' in lines


@_posix_supervisor
def test_run_reports_explicit_startup_failure_without_traceback() -> None:
    result = subprocess.run(
        [
            sys.executable,
            '-c',
            """
from h2corn import Config, run

async def app(scope, receive, send):
    await receive()
    await send({'type': 'lifespan.startup.failed', 'message': 'database offline'})

run(app, Config(bind='127.0.0.1:0'))
""",
        ],
        capture_output=True,
        text=True,
        timeout=HANG_BOUND,
        check=False,
    )
    assert result.returncode == 1, result.stderr
    assert ']: lifespan startup failed: database offline' in result.stderr
    assert result.stderr.count('lifespan startup') == 1
    assert 'HTTP/1 compatibility' not in result.stderr
    assert 'Traceback' not in result.stderr


@_posix_supervisor
@pytest.mark.parametrize('cli', [False, True])
def test_factory_system_exit_is_one_catchable_startup_failure(
    tmp_path: Path, cli: bool
) -> None:
    (tmp_path / 'shop.py').write_text("""
def build():
    with open('calls', 'a') as calls:
        calls.write('x')
    raise SystemExit(2)
""")
    if cli:
        args = [
            '-m',
            'h2corn',
            'shop:build',
            '--factory',
            '--bind',
            '127.0.0.1:0',
            '--log-format',
            'json',
        ]
    else:
        args = [
            '-c',
            """
import sys

from h2corn import Config, run

# Unlike the CLI, run() resolves import strings on Python's search path.
sys.path.insert(0, sys.argv[1])
try:
    run(factory='shop:build', config=Config(bind='127.0.0.1:0', log_format='json'))
except SystemExit as error:
    print(error.code)
""",
            str(tmp_path),
        ]
    result = subprocess.run(
        [sys.executable, *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=HANG_BOUND,
        check=False,
    )
    assert result.returncode == (1 if cli else 0), result.stderr
    assert (tmp_path / 'calls').read_text() == 'x'
    failures = [
        event
        for line in result.stderr.splitlines()
        if (event := json.loads(line))['level'] == 'error'
    ]
    assert [event['event'] for event in failures] == [
        'worker_failed',
        'supervisor_failed',
    ]
    assert failures[0]['phase'] == 'application factory'
    assert failures[0]['detail'].count('SystemExit: 2') == 1
    assert result.stdout.strip() == ('' if cli else '1')


@_posix_supervisor
def test_lifespan_startup_failure_before_readiness_stops_the_server() -> None:
    """The same application fails the same way: no respawn, no repeated side effects."""
    supervisor = _supervisor_state(Config(workers=2))

    supervisor.retire_worker(11, _startup_failed_worker(11))

    assert supervisor.stopping
    assert supervisor.fatal_error == (
        'Stopped: worker [1011] failed startup before the server was '
        'ready. The reason is logged above.'
    )


@_posix_supervisor
@pytest.mark.parametrize('startup_succeeds', [False, True])
def test_reload_waits_for_the_whole_initial_fleet(
    monkeypatch: pytest.MonkeyPatch,
    startup_succeeds: bool,
) -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=2, timeout_worker_healthcheck=None))
    supervisor.workers[11] = _supervisor._Worker(
        _FakeWorkerProcess(11), -1, None, ready=True
    )
    read_fd, write_fd = os.pipe()
    os.set_blocking(read_fd, False)
    process = _FakeWorkerProcess(12)
    supervisor.workers[12] = _supervisor._Worker(process, read_fd, None)
    monkeypatch.setattr(_supervisor._Supervisor, 'spawn_worker', lambda _: 13)
    notified = []
    monkeypatch.setattr(
        _supervisor, 'notify_ready', lambda: notified.append(True) or True
    )
    supervisor.handle_reload()
    try:
        supervisor.reconcile()
        assert supervisor.reload_cycle is None
        assert supervisor.wait_timeout() is None
        assert not notified
        if startup_succeeds:
            os.write(write_fd, _supervisor._CONTROL_READY)
            supervisor.drain_control_messages(12)
            supervisor.reconcile()
            assert notified == [True]
            assert supervisor.reload_cycle == _supervisor._ReloadCycle(11, 13)
        else:
            process.exitcode = _supervisor._EXIT_STARTUP_FAILED
            supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 12)
            assert supervisor.stopping
            assert supervisor.fatal_error is not None
            assert not notified
    finally:
        os.close(write_fd)
        if 12 in supervisor.workers:
            os.close(read_fd)


@_posix_supervisor
@pytest.mark.parametrize('stuck', [False, True])
def test_failed_replacement_startup_keeps_the_serving_fleet(
    monkeypatch: pytest.MonkeyPatch, stuck: bool
) -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=2))
    supervisor.fleet_ready = True
    for sentinel in (11, 12):
        supervisor.workers[sentinel] = _supervisor._Worker(
            _FakeWorkerProcess(sentinel, alive=True), -1, None, ready=True
        )
        supervisor.schedule_worker_retire(sentinel)

    supervisor.workers[13] = _startup_failed_worker(13)
    supervisor.reload_cycle = _supervisor._ReloadCycle(target=11, replacement=13)
    # A second SIGHUP also queues the starting replacement. This doesn't
    # mean the supervisor asked it to exit or should retry its failure.
    supervisor.handle_reload()
    supervisor.reconcile()
    if stuck:
        now = 10.0
        monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now)
        worker = supervisor.workers[13]
        os.set_blocking(worker.control_read_fd, False)
        worker.health_deadline = now
        os.write(worker.quiesce_write_fd, _supervisor._CONTROL_STARTUP_FAILED)
        supervisor.check_worker_healthchecks()
        assert not supervisor.reload_queue
        assert supervisor.reload_cycle is None
        assert supervisor.wait_timeout() == 30
        now += 30
        supervisor.kill_expired_retirements()
        assert worker.forced_retirement_reap
        worker.process.exitcode = -signal.SIGKILL
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 13)

    assert not supervisor.stopping
    assert not supervisor.reload_queue
    assert supervisor.reload_cycle is None
    assert set(supervisor.workers) == {11, 12}
    assert supervisor.unready_failures == 0


@_posix_supervisor
def test_reload_replacement_crash_waits_for_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _supervisor

    now = 10.0
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now)
    supervisor = _supervisor_state(Config(workers=1))
    supervisor.fleet_ready = True
    supervisor.workers[11] = _supervisor._Worker(
        _FakeWorkerProcess(11), -1, None, ready=True
    )
    supervisor.schedule_worker_retire(11)
    read_fd, write_fd = os.pipe()
    process = _FakeWorkerProcess(12)
    process.exitcode = 1
    supervisor.workers[12] = _supervisor._Worker(process, read_fd, write_fd)
    supervisor.reload_cycle = _supervisor._ReloadCycle(target=11, replacement=12)
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 12)
    supervisor.reconcile()
    assert supervisor.wait_timeout() == pytest.approx(
        _supervisor._WORKER_FAILURE_BACKOFF_INITIAL
    )
    now += _supervisor._WORKER_FAILURE_BACKOFF_INITIAL
    monkeypatch.setattr(_supervisor._Supervisor, 'spawn_worker', lambda _: 13)
    supervisor.reconcile()
    assert supervisor.reload_cycle == _supervisor._ReloadCycle(
        target=11, replacement=13
    )


@_posix_supervisor
def test_reload_target_crash_leaves_replacement_to_restore_capacity() -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=1))
    supervisor.fleet_ready = True
    read_fd, write_fd = os.pipe()
    process = _FakeWorkerProcess(11)
    process.exitcode = 1
    supervisor.workers[11] = _supervisor._Worker(process, read_fd, write_fd, ready=True)
    supervisor.schedule_worker_retire(11)
    supervisor.workers[12] = _startup_failed_worker(12)
    supervisor.reload_cycle = _supervisor._ReloadCycle(target=11, replacement=12)
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 11)
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 12)
    assert not supervisor.reload_queue
    assert supervisor.reload_cycle is None
    assert supervisor.unready_failures == 2


@_posix_supervisor
@pytest.mark.parametrize(
    ('initial', 'increments', 'reductions'),
    [(2, 1, 0), (1, 1, 1), (2, 1, 1), (2, 2, 1), (2, 2, 2)],
)
def test_failed_scale_up_withdraws_each_increment_once(
    monkeypatch: pytest.MonkeyPatch, initial: int, increments: int, reductions: int
) -> None:
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=initial))
    supervisor.fleet_ready = True
    for sentinel in range(initial):
        supervisor.workers[sentinel] = _supervisor._Worker(
            _FakeWorkerProcess(sentinel, alive=True), -1, None, ready=True
        )

    def spawn(_self):
        sentinel = len(supervisor.workers)
        supervisor.workers[sentinel] = _startup_failed_worker(sentinel)
        return sentinel

    monkeypatch.setattr(_supervisor._Supervisor, 'spawn_worker', spawn)
    for _ in range(increments):
        supervisor.handle_scale_up()
    supervisor.reconcile()
    assert supervisor.target_workers == initial + increments
    for _ in range(reductions):
        supervisor.handle_scale_down()
    for sentinel in range(initial, initial + increments):
        supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, sentinel)
    supervisor.reconcile()
    assert supervisor.target_workers == initial
    assert supervisor.active_workers() == initial
    assert not supervisor.unready_failures
    assert not supervisor.stopping


@_posix_supervisor
def test_scale_down_while_a_peer_crashes_preserves_owed_capacity() -> None:
    from h2corn import _supervisor

    # Two serving, one newly requested by SIGTTIN and still starting.
    supervisor = _supervisor_state(Config(workers=3))
    supervisor.fleet_ready = True
    supervisor.workers[11] = _supervisor._Worker(
        _FakeWorkerProcess(11), -1, None, ready=True
    )
    read_fd, write_fd = os.pipe()
    peer = _FakeWorkerProcess(12)
    peer.exitcode = 1
    supervisor.workers[12] = _supervisor._Worker(peer, read_fd, write_fd, ready=True)
    supervisor.workers[13] = _startup_failed_worker(13, scale_up=True)

    supervisor.handle_scale_down()
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 12)
    supervisor.reconcile()
    assert not supervisor.workers[13].expected_exit
    supervisor.handle_worker_event(_supervisor._WorkerEvent.EXIT, 13)
    assert supervisor.unready_failures == 2
    assert supervisor.target_workers == 2
    assert supervisor.can_spawn_worker()


@_posix_supervisor
def test_slow_failures_with_nothing_serving_stop_without_a_time_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failures a minute apart, each a timed-out startup, used to respawn forever."""
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=1))
    supervisor.fleet_ready = True
    now = [1000.0]
    monkeypatch.setattr(_supervisor.time, 'monotonic', lambda: now[0])
    for _ in range(3):
        now[0] += 60
        supervisor.retire_worker(11, _startup_failed_worker(11))

    assert supervisor.stopping
    assert supervisor.fatal_error is not None
    assert supervisor.fatal_error.startswith('Stopped: 3 workers exited')


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX file permissions')
@pytest.mark.parametrize(('umask', 'mode'), [(0, 0o644), (0o077, 0o600)])
def test_pidfile_limits_write_access_independently_of_umask(
    tmp_path: Path,
    umask: int,
    mode: int,
) -> None:
    from h2corn import _server

    pid_path = tmp_path / 'h2corn.pid'
    previous_umask = os.umask(umask)
    try:
        with _server._pidfile(Config(pidfile=pid_path)):
            assert pid_path.stat().st_mode & 0o777 == mode
            assert pid_path.read_text() == f'{os.getpid()}\n'
    finally:
        os.umask(previous_umask)
    assert not pid_path.exists()


def test_pidfile_writes_and_cleans_up_regular_file(tmp_path: Path) -> None:
    from h2corn import _server

    pid_path = tmp_path / 'h2corn.pid'

    with _server._pidfile(Config(pidfile=pid_path)):
        assert pid_path.read_text() == f'{os.getpid()}\n'

    assert not pid_path.exists()


@pytest.mark.skipif(sys.platform == 'win32', reason='symlink semantics differ')
def test_pidfile_rejects_preexisting_symlink(tmp_path: Path) -> None:
    from h2corn import _server

    pid_path = tmp_path / 'h2corn.pid'
    victim = tmp_path / 'victim.txt'
    victim.write_text('SECRET\n')
    pid_path.symlink_to(victim)

    with pytest.raises(FileExistsError), _server._pidfile(Config(pidfile=pid_path)):
        pass

    assert victim.read_text() == 'SECRET\n'
    assert pid_path.is_symlink()


@pytest.mark.skipif(
    sys.platform == 'win32',
    reason='an open pidfile cannot be replaced on Windows (it is locked)',
)
def test_pidfile_cleanup_keeps_replaced_path(tmp_path: Path) -> None:
    from h2corn import _server

    pid_path = tmp_path / 'h2corn.pid'

    with _server._pidfile(Config(pidfile=pid_path)):
        pid_path.unlink()
        pid_path.write_text('replacement\n')

    assert pid_path.read_text() == 'replacement\n'


def test_only_run_accepts_import_strings_and_checks_before_binding() -> None:
    from h2corn import run

    with socket.socket() as occupied:
        occupied.bind(('127.0.0.1', 0))
        occupied.listen()
        config = Config(bind=f'127.0.0.1:{occupied.getsockname()[1]}')
        target = cast('Any', 'main:app')
        with pytest.raises(TypeError, match=r'app must be callable.*run'):
            Server(target, config)
        with pytest.raises(TypeError, match=r'factory must be callable.*run'):
            Server(factory=target, config=config)
        with pytest.raises(ValueError, match='module:app form'):
            run('main', config)
        with pytest.raises(ValueError, match='module:app form'):
            run(factory='main:create_app()', config=config)
        for start in (Server, run):
            invoke = cast('Any', start)
            with pytest.raises(TypeError, match='exactly one'):
                invoke(config=config)
            with pytest.raises(TypeError, match='exactly one'):
                invoke(lambda *_: None, config, factory=lambda: None)
            with pytest.raises(TypeError, match='factory must be callable'):
                invoke(config=config, factory=True)


@pytest.mark.parametrize('flag', ['--check-config', '--reload', '--print-config'])
@pytest.mark.parametrize(
    'target',
    ['demoapp', 'demoapp::x', ':app', 'demo:build()', 'demo:app.', 'demo..api:app'],
)
def test_cli_rejects_bad_import_before_reload_or_config_actions(
    flag: str, target: str, capsys: pytest.CaptureFixture[str]
) -> None:
    from h2corn._cli import parse_cli

    with pytest.raises(SystemExit) as failure:
        parse_cli([target, flag], {})
    assert failure.value.code == 2
    assert 'target must be in module:app form' in capsys.readouterr().err


def test_deferred_import_uses_python_search_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from h2corn import _server
    from h2corn._config import ImportSettings

    module = 'demoapp_search_path'
    (tmp_path / f'{module}.py').write_text(
        'raise RuntimeError("unexpected cwd import")'
    )
    src = tmp_path / 'src'
    src.mkdir()
    (src / f'{module}.py').write_text(
        'class Site:\n    async def app(self, scope, receive, send): pass\nsite = Site()'
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(src))
    before = sys.path.copy()
    target = _server.import_target(ImportSettings(target=f'{module}:site.app'))
    assert callable(target)
    assert sys.path == before
    with pytest.raises(
        RuntimeError,
        match=r'attribute .*site.missing.*target .*demoapp_search_path:site.missing',
    ) as failure:
        _server.import_target(ImportSettings(target=f'{module}:site.missing'))
    assert isinstance(failure.value.__cause__, AttributeError)


def test_import_target_names_the_target_when_module_import_fails() -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    with pytest.raises(
        RuntimeError,
        match=r"could not import module 'nosuchmod' from target 'nosuchmod:app'",
    ) as raised:
        _server.import_target(ImportSettings(target='nosuchmod:app'))

    assert isinstance(raised.value.__cause__, ModuleNotFoundError)


def test_import_diagnostic_distinguishes_target_from_dependency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings
    from h2corn._log import ImportTargetError

    monkeypatch.syspath_prepend(str(tmp_path))
    target = ImportSettings(target='broken_shop:app')
    with pytest.raises(ImportTargetError) as missing:
        _server.import_target(target)
    assert (
        missing.value.diagnostic() == "'broken_shop:app': No module named 'broken_shop'"
    )

    (tmp_path / 'broken_shop.py').write_text('import absent_database_driver')
    importlib.invalidate_caches()
    with pytest.raises(ImportTargetError) as broken:
        _server.import_target(target)
    detail = broken.value.diagnostic()
    assert 'broken_shop.py' in detail
    assert "ModuleNotFoundError: No module named 'absent_database_driver'" in detail
    assert '_server.py' not in detail
    assert 'importlib' not in detail


def test_tcp_listener_error_names_the_failed_bind() -> None:
    from h2corn import _socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(('127.0.0.1', 0))
        occupied.listen()
        host, port = occupied.getsockname()

        with pytest.raises(OSError, match=rf'could not bind {host}:{port}:'):
            _socket._build_tcp_listener(host, port, Config())


def test_import_target_requires_callable_attribute(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    module_name = 'demoapp_not_callable'
    (tmp_path / f'{module_name}.py').write_text('app = 1\n')
    monkeypatch.syspath_prepend(str(tmp_path))

    with pytest.raises(
        TypeError,
        match=rf"import target '{module_name}:app' is not callable",
    ):
        _server.import_target(ImportSettings(target=f'{module_name}:app'))


def test_import_target_defers_factory_construction_until_the_serving_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    module_name = 'demoapp_factory'
    (tmp_path / f'{module_name}.py').write_text(
        """
def create_app():
    import asyncio
    asyncio.get_running_loop()
    async def app(scope, receive, send):
        return None
    return app
"""
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    app = _server.import_target(
        ImportSettings(target=f'{module_name}:create_app', factory=True)
    )

    assert _server.worker_server(app, Config()).factory is not None


@pytest.mark.asyncio
async def test_import_target_requires_factory_result_to_be_callable_at_startup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    module_name = 'demoapp_factory_value'
    (tmp_path / f'{module_name}.py').write_text(
        """
def create_app():
    return 1
"""
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    source = _server.import_target(
        ImportSettings(target=f'{module_name}:create_app', factory=True)
    )
    server = _server.worker_server(source, Config(bind='127.0.0.1:0'))
    with pytest.raises(TypeError, match='application factory returned a non-callable'):
        await server.serve()


def test_import_target_uses_app_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    app_dir = tmp_path / 'src'
    app_dir.mkdir()
    (app_dir / 'demoapp_in_app_dir.py').write_text(
        """
async def app(scope, receive, send):
    return None
"""
    )
    monkeypatch.chdir(tmp_path)

    app = _server.import_target(
        ImportSettings(target='demoapp_in_app_dir:app', app_dir=app_dir)
    )

    assert callable(app)


def test_import_target_moves_app_dir_to_sys_path_front(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    app_dir = tmp_path / 'src'
    shadow_dir = tmp_path / 'shadow'
    app_dir.mkdir()
    shadow_dir.mkdir()
    (app_dir / 'demoapp_precedence.py').write_text(
        """
async def app(scope, receive, send):
    return None

app.source = 'app-dir'
"""
    )
    (shadow_dir / 'demoapp_precedence.py').write_text(
        """
async def app(scope, receive, send):
    return None

app.source = 'shadow'
"""
    )
    monkeypatch.setattr(sys, 'path', [str(shadow_dir), str(app_dir), *sys.path])
    monkeypatch.chdir(tmp_path)

    app = _server.import_target(
        ImportSettings(target='demoapp_precedence:app', app_dir=app_dir)
    )

    assert vars(app)['source'] == 'app-dir'


def test_import_target_loads_env_file_before_import(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    app_dir = tmp_path / 'src'
    app_dir.mkdir()
    env_file = tmp_path / '.env'
    env_file.write_text('DEMO_APP_VALUE=loaded\n')
    (app_dir / 'demoapp_from_env.py').write_text(
        """
import os

async def app(scope, receive, send):
    return None

app.loaded = os.environ['DEMO_APP_VALUE']
"""
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv('DEMO_APP_VALUE', raising=False)

    app = _server.import_target(
        ImportSettings(
            target='demoapp_from_env:app',
            app_dir=app_dir,
            env_file=env_file,
        )
    )

    assert vars(app)['loaded'] == 'loaded'


def test_import_target_env_file_does_not_override_existing_environment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server
    from h2corn._cli import ImportSettings

    app_dir = tmp_path / 'src'
    app_dir.mkdir()
    env_file = tmp_path / '.env'
    env_file.write_text('DEMO_APP_VALUE=loaded\n')
    (app_dir / 'demoapp_existing_env.py').write_text(
        """
import os

async def app(scope, receive, send):
    return None

app.loaded = os.environ['DEMO_APP_VALUE']
"""
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('DEMO_APP_VALUE', 'existing')

    app = _server.import_target(
        ImportSettings(
            target='demoapp_existing_env:app',
            app_dir=app_dir,
            env_file=env_file,
        )
    )

    assert vars(app)['loaded'] == 'existing'


@pytest.mark.parametrize(
    'family',
    [
        socket.AF_INET,
        pytest.param(
            getattr(socket, 'AF_UNIX', None),
            marks=pytest.mark.skipif(
                sys.platform == 'win32',
                reason='unix sockets are not supported on Windows',
            ),
        ),
    ],
)
@_posix_fd_bind
def test_build_sockets_preserves_fd_listener_family(
    unix_socket_dir: Path,
    family: int,
) -> None:
    from h2corn import _socket

    listener = socket.socket(family, socket.SOCK_STREAM)
    with listener:
        if family == getattr(socket, 'AF_UNIX', None):
            listener.bind(str(unix_socket_dir / 'listener.sock'))
        else:
            listener.bind(('127.0.0.1', 0))
        listener.listen(1)

        leases = _socket._build_sockets(Config(bind=(f'fd://{listener.fileno()}',)))

        assert len(leases) == 1
        assert isinstance(leases[0], _socket._BorrowedListener)
        assert leases[0].socket is not None
        assert leases[0].socket.family == family
        # Borrowed listeners use a duplicate. A server can close its native
        # copy after serving without taking the embedding caller's fd with it.
        assert leases[0].socket.fileno() != listener.fileno()
        assert leases[0].socket.getsockname() == listener.getsockname()
        # Adoption borrows the descriptor; releasing the lease must not
        # close it out from under the `with` block that owns it.
        leases[0].release()


@pytest.mark.skipif(
    sys.platform == 'darwin',
    reason='Darwin cannot query SO_ACCEPTCONN on inherited descriptors',
)
@_posix_fd_bind
def test_adopting_a_descriptor_that_is_not_a_listener_is_refused() -> None:
    """
    An `fd://` bind names someone else's descriptor. A descriptor that
    cannot serve is rejected, and — since we never owned it — left open.
    """
    from h2corn import _socket

    connected = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with connected:
        with pytest.raises(ValueError, match='is not listening'):
            _socket._build_sockets(Config(bind=(f'fd://{connected.fileno()}',)))
        # Still ours, still usable: the refusal did not consume it.
        assert connected.fileno() >= 0
        # Inspect the shared descriptor flag, not the wrapper's cached mode.
        assert not os.get_blocking(connected.fileno())
        connected.listen(1)


def test_binding_the_same_descriptor_twice_is_refused() -> None:
    """
    Two listeners built from one descriptor would both own it and both
    close it, so the pair is rejected where it is written.
    """
    with pytest.raises(ValueError, match='duplicate bind entry'):
        Config(bind=('fd://7', 'fd://7'))


@pytest.mark.skipif(
    sys.platform == 'win32', reason='the signal wakeup pipe is a POSIX mechanism'
)
def test_signal_wakeup_pipe_yields_nonblocking_fd() -> None:
    # However the pipe is created (os.pipe2 on Linux, os.pipe + set_blocking
    # elsewhere), it must hand back both ends as a tagged pipe and close them
    # again on exit.
    from h2corn import _socket

    with _socket.signal_wakeup_pipe() as pipe:
        assert isinstance(pipe, _socket.SignalWakeupPipe)
        assert pipe.read_fd >= 0
        assert pipe.write_fd >= 0
        assert os.get_blocking(pipe.read_fd) is False
        assert os.get_blocking(pipe.write_fd) is False
        read_fd = pipe.read_fd
        write_fd = pipe.write_fd
    with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
        os.fstat(read_fd)
    with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
        os.fstat(write_fd)


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX control pipes')
def test_nonblocking_pipe_is_close_on_exec() -> None:
    from h2corn._socket import nonblocking_pipe

    read_fd, write_fd = nonblocking_pipe()
    try:
        assert not os.get_blocking(read_fd)
        assert not os.get_blocking(write_fd)
        assert not os.get_inheritable(read_fd)
        assert not os.get_inheritable(write_fd)
    finally:
        os.close(read_fd)
        os.close(write_fd)


def test_cli_trusted_proxy_flags_replace_base_values(
    tmp_path: Path,
) -> None:
    from h2corn._cli import parse_cli

    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text(
        """
trusted_peers = ["127.0.0.1", "::1"]
""".strip()
    )
    _, app, config = parse_cli([
        '--config',
        str(config_path),
        '--trusted-peers',
        '10.0.0.1, unix',
        'example:app',
    ])
    assert app.target == 'example:app'
    assert app.factory is False
    assert config.trusted_peers == ('10.0.0.1', 'unix')


def test_cli_repeated_bind_replaces_base_bind_values(
    tmp_path: Path,
) -> None:
    from h2corn._cli import parse_cli

    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('bind = ["127.0.0.1:9010"]')
    _, _, config = parse_cli([
        '--config',
        str(config_path),
        '--bind',
        '127.0.0.1:9030',
        '--bind',
        'unix:/tmp/h2corn.sock',
        'example:app',
    ])
    assert config.bind == ('127.0.0.1:9030', 'unix:/tmp/h2corn.sock')


def test_cli_arguments_override_env_and_toml_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from h2corn._cli import parse_cli

    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text(
        """
port = 9010
http1 = false
access_log = false
""".strip()
    )
    monkeypatch.setenv('H2CORN_PORT', '9020')
    monkeypatch.setenv('H2CORN_HTTP1', 'false')
    monkeypatch.setenv('H2CORN_ACCESS_LOG', 'false')
    _, _, config = parse_cli([
        '--config',
        str(config_path),
        '--port',
        '9030',
        '--http1',
        '--no-h2-extended-connect',
        '--access-log',
        'example:app',
    ])
    assert config.bind == ('127.0.0.1:9030',)
    assert config.http1 is True
    assert config.h2_extended_connect is False
    assert config.access_log is True


def test_cli_legacy_env_port_overrides_toml_listener(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from h2corn._cli import parse_cli

    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('port = 9010')
    monkeypatch.setenv('H2CORN_PORT', '9020')
    _, _, config = parse_cli(['--config', str(config_path), 'example:app'])
    assert config.bind == ('127.0.0.1:9020',)


def test_cli_factory_flag_is_forwarded_to_import_target() -> None:
    from h2corn._cli import ImportSettings, parse_cli

    _, import_settings, _ = parse_cli(['--factory', 'example:create_app'])
    assert import_settings == ImportSettings(
        target='example:create_app',
        factory=True,
    )


def test_cli_app_dir_is_forwarded_to_import_target(
    tmp_path: Path,
) -> None:
    from h2corn._cli import ImportSettings, parse_cli

    _, import_settings, _ = parse_cli([
        '--app-dir',
        str(tmp_path / 'src'),
        'example:app',
    ])
    assert import_settings == ImportSettings(
        target='example:app',
        app_dir=(tmp_path / 'src').resolve(),
    )


def test_cli_env_file_is_forwarded_to_import_target(
    tmp_path: Path,
) -> None:
    from h2corn._cli import ImportSettings, parse_cli

    _, import_settings, _ = parse_cli([
        '--env-file',
        str(tmp_path / '.env'),
        'example:app',
    ])
    assert import_settings == ImportSettings(
        target='example:app',
        env_file=(tmp_path / '.env').resolve(),
    )


def test_cli_check_config_exits_before_import_and_serve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    imported = False
    served = False

    def _import_target(_import_settings):
        nonlocal imported
        imported = True
        return object()

    def _serve(_app, config=None):
        nonlocal served
        served = True

    monkeypatch.setattr(_server, 'import_target', _import_target)
    monkeypatch.setattr(_server, '_launch', _serve)
    monkeypatch.setattr(sys, 'argv', ['h2corn', '--check-config', 'example:app'])

    _server.main()

    assert imported is False
    assert served is False


def test_cli_check_config_works_without_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    imported = False
    served = False

    def _import_target(_import_settings):
        nonlocal imported
        imported = True
        return object()

    def _serve(_app, config=None):
        nonlocal served
        served = True

    monkeypatch.setattr(_server, 'import_target', _import_target)
    monkeypatch.setattr(_server, '_launch', _serve)
    monkeypatch.setattr(sys, 'argv', ['h2corn', '--check-config'])

    _server.main()

    assert imported is False
    assert served is False


def test_cli_print_config_exits_before_import_and_serve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    imported = False
    served = False
    stdout = io.StringIO()

    def _import_target(_import_settings):
        nonlocal imported
        imported = True
        return object()

    def _serve(_app, config=None):
        nonlocal served
        served = True

    monkeypatch.setattr(_server, 'import_target', _import_target)
    monkeypatch.setattr(_server, '_launch', _serve)
    monkeypatch.setattr(sys, 'stdout', stdout)
    monkeypatch.setattr(
        sys,
        'argv',
        ['h2corn', '--print-config', '--workers', '2', 'example:app'],
    )

    _server.main()

    assert imported is False
    assert served is False
    assert 'workers = 2' in stdout.getvalue()


def test_cli_print_config_works_without_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _server

    imported = False
    served = False
    stdout = io.StringIO()

    def _import_target(_import_settings):
        nonlocal imported
        imported = True
        return object()

    def _serve(_app, config=None):
        nonlocal served
        served = True

    monkeypatch.setattr(_server, 'import_target', _import_target)
    monkeypatch.setattr(_server, '_launch', _serve)
    monkeypatch.setattr(sys, 'stdout', stdout)
    monkeypatch.setattr(sys, 'argv', ['h2corn', '--print-config'])

    _server.main()

    assert imported is False
    assert served is False
    assert 'workers = 1' in stdout.getvalue()


def test_cli_print_config_round_trips_paths_and_unlimited_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from h2corn import _server

    stdout = io.StringIO()
    pid_path = tmp_path / 'h2corn test.pid'

    monkeypatch.setattr(sys, 'stdout', stdout)
    monkeypatch.setattr(
        sys,
        'argv',
        [
            'h2corn',
            '--print-config',
            '--pidfile',
            os.fspath(pid_path),
            '--websocket-max-message-size',
            'none',
        ],
    )

    _server.main()

    printed = stdout.getvalue()
    parsed = tomllib.loads(printed)
    assert parsed['pidfile'] == os.fspath(pid_path)
    assert parsed['websocket_max_message_size'] == 'none'
    assert Config.from_mapping(parsed) == Config(
        pidfile=pid_path,
        websocket_max_message_size=None,
    )


@pytest.mark.asyncio
async def test_serve_warns_about_settings_only_a_supervisor_implements(
    recwarn: pytest.WarningsRecorder,
) -> None:
    """
    Worker retirement is something a supervisor does to a worker. An
    embedded server has no supervisor, so those settings do nothing — and
    saying so beats appearing to accept them.
    """
    from h2corn import Server

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', max_requests=100, access_log=False))
    serving = asyncio.create_task(server.serve())
    # Recorded rather than scoped to a `pytest.warns` block: the warning is
    # raised by the serve task, so exactly when it lands relative to any
    # block here is the scheduler's business.
    await server.wait_started()
    server.shutdown()
    await serving

    assert [
        str(warning.message)
        for warning in recwarn
        if 'max_requests describes' in str(warning.message)
    ]


@pytest.mark.asyncio
async def test_wait_started_resolves_when_the_listeners_are_live() -> None:
    from h2corn import Server

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', access_log=False))
    serving = asyncio.create_task(server.serve())
    await server.wait_started()
    try:
        # Readiness means connectable, not merely bound.
        host, _, port = server.addresses[0].rpartition(':')
        _reader, writer = await asyncio.open_connection(host, int(port))
        writer.close()
        await writer.wait_closed()
    finally:
        server.shutdown()
        await serving


@pytest.mark.asyncio
async def test_wait_started_can_be_awaited_before_serve_begins() -> None:
    """The waiter may reach the future first; both orders must work."""
    from h2corn import Server

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', access_log=False))
    waiting = asyncio.ensure_future(server.wait_started())
    await asyncio.sleep(0)
    serving = asyncio.create_task(server.serve())
    await asyncio.wait_for(waiting, timeout=10)
    assert server.addresses
    server.shutdown()
    await serving


@pytest.mark.asyncio
async def test_wait_started_raises_what_stopped_a_server_that_never_started() -> None:
    """Otherwise a bind failure is indistinguishable from a slow start."""
    from h2corn import Server

    async def app(scope, receive, send):
        return None

    # TEST-NET-1 (RFC 5737): never assignable, so the bind always fails.
    server = Server(app, Config(bind=('192.0.2.1:9',)))
    serving = asyncio.create_task(server.serve())
    with pytest.raises(
        OSError,
        check=lambda error: (
            isinstance(error.__cause__, OSError)
            and error.__cause__.errno
            == (10049 if sys.platform == 'win32' else errno.EADDRNOTAVAIL)
        ),
    ):
        await asyncio.wait_for(server.wait_started(), timeout=10)
    with pytest.raises(
        OSError,
        check=lambda error: (
            isinstance(error.__cause__, OSError)
            and error.__cause__.errno
            == (10049 if sys.platform == 'win32' else errno.EADDRNOTAVAIL)
        ),
    ):
        await serving


@pytest.mark.asyncio
async def test_wait_started_does_not_call_a_stopped_server_started() -> None:
    """Readiness describes the running server, not the one that ran."""
    from h2corn import Server

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', access_log=False))
    serving = asyncio.create_task(server.serve())
    await server.wait_started()
    server.shutdown()
    await serving

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(server.wait_started(), timeout=0.25)


@pytest.mark.asyncio
async def test_wait_started_refuses_to_wait_on_a_shutting_down_server() -> None:
    """
    Waiting on a draining server would mean waiting for the lifecycle after
    this one, which is not what anyone asking means.
    """
    from h2corn import Server

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            message = await receive()
            await send({'type': f'{message["type"]}.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', access_log=False))
    serving = asyncio.create_task(server.serve())
    await server.wait_started()
    server.shutdown()
    with pytest.raises(RuntimeError, match='shutting down'):
        await server.wait_started()
    await serving


@pytest.mark.asyncio
async def test_shutdown_during_claimed_starting_generation() -> None:
    """Shutdown cannot be overwritten by a later readiness publication.

    The lock deliberately releases after generation publication and holds the
    serving thread there. That gives shutdown the exact historical
    claim-to-begin slot without scheduler luck or a sleep.
    """
    from h2corn import Server

    claim_released = threading.Event()
    continue_claim = threading.Event()
    late_started = threading.Event()
    body_entered = threading.Event()
    release_body = threading.Event()

    async def app(scope, receive, send):
        raise AssertionError('the test replaces the embedded lifecycle')

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='off', access_log=False))

    class ClaimWindowLock:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._first_exit = True
            self._shutdown_seen = False

        def __enter__(self):
            self._lock.acquire()
            return self

        def __exit__(self, *_args: object) -> None:
            state = server._readiness.value
            self._lock.release()
            if self._first_exit:
                self._first_exit = False
                claim_released.set()
                assert continue_claim.wait(2), 'test did not release claim window'
            elif state == 'stopping':
                self._shutdown_seen = True
            elif self._shutdown_seen and state == 'starting':
                # This branch is reachable only with the killing mutation:
                # STARTING was published after shutdown released the lock.
                late_started.set()
                assert continue_claim.wait(2), 'test did not release late STARTING'

    async def body(_generation) -> None:
        body_entered.set()
        await asyncio.to_thread(release_body.wait)

    server._state_lock = ClaimWindowLock()  # type: ignore[assignment]
    server._serve_embedded = body  # type: ignore[method-assign]
    failures: list[BaseException] = []

    def serve_in_thread() -> None:
        try:
            asyncio.run(server.serve())
        except BaseException as exc:
            failures.append(exc)

    thread = threading.Thread(target=serve_in_thread)
    thread.start()
    try:
        await asyncio.wait_for(asyncio.to_thread(claim_released.wait), timeout=2)
        server.shutdown()
        continue_claim.set()
        await asyncio.wait_for(asyncio.to_thread(body_entered.wait), timeout=2)
        with pytest.raises(RuntimeError, match='shutting down'):
            await server.wait_started()
        assert not late_started.is_set()
    finally:
        continue_claim.set()
        release_body.set()
        await asyncio.to_thread(thread.join, 2)
    assert not thread.is_alive()
    assert failures == []


@pytest.mark.asyncio
@pytest.mark.skipif(
    not gil_is_disabled(),
    reason='requires a free-threaded interpreter with the GIL disabled',
)
async def test_shutdown_publishes_before_its_lifecycle_loop_can_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A shutdown thread cannot retain a loop after the lifecycle releases it.

    The test pauses the old snapshot-then-publish shape *after* it releases
    the state lock. The owning loop is then allowed to return and close before
    publication resumes. The fixed shape publishes while still locked, so the
    publication event wins and no closed-loop call is possible.
    """
    from h2corn import Server

    body_started = threading.Event()
    release_body = threading.Event()
    release_shutdown = threading.Event()
    published = threading.Event()
    timeline: queue.SimpleQueue[str] = queue.SimpleQueue()
    shutdown_errors: list[BaseException] = []
    serve_errors: list[BaseException] = []

    async def app(_scope, _receive, _send):
        raise AssertionError('the test replaces the embedded lifecycle')

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='off', access_log=False))

    class PublicationLock:
        def __init__(self) -> None:
            self._lock = threading.Lock()

        def __enter__(self):
            self._lock.acquire()
            return self

        def __exit__(self, *_args: object) -> None:
            self._lock.release()
            # Shutdown snapshots the generation and stops readiness together.
            if threading.current_thread() is not shutdown_thread:
                return
            if published.is_set():
                timeline.put('published')
                return
            timeline.put('snapshot')
            assert release_shutdown.wait(2), 'test did not release shutdown'

    async def body(_generation) -> None:
        body_started.set()
        await asyncio.to_thread(release_body.wait)

    lock = PublicationLock()
    server._state_lock = lock  # type: ignore[assignment]
    server._serve_embedded = body  # type: ignore[method-assign]

    def serve_in_thread() -> None:
        try:
            asyncio.run(server.serve())
        except BaseException as exc:
            serve_errors.append(exc)

    def shutdown_in_thread() -> None:
        try:
            server.shutdown()
        except BaseException as exc:
            shutdown_errors.append(exc)

    serve_thread = threading.Thread(target=serve_in_thread)
    shutdown_thread: threading.Thread | None = None
    serve_thread.start()
    try:
        await asyncio.wait_for(asyncio.to_thread(body_started.wait), timeout=2)
        generation = server._generation
        assert generation is not None
        call_soon_threadsafe = generation.loop.call_soon_threadsafe

        def publish(callback, *args, **kwargs):
            published.set()
            return call_soon_threadsafe(callback, *args, **kwargs)

        monkeypatch.setattr(generation.loop, 'call_soon_threadsafe', publish)
        shutdown_thread = threading.Thread(target=shutdown_in_thread)
        shutdown_thread.start()
        outcome = await asyncio.wait_for(asyncio.to_thread(timeline.get), timeout=2)

        # The stale implementation reaches ``snapshot``. Let the body return
        # before allowing shutdown to continue, deterministically closing its
        # loop first; the recorded RuntimeError makes that mutation red.
        release_body.set()
        await asyncio.wait_for(asyncio.to_thread(serve_thread.join, 2), timeout=3)
        release_shutdown.set()
        await asyncio.wait_for(asyncio.to_thread(shutdown_thread.join, 2), timeout=3)
    finally:
        release_body.set()
        release_shutdown.set()
        if shutdown_thread is not None:
            await asyncio.to_thread(shutdown_thread.join, 2)
        await asyncio.to_thread(serve_thread.join, 2)

    assert not serve_thread.is_alive()
    assert shutdown_thread is not None and not shutdown_thread.is_alive()
    assert shutdown_errors == []
    assert serve_errors == []
    assert outcome == 'published'


@pytest.mark.asyncio
async def test_abandoned_readiness_waits_do_not_accumulate() -> None:
    """A caller that gives up must not leave a future behind for the server's
    lifetime — nor an exception nobody retrieves when the server later ends.
    """
    from h2corn import Server

    async def app(scope, receive, send):
        return None

    server = Server(app, Config(bind='127.0.0.1:0'))
    for _ in range(20):
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(server.wait_started(), timeout=0.001)

    assert server._started_waiters == []


@pytest.mark.asyncio
async def test_wait_started_reports_a_configuration_serve_can_never_honour() -> None:
    """`workers` is rejected before any lifecycle begins, so a waiter that
    arrived first would otherwise wait for a server that can never start.
    """
    from h2corn import Server

    async def app(scope, receive, send):
        return None

    server = Server(app, Config(bind='127.0.0.1:0', workers=4))
    waiting = asyncio.ensure_future(server.wait_started())
    await asyncio.sleep(0)
    with pytest.raises(NotImplementedError):
        await server.serve()
    with pytest.raises(NotImplementedError):
        await asyncio.wait_for(waiting, timeout=5)


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX process configuration')
@pytest.mark.parametrize(
    ('config', 'error_type', 'message'),
    [
        (
            Config(
                bind='127.0.0.1:0',
                pidfile=Path('server.pid'),
                user=os.getuid() if hasattr(os, 'getuid') else 1,
            ),
            ValueError,
            'cannot combine pidfile',
        ),
        (
            Config(bind='127.0.0.1:0', workers=2),
            NotImplementedError,
            'only supports workers=1',
        ),
        (Config(bind='127.0.0.1:0', max_requests=1), UserWarning, 'nothing supervises'),
    ],
)
async def test_claimed_generation_preflight_settles_waiters(
    config: Config,
    error_type: type[BaseException],
    message: str,
) -> None:
    """Preflight runs after claim, so an existing waiter gets its real error."""
    from h2corn import Server

    waiter_registered = asyncio.Event()

    class Waiters(list[asyncio.Future[None]]):
        def append(self, waiter: asyncio.Future[None]) -> None:
            super().append(waiter)
            waiter_registered.set()

    async def app(scope, receive, send):
        raise AssertionError('preflight must fail before application startup')

    server = Server(app, config)
    server._started_waiters = Waiters()
    waiting = asyncio.create_task(server.wait_started())
    await asyncio.wait_for(waiter_registered.wait(), timeout=2)
    with warnings.catch_warnings():
        warnings.simplefilter('error')
        serving = asyncio.create_task(server.serve())
        with pytest.raises(error_type, match=message) as serving_error:
            await asyncio.wait_for(serving, timeout=2)
    with pytest.raises(error_type, match=message) as waiting_error:
        await asyncio.wait_for(waiting, timeout=2)
    assert waiting_error.value is serving_error.value


@pytest.mark.asyncio
@pytest.mark.skipif(
    not gil_is_disabled(),
    reason='requires a free-threaded interpreter with the GIL disabled',
)
async def test_duplicate_serve_does_not_settle_active_generation() -> None:
    """A failed claim must not answer waiters belonging to the first claim."""
    from h2corn import Server

    startup_entered = asyncio.Event()

    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        assert (await receive())['type'] == 'lifespan.startup'
        startup_entered.set()
        await asyncio.Future()

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='on', access_log=False))
    serving = asyncio.create_task(server.serve())
    await asyncio.wait_for(startup_entered.wait(), timeout=2)
    waiter_registered = asyncio.Event()

    class Waiters(list[asyncio.Future[None]]):
        def append(self, waiter: asyncio.Future[None]) -> None:
            super().append(waiter)
            waiter_registered.set()

    server._started_waiters = Waiters()
    waiting = asyncio.create_task(server.wait_started())
    await asyncio.wait_for(waiter_registered.wait(), timeout=2)
    with pytest.raises(RuntimeError, match='already has an active'):
        await server.serve()
    assert not waiting.done()
    server.shutdown()
    with pytest.raises(RuntimeError, match='shutting down'):
        await asyncio.wait_for(waiting, timeout=2)
    await asyncio.wait_for(serving, timeout=2)


@pytest.mark.asyncio
@pytest.mark.skipif(
    not gil_is_disabled(),
    reason='requires a free-threaded interpreter with the GIL disabled',
)
@pytest.mark.parametrize(
    'exit_kind', ['failed', 'raise', 'timeout', 'cancel', 'shutdown']
)
@pytest.mark.parametrize('listener_kind', ['tcp', 'unix'])
async def test_pre_native_exit_releases_created_listener(
    exit_kind: str,
    listener_kind: str,
    unix_socket_dir: Path,
) -> None:
    """Nothing before native adoption may consume a created listener lease."""
    from h2corn import Server

    if listener_kind == 'unix' and sys.platform == 'win32':
        pytest.skip('unix sockets are not supported')
    entered = asyncio.Event()
    socket_path = unix_socket_dir / f'{exit_kind}.sock'
    port: int | None = None
    bind = ('127.0.0.1:0',) if listener_kind == 'tcp' else (f'unix:{socket_path}',)

    async def app(scope, receive, send):
        nonlocal port
        assert scope['type'] == 'lifespan'
        assert (await receive())['type'] == 'lifespan.startup'
        if listener_kind == 'tcp':
            port = server_port(server)
        entered.set()
        if exit_kind == 'failed':
            await send({'type': 'lifespan.startup.failed', 'message': 'planned'})
            return
        if exit_kind == 'raise':
            raise RuntimeError('planned startup failure')
        await asyncio.Future()

    server = Server(
        app,
        Config(
            bind=bind,
            lifespan='on',
            access_log=False,
            timeout_lifespan_startup=0.02 if exit_kind == 'timeout' else 60,
        ),
    )
    fd_baseline = open_fd_count()
    serving = asyncio.create_task(server.serve())
    if exit_kind in {'cancel', 'shutdown'}:
        await asyncio.wait_for(entered.wait(), timeout=2)
        if exit_kind == 'cancel':
            serving.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(serving, timeout=2)
        else:
            server.shutdown()
            await asyncio.wait_for(serving, timeout=2)
    elif exit_kind == 'timeout':
        with pytest.raises(RuntimeError, match='lifespan startup timed out'):
            await asyncio.wait_for(serving, timeout=2)
    else:
        with pytest.raises(RuntimeError, match='lifespan startup'):
            await asyncio.wait_for(serving, timeout=2)

    assert server.addresses == ()
    assert open_fd_count() == fd_baseline
    if listener_kind == 'tcp':
        assert port is not None
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as rebound:
            rebound.bind(('127.0.0.1', port))
    else:
        assert not socket_path.exists()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as rebound:
            rebound.bind(str(socket_path))
        socket_path.unlink()


@pytest.mark.asyncio
@pytest.mark.skipif(
    not gil_is_disabled(),
    reason='requires a free-threaded interpreter with the GIL disabled',
)
@_posix_fd_bind
async def test_pre_native_exit_preserves_borrowed_fd() -> None:
    """A failed embedded lifespan releases only h2corn's borrowed-fd duplicate."""
    from h2corn import Server

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)

        async def app(scope, receive, send):
            assert scope['type'] == 'lifespan'
            assert (await receive())['type'] == 'lifespan.startup'
            await send({'type': 'lifespan.startup.failed', 'message': 'planned'})

        server = Server(
            app,
            Config(
                bind=(f'fd://{listener.fileno()}',),
                access_log=False,
                lifespan='on',
            ),
        )
        with pytest.raises(RuntimeError, match='planned'):
            await asyncio.wait_for(server.serve(), timeout=2)
        _assert_listener_accepts(listener)
        os.fstat(listener.fileno())


@pytest.mark.asyncio
async def test_pre_native_release_attempts_all_and_preserves_startup_error() -> None:
    from h2corn import Server
    from h2corn._lib import prepare_config

    sentinel = RuntimeError('sentinel startup failure')
    released: list[str] = []

    class Lease:
        def __init__(self, name: str, error: BaseException | None = None) -> None:
            self.name = name
            self.error = error

        def release(self) -> None:
            released.append(self.name)
            if self.error is not None:
                raise self.error

    def create_app():
        raise sentinel

    config = Config(lifespan='on')
    server = Server(factory=create_app, config=config)
    first = Lease('first', RuntimeError('cleanup failure'))
    second = Lease('second')

    async def body(generation) -> None:
        await server._serve_with_primary_lifespan(
            generation,
            cast('list[ListenerLease]', [first, second]),
            prepared_config=prepare_config(config),
        )

    serving = asyncio.create_task(
        server._await_generation(server._claim_generation(body))
    )
    with pytest.raises(RuntimeError, match='sentinel startup failure') as error:
        await asyncio.wait_for(serving, timeout=2)
    assert error.value is sentinel
    assert released == ['second', 'first']


@pytest.mark.asyncio
async def test_shutdown_wins_startup_and_waits_for_retained_lifespan() -> None:
    startup_entered = asyncio.Event()
    cancellation_seen = asyncio.Event()
    release_retained = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def app(scope, receive, _send):
        assert scope['type'] == 'lifespan'
        assert (await receive())['type'] == 'lifespan.startup'
        startup_entered.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancellation_seen.set()
            await release_retained.wait()
            cleanup_finished.set()
            raise

    config = Config(
        bind='127.0.0.1:0',
        lifespan='on',
        timeout_lifespan_startup=None,
        access_log=False,
    )
    server = Server(app, config)
    public = asyncio.create_task(server.serve())
    try:
        await asyncio.wait_for(startup_entered.wait(), HANG_BOUND)
        server.shutdown()
        await asyncio.wait_for(cancellation_seen.wait(), HANG_BOUND)
        await asyncio.wait_for(asyncio.shield(public), HANG_BOUND)
        assert server.addresses == ()
        assert server.is_draining
        assert not cleanup_finished.is_set()
        with pytest.raises(RuntimeError, match='still releasing'):
            await server.serve()
    finally:
        release_retained.set()
        await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
    assert cleanup_finished.is_set()
    assert not server.is_draining


def test_native_setup_failure_survives_lifespan_rollback_failure() -> None:
    result = subprocess.run(
        [
            sys.executable,
            '-c',
            """
import asyncio
from h2corn import Config, Server

async def main():
    async def unused_app(*args):
        raise AssertionError('no requests are sent')

    warm = Server(unused_app, Config(bind='127.0.0.1:0', runtime_threads=1, lifespan='off', access_log=False))
    warming = asyncio.create_task(warm.serve())
    await warm.wait_started()
    warm.shutdown()
    await warming

    def create_app():
        asyncio.get_running_loop()
        async def app(scope, receive, send):
            assert (await receive())['type'] == 'lifespan.startup'
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.failed', 'message': 'rollback failed'})
        return app

    loop = asyncio.get_running_loop()
    reported = loop.create_future()
    reports = []
    def report(loop, context):
        reports.append(context)
        if not reported.done():
            reported.set_result(context)
    loop.set_exception_handler(report)

    server = Server(factory=create_app, config=Config(bind='127.0.0.1:0', runtime_threads=2, lifespan='on', access_log=False))
    try:
        await server.serve()
    except ValueError as error:
        assert 'runtime_threads' in str(error), error
    else:
        raise AssertionError('native runtime configuration must fail')
    async with asyncio.timeout(10):
        context = await reported
    assert isinstance(context['exception'], RuntimeError), context
    assert 'rollback failed' in str(context['exception']), context
    assert len(reports) == 1, reports
    assert not server.is_draining

asyncio.run(main())
""",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=HANG_BOUND,
    )
    assert result.returncode == 0, result.stderr


def test_env_file_is_read_before_privileges_drop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    An env file holds a deployment's secrets and is routinely readable only
    by the starting user, so the supervisor resolves it before forking. This
    seals the file at the moment of the drop: a worker that still sees the
    value was handed it, not left to reopen a file it can no longer read.
    """
    from dataclasses import replace

    from h2corn import _server
    from h2corn._cli import ImportSettings

    env_file = tmp_path / 'secrets.env'
    env_file.write_text('ENVDEMO_SECRET=from-file\n')
    (tmp_path / 'envdemo.py').write_text(
        'import os\n'
        'async def app(scope, receive, send):\n'
        '    return None\n'
        "app.loaded = os.environ.get('ENVDEMO_SECRET')\n"
    )
    monkeypatch.setenv('ENVDEMO_SECRET', '')
    monkeypatch.delenv('ENVDEMO_SECRET')

    settings = ImportSettings(target='envdemo:app', app_dir=tmp_path, env_file=env_file)
    # What serve_with_supervisor does before it forks.
    _server.load_env_file(env_file)
    worker_settings = replace(settings, env_file=None)

    env_file.chmod(0o000)
    try:
        app = _server.import_target(worker_settings)
    finally:
        env_file.chmod(0o600)

    assert vars(app)['loaded'] == 'from-file'


@_posix_supervisor
def test_crash_loop_is_detected_after_a_worker_was_once_healthy() -> None:
    """
    The gate asks whether anything is serving now, not whether anything ever
    did. A lifetime latch meant one healthy worker at any point disabled
    crash-loop termination for good, so a deployment that came up and later
    broke respawned forever in silence.
    """
    from h2corn import _supervisor

    supervisor = _supervisor_state(Config(workers=1))
    # A worker reached READY, then went away.
    supervisor.workers[11] = _supervisor._Worker(
        _FakeWorkerProcess(11), -1, None, ready=True
    )
    supervisor.workers.pop(11)

    for _ in range(3):
        supervisor.record_worker_failure()

    assert supervisor.stopping
    assert supervisor.fatal_error == (
        'Stopped: 3 workers exited without ever becoming ready '
        '(last exit code unknown). The worker error is logged above.'
    )


@_posix_supervisor
def test_crash_loop_spares_a_fleet_that_still_has_a_healthy_worker() -> None:
    """One flapping worker must not take down workers that are serving."""
    supervisor = _supervisor_state(Config(workers=4))
    from h2corn import _supervisor

    supervisor.workers[21] = _supervisor._Worker(
        _FakeWorkerProcess(21), -1, None, ready=True
    )

    for _ in range(24):
        supervisor.record_worker_failure()

    assert not supervisor.stopping
    assert supervisor.fatal_error is None


@pytest.mark.skipif(
    sys.platform == 'win32', reason='the signal wakeup pipe is a POSIX mechanism'
)
def test_failed_wakeup_fd_installation_closes_its_pipe() -> None:
    """
    `set_wakeup_fd` is documented to raise off the main thread. The pipe was
    made before that call, so it belongs to us either way and must not be
    left behind for a caller that never received it.
    """
    import threading

    from h2corn import _socket

    leaked: list[int] = []

    def probe() -> None:
        before = open_fd_count()
        for _ in range(5):
            with (
                pytest.raises(ValueError, match='main thread'),
                _socket.signal_wakeup_pipe(),
            ):
                pass
        leaked.append(open_fd_count() - before)

    thread = threading.Thread(target=probe)
    thread.start()
    thread.join()

    assert leaked == [0]


@_unix_sockets
def test_interrupted_listener_acquisition_rolls_back(
    monkeypatch: pytest.MonkeyPatch,
    unix_socket_dir: Path,
) -> None:
    """
    A KeyboardInterrupt between two binds is exactly when a half-built set of
    listeners — and any unix socket path already created — must be rolled
    back; catching only `Exception` left the path behind.
    """
    from h2corn import _socket

    first = unix_socket_dir / 'first.sock'
    second = unix_socket_dir / 'second.sock'
    real_build = _socket._build_unix_listener

    def build_then_interrupt(path, config, **kwargs):
        if os.fspath(path) == os.fspath(second):
            raise KeyboardInterrupt
        return real_build(path, config, **kwargs)

    monkeypatch.setattr(_socket, '_build_unix_listener', build_then_interrupt)

    with pytest.raises(KeyboardInterrupt):
        _socket._build_sockets(Config(bind=(f'unix:{first}', f'unix:{second}')))

    assert not first.exists(), 'the first socket path survived the interrupt'


@pytest.mark.parametrize(
    'kind',
    [
        'tcp',
        pytest.param('unix', marks=_unix_sockets),
        pytest.param('borrowed', marks=_posix_fd_bind),
    ],
)
def test_interrupted_listener_acquisition_releases_every_taken_listener(
    kind: str,
    unix_socket_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interruption on a later bind releases every lease already taken."""
    from h2corn import _socket

    original_listener: socket.socket | None = None
    later_borrowed_fd: int | None = None
    rebound_port: int | None = None
    socket_path = unix_socket_dir / 'interrupted.sock'
    if kind == 'tcp':
        config = Config(bind=('127.0.0.1:0', '127.0.0.2:0'))
        builder_name = '_build_tcp_listener'
    elif kind == 'unix':
        config = Config(
            bind=(f'unix:{socket_path}', f'unix:{unix_socket_dir / "later.sock"}')
        )
        builder_name = '_build_unix_listener'
    else:
        original_listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        original_listener.bind(('127.0.0.1', 0))
        original_listener.listen(1)
        later_borrowed_fd = os.dup(original_listener.fileno())
        config = Config(
            bind=(
                f'fd://{original_listener.fileno()}',
                f'fd://{later_borrowed_fd}',
            )
        )
        builder_name = '_adopt_listener'

    leases: list[Any] = []
    real_builder = getattr(_socket, builder_name)

    def build_once_then_interrupt(*args, **kwargs):
        nonlocal rebound_port
        if leases:
            raise KeyboardInterrupt
        lease = real_builder(*args, **kwargs)
        if kind == 'tcp':
            assert lease.socket is not None
            rebound_port = lease.socket.getsockname()[1]
        leases.append(lease)
        return lease

    monkeypatch.setattr(_socket, builder_name, build_once_then_interrupt)
    with pytest.raises(KeyboardInterrupt):
        _socket._build_sockets(config)

    assert len(leases) == 1
    assert leases[0].socket is None

    if kind == 'tcp':
        assert rebound_port is not None
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as rebound:
            rebound.bind(('127.0.0.1', rebound_port))
    elif kind == 'unix':
        assert not socket_path.exists()
    else:
        assert original_listener is not None
        try:
            _assert_listener_accepts(original_listener)
            os.fstat(original_listener.fileno())
        finally:
            original_listener.close()
            assert later_borrowed_fd is not None
            os.close(later_borrowed_fd)


@_unix_sockets
def test_multibind_interruption_rolls_back_acquired_listeners_in_reverse(
    unix_socket_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interrupted third bind releases the two acquired listeners in reverse."""
    from h2corn import _socket

    labels: dict[int, str] = {}
    released: list[str] = []
    builds = 0
    real_build = _socket._build_unix_listener
    real_release = _socket._CreatedListener.release

    def build(*args, **kwargs):
        nonlocal builds
        if builds == 2:
            raise KeyboardInterrupt
        lease = real_build(*args, **kwargs)
        builds += 1
        labels[id(lease)] = f'listener-{builds}'
        return lease

    def release(lease):
        released.append(labels[id(lease)])
        real_release(lease)

    first = unix_socket_dir / 'first.sock'
    second = unix_socket_dir / 'second.sock'
    third = unix_socket_dir / 'third.sock'
    monkeypatch.setattr(_socket, '_build_unix_listener', build)
    monkeypatch.setattr(_socket._CreatedListener, 'release', release)
    with pytest.raises(KeyboardInterrupt):
        _socket._build_sockets(
            Config(bind=(f'unix:{first}', f'unix:{second}', f'unix:{third}'))
        )

    assert released == ['listener-2', 'listener-1']
    assert not first.exists()
    assert not second.exists()
    assert not third.exists()


@pytest.mark.skipif(
    sys.platform in {'darwin', 'win32'},
    reason='Darwin cannot query SO_ACCEPTCONN; fd:// is POSIX-only',
)
def test_rollback_detaches_borrowed_descriptors_it_never_owned() -> None:
    """
    A descriptor that arrived through `fd://` belongs to whoever handed it
    over. Rolling back a partial build must detach it, not close it: closing
    destroys a caller's live listener over a failure elsewhere in the list,
    and frees the descriptor number for something else entirely.
    """
    from h2corn import _socket

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    not_listening = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with listener, not_listening:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)

        with pytest.raises(ValueError, match='is not listening'):
            _socket._build_sockets(
                Config(
                    bind=(
                        f'fd://{listener.fileno()}',
                        f'fd://{not_listening.fileno()}',
                    )
                )
            )

        # Both are still the caller's, and the good one still accepts.
        _assert_listener_accepts(listener)
        os.fstat(not_listening.fileno())
        _assert_listener_accepts(listener)


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX privilege drop')
def test_supervisor_prepares_tls_before_workers_with_mtls_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Supervisor privilege path loads certfile/keyfile/cafile once, prepares
    the acceptor, and hands the same prepared object to every worker.
    """
    import trustme
    from h2corn import _supervisor
    from h2corn._cli import ImportSettings

    ca = trustme.CA()
    server = ca.issue_cert('localhost')
    ca_cert = tmp_path / 'ca.crt'
    certfile = tmp_path / 'server.crt'
    keyfile = tmp_path / 'server.key'
    ca.cert_pem.write_to_path(str(ca_cert))
    server.cert_chain_pems[0].write_to_path(str(certfile))
    server.private_key_pem.write_to_path(str(keyfile))

    order: list[str] = []
    prepared_seen: list[object] = []

    from h2corn._lib import prepare_config as real_prepare

    def tracking_prepare(config, tls_material=None):
        order.append('prepare')
        # Files still readable at prepare time.
        assert certfile.is_file() and keyfile.is_file() and ca_cert.is_file()
        assert tls_material is not None
        assert tls_material.client_ca is not None
        result = real_prepare(config, tls_material)
        prepared_seen.append(result)
        return result

    def fake_bound_sockets(config, socket_owner=None):
        import socket as sockmod
        from contextlib import contextmanager

        from h2corn._socket import _CreatedListener

        @contextmanager
        def _cm():
            s = sockmod.socket()
            s.bind(('127.0.0.1', 0))
            s.listen()
            lease = _CreatedListener(socket=s, path=None)
            try:
                yield (lease,)
            finally:
                lease.release()

        return _cm()

    class FakeSupervisor:
        def __init__(self, **kwargs):
            order.append('supervisor')
            prepared_seen.append(kwargs['prepared_config'])
            self.fatal_error = None
            # Seal the files as if privileges dropped after prepare.
            certfile.chmod(0o000)
            keyfile.chmod(0o000)
            ca_cert.chmod(0o000)

        def run(self):
            order.append('run')

    monkeypatch.setattr(_supervisor, 'bound_sockets', fake_bound_sockets)
    monkeypatch.setattr(
        'h2corn._lib.prepare_config',
        tracking_prepare,
    )
    # prepare_config is imported inside serve_with_supervisor from ._lib
    from h2corn import _lib

    monkeypatch.setattr(_lib, 'prepare_config', tracking_prepare)
    monkeypatch.setattr(_supervisor, '_Supervisor', FakeSupervisor)

    config = Config(
        workers=2,
        bind=('127.0.0.1:0',),
        certfile=certfile,
        keyfile=keyfile,
        cafile=ca_cert,
        client_cert_mode='required',
    )
    try:
        _supervisor.serve_with_supervisor(
            ImportSettings(target='example:app'),
            config,
        )
    finally:
        certfile.chmod(0o644)
        keyfile.chmod(0o600)
        ca_cert.chmod(0o644)

    assert order == ['prepare', 'supervisor', 'run']
    assert len(prepared_seen) == 2
    assert prepared_seen[0] is prepared_seen[1]


@_unix_sockets
@_posix_fd_bind
def test_successful_build_then_exception_releases_created_keeps_borrowed(
    unix_socket_dir: Path,
) -> None:
    """Partial success then failure: created sockets/paths gone; borrowed live."""
    from h2corn import _socket

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        borrowed_fd = listener.fileno()
        uds = unix_socket_dir / 'created.sock'
        # Build succeeds fully first, then a later exception rolls nothing
        # back through _build_sockets — release is the caller's job via leases.
        leases = _socket._build_sockets(
            Config(bind=(f'fd://{borrowed_fd}', f'unix:{uds}'))
        )
        assert len(leases) == 2
        assert isinstance(leases[0], _socket._BorrowedListener)
        assert isinstance(leases[1], _socket._CreatedListener)
        assert uds.exists()
        for lease in reversed(leases):
            lease.release()
        # Borrowed: detached, still open and listening.
        os.fstat(borrowed_fd)
        _assert_listener_accepts(listener)
        # Created: socket closed and path unlinked.
        assert not uds.exists()


@_unix_sockets
@_posix_fd_bind
def test_tls_rejection_of_borrowed_unix_fd_detaches(
    tmp_path: Path,
    unix_socket_dir: Path,
) -> None:
    """TLS-on-Unix refusal must detach the caller's fd, never close it."""
    from h2corn import _socket

    uds_path = unix_socket_dir / 'tls-reject.sock'
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    with listener:
        listener.bind(str(uds_path))
        listener.listen(1)
        fd = listener.fileno()
        with pytest.raises(OSError, match='TLS is supported only on TCP'):
            _socket._build_sockets(
                Config(
                    bind=(f'fd://{fd}',),
                    certfile=tmp_path / 'cert.pem',
                    keyfile=tmp_path / 'key.pem',
                )
            )
        os.fstat(fd)
        os.fstat(listener.fileno())


@pytest.mark.skipif(
    sys.platform != 'linux' or not hasattr(socket, 'SOCK_SEQPACKET'),
    reason='Linux abstract SOCK_SEQPACKET listener contract',
)
def test_seqpacket_listener_is_rejected_and_remains_caller_owned() -> None:
    """Listening SOCK_SEQPACKET is not a stream socket and stays open."""
    from h2corn import _socket

    listener = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with listener:
        # Some platforms need a path; bind an abstract name on Linux.
        listener.bind(f'\0h2corn-seqpacket-{os.getpid()}')
        listener.listen(1)
        fd = listener.fileno()
        with pytest.raises(ValueError, match='is not a stream socket'):
            _socket._build_sockets(Config(bind=(f'fd://{fd}',)))
        os.fstat(fd)


@_posix_fd_bind
def test_raw_handle_borrows_socket_repeatably() -> None:
    from h2corn import _socket

    leases = _socket._build_sockets(Config(bind=('127.0.0.1:0',)))
    try:
        lease = leases[0]
        fd = lease.raw_handle()
        assert fd == lease.raw_handle()
        lease.release()
        with pytest.raises(OSError, check=lambda error: error.errno == errno.EBADF):
            os.fstat(fd)
    finally:
        for remaining in leases:
            remaining.release()


@_posix_fd_bind
def test_borrowed_release_detaches_never_closes() -> None:
    from h2corn import _socket

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    with listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        fd = listener.fileno()
        leases = _socket._build_sockets(Config(bind=(f'fd://{fd}',)))
        leases[0].release()
        os.fstat(fd)
        # A killing mutation would close() here and make fstat fail.


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX worker supervisor')
def test_child_discard_fds_lists_explicit_provenance_set() -> None:
    """Workers close only the tagged discard set — never a broad scan."""
    from h2corn import _supervisor
    from h2corn._lib import prepare_config
    from h2corn._server import ProcessIdentity
    from h2corn._socket import SignalWakeupPipe

    async def _unused_app(*_args: object):
        return None

    supervisor = _supervisor._Supervisor(
        app=_unused_app,  # type: ignore[arg-type]
        config=Config(workers=2),
        sockets=(),
        identity=ProcessIdentity(),
        prepared_config=prepare_config(Config()),
        pid_fd=42,
        parent_liveness_fd=43,
    )

    class _FakePopen:
        def __init__(self) -> None:
            self.finalizer = SimpleNamespace(_args=(100, 101))

    class _FakeWorker:
        def __init__(self) -> None:
            self.sentinel = 100
            self._popen = _FakePopen()

    supervisor.workers[100] = _supervisor._Worker(cast('Any', _FakeWorker()), 10, 11)
    supervisor.signal_wakeup = SignalWakeupPipe(read_fd=20, write_fd=21)

    discard = supervisor._child_discard_fds(control_read_fd=30, quiesce_write_fd=31)
    assert set(discard) == {100, 101, 10, 11, 30, 31, 20, 21, 42, 43}


@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX worker supervisor')
def test_supervisor_uses_poll_selector() -> None:
    """PollSelector has no epoll/kqueue object to leak across fork."""
    import selectors

    from h2corn import _supervisor
    from h2corn._lib import prepare_config
    from h2corn._server import ProcessIdentity

    async def _unused_app(*_args: object):
        return None

    supervisor = _supervisor._Supervisor(
        app=_unused_app,  # type: ignore[arg-type]
        config=Config(),
        sockets=(),
        identity=ProcessIdentity(),
        prepared_config=prepare_config(Config()),
    )
    assert isinstance(supervisor.selector, selectors.PollSelector)


def test_pidfile_yields_open_fd(tmp_path: Path) -> None:
    from h2corn import _server

    pid_path = tmp_path / 'h2corn.pid'
    with _server._pidfile(Config(pidfile=pid_path)) as pid_fd:
        assert pid_fd is not None
        assert os.fstat(pid_fd).st_size > 0
    with _server._pidfile(Config()) as pid_fd:
        assert pid_fd is None


def test_take_reload_parent_liveness_fd_pops_env(monkeypatch) -> None:
    from h2corn import _reload

    monkeypatch.setenv(_reload._RELOAD_LIVENESS_ENV, '17')
    assert _reload.take_reload_parent_liveness_fd() == 17
    assert _reload._RELOAD_LIVENESS_ENV not in os.environ
    assert _reload.take_reload_parent_liveness_fd() is None


@pytest.mark.skipif(sys.platform != 'linux', reason='uses /proc fd inspection')
def test_four_worker_children_drop_supervisor_provenance_fds(
    tmp_path: Path,
) -> None:
    """Workers retain only stdio, listeners, control-write, and quiesce-read."""
    import signal

    app = tmp_path / 'app.py'
    app.write_text(
        'async def app(scope, receive, send):\n'
        "    if scope['type'] == 'lifespan':\n"
        '        message = await receive()\n'
        "        if message['type'] == 'lifespan.startup':\n"
        "            await send({'type': 'lifespan.startup.complete'})\n"
        '            message = await receive()\n'
        "        if message['type'] == 'lifespan.shutdown':\n"
        "            await send({'type': 'lifespan.shutdown.complete'})\n"
        '        return\n'
        "    if scope['type'] == 'http':\n"
        "        await send({'type': 'http.response.start', 'status': 204, "
        "'headers': []})\n"
        "        await send({'type': 'http.response.body', 'body': b''})\n"
    )
    pidfile = tmp_path / 'server.pid'
    env = os.environ.copy()
    env['PYTHONPATH'] = (
        f'{tmp_path}:{env["PYTHONPATH"]}' if env.get('PYTHONPATH') else str(tmp_path)
    )
    # The supervisor publishes READY=1 only after every worker is serving.
    notify_name = f'h2corn-fd-provenance-{os.getpid()}'
    notify_socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    try:
        notify_socket.bind(f'\0{notify_name}')
        notify_socket.settimeout(HANG_BOUND)
        env['NOTIFY_SOCKET'] = f'@{notify_name}'
        process = subprocess.Popen(
            [
                sys.executable,
                '-m',
                'h2corn',
                'app:app',
                '--app-dir',
                str(tmp_path),
                '--host',
                '127.0.0.1',
                '--port',
                '0',
                '--workers',
                '4',
                '--pidfile',
                str(pidfile),
                '--no-access-log',
                '--timeout-worker-healthcheck',
                'none',
                '--timeout-graceful-shutdown',
                '0.5',
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except BaseException:
        notify_socket.close()
        raise
    try:
        assert notify_socket.recv(64) == b'READY=1'
        raw = Path(f'/proc/{process.pid}/task/{process.pid}/children').read_text()
        workers = [int(item) for item in raw.split()]
        assert len(workers) == 4, f'expected 4 workers, got {workers}'
        assert pidfile.exists()

        def fd_targets(pid: int) -> dict[int, str]:
            result: dict[int, str] = {}
            for entry in Path(f'/proc/{pid}/fd').iterdir():
                try:
                    result[int(entry.name)] = os.readlink(entry)
                except OSError:
                    pass
            return result

        parent_fds = fd_targets(process.pid)
        parent_pipes = {
            target for target in parent_fds.values() if target.startswith('pipe:')
        }
        parent_eventpoll = {
            target for target in parent_fds.values() if 'eventpoll' in target
        }
        # PollSelector must not leave an epoll object on the supervisor.
        # Workers create their own epoll for asyncio; that is expected.
        assert not parent_eventpoll

        shared_targets: dict[int, dict[int, str]] = {}
        for worker in workers:
            targets = fd_targets(worker)
            pidfile_fds = [
                fd for fd, target in targets.items() if target == str(pidfile)
            ]
            assert pidfile_fds == [], f'worker {worker} held pidfile: {pidfile_fds}'
            shared_targets[worker] = {
                fd: target for fd, target in targets.items() if target in parent_pipes
            }
        shared_counts = [len(targets) for targets in shared_targets.values()]
        # Multiprocessing keeps a few process-management pipes in every child.
        # What must not grow is *prior* worker sentinels and parent control
        # ends: later workers would share more parent pipe inodes than the
        # first if those were left open. Equality across the set is the kill.
        assert len(set(shared_counts)) == 1, (
            f'workers held unequal parent-pipe sets {dict(zip(workers, shared_counts, strict=True))}; '
            f'shared targets {shared_targets}; parent pipes {sorted(parent_pipes)}'
        )
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=HANG_BOUND)
        if process.stderr is not None:
            process.stderr.close()
        notify_socket.close()
