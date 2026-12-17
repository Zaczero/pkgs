from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import weakref
from typing import TYPE_CHECKING, cast

import pytest
from h2corn import Config, Server

from tests._support import (
    HANG_BOUND,
    gil_is_disabled,
    http1_request,
    server_port,
    stop_serving,
    wait_for_server,
)

if TYPE_CHECKING:
    from collections.abc import Generator

    from h2corn.types import ApplicationFactory, Receive, Scope, Send

pytestmark = pytest.mark.asyncio


async def _request(server: Server) -> bytes:
    reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
    try:
        writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n')
        await writer.drain()
        return await reader.read()
    finally:
        writer.close()
        await writer.wait_closed()


@pytest.mark.parametrize('lifespan', ['on', 'off'])
async def test_factory_pairs_each_app_with_its_request_loop_and_state(lifespan) -> None:
    lock = threading.Lock()
    constructed = []
    requested = []
    closed = []
    app_refs = []
    released_loops = []
    effective_loops = 3 if gil_is_disabled() else 1

    def released(owner_loop):
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        with lock:
            released_loops.append((owner_loop, running_loop))

    def create_app():
        owner_loop = asyncio.get_running_loop()
        token = object()
        with lock:
            constructed.append((owner_loop, token))

        async def app(scope, receive, send):
            assert asyncio.get_running_loop() is owner_loop
            if scope['type'] == 'lifespan':
                assert (await receive())['type'] == 'lifespan.startup'
                scope['state']['owner'] = token
                await send({'type': 'lifespan.startup.complete'})
                assert (await receive())['type'] == 'lifespan.shutdown'
                with lock:
                    closed.append(token)
                await send({'type': 'lifespan.shutdown.complete'})
            else:
                if lifespan == 'on':
                    assert scope['state']['owner'] is token
                else:
                    assert 'state' not in scope
                with lock:
                    requested.append(token)
                await send({
                    'type': 'http.response.start',
                    'status': 204,
                    'headers': [],
                })
                await send({'type': 'http.response.body'})

        with lock:
            app_refs.append(weakref.ref(app))
        weakref.finalize(app, released, owner_loop)
        return app

    server = Server(
        factory=create_app,
        config=Config(
            bind='127.0.0.1:0', loop_threads=3, lifespan=lifespan, access_log=False
        ),
    )
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        for _ in range(2 * effective_loops):
            assert (await _request(server)).startswith(b'HTTP/1.1 204')
    finally:
        await stop_serving(server, serving)

    assert server.factory is create_app
    assert server.app is None
    assert len(constructed) == effective_loops
    assert len({loop for loop, _ in constructed}) == effective_loops
    assert set(requested) == {token for _, token in constructed}
    assert set(closed) == (set(requested) if lifespan == 'on' else set())
    assert all(reference() is None for reference in app_refs)
    assert len(released_loops) == effective_loops
    assert all(owner is running for owner, running in released_loops)


async def test_factory_is_reconstructed_for_each_serve_generation() -> None:
    instances = []

    def create_app():
        instances.append(object())

        async def app(_scope, _receive, send):
            await send({'type': 'http.response.start', 'status': 204, 'headers': []})
            await send({'type': 'http.response.body'})

        return app

    server = Server(
        factory=create_app,
        config=Config(bind='127.0.0.1:0', lifespan='off', access_log=False),
    )
    for _ in range(2):
        serving = asyncio.create_task(server.serve())
        try:
            await wait_for_server(server, serving)
            assert (await _request(server)).startswith(b'HTTP/1.1 204')
        finally:
            await stop_serving(server, serving)
    assert len(instances) == 2
    assert instances[0] is not instances[1]


@pytest.mark.parametrize('result', ['non-callable', 'awaitable', 'exception'])
async def test_factory_failures_are_fatal_under_auto_lifespan(result) -> None:
    failure = ValueError('constructor failed')

    async def async_factory():
        return None

    def create_app():
        asyncio.get_running_loop()
        if result == 'exception':
            raise failure
        return async_factory() if result == 'awaitable' else 7

    server = Server(
        factory=cast('ApplicationFactory', create_app),
        config=Config(bind='127.0.0.1:0', lifespan='auto'),
    )
    error = ValueError if result == 'exception' else TypeError
    match = 'constructor failed' if result == 'exception' else 'application factory'
    with pytest.raises(error, match=match) as caught:
        await server.serve()
    if result == 'exception':
        assert caught.value is failure
        assert any(frame.name == 'create_app' for frame in caught.traceback)
    assert server.addresses == ()
    assert not server.is_draining


@pytest.mark.parametrize('factory', [False, True])
async def test_awaitable_application_is_called_not_awaited(factory: bool) -> None:
    class App:
        def __await__(self) -> Generator[None, None, None]:
            raise AssertionError('the application itself must not be awaited')

        async def __call__(self, _scope: Scope, _receive: Receive, send: Send) -> None:
            await send({'type': 'http.response.start', 'status': 204, 'headers': []})
            await send({'type': 'http.response.body'})

    config = Config(bind='127.0.0.1:0', lifespan='off', access_log=False)
    server = Server(factory=App, config=config) if factory else Server(App(), config)
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        assert (await _request(server)).startswith(b'HTTP/1.1 204')
    finally:
        await stop_serving(server, serving)


async def test_factory_shutdown_preserves_tasks_on_borrowed_primary_loop() -> None:
    waiting = asyncio.Event()
    caller_task = asyncio.create_task(waiting.wait())

    def create_app():
        async def app(_scope, _receive, send):
            await send({'type': 'http.response.start', 'status': 204, 'headers': []})
            await send({'type': 'http.response.body'})

        return app

    server = Server(
        factory=create_app, config=Config(bind='127.0.0.1:0', lifespan='off')
    )
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        await stop_serving(server, serving)
        assert not caller_task.done()
    finally:
        waiting.set()
        await caller_task
        await stop_serving(server, serving)


async def test_startup_failure_is_published_before_primary_cleanup_settles() -> None:
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()

    def create_app():
        async def app(_scope, receive, send):
            assert (await receive())['type'] == 'lifespan.startup'
            await send({
                'type': 'lifespan.startup.failed',
                'message': 'acquisition failed',
            })
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cleanup_started.set()
                await release_cleanup.wait()
                raise

        return app

    server = Server(
        factory=create_app,
        config=Config(
            bind='127.0.0.1:0',
            lifespan='on',
            timeout_lifespan_startup=None,
            access_log=False,
        ),
    )
    ready = asyncio.create_task(server.wait_started())
    serving = asyncio.create_task(server.serve())
    try:
        await asyncio.wait_for(cleanup_started.wait(), HANG_BOUND)
        returned_before_cleanup = serving.done()
        readiness_before_cleanup = ready.done()
    finally:
        release_cleanup.set()
        with pytest.raises(RuntimeError, match='acquisition failed'):
            await serving
        with pytest.raises(RuntimeError, match='acquisition failed'):
            await ready
        await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
    assert returned_before_cleanup
    assert readiness_before_cleanup


@pytest.mark.skipif(
    not gil_is_disabled(), reason='requires actual GIL-disabled loop shards'
)
async def test_failed_factory_startup_retains_peer_cleanup_without_readiness() -> None:
    main_loop = asyncio.get_running_loop()
    lock = threading.Lock()
    secondary_started = threading.Event()
    cleanup_started = threading.Event()
    release_cleanup = threading.Event()
    primary_closed = threading.Event()
    loops = []
    ports = []
    count = 0

    def create_app():
        nonlocal count
        loop = asyncio.get_running_loop()
        with lock:
            ordinal = count
            count += 1
            loops.append(loop)
            if ordinal == 0:
                ports.append(server_port(server))

        async def app(scope, receive, send):
            assert scope['type'] == 'lifespan'
            assert (await receive())['type'] == 'lifespan.startup'
            if ordinal == 1:
                secondary_started.set()
                try:
                    await asyncio.Future()
                finally:
                    cleanup_started.set()
                    await asyncio.to_thread(release_cleanup.wait, HANG_BOUND)
                return
            if ordinal == 2:
                assert await asyncio.to_thread(secondary_started.wait, HANG_BOUND)
                await send({
                    'type': 'lifespan.startup.failed',
                    'message': 'peer failed',
                })
                return
            if ordinal == 0:
                assert loop is main_loop
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            primary_closed.set()
            await send({'type': 'lifespan.shutdown.complete'})

        return app

    server = Server(
        factory=create_app,
        config=Config(
            bind='127.0.0.1:0',
            loop_threads=3,
            lifespan='on',
            timeout_lifespan_startup=None,
            timeout_lifespan_shutdown=None,
            access_log=False,
        ),
    )
    serving = asyncio.create_task(server.serve())
    ready = asyncio.create_task(server.wait_started())
    next_ready = None
    try:
        with pytest.raises(RuntimeError, match='peer failed'):
            await asyncio.wait_for(asyncio.shield(serving), HANG_BOUND)
        with pytest.raises(RuntimeError, match='peer failed'):
            await ready
        assert await asyncio.to_thread(cleanup_started.wait, HANG_BOUND)
        assert server.is_draining
        assert server.addresses == ()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', ports[0]))
        assert not primary_closed.is_set()
        assert not any(loop.is_closed() for loop in loops)
        with pytest.raises(RuntimeError, match='still releasing'):
            await server.serve()
        next_ready = asyncio.create_task(server.wait_started())
        await asyncio.sleep(0)
    finally:
        release_cleanup.set()
        await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
        if not ready.done():
            ready.cancel()
    assert primary_closed.is_set()
    assert all(loop.is_closed() for loop in loops if loop is not main_loop)
    assert not server.is_draining
    assert next_ready is not None
    assert not next_ready.done()
    serving_again = asyncio.create_task(server.serve())
    try:
        await asyncio.wait_for(asyncio.shield(next_ready), HANG_BOUND)
    finally:
        await stop_serving(server, serving_again)


@pytest.mark.skipif(
    not gil_is_disabled(), reason='requires actual GIL-disabled loop shards'
)
async def test_private_loop_settles_async_generators_and_default_executor() -> None:
    main_loop = asyncio.get_running_loop()
    generator_closed = threading.Event()
    executor_finished = threading.Event()
    release_executor = threading.Event()
    generators = []
    private_loops = []

    async def resource():
        try:
            yield None
        finally:
            generator_closed.set()

    def worker():
        release_executor.wait(HANG_BOUND)
        executor_finished.set()

    def create_app():
        owner_loop = asyncio.get_running_loop()

        async def app(_scope, receive, send):
            assert (await receive())['type'] == 'lifespan.startup'
            if owner_loop is not main_loop:
                private_loops.append(owner_loop)
                generator = resource()
                await anext(generator)
                generators.append(generator)
                owner_loop.run_in_executor(None, worker)
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.complete'})

        return app

    server = Server(
        factory=create_app,
        config=Config(
            bind='127.0.0.1:0', loop_threads=2, lifespan='on', access_log=False
        ),
    )
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        server.shutdown()
        assert await asyncio.to_thread(generator_closed.wait, HANG_BOUND)
        assert not executor_finished.is_set()
        assert not serving.done()
    finally:
        release_executor.set()
        await stop_serving(server, serving)
    assert executor_finished.is_set()
    assert len(private_loops) == 1
    assert private_loops[0].is_closed()


@pytest.mark.skipif(
    sys.platform == 'win32' or not gil_is_disabled(),
    reason='requires a Unix worker and private secondary loops',
)
@pytest.mark.parametrize('pending_startup', [False, True], ids=['serving', 'starting'])
async def test_secondary_crash_stops_worker_while_primary_is_blocked(
    pending_startup: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from h2corn import _lifespan
    from h2corn._lib import prepare_config
    from h2corn._socket import nonblocking_pipe

    primary = asyncio.get_running_loop()
    lock = threading.Lock()
    owner = None
    crash = asyncio.Event()
    started = asyncio.Event()
    pending = asyncio.Event()
    stopped = threading.Event()
    observers = []
    failure = LookupError('pool closed')

    if pending_startup:
        # startup.complete alone doesn't mean the crash watcher is installed.
        start = _lifespan.start_prepared_application

        async def observe_start(*args, **kwargs):
            runner = await start(*args, **kwargs)
            primary.call_soon_threadsafe(started.set)
            return runner

        monkeypatch.setattr(_lifespan, 'start_prepared_application', observe_start)

    async def app(scope, receive, send):
        nonlocal owner
        if scope['type'] == 'http':
            await send({'type': 'http.response.start', 'status': 204, 'headers': []})
            await send({'type': 'http.response.body'})
            return
        loop = asyncio.get_running_loop()
        await receive()
        if loop is primary:
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        with lock:
            if owner is None:
                owner = loop
        if loop is not owner:
            primary.call_soon_threadsafe(pending.set)
            try:
                await asyncio.Future()
            finally:
                stopped.set()
            return

        async def observe_drain():
            await scope['extensions']['h2corn.drain']['wait']()
            stopped.set()

        if not pending_startup:
            observers.append(asyncio.create_task(observe_drain()))
        await send({'type': 'lifespan.startup.complete'})
        await crash.wait()
        raise failure

    config = Config(
        loop_threads=3 if pending_startup else 2,
        lifespan='on',
        timeout_lifespan_startup=None,
        access_log=False,
    )
    server = Server(app, config)
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(3)
        address = listener.getsockname()
        reader, writer = nonblocking_pipe()
        serving = asyncio.create_task(
            server._serve_worker_fds(
                [os.dup(listener.fileno())],
                quiesce_fd=reader,
                prepared_config=prepare_config(config),
            )
        )
        try:
            async with asyncio.timeout(HANG_BOUND):
                if pending_startup:
                    await started.wait()
                    await pending.wait()
                else:
                    await server.wait_started()
                    status, *_ = await http1_request(
                        port=address[1],
                        request=b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n',
                    )
                    assert status == 204
                assert owner is not None
                assert not stopped.is_set()
                owner.call_soon_threadsafe(crash.set)
                # Leave the supervisor pipe open and silent. Don't yield to the
                # primary loop until native has cancelled startup or drained.
                assert stopped.wait(3)
                if not pending_startup:
                    # The next connection must be left for another worker.
                    with (
                        socket.create_connection(address, timeout=3) as client,
                        listener.accept()[0] as queued,
                    ):
                        assert queued.getpeername() == client.getsockname()
                with pytest.raises(RuntimeError, match='lifespan crashed') as error:
                    await asyncio.shield(serving)
                assert (
                    isinstance(error.value, _lifespan.LifespanStartupError)
                    is pending_startup
                )
                assert error.value.__cause__ is failure
        finally:
            os.close(writer)
            server.shutdown()
            await asyncio.wait_for(
                asyncio.gather(serving, return_exceptions=True), HANG_BOUND
            )
            await asyncio.wait_for(server.wait_closed(), HANG_BOUND)


@pytest.mark.skipif(not gil_is_disabled(), reason='requires a private secondary loop')
@pytest.mark.parametrize('ack', [False, True])
async def test_secondary_shutdown_timeout_retains_private_loop(ack: bool) -> None:
    primary = asyncio.get_running_loop()
    cancelled = threading.Event()
    release = threading.Event()
    private_loops = []

    async def app(_scope, receive, send):
        loop = asyncio.get_running_loop()
        assert (await receive())['type'] == 'lifespan.startup'
        await send({'type': 'lifespan.startup.complete'})
        assert (await receive())['type'] == 'lifespan.shutdown'
        if loop is primary or ack:
            await send({'type': 'lifespan.shutdown.complete'})
        if loop is not primary:
            private_loops.append(loop)
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                cancelled.set()
                await asyncio.to_thread(release.wait, HANG_BOUND)

    server = Server(
        app,
        Config(
            bind='127.0.0.1:0',
            loop_threads=2,
            lifespan='on',
            timeout_lifespan_shutdown=0.1,
            timeout_graceful_shutdown=1,
        ),
    )
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        server.shutdown()
        with pytest.raises(RuntimeError, match='lifespan shutdown timed out'):
            await asyncio.wait_for(asyncio.shield(serving), HANG_BOUND)
        assert await asyncio.to_thread(cancelled.wait, HANG_BOUND)
        assert server.is_draining
        assert not private_loops[0].is_closed()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(server.wait_closed(), 0.01)
    finally:
        release.set()
        server.shutdown()
        await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
    assert private_loops[0].is_closed()
