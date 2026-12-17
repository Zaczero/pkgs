import asyncio
import inspect
import subprocess
import sys
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from h2corn import Config, Server

from tests._support import (
    HANG_BOUND,
    assert_serve_reusable,
    gil_is_disabled,
    http1_request,
    read_http1_response,
    running_server,
    server_port,
)


async def _instrumented_serve() -> None:
    async def app(_scope, receive, send):
        assert (await receive())['type'] == 'lifespan.startup'
        await send({'type': 'lifespan.startup.complete'})
        assert (await receive())['type'] == 'lifespan.shutdown'
        await send({'type': 'lifespan.shutdown.complete'})

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='on', access_log=False))
    loop = asyncio.get_running_loop()
    schedule = loop.call_soon_threadsafe
    observed = []

    def trace_task(loop, coro, **kwargs):
        observed.append((coro.cr_code, server.addresses))
        if len(observed) == 1 and sys.version_info >= (3, 12):
            nested = asyncio.Task(server.serve(), loop=loop, eager_start=True)
            with pytest.raises(RuntimeError, match='active serve'):
                nested.result()
        return asyncio.Task(coro, loop=loop, **kwargs)

    def trace_shutdown(callback, *args, **kwargs):
        assert server.addresses
        server.shutdown()  # A repeated request must not publish recursively.
        return schedule(callback, *args, **kwargs)

    serving = asyncio.create_task(server.serve())
    loop.set_task_factory(trace_task)
    try:
        await server.wait_started()
        assert (app.__code__, server.addresses) in observed
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(loop, 'call_soon_threadsafe', trace_shutdown)
            server.shutdown()
        await serving
        await server.wait_closed()
    finally:
        loop.set_task_factory(None)
    await assert_serve_reusable(server)


def test_scheduling_hooks_can_inspect_the_serving_generation(tmp_path: Path) -> None:
    # A non-reentrant lock blocks the entire loop, including asyncio timeouts.
    subprocess.run(
        [
            sys.executable,
            '-c',
            """
import asyncio
import sys

# Import the checkout's test helper even with PYTHONSAFEPATH enabled.
sys.path.insert(0, sys.argv[1])
from tests.test_task_factory import _instrumented_serve

asyncio.run(_instrumented_serve())
""",
            str(Path(__file__).resolve().parents[1]),
        ],
        cwd=tmp_path,
        check=True,
        timeout=HANG_BOUND,
    )


def test_owned_loop_finishes_async_generators_after_task_admission_closes() -> None:
    from h2corn._server import event_loop_runner

    closed = False

    async def resource() -> AsyncGenerator[None]:
        nonlocal closed
        try:
            yield
        finally:
            closed = True

    def refuse(_loop, coro, **_kwargs):
        coro.close()
        raise ValueError('application no longer accepting tasks')

    generator = resource()

    async def start() -> None:
        await anext(generator)
        asyncio.get_running_loop().set_task_factory(refuse)

    with event_loop_runner('asyncio') as runner:
        runner.run(start())
    assert closed


@pytest.mark.asyncio
async def test_task_factory_can_reject_lifespan_without_stranding_waiters() -> None:
    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})

    rejected = []
    error = ValueError('lifespan task refused')

    def refuse(_loop, coro, **_kwargs):
        rejected.append(coro)
        raise error

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='auto', access_log=False))
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    waiting = asyncio.create_task(server.wait_started())
    await asyncio.sleep(0)
    loop.set_task_factory(refuse)
    try:
        with pytest.raises(ValueError, match='lifespan task refused') as failure:
            await server.serve()
    finally:
        loop.set_task_factory(previous)
    assert failure.value is error
    with pytest.raises(ValueError, match='lifespan task refused') as startup:
        await asyncio.wait_for(waiting, 2)
    assert startup.value is error
    await asyncio.wait_for(server.wait_closed(), 2)
    assert server.addresses == ()
    (coro,) = rejected
    assert coro.cr_code is app.__code__
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    await assert_serve_reusable(server)


@pytest.mark.asyncio
async def test_ready_and_release_do_not_need_new_application_tasks() -> None:
    closed = []

    def refuse(_loop, coro, **_kwargs):
        coro.close()
        raise ValueError('no more application tasks')

    async def app(_scope, receive, send):
        loop = asyncio.get_running_loop()
        previous = loop.get_task_factory()
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        loop.set_task_factory(refuse)
        try:
            assert (await receive())['type'] == 'lifespan.shutdown'
            closed.append(loop)
            await send({'type': 'lifespan.shutdown.complete'})
        finally:
            loop.set_task_factory(previous)

    server = Server(
        app, Config(bind='127.0.0.1:0', lifespan='on', loop_threads=2, access_log=False)
    )
    serving = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(HANG_BOUND):
            await server.wait_started()
            server.shutdown()
            await serving
    finally:
        server.shutdown()
        await asyncio.wait_for(server.wait_closed(), HANG_BOUND)
    assert len(set(closed)) == (2 if gil_is_disabled() else 1)


@pytest.mark.asyncio
async def test_request_task_uses_factory_installed_after_server_start() -> None:
    factory_kwargs: list[dict[str, object]] = []

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    def task_factory(loop, coroutine, **kwargs):
        code = getattr(coroutine, 'cr_code', None)
        if code is not None and code.co_name == 'app':
            factory_kwargs.append(kwargs.copy())
        return asyncio.Task(coroutine, loop=loop, **kwargs)

    config = Config(bind=('127.0.0.1:0',), access_log=False, lifespan='off')
    async with running_server(app, config) as server:
        loop = asyncio.get_running_loop()
        previous_factory = loop.get_task_factory()
        loop.set_task_factory(task_factory)
        try:
            port = server_port(server)
            status, _headers, body, _trailers = await http1_request(
                port=port,
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n'.encode(),
            )
        finally:
            loop.set_task_factory(previous_factory)

    assert status == 200
    assert body == b'ok'
    assert len(factory_kwargs) == 1
    if type(loop).create_task is asyncio.BaseEventLoop.create_task:
        if sys.version_info >= (3, 14):
            assert factory_kwargs[0]['eager_start'] is True
        else:
            assert 'eager_start' not in factory_kwargs[0]


@pytest.mark.asyncio
async def test_request_factory_refusal_closes_the_unstarted_coroutine(
    capfd: pytest.CaptureFixture[str],
) -> None:
    rejected = []

    async def app(_scope, _receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    def factory(loop, coro, **kwargs):
        if not rejected and getattr(coro, 'cr_code', None) is app.__code__:
            rejected.append(coro)
            raise ValueError('request refused')
        return asyncio.Task(coro, loop=loop, **kwargs)

    config = Config(
        bind='127.0.0.1:0', lifespan='off', limit_concurrency=1, access_log=False
    )
    async with running_server(app, config) as server:
        loop = asyncio.get_running_loop()
        previous = loop.get_task_factory()
        port = server_port(server)
        request = b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
        loop.set_task_factory(factory)
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            try:
                writer.write(request)
                await writer.drain()
                assert (await read_http1_response(reader))[0] == 500
                # The 500 can reach the client before the failed request releases
                # its admission slot. HTTP/1 closes after settling this failure.
                assert await asyncio.wait_for(reader.read(1), HANG_BOUND) == b''
            finally:
                writer.close()
                await writer.wait_closed()
            (coro,) = rejected
            assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
            assert (await http1_request(port=port, request=request))[0] == 200
        finally:
            loop.set_task_factory(previous)
    assert 'ValueError: request refused' in capfd.readouterr().err


def test_request_task_uses_loop_subclass_create_task() -> None:
    request_tasks: list[str] = []

    class RecordingLoop(asyncio.SelectorEventLoop):
        def create_task(self, coro, **kwargs):
            code = getattr(coro, 'cr_code', None)
            if code is not None and code.co_name == 'app':
                request_tasks.append(code.co_name)
            return super().create_task(coro, **kwargs)

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})

    async def exchange() -> tuple[int, bytes]:
        config = Config(bind=('127.0.0.1:0',), access_log=False, lifespan='off')
        async with running_server(app, config) as server:
            port = server_port(server)
            status, _headers, body, _trailers = await http1_request(
                port=port,
                request=f'GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n'.encode(),
            )
            return status, body

    loop = RecordingLoop()
    try:
        status, body = loop.run_until_complete(exchange())
    finally:
        loop.close()

    assert status == 200
    assert body == b'ok'
    assert request_tasks == ['app']
