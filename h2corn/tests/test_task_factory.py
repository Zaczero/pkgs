import asyncio
import gc
import inspect
import socket
import subprocess
import sys
import weakref
from collections.abc import AsyncGenerator
from functools import wraps
from pathlib import Path
from types import FunctionType, MethodType

import pytest
from h2corn import Config, Server

from tests._support import (
    HANG_BOUND,
    ForwardingTask,
    assert_serve_reusable,
    forward_tasks,
    gil_is_disabled,
    h2_request,
    http1_request,
    read_http1_response,
    running_server,
    server_port,
)


@pytest.mark.asyncio
@pytest.mark.skipif(sys.version_info < (3, 12), reason='requires eager task creation')
async def test_disconnect_precedes_cancellation_during_task_publication() -> None:
    finished = asyncio.Event()
    observed = []

    async def app(scope, receive, send):
        assert (await receive())['type'] == 'http.request'
        try:
            observed.append(await receive())
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            observed.append('cancelled')
            raise
        finally:
            finished.set()

    def task_factory(loop, coroutine, **kwargs):
        if getattr(coroutine, 'cr_code', None) is not app.__code__:
            return asyncio.Task(coroutine, loop=loop, **kwargs)
        kwargs['eager_start'] = True
        task = asyncio.Task(coroutine, loop=loop, **kwargs)
        # Hold publication until the native request owner has finished. The
        # loop cannot deliver the pending receive until this factory returns.
        peer.shutdown(socket.SHUT_WR)
        assert peer.recv(1) == b''
        return task

    config = Config(bind=('127.0.0.1:0',), access_log=False, lifespan='off')
    async with running_server(app, config) as server:
        loop = asyncio.get_running_loop()
        previous = loop.get_task_factory()
        with socket.create_connection(
            ('127.0.0.1', server_port(server)), HANG_BOUND
        ) as peer:
            loop.set_task_factory(task_factory)
            try:
                peer.sendall(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
                await asyncio.wait_for(finished.wait(), HANG_BOUND)
            finally:
                loop.set_task_factory(previous)
    assert observed == [{'type': 'http.disconnect'}, 'cancelled']


@pytest.mark.asyncio
async def test_disconnect_releases_a_forwarding_task_handle() -> None:
    started = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    delivered = asyncio.Event()
    handles = []
    registrations = []

    class Traced(ForwardingTask):
        def add_done_callback(self, callback, **kwargs):
            registrations.append(id(self))

            def forward(task):
                callback(task)  # Not the object the factory returned.
                delivered.set()

            self.task.add_done_callback(forward, **kwargs)

    def wrap(task):
        handle = Traced(task)
        handles.append(weakref.ref(handle))
        return handle

    async def app(scope, receive, send):
        if scope['path'] == '/next':
            await send({'type': 'http.response.start', 'status': 200})
            await send({'type': 'http.response.body', 'body': b'ok'})
            return
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleaning.set()
            await release.wait()

    config = Config(bind='127.0.0.1:0', lifespan='off', limit_concurrency=1)
    async with running_server(app, config) as server, asyncio.timeout(HANG_BOUND):
        port = server_port(server)
        request = asyncio.create_task(h2_request(port=port))
        try:
            with forward_tasks(app, wrap):
                await started.wait()
            request.cancel()
            await cleaning.wait()
            assert (await h2_request(port=port, path='/next'))[0] == 503
            gc.collect()
            assert handles[0]() is not None
            release.set()
            await delivered.wait()
            assert await h2_request(port=port, path='/next') == (200, b'ok')
            gc.collect()
            assert handles[0]() is None
            assert len(registrations) == 1
        finally:
            release.set()
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)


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
@pytest.mark.parametrize('opaque_getter', [False, True])
async def test_request_task_uses_factory_installed_after_server_start(
    monkeypatch: pytest.MonkeyPatch, opaque_getter: bool
) -> None:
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
            if opaque_getter:
                # The getter isn't the scheduler. Only create_task knows which
                # factory (if any) owns this request.
                monkeypatch.setattr(loop, 'get_task_factory', lambda: None)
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'failure',
    [
        None,
        'done',
        'before-registration',
        'after-registration',
        pytest.param(
            'eager-done',
            marks=pytest.mark.skipif(
                sys.version_info < (3, 12), reason='needs eager start'
            ),
        ),
    ],
)
async def test_request_observer_failure_keeps_ownership_of_scheduled_task(
    failure: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    eager = failure != 'done' and sys.version_info >= (3, 12)
    immediate = failure == 'eager-done'
    entered = asyncio.Event()
    release = asyncio.Event()
    if immediate:
        release.set()
    error = ValueError('request tracer failed')
    tasks = []
    events = []
    reports = []
    observed = []
    monkeypatch.setattr(sys, 'unraisablehook', reports.append)

    async def app(scope, receive, send):
        events.append(scope['path'])
        if scope['path'] == '/first':
            # The write already happened, even if a tracer fails before
            # the task can send its receipt. Don't retry or fake a 500.
            entered.set()
            await release.wait()
            await send({'type': 'http.response.start', 'status': 201})
            await send({'type': 'http.response.body', 'body': b'created'})
        else:
            await send({'type': 'http.response.start', 'status': 200})
            await send({'type': 'http.response.body', 'body': b'ok'})

    class TracedTask(asyncio.Task):
        failed = False

        def trace(self, stage):
            observed.append(stage)
            if not self.failed and failure == stage:
                self.failed = True
                raise error

        def done(self):
            self.trace('eager-done' if immediate else 'done')
            return super().done()

        def add_done_callback(self, callback, **kwargs):
            self.trace('before-registration')

            def notify(task):
                observed.append('notified')
                callback(task)

            super().add_done_callback(notify, **kwargs)
            self.trace('after-registration')

        def result(self):
            observed.append('result')
            return super().result()

    def factory(loop, coro, **kwargs):
        if not tasks and getattr(coro, 'cr_code', None) is app.__code__:
            if sys.version_info >= (3, 12):
                kwargs['eager_start'] = eager
            task = TracedTask(coro, loop=loop, **kwargs)
            tasks.append(task)
            return task
        return asyncio.Task(coro, loop=loop, **kwargs)

    config = Config(bind='127.0.0.1:0', lifespan='off', limit_concurrency=1)
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    try:
        async with running_server(app, config) as server, asyncio.timeout(HANG_BOUND):
            port = server_port(server)
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            request = (
                b'POST /first HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n'
            )
            other = (
                b'GET /other HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
            )
            loop.set_task_factory(factory)
            try:
                writer.write(request)
                await writer.drain()
                await entered.wait()
                if not immediate:
                    assert (await http1_request(port=port, request=other))[0] == 503
                    release.set()
                status, _, receipt, _ = await read_http1_response(reader)
                assert (status, receipt) == (201, b'created')
                # The next request on this connection follows settlement;
                # another connection can race it even after reading the reply.
                # A retained tracer traceback cannot keep the slot occupied.
                writer.write(other)
                await writer.drain()
                assert (await read_http1_response(reader))[0] == 200
            finally:
                loop.set_task_factory(previous)
                release.set()
                error.__traceback__ = None
                writer.close()
                await writer.wait_closed()
        (task,) = tasks
        assert asyncio.Task.done(task) and not task.cancelling()
        assert events == ['/first', '/other']
        assert observed.count('result') == 1
        assert observed.count('before-registration') == (not immediate)
        assert observed.count('notified') == (
            not immediate and failure != 'before-registration'
        )
        assert [r.exc_value for r in reports] == ([error] if failure else [])
    finally:
        release.set()
        for task in tasks:
            if not task.done():
                task.cancel()
                await asyncio.wait((task,), timeout=HANG_BOUND)
            if task.done() and not task.cancelled():
                task.exception()


@pytest.mark.asyncio
@pytest.mark.parametrize('before_serve', [False, True])
async def test_request_task_uses_instrumented_create_task(
    monkeypatch: pytest.MonkeyPatch,
    before_serve: bool,
) -> None:
    loop = asyncio.get_running_loop()
    base = (
        asyncio.BaseEventLoop
        if type(loop).create_task is asyncio.BaseEventLoop.create_task
        else type(loop)
    )
    create_task = loop.create_task
    observed = []

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})

    @wraps(create_task)
    def trace(self, coro, **kwargs):
        if getattr(coro, 'cr_code', None) is app.__code__:
            observed.append(kwargs)
        return create_task(coro, **kwargs)

    config = Config(bind='127.0.0.1:0', access_log=False, lifespan='off')
    if before_serve:
        monkeypatch.setattr(base, 'create_task', trace)
    async with running_server(app, config) as server:
        if not before_serve:
            monkeypatch.setattr(loop, 'create_task', MethodType(trace, loop))
        assert await h2_request(port=server_port(server)) == (200, b'ok')
    assert observed == [{'name': 'h2corn.request'}]


@pytest.mark.parametrize('before_serve', [False, True])
def test_asyncio_uses_current_request_task_implementation(before_serve: bool) -> None:
    observed = []

    class RequestTask(asyncio.Task):
        def __init__(self, coro, *, loop=None, name=None, context=None):
            super().__init__(coro, loop=loop, name=name, context=context)

    async def app(scope, receive, send):
        task = asyncio.current_task()
        assert task is not None
        observed.append((type(task), task.get_name()))
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})

    async def exchange():
        config = Config(bind='127.0.0.1:0', access_log=False, lifespan='off')
        with pytest.MonkeyPatch.context() as patch:
            if before_serve:
                patch.setattr(asyncio.tasks, 'Task', RequestTask)
            async with running_server(app, config) as server:
                if not before_serve:
                    patch.setattr(asyncio.tasks, 'Task', RequestTask)
                assert await h2_request(port=server_port(server)) == (200, b'ok')

    asyncio.run(exchange())
    assert observed == [(RequestTask, 'h2corn.request')]


def test_asyncio_create_task_instrumented_in_place_after_startup() -> None:
    observed = []

    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})

    def trace(self, coro, **kwargs):
        return self.trace_task(coro, **kwargs)

    async def exchange():
        loop = asyncio.get_running_loop()
        original = loop.create_task

        def trace_task(coro, **kwargs):
            if getattr(coro, 'cr_code', None) is app.__code__:
                observed.append(kwargs['name'])
            return original(coro, **kwargs)

        # Instrument a private copy, retaining the function and its globals.
        function = original.__func__
        method = FunctionType(function.__code__, function.__globals__)
        method.__kwdefaults__ = function.__kwdefaults__
        config = Config(bind='127.0.0.1:0', access_log=False, lifespan='off')
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(loop, 'trace_task', trace_task, raising=False)
            patch.setattr(asyncio.BaseEventLoop, 'create_task', method)
            async with running_server(app, config) as server:
                method.__code__ = trace.__code__
                assert await h2_request(port=server_port(server)) == (200, b'ok')

    asyncio.run(exchange())
    assert observed == ['h2corn.request']


def test_request_task_uses_loop_subclass_create_task() -> None:
    request_tasks: list[str] = []

    class RecordingLoop(asyncio.SelectorEventLoop):
        def create_task(self, coro, *, name=None, context=None):
            code = getattr(coro, 'cr_code', None)
            if code is not None and code.co_name == 'app':
                request_tasks.append(code.co_name)
            return super().create_task(coro, name=name, context=context)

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
