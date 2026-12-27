import asyncio
from typing import Any

import pytest
from h2corn import Config, Server
from h2corn._config import LifespanMode
from h2corn._lifespan import (
    LifespanRunner,
    LifespanStartupError,
    PreparedApplication,
    await_with_timeout,
    cancel_task,
    start_prepared_application,
)

from tests._support import (
    ForwardingTask,
    forward_tasks,
    gil_is_disabled,
    http1_request,
    running_server,
    server_port,
    wait_for_server,
)

pytestmark = pytest.mark.asyncio


async def _run_lifespan(
    app,
    *,
    mode: LifespanMode = 'auto',
    startup_timeout: float | None = None,
    shutdown_timeout: float | None = None,
    after_startup=None,
) -> None:
    """Drive one primary lifespan the way Server does, without binding."""
    if mode == 'off':
        if after_startup is not None:
            await after_startup(None)
        return
    runner = LifespanRunner(app)
    try:
        await await_with_timeout(
            runner.startup(required=mode == 'on'),
            startup_timeout,
            'lifespan startup timed out',
        )
    except BaseException:
        await runner.discard_task(startup_timeout)
        raise
    try:
        if after_startup is not None:
            await after_startup(runner)
    finally:
        try:
            await await_with_timeout(
                runner.shutdown(),
                shutdown_timeout,
                'lifespan shutdown timed out',
            )
        except BaseException:
            await runner.discard_task(shutdown_timeout)
            raise


async def test_cancelled_startup_rolls_back_published_completion() -> None:
    published = asyncio.Event()
    events = []

    async def app(scope, receive, send):
        events.append((await receive())['type'])
        await send({'type': 'lifespan.startup.complete'})
        published.set()
        events.append((await receive())['type'])
        await send({'type': 'lifespan.shutdown.complete'})

    owner = PreparedApplication(app, 'on')
    startup = asyncio.create_task(
        start_prepared_application(owner, required=True, startup_timeout=1)
    )
    await published.wait()
    startup.cancel()
    with pytest.raises(asyncio.CancelledError):
        await startup
    await owner.stop(shutdown_timeout=1)

    assert events == ['lifespan.startup', 'lifespan.shutdown']


async def test_cancelled_startup_waits_for_rollback_completion() -> None:
    publish = asyncio.Event()
    stopping = asyncio.Event()
    finish = asyncio.Event()
    events = []

    async def app(scope, receive, send):
        events.append((await receive())['type'])
        # Request cancellation first but commit startup before the owner can
        # observe it, without relying on an extra turn in the exchange.
        await publish.wait()
        startup.cancel()
        await send({'type': 'lifespan.startup.complete'})
        events.append((await receive())['type'])
        stopping.set()
        await finish.wait()
        events.append('released')
        await send({'type': 'lifespan.shutdown.complete'})

    owner = PreparedApplication(app, 'on')
    startup = asyncio.create_task(
        start_prepared_application(owner, required=True, startup_timeout=1)
    )
    publish.set()
    try:
        await asyncio.wait_for(stopping.wait(), 2)
        assert not startup.done()
    finally:
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await startup
    await owner.stop(shutdown_timeout=1)

    assert events == ['lifespan.startup', 'lifespan.shutdown', 'released']


async def test_cancelled_startup_reports_rollback_failure() -> None:
    failure = OSError('pool close failed')

    async def app(_scope, receive, send):
        await receive()
        startup.cancel('original')
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})
        raise failure

    owner = PreparedApplication(app, 'on')
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    reports = []
    loop.set_exception_handler(lambda _, context: reports.append(context['exception']))
    try:
        startup = asyncio.create_task(
            start_prepared_application(owner, required=True, startup_timeout=1)
        )
        with pytest.raises(asyncio.CancelledError, match='original'):
            await startup
        await owner.stop(shutdown_timeout=1)
    finally:
        loop.set_exception_handler(previous)
    assert reports == [failure]


async def test_lifespan_startup_failure_is_reported() -> None:
    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        assert scope['asgi'] == {'version': '3.0', 'spec_version': '2.0'}
        message = await receive()
        assert message['type'] == 'lifespan.startup'
        reply = {'type': 'lifespan.startup.failed', 'message': 'boom'}
        await send(reply)
        reply['type'] = 'lifespan.startup.complete'

    async def after(_runner):
        raise AssertionError('serve body should not run after startup failure')

    with pytest.raises(RuntimeError, match='lifespan startup failed: boom'):
        await _run_lifespan(app, after_startup=after)


async def test_lifespan_can_reuse_a_reply_after_send() -> None:
    async def app(_scope, receive, send):
        reply = {}
        for phase in ('startup', 'shutdown'):
            assert (await receive())['type'] == f'lifespan.{phase}'
            reply['type'] = f'lifespan.{phase}.complete'
            await send(reply)
            reply.clear()

    await _run_lifespan(app, mode='on')


async def test_lifespan_failure_without_a_message_has_no_dangling_colon() -> None:
    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.failed'})

    with pytest.raises(RuntimeError, match=r'^lifespan startup failed$'):
        await _run_lifespan(app)


async def test_lifespan_missing_protocol_is_treated_as_optional() -> None:
    served = False

    async def app(scope, _receive, _send):
        assert scope['type'] == 'lifespan'

    async def after(_runner):
        nonlocal served
        served = True

    await _run_lifespan(app, after_startup=after)
    assert served is True


async def test_lifespan_can_be_disabled() -> None:
    served = False

    async def app(scope, _receive, _send):
        raise AssertionError('lifespan scope should not be used when disabled')

    async def after(runner):
        nonlocal served
        served = True
        assert runner is None

    await _run_lifespan(app, mode='off', after_startup=after)
    assert served is True


async def test_lifespan_on_requires_support() -> None:
    async def app(scope, _receive, _send):
        assert scope['type'] == 'lifespan'

    async def after(_runner):
        raise AssertionError('serve body should not run without required lifespan')

    with pytest.raises(
        RuntimeError,
        match='lifespan startup is required; application returned before startup completed',
    ):
        await _run_lifespan(app, mode='on', after_startup=after)


@pytest.mark.parametrize('mode', ['auto', 'on'])
async def test_lifespan_falls_back_when_the_app_never_reads_the_scope(
    mode: LifespanMode,
) -> None:
    served = False

    async def app(scope, _receive, _send):
        assert scope['type'] == 'http', 'this app only speaks HTTP'

    async def after(_runner):
        nonlocal served
        served = True

    if mode == 'on':
        with pytest.raises(
            RuntimeError, match='application raised before startup completed'
        ) as raised:
            await _run_lifespan(app, mode=mode, after_startup=after)
        assert isinstance(raised.value.__cause__, AssertionError)
        assert served is False
    else:
        await _run_lifespan(app, mode=mode, after_startup=after)
        assert served is True


@pytest.mark.parametrize(
    'error', [AssertionError('boom'), KeyError('boom'), RuntimeError('boom')]
)
async def test_lifespan_auto_falls_back_on_any_exception(error: Exception) -> None:
    served = False

    async def app(_scope, receive, _send):
        await receive()
        raise error

    async def after(_runner):
        nonlocal served
        served = True

    await _run_lifespan(app, mode='auto', after_startup=after)
    assert served is True


@pytest.mark.parametrize(
    'error', [AssertionError('boom'), KeyError('boom'), RuntimeError('boom')]
)
async def test_lifespan_on_reports_the_diagnosis_and_keeps_the_cause(
    error: Exception,
) -> None:
    served = False

    async def app(_scope, receive, _send):
        await receive()
        raise error

    async def after(_runner):
        nonlocal served
        served = True

    with pytest.raises(
        RuntimeError, match='application raised before startup completed'
    ) as raised:
        await _run_lifespan(app, mode='on', after_startup=after)
    assert isinstance(raised.value.__cause__, type(error))
    assert served is False


async def test_lifespan_startup_failed_message_is_loud_in_auto_mode() -> None:
    served = False

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.failed', 'message': 'db is down'})

    async def after(_runner):
        nonlocal served
        served = True

    with pytest.raises(RuntimeError, match='db is down'):
        await _run_lifespan(app, mode='auto', after_startup=after)
    assert served is False


async def test_lifespan_startup_timeout_is_reported() -> None:
    async def app(scope, receive, _send):
        assert scope['type'] == 'lifespan'
        message = await receive()
        assert message['type'] == 'lifespan.startup'
        await asyncio.sleep(0.05)

    async def after(_runner):
        raise AssertionError('serve body should not run after startup timeout')

    with pytest.raises(RuntimeError, match='lifespan startup timed out'):
        await _run_lifespan(app, after_startup=after, startup_timeout=0.01)


async def test_repeated_cancellation_waits_for_lifespan_child_cleanup() -> None:
    startup_entered = asyncio.Event()
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    cleanup_finished = asyncio.Event()

    async def app(scope, receive, _send):
        assert scope['type'] == 'lifespan'
        assert (await receive())['type'] == 'lifespan.startup'
        startup_entered.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cleanup_started.set()
            while not release_cleanup.is_set():
                try:
                    await release_cleanup.wait()
                except asyncio.CancelledError:
                    continue
            cleanup_finished.set()
            raise

    serving = asyncio.create_task(_run_lifespan(app, mode='on'))
    await asyncio.wait_for(startup_entered.wait(), timeout=1)
    serving.cancel()
    await asyncio.wait_for(cleanup_started.wait(), timeout=1)

    serving.cancel()
    await asyncio.sleep(0)
    assert not serving.done(), 'repeated cancellation must not abandon the child task'

    release_cleanup.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(serving, timeout=1)
    assert cleanup_finished.is_set()


@pytest.mark.parametrize('timeout', [None, 0.01], ids=['cancel', 'timeout'])
async def test_interrupted_shutdown_reports_late_app_error_once(
    timeout: float | None,
) -> None:
    sent = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    failure = OSError('pool close failed')

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})
        sent.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cleaning.set()
            await release.wait()
            raise failure from None

    published = []
    owner = PreparedApplication(app, 'on', published.append)
    await owner.startup(required=True)
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    reports = []
    loop.set_exception_handler(lambda _, context: reports.append(context))
    stopping = asyncio.create_task(owner.stop(timeout))
    try:
        await sent.wait()
        if timeout is None:
            # Interrupt while the reply is still in flight. Otherwise let the
            # shutdown deadline interrupt the wait for the app to return.
            stopping.cancel('original')
        await cleaning.wait()
        if timeout is not None:
            stopping.cancel('again')
            await asyncio.sleep(0)
        assert not stopping.done()
        release.set()
        expected = asyncio.CancelledError if timeout is None else RuntimeError
        message = 'original' if timeout is None else 'lifespan shutdown timed out'
        with pytest.raises(expected, match=message) as raised:
            await stopping
        assert published == [raised.value]
    finally:
        release.set()
        await asyncio.gather(stopping, return_exceptions=True)
        loop.set_exception_handler(previous)
    assert [(r['message'], r['exception']) for r in reports] == [
        ('lifespan cleanup failed', failure)
    ]


async def test_lifespan_shutdown_timeout_is_reported() -> None:
    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        startup = await receive()
        assert startup['type'] == 'lifespan.startup'
        await send({'type': 'lifespan.startup.complete'})
        shutdown = await receive()
        assert shutdown['type'] == 'lifespan.shutdown'
        await asyncio.sleep(0.05)

    async def after(_runner):
        return None

    with pytest.raises(RuntimeError, match='lifespan shutdown timed out'):
        await _run_lifespan(app, after_startup=after, shutdown_timeout=0.01)


async def test_lifespan_shutdown_failure_cleans_up_app_task() -> None:
    app_task: asyncio.Task[Any] | None = None

    async def app(scope, receive, send):
        nonlocal app_task
        app_task = asyncio.current_task()
        assert scope['type'] == 'lifespan'
        startup = await receive()
        assert startup['type'] == 'lifespan.startup'
        await send({'type': 'lifespan.startup.complete'})
        shutdown = await receive()
        assert shutdown['type'] == 'lifespan.shutdown'
        reply = {'type': 'lifespan.shutdown.failed', 'message': 'boom'}
        await send(reply)
        reply.clear()
        await asyncio.sleep(10)

    async def after(_runner):
        return None

    with pytest.raises(RuntimeError, match='lifespan shutdown failed: boom'):
        await _run_lifespan(app, after_startup=after)

    assert app_task is not None
    assert app_task.cancelled()


async def test_lifespan_app_timeout_error_is_not_rewritten_as_server_timeout() -> None:
    async def app(scope, receive, _send):
        assert scope['type'] == 'lifespan'
        startup = await receive()
        assert startup['type'] == 'lifespan.startup'
        raise TimeoutError('custom-timeout')

    async def after(_runner):
        return None

    with pytest.raises(
        RuntimeError, match='application raised before startup completed'
    ) as raised:
        await _run_lifespan(app, mode='on', after_startup=after, startup_timeout=1.0)
    assert isinstance(raised.value.__cause__, TimeoutError)
    assert str(raised.value.__cause__) == 'custom-timeout'


async def test_startup_timeout_is_bounded_by_an_app_that_ignores_cancellation() -> None:
    released = asyncio.Event()

    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        await receive()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            await released.wait()
            raise

    async def after(_runner):
        raise AssertionError('serve must not run: startup never completed')

    try:
        with pytest.raises(RuntimeError, match='lifespan startup timed out'):
            await asyncio.wait_for(
                _run_lifespan(
                    app, mode='on', after_startup=after, startup_timeout=0.05
                ),
                timeout=5,
            )
    finally:
        released.set()
        await asyncio.sleep(0)


async def test_discard_task_retains_task_until_it_settles() -> None:
    """discard_task returns False and keeps ownership when the task outlives timeout."""
    release = asyncio.Event()
    closed = asyncio.Event()

    async def resistant(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        try:
            await asyncio.Future()
        finally:
            await release.wait()
            closed.set()

    probes = []

    class Traced(ForwardingTask):
        def done(self):
            if self.task.cancelling():
                probes.append('polled during cleanup')
            return self.task.done()

    runner = LifespanRunner(resistant)
    with forward_tasks(resistant, Traced):
        await runner.startup(required=True)
    try:
        assert await runner.discard_task(timeout=0.01) is False
        assert not closed.is_set()
    finally:
        release.set()
    await asyncio.wait_for(runner.wait_retained_task(), timeout=1)
    assert closed.is_set()
    assert await runner.discard_task() is True
    assert not probes  # The completion subscription survives the timeout.


async def test_cancel_task_zero_timeout_still_waits_for_cooperative_cleanup() -> None:
    cancelling = asyncio.Event()
    release = asyncio.Event()

    async def cooperative() -> None:
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelling.set()
            await release.wait()
            raise

    task = asyncio.create_task(cooperative())
    await asyncio.sleep(0)
    cleanup = asyncio.create_task(cancel_task(task, timeout=0))
    await asyncio.wait_for(cancelling.wait(), timeout=1)
    assert not cleanup.done()
    release.set()
    await asyncio.wait_for(cleanup, timeout=1)
    assert task.cancelled()


async def test_cancel_task_waits_once_for_the_actual_remaining_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A timeout is one deadline wait, not 5 ms polling slices."""
    from h2corn import _lifespan

    class Clock:
        now = 100.0

        def time(self) -> float:
            return self.now

    clock = Clock()
    observed_timeouts: list[float] = []
    release = asyncio.Event()

    async def resistant() -> None:
        while not release.is_set():
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                assert task is not None
                task.uncancel()

    async def fake_wait(_tasks, timeout: float):
        observed_timeouts.append(timeout)
        await asyncio.sleep(0)
        clock.now += timeout
        return set(), set()

    task = asyncio.create_task(resistant())
    await asyncio.sleep(0)
    monkeypatch.setattr(_lifespan.asyncio, 'get_running_loop', lambda: clock)
    monkeypatch.setattr(_lifespan.asyncio, 'wait', fake_wait)
    try:
        await cancel_task(task, timeout=7.0)
    finally:
        release.set()
        task.cancel()
        await asyncio.wait_for(task, timeout=1)

    assert observed_timeouts == [7.0]


async def test_auto_does_not_change_the_lifespan_probe() -> None:
    # An exception from a strict application in auto mode can be treated as
    # no lifespan support. Observe startup from outside the application.
    events = []

    async def app(scope, receive, send):
        assert set(scope) == {'type', 'asgi', 'state'}
        events.append((await receive())['type'])
        await send({'type': 'lifespan.startup.complete'})
        events.append((await receive())['type'])
        await send({'type': 'lifespan.shutdown.complete'})

    await _run_lifespan(app)
    assert events == ['lifespan.startup', 'lifespan.shutdown']
    with pytest.raises(LifespanStartupError, match='lifespan startup is required'):
        await _run_lifespan(app, mode='on')


async def test_auto_fallback_discards_startup_state_and_registration() -> None:
    abandoned = []
    requests = []

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            scope['state']['wait'] = scope['extensions']['h2corn.drain']['wait']
            await send({
                'type': 'h2corn.http.static',
                'app': app,
                'entries': [(b'/a', (), b'asset')],
            })
            abandoned.append(scope['state'])
            raise NotImplementedError
        requests.append(scope['state'])
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    async with running_server(
        app, Config(bind='127.0.0.1:0', lifespan='auto')
    ) as server:
        status, *_ = await http1_request(
            port=server_port(server), request=b'GET /a HTTP/1.1\r\nHost: a\r\n\r\n'
        )
    assert status == 204
    assert 'wait' in abandoned[0]
    assert requests == [{}]


async def test_auto_merges_into_a_copy_of_middleware_extensions() -> None:
    marker = object()
    shared = {'middleware': marker}
    observed = []

    async def app(scope, receive, send):
        scope['extensions'] = shared
        await receive()
        observed.append(scope['extensions'])
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})

    await _run_lifespan(app)
    assert shared == {'middleware': marker}
    assert observed[0]['middleware'] is marker
    assert 'h2corn.drain' in observed[0]


async def test_lifespan_rejection_before_returning_an_awaitable() -> None:
    error = ValueError('unsupported scope')
    served = False

    def wrapper(scope, _receive, _send):
        if scope['type'] == 'lifespan':
            raise error
        return asyncio.sleep(0)

    async def after(_runner):
        nonlocal served
        served = True

    await _run_lifespan(wrapper, mode='auto', after_startup=after)
    assert served
    with pytest.raises(LifespanStartupError) as caught:
        await _run_lifespan(wrapper, mode='on')
    assert caught.value.__cause__ is error


async def test_wrapper_can_return_a_task_that_already_reported_failure() -> None:
    eager = getattr(asyncio, 'eager_task_factory', None)
    if eager is None:
        pytest.skip('eager tasks require Python 3.12 or newer')

    def wrapper(_scope, _receive, send):
        # Call the factory directly: uvloop passes eager_start=None, which
        # Python 3.13's eager factory rejects before send() can run.
        task = eager(
            asyncio.get_running_loop(),
            send({'type': 'lifespan.startup.failed', 'message': 'early'}),
        )
        task.result()  # The reply must already have been sent before we return.
        return task

    with pytest.raises(LifespanStartupError, match='early'):
        await _run_lifespan(wrapper, mode='auto')


@pytest.mark.parametrize('mode', ['auto', 'on'])
async def test_drain_wait_is_latched_and_local_to_one_serving_generation(mode) -> None:
    waits = []

    async def app(scope, receive, send):
        await receive()
        wait = scope['extensions']['h2corn.drain']['wait']
        waits.append(wait)
        await send({'type': 'lifespan.startup.complete'})
        assert (await receive())['type'] == 'lifespan.shutdown'
        # A late observer still sees the notice, even on an idle server.
        async with asyncio.timeout(1):
            await wait()
        await send({'type': 'lifespan.shutdown.complete'})

    server = Server(
        app, Config(bind='127.0.0.1:0', lifespan=mode, timeout_graceful_shutdown=0)
    )
    for generation in range(2):
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            serving = group.create_task(server.serve())
            await wait_for_server(server, serving)
            wait = waits[generation]
            first = group.create_task(wait())
            second = group.create_task(wait())
            await asyncio.sleep(0)
            first.cancel()
            await asyncio.wait((first,))
            with pytest.raises(asyncio.CancelledError):
                first.result()
            assert not second.done()
            server.shutdown()
            assert await second is None
        await server.wait_closed()
        with pytest.raises(RuntimeError, match='lifespan loop'):
            await asyncio.to_thread(asyncio.run, wait())


@pytest.mark.parametrize('yield_after_reply', [False, True])
async def test_lifespan_crash_with_startup_completion_never_reports_ready(
    yield_after_reply: bool,
) -> None:
    failure = LookupError('pool closed')

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        if first:
            if yield_after_reply:
                # The reply can wake startup before the app's completion
                # callback, even though the failure is already available.
                await asyncio.sleep(0)
            raise failure
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})

    first = True
    server = Server(app, Config(bind='127.0.0.1:0', lifespan='auto'))
    serving = asyncio.create_task(server.serve())
    try:
        with pytest.raises(LifespanStartupError, match='lifespan crashed') as ready:
            await asyncio.wait_for(server.wait_started(), 5)
    finally:
        server.shutdown()
        with pytest.raises(LifespanStartupError, match='lifespan crashed') as stopped:
            await asyncio.wait_for(serving, 5)
        await server.wait_closed()
    assert ready.value.__cause__ is stopped.value.__cause__ is failure

    # An unconditional stop in caller cleanup must not make the *next*
    # wait_started() fail before its new serve task gets a turn.
    server.shutdown()
    first = False
    serving = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(5):
            await server.wait_started()
    finally:
        await asyncio.sleep(0)
        server.shutdown()
        await asyncio.wait_for(serving, 5)


@pytest.mark.parametrize('immediate', [True, False])
@pytest.mark.parametrize('outcome', ['return', 'suspend', 'raise'])
async def test_unsolicited_shutdown_failure_stops_worker(
    immediate: bool,
    outcome: str,
) -> None:
    trigger = asyncio.Event()
    finished = asyncio.Event()
    failure = LookupError('pool closed')

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        if not immediate:
            await trigger.wait()
        try:
            await send({'type': 'lifespan.shutdown.failed', 'message': 'pool closed'})
            if outcome == 'suspend':
                await asyncio.Future()
            if outcome == 'raise':
                raise failure
        finally:
            finished.set()

    server = Server(
        app, Config(bind='127.0.0.1:0', lifespan='auto', timeout_lifespan_shutdown=0.1)
    )
    serving = asyncio.create_task(server.serve())
    try:
        if not immediate:
            await wait_for_server(server, serving)
            trigger.set()
        with pytest.raises(
            RuntimeError, match='lifespan shutdown failed: pool closed'
        ) as error:
            await asyncio.wait_for(asyncio.shield(serving), 2)
        assert isinstance(error.value, LifespanStartupError) is immediate
        assert error.value.__cause__ is (failure if outcome == 'raise' else None)
    finally:
        server.shutdown()
        await asyncio.gather(serving, return_exceptions=True)
        await asyncio.wait_for(server.wait_closed(), 2)
    assert finished.is_set()


async def test_secondary_failure_allows_startup_settlement_before_stop() -> None:
    trigger = asyncio.Event()
    stopped = asyncio.Event()
    released = asyncio.Event()
    errors: list[RuntimeError] = []

    def stop(error, wake):
        errors.append(error)
        assert wake is not None
        wake()

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        await trigger.wait()
        await send({'type': 'lifespan.shutdown.failed'})
        try:
            await asyncio.Future()
        finally:
            released.set()

    owner = PreparedApplication(app, 'on', stop_on_failure=stop)
    secondary = owner.secondary(stopped.set)
    await start_prepared_application(secondary, required=True, startup_timeout=1)
    trigger.set()
    await asyncio.wait_for(stopped.wait(), 2)
    # Native waits for all startup settlements before issuing any stop.
    settlement = asyncio.create_task(secondary.settle_startup())
    try:
        await asyncio.wait_for(asyncio.shield(settlement), 1)
        await secondary.stop(1)
        assert released.is_set()
        assert [str(error) for error in errors] == ['lifespan shutdown failed']
    finally:
        await secondary.discard_task()
        await settlement


@pytest.mark.parametrize('delegate', [False, True], ids=['before', 'after'])
async def test_failed_service_keeps_cleanup_when_cancel_raises(delegate: bool) -> None:
    trigger = asyncio.Event()
    failed = asyncio.Event()
    release = asyncio.Event()
    closed = asyncio.Event()
    error = ValueError('task tracer failed')
    requests = []

    class Traced(ForwardingTask):
        def cancel(self):
            requests.append(self.task)
            if delegate:
                self.task.cancel()
            raise error

    async def app(_scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        await trigger.wait()
        await send({'type': 'lifespan.shutdown.failed'})
        try:
            await release.wait()
        except asyncio.CancelledError:
            await release.wait()
        closed.set()

    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    reports = []
    published = loop.create_future()
    owner = PreparedApplication(
        app,
        'on',
        publish_shutdown_error=published.set_result,
        stop_on_failure=lambda *_: failed.set(),
    )
    with forward_tasks(app, Traced):
        await owner.startup(required=True)
    loop.set_exception_handler(lambda _, context: reports.append(context['exception']))
    try:
        trigger.set()
        await asyncio.wait_for(failed.wait(), 2)
        stopping = asyncio.create_task(owner.stop(0.01))
        outcome = await asyncio.wait_for(published, 2)
        premature = stopping.done()
        release.set()
        with pytest.raises(RuntimeError, match='lifespan shutdown timed out') as raised:
            await asyncio.wait_for(asyncio.shield(stopping), 2)
        assert raised.value is outcome
        assert not premature
        assert closed.is_set()
        assert len(requests) == 1
        assert reports == [error]
    finally:
        release.set()
        loop.set_exception_handler(previous)


@pytest.mark.parametrize(
    'trace', ['healthy', 'during-start', 'during-rollback', 'after-cancel']
)
async def test_shutdown_during_failed_startup_cleanup_keeps_next_waiter(
    trace: str,
) -> None:
    cleaning = asyncio.Event()
    release = asyncio.Event()

    async def app(_scope, receive, send):
        await receive()
        if not release.is_set():
            await send({'type': 'lifespan.startup.failed'})
            try:
                await asyncio.Future()
            finally:
                cleaning.set()
                await release.wait()
        await send({'type': 'lifespan.startup.complete'})
        await receive()
        await send({'type': 'lifespan.shutdown.complete'})

    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    reports = []
    delivered = []
    error = ValueError('task tracer failed')

    class Traced(asyncio.Task):
        def cancel(self, msg=None):
            result = super().cancel(msg)
            if trace == 'after-cancel':
                raise error
            return result

        def add_done_callback(self, callback, **kwargs):
            if trace == 'during-rollback' and self.cancelling():
                raise error
            if trace == 'during-start':

                def forward(done):
                    delivered.append(done)
                    callback(done)

                super().add_done_callback(forward, **kwargs)
                raise error
            super().add_done_callback(callback, **kwargs)

    def traced_app(scope, receive, send):
        work = app(scope, receive, send)
        return work if release.is_set() else Traced(work, loop=loop)

    server = Server(traced_app, Config(bind='127.0.0.1:0', lifespan='on'))
    loop.set_exception_handler(lambda _, context: reports.append(context['exception']))
    serving = asyncio.create_task(server.serve())
    closed = None
    try:
        with pytest.raises(RuntimeError, match='lifespan startup failed'):
            await asyncio.wait_for(serving, 5)
        await asyncio.wait_for(cleaning.wait(), 5)
        closed = asyncio.create_task(server.wait_closed())
        await asyncio.sleep(0)
        assert not closed.done()
        assert server.is_draining
        with pytest.raises(RuntimeError, match='still releasing'):
            await asyncio.wait_for(server.serve(), 5)
        waiting = asyncio.create_task(server.wait_started())
        await asyncio.sleep(0)
        server.shutdown()
    finally:
        release.set()
        try:
            await asyncio.wait_for(closed or server.wait_closed(), 5)
        finally:
            loop.set_exception_handler(previous)

    assert reports == ([error] if trace in ('during-start', 'after-cancel') else [])
    assert len(delivered) == (trace == 'during-start')

    serving = asyncio.create_task(server.serve())
    try:
        await asyncio.wait_for(waiting, 5)
    finally:
        await asyncio.sleep(0)
        server.shutdown()
        await asyncio.wait_for(serving, 5)


@pytest.mark.parametrize(
    'secondary',
    [
        False,
        pytest.param(
            True,
            marks=pytest.mark.skipif(
                not gil_is_disabled(), reason='requires a private secondary loop'
            ),
        ),
    ],
)
async def test_lifespan_crash_stops_the_whole_worker(secondary: bool) -> None:
    primary = asyncio.get_running_loop()
    failure = LookupError('pool closed')
    crash = asyncio.Event()
    stopped = asyncio.Event()
    owner = None

    async def app(_scope, receive, send):
        nonlocal owner
        loop = asyncio.get_running_loop()
        await receive()
        if (loop is not primary) == secondary:
            owner = loop
            await send({'type': 'lifespan.startup.complete'})
            await crash.wait()
            raise failure
        await send({'type': 'lifespan.startup.complete'})
        assert (await receive())['type'] == 'lifespan.shutdown'
        stopped.set()
        await send({'type': 'lifespan.shutdown.complete'})

    server = Server(
        app,
        Config(bind='127.0.0.1:0', lifespan='auto', loop_threads=2 if secondary else 1),
    )
    serving = asyncio.create_task(server.serve())
    try:
        await wait_for_server(server, serving)
        assert owner is not None
        owner.call_soon_threadsafe(crash.set)
        with pytest.raises(RuntimeError, match='lifespan crashed') as error:
            await asyncio.wait_for(asyncio.shield(serving), 5)
        assert error.value.__cause__ is failure
    finally:
        if not serving.done():
            server.shutdown()
            await asyncio.gather(serving, return_exceptions=True)
        await asyncio.wait_for(server.wait_closed(), 5)
    assert not server.addresses
    if secondary:
        assert stopped.is_set()
        assert owner.is_closed()


async def test_lifespan_watcher_follows_the_registered_task_handle() -> None:
    crash = asyncio.Event()
    failure = LookupError('pool closed')

    async def app(scope, receive, send):
        await receive()
        await send({'type': 'lifespan.startup.complete'})
        await crash.wait()
        raise failure

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='on'))
    serving = asyncio.create_task(server.serve())
    try:
        with forward_tasks(app):
            await wait_for_server(server, serving)
        crash.set()
        done, _ = await asyncio.wait((serving,), timeout=2)
        assert serving in done
        with pytest.raises(RuntimeError, match='lifespan crashed') as error:
            serving.result()
        assert error.value.__cause__ is failure
    finally:
        server.shutdown()
        await asyncio.gather(serving, return_exceptions=True)
        await asyncio.wait_for(server.wait_closed(), 2)


@pytest.mark.parametrize('late', [False, True])
async def test_lifespan_crash_retains_request_cleanup_and_original_failure(
    late: bool,
) -> None:
    crash = asyncio.Event()
    died = asyncio.Event()
    release = asyncio.Event()
    cancelled = asyncio.Event()
    failure = LookupError('pool closed')

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            await send({'type': 'lifespan.startup.complete'})
            await crash.wait()
            died.set()
            raise failure
        if late:
            server.shutdown()
        else:
            crash.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()

    server = Server(
        app, Config(bind='127.0.0.1:0', lifespan='on', timeout_graceful_shutdown=0.1)
    )
    serving = asyncio.create_task(server.serve())
    await wait_for_server(server, serving)
    loop = asyncio.get_running_loop()
    handler = loop.get_exception_handler()
    reports = []
    loop.set_exception_handler(
        lambda _loop, context: reports.append(context['exception'])
    )
    request = asyncio.create_task(
        http1_request(
            port=server_port(server),
            request=b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n',
        )
    )
    try:
        expected = 'requests still running' if late else 'lifespan crashed'
        with pytest.raises(RuntimeError, match=expected) as error:
            await asyncio.wait_for(asyncio.shield(serving), 5)
        if late:
            crash.set()
        else:
            assert error.value.__cause__ is failure
        await asyncio.wait_for(died.wait(), 5)
        await asyncio.wait_for(cancelled.wait(), 5)
        assert server.is_draining
        with pytest.raises(RuntimeError, match='still releasing'):
            await server.serve()
    finally:
        release.set()
        server.shutdown()
        try:
            await asyncio.gather(serving, request, return_exceptions=True)
            await asyncio.wait_for(server.wait_closed(), 5)
        finally:
            loop.set_exception_handler(handler)
    assert not server.is_draining
    assert [report.__cause__ for report in reports] == ([failure] if late else [])


@pytest.mark.parametrize('outcome', ['failed', 'crash', 'shutdown'])
async def test_stop_does_not_hide_an_already_published_startup_reply(outcome) -> None:
    error = ValueError('startup crash')

    async def app(_scope, receive, send):
        await receive()
        server.shutdown()
        await asyncio.sleep(0)  # Publish the stop before the startup observer resumes.
        if outcome == 'failed':
            await send({'type': 'lifespan.startup.failed', 'message': 'broken'})
            return
        await send({'type': 'lifespan.startup.complete'})
        if outcome == 'crash':
            raise error
        assert (await receive())['type'] == 'lifespan.shutdown'
        await send({'type': 'lifespan.shutdown.failed', 'message': 'broken'})

    server = Server(app, Config(bind='127.0.0.1:0', lifespan='on', access_log=False))
    try:
        with pytest.raises(
            RuntimeError, match='crashed' if outcome == 'crash' else 'broken'
        ) as failure:
            await server.serve()
        if outcome == 'crash':
            assert failure.value.__cause__ is error
    finally:
        await asyncio.wait_for(server.wait_closed(), 2)


async def test_server_shutdown_during_blocked_startup_never_serves() -> None:
    startup_entered = asyncio.Event()
    finish_startup = asyncio.Event()
    saw_http = False

    async def app(scope, receive, send):
        nonlocal saw_http
        if scope['type'] == 'lifespan':
            assert (await receive())['type'] == 'lifespan.startup'
            startup_entered.set()
            await finish_startup.wait()
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.complete'})
            return
        saw_http = True

    server = Server(
        app,
        Config(bind=('127.0.0.1:0',), access_log=False, lifespan='on'),
    )
    task = asyncio.create_task(server.serve())
    await asyncio.wait_for(startup_entered.wait(), timeout=2)
    assert server.addresses
    server.shutdown()
    finish_startup.set()
    await asyncio.wait_for(task, timeout=2)
    assert saw_http is False
    assert server.addresses == ()


async def test_wait_started_stays_pending_while_lifespan_startup_holds() -> None:
    startup_entered = asyncio.Event()
    finish_startup = asyncio.Event()

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            assert (await receive())['type'] == 'lifespan.startup'
            startup_entered.set()
            await finish_startup.wait()
            await send({'type': 'lifespan.startup.complete'})
            assert (await receive())['type'] == 'lifespan.shutdown'
            await send({'type': 'lifespan.shutdown.complete'})
            return
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    server = Server(
        app,
        Config(bind=('127.0.0.1:0',), access_log=False, lifespan='on'),
    )
    serving = asyncio.create_task(server.serve())
    await asyncio.wait_for(startup_entered.wait(), timeout=2)
    assert server.addresses, 'listeners bind before lifespan startup finishes'
    waiting = asyncio.create_task(server.wait_started())
    await asyncio.sleep(0)
    assert not waiting.done(), 'readiness must wait for lifespan + native acceptance'
    finish_startup.set()
    await asyncio.wait_for(waiting, timeout=2)
    server.shutdown()
    await asyncio.wait_for(serving, timeout=2)


async def test_zero_graceful_timeout_on_empty_server_completes() -> None:
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            raise AssertionError('lifespan off')
        await send({'type': 'http.response.start', 'status': 204, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    server = Server(
        app,
        Config(
            bind=('127.0.0.1:0',),
            access_log=False,
            lifespan='off',
            timeout_graceful_shutdown=0,
        ),
    )
    serving = asyncio.create_task(server.serve())
    await wait_for_server(server, serving)
    server.shutdown()
    await asyncio.wait_for(serving, timeout=2)
    assert server.addresses == ()
    assert server.is_draining is False


async def test_lifespan_required_rejects_unrelated_event_before_receive() -> None:
    async def app(_scope, _receive, send):
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})

    with pytest.raises(RuntimeError, match='unexpected event before receive'):
        await _run_lifespan(app, mode='on')

    # Auto mode still falls back cleanly when an HTTP-only app sends before receive.
    served = False

    async def after(_runner):
        nonlocal served
        served = True

    await _run_lifespan(app, mode='auto', after_startup=after)
    assert served is True


async def test_lifespan_required_rejects_pre_receive_cancellation() -> None:
    async def app(_scope, _receive, _send):
        raise asyncio.CancelledError

    with pytest.raises(RuntimeError, match='lifespan startup was cancelled'):
        await _run_lifespan(app, mode='on')

    served = False

    async def after(_runner):
        nonlocal served
        served = True

    await _run_lifespan(app, mode='auto', after_startup=after)
    assert served is True


@pytest.mark.parametrize('cancel', [False, True], ids=['failure', 'cancel'])
async def test_running_server_settles_interrupted_startup(cancel: bool) -> None:
    entered = asyncio.Event()
    finished = asyncio.Event()

    async def app(scope, receive, send):
        assert scope['type'] == 'lifespan'
        assert (await receive())['type'] == 'lifespan.startup'
        entered.set()
        try:
            if cancel:
                await asyncio.Future()
            await send({'type': 'lifespan.startup.failed', 'message': 'planned'})
        finally:
            finished.set()

    async def start():
        async with running_server(app, Config(bind='127.0.0.1:0', lifespan='on')):
            pytest.fail('startup unexpectedly succeeded')

    owner = asyncio.create_task(start())
    await asyncio.wait_for(entered.wait(), 2)
    if cancel:
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(owner, 2)
    else:
        with pytest.raises(RuntimeError, match='planned'):
            await asyncio.wait_for(owner, 2)
    assert finished.is_set()
