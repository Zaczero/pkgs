"""ASGI semantics battery for the pump/duck-future architecture.

Pins the asyncio-facing contract: request tasks are real ``asyncio.Task``s
(``current_task`` identity, cancellation, contextvars), duck futures survive
``wait_for``/``gather``/anyio cancellation scopes without losing body events,
and concurrent streams resolved in one pump batch never trip CPython's
``_enter_task`` re-entrancy guard.
"""

import asyncio
import contextvars
import gc
import weakref

import anyio
import pytest
from h2corn import Config

from tests._support import (
    gil_is_disabled,
    h2_request,
    http1_request,
    open_h2_connection,
    read_h2_response,
    read_http1_response,
    read_http_request_body,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio

_VAR: contextvars.ContextVar[str] = contextvars.ContextVar(
    'h2corn_test', default='unset'
)


def _config() -> Config:
    return Config(bind=('127.0.0.1:0',), access_log=False, lifespan='off')


async def _respond(send, body: bytes) -> None:
    await send({
        'type': 'http.response.start',
        'status': 200,
        'headers': [(b'content-type', b'text/plain')],
    })
    await send({'type': 'http.response.body', 'body': body})


async def _streaming_exchange(port: int, *, body_parts: list[bytes], pause: float):
    """Send headers first, then body parts after ``pause`` — forcing the app's
    receive() onto the suspended duck-future path.
    """
    reader, writer, conn, authority = await open_h2_connection(port=port)
    try:
        stream_id = conn.get_next_available_stream_id()
        conn.send_headers(
            stream_id,
            [
                (b':method', b'POST'),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', b'/'),
            ],
        )
        writer.write(conn.data_to_send())
        await writer.drain()
        await asyncio.sleep(pause)
        for i, part in enumerate(body_parts):
            conn.send_data(stream_id, part, end_stream=i == len(body_parts) - 1)
            writer.write(conn.data_to_send())
            await writer.drain()
            await asyncio.sleep(pause)
        return await read_h2_response(reader, writer, conn, stream_id)
    finally:
        writer.close()
        await writer.wait_closed()


async def test_current_task_identity_and_name_across_suspension() -> None:
    seen: dict[str, object] = {}

    async def app(scope, receive, send):
        task_before = asyncio.current_task()
        assert task_before is not None
        message = await receive()  # suspends: body arrives later
        seen['same'] = asyncio.current_task() is task_before
        seen['name'] = task_before.get_name()
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, body, _ = await asyncio.wait_for(
            _streaming_exchange(
                server_port(server), body_parts=[b'payload'], pause=0.05
            ),
            timeout=5,
        )
    assert status == 200 and body == b'ok'
    assert seen['same'] is True
    assert seen['name'] == 'h2corn.request'
    assert seen['body'] == b'payload'


async def test_contextvars_survive_duck_future_suspension() -> None:
    seen: dict[str, str] = {}

    async def app(scope, receive, send):
        _VAR.set('inside-request')
        await receive()
        seen['after_await'] = _VAR.get()
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), body_parts=[b'x'], pause=0.05),
            timeout=5,
        )
    assert status == 200
    assert seen['after_await'] == 'inside-request'


async def test_wait_for_receive_timeout_does_not_lose_body() -> None:
    seen: dict[str, bytes] = {}

    async def app(scope, receive, send):
        # First receive() times out and cancels the duck future; the body
        # arriving afterwards must be observed by the next receive().
        try:
            await asyncio.wait_for(receive(), timeout=0.05)
        except TimeoutError:
            pass
        message = await receive()
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(
                server_port(server), body_parts=[b'late-body'], pause=0.2
            ),
            timeout=5,
        )
    assert status == 200
    assert seen['body'] == b'late-body'


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize('mode', ['cancel', 'abandon', 'timeout'])
async def test_finished_body_waiters_release_before_response_ends(
    protocol, mode
) -> None:
    alive = []

    async def app(scope, receive, send):
        assert (await receive())['type'] == 'http.request'
        references = []
        for _ in range(32):
            future = receive()
            references.append(weakref.ref(future))
            if mode == 'cancel':
                assert future.cancel()
            elif mode == 'timeout':
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(future, 0.001)
            del future
        # asyncio's last task-wakeup handle can retain its argument until the
        # next loop turn even after wait_for has returned.
        await asyncio.sleep(0)
        gc.collect()
        alive.append(sum(ref() is not None for ref in references))
        await _respond(send, b'ok')

    async with running_server(app, _config()) as server:
        port = server_port(server)
        if protocol == 'h1':
            status, _, _, _ = await http1_request(
                port=port,
                request=b'GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n',
            )
        else:
            status, _ = await h2_request(port=port)
    assert status == 200
    assert alive == [0]


async def test_abandoned_stream_receive_releases_waiter_and_preserves_body() -> None:
    observed = asyncio.Event()
    alive = []
    bodies = []

    async def app(scope, receive, send):
        future = receive()
        reference = weakref.ref(future)
        del future
        gc.collect()
        alive.append(reference() is not None)
        observed.set()
        message = await asyncio.wait_for(receive(), 5)
        bodies.append(message.get('body', b''))
        await _respond(send, b'ok')

    async with running_server(app, _config()) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST / HTTP/1.1\r\nHost: localhost\r\n'
                b'Content-Length: 4\r\nConnection: close\r\n\r\n'
            )
            await writer.drain()
            await asyncio.wait_for(observed.wait(), 5)
            writer.write(b'data')
            await writer.drain()
            assert b'ok' in await asyncio.wait_for(reader.read(), 5)
        finally:
            writer.close()
            await writer.wait_closed()
    assert alive == [False]
    assert bodies == [b'data']


@pytest.mark.skipif(not gil_is_disabled(), reason='requires free-threaded Python')
async def test_abandoned_waiters_release_across_loop_shards() -> None:
    async def app(scope, receive, send):
        await receive()
        references = []
        for _ in range(16):
            future = receive()
            references.append(weakref.ref(future))
            del future
        gc.collect()
        assert all(ref() is None for ref in references)
        await _respond(send, b'ok')

    config = Config(
        bind=('127.0.0.1:0',),
        access_log=False,
        lifespan='off',
        loop_threads=4,
    )
    async with running_server(app, config) as server:
        responses = await asyncio.gather(
            *(h2_request(port=server_port(server)) for _ in range(32))
        )
    assert all(status == 200 and body == b'ok' for status, body in responses)


async def test_cancel_message_cycle_is_collected_after_shutdown() -> None:
    references = []
    entered = asyncio.Event()

    async def app(scope, receive, send):
        future = receive()
        references.append(weakref.ref(future))
        assert future.cancel(msg=future)
        entered.set()
        await _respond(send, b'cancelled')

    async with running_server(app, _config()) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            writer.write(
                b'POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n'
            )
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 5)
            await asyncio.wait_for(reader.readuntil(b'cancelled'), 5)
        finally:
            writer.close()
            await writer.wait_closed()

    gc.collect()
    assert len(references) == 1
    assert references[0]() is None


async def test_pending_callback_cycle_is_released_by_shutdown() -> None:
    references = []
    entered = asyncio.Event()
    callback_ran = asyncio.Event()

    async def app(scope, receive, send):
        future = receive()
        references.append(weakref.ref(future))

        def done(_future, captured=future):
            assert captured.done()
            callback_ran.set()

        future.add_done_callback(done)
        entered.set()
        await future

    config = Config(
        bind=('127.0.0.1:0',),
        access_log=False,
        lifespan='off',
        timeout_graceful_shutdown=0,
    )
    writer = None
    try:
        async with running_server(app, config) as server:
            _, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
            writer.write(
                b'POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n'
            )
            await writer.drain()
            await asyncio.wait_for(entered.wait(), 5)
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
    await asyncio.wait_for(callback_ran.wait(), 5)
    gc.collect()
    assert len(references) == 1
    assert references[0]() is None


async def test_gather_with_receive_and_timer() -> None:
    seen: dict[str, object] = {}

    async def app(scope, receive, send):
        message, _ = await asyncio.gather(receive(), asyncio.sleep(0.01))
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(
                server_port(server), body_parts=[b'gathered'], pause=0.05
            ),
            timeout=5,
        )
    assert status == 200
    assert seen['body'] == b'gathered'


async def test_anyio_cancellation_scope_and_task_group() -> None:
    seen: dict[str, object] = {}

    async def app(scope, receive, send):
        with anyio.move_on_after(0.05) as scope_:
            await receive()
        seen['timed_out'] = scope_.cancelled_caught
        message = None
        async with anyio.create_task_group() as tg:
            tg.start_soon(anyio.sleep, 0.01)
            message = await receive()
        assert message is not None
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(
                server_port(server), body_parts=[b'anyio-body'], pause=0.2
            ),
            timeout=5,
        )
    assert status == 200
    assert seen['timed_out'] is True
    assert seen['body'] == b'anyio-body'


async def test_concurrent_streams_resolve_without_reentrancy_errors() -> None:
    """Multiple suspended app tasks resolved in the same pump batch must not
    trip the `_enter_task` guard (would surface as 500s/RuntimeErrors).
    """

    async def app(scope, receive, send):
        message = await receive()
        await _respond(send, message.get('body', b''))

    config = _config()
    async with running_server(app, config) as server:
        results = await asyncio.wait_for(
            asyncio.gather(*[
                _streaming_exchange(
                    server_port(server),
                    body_parts=[f'req-{i}'.encode()],
                    pause=0.05,
                )
                for i in range(8)
            ]),
            timeout=10,
        )
    for i, (status, body, _) in enumerate(results):
        assert status == 200
        assert body == f'req-{i}'.encode()


async def test_app_timer_and_sleep_interleave_with_pump() -> None:
    """The pump must not starve loop timers: asyncio.sleep inside the app
    completes while other requests flow.
    """

    async def app(scope, receive, send):
        await asyncio.sleep(0.02)
        await _respond(send, b'slept')

    config = _config()
    async with running_server(app, config) as server:
        bodies = await asyncio.wait_for(
            asyncio.gather(*[h2_request(port=server_port(server)) for _ in range(16)]),
            timeout=10,
        )
    assert all(status == 200 and body == b'slept' for status, body in bodies)


@pytest.mark.parametrize(
    ('status', 'expected_length'),
    [
        # RFC 9110 forbids Content-Length on 204 and on 204 only.  205 cannot
        # carry content but must still be framed, or a keep-alive connection
        # desynchronizes.  304 describes a representation it deliberately does
        # not send.
        (204, None),
        (205, b'0'),
        (304, b'9'),
    ],
)
async def test_statuses_that_forbid_content_send_none(
    status: int, expected_length: bytes | None
) -> None:
    async def app(scope, receive, send):
        await send({'type': 'http.response.start', 'status': status, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'forbidden'})

    async with running_server(app, _config()) as server:
        http1_status, headers, body, _trailers = await asyncio.wait_for(
            http1_request(
                port=server_port(server),
                request=b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
                head_only=True,
            ),
            timeout=5,
        )
        h2_status, h2_body = await asyncio.wait_for(
            h2_request(port=server_port(server)), timeout=5
        )

    assert (http1_status, body) == (status, b'')
    assert headers.get(b'content-length') == expected_length
    assert (h2_status, h2_body) == (status, b'')


async def test_extension_mutation_is_request_local() -> None:
    """An app may add its own key under `extensions`; it must not persist.

    Two things are deliberately *not* covered, both shared rather than rebuilt
    per request because nothing writes to them. `scope["asgi"]` is constant
    protocol metadata, and rebuilding it measured 599 instructions/request. An
    individual extension's parameter mapping is server-published capability
    metadata; the write convention this test does guard targets the
    `extensions` mapping itself.
    """
    requests = 0
    params_seen = []

    async def app(scope, receive, send):
        nonlocal requests
        assert scope['asgi']['version'] == '3.0'
        params_seen.append(id(scope['extensions']['http.response.pathsend']))
        if requests == 0:
            scope['extensions']['application.private'] = {}
        else:
            assert 'application.private' not in scope['extensions']
        requests += 1
        await _respond(send, b'ok')

    async with running_server(app, _config()) as server:
        first = await h2_request(port=server_port(server))
        second = await h2_request(port=server_port(server))

    assert first == (200, b'ok')
    assert second == (200, b'ok')
    assert requests == 2
    # One object across both requests: the saving this buys is the point.
    assert params_seen[0] == params_seen[1]


async def test_peer_disconnect_cancels_abandoned_application_task() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def app(scope, receive, send):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async with running_server(app, _config()) as server:
        _reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server)
        )
        stream_id = conn.get_next_available_stream_id()
        conn.send_headers(
            stream_id,
            [
                (b':method', b'GET'),
                (b':scheme', b'http'),
                (b':authority', authority),
                (b':path', b'/'),
            ],
            end_stream=True,
        )
        writer.write(conn.data_to_send())
        await writer.drain()
        await asyncio.wait_for(started.wait(), timeout=5)
        writer.close()
        await writer.wait_closed()
        await asyncio.wait_for(cancelled.wait(), timeout=5)


async def test_app_exception_after_cancelled_receive_yields_500() -> None:
    async def app(scope, receive, send):
        try:
            await asyncio.wait_for(receive(), timeout=0.05)
        except TimeoutError:
            pass
        raise RuntimeError('boom after cancellation')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), body_parts=[b'x'], pause=0.2),
            timeout=5,
        )
    assert status == 500


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize('body', [b'', b'payload'], ids=['no-body', 'single-body'])
async def test_receive_after_body_eof_waits_for_a_real_disconnect(
    protocol: str, body: bytes
) -> None:
    """
    ASGI sends `http.disconnect` when the response is complete or the client
    goes away -- not when the request body runs out.

    Answering at body EOF told an application watching for a departed peer
    that it had one, while the peer was still connected and no response had
    been sent.  The bodyless and single-body request paths carry the whole body
    up front and so have no channel to wait on; both had to be given the
    request's terminal signal.
    """
    second: dict[str, str] = {}

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        while True:
            message = await receive()
            if not message.get('more_body', False):
                break
        try:
            event = await asyncio.wait_for(receive(), timeout=1.0)
            second['type'] = event['type']
        except TimeoutError:
            second['type'] = 'pending'
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, _config()) as server:
        if protocol == 'h1':
            request = (
                b'POST / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n'
                b'Content-Length: %d\r\n\r\n%s' % (len(body), body)
                if body
                else b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'
            )
            await asyncio.wait_for(
                http1_request(port=server_port(server), request=request), timeout=10
            )
        else:
            await asyncio.wait_for(
                h2_request(port=server_port(server), body=body), timeout=10
            )

    assert second['type'] == 'pending', (
        'a receive() after body EOF reported '
        f'{second["type"]} while the peer was still connected'
    )


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
async def test_split_cookie_lines_reach_the_application_as_one_field(
    protocol: str,
) -> None:
    """
    RFC 9113 section 8.2.3 requires multiple HTTP/2 ``cookie`` field lines to be
    rejoined with ``"; "`` before the request reaches a generic HTTP
    application.

    Browsers split ``cookie`` per pair over HTTP/2 to get HPACK reuse, so
    without the rejoin an application that resolves a header by first match --
    ``Request.cookies`` in Starlette does -- saw one cookie over HTTP/2 and all
    of them over HTTP/1.1, from the same browser.  This asserts the two
    protocols agree, which is the property the rejoin exists for.
    """
    seen: list[bytes] = []

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        seen.extend(value for name, value in scope['headers'] if name == b'cookie')
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b''})

    async with running_server(app, _config()) as server:
        if protocol == 'h1':
            # HTTP/1.1 has no reason to split, and this is the reference the
            # HTTP/2 case has to match.
            request = (
                b'GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n'
                b'Cookie: a=1; b=2; c=3\r\n\r\n'
            )
            await asyncio.wait_for(
                http1_request(port=server_port(server), request=request), timeout=10
            )
        else:
            await asyncio.wait_for(
                h2_request(
                    port=server_port(server),
                    extra_headers=[
                        (b'cookie', b'a=1'),
                        (b'cookie', b'b=2'),
                        (b'cookie', b'c=3'),
                    ],
                ),
                timeout=10,
            )

    assert seen == [b'a=1; b=2; c=3'], (
        f'{protocol} delivered {seen!r}; every protocol must deliver one joined cookie'
    )


@pytest.mark.parametrize(
    ('protocol', 'framing'),
    [
        ('h1', 'none'),
        ('h1', 'buffered'),
        ('h1', 'fixed'),
        ('h1', 'chunked'),
        ('h1', 'open'),
        ('h2', 'none'),
        ('h2', 'complete'),
        ('h2', 'open'),
    ],
)
@pytest.mark.parametrize('unread', [False, True], ids=['pending', 'unread'])
async def test_receive_reports_disconnect_once_the_response_is_complete(
    protocol: str, framing: str, unread: bool
) -> None:
    """Neither a pending nor a new receive needs a peer close or another byte."""
    entered = asyncio.Event()
    response_read = asyncio.Event()
    observed = asyncio.Event()
    seen = []
    body = b'' if framing == 'none' else b'x'

    async def app(scope, receive, send):
        if scope['path'] == '/next':
            await _respond(send, b'next')
            return
        entered.set()
        pending = None
        if not unread:
            if framing == 'open':
                assert await receive() == {
                    'type': 'http.request',
                    'body': body,
                    'more_body': True,
                }
            else:
                assert await read_http_request_body(receive) == body
            pending = receive()
        await _respond(send, b'ok')
        # A final send ends ASGI input even before the client reads the
        # response. Both a new call and an outstanding one must observe it.
        seen.append(await receive() if pending is None else await pending)
        await response_read.wait()
        seen.append(await receive())
        observed.set()

    async def check_receives():
        response_read.set()
        await asyncio.wait_for(observed.wait(), timeout=5)
        assert seen == [{'type': 'http.disconnect'}] * 2

    async with running_server(app, _config()) as server:
        port = server_port(server)
        if protocol == 'h1':
            reader, writer = await asyncio.open_connection('127.0.0.1', port)
            try:
                head = (b'POST' if body else b'GET') + b' / HTTP/1.1\r\nHost: x\r\n'
                if framing == 'chunked':
                    head += b'Transfer-Encoding: chunked\r\n'
                elif framing == 'open':
                    head += b'Content-Length: 2\r\n'
                elif body:
                    head += b'Content-Length: 1\r\n'
                writer.write(head + b'\r\n' + (body if framing == 'buffered' else b''))
                await writer.drain()
                if framing in ('fixed', 'chunked', 'open'):
                    await asyncio.wait_for(entered.wait(), timeout=5)
                    writer.write(
                        b'1\r\nx\r\n0\r\n\r\n' if framing == 'chunked' else body
                    )
                    await writer.drain()
                status, _, reply, _ = await read_http1_response(reader)
                assert (status, reply) == (200, b'ok')
                await check_receives()
                # The parser still drains the rest of an unfinished upload.
                if framing == 'open':
                    writer.write(b'y')
                writer.write(b'GET /next HTTP/1.1\r\nHost: x\r\n\r\n')
                await writer.drain()
                status, _, reply, _ = await read_http1_response(reader)
                assert (status, reply) == (200, b'next')
            finally:
                writer.close()
                await writer.wait_closed()
        else:
            reader, writer, conn, authority = await open_h2_connection(port=port)
            try:
                target = [(b':scheme', b'http'), (b':authority', authority)]
                conn.send_headers(
                    1,
                    [
                        (b':method', b'POST' if body else b'GET'),
                        *target,
                        (b':path', b'/'),
                    ],
                    end_stream=not body,
                )
                if body:
                    conn.send_data(1, body, end_stream=framing == 'complete')
                writer.write(conn.data_to_send())
                await writer.drain()
                status, reply, _ = await asyncio.wait_for(
                    read_h2_response(reader, writer, conn, 1), timeout=5
                )
                assert (status, reply) == (200, b'ok')
                await check_receives()
                conn.send_headers(
                    3,
                    [(b':method', b'GET'), *target, (b':path', b'/next')],
                    end_stream=True,
                )
                writer.write(conn.data_to_send())
                await writer.drain()
                status, reply, _ = await asyncio.wait_for(
                    read_h2_response(reader, writer, conn, 3), timeout=5
                )
                assert (status, reply) == (200, b'next')
            finally:
                writer.close()
                await writer.wait_closed()
