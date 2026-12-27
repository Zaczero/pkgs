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
import sys
import weakref

import anyio
import pytest
from h2corn import Config

from tests._support import (
    HANG_BOUND,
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


async def _streaming_exchange(port: int, body: bytes, ready: asyncio.Event):
    """Keep the upload open until the app reaches the receive under test."""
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
        await ready.wait()
        conn.send_data(stream_id, body, end_stream=True)
        writer.write(conn.data_to_send())
        await writer.drain()
        return await read_h2_response(reader, writer, conn, stream_id)
    finally:
        writer.close()
        await writer.wait_closed()


async def test_buffered_request_uses_the_loops_schedule() -> None:
    order = []

    async def respond(send):
        task = asyncio.current_task()
        assert task is not None
        order.append(task.get_name())
        await _respond(send, b'ok')
        order.append('finished')

    def app(scope, receive, send):
        # A non-eager task would enqueue its first step behind this callback.
        asyncio.get_running_loop().call_soon(order.append, 'callback')
        return respond(send)

    async with running_server(app, _config()) as server:
        assert await h2_request(port=server_port(server)) == (200, b'ok')
    loop = asyncio.get_running_loop()
    if (
        sys.version_info >= (3, 14)
        and type(loop).create_task is asyncio.BaseEventLoop.create_task
    ):
        assert order == ['h2corn.request', 'finished', 'callback']
    else:
        assert order == ['callback', 'h2corn.request', 'finished']


async def test_current_task_identity_and_name_across_suspension() -> None:
    seen: dict[str, object] = {}
    ready = asyncio.Event()

    async def app(scope, receive, send):
        task_before = asyncio.current_task()
        assert task_before is not None
        seen['initial_name'] = task_before.get_name()
        ready.set()
        message = await receive()  # suspends: body arrives later
        seen['same'] = asyncio.current_task() is task_before
        seen['name'] = task_before.get_name()
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, body, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'payload', ready),
            timeout=5,
        )
    assert status == 200 and body == b'ok'
    assert seen['same'] is True
    assert seen['initial_name'] == seen['name'] == 'h2corn.request'
    assert seen['body'] == b'payload'


async def test_sync_asgi_contextvars_pass_to_own_task_only() -> None:
    seen: list[str] = []

    async def respond(send):
        await asyncio.sleep(0)
        await _respond(send, _VAR.get().encode())

    def app(scope, receive, send):
        seen.append(_VAR.get())
        _VAR.set(scope['path'])
        if scope['path'] == '/error':
            raise ValueError('synchronous application failure')
        return respond(send)

    async with running_server(app, _config()) as server:
        port = server_port(server)
        assert await h2_request(port=port, path='/first') == (200, b'/first')
        status, _ = await h2_request(port=port, path='/error')
        assert status == 500
        assert await h2_request(port=port, path='/last') == (200, b'/last')

    assert seen == ['unset', 'unset', 'unset']


async def test_contextvars_survive_duck_future_suspension() -> None:
    seen: dict[str, str] = {}
    ready = asyncio.Event()

    async def app(scope, receive, send):
        _VAR.set('inside-request')
        ready.set()
        await receive()
        seen['after_await'] = _VAR.get()
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'x', ready),
            timeout=5,
        )
    assert status == 200
    assert seen['after_await'] == 'inside-request'


async def test_wait_for_receive_timeout_does_not_lose_body() -> None:
    seen: dict[str, bytes] = {}
    ready = asyncio.Event()

    async def app(scope, receive, send):
        # First receive() times out and cancels the duck future; the body
        # arriving afterwards must be observed by the next receive().
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(receive(), timeout=0.05)
        ready.set()
        message = await receive()
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'late-body', ready),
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
    ready = asyncio.Event()

    async def app(scope, receive, send):
        ready.set()
        message, _ = await asyncio.gather(receive(), asyncio.sleep(0.01))
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'gathered', ready),
            timeout=5,
        )
    assert status == 200
    assert seen['body'] == b'gathered'


async def test_anyio_cancellation_scope_and_task_group() -> None:
    seen: dict[str, object] = {}
    ready = asyncio.Event()

    async def app(scope, receive, send):
        with anyio.move_on_after(0.05) as scope_:
            await receive()
        seen['timed_out'] = scope_.cancelled_caught
        message = None
        async with anyio.create_task_group() as tg:
            tg.start_soon(anyio.sleep, 0.01)
            ready.set()
            message = await receive()
        assert message is not None
        seen['body'] = message.get('body', b'')
        await _respond(send, b'ok')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'anyio-body', ready),
            timeout=5,
        )
    assert status == 200
    assert seen['timed_out'] is True
    assert seen['body'] == b'anyio-body'


async def test_concurrent_streams_resolve_without_reentrancy_errors() -> None:
    """Multiple suspended app tasks resolved in the same pump batch must not
    trip the `_enter_task` guard (would surface as 500s/RuntimeErrors).
    """
    count = 8
    waiting = 0
    ready = asyncio.Event()

    async def app(scope, receive, send):
        nonlocal waiting
        waiting += 1
        if waiting == count:
            ready.set()
        message = await receive()
        await _respond(send, message.get('body', b''))

    config = _config()
    async with running_server(app, config) as server:
        results = await asyncio.wait_for(
            asyncio.gather(*[
                _streaming_exchange(server_port(server), f'req-{i}'.encode(), ready)
                for i in range(count)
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


async def test_http_scope_mutation_is_request_local() -> None:
    """Streams get their own mutable scope data but share read-only parameters."""
    scopes = []
    resource = object()

    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            await receive()
            scope['state']['resource'] = resource
            await send({'type': 'lifespan.startup.complete'})
            await receive()
            await send({'type': 'lifespan.shutdown.complete'})
            return
        if not scopes:
            scope['asgi']['version'] = 'changed'
            del scope['state']['resource']
            scope['headers'].append((b'x-private', b'first'))
            scope['extensions']['application.private'] = {}
            scope['extensions']['h2corn._http.v1']['private'] = True
        scopes.append(scope)
        await _respond(send, b'ok')

    config = Config(bind='127.0.0.1:0', lifespan='on')
    async with running_server(app, config) as server:
        reader, writer, conn, authority = await open_h2_connection(
            port=server_port(server)
        )
        try:
            for extra in ([(b'te', b'trailers')], []):
                stream_id = conn.get_next_available_stream_id()
                headers = [
                    (b':method', b'GET'),
                    (b':scheme', b'http'),
                    (b':authority', authority),
                    (b':path', b'/'),
                    *extra,
                ]
                conn.send_headers(stream_id, headers, end_stream=True)
                writer.write(conn.data_to_send())
                await writer.drain()
                response = await read_h2_response(reader, writer, conn, stream_id)
                assert response == (200, b'ok', [])
        finally:
            writer.close()
            await writer.wait_closed()

    first, second = scopes
    assert first['asgi']['version'] == 'changed'
    assert second['asgi']['version'] == '3.0'
    assert second['state']['resource'] is resource
    assert (b'x-private', b'first') in first['headers']
    assert (b'x-private', b'first') not in second['headers']
    one, two = first['extensions'], second['extensions']
    assert 'application.private' not in two
    assert 'http.response.trailers' in one
    assert 'http.response.trailers' not in two
    assert 'tls' not in one
    assert 'tls' not in two
    a, b = one['h2corn._http.v1'], two['h2corn._http.v1']
    assert 'private' not in b
    assert a['disable_cancellation'] is not b['disable_cancellation']
    for name in ('http.response.pathsend', 'h2corn.http.bytespan'):
        assert one[name] is two[name]
        with pytest.raises(TypeError):
            one[name]['private'] = True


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


@pytest.mark.parametrize('protocol', ['h1', 'h2', 'h2-reset', 'h1-buffered'])
async def test_peer_disconnect_reaches_queued_receive_before_app_cancellation(
    protocol: str,
) -> None:
    queued = asyncio.Event()
    finished = asyncio.Event()
    observed = []

    async def app(scope, receive, send):
        if protocol == 'h1-buffered':
            body = receive._take_buffered(0)
            assert type(body) is bytes
            assert body == b''
            assert receive._take_buffered(0) is None
        else:
            assert await read_http_request_body(receive) == b'x'
        first = receive()  # Keep this waiter alive, but await the second directly.
        second = receive()
        assert not first.done() and not second.done()
        # The client is on the same loop: it cannot close the connection until
        # this task suspends on the pending second receive.
        queued.set()
        try:
            observed.append(await second)
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            observed.append('cancelled')
            raise
        finally:
            finished.set()

    async with running_server(app, _config()) as server:
        port = server_port(server)
        async with asyncio.timeout(HANG_BOUND):
            if protocol in ('h1', 'h1-buffered'):
                _, writer = await asyncio.open_connection('127.0.0.1', port)
                h2 = None
            else:
                _, writer, conn, authority = await open_h2_connection(port=port)
                h2 = conn, authority
            try:
                if h2 is not None:
                    conn, authority = h2
                    # End the body on DATA, not HEADERS, to select streamed input.
                    conn.send_headers(
                        1,
                        [
                            (b':method', b'POST'),
                            (b':scheme', b'http'),
                            (b':authority', authority),
                            (b':path', b'/'),
                        ],
                    )
                    conn.send_data(1, b'x', end_stream=True)
                    writer.write(conn.data_to_send())
                elif protocol == 'h1-buffered':
                    writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
                else:
                    # Chunked input cannot use the buffered fixed-body path.
                    writer.write(
                        b'POST / HTTP/1.1\r\nHost: localhost\r\n'
                        b'Transfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n'
                    )
                await writer.drain()
                await queued.wait()
                if protocol == 'h2-reset':
                    assert h2 is not None
                    conn, _ = h2
                    conn.reset_stream(1)
                    writer.write(conn.data_to_send())
                    await writer.drain()
                    await finished.wait()
            finally:
                writer.close()
            await writer.wait_closed()
            await finished.wait()
        assert observed == [{'type': 'http.disconnect'}, 'cancelled']


async def test_app_exception_after_cancelled_receive_yields_500() -> None:
    ready = asyncio.Event()

    async def app(scope, receive, send):
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(receive(), timeout=0.05)
        ready.set()
        raise RuntimeError('boom after cancellation')

    config = _config()
    async with running_server(app, config) as server:
        status, _, _ = await asyncio.wait_for(
            _streaming_exchange(server_port(server), b'x', ready),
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
    cancelled = []

    async def app(scope, receive, send):
        if scope['path'] == '/checkpoint':
            await _respond(send, b'checkpoint')
            return
        assert await read_http_request_body(receive) == body
        pending = receive()
        # Drive the same server and pump through another complete request
        # while this peer stays connected and its response hasn't started.
        assert await h2_request(port=server_port(server), path='/checkpoint') == (
            200,
            b'checkpoint',
        )
        # Only an unresolved receive can still be cancelled. Completion
        # after the final send is checked separately on a live connection.
        cancelled.append(pending.cancel())
        await _respond(send, b'')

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

    assert cancelled == [True], 'receive completed at body EOF before response'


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


@pytest.mark.parametrize('protocol', ['h1', 'h2'])
@pytest.mark.parametrize('shutdown', [False, True])
async def test_disable_disconnect_cancellation(protocol: str, shutdown: bool) -> None:
    from h2corn import SendAfterCloseError

    started = asyncio.Event()
    disconnected = asyncio.Event()
    finish = asyncio.Event()
    outcome = []
    controls = []

    async def mounted(scope):
        disable = scope['extensions']['h2corn._http.v1']['disable_cancellation']
        controls.append(disable)
        disable()
        disable()

    async def app(scope, receive, send):
        await read_http_request_body(receive)
        # A mount or middleware can use a separate task and a copy of the scope.
        await asyncio.create_task(mounted(scope.copy()))
        started.set()
        try:
            assert (await receive())['type'] == 'http.disconnect'
            disconnected.set()
            await finish.wait()
            with pytest.raises(SendAfterCloseError):
                await _respond(send, b'closed')
            outcome.append('finished')
        except asyncio.CancelledError:
            outcome.append('cancelled')
            raise

    config = Config(bind='127.0.0.1:0', lifespan='off', timeout_graceful_shutdown=0.15)
    async with asyncio.timeout(5), running_server(app, config) as server:
        port = server_port(server)
        conn = None
        if protocol == 'h1':
            _, writer = await asyncio.open_connection('127.0.0.1', port)
            writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
        else:
            _, writer, conn, authority = await open_h2_connection(port=port)
            conn.send_headers(
                1,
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
        await started.wait()
        if conn is not None:
            conn.reset_stream(1, error_code=8)
            writer.write(conn.data_to_send())
            await writer.drain()
        else:
            writer.close()
        await disconnected.wait()
        await asyncio.sleep(0.025)
        assert not outcome
        if not shutdown:
            finish.set()
        writer.close()
        await writer.wait_closed()
    assert outcome == ['cancelled' if shutdown else 'finished']
    # Keeping the capability must not retain admission or the server.
    controls[0]()
