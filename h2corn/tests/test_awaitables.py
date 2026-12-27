"""`receive()` and `send()` work wherever asyncio wants a coroutine.

ASGI only promises awaitables, but libraries pass these straight to
`create_task()` or `run_coroutine_threadsafe()`, which accept nothing else.
"""

import asyncio
from collections.abc import Awaitable, Callable

import pytest
from h2corn import Config

from tests._support import (
    HANG_BOUND,
    read_http1_response,
    running_server,
    server_port,
)

pytestmark = pytest.mark.asyncio

# A body sent with the request head is waiting when `receive()` is called; one
# sent afterwards is not. The server hands out a different object for each.
ARRIVALS = ['with-head', 'after-receive']


async def _exchange(
    arrival: str,
    scenario: Callable[..., Awaitable[None]],
) -> bytes:
    """Run `scenario` as the application for one POST and return the response."""
    called = asyncio.Event()
    failure: list[BaseException] = []

    async def app(scope, receive, send):
        assert scope['type'] == 'http'

        def receive_and_report():
            awaitable = receive()
            loop.call_soon_threadsafe(called.set)
            return awaitable

        loop = asyncio.get_running_loop()
        try:
            await scenario(receive_and_report, send)
        except BaseException as error:
            failure.append(error)
            raise

    config = Config(bind='127.0.0.1:0', lifespan='off')
    async with running_server(app, config) as server:
        reader, writer = await asyncio.open_connection('127.0.0.1', server_port(server))
        try:
            head = b'POST / HTTP/1.1\r\nhost: x\r\ncontent-length: 4\r\n\r\n'
            if arrival == 'with-head':
                writer.write(head + b'body')
            else:
                writer.write(head)
                await asyncio.wait_for(called.wait(), HANG_BOUND)
                writer.write(b'body')
            status, _, body, _ = await read_http1_response(reader)
        finally:
            writer.close()
            await writer.wait_closed()
    assert not failure, failure
    assert status == 200
    return body


async def _respond(send, body: bytes) -> None:
    await send({'type': 'http.response.start', 'status': 200, 'headers': []})
    await send({'type': 'http.response.body', 'body': body})


@pytest.mark.parametrize('arrival', ARRIVALS)
async def test_another_thread_can_drive_receive_and_send(arrival: str) -> None:
    async def scenario(receive, send):
        loop = asyncio.get_running_loop()

        def blocking_code():
            def run(coroutine):
                return asyncio.run_coroutine_threadsafe(coroutine, loop).result(5)

            awaitable = receive()
            assert asyncio.isfuture(awaitable) == (arrival == 'after-receive')
            body = run(awaitable)['body']
            run(send({'type': 'http.response.start', 'status': 200, 'headers': []}))
            run(send({'type': 'http.response.body', 'body': body}))

        await asyncio.to_thread(blocking_code)

    assert await _exchange(arrival, scenario) == b'body'


@pytest.mark.parametrize('arrival', ARRIVALS)
async def test_receive_and_send_can_be_tasks(arrival: str) -> None:
    async def scenario(receive, send):
        message = await asyncio.create_task(receive())
        start = {'type': 'http.response.start', 'status': 200, 'headers': []}
        await asyncio.create_task(send(start))
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(
                send({'type': 'http.response.body', 'body': message['body']})
            )

    assert await _exchange(arrival, scenario) == b'body'


async def test_task_cancelled_before_its_first_step_is_cancelled() -> None:
    async def scenario(receive, send):
        task = asyncio.create_task(receive())
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await _respond(send, b'ok')

    assert await _exchange('with-head', scenario) == b'ok'


async def test_cancelled_pending_receive_leaves_the_body_for_the_next() -> None:
    async def scenario(receive, send):
        task = asyncio.create_task(receive())
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        message = await asyncio.wait_for(receive(), 5)
        await _respond(send, message['body'])

    assert await _exchange('after-receive', scenario) == b'body'


async def test_throw_ends_a_ready_receive_but_not_the_shared_ready_send() -> None:
    async def scenario(receive, send):
        received = receive()
        with pytest.raises(ValueError, match='stop'):
            received.throw(ValueError('stop'))
        with pytest.raises(RuntimeError, match='already awaited'):
            await received

        sent = send({'type': 'http.response.start', 'status': 200, 'headers': []})
        with pytest.raises(ValueError, match='stop'):
            sent.throw(ValueError('stop'))
        await sent
        await send({'type': 'http.response.body', 'body': b'ok'})

    assert await _exchange('with-head', scenario) == b'ok'
