import asyncio
import http.client

from h2corn import Config, Server
from h2corn.types import Receive, Scope, Send


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    assert scope['type'] == 'http'
    await send({'type': 'http.response.start', 'status': 200, 'headers': []})
    await send({'type': 'http.response.body', 'body': b'Hello, world!'})


def fetch(address: str) -> tuple[int, bytes]:
    connection = http.client.HTTPConnection(address, timeout=5)
    try:
        connection.request('GET', '/')
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


async def main() -> None:
    server = Server(
        app,
        Config(bind=('127.0.0.1:0',), access_log=False, lifespan='off'),
    )
    serving = asyncio.create_task(server.serve())
    try:
        await server.wait_started()
        # Keep the event loop free to serve the synchronous client's request.
        status, body = await asyncio.to_thread(fetch, server.addresses[0])
        assert status == 200
        assert body == b'Hello, world!'
        print(f'embedded request: {status}')
    finally:
        server.shutdown()
        await serving


asyncio.run(main())
