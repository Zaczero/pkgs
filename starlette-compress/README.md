# starlette-compress

[![PyPI - Python Version](https://shields.monicz.dev/pypi/pyversions/starlette-compress)](https://pypi.org/p/starlette-compress)

**starlette-compress** compresses [ASGI](https://asgi.readthedocs.io/) HTTP
responses with Zstandard, Brotli, or Gzip. Use it with
[Starlette](https://www.starlette.io), [FastAPI](https://fastapi.tiangolo.com/),
or another ASGI application on Python 3.11+.

Works with asyncio and [Trio](https://trio.readthedocs.io/), including
streaming responses and server-sent events.

## Installation

```sh
pip install starlette-compress
```

<a id="basic-usage"></a>

## Add the middleware

### Starlette

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette_compress import CompressMiddleware

async def homepage(request):
    return PlainTextResponse("Hello!" * 200)

app = Starlette(
    routes=[Route("/", homepage)],
    middleware=[Middleware(CompressMiddleware)],
)
```

Serve `app` with your ASGI server. Responses are compressed according to the
client's `Accept-Encoding` header.

### FastAPI

With FastAPI installed in the same environment, add the middleware to your app:

```py
from fastapi import FastAPI
from starlette_compress import CompressMiddleware

app = FastAPI()
app.add_middleware(CompressMiddleware)

@app.get("/")
async def homepage():
    return {"message": "Hello!" * 200}
```

<a id="advanced-usage"></a>

## Configure compression

### Changing minimum response size

For types outside `streaming_content_types`, the middleware skips compression
when a single body message is smaller than `minimum_size` bytes. If the first
body message has `more_body=True`, the middleware does not wait to reach the
threshold before compressing. Types in `streaming_content_types` (such as
`text/event-stream`) bypass the threshold even for a single body message.
Negative values raise `ValueError` at setup.
See the [constructor reference](starlette_compress/__init__.py) for defaults.

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette_compress import CompressMiddleware

middleware = [
    Middleware(CompressMiddleware, minimum_size=1000)
]
app = Starlette(middleware=middleware)
```

### Tuning compression levels

Adjust compression levels to trade compression work for output size. Supported
levels and defaults are in the [constructor reference](starlette_compress/__init__.py).
Enabled Zstandard levels, Brotli qualities, and Gzip levels outside their
documented ranges raise `ValueError` when the middleware is constructed.

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette_compress import CompressMiddleware

middleware = [
    Middleware(CompressMiddleware, zstd_level=6, brotli_quality=6, gzip_level=6)
]
app = Starlette(middleware=middleware)
```

### Supporting custom content types

Unknown content types are not compressed. Configure `content_types` per
middleware instance by deriving from `DEFAULT_CONTENT_TYPES`; see the
[default media types](starlette_compress/_utils.py). The active normalized sets
are inspectable via `middleware.content_types` and
`middleware.streaming_content_types`.

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette_compress import CompressMiddleware, DEFAULT_CONTENT_TYPES

custom_types = (DEFAULT_CONTENT_TYPES | {"application/my-custom-type"}) - {
    "application/json"
}
app = Starlette(
    middleware=[Middleware(CompressMiddleware, content_types=custom_types)]
)
```

### Server-sent events (SSE)

`text/event-stream` responses are compressed by default and bypass
`minimum_size`. The compressor flushes after each non-empty continuing ASGI body
message and finishes on the terminal message. It does not parse SSE frames:
two events in one message share one flush, and empty continuation messages are
skipped.

The middleware forwards `http.response.start` immediately so clients such as
`EventSource` can open before the first event, though the ASGI server may buffer
it until the first body. On pathsend-capable scopes, start is deferred to the
first body or pathsend message so a file send is never advertised as compressed.

To opt out of compressing `text/event-stream`:

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette_compress import CompressMiddleware, DEFAULT_CONTENT_TYPES

app = Starlette(
    middleware=[
        Middleware(
            CompressMiddleware,
            content_types=DEFAULT_CONTENT_TYPES - {"text/event-stream"},
        )
    ]
)
```

### Streaming NDJSON and JSON Lines

NDJSON and JSON Lines types are not registered by default. Opt in for compressed,
incremental line delivery via `streaming_content_types` (types passed here are
automatically included in `content_types`):

```py
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette_compress import (
    CompressMiddleware,
    DEFAULT_STREAMING_CONTENT_TYPES,
)

app = Starlette(
    middleware=[
        Middleware(
            CompressMiddleware,
            streaming_content_types=DEFAULT_STREAMING_CONTENT_TYPES
            | {"application/x-ndjson", "application/jsonl"},
        )
    ]
)
```

Flushing makes compressed bytes available from the codec; proxy and CDN
buffering remain separate.

### Dropping Accept-Encoding header

By default, starlette-compress leaves the request `Accept-Encoding` header intact. Set
`remove_accept_encoding=True` to remove it before calling downstream middleware/application.

<a id="negotiation-and-response-policy"></a>

## Response behavior

Enabled algorithms are selected in server priority order: Zstandard, Brotli,
then Gzip. A positive `q` makes a coding eligible; relative quality values do
not reorder that priority. For example, `zstd;q=0.1, gzip;q=1` selects Zstandard.
Non-positive or unparseable `q` values exclude a coding; `*` enables supported
codings except explicit exclusions. Multiple `Accept-Encoding` fields are
combined. No header, no eligible enabled coding, or `identity` alone uses the
identity path. This middleware falls back to identity rather than returning
406 when no enabled coding is eligible.

Only configured media types are eligible (parameters and case are ignored).
Missing or unknown types, informational responses, status 204/205/304,
`Content-Range`, and an existing non-identity `Content-Encoding` bypass
compression. A delayed-start response whose first body is terminal gets its
encoded `Content-Length`; streaming paths remove it. Eligible body responses
merge `Accept-Encoding` into `Vary`, including the identity path, except
ordinary bodies below threshold. Raw pathsend forwarding preserves the
original headers.

Ordinary streams have no per-message flush guarantee; include a type in
`streaming_content_types` for incremental delivery, as in the
[NDJSON and JSON Lines example](#streaming-ndjson-and-json-lines).
Omitted `more_body` means `False`. Media types are
normalized case-insensitively when the middleware is constructed.

`http.response.pathsend` is forwarded uncompressed when it is the first
content message. The identity path preserves zero-copy capability; an encoded
path removes `http.response.zerocopysend` from the downstream scope so raw
file bytes cannot be appended to an encoded response.

Middleware instances can be shared across event-loop threads. Codec errors
propagate to the application/server.

## Reference and Support

The [middleware reference](starlette_compress/__init__.py) lists
defaults and compression-level ranges. The
[default media-type definitions](starlette_compress/_utils.py) list the
built-in compressible and streaming types.

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
