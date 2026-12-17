---
description: ASGI HTTP requests, response bodies, file transfers, early hints, and trailers in h2corn.types.
---

# HTTP scope and messages

In `h2corn.types`, `HTTPRequest` represents one chunk of the request body.
Read until `more_body` is false or absent, not until `body` is empty.

::: h2corn.types.HTTPScope
    options:
      show_signature: false

::: h2corn.types.HTTPRequest
    options:
      show_signature: false

::: h2corn.types.HTTPDisconnect
    options:
      show_signature: false

::: h2corn.types.HTTPResponseStart
    options:
      show_signature: false

::: h2corn.types.HTTPResponseBody
    options:
      show_signature: false

::: h2corn.types.HTTPResponseByteSpan
    options:
      show_signature: false

::: h2corn.types.HTTPResponseTrailers
    options:
      show_signature: false

::: h2corn.types.HTTPResponsePathsend
    options:
      show_signature: false

::: h2corn.types.SupportsFileno
    options:
      show_signature: false

::: h2corn.types.HTTPResponseZeroCopySend
    options:
      show_signature: false

::: h2corn.types.HTTPResponseEarlyHint
    options:
      show_signature: false
