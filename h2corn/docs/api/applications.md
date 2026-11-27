---
description: ASGI application aliases, callables, and message unions exported by h2corn.types.
---

# ASGI applications and aliases

These aliases in `h2corn.types` describe the callable boundary between an ASGI
application and h2corn. [`Application`][h2corn.types.Application] accepts
either the precise [`ASGIApp`][h2corn.types.ASGIApp] contract or the broader
mutable-mapping annotations used by framework applications.

::: h2corn.types.ASGIApp
    options:
      show_signature: false

::: h2corn.types.FrameworkASGIApp
    options:
      show_signature: false

::: h2corn.types.Application

::: h2corn.types.ApplicationFactory
    options:
      show_signature: false

::: h2corn.types.Receive
    options:
      show_signature: false

::: h2corn.types.Send
    options:
      show_signature: false

::: h2corn.types.Scope
    options:
      show_signature: false

::: h2corn.types.ReceiveMessage
    options:
      show_signature: false

::: h2corn.types.SendMessage
    options:
      show_signature: false

::: h2corn.types.Message
    options:
      show_signature: false
