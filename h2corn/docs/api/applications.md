---
description: ASGI application aliases, callables, and message unions exported by h2corn.types.
---

# ASGI applications and aliases

Use the aliases in `h2corn.types` to annotate an ASGI application, factory, or
message handler. [`Application`][h2corn.types.Application] covers both
[`ASGIApp`][h2corn.types.ASGIApp], which names the exact scope and message types,
and the broader mutable-mapping annotations used by web frameworks.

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
