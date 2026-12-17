---
description: ASGI application aliases, callables, and message unions exported by h2corn.types.
---

# ASGI applications and aliases

[`Application`][h2corn.types.Application] accepts two callback signatures:
[`ASGIApp`][h2corn.types.ASGIApp] uses the precise scope and message types
in `h2corn.types`; framework callbacks can use mutable mappings instead.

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
