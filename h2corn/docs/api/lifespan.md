---
description: ASGI startup and shutdown events in h2corn.types.
---

# Lifespan scope and messages

With lifespan enabled, each event loop runs its own lifespan. Requests on that loop receive a
shallow copy of the state set during startup.

::: h2corn.types.LifespanScope
    options:
      show_signature: false

::: h2corn.types.LifespanStartup
    options:
      show_signature: false

::: h2corn.types.LifespanHTTPStatic
    options:
      show_signature: false

::: h2corn.types.StaticResponseEntry
    options:
      show_signature: false

::: h2corn.types.LifespanShutdown
    options:
      show_signature: false

::: h2corn.types.LifespanStartupComplete
    options:
      show_signature: false

::: h2corn.types.LifespanStartupFailed
    options:
      show_signature: false

::: h2corn.types.LifespanShutdownComplete
    options:
      show_signature: false

::: h2corn.types.LifespanShutdownFailed
    options:
      show_signature: false
