---
description: Public Python API reference for h2corn.
---

# API reference

[`run()`][h2corn.run] starts a standalone server. [`Server`][h2corn.Server]
embeds one worker in an existing event loop. Both use [`Config`][h2corn.Config].
Sending on a closed stream raises [`SendAfterCloseError`][h2corn.SendAfterCloseError].

| Page | Use it for |
| --- | --- |
| [Server entrypoints](server.md) | Start a standalone server, embed one in an event loop, or catch `SendAfterCloseError`. |
| [Config](config.md) | Server settings, path-specific limits, and option types. |
| [ASGI applications and aliases](applications.md) | Application, factory, and callback types in `h2corn.types`. |
| [Scopes and extensions](scopes.md) | Work with headers, state, protocol versions, and extension metadata. |
| [HTTP scope and messages](http.md) | Handle requests, responses, trailers, and file sending. |
| [WebSocket scope and messages](websockets.md) | Accept connections, exchange messages, and close sessions. |
| [Lifespan scope and messages](lifespan.md) | Handle application startup and shutdown. |

For per-option descriptions, defaults, environment variables, and CLI
flags, see the [Configuration reference](../configuration.md#option-index).
