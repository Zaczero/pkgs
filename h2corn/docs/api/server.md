---
description: Reference for h2corn.run(), the Server class, and SendAfterCloseError.
---

# Server entrypoints

[`run()`][h2corn.run] starts a standalone server. [`Server`][h2corn.Server]
embeds one worker in an existing event loop. Pass either an ASGI application
(`app`) or a zero-argument constructor (`factory=`), not both.
Only `run()` accepts [import strings](../guide/operations.md#what-sighup-reloads).
For startup, readiness, and shutdown examples, see [Embedding](../guide/embedding.md).

::: h2corn.run

::: h2corn.Server
    options:
      members:
        - app
        - factory
        - addresses
        - is_draining
        - serve
        - shutdown
        - wait_closed
        - wait_started

::: h2corn.SendAfterCloseError
