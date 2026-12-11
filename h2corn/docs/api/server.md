---
description: Reference for h2corn.serve(), the Server class, and SendAfterCloseError.
---

# Server entrypoints

Use [`serve()`][h2corn.serve] to run a standalone server, or
[`Server`][h2corn.Server] to control one inside an existing event loop.
For startup, readiness, and shutdown examples, see [Embedding](../guide/embedding.md).

::: h2corn.serve

::: h2corn.Server
    options:
      members:
        - addresses
        - is_draining
        - serve
        - shutdown
        - wait_closed
        - wait_started

::: h2corn.SendAfterCloseError
