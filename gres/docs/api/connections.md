---
description: Reference for Connection, Pool, PoolStats, ConnectionTarget and credential provider types.
---

# Connections and pools

Constructor options follow libpq names. [Connections](../guide/connections.md) and [Pools and PgBouncer](../guide/pools.md) explain how they interact.

::: gres.Connection
    options:
      inherited_members:
        - listen
        - prepare

::: gres.Pool
    options:
      inherited_members:
        - listen

::: gres.PoolStats

::: gres.ConnectionTarget

::: gres.PasswordProvider

::: gres.PasswordRequest

::: gres.KeyPasswordProvider

::: gres.KeyPasswordRequest

::: gres.OAuthProvider

::: gres.OAuthRequest

::: gres.OAuthDiscovery
