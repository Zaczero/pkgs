---
description: Reference for Connection, Pool, PoolStats, ConnectionTarget and credential provider types.
---

# Connections and pools

Constructor options follow libpq names. [Connections](../guide/connections.md) and [Pools and PgBouncer](../guide/pools.md) explain how they interact.

For `prepare()`, `Row` is the [result type selected by `row`](queries.md). For query methods shared by both classes, see [`Executor`][gres.Executor].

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

::: gres.ConnectionSettings
    options:
      members: false

See [`Connection`][gres.Connection] for the available keywords and their defaults.

## Connection options

Use these `Literal` aliases when forwarding individual options. The values are ordinary strings.

::: gres.TargetSessionAttrs
    options:
      heading_level: 3

::: gres.LoadBalanceHosts
    options:
      heading_level: 3

::: gres.PoolMode
    options:
      heading_level: 3

::: gres.ProtocolVersion
    options:
      heading_level: 3

::: gres.SSLMode
    options:
      heading_level: 3

::: gres.SSLCertMode
    options:
      heading_level: 3

::: gres.SSLNegotiation
    options:
      heading_level: 3

::: gres.TLSVersion
    options:
      heading_level: 3

::: gres.ChannelBinding
    options:
      heading_level: 3

::: gres.GSSLib
    options:
      heading_level: 3

::: gres.ConnectionTarget

::: gres.PasswordProvider

::: gres.PasswordRequest

::: gres.PasswordMechanism

::: gres.KeyPasswordProvider

::: gres.KeyPasswordRequest

::: gres.OAuthProvider

::: gres.OAuthRequest

::: gres.OAuthDiscovery
