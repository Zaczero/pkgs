---
description: Reference for Connection, Pool, SyncConnection, SyncPool, ConnectionConfig, PoolStats, ConnectionTarget and credential provider types.
---

# Connections and pools

Constructor options follow libpq names. [Connections](../guide/connections.md) and [Pools and PgBouncer](../guide/pools.md) explain how they interact.

For `prepare()`, `Row` is the [result type selected by `row`](queries.md). For query methods shared by connections and pools, see [`Executor`][gres.Executor] or [`SyncExecutor`][gres.SyncExecutor].

`Pool` and `SyncPool` forward `**settings` to `Connection` and `SyncConnection`, respectively, except for `sequential`. See [session setup](../guide/pools.md#set-up-each-session) for when each pool calls `configure`.

::: gres.Connection
    options:
      inherited_members:
        - listen
        - prepare

::: gres.Pool
    options:
      inherited_members:
        - listen

::: gres.SyncConnection
    options:
      inherited_members:
        - listen
        - prepare

::: gres.SyncPool
    options:
      inherited_members:
        - listen

::: gres.PoolStats

::: gres.ConnectionConfig
    options:
      members:
        - replace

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

## Credential providers

`Result` is the callback's return type. For example, a password provider can return `str` or `Awaitable[str]` for `Connection` and `Pool`, but must return `str` for `SyncConnection` and `SyncPool`. See [credential providers](../guide/connections.md#credential-providers).

::: gres.PasswordProvider
    options:
      heading_level: 3

::: gres.PasswordRequest
    options:
      heading_level: 3

::: gres.PasswordMechanism
    options:
      heading_level: 3

::: gres.KeyPasswordProvider
    options:
      heading_level: 3

::: gres.KeyPasswordRequest
    options:
      heading_level: 3

::: gres.OAuthProvider
    options:
      heading_level: 3

::: gres.OAuthRequest
    options:
      heading_level: 3

::: gres.OAuthDiscovery
    options:
      heading_level: 3
