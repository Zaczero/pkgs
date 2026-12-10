---
description: Reference for Config, RequestPolicy, construction helpers, and option literal types.
---

# Config

Use [`Config`][h2corn.Config] to configure the server and
[`RequestPolicy`][h2corn.RequestPolicy] for path-specific limits.
Constructor options are keyword-only. The
[Configuration reference](../configuration.md) lists their types, defaults,
CLI flags, environment variables, TOML keys, and precedence. Option literal
types are exported from `h2corn.types`.

`Config` and `RequestPolicy` support pickling within the same release.
Only unpickle data from trusted sources.

::: h2corn.Config
    options:
      merge_init_into_class: false
      members:
        - from_env
        - from_mapping
        - from_toml

::: h2corn.RequestPolicy

::: h2corn.types.ProxyProtocolMode
    options:
      show_signature: false

::: h2corn.types.LifespanMode
    options:
      show_signature: false

::: h2corn.types.ClientCertMode
    options:
      show_signature: false

::: h2corn.types.ForwardedField
    options:
      show_signature: false

::: h2corn.types.LoopImpl
    options:
      show_signature: false

::: h2corn.types.ServerHeaderMode
    options:
      show_signature: false

::: h2corn.types.LogFormat
    options:
      show_signature: false
