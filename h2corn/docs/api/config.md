---
description: Reference for Config, RequestPolicy, construction helpers, and option literal types.
---

# Config

[`Config`][h2corn.Config] sets server defaults.
[`RequestPolicy`][h2corn.RequestPolicy] overrides limits by path.
Constructor options are keyword-only. The
[Configuration reference](../configuration.md) lists their types, defaults,
CLI flags, environment variables, TOML keys, and precedence. Option literal
types are exported from `h2corn.types`.

Use [`Config.load()`][h2corn.Config.load] in a Python entrypoint to apply
the same TOML file and environment overrides as the CLI. For a configuration
that reads only one source, choose `from_toml`, `from_env` or `from_mapping`.

## Listeners

`bind` accepts one address or an iterable. `Config.bind` is always a tuple.
Port `0` requests a free port; read [`Server.addresses`][h2corn.Server.addresses]
after startup for the actual addresses.

```python
from dataclasses import replace
from h2corn import Config

config = Config(bind='[::1]:8000', workers=2)
local = config.with_tcp(port=0)  # keeps ::1 and both workers
dual = replace(config, bind=('127.0.0.1:0', '[::1]:0'))
```

[`with_tcp()`][h2corn.Config.with_tcp] requires exactly one TCP listener,
as do `host` and `port` overrides in TOML, mappings, the environment and
the CLI. For multiple listeners, Unix sockets, inherited descriptors or
changes to other settings, use `replace`.

## API

`Config` and `RequestPolicy` support pickling within the same release.
Only unpickle data from trusted sources.

::: h2corn.Config
    options:
      merge_init_into_class: false
      members:
        - with_tcp
        - load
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
