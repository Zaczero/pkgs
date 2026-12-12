---
description: Install Gres from PyPI with uv or pip, add optional extras, and check the supported Python, PostgreSQL and platform versions.
---

# Installation

Install Gres from [PyPI](https://pypi.org/project/gres/). Gres uses `asyncio` and does not provide a synchronous client.

=== "uv"

    ```bash
    uv add gres
    ```

=== "pip"

    ```bash
    pip install gres
    ```

## Requirements

| Requirement | Detail |
| --- | --- |
| Python | Standard CPython 3.11+ or free-threaded CPython 3.14t+. |
| Prebuilt wheels | Linux (glibc and musl), macOS, and Windows on `x86-64-v2` and Arm64. |
| System libraries | The base driver does not require [libpq](https://www.postgresql.org/docs/current/libpq.html). Prebuilt wheels need no compiler. |

See [Compatibility](about/compatibility.md) for wheel families, PostgreSQL protocol support, and tested server versions.

## Optional extras

| Extra | Installs | Enables |
| --- | --- | --- |
| `postgis`{ .nowrap } | [gometry](https://gometry.monicz.dev/) | [Computational geometry and geography](guide/spatial.md). Exact EWKB transfer needs no extra. |
| `sqlalchemy`{ .nowrap } | [SQLAlchemy](https://www.sqlalchemy.org/) 2.1 with asyncio | The [`postgresql+gres` dialect](guide/sqlalchemy.md). |
| `opentelemetry`{ .nowrap } | [`opentelemetry-api`](https://opentelemetry.io/docs/languages/python/) | [Spans and metrics](guide/observability.md). |
| `kerberos`{ .nowrap } | `gssapi`, or `sspilib` on Windows | [Kerberos and SSPI authentication](guide/connections.md#kerberos-and-sspi). |

=== "uv"

    ```bash
    uv add 'gres[postgis,sqlalchemy]'
    ```

=== "pip"

    ```bash
    pip install 'gres[postgis,sqlalchemy]'
    ```

Arrow interchange uses [`arro3-core`](https://kylebarron.dev/arro3/latest/), which is always installed. PyArrow, Polars, and other Arrow libraries are optional and exchange data via the [Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).

## Verify

Check that Gres imports and print the installed version. This does not connect to a database.

=== "uv"

    ```bash
    uv run python -c "import gres; from importlib.metadata import version; print(version('gres'))"
    ```

=== "pip"

    ```bash
    python -c "import gres; from importlib.metadata import version; print(version('gres'))"
    ```

## Build from source

If no wheel matches your platform, install the build tools below and retry
your `uv` or `pip` command. On x86-64, source builds target the same
`x86-64-v2` CPU baseline as the wheels.

Install Rust nightly with rustup, a C/C++ toolchain, Make and CMake. On
Debian or Ubuntu, install `build-essential` and `cmake`. You don't need a
PostgreSQL installation or `libpq` to build the driver. In a fresh virtual
environment, request source for Gres only:

```bash
rustup toolchain install nightly --profile minimal
python -m pip install --no-binary=gres gres
```

If you install `gres[postgis]` and pip also builds gometry, you'll need Git
and the `sqlite3` command. See [gometry's build requirements](https://gometry.monicz.dev/installation/#build-from-source).

If Cargo reports that `profile-rustflags` requires nightly, prefix the pip
command with `RUSTUP_TOOLCHAIN=nightly`. This leaves your default Rust
toolchain unchanged.

## Next steps

- [Quickstart](quickstart.md): open a pool, run a transaction, and bulk-load rows.
- [Migrating](migrating.md): map existing asyncpg or Psycopg 3 calls to Gres.
