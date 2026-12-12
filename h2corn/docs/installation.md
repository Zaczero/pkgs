---
description: Install h2corn with uv or pip, add the optional uvloop extra, or build from source.
---

# Installation

Install h2corn from [PyPI](https://pypi.org/project/h2corn/):

=== "uv"

    ```bash
    uv add h2corn
    ```

=== "pip"

    ```bash
    pip install h2corn
    ```

## Requirements

| Requirement | Detail |
| --- | --- |
| Python | CPython 3.11+ (standard) or 3.14t+ (free-threaded). |
| Prebuilt wheels | Linux (glibc and musl), macOS, and Windows on `x86-64-v2` or Arm64. |

See [Compatibility](about/compatibility.md) for wheel tags and platform restrictions.

## Optional `uvloop` extra

[`--loop auto`](configuration.md#option-loop) uses [uvloop](https://github.com/MagicStack/uvloop) when installed and falls back to `asyncio`:

=== "uv"

    ```bash
    uv add "h2corn[uvloop]"
    ```

=== "pip"

    ```bash
    pip install "h2corn[uvloop]"
    ```

On Windows, `--loop auto` always uses `asyncio`. On other platforms, the
extra requires `uvloop`. If there's no matching `uvloop` wheel and you don't
want to compile it, install `h2corn` without the extra.

## Verify

Print the installed version:

```bash
h2corn --version
```

## Build from source

If no wheel matches your platform, install the build tools below and retry
your `uv` or `pip` command. On x86-64, source builds target the same
`x86-64-v2` CPU baseline as the wheels.

Install Rust nightly with rustup, a C/C++ toolchain, Make and CMake. On
Debian or Ubuntu, install `build-essential` and `cmake`. In a fresh
virtual environment, request source for h2corn only:

```bash
rustup toolchain install nightly --profile minimal
python -m pip install --no-binary=h2corn h2corn
```

## Next steps

Continue to [Quickstart](quickstart.md) to run an ASGI application, or see
[Migrating to h2corn](migrating.md) if you already run an ASGI server.
