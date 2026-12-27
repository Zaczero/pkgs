---
description: Install h2corn with uv or pip, add the optional uvloop extra, or build from source.
---

# Installation

Install h2corn from [PyPI](https://pypi.org/project/h2corn/):

=== "uv"

    In your project directory:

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

On Windows, `--loop auto` always uses `asyncio`. On other platforms,
the extra requires `uvloop`. Omit it to avoid compiling `uvloop` if no wheel matches.

## Verify

=== "uv"

    ```bash
    uv run h2corn --version
    ```

=== "pip"

    ```bash
    h2corn --version
    ```

Commands that start with `h2corn` or `python` assume your environment is active.
In a uv project, you can prefix them with `uv run` instead.

## Build from source

If no wheel matches your platform, install the build tools below and retry
your `uv` or `pip` command. On x86-64, source builds target the same
`x86-64-v2` CPU baseline as the wheels.

Install Rust nightly with rustup, a C/C++ toolchain, Make and CMake. On
Debian or Ubuntu, install `build-essential` and `cmake`. On Windows, install
MSVC and the Windows SDK. On Windows Arm64, add `clang-cl` by selecting
**C++ Clang Compiler for Windows** in Visual Studio Build Tools.

In a fresh virtual environment, request source for h2corn only:

```bash
rustup toolchain install nightly --profile minimal
pip install --no-binary=h2corn h2corn
```

## Next steps

Run an ASGI app with the [Quickstart](quickstart.md) or [migrate from another server](migrating.md).
