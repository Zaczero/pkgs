---
description: Install h2corn with uv or pip, add the optional uvloop extra, or build from source.
---

# Installation

## Requirements

- **Python**: CPython 3.11+ (standard builds) or CPython 3.14t+ (free-threaded builds).
- **Platforms**: prebuilt wheels for Linux (`x86-64-v2` and AArch64), macOS, and Windows. Multi-worker supervision, rolling reload, and Unix sockets require POSIX; Windows runs a single worker in-process.
- See [Compatibility](about/compatibility.md) for wheel families and upgrade policy.

## Install

=== "uv"

    ```bash
    uv add h2corn
    ```

=== "pip"

    ```bash
    pip install h2corn
    ```

Verify the CLI:

```bash
h2corn --version
```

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

Windows and free-threaded builds without a `uvloop` wheel fall back to `asyncio` automatically under `--loop auto`.

## Building from source

Installing from the source distribution (or on CPUs older than `x86-64-v2`) requires a Rust toolchain:

```bash
pip install --no-binary h2corn h2corn
```

## Next steps

Continue to [Quickstart](quickstart.md) to run an ASGI application over HTTP/1.1 and HTTP/2.
