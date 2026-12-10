---
description: Supported Python runtimes, wheel coverage, public API boundary, and release policy.
---

# Compatibility

Check which Python runtimes and platforms can install h2corn from a wheel.

## Python and wheels

| Distribution | Coverage |
| --- | --- |
| Interpreter-specific wheels | Standard CPython 3.11–3.15 and free-threaded CPython 3.14–3.15. |
| Stable-ABI wheels | One wheel per platform for standard and free-threaded CPython 3.15+, tagged `abi3` and `abi3t`. |

## Platforms

Prebuilt wheels cover Linux (glibc 2.28+ or musl 1.2+), macOS 11+, and Windows
on `x86-64-v2` and Arm64. Multi-worker supervision, rolling reload, and Unix
sockets require POSIX; Windows runs one worker in-process. See [Installation](../installation.md).

## Versioning and public surface {#release-policy}

Public APIs are the symbols exported in `h2corn.__all__` and `h2corn.types.__all__`, CLI flags, `H2CORN_*` environment variables, TOML keys, and documented JSON log event/field names. Modules and attributes prefixed with `_` (such as `h2corn._*`) are private and may change in any release.

- Patch releases preserve documented behavior except for bug and security fixes.
- Minor releases may add APIs and options.
- Breaking changes ship in major releases.
