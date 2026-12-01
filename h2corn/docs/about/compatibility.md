---
description: Supported Python runtimes, wheel coverage, public API boundary, and upgrade policy.
---

# Compatibility

h2corn supports standard CPython 3.11+ and free-threaded CPython 3.14t+. Interpreter-specific wheels are published for supported standard and free-threaded builds, alongside `abi3` / `abi3t` stable-ABI wheels from CPython 3.15/3.15t. Prebuilt wheels cover Linux (`x86-64-v2` and AArch64), macOS, and Windows; see [Installation](../installation.md).

## Public surface and upgrading {#upgrading}

Public APIs are the symbols exported in `h2corn.__all__` and `h2corn.types.__all__`, CLI flags, `H2CORN_*` environment variables, TOML keys, and documented JSON log event/field names. Modules and attributes prefixed with `_` (such as `h2corn._*`) are private and may change in any release.

- Patch releases preserve documented behavior except for bug and security fixes.
- Minor releases may add APIs and options.
- Breaking changes wait for a major release, normally preceded by a deprecation warning naming the replacement.

Unknown `H2CORN_*` environment variables are rejected so misspelled or removed settings cannot silently fall back to defaults. [`Config`][h2corn.Config] and [`RequestPolicy`][h2corn.RequestPolicy] support pickle by field name across newer releases (unpickle only from trusted sources).

Upgrade the package completely and restart the supervisor; `SIGHUP` reloads application code only (see [What `SIGHUP` reloads](../guide/operations.md#what-sighup-reloads)).
