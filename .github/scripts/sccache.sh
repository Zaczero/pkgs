#!/bin/sh
# cc-rs detects a compiler cache by wrapper stem. Keep forwarding native
# builds to sccache; the final extension must consume this job's object.
set -eu
case "${CARGO_CRATE_NAME:-}:${CARGO_PRIMARY_PACKAGE:-}" in
  pyo3_ffi:*|*:1)
    case " $* " in
      *' --crate-type cdylib '*|*' --crate-type staticlib '*|*' --crate-name pyo3_ffi '*)
        exec "$APPLE_PYTHON" -I "$GITHUB_WORKSPACE/.github/scripts/apple_rust.py" rustc "$@" ;;
    esac ;;
esac
if [ -n "${SCCACHE_PATH:-}" ]; then exec "$SCCACHE_PATH" "$@"; fi
exec "$@"
