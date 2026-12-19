#!/usr/bin/env bash
set -euo pipefail

if ! command -v python3 >/dev/null 2>&1; then
    printf '%s\n' 'setup-aarch64: Python 3 is required' >&2
    exit 1
fi

tool_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
exec python3 "$tool_dir/setup-aarch64.py" "$@"
