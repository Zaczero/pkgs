#!/usr/bin/env bash
# Run natively without the compiler, source tree, or cross sysroot.
set -euo pipefail
[[ $(uname -m) == aarch64 ]]
cd "$1"
check() {
    chmod +x "$1"
    sha256sum "$1"
    timeout 30 "./$1" | diff -u <(printf '%s\n' "$2") -
    echo "$1 passed"
}
check foreign_abi 'C ABI ok'
check runtime 'runtime memory64 ok'
check worker 'worker 19'
