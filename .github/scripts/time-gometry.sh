#!/bin/bash
set -eu
if [[ " $* " == *' --crate-name gometry '* && " $* " == *cdylib* ]]; then
  echo "Gometry final compiler: $(date -u)" >&2
  for arg in "$@"; do
    case "${arg#-C}" in lto*|codegen-units=*|opt-level=*|debuginfo=*|strip=*) echo "compiler setting $arg" >&2;; esac
  done
  exec /usr/bin/time -l "$@" -Ztime-passes
fi
exec "$@"
