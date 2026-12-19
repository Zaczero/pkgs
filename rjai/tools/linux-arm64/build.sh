#!/usr/bin/env bash
# Run from rjai/ on Linux x86-64 with Ubuntu's GNU cross toolchain.
set -euo pipefail
archive=$(realpath "$1")
sha=$2
out=$3
[[ $(uname -m) == x86_64 && $sha =~ ^[0-9a-f]{64}$ ]]
printf '%s  %s\n' "$sha" "$archive" | sha256sum --check --strict
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tar -xJf "$archive" -C "$work"
jai="$work/rjai-$(<VERSION)/bin/jai"
mkdir "$out"
out=$(realpath "$out")
cp crates/jai_driver/tests/foreign_abi.{c,jai} tools/linux-ci/fixtures/runtime.jai tools/linux-arm64/worker.jai "$work/"
cd "$work"
aarch64-linux-gnu-gcc --version
aarch64-linux-gnu-gcc -c foreign_abi.c -o peer.o
aarch64-linux-gnu-ar rcs libpeer.a peer.o
for case in foreign_abi runtime worker; do
    "$jai" build "$case.jai" --quiet -target linux-arm64 -o "$out/$case"
    LC_ALL=C readelf --debug-dump=no-follow-links -Wh "$out/$case" | grep -F AArch64
    sha256sum "$out/$case"
done
