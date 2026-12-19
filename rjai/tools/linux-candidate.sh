#!/usr/bin/env bash
# Export only the qualified Jammy archive and public metadata. Link maps
# stay on the ephemeral runner.
set -euo pipefail
[[ $(git -C source rev-parse HEAD) == "$SOURCE_SHA" && $SOURCE_SHA == "$GITHUB_SHA" ]]
case $ARCH in
x64)
    machine=x86_64
    extra=(gcc-aarch64-linux-gnu libc6-dev-arm64-cross qemu-user gdb bubblewrap patchelf xxhash)
    targets=(--target aarch64-unknown-linux-gnu)
    ;;
arm64)
    machine=aarch64
    extra=()
    targets=()
    ;;
*) exit 2 ;;
esac
[[ $(uname -sm) == "Linux $machine" && $(getconf GNU_LIBC_VERSION) == 'glibc 2.35' ]]
sudo apt-get update
sudo apt-get install -y --no-install-recommends build-essential cmake zstd zlib1g-dev libzstd-dev "${extra[@]}"
if [[ $ARCH == x64 ]]; then
    command -v aarch64-linux-gnu-gcc
    command -v qemu-aarch64
fi
handoff=$PWD/candidate
work=$(mktemp -d /tmp/rjai.XXXXXXXX)
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT
mkdir "$work/src"
SOURCE_DATE_EPOCH=$(git -C source log -1 --format=%ct)
export SOURCE_DATE_EPOCH
git -C source archive "$SOURCE_SHA:rjai" | tar -xf - -C "$work/src"
cd "$work/src"
unset CARGO_TARGET_DIR RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER CARGO_ENCODED_RUSTFLAGS
export RUSTUP_HOME=$work/rustup CARGO_HOME=$work/cargo
export RUSTUP_TOOLCHAIN=nightly-2026-12-15
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --component rust-src --no-self-update "${targets[@]}"
rustc -vV
cargo -vV
[[ $(rustc -vV | sed -n 's/^host: //p') == "$machine-unknown-linux-gnu" ]]
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 PYTHONDONTWRITEBYTECODE=1
export RUSTFLAGS="--remap-path-prefix=$work=/rjai"
out=$work/release
df -h "$work"
tools/linux-ci/jammy.sh "$out"
release=$(python3 tools/release_name.py)
python3 tools/qualify_host.py "$out/qualification/unpack/$release/bin/jai" --host "linux-$ARCH"
(cd "$out" && sha256sum --check SHA256SUMS)
python3 tools/linux-ci/export.py "$out" "$handoff"
