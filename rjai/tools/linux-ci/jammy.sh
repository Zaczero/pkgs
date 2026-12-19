#!/usr/bin/env bash
# Build and qualify one candidate archive on a native Jammy x86-64 or ARM64 host.
# Usage from the checkout: tools/linux-ci/jammy.sh ABSOLUTE_NEW_WORK_DIR
set -euo pipefail
work=$(realpath -m "${1:?expected a fresh work directory}")
mkdir "$work"
[[ $(getconf GNU_LIBC_VERSION) == 'glibc 2.35' ]]
repo=$PWD
# Source archives have no Git metadata. Never borrow an enclosing checkout's date.
if [[ ! -v SOURCE_DATE_EPOCH ]]; then
    if [[ -e .git ]]; then
        SOURCE_DATE_EPOCH=$(git log -1 --format=%ct)
    else
        SOURCE_DATE_EPOCH=$(stat -c %Y Cargo.lock)
    fi
fi
[[ $SOURCE_DATE_EPOCH =~ ^[0-9]+$ ]] || {
    echo 'Expected integer SOURCE_DATE_EPOCH' >&2
    exit 1
}
export SOURCE_DATE_EPOCH
llvm="$work/llvm"
machine=$(uname -m)
case $machine in
x86_64)
    host=x64 deb=amd64
    tuning=(-C target-cpu=x86-64-v2)
    digest=efdd1dbd089b99bfcfcde7b8eb1236163f2e88df5a981cca4f783ec9cb5e0378
    ;;
aarch64)
    host=arm64 deb=arm64
    tuning=()
    digest=0975f753e0f9b5f83146a7a2f4678bc143e713496b56520716a4de047a63f99f
    ;;
*) exit 2 ;;
esac
native="$work/$host"
wasm="$repo/crates/jai_native_providers/wasm64/sysroot"
mkdir -p "$llvm" "$work/debs" "$native"
name=LLVM-23.1.4-Linux-${host^^}
tag=llvmorg-23.1.4
curl --fail --location --retry 3 "https://github.com/llvm/llvm-project/releases/download/$tag/$name.tar.zst" -o "$work/llvm.tar.zst"
echo "$digest  $work/llvm.tar.zst" | sha256sum -c -
echo "$digest  $name.tar.zst" >"$work/llvm-inputs.sha256"
# Don't unpack unrelated tools, MLIR or static clang tooling into the runner.
tar -I 'zstd --long=30' -xf "$work/llvm.tar.zst" -C "$llvm" --strip-components=1 --wildcards \
    "$name/lib/libLLVM*.a" "$name/lib/libclang.so.23.1.4" "$name/lib/clang/23/include" \
    "$name/bin/"{llvm-config,clang,clang-23,lld,llvm-ar,llvm-objcopy}
rm "$work/llvm.tar.zst"
# Record members of the authenticated archive before using any LLVM binary.
(
    cd "$llvm"
    sha256sum bin/lld bin/llvm-ar lib/libclang.so.23.1.4 >"linux-$host.sha256"
    cat "linux-$host.sha256" >>"$work/llvm-inputs.sha256"
)
ln -s lld "$llvm/bin/ld.lld"
for project in llvm clang; do
    curl -fsSL --retry 3 "https://raw.githubusercontent.com/llvm/llvm-project/$tag/$project/LICENSE.TXT" -o "$work/$project-LICENSE.TXT"
done
python3 tools/release_native.py prepare "$work"
export LLVM_CONFIG="$llvm/bin/llvm-config" JAI_LLVM_SYSTEM_LIB_DIR="$work/static-libs"
export PATH="$llvm/bin:$PATH"
# Tune the host executable, not the runtime archive embedded in Jai programs.
# Save exact executable and artifact-dependency paths, not a glob of target/.
CARGO_BUILD_SBOM=true cargo rustc -Zsbom --locked --release -p jai_driver --bin jai --features static-llvm --message-format=json-render-diagnostics \
    -- "${tuning[@]}" -C "link-arg=-Wl,-Map=$work/compiler.map" >"$work/compiler.jsonl"
jai=$(python3 tools/cargo_artifacts.py "$work/compiler.jsonl" jai)
python3 tools/check_release_elf.py "$jai"
compiler_sha=$(sha256sum "$jai")
compiler_sha=${compiler_sha%% *}

# Isolated SDK contents are attested by each FreeType producer. Never hash /
# as the provider sysroot. Use the same distro headers/CRT as the build host.
(
    cd "$work/debs"
    apt-get download "libc6:$deb" "libc6-dev:$deb" "linux-libc-dev:$deb"
    for deb in *.deb; do dpkg-deb -x "$deb" "$native"; done
)
rm -rf "${native:?}/"{usr/share,etc,var}
toolchain() {
    printf 'set(CMAKE_SYSTEM_NAME Linux)\nset(CMAKE_SYSTEM_PROCESSOR "%s")\nset(CMAKE_SYSROOT "%s")\n' "$1" "$2" >"$work/$1.cmake"
}
toolchain "$machine" "$native"
CMAKE_TOOLCHAIN_FILE="$work/$machine.cmake" cargo build --locked -p jai_packaging --bin stage-release --message-format=json-render-diagnostics >"$work/producer.jsonl"

# Only x64 carries the companion ARM64 runtime. On ARM64 the producer's
# own receipt already covers the native ABI (including host-load DSOs).
if [[ $host == x64 ]]; then
    triple=aarch64-unknown-linux-gnu
    sysroot="$work/sdk-arm64/sysroot"
    cp -rL /usr/aarch64-linux-gnu/include "$sysroot/usr/include"
    cat >"$work/arm-cc" <<WRAPPER
#!/bin/sh
# cc-rs compiles objects; CMake and the shared providers also link.
linker=-fuse-ld=lld
for arg do
    case \$arg in
        -c|-E|-S|-fsyntax-only|-dumpmachine|--version) linker=; break ;;
        # Shared C providers need only the guest dynamic C/math interfaces,
        # not GNU startup objects, libgcc helpers or a libc linker script.
        -shared) set -- "\$@" -nostdlib -Wl,-z,defs -l:libc.so.6 -l:libm.so.6; break ;;
    esac
done
exec "$llvm/bin/clang" --target=$triple --sysroot="$sysroot" --gcc-toolchain="$sysroot/usr" -isystem "$sysroot/usr/include" \$linker "\$@"
WRAPPER
    chmod +x "$work/arm-cc"
    toolchain aarch64 "$sysroot"
    # The runtime ships in user programs. Keep the provider producer on the
    # same development profile as its x86-64 and wasm counterparts.
    (
        export CC_aarch64_unknown_linux_gnu="$work/arm-cc"
        CARGO_BUILD_SBOM=true cargo build -Zsbom --locked --release --target "$triple" -p jai_runtime_staticlib --message-format=json-render-diagnostics >"$work/arm-runtime.jsonl"
        CMAKE_TOOLCHAIN_FILE="$work/aarch64.cmake" cargo build --locked --target "$triple" -p jai_native_providers --message-format=json-render-diagnostics >"$work/arm.jsonl"
    )
fi
CC_wasm64_unknown_unknown="$llvm/bin/clang" AR_wasm64_unknown_unknown="$llvm/bin/llvm-ar" \
    cargo build --locked --target wasm64-unknown-unknown -Zbuild-std=core -p jai_native_providers --message-format=json-render-diagnostics >"$work/wasm.jsonl"
python3 tools/linux-ci/stage.py "$work" "$wasm"
archive="$(python3 tools/release_name.py --archive --host "linux-$host")"
(cd "$work" && sha256sum "$archive" >SHA256SUMS)
tools/linux-ci/qualify-release.sh "$work/$archive" "$work/qualification" \
    "$compiler_sha" "$llvm/bin" /usr/lib
python3 tools/release_native.py verify "$work"
(
    cd "$work"
    sha256sum --check SHA256SUMS
    sha256sum cargo-inputs.json native-inputs.json | tee -a SHA256SUMS
)
