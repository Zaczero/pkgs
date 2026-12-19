#!/usr/bin/env bash
# Run from the CI workspace; only the tested archive and its metadata leave the job.
set -euo pipefail
recipe=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
[[ $(git -C "$recipe" rev-parse HEAD) == "$GITHUB_SHA" ]]
[[ $(git -C source rev-parse HEAD) == "$SOURCE_SHA" ]]
cmp "$recipe/rjai/VERSION" source/rjai/VERSION
case "$ARCH" in
arm64)
    cpu=arm64 triple=aarch64-apple-darwin platform=osx-arm64
    digest=ac64879196cd2dac613001da3ca6692d50a2ae1610abea22de054de24dae6476
    ;;
x64)
    cpu=x86_64 triple=x86_64-apple-darwin platform=osx-64
    digest=7145a006d7885546b4e3fdfb5115eafa8a8a19b7e11f3d1fdb7ae3ac25bae2dc
    ;;
*) exit 2 ;;
esac
[[ $(uname -sm) == "Darwin $cpu" ]]
sw_vers
xcrun --show-sdk-version
work=$(mktemp -d /private/tmp/rjai.XXXXXXXX)
trap 'rm -rf "$work"' EXIT
handoff=$PWD/candidate
mkdir "$handoff" "$work"/{src,out,home,recipe,consumer}
# Keep products, compiler paths and dependencies outside the runner home.
git -C source archive "$SOURCE_SHA:rjai" | tar -xf - -C "$work/src"
# Packaging may be newer than the compiled source. Only archive selection and
# assembly come from the workflow; all modules, licenses and build inputs come
# from the selected source. Never edit that checkout or rename its binaries.
cp "$recipe"/rjai/tools/{release_name,stage_desktop,desktop_metadata,qualify_host,qualify_platform}.py "$work/recipe/"
cp "$recipe/rjai/VERSION" "$work/"
cd "$work"
curl -fsSL --retry 3 "https://github.com/mamba-org/micromamba-releases/releases/download/2.10.0-0/micromamba-$platform" -o micromamba
echo "$digest  micromamba" | shasum -a 256 -c -
chmod +x micromamba
export MAMBA_ROOT_PREFIX=$work/mamba
llvm=$work/llvm
./micromamba create -y -p "$llvm" -c conda-forge --override-channels \
    llvmdev=23.1.7 libllvm23=23.1.7 clang=23.1.7 libclang=23.1.7 lld=23.1.7 \
    python=3.13 cmake
unset CARGO_TARGET_DIR RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER
export RUSTUP_HOME=$work/rustup CARGO_HOME=$work/cargo
export RUSTUP_TOOLCHAIN=nightly-2026-12-15
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --component rust-src
rust=$(rustup which rustc)
normal=/usr/bin:/bin:/usr/sbin:/sbin:$llvm/bin
export HOME=$work/home TMPDIR=$work LANG=en_US.UTF-8 PATH=${rust%/*}:$normal
export JAI_CLANG=$llvm/bin/clang JAI_LIBLLVM=$llvm/lib/libLLVM.dylib LIBCLANG_PATH=$llvm/lib/libclang.dylib
export MACOSX_DEPLOYMENT_TARGET=11.0 CARGO_BUILD_JOBS=2 PYTHONDONTWRITEBYTECODE=1
SDKROOT=$(xcrun --show-sdk-path)
export SDKROOT
rustc -vV
cargo -vV
[[ $(rustc -vV | sed -n 's/^host: //p') == "$triple" ]]
[[ $(llvm-config --libdir) == "$llvm/lib" && $(llvm-config --shared-mode) == shared ]]
[[ -f $JAI_LIBLLVM && -f $LIBCLANG_PATH ]]
for tool in llvm-config ld64.lld llvm-ar; do
    [[ $(command -v "$tool") == "$llvm/bin/$tool" ]]
done
shasum -a 256 "$rust" "$JAI_LIBLLVM" "$LIBCLANG_PATH" "$JAI_CLANG" "$llvm/bin/ld64.lld" "$llvm/bin/llvm-ar"
"$JAI_CLANG" --version
ld64.lld --version
cd src
py=$llvm/bin/python3
"$py" -u tools/setup_source.py --wasm64
export "CFLAGS_${triple//-/_}=-ffile-prefix-map=$work=/rjai" "CXXFLAGS_${triple//-/_}=-ffile-prefix-map=$work=/rjai"
unset CARGO_ENCODED_RUSTFLAGS
export CARGO_BUILD_SBOM=true RUSTFLAGS="--remap-path-prefix=$work=/rjai"
if [[ $cpu == x86_64 ]]; then export RUSTFLAGS="$RUSTFLAGS -C target-cpu=x86-64"; fi
cargo build -Zsbom --locked --release -p jai_driver -p jai_packaging --bin jai --bin stage-dist \
    --message-format=json-render-diagnostics >"$work/build.jsonl"
# stage-dist calls python3 by name. Don't pick up Apple's system Python.
PATH="$llvm/bin:$PATH" PYTHONPATH="$PWD/tools" "$py" -u "$work/recipe/stage_desktop.py" "$work/build.jsonl" "$work/out"
version=$(cat VERSION)
name=rjai-$version-macos-$ARCH.tar.xz
archive=$work/out/$name
cp crates/jai_driver/tests/hello.jai "$work/consumer/hello.jai"
cp crates/jai_native_providers/tests/fixtures/use_bundled.jai "$work/consumer/"
cd "$work/consumer"
shasum -a 256 "$archive" >candidate.sha256
tar -xf "$archive"
prefix="$PWD/Jai 雪"
mv "rjai-$version" "$prefix"
diff -qr "$work/out/rjai-$version" "$prefix"
[[ -f $prefix/lib/jai/external-llvm && ! -e $prefix/bin/lld && ! -e $prefix/bin/llvm-ar ]]
[[ $(lipo -archs "$prefix/bin/jai") == "$cpu" ]]
otool -L "$prefix/bin/jai"
# No setup, build overrides, source working directory or Rust tools.
clean=(env -i HOME="$HOME" TMPDIR="$TMPDIR" LANG="$LANG" PATH="$prefix/bin:$normal")
"${clean[@]}" jai --version | tee version.txt
grep -Fx "RJAI $version" version.txt
"${clean[@]}" "$py" "$work/recipe/qualify_host.py" "$prefix/bin/jai" --host "macos-$ARCH"
"${clean[@]}" jai help >help.txt
grep -F 'Usage: jai' help.txt
printf 'Hello, world!\n' >expected
"${clean[@]}" jai run hello.jai -q -j 1 >actual
cmp expected actual
"${clean[@]}" jai build hello.jai -j 1 -o hello
[[ $(lipo -archs hello) == "$cpu" ]]
"${clean[@]}" ./hello >actual
cmp expected actual
"${clean[@]}" jai run use_bundled.jai -q -j 1 >actual
grep -Fx 'stb image/read/resize/write and FreeType passed' actual
# Hosted Macs may lack Metal. 77 means the SDK control and Jai agreed on that.
status=0
"${clean[@]}" "$py" -u "$work/src/tools/smoke_macos.py" "$prefix" || status=$?
[[ $status == 0 || $status == 77 ]] || exit "$status"
# Leave the pristine tree intact for the archive inventory check.
tar -xf "$archive"
configured="$PWD/rjai-$version"
"${clean[@]}" "$configured/setup.sh"
"${clean[@]}" "$configured/bin/jai" build hello.jai -j 1 -o configured-hello
"${clean[@]}" ./configured-hello >actual
cmp expected actual
shasum -a 256 -c candidate.sha256
PYTHONPATH="$work/src/tools" "$py" "$work/recipe/desktop_metadata.py" "$prefix" "$archive" "$triple" "$handoff" --metal "$status"
