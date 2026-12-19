#!/bin/sh
# Attach an external LLVM to a writable, unpacked macOS installation.
set -eu
bin=$(CDPATH='' cd -P "$(dirname "$0")/bin" && pwd)

fail() {
    printf '%s\n' "setup: $*" >&2
    exit 1
}
resolve() {
    path=$(command -v "$1") || fail "cannot find $1; put LLVM and LLD on PATH"
    case $path in /*) ;; *) fail "expected an absolute tool path: $path" ;; esac
    [ -x "$path" ] || fail "not executable: $path"
    printf '%s\n' "$path"
}
attach() {
    if [ -L "$2" ] && [ "$1" -ef "$2" ]; then return; fi
    [ ! -e "$2" ] && [ ! -L "$2" ] || fail "$2 exists; move it aside before switching LLVM"
    ln -s "$1" "$2"
}

if [ "${JAI_LIBLLVM+x}" = x ]; then
    [ -f "$JAI_LIBLLVM" ] || fail "cannot find JAI_LIBLLVM: $JAI_LIBLLVM"
else
    config=$(resolve llvm-config)
    libdir=$("$config" --libdir) || fail "cannot query $config"
    found=false
    for library in "$libdir/libLLVM.dylib" "$libdir"/libLLVM[-.][0-9]*.dylib; do
        if [ -f "$library" ]; then
            found=true
            break
        fi
    done
    "$found" || fail "cannot find shared LLVM in $libdir"
fi
lld=$(resolve "${JAI_LLD-ld64.lld}")
# Avoid selecting our own llvm-ar link on repeat setup.
if [ "${JAI_LLVM_AR+x}" != x ] && [ "$(command -v llvm-ar || :)" = "$bin/llvm-ar" ]; then
    config=$(resolve llvm-config)
    ar=$(resolve "$("$config" --bindir)/llvm-ar")
else
    ar=$(resolve "${JAI_LLVM_AR-llvm-ar}")
fi
for flavor in Gnu link wasm darwin; do
    "$lld" -flavor "$flavor" --version >/dev/null || fail "$lld lacks $flavor mode"
done
if "$lld" -flavor invalid --version >/dev/null 2>&1; then fail "$lld ignores -flavor"; fi
"$ar" --version >/dev/null || fail "cannot run $ar"
attach "$lld" "$bin/lld"
attach "$ar" "$bin/llvm-ar"
