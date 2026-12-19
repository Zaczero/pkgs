#!/usr/bin/env bash
# In an empty directory: bash /path/to/native_symbols.sh [absolute-jai-path]
# Without a compiler argument, only prepare fixtures for a later native run.
set -euo pipefail
shopt -s nullglob dotglob
files=(*)
(( ${#files[@]} == 0 )) || { echo 'Use an empty directory' >&2; exit 1; }
cat >providers.h <<'HEADER'
#if defined(_M_ARM64)
long long probe(void);
#else
int probe(void);
#endif
int _probe(void);
extern int _datum;
int shared_probe(void);
int unclaimed_symbol(void);
HEADER
cat >a.c <<'C'
#ifdef _WIN32
__declspec(dllexport)
#endif
#if defined(_M_ARM64)
long long probe(void) { return 1; }
#else
int probe(void) { return 1; }
#endif
C
cat >b.c <<'C'
#ifdef _WIN32
__declspec(dllexport)
#endif
int _probe(void) { return 2; }
#ifdef _WIN32
__declspec(dllexport)
#endif
int _datum = 3;
C
for source in a.c b.c; do
    cat >>"$source" <<'C'
#ifdef _WIN32
__declspec(dllexport)
#endif
int shared_probe(void) { return 7; }
C
done
windows() {
    "${JAI_TEST_CROSS_CLANG:-clang}" --target="$1-pc-windows-msvc" -c "$2.c" -o "$3.obj"
    lld-link /threads:1 /nodefaultlib /dll /noentry "/out:$3.dll" "$3.obj"
}
macos() {
    "${JAI_TEST_CROSS_CLANG:-clang}" --target="$1-apple-macos11" -c "$2.c" -o "$3.o"
    ld64.lld --threads=1 -dylib -arch "$1" -platform_version macos 11.0 11.0 -o "$3.dylib" "$3.o"
    llvm-ar --format=darwin rcs "$3.a" "$3.o"
}
for provider in a b; do
    windows x86_64 "$provider" "$provider"
    llvm-lib "/out:${provider}_static.lib" "$provider.obj"
    windows aarch64 "$provider" "${provider}_arm"
    llvm-lib "/out:${provider}_static_arm.lib" "${provider}_arm.obj"
    cp "$provider.lib" "${provider}_link.dll.lib"
    cp "$provider.lib" "${provider}_exact"
    cp "${provider}_static.lib" "${provider}_exact.dll.lib"
    cp "$provider.lib" "${provider}.so.debug.2.dll.lib"
    cp "$provider.lib" "${provider}.so.1.2"
    cp "${provider}_static.lib" "${provider}_static_exact"
    cp "$provider.lib" "${provider}_static_exact.dll.lib"
    : >"${provider}_empty"
    cp "$provider.lib" "${provider}_empty.dll.lib"
    mkdir "${provider}_dir"
    cp "$provider.lib" "${provider}_dir.lib"
    cp "${provider}_static.lib" "${provider}_link.lib"
    cp "${provider}_static.lib" "${provider}_static_peer.lib"
    cp "$provider.dll" "${provider}_static_peer.dll"
    cp "$provider.dll" "${provider}_image.dll"
    cp "$provider.lib" "${provider}_upper.LIB"
    cp "${provider}_static.lib" "$provider.custom"
    cp "$provider.lib" "$provider.custom.lib"
    macos x86_64 "$provider" "$provider"
    cp "$provider.dylib" "lib$provider.core.dylib"
    cp "$provider.dylib" "lib${provider}_prefixed.dylib"
    mkdir "$provider.framework"
    cp "$provider.dylib" "$provider.framework/$provider"
    macos arm64 "$provider" "${provider}_arm"
    for suffix in dylib a; do
        llvm-lipo -create "$provider.$suffix" "${provider}_arm.$suffix" -output "$provider.fat.$suffix"
    done
done
# These files are *not* candidates for -la.core and -lb.core.
cp a.dylib b.core.dylib
cp b.dylib a.core.dylib
# Provider ordering, not a TAPI parser test.
printf '%s\n' '--- !tapi-tbd' >libstub.tbd
cp a.dylib libstub.dylib
mkdir Stub.framework
cp libstub.tbd Stub.framework/Stub.tbd
cp a.dylib Stub.framework/Stub
# Mach-O .so images are searched before archives for -l names.
cp a.dylib liba_alt.so
cp b.dylib libb_alt.so
cp b.a liba_alt.a
cp a.a libb_alt.a
for suffix in dll lib dylib a; do
    bytes=$(wc -c <"b.$suffix")
    head -c "$((bytes - 1))" "b.$suffix" >"short.$suffix"
done
if (( $# )); then
    "$1" run -no_cwd -quiet -j 1 "$(dirname "$0")/native_symbols.jai" -o "$PWD/native_symbols"
fi
