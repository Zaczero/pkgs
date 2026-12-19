#!/usr/bin/env bash
# Exercise the read-only qualified installation, not Cargo's development compiler.
# From rjai/: tools/linux-ci/desktop.sh INSTALL_ROOT
set -euo pipefail
JAI_TEST_INSTALL=$(realpath -e "${1:?expected a qualified install root}")
export JAI_TEST_INSTALL
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export TMPDIR="$work" XDG_RUNTIME_DIR="$work"

# Jammy's loader predates VK_DRIVER_FILES. Select only Mesa's CPU driver
# unless a local run already selected a Vulkan implementation.
if [[ -z ${VK_DRIVER_FILES:-} ]]; then
    icd=(/usr/share/vulkan/icd.d/lvp_icd*.json)
    [[ ${#icd[@]} == 1 && -f ${icd[0]} ]] || { echo 'Expected one lavapipe ICD' >&2; exit 1; }
    export VK_ICD_FILENAMES="${icd[0]}"
fi

# A local JAI_LLD wrapper may already supply the external desktop providers.
# Otherwise build libimgui for the stock bridge and use the installed linker.
if [[ -z ${JAI_LLD:-} ]]; then
    imgui="$PWD/vendor/imgui"
    sdl_flags=$(pkg-config --cflags sdl2)
    read -ra flags <<<"$sdl_flags"
    for source in "$imgui"/*.cpp "$imgui"/backends/*.cpp; do
        c++ -std=c++11 -fPIC -fno-exceptions -I"$imgui" "${flags[@]}" -c "$source" -o "$work/$(basename "${source%.cpp}").o"
    done
    ar crs "$work/libimgui.a" "$work"/*.o
    cat >"$work/ld.lld" <<'LINK'
#!/bin/sh
exec "$JAI_TEST_INSTALL/bin/lld-linux" -flavor Gnu -L"${0%/*}" "$@"
LINK
    chmod +x "$work/ld.lld"
    export JAI_LLD="$work/ld.lld"
fi

# The portable input test needs Wasmtime and does not exercise a Linux desktop.
cargo test --locked -j2 -p jai_driver --test stdlib desktop_ -- \
    --color never --test-threads=1 --skip portable_input_snapshot_and_transactional_dispatch | tee "$work/tests.log"
# libtest also exits successfully when a stale filter selects nothing.
grep -Eq '^test result: ok\. [1-9][0-9]* passed;' "$work/tests.log"
