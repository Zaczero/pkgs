#!/usr/bin/env bash
# Build only the generated C ABI adapter. The application supplies libimgui.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
imgui=${IMGUI_SOURCE_DIR:-"$here/../../vendor/imgui"}
case ${1:-} in x64 | arm64) arch=$1 ;; *)
    echo 'Usage: build-bridge.sh x64|arm64' >&2
    exit 2
    ;;
esac
cxx=${CXX:-c++}
case "$("$cxx" -dumpmachine)" in x86_64-* | amd64-*) machine=x64 ;; aarch64-*) machine=arm64 ;; *) exit 2 ;; esac
[[ $arch == "$machine" ]] || {
    echo "Wrong compiler target for $arch" >&2
    exit 2
}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for src in "$here"/bridge/dcimgui.cpp "$here"/bridge/backends/dcimgui_impl_{sdl2,opengl3}.cpp; do
    "$cxx" -std=c++11 -O2 -fPIC -fno-exceptions -fno-rtti -fno-ident -ffunction-sections -fdata-sections \
        -ffile-prefix-map="$(realpath "$here/../..")"=. -I"$imgui" -I"$imgui/backends" -I"$here/bridge" \
        -c "$src" -o "$work/$(basename "${src%.cpp}").o"
done
"${AR:-ar}" crsD "$work/libImGuiBridge.a" "$work"/*.o
mkdir -p "$here/linux-$arch"
mv "$work/libImGuiBridge.a" "$here/linux-$arch/"
