#!/usr/bin/env bash
# Cargo owns artifact paths; stage_dist.py owns packaging policy.
set -euo pipefail

if [ $# -eq 1 ] && { [ "$1" = "--help" ] || [ "$1" = "-h" ]; }; then
    cat <<'HELP'
Usage: tools/stage-dist.sh <fresh-version-dir> [profile] [--archive <fresh.tar.xz>]

Stages a development compiler distribution with STB image and FreeType
providers and host debugger display scripts. The profile defaults to release.
Every existing destination is refused, including prior installations and
symlinks. On success, stdout contains only the tree path.
--archive also creates a fresh deterministic tar.xz with the tree basename as
its top-level directory. This is a development archive: use stage-release for
release qualification. SOURCE_DATE_EPOCH controls timestamps (default: 0).
--provider-sysroot <abi> <directory> selects the exact build sysroot for a
provider ABI (linux-x86_64-gnu, linux-aarch64-gnu, aarch64-freestanding, wasm64,
windows-x86_64-msvc, macos-x86_64, macos-aarch64). On macOS, supply the other
Mac CPU’s --provider-sysroot to include its providers. After setup_source.py
--macos-cross, set JAI_NATIVE_PROVIDER_RECEIPTS to the companion receipt only;
the stager already includes its own host receipt.
--require-catalog-provider-targets requires target receipts for every family in
the current provider catalog.

The staged `bin/llvm-ar` defaults to `llvm-ar` on PATH; `JAI_LLVM_AR` selects
another executable. Linux stages `bin/lld-linux` from `ld.lld`; macOS stages
`bin/lld` from `ld64.lld`. Set `JAI_LLD` to select another multicall LLD
supporting Gnu, link, wasm and darwin. Invalid overrides do not fall back.
Linux copies both tools as-is. On macOS, launchers use the selected tools
in their original LLVM installation. Keep that installation in place.
HELP
    exit 0
fi
[ $# -ge 1 ] || {
    printf 'usage: %s <fresh-version-dir> [profile] [--archive <fresh.tar.xz>]\n' "$0" >&2
    exit 2
}
dist=$1
shift
profile=release
if [ $# -gt 0 ] && [[ $1 != --* ]]; then
    profile=$1
    shift
fi
archive=()
target_options=()
while [ $# -gt 0 ]; do
    case $1 in
        --archive)
            [ $# -ge 2 ] && [ -n "$2" ] || {
                echo "error: --archive requires a fresh tar.xz path" >&2
                exit 2
            }
            [ ${#archive[@]} -eq 0 ] || {
                echo "error: --archive may be supplied only once" >&2
                exit 2
            }
            archive=("$2")
            shift 2
            ;;
        --provider-sysroot)
            [ $# -ge 3 ] && [ -n "$2" ] && [ -n "$3" ] || {
                echo "error: --provider-sysroot requires an ABI and a directory" >&2
                exit 2
            }
            target_options+=("$1" "$2" "$3")
            shift 3
            ;;
        --require-catalog-provider-targets)
            target_options+=("$1")
            shift
            ;;
        *)
            echo "error: unexpected argument: $1" >&2
            exit 2
            ;;
    esac
done
repo=$(cd -- "${BASH_SOURCE[0]%/*}/.." && pwd)
lld_source=$(python3 "$repo/tools/stage_dist.py" --resolve-lld)
JAI_LLVM_AR=$(python3 "$repo/tools/stage_dist.py" --resolve-llvm-ar)
export JAI_LLVM_AR

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
trap 'exit 1' HUP INT TERM
messages=$scratch/cargo-messages
(cd "$repo" && cargo build -j 4 --profile "$profile" \
    -p jai_driver --bin jai \
    -p jai_packaging --bin stage-dist \
    --message-format=json-render-diagnostics) >"$messages"

artifacts=$(python3 "$repo/tools/cargo_artifacts.py" "$messages" jai stage-dist)
{ read -r jai; read -r stager; } <<<"$artifacts"

"$stager" "$dist" "$jai" "$lld_source" "${archive[@]}" "${target_options[@]}"
printf '%s\n' "$dist"
