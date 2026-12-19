#!/usr/bin/env bash
# Cross-compile the archive inputs only. No target SDK or external assets.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
jai=$(realpath "$1")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp "$here"/{generate_plot,use_plot}.jai "$here"/fixtures/plot/*.[ch] "$work/"
cd "$work"
for arch in x86_64 aarch64; do
    mkdir "$arch"
    compiler=clang
    if [[ $arch == aarch64 ]]; then compiler=${JAI_AARCH64_CLANG:-clang}; fi
    for lib in plot palette; do
        "$compiler" --target="$arch-unknown-linux-gnu" -ffreestanding -fPIC -DENABLE_PALETTE \
            -c "$lib.c" -o "$arch/$lib.o"
        "${AR:-ar}" rcs "$arch/lib$lib.a" "$arch/$lib.o"
    done
done
"$jai" run generate_plot.jai -quiet -j 1
# Verify the symbol-to-library assignment, not just that both archives link.
for bindings in generated.jai generated_arm.jai; do
    grep -Eq '^plot_score :: .*#foreign plot;' "$bindings"
    grep -Eq '^palette_tint :: .*#foreign palette;' "$bindings"
done
grep -Fq '"aarch64/libplot.a"' generated_arm.jai
grep -Fq '"aarch64/libpalette.a"' generated_arm.jai
"$jai" run use_plot.jai -quiet -j 1 >result
printf 'plot bindings passed\n' | cmp - result
