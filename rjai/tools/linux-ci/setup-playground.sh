#!/usr/bin/env bash
# Provision test-only tools on Jammy; not part of the candidate archive.
# Usage: setup-playground.sh NEW_TOOLS_DIR
set -euo pipefail
work=$(realpath -m "${1:?expected a new tools directory}")
mkdir "$work"
mkdir "$work/bin"
cd "$work"

bun_version=1.4.5
bun_archive=bun-linux-x64.zip
curl -fsSL --retry 3 "https://github.com/oven-sh/bun/releases/download/bun-v$bun_version/$bun_archive" -o "$bun_archive"
printf '%s  %s\n' 94559b3b528995a49452f9f2404cec74f2efd7d06e0a000a8cd214b02c3666eb "$bun_archive" | sha256sum --check
unzip -p "$bun_archive" bun-linux-x64/bun >bin/bun
chmod 755 bin/bun

# Jammy's bwrap 0.6.1 lacks the playground's nested-userns restriction
# and bounded tmpfs options. Build a newer unprivileged bwrap for tests only.
bwrap_version=0.13.1
bwrap_source=bubblewrap-$bwrap_version
curl -fsSL --retry 3 "https://github.com/containers/bubblewrap/releases/download/v$bwrap_version/$bwrap_source.tar.xz" -o "$bwrap_source.tar.xz"
printf '%s  %s\n' 0e85c8702248b8dd64144f594147553650cdd0e4c951690345faace79c217c4d "$bwrap_source.tar.xz" | sha256sum --check
tar -xJf "$bwrap_source.tar.xz"
meson setup bwrap-build "$bwrap_source" -Dman=disabled -Dbash_completion=disabled -Dzsh_completion=disabled -Dtests=false
meson compile -C bwrap-build bwrap
install -m 755 bwrap-build/bwrap bin/bwrap
