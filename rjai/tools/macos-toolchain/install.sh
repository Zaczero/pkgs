#!/usr/bin/env bash
# Install into ./llvm from the verified ./micromamba in the fresh candidate workspace.
set -euo pipefail
platform=$1
case "$platform" in osx-64|osx-arm64) ;; *) exit 2 ;; esac
lock=${BASH_SOURCE[0]%/*}/$platform.lock
entry="^(https://conda\.anaconda\.org/conda-forge/($platform|noarch)/([A-Za-z0-9._+-]+\.(conda|tar\.bz2)))#sha256:([0-9a-f]{64})$"
invalid_lock() { printf 'Invalid explicit Conda lock: %s\n' "$lock" >&2; exit 1; }

mkdir packages
{
    IFS= read -r header && [[ $header == "# platform: $platform" ]] || invalid_lock
    IFS= read -r header && [[ $header == @EXPLICIT ]] || invalid_lock
    printf '@EXPLICIT\n' > local.lock
    while IFS= read -r line || [[ -n $line ]]; do
        [[ $line =~ $entry ]] || invalid_lock
        url=${BASH_REMATCH[1]} file=packages/${BASH_REMATCH[3]} hash=${BASH_REMATCH[5]}
        printf 'url = "%s"\noutput = "%s"\n' "$url" "$file" >&3
        printf '%s  %s\n' "$hash" "$file" >&4
        printf './%s#sha256:%s\n' "$file" "$hash" >> local.lock
    done
} < "$lock" 3> download.conf 4> packages.sha256
[[ -s packages.sha256 ]] || invalid_lock

# Micromamba can fetch explicit remote URLs even with --offline. Give it only
# local paths, and verify every archive before any extraction or link script.
curl -q -fsSL --fail-early --retry 3 --parallel --parallel-max 8 \
    --proto '=https' --proto-redir '=https' --config download.conf
shasum -a 256 -c packages.sha256
./micromamba --no-rc --no-env --root-prefix "$PWD/mamba" create -y \
    --offline --platform "$platform" --prefix "$PWD/llvm" --file local.lock
