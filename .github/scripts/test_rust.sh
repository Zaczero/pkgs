#!/usr/bin/env bash
set -euo pipefail

for profile in test release; do
  args=(--locked -p "$CARGO_PACKAGE" --cargo-profile "$profile")
  if [[ "$profile" == release ]]; then
    # Release unit tests validate opt-level=3 codegen without ThinLTO/DWARF memory blowup.
    args+=(--config profile.release.lto=false --config profile.release.debug=0)
  fi
  if [[ "$PACKAGE_TYPE" != rust ]]; then
    args+=(--no-tests=pass)
  fi
  cargo nextest run --profile ci "${args[@]}"
done
