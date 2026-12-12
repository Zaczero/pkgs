#!/usr/bin/env bash
set -euo pipefail

# Keep file:line backtraces for optimized tests, not pip-installed wheels.
export CARGO_PROFILE_RELEASE_DEBUG="${CARGO_PROFILE_RELEASE_DEBUG:-line-tables-only}"
for profile in test release; do
  args=(--locked -p "$CARGO_PACKAGE" --cargo-profile "$profile")
  if [[ "$PACKAGE_TYPE" != rust ]]; then
    args+=(--no-tests=pass)
  fi
  cargo nextest run --profile ci "${args[@]}"
done
