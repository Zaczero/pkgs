These explicit Conda locks cover the macOS 15 candidate builders, not the
deployment target. To regenerate both locks, run from this directory with
micromamba 2.10.0 and `jq`:

```bash
(
    set -euo pipefail
    work=$(mktemp -d)
    trap 'rm -rf "$work"' EXIT
    for platform in osx-64 osx-arm64; do
        CONDA_OVERRIDE_OSX=15.0 micromamba --no-rc --root-prefix "$work/mamba" create \
            --prefix "$work/$platform" --platform "$platform" --dry-run --json \
            -c conda-forge --override-channels llvmdev=23.1.7 libllvm23=23.1.7 \
            clang=23.1.7 libclang=23.1.7 lld=23.1.7 python=3.13 cmake |
            jq -er --arg platform "$platform" '
                if .success and (.actions.LINK | length > 0) then
                    "# platform: \($platform)", "@EXPLICIT",
                    (.actions.LINK[] | if .sha256 | test("^[0-9a-f]{64}$") then
                        .url + "#sha256:" + .sha256
                    else error("missing SHA-256 for " + .url) end)
                else error("solve produced no packages") end
            ' > "$work/$platform.lock"
    done
    cp "$work"/*.lock .
)
```

Review the artifact changes and verify both macOS builds in the release workflow.
