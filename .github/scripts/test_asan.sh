#!/usr/bin/env bash
set -euo pipefail

# Keep native global registration compatible with LLVM's sanitizer runtime.
export CC=clang CXX=clang++

if [[ "$CARGO_PACKAGE" == gometry ]]; then
  # Leave headroom for the hosted runner during instrumented builds and tests.
  export CARGO_BUILD_JOBS=2 NEXTEST_TEST_THREADS=2
  # Each xdist worker would load its own instrumented extension and allocator.
  export PYTEST_ADDOPTS="${PYTEST_ADDOPTS:+$PYTEST_ADDOPTS }-n 0"
fi

build_args=(--locked --target x86_64-unknown-linux-gnu -Zbuild-std
  --config 'target.x86_64-unknown-linux-gnu.rustflags=["-Zsanitizer=address"]')
if [[ "$PACKAGE_TYPE" == rust ]]; then
  cargo nextest run --profile ci -p "$CARGO_PACKAGE" "${build_args[@]}"
  exit 0
fi

uv sync --project "$PACKAGE" --no-install-project
PYO3_PYTHON="$(uv run --project "$PACKAGE" --no-sync python -c 'import sys; print(sys.executable)')"
PYTHONPATH="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
PATH="$(dirname "$PYO3_PYTHON"):$PATH"
export PYO3_PYTHON PYTHONPATH PATH

runtime="$(clang -print-file-name=libclang_rt.asan-x86_64.so)"
test -f "$runtime"

echo 'Building and installing the ASan wheel'
(
  wheel_dir="$(mktemp -d "$RUNNER_TEMP/asan-wheels.XXXXXX")"
  trap 'rm -rf -- "$wheel_dir"' EXIT
  MATURIN_PEP517_ARGS="$("$PYO3_PYTHON" -c 'import shlex, sys; print(shlex.join(sys.argv[1:]))' --profile dev --compression-method stored "${build_args[@]}")"
  export MATURIN_PEP517_ARGS
  uv build --python "$PYO3_PYTHON" --wheel --out-dir "$wheel_dir" "$PACKAGE"
  wheels=("$wheel_dir"/*.whl)
  test "${#wheels[@]}" -eq 1
  uv pip install --python "$PYO3_PYTHON" --reinstall --no-deps "${wheels[0]}"
)

LD_PRELOAD="$runtime${LD_PRELOAD:+:$LD_PRELOAD}" \
  "$PYO3_PYTHON" - "$PACKAGE/pyproject.toml" <<'PY'
import importlib
import subprocess
import sys
import tomllib

with open(sys.argv[1], "rb") as source:
    module = tomllib.load(source)["tool"]["maturin"]["module-name"]
extension = importlib.import_module(module).__file__
symbols = subprocess.check_output(["readelf", "-Ws", extension], text=True)
assert "__asan_init" in symbols and "__asan_report_" in symbols, (
    f"imported extension lacks ASan instrumentation: {extension}"
)
print(f"ASan extension: {extension}", flush=True)
PY

echo 'Building and running ASan Rust tests'
cargo nextest run --profile ci -p "$CARGO_PACKAGE" "${build_args[@]}" --no-tests=pass

echo 'Running ASan Python tests'
LD_PRELOAD="$runtime${LD_PRELOAD:+:$LD_PRELOAD}" \
  "$PYO3_PYTHON" .github/scripts/test_python.py
