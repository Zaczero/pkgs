#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo 'Usage: test_asan.sh [--phase wheel|rust|python|all]' >&2
  exit 2
}

phase=all
if (($#)); then
  [[ $# == 2 && $1 == --phase ]] || usage
  phase=$2
fi
case "$phase" in
  all) phases=(wheel rust python) ;;
  wheel|rust|python) phases=("$phase") ;;
  *) usage ;;
esac

# Keep native global registration compatible with LLVM's sanitizer runtime.
export CC=clang CXX=clang++

if [[ -n "${ASAN_JOBS:-}" ]]; then
  [[ "$ASAN_JOBS" =~ ^[1-9][0-9]*$ ]]
  # Leave headroom for the hosted runner during instrumented builds and tests.
  export CARGO_BUILD_JOBS="$ASAN_JOBS" NEXTEST_TEST_THREADS="$ASAN_JOBS"
  # Bound the number of copies of the instrumented extension and allocator.
  export PYTEST_ADDOPTS="${PYTEST_ADDOPTS:+$PYTEST_ADDOPTS }-n $ASAN_JOBS"
fi

build_args=(--locked --target x86_64-unknown-linux-gnu -Zbuild-std
  --config 'target.x86_64-unknown-linux-gnu.rustflags=["-Zsanitizer=address"]')

resources() {
  df -h . "${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
  free -h
}

use_venv() {
  PYO3_PYTHON="$(uv run --project "$PACKAGE" --no-sync python -c 'import sys; print(sys.executable)')"
  PYTHONPATH="$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
  PATH="$(dirname "$PYO3_PYTHON"):$PATH"
  export PYO3_PYTHON PYTHONPATH PATH
}

asan_runtime() {
  local runtime
  runtime="$(clang -print-file-name=libclang_rt.asan-x86_64.so)" || return
  test -f "$runtime" || return
  printf '%s\n' "$runtime"
}

build_wheel() {
  local runtime
  uv sync --project "$PACKAGE" --no-install-project
  use_venv
  runtime="$(asan_runtime)"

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

  uv cache clean
}

test_rust() {
  if [[ "$PACKAGE_TYPE" == rust ]]; then
    cargo nextest run --profile ci -p "$CARGO_PACKAGE" "${build_args[@]}"
  else
    use_venv
    cargo nextest run --profile ci -p "$CARGO_PACKAGE" "${build_args[@]}" --no-tests=pass
    # Python tests import the installed wheel and do not need Cargo artifacts.
    rm -rf -- target
  fi
}

test_python() {
  local runtime
  use_venv
  runtime="$(asan_runtime)"
  LD_PRELOAD="$runtime${LD_PRELOAD:+:$LD_PRELOAD}" \
    "$PYO3_PYTHON" .github/scripts/test_python.py
}

for phase in "${phases[@]}"; do
  if [[ "$PACKAGE_TYPE" == rust && "$phase" != rust ]]; then
    continue
  fi
  printf 'Starting ASan %s phase\n' "$phase"
  resources
  (
    case "$phase" in
      wheel) build_wheel ;;
      rust) test_rust ;;
      python) test_python ;;
    esac
  )
  printf 'Completed ASan %s phase\n' "$phase"
  resources
done
