# pyo3stubs

<a id="why"></a>

Keep your [PyO3](https://pyo3.rs/) extension's typing stubs, runtime API, and
Rust docstrings in sync. `pyo3stubs` checks hand-authored `.pyi` files and fills
in their documentation without replacing precise overloads or return types.
CPython 3.11+.

[Installation](#installation) · [First check](#first-check) ·
[Configuration and gate reference](REFERENCE.md) ·
[Report an issue](https://github.com/Zaczero/pkgs/issues)

## Installation

Install from this repository alongside [maturin](https://www.maturin.rs/) and
[pytest](https://docs.pytest.org/):

```bash
uv pip install ./pyo3stubs
```

## First check

Run the following commands from the root of your extension project. Replace
`mypkg` with its Python package name:

```bash
uv run pyo3stubs init --package mypkg
```

`init` creates `tools/stubconfig.py` and `tests/test_stubs.py` only when those
files do not already exist. It does not build the extension or author the
hand-written stub. Adjust the generated paths and import name to match the
consumer package.

For `mypkg`, the generated configuration points to the compiled module
`mypkg._lib`, the stub at `python/mypkg/_lib.pyi`, and Rust sources under `src/`.

```python
# Configuration template: replace the module and paths if the project differs.
from pathlib import Path
from pyo3stubs import StubConfig

ROOT = Path(__file__).resolve().parent.parent


def config() -> StubConfig:
    return StubConfig(
        module='mypkg._lib',
        stub_path=ROOT / 'python' / 'mypkg' / '_lib.pyi',
        src_root=ROOT / 'src',
    )
```

Build the extension into the same Python environment, then run one gate against
the configured files:

```bash
uv run maturin develop --release
uv run pyo3stubs structural --config tools/stubconfig.py
```

For example, `structural` reports a mismatch if a stub declares a class
`@final` but the extension allows subclassing.

## pytest integration: `pyo3stubs.testing.gate_test`

Call `gate_test` once in your test module to collect one named pytest
case per registered gate.

```python
# tests/test_stubs.py
from pyo3stubs.testing import gate_test

test_pyo3stubs_gate = gate_test('tools/stubconfig.py')
```

The relative config path resolves against the test file and its parent
directories. Violations fail their case; disabled, inactive, and
`nothing to check` results are skipped with their reason. Configuration shims
are imported as trusted Python code; they run with the current process's
authority and are not sandboxed.

## Checking a facade instead of the entire extension

If `mypkg` re-exports public classes from a private `mypkg._lib`, set
`public-doc-module = "mypkg"` under `[tool.pyo3stubs]`. Its explicit `__all__`
then owns the `doc-contract` and `doc-structure` inventory. A class exported
only from `_lib` isn't a public documentation obligation. This does not enable
cross-surface signature comparison or change which stub `gen-docs` writes.

A native method's runtime docstring (and a visible Rust `#[new]` carrier) must
stand on its own: a stale copy in the stub cannot repair it. A stub-only
override may carry its own prose. For package-owned Python facade functions
and class members, the declaration supplies the signature and source location.

## Optional gates

To enable an optional check, configure its field in `StubConfig`:

- `surface` needs at least one target.
- `duality` needs at least one class pair.
- `tokens` enables `token-vocabulary` with a `TokenConfig` naming the Rust
  macro, runtime vocabulary export, and `Literal` module.

See the [configuration reference](REFERENCE.md) for accepted values and defaults.

## CLI

```bash
uv run pyo3stubs check-all --config tools/stubconfig.py
uv run pyo3stubs rust-nullability --config tools/stubconfig.py
uv run pyo3stubs gen-docs --config tools/stubconfig.py
uv run pyo3stubs reference
uv run pyo3stubs --help
```

`check-all` runs gates concurrently and reports every outcome in registry order.
Among the default gates, `validity` and `stubtest` invoke
[mypy](https://mypy-lang.org/), and `pyright` invokes
[Pyright](https://microsoft.github.io/pyright/) (Node.js). A disabled, inactive, or `nothing to check` result is
visible but does not change its exit status; a collector crash is reported as a
violation, and the remaining gates still run. `reference` prints the
configuration and gate reference to standard output.

<a id="operator-loop"></a>

## Update stub documentation

After changing the extension, rebuild it and synchronize its docstrings:

```bash
uv run maturin develop --release
uv run pyo3stubs gen-docs --config tools/stubconfig.py
uv run pyo3stubs check-all --config tools/stubconfig.py
# Or run: uv run pytest tests/test_stubs.py
```

`gen-docs` writes the rendered stub, then checks both documentation presence and
structure. Missing parameters, return descriptions, or other documentation
violations return status 1 while leaving the generated output available.
Repair the owning Rust docstrings and regenerate the stub.

<a id="how-the-rust-source-is-read"></a>

## Classes declared by Rust macros

Rust-source gates parse Rust syntax rather than searching comments and strings.
Class declarations hidden inside `macro_rules!` definitions and test-only
modules are not treated as public exports. Declare classes created by a
project's own macros with `macro_exports`, using argument positions:

```python
# Partial configuration fragment.
macro_exports=(MacroExport(macro='geometry_leaf', rust=0, python=1),)
```

For `geometry_leaf!(PyPoint, "Point", "docstring")`, `rust=0` names the Rust
identifier and `python=1` names the Python export. The macro invocation is
parsed by syntax, so commas inside string arguments do not affect those
positions. An `impl` wrapped in a project macro is scanned as well.

`gen-docs` reads the `#[new]` Rust comment because PyO3 does not expose that
constructor prose through `__new__.__doc__`; CPython supplies boilerplate
there. The generator places the Rust prose in the stub's constructor
declaration.

## Support

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
