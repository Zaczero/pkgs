"""Unified CLI for the PyO3 stub toolkit.

    pyo3stubs <command> [--config tools/stubconfig.py]

``--config`` points at a ``pyproject.toml`` or a Python file exposing either a
``config()`` callable or a ``CONFIG`` attribute returning a
:class:`~pyo3stubs.config.StubConfig`. When omitted, ``pyproject.toml`` is
discovered upward from the current working directory.
The ``reference`` command does not need a config shim.

Commands are the gate names (see :mod:`pyo3stubs.gates`), plus ``gen-docs``,
``check-all``, ``init``, and ``reference``. Exit status is 0 when no gate
reported a violation, and 1 when any did — a gate that is disabled, inactive,
or has nothing to check is reported separately and does not affect the status.
"""

from __future__ import annotations

import argparse
import importlib.util
import sys
import time
import uuid
from pathlib import Path

from pyo3stubs.config import StubConfig
from pyo3stubs.gates import GATES, Result, Status, gate, gate_names, run_all


def find_pyproject(start: Path | None = None) -> Path:
    """Return the nearest ``pyproject.toml`` at or above ``start``."""
    origin = (start or Path.cwd()).resolve()
    for directory in (origin, *origin.parents):
        candidate = directory / 'pyproject.toml'
        if candidate.is_file():
            return candidate
    raise SystemExit(f'no pyproject.toml found at or above {origin}')


def load_config(path: str | Path | None = None) -> StubConfig:
    """Load a :class:`StubConfig` from ``pyproject.toml`` or a Python shim."""
    target = find_pyproject() if path is None else Path(path)
    if target.is_dir() or target.suffix == '.toml':
        return StubConfig.from_pyproject(target)
    module_name = f'_pyo3stubs_config_{uuid.uuid4().hex}'
    spec = importlib.util.spec_from_file_location(module_name, target)
    if spec is None or spec.loader is None:
        raise SystemExit(f'cannot import stub config from {str(target)!r}')
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    factory = getattr(module, 'config', None)
    cfg = factory() if callable(factory) else getattr(module, 'CONFIG', None)
    if not isinstance(cfg, StubConfig):
        raise SystemExit(
            f'{target}: must define `config() -> StubConfig` or `CONFIG: StubConfig`'
        )
    return cfg


def _report(result: Result, config_path: str, *, timed: bool = False) -> int:
    """Print one gate's outcome; 1 when it found violations.

    A gate's time is shown only when it ran alone: under ``check-all`` the
    gates run together and wait on each other's imports, so a fast gate can
    read seconds.
    """
    line = f'{result.line} [{result.elapsed:.1f}s]' if timed else result.line
    if result.status is not Status.VIOLATIONS:
        print(line)
        return 0
    sys.stderr.write(f'{line}\n')
    for error in result.errors:
        sys.stderr.write(f'  {error}\n')
    remedy = result.gate.remedy.replace('<shim>', config_path)
    sys.stderr.write(f'  -> {remedy}\n')
    return 1


def _gen_docs(cfg: StubConfig, config_path: str) -> int:
    """Write runtime docstrings into the stub, and report contract violations.

    The write is unconditional on purpose: running this is how a missing
    docstring gets fixed, so refusing to write when the contract is unmet would
    withhold the remedy. The exit status still carries the violations.
    """
    from pyo3stubs.gen import render_stub_with_docs  # libcst only needed here

    cfg.stub_path.write_text(render_stub_with_docs(cfg), encoding='utf-8')
    print(f'wrote {cfg.stub_path}')
    status = 0
    from pyo3stubs.context import CheckContext

    written = CheckContext(cfg)
    for name in ('doc-contract', 'doc-structure'):
        status |= _report(gate(name).run(written), config_path)
    return status


_INIT_TEST_TEMPLATE = '''\
"""pyo3stubs gates for {package} (one test per gate)."""

import pytest

gate_test = pytest.importorskip('pyo3stubs.testing').gate_test

test_pyo3stubs_gate = gate_test()
'''


def _init(package: str) -> int:
    """Scaffold ``tests/test_stubs.py`` in cwd (derives config from pyproject.toml)."""
    path = Path('tests/test_stubs.py')
    path.parent.mkdir(exist_ok=True)
    if path.exists():
        print(f'{path} already exists; skipping')
        return 0
    path.write_text(_INIT_TEST_TEMPLATE.format(package=package))
    print(f'wrote {path}')
    return 0


def _gate_help() -> str:
    width = max(len(name) for name in gate_names())
    return '\n'.join(
        f'  {entry.name:<{width}}  {entry.summary} [{entry.tier}]' for entry in GATES
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog='pyo3stubs',
        description='Stub/runtime/Rust parity gates for PyO3 packages.',
        epilog=f'gates:\n{_gate_help()}',
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        'command',
        metavar='COMMAND',
        choices=['gen-docs', 'check-all', 'init', 'reference', *gate_names()],
        help='a gate name, or gen-docs / check-all / init / reference',
    )
    parser.add_argument('--config', help='path to pyproject.toml or StubConfig shim')
    parser.add_argument('--package', help='init: the package name to scaffold for')
    args = parser.parse_args(argv)

    if args.command == 'init':
        if not args.package:
            parser.error('init requires --package <name>')
        return _init(args.package)
    if args.command == 'reference':
        if importlib.util.find_spec('libcst') is None:
            parser.error('reference requires LibCST; generate it under CPython')
        from pyo3stubs.reference import render_reference

        sys.stdout.write(render_reference())
        return 0
    config_path = str(args.config) if args.config else str(find_pyproject())
    cfg = load_config(config_path)

    if args.command == 'gen-docs':
        return _gen_docs(cfg, config_path)
    if args.command == 'check-all':
        started = time.perf_counter()
        status = 0
        for result in run_all(cfg):
            status |= _report(result, config_path)
        print(f'check-all: {len(GATES)} gates in {time.perf_counter() - started:.1f}s')
        return status
    return _report(gate(args.command).run(cfg), config_path, timed=True)


if __name__ == '__main__':
    raise SystemExit(main())
