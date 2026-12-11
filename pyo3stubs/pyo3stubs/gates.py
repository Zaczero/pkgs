"""Single gate registry: CLI, pytest, and check-all share this list.

Every gate is one :class:`Gate` record in :data:`GATES`; CLI, pytest, and
``check-all`` all read from this table.

Two properties this file is responsible for:

**A gate that cannot run says so.** Disabled and inactive (its config is unset)
are distinct outcomes, and none of them prints success.

**A gate that crashes is a violation, not an abort.** Collectors are wrapped at
this boundary, so one broken gate reports itself with its raising frame while
the remaining gates still run — and the exit status is still non-zero.
"""

from __future__ import annotations

import dataclasses
import time
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import StrEnum
from importlib import import_module
from itertools import repeat
from typing import TYPE_CHECKING, cast

from pyo3stubs.context import CheckContext
from pyo3stubs.report import Findings

if TYPE_CHECKING:
    from pyo3stubs.config import StubConfig

Collector = Callable[[CheckContext], list[str]]


def _collector(
    module: str, name: str = 'collect_errors', *, config_only: bool = False
) -> Collector:
    """Defer optional gate imports until the selected gate actually runs."""

    def collect(ctx: CheckContext) -> list[str]:
        collector = getattr(import_module(module), name)
        if config_only:
            return cast('Callable[[StubConfig], list[str]]', collector)(ctx.cfg)
        return cast('Collector', collector)(ctx)

    return collect


class Status(StrEnum):
    """Why a gate produced the result it did."""

    OK = 'ok'
    VIOLATIONS = 'violations'
    #: ``StubConfig.disabled_gates`` turned it off.
    DISABLED = 'disabled'
    #: Its activating config field is unset, so there is nothing to check.
    INACTIVE = 'inactive'
    #: Active and configured, but this project has none of what it inspects.
    NOTHING_TO_CHECK = 'nothing to check'

    @property
    def description(self) -> str:
        """User-facing meaning shared by the CLI reference and pytest adapter."""
        return _STATUS_DESCRIPTIONS[self]


_STATUS_DESCRIPTIONS = {
    Status.OK: 'The gate ran and found no violations.',
    Status.VIOLATIONS: 'The gate found one or more contract violations.',
    Status.DISABLED: 'StubConfig.disabled_gates explicitly disabled this gate.',
    Status.INACTIVE: 'The optional gate has no non-empty activating configuration.',
    Status.NOTHING_TO_CHECK: (
        'The gate ran, but its configured input contained no subjects to inspect.'
    ),
}


def _plural(noun: str, count: int) -> str:
    return noun if count == 1 else f'{noun}s'


@dataclass(frozen=True, slots=True)
class Gate:
    """One check: what it is, what turns it on, and what to do when it fails."""

    name: str
    collect: Collector
    #: One line for ``--help``: what the gate proves.
    summary: str
    #: Printed when the gate is clean.
    success: str
    #: What the user should do about a violation.
    remedy: str
    #: Additional tools, runtime modules, or source inputs this gate reads.
    requirements: tuple[str, ...] = ()
    #: Singular noun for what the gate inspects, for the "n examined" report.
    #: Every one of these pluralises with a plain `s`.
    subject: str = ''
    #: ``StubConfig`` field that activates it; empty means always-on. The
    #: field activates the gate when it is set *and* non-empty.
    activated_by: str = ''

    @property
    def tier(self) -> str:
        return 'always-on' if not self.activated_by else f'needs {self.activated_by}'

    def blocked_by(self, cfg: StubConfig) -> Status | None:
        """Why this gate will not run against ``cfg``, or None if it will."""
        if self.name in cfg.disabled_gates:
            return Status.DISABLED
        if self.activated_by and not getattr(cfg, self.activated_by):
            return Status.INACTIVE
        return None

    def run(self, cfg: StubConfig | CheckContext) -> Result:
        """Run the gate, turning any crash into a violation of its own."""
        ctx = CheckContext.for_input(cfg)
        blocked = self.blocked_by(ctx.cfg)
        if blocked is not None:
            return Result(self, blocked, [], None)
        started = time.perf_counter()
        result = self._outcome(ctx)
        return dataclasses.replace(result, elapsed=time.perf_counter() - started)

    def _outcome(self, ctx: CheckContext) -> Result:
        try:
            errors = self.collect(ctx)
        except Exception as exc:
            frame = traceback.extract_tb(exc.__traceback__)[-1]
            return Result(
                self,
                Status.VIOLATIONS,
                [
                    (
                        f'{self.name}: gate could not run: {type(exc).__name__}: '
                        f'{exc} (at {frame.filename}:{frame.lineno})'
                    )
                ],
                None,
            )
        examined = errors.examined if isinstance(errors, Findings) else None
        if errors:
            return Result(self, Status.VIOLATIONS, errors, examined)
        status = Status.NOTHING_TO_CHECK if examined == 0 else Status.OK
        return Result(self, status, errors, examined)


@dataclass(frozen=True, slots=True)
class Result:
    """One gate's outcome against one config."""

    gate: Gate
    status: Status
    errors: list[str]
    #: Subjects the gate inspected; None where counting does not apply.
    examined: int | None = None
    #: Wall seconds the gate ran; zero when it did not run.
    elapsed: float = 0.0

    @property
    def line(self) -> str:
        """One-line summary, whatever the outcome."""
        if self.status is Status.OK:
            counted = (
                f' ({self.examined} {_plural(self.gate.subject, self.examined)})'
                if self.examined is not None
                else ''
            )
            return f'{self.gate.name}: {self.gate.success}{counted}'
        if self.status is Status.NOTHING_TO_CHECK:
            return (
                f'{self.gate.name}: nothing to check — this project has no '
                f'{_plural(self.gate.subject, 0)}'
            )
        if self.status is Status.DISABLED:
            return f'{self.gate.name}: disabled by StubConfig.disabled_gates'
        if self.status is Status.INACTIVE:
            return (
                f'{self.gate.name}: inactive — set a non-empty '
                f'StubConfig.{self.gate.activated_by} to run it'
            )
        return f'{self.gate.name}: {len(self.errors)} problem(s)'


def _gen_docs_sync(ctx: CheckContext) -> list[str]:
    from pyo3stubs.doc_contract import missing_docs
    from pyo3stubs.gen import render_stub_with_docs

    missing, _ = missing_docs(ctx)
    errors = list(missing)
    if ctx.stub_text == render_stub_with_docs(ctx):
        return errors
    errors.append(f'{ctx.cfg.stub_path}: stub docstrings are stale')
    return errors


_GEN_DOCS = 'run `pyo3stubs gen-docs --config <shim>`'

#: Every gate, in the order they run.
GATES: tuple[Gate, ...] = (
    Gate(
        name='validity',
        collect=_collector(
            'pyo3stubs.oracle', 'collect_validity_errors', config_only=True
        ),
        summary='the stub type-checks on its own (mypy)',
        success='stub validity OK: mypy-clean',
        remedy='fix the stub until mypy is clean',
        requirements=('mypy',),
    ),
    Gate(
        name='pyright',
        collect=_collector(
            'pyo3stubs.oracle', 'collect_pyright_errors', config_only=True
        ),
        summary='the stub type-checks under pyright',
        success='pyright OK: stub is clean',
        remedy="fix the stub until pyright is clean, under the project's own "
        '[tool.pyright] settings',
        requirements=('pyright and its Node.js-based checker',),
        subject='checked file',
    ),
    Gate(
        name='structural',
        collect=_collector('pyo3stubs.structural'),
        summary='overload hygiene, finality, signature coverage, __match_args__',
        success='structural checks OK',
        remedy='see each violation; they name the exact stub line',
        requirements=('compiled extension',),
        subject='stub definition',
    ),
    Gate(
        name='text-signature',
        collect=_collector('pyo3stubs.text_signature'),
        summary='text_signature agrees with Rust and exposes declared defaults',
        success='text_signature OK: matches signature attributes',
        remedy='correct the Rust attribute that documents the wrong shape',
        requirements=('Rust source', 'tree-sitter-rust'),
        subject='text_signature attribute',
    ),
    Gate(
        name='surface',
        collect=_collector('pyo3stubs.surface', config_only=True),
        summary='one operation keeps one option block on every surface',
        success='surface parity OK',
        remedy='add the missing option, or register the divergence with a reason',
        requirements=('configured Python classes or modules',),
        activated_by='surface',
        subject='shared operation',
    ),
    Gate(
        name='duality',
        collect=_collector('pyo3stubs.duality'),
        summary='array method returns are derived from the scalar contract',
        success='scalar↔array duality OK',
        remedy='fix the array return, or exempt it with a reason',
        requirements=('configured class pairs in the stub',),
        activated_by='duality',
        subject='method pair',
    ),
    Gate(
        name='token-vocabulary',
        collect=_collector('pyo3stubs.token_vocabulary'),
        summary='stub Literal unions match the runtime token enums',
        success='token vocabulary OK',
        remedy='regenerate the Literal alias from the runtime vocabulary',
        requirements=(
            'Rust source and tree-sitter-rust',
            'compiled extension vocabulary export',
            'configured Literal module',
        ),
        activated_by='tokens',
        subject='token enum',
    ),
    Gate(
        name='leaked-types',
        collect=_collector('pyo3stubs.leaked_types'),
        summary='every reachable pyclass is registered and publicly stubbed',
        success='no leaked types',
        remedy='register the class, add a public stub class, or allowlist it',
        requirements=('Rust source and tree-sitter-rust', 'compiled extension'),
        subject='pyclass export',
    ),
    Gate(
        name='rust-nullability',
        collect=_collector('pyo3stubs.rust_nullability'),
        summary='every Option<..> Rust surface admits None in the stub',
        success='rust nullability OK: every Option surface admits None',
        remedy='widen the stub annotation with `| None`',
        requirements=('Rust source and tree-sitter-rust',),
        subject='Option surface',
    ),
    Gate(
        name='doc-contract',
        collect=_collector('pyo3stubs.doc_contract'),
        summary='every public symbol is documented, exactly once',
        success='doc contract OK',
        remedy='document it in the Rust `///` comment, or in the stub override',
        requirements=(
            'Rust source and tree-sitter-rust',
            'compiled extension',
        ),
        subject='public symbol',
    ),
    Gate(
        name='doc-structure',
        collect=_collector('pyo3stubs.doc_structure'),
        summary='documented prose covers callable signatures and descriptor results',
        success='doc structure OK',
        remedy='document the parameter, or the return, in the Rust `///`',
        requirements=(
            'Rust source and tree-sitter-rust',
            'compiled extension',
        ),
        subject='documented member',
    ),
    Gate(
        name='gen-docs-sync',
        collect=_gen_docs_sync,
        summary='stub docstrings match the runtime ones',
        success='stub docstrings in sync',
        remedy=_GEN_DOCS,
        requirements=(
            'Rust source and tree-sitter-rust',
            'compiled extension',
            'LibCST',
        ),
    ),
    Gate(
        name='stubtest',
        collect=_collector(
            'pyo3stubs.oracle', 'collect_stubtest_errors', config_only=True
        ),
        summary='the stub matches the compiled runtime (mypy.stubtest)',
        success='stubtest OK: stub matches the runtime',
        remedy='fix the stub, or add a stubtest allowlist entry',
        requirements=('mypy.stubtest', 'compiled extension'),
    ),
)


def gate_names() -> tuple[str, ...]:
    """Every registered gate name, in registry order."""
    return tuple(gate.name for gate in GATES)


def gate(name: str) -> Gate:
    """One gate by name; raises ``KeyError`` for an unknown one."""
    for entry in GATES:
        if entry.name == name:
            return entry
    raise KeyError(name)


def run_all(cfg: StubConfig) -> tuple[Result, ...]:
    """Every gate against ``cfg``, concurrently, reported in ``GATES`` order.

    The mypy-backed gates spend their time in subprocesses and the rest in
    short Python passes, so running them together costs about the slowest
    gate rather than the sum. All in-process gates read one lazy snapshot.
    """
    with ThreadPoolExecutor(max_workers=len(GATES)) as pool:
        return tuple(pool.map(Gate.run, GATES, repeat(CheckContext(cfg))))
