"""Consistent violation formatting and allowlist-rot checks.

Every violation starts with a navigable ``path:line`` location when available,
and every allowlist is checked for unused entries.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import ast
    from collections.abc import Iterable
    from pathlib import Path

    from pyo3stubs.config import Reasons


class Findings(list[str]):  # ruff: ignore[subclass-builtin] - An annotated list; inherited mutation is intentional.
    """A gate's violations and how many subjects it examined finding them.

    A ``list`` subclass so the violations and examined count stay coupled;
    distinguishes a clean run from ``nothing to check`` when a gate finds zero
    subjects.
    """

    __slots__ = ('examined',)

    def __init__(
        self, violations: Iterable[str] = (), *, examined: int | None = None
    ) -> None:
        super().__init__(violations)
        #: Subjects looked at; None where the notion does not apply (mypy
        #: checks the stub as a whole, not a countable set of things).
        self.examined = examined


def loc(path: Path | str, node: ast.stmt | ast.expr) -> str:
    """``path:line`` prefix for a violation anchored at ``node``."""
    return f'{path}:{node.lineno}'


def unused_allowlist_errors(
    label: str, allowlist: Reasons, used: Iterable[str], *, why: str = 'is unused'
) -> list[str]:
    """One violation per allowlist entry nothing needed this run.

    ``why`` names what the gate learned — an entry can be stale because the
    surface it named is gone, or because it came back inside the rule.
    """
    return [
        f'{label} allowlist entry {name!r} {why} — drop it'
        for name in sorted(set(allowlist) - set(used))
    ]
