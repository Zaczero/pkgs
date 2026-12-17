"""Owned PostgreSQL ranges. Bound comparison and canonicalization belong to the database subtype."""

from __future__ import annotations

import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import (
    Any,
    Generic,
    Self,
    SupportsIndex,
    overload,
)

from gres._types import RangeBounds  # ruff: ignore[typing-only-first-party-import] - get_type_hints(Range)

if sys.version_info >= (3, 13):
    from typing import TypeVar
else:
    from typing_extensions import TypeVar

_T_co = TypeVar('_T_co', covariant=True, default=object)
_T = TypeVar('_T')
_KEEP: Any = object()
"""Marks a `__replace__` argument as omitted; `None` is a meaningful unbounded endpoint."""


@dataclass(frozen=True, slots=True, init=False, match_args=False)
class Range(Generic[_T_co]):
    """A pair of optional endpoints. `None` means unbounded; only `Range.empty()` is empty."""

    __match_args__ = ('lower', 'upper')
    lower: _T_co | None
    upper: _T_co | None
    bounds: RangeBounds
    is_empty: bool

    def __init__(
        self,
        lower: _T_co | None = None,
        upper: _T_co | None = None,
        *,
        bounds: RangeBounds = '[)',
    ) -> None:
        if bounds not in ('()', '(]', '[)', '[]'):
            raise ValueError("bounds must be '()', '(]', '[)', or '[]'")
        left = lower is not None and bounds[0] == '['
        right = upper is not None and bounds[1] == ']'
        object.__setattr__(self, 'lower', lower)
        object.__setattr__(self, 'upper', upper)
        object.__setattr__(
            self,
            'bounds',
            ('[]' if right else '[)') if left else ('(]' if right else '()'),
        )
        object.__setattr__(self, 'is_empty', False)

    @classmethod
    def empty(cls) -> Self:
        """Return the empty range, distinct from `Range()` and SQL `NULL`."""
        result = cls()
        object.__setattr__(result, 'is_empty', True)  # ruff: ignore[unnecessary-dunder-call] - initialize a frozen value before publishing it.
        return result

    def __bool__(self) -> bool:
        return not self.is_empty

    def __replace__(
        self: Range[_T],
        /,
        *,
        lower: _T | None = _KEEP,
        upper: _T | None = _KEEP,
        bounds: RangeBounds = _KEEP,
    ) -> Range[_T]:
        """Return a copy with new endpoints or bounds, normalized as the constructor does.

        The empty range has no endpoints or bounds, so changing one raises `ValueError`.
        """
        if self.is_empty:
            if lower is _KEEP and upper is _KEEP and bounds is _KEEP:
                return self
            raise ValueError('the empty range has no endpoints or bounds to replace')
        return Range(
            self.lower if lower is _KEEP else lower,
            self.upper if upper is _KEEP else upper,
            bounds=self.bounds if bounds is _KEEP else bounds,
        )

    def __repr__(self) -> str:
        if self.is_empty:
            return 'Range.empty()'
        return f'Range({self.lower!r}, {self.upper!r}, bounds={self.bounds!r})'


@dataclass(frozen=True, slots=True, init=False, match_args=False)
class MultiRange(Sequence[Range[_T_co]]):
    """An immutable sequence of ranges; input order is preserved without merging or sorting."""

    _ranges: tuple[Range[_T_co], ...]

    def __init__(self, ranges: Iterable[Range[_T_co]] = ()) -> None:
        values = tuple(ranges)
        if not all(isinstance(value, Range) for value in values):  # pyright: ignore[reportUnnecessaryIsInstance] - validate untyped callers.
            raise TypeError('MultiRange elements must be Range values')
        object.__setattr__(self, '_ranges', values)

    def __len__(self) -> int:
        return len(self._ranges)

    @overload
    def __getitem__(self, index: SupportsIndex, /) -> Range[_T_co]: ...
    @overload
    def __getitem__(self, index: slice, /) -> MultiRange[_T_co]: ...
    def __getitem__(
        self, index: SupportsIndex | slice, /
    ) -> Range[_T_co] | MultiRange[_T_co]:
        if isinstance(index, slice):
            return MultiRange(self._ranges[index])
        return self._ranges[index]

    def __repr__(self) -> str:
        return f'MultiRange({self._ranges!r})'

    def __replace__(
        self: MultiRange[_T], /, *, ranges: Iterable[Range[_T]] = _KEEP
    ) -> MultiRange[_T]:
        """Return a copy holding `ranges`, validated as the constructor does."""
        return self if ranges is _KEEP else MultiRange(ranges)
