"""Shape-preserving PostgreSQL arrays. The flat values are in database element order."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Generic, TypeAlias, TypeVar, cast

from gres._lib import array_dimensions, array_to_list

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

_T = TypeVar('_T')
_T_co = TypeVar('_T_co', covariant=True)
_Nested: TypeAlias = '_T_co | list[_Nested[_T_co]]'


@dataclass(frozen=True, slots=True, init=False)
class Array(Generic[_T_co]):
    """Shape-preserving PostgreSQL array owning flat elements, dimension lengths, and lower bounds. Empty arrays have no axes."""

    values: tuple[_T_co, ...]
    dimensions: tuple[int, ...]
    lower_bounds: tuple[int, ...]

    def __init__(
        self,
        values: Iterable[_T_co],
        *,
        dimensions: Sequence[int] | None = None,
        lower_bounds: Sequence[int] | None = None,
    ) -> None:
        flat = tuple(values)
        shape, bounds = array_dimensions(len(flat), dimensions, lower_bounds)
        object.__setattr__(self, 'values', flat)
        object.__setattr__(self, 'dimensions', shape)
        object.__setattr__(self, 'lower_bounds', bounds)

    def to_list(self: Array[_T]) -> list[_Nested[_T]]:
        """Return nested lists in storage order, deliberately discarding lower bounds."""
        return cast('list[_Nested[_T]]', array_to_list(self.values, self.dimensions))
