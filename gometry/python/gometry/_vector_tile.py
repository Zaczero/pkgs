"""Admission for vector-tile query names and XY grid preparation."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping  # ruff: ignore[typing-only-standard-library-import] — TileBounds runtime annotations
from dataclasses import dataclass
from itertools import islice
from operator import index
from types import EllipsisType  # ruff: ignore[typing-only-standard-library-import] — runtime signatures use this type
from typing import Any, Literal, SupportsIndex, TypedDict, cast

import numpy as np

from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
    Space,
    Tile,
    _tile_locate_grid,
    box,
)
from gometry._types import FloatScalar, ScalarFloatArray  # ruff: ignore[typing-only-first-party-import] — option annotations resolve at runtime


class TileOptions(TypedDict, total=False):
    extent: SupportsIndex
    buffer: SupportsIndex
    tolerance: FloatScalar | ScalarFloatArray
    method: Literal['vw', 'dp']
    clip: bool | np.bool_
    on_collapse: Literal['omit', 'raise']


class PrepareOptions(TileOptions, total=False):
    drop_zm: bool | np.bool_


def _check_tile_options(options: Mapping[str, object]) -> None:
    """Preparation-only options do not apply to a tile's XY grid policy."""
    if not TileOptions.__optional_keys__.issuperset(options):
        unsupported = options.keys() - TileOptions.__optional_keys__
        raise TypeError(f'unsupported tile option: {min(unsupported)}')


def _extent(value: SupportsIndex) -> int:
    if isinstance(value, (bool, np.bool_)):
        raise TypeError('extent must be a positive uint32')
    result = index(value)
    if not 0 < result <= (1 << 32) - 1:
        raise GeometryError('extent must be a positive uint32')
    return result


def _buffer(value: SupportsIndex) -> int:
    if isinstance(value, (bool, np.bool_)):
        raise TypeError('buffer must be a nonnegative integer')
    result = index(value)
    if result < 0:
        raise GeometryError('buffer must be a nonnegative integer')
    return result


def _names(value: Iterable[str] | None, argument: str) -> list[str] | None:
    if value is None:
        return None
    if isinstance(value, (str, bytes, bytearray)):
        raise TypeError(f'{argument} must be an iterable of names, not a string')
    result = []
    seen = set()
    for name in value:
        if not isinstance(name, str):
            raise TypeError(f'{argument} must contain strings')
        if name not in seen:
            seen.add(name)
            result.append(name)
    return result


@dataclass(frozen=True, slots=True)
class _Policy:
    extent: int
    buffer: int
    tolerance: float
    method: str
    clip: bool
    on_collapse: str
    drop_zm: bool


def _policy(
    *,
    extent: SupportsIndex = 4096,
    buffer: SupportsIndex = 64,
    tolerance: FloatScalar | ScalarFloatArray = 0,
    method: str = 'vw',
    clip: bool | np.bool_ = True,
    on_collapse: str = 'omit',
    drop_zm: bool | np.bool_ = False,
) -> _Policy:
    extent = _extent(extent)
    buffer = _buffer(buffer)
    if not isinstance(clip, (bool, np.bool_)):
        raise TypeError('clip must be boolean')
    if not isinstance(drop_zm, (bool, np.bool_)):
        raise TypeError('drop_zm must be boolean')
    if method not in ('vw', 'dp'):
        raise GeometryError("method must be 'vw' or 'dp'")
    if on_collapse not in ('omit', 'raise'):
        raise GeometryError("on_collapse must be 'omit' or 'raise'")
    if isinstance(tolerance, np.ndarray) and tolerance.ndim != 0:
        raise TypeError('tolerance must be a scalar')
    tolerance = float(cast('Any', tolerance))
    if not math.isfinite(tolerance) or tolerance < 0:
        raise GeometryError('tolerance must be finite and nonnegative')
    return _Policy(
        extent, buffer, tolerance, method, bool(clip), on_collapse, bool(drop_zm)
    )


class TileBounds:
    """A tile rectangle and the coordinate frame in which it is expressed."""

    __slots__ = ('_bounds', '_space')

    _bounds: tuple[float, float, float, float]
    _space: Space

    def __init__(
        self,
        bounds: Iterable[float],
        *,
        space: Space | None = None,
    ) -> None:
        """Define a rectangular tile coordinate frame.

        Parameters
        ----------
        bounds : iterable of float
            The ``(minx, miny, maxx, maxy)`` rectangle, with positive width
            and height.
        space : Space or None, default None
            Complete planar interpretation of the bounds. Omission means an
            unreferenced plane. A geographic CRS is valid with the planar
            model; chart and spherical models are not affine tile frames.

        Returns
        -------
        TileBounds
            The immutable tile rectangle and its coordinate frame.

        Raises
        ------
        TypeError
            If ``space`` is not a Space.
        GeometryError
            If the Space is not Planar or the bounds do not define a rectangle
            with positive width and height.
        """
        bounds = tuple(islice(bounds, 5))
        if len(bounds) != 4:
            raise GeometryError('tile bounds must contain four coordinates')
        rectangle = box(*bounds)
        rectangle_bounds = rectangle.bounds
        assert rectangle_bounds is not None
        minx, miny, maxx, maxy = rectangle_bounds
        if minx >= maxx or miny >= maxy:
            raise GeometryError('tile bounds must have positive width and height')
        space = Space() if space is None else space
        if not isinstance(space, Space):
            raise TypeError('space must be a Space')
        if space.model != 'planar':
            raise GeometryError('tile frames require a planar Space')
        object.__setattr__(self, '_bounds', (minx, miny, maxx, maxy))
        object.__setattr__(self, '_space', space)

    @property
    def bounds(self) -> tuple[float, float, float, float]:
        """The frame rectangle.

        Returns
        -------
        tuple of float
            Bounds as ``(minx, miny, maxx, maxy)``.
        """
        return self._bounds

    @property
    def space(self) -> Space:
        """The complete planar coordinate interpretation.

        Returns
        -------
        Space
            The frame's CRS, model and coordinate epoch.
        """
        return self._space

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError('TileBounds is immutable')

    def __delattr__(self, name: str) -> None:
        raise AttributeError('TileBounds is immutable')

    def __copy__(self) -> TileBounds:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> TileBounds:
        return self

    def __replace__(
        self,
        *,
        bounds: Iterable[float] | EllipsisType = ...,
        space: Space | EllipsisType | None = ...,
    ) -> TileBounds:
        return TileBounds(
            self.bounds if bounds is ... else bounds,
            space=self.space if space is ... else space,
        )

    def __repr__(self) -> str:
        return f'TileBounds({self.bounds!r}, space={self.space!r})'


def locate_grid(
    geometries: GeometryArray[Geometry],
    extent: int,
    tile: Tile | None,
    frame: TileBounds | None,
    target_space: Space | None,
    tolerance: float | None,
    unit: Literal['meters'] | None,
) -> GeometryArray[Geometry]:
    """Locate a local XY column without constructing a codec-specific intermediate."""
    if (tile is None) == (frame is None):
        raise TypeError('choose exactly one tile or frame')
    if tile is not None and not isinstance(tile, Tile):
        raise TypeError('tile must be a Tile')
    if frame is not None and not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    if target_space is not None and not isinstance(target_space, Space):
        raise TypeError('target_space must be a Space')
    address = None if tile is None else (tile.zoom, tile.x, tile.y)
    bounds = None if frame is None else frame.bounds
    geometries = _tile_locate_grid(geometries, bounds, address, extent)
    source_space = (
        Space(crs=3857, model='planar')
        if tile is not None
        else cast('TileBounds', frame).space
    )
    geometries = geometries.with_space(source_space)
    if target_space is not None or tolerance is not None or unit is not None:
        geometries = geometries.to_space(
            source_space if target_space is None else target_space,
            tolerance=tolerance,
            unit=unit,
        )
    return geometries
