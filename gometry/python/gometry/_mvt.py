"""Mapbox Vector Tile feature interchange."""

from __future__ import annotations

import math
import sys
from collections.abc import Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction
from itertools import chain
from operator import index
from types import EllipsisType  # ruff: ignore[typing-only-standard-library-import] — runtime annotations
from typing import (
    Any,
    Literal,
    SupportsIndex,
    TypeAlias,
    Unpack,
    cast,
    overload,
)

import numpy as np

from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
    InvalidGeometryError,
    Space,
    Tile,
    _FeaturePropertyRows,
    _mvt_decode_local,
    _mvt_encode_layers,
    _mvt_layer_payload,
    _mvt_prepare_grid,
    _mvt_validate_inputs,
    _MVTCommandRows,
    _MVTCoverageSource,
    _MVTLayerPayload,
    _MVTOriginalSource,
)
from gometry._types import (
    Buffer,
    Features,
)
from gometry._vector_tile import (
    PrepareOptions,
    TileBounds,
    TileOptions,
    _buffer,
    _check_tile_options,
    _extent,
    _names,
    _Policy,
    _policy,
    locate_grid,
)

_MVTScalar: TypeAlias = str | bool | int | float | None
_MVTFeatures: TypeAlias = Features[Geometry, _MVTScalar, int]
_Ordinary: TypeAlias = Features | Iterable[Features]
_CommandBatch: TypeAlias = tuple[
    _MVTCommandRows, _FeaturePropertyRows, Sequence[int | None]
]
_EncodeSpec: TypeAlias = (
    tuple[str, _MVTLayerPayload]
    | tuple[str, int, Iterable[_CommandBatch]]
    | tuple[
        str, GeometryArray[Geometry | None], _FeaturePropertyRows, Sequence[Any], int
    ]
)


def _outward(value: Fraction, *, upper: bool) -> float:
    limit = Fraction(sys.float_info.max)
    if value <= -limit:
        return -sys.float_info.max
    if value >= limit:
        return sys.float_info.max
    rounded = float(value)
    represented = Fraction(rounded)
    if (upper and represented < value) or (not upper and represented > value):
        return math.nextafter(rounded, math.inf if upper else -math.inf)
    return rounded


class MVTLayer:
    """An immutable feature snapshot in an MVT-local integer grid."""

    __slots__ = ('_extent', '_features', '_payload')

    _extent: int
    _features: _MVTFeatures
    _payload: _MVTLayerPayload | None

    def __init__(self, features: Features, *, extent: SupportsIndex = 4096) -> None:
        """Create a layer from geometry already in the local integer grid.

        Parameters
        ----------
        features : Features
            Local geometries, supported scalar properties, and optional
            unsigned 64-bit integer IDs. Properties and IDs are validated
            even for rows whose missing or empty geometries are omitted.
        extent : int, default 4096
            Positive integer width and height of the tile grid.

        Returns
        -------
        MVTLayer
            The immutable local layer.

        Raises
        ------
        CRSError
            If local geometry has a CRS or coordinate epoch.
        GeometryError
            If the extent, local coordinates, or UTF-8 property text is invalid.
        GeometryTypeError
            If the input contains an unsupported geometry kind.
        TypeError
            If the input or a property or ID has an unsupported type.
        OverflowError
            If an integer property does not fit in the MVT wire range.
        """
        if not isinstance(features, Features):
            raise TypeError('MVTLayer requires Features')
        extent = _extent(extent)
        payload = _mvt_layer_payload(
            features.geometries, features._properties, features.ids, extent
        )
        keep = ~(features.geometries.is_missing | features.geometries.is_empty)
        if not keep.all():
            features = features[keep]
        object.__setattr__(self, '_features', cast('_MVTFeatures', features))
        object.__setattr__(self, '_extent', extent)
        object.__setattr__(self, '_payload', payload)

    @classmethod
    def _from_decoded(cls, features: Features, extent: int) -> MVTLayer:
        result = object.__new__(cls)
        object.__setattr__(result, '_features', cast('_MVTFeatures', features))  # ruff: ignore[unnecessary-dunder-call] — initialize immutable instance
        object.__setattr__(result, '_extent', extent)  # ruff: ignore[unnecessary-dunder-call] — initialize immutable instance
        object.__setattr__(result, '_payload', None)  # ruff: ignore[unnecessary-dunder-call] — initialize immutable instance
        return result

    @property
    def features(self) -> _MVTFeatures:
        """The layer's feature snapshot.

        Returns
        -------
        Features
            Local geometry, sparse properties and optional IDs.
        """
        return self._features

    @property
    def extent(self) -> int:
        """The tile-grid extent.

        Returns
        -------
        int
            Integer width and height of the grid.
        """
        return self._extent

    @property
    def version(self) -> int:
        """The MVT wire version.

        Returns
        -------
        int
            The version number, always 2.
        """
        return 2

    @overload
    def to_features(
        self,
        *,
        tile: Tile,
        target_space: Space | None = None,
        tolerance: float | None = None,
        unit: Literal['meters'] | None = None,
    ) -> _MVTFeatures: ...

    @overload
    def to_features(
        self,
        *,
        frame: TileBounds,
        target_space: Space | None = None,
        tolerance: float | None = None,
        unit: Literal['meters'] | None = None,
    ) -> _MVTFeatures: ...

    def to_features(
        self,
        *,
        tile: Tile | None = None,
        frame: TileBounds | None = None,
        target_space: Space | None = None,
        tolerance: float | None = None,
        unit: Literal['meters'] | None = None,
    ) -> _MVTFeatures:
        """Locate local coordinates in an XYZ tile or custom frame.

        Parameters
        ----------
        tile : Tile
            XYZ address in Web Mercator. Supply exactly one of ``tile`` and
            ``frame``.
        frame : TileBounds
            Custom rectangle and complete planar Space.
        target_space : Space or None, default None
            Additional shape conversion after affine placement in the tile or
            frame Space. Omission retains that Space. An explicit target owns
            its complete CRS, model and epoch; ``epoch=None`` clears the
            placement epoch.
        tolerance : float or None, default None
            Positional objective for shape conversion, in the target Space's
            natural units unless ``unit='meters'``.
        unit : {'meters'} or None, default None
            Unit for the conversion objective, with the ordinary ``to_space``
            meaning. Omitted target means the unchanged placement Space.

        Returns
        -------
        Features
            Located geometries with the layer's properties and IDs.

        Raises
        ------
        CRSError
            If the requested coordinate transformation cannot be performed.
        GeometryError
            If the located geometry cannot be represented.
        """
        geometries = locate_grid(
            self.features.geometries,
            self.extent,
            tile,
            frame,
            target_space,
            tolerance,
            unit,
        )
        return self.features.with_geometries(geometries)

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError('MVTLayer is immutable')

    def __delattr__(self, name: str) -> None:
        raise AttributeError('MVTLayer is immutable')

    def __copy__(self) -> MVTLayer:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> MVTLayer:
        return self

    def __replace__(
        self,
        *,
        features: Features | EllipsisType = ...,
        extent: SupportsIndex | EllipsisType = ...,
    ) -> MVTLayer:
        return MVTLayer(
            self.features if features is ... else features,
            extent=self.extent if extent is ... else extent,
        )

    def __repr__(self) -> str:
        return f'MVTLayer(features={self.features!r}, extent={self.extent})'


@overload
def mvt_query_regions(
    *, tile: Tile, extent: SupportsIndex = 4096, buffer: SupportsIndex = 64
) -> tuple[TileBounds, ...]: ...


@overload
def mvt_query_regions(
    *, frame: TileBounds, extent: SupportsIndex = 4096, buffer: SupportsIndex = 64
) -> tuple[TileBounds, ...]: ...


def mvt_query_regions(
    *,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    extent: SupportsIndex = 4096,
    buffer: SupportsIndex = 64,
) -> tuple[TileBounds, ...]:
    """Return conservative preparation-Space rectangles for clipped tiles.

    Parameters
    ----------
    tile : Tile
        XYZ address. Supply exactly one of ``tile`` and ``frame``.
    frame : TileBounds
        Custom frame to expand.
    extent : int, default 4096
        Positive integer tile-grid extent.
    buffer : int, default 64
        Nonnegative tile-grid buffer.

    Returns
    -------
    tuple of TileBounds
        Conservative query rectangles in the custom frame's Space, or planar
        EPSG:3857 for XYZ tiles. XYZ rectangles may be split at the world seam.
        These are not inverse-projected windows in an arbitrary dataset Space.
    """
    if (tile is None) == (frame is None):
        raise TypeError('choose exactly one tile or frame')
    if tile is not None and not isinstance(tile, Tile):
        raise TypeError('tile must be a Tile')
    if frame is not None and not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    extent = _extent(extent)
    buffer = _buffer(buffer)
    if frame is not None:
        return (
            TileBounds(
                _frame_query_bounds(frame, extent, buffer),
                space=frame.space,
            ),
        )

    assert tile is not None
    regions = _tile_block_regions(
        tile.zoom, tile.x, tile.x, tile.y, tile.y, extent, buffer
    )
    space = Space(crs=3857, model='planar')
    return tuple(TileBounds(bounds, space=space) for bounds in sorted(regions))


def _frame_query_bounds(
    frame: TileBounds, extent: int, buffer: int
) -> tuple[float, float, float, float]:
    minx, miny, maxx, maxy = map(Fraction, frame.bounds)
    margin = buffer + 1
    x_margin = (maxx - minx) * margin / extent
    y_margin = (maxy - miny) * margin / extent
    return (
        _outward(minx - x_margin, upper=False),
        _outward(miny - y_margin, upper=False),
        _outward(maxx + x_margin, upper=True),
        _outward(maxy + y_margin, upper=True),
    )


def _validate_features(
    features: Features,
    *,
    drop_zm: bool,
    coverage: bool,
    row_offset: int = 0,
) -> None:
    _mvt_validate_inputs(
        features.geometries,
        features._properties,
        features.ids,
        len(features),
        row_offset,
    )
    geometries = features.geometries
    active = ~(geometries.is_missing | geometries.is_empty)
    if not coverage:
        invalid = np.flatnonzero(~geometries.is_valid & active)
        if invalid.size:
            raise InvalidGeometryError(
                f'feature {row_offset + int(invalid[0])} is invalid'
            )
    if not drop_zm and ((geometries.has_z | geometries.has_m) & active).any():
        raise InvalidGeometryError('tile preparation requires explicit Z/M removal')


def _capture_source_batch(
    features: Features,
    target: Space,
    *,
    drop_zm: bool,
    row_offset: int = 0,
) -> _MVTOriginalSource:
    _validate_features(features, drop_zm=drop_zm, coverage=False, row_offset=row_offset)
    return _MVTOriginalSource(features.geometries, target, row_offset)


def _concatenate_features(parts: list[Features]) -> Features:
    """Join already-local prepared batches with aligned attributes and IDs."""
    if not parts:
        return Features(GeometryArray([]))
    if len(parts) == 1:
        return parts[0]
    geometries = parts[0].geometries.concat(*(part.geometries for part in parts[1:]))
    properties = _FeaturePropertyRows.concatenate([part._properties for part in parts])
    ids = tuple(chain.from_iterable(part.ids for part in parts))
    id_column = 'id' if any(part._id_column is not None for part in parts) else None
    return Features._from_property_rows(geometries, properties, ids, id_column)


def _compact_features(features: Features) -> Features:
    return Features._from_property_rows(
        features.geometries,
        features._properties._compact(),
        tuple(features.ids),
        features._id_column,
    )


@dataclass(frozen=True, slots=True)
class _SourceData:
    sources: tuple[_MVTOriginalSource, ...] | _MVTCoverageSource
    properties: _FeaturePropertyRows
    ids: Sequence[int | None]
    id_column: str | None
    arrow_schema: Any
    geometry_column: str | None
    target_space: Space


class MVTSource:
    """An immutable original feature source with reusable spatial selection."""

    __slots__ = ('_data', '_policy')

    _data: _SourceData
    _policy: _Policy

    def __init__(
        self,
        features: Features | Iterable[Features],
        *,
        target_space: Space | None = None,
        coverage: bool | np.bool_ = False,
        **options: Unpack[PrepareOptions],
    ) -> None:
        """Snapshot and index a feature collection for repeated tile preparation.

        Parameters
        ----------
        features : Features or iterable of Features
            Input features or batches. Batches are consumed once.
        target_space : Space or None, default None
            Complete planar preparation Space. Omission means planar
            EPSG:3857 without an epoch, as required by XYZ tiles. Source
            geometries retain their original Spaces until actual conversion.
        coverage : bool, default False
            Treat the source as a polygonal coverage and validate it jointly.
        **options
            Settings described in ``mvt_prepare``. ``clip=False`` bypasses
            this source's per-tile spatial selection as well as clipping,
            so every source row is considered for each requested address.

        Returns
        -------
        MVTSource
            The original snapshot and reusable source index.

        Raises
        ------
        CRSError
            If source and target CRS metadata do not admit the requested
            coordinate operation.
        GeometryError
            If preparation settings are invalid, the target Space is not
            planar, or feature properties, geometry, or coverage are invalid.
        """
        if not isinstance(coverage, (bool, np.bool_)):
            raise TypeError('coverage must be boolean')
        policy = _policy(**options)
        target_space = (
            Space(crs=3857, model='planar') if target_space is None else target_space
        )
        if not isinstance(target_space, Space):
            raise TypeError('target_space must be a Space')
        if target_space.model != 'planar':
            raise GeometryError('tile preparation requires a planar target Space')
        parts: list[Features] = []
        sources: list[_MVTOriginalSource] = []
        row_offset = 0
        for batch in (features,) if isinstance(features, Features) else features:
            if not isinstance(batch, Features):
                raise TypeError('source batches must contain Features')
            if coverage:
                _validate_features(
                    batch,
                    drop_zm=policy.drop_zm,
                    coverage=True,
                    row_offset=row_offset,
                )
            else:
                sources.append(
                    _capture_source_batch(
                        batch,
                        target_space,
                        drop_zm=policy.drop_zm,
                        row_offset=row_offset,
                    )
                )
            parts.append(batch)
            row_offset += len(batch)
        properties = (
            parts[0]._properties
            if len(parts) == 1
            else _FeaturePropertyRows.concatenate([part._properties for part in parts])
        )
        ids = cast(
            'Sequence[int | None]',
            (
                parts[0].ids
                if len(parts) == 1
                else tuple(chain.from_iterable(part.ids for part in parts))
            ),
        )
        id_column = (
            parts[0]._id_column
            if len(parts) == 1
            else 'id'
            if any(part._id_column is not None for part in parts)
            else None
        )
        object.__setattr__(
            self,
            '_data',
            _SourceData(
                _MVTCoverageSource(
                    tuple(part.geometries for part in parts), target_space
                )
                if coverage
                else tuple(sources),
                properties,
                ids,
                id_column,
                parts[0]._arrow_schema if len(parts) == 1 else None,
                parts[0]._geometry_column if len(parts) == 1 else None,
                target_space,
            ),
        )
        object.__setattr__(self, '_policy', policy)

    def with_options(self, **options: Unpack[TileOptions]) -> MVTSource:
        """Return another tile policy sharing the source and spatial index.

        Parameters
        ----------
        **options
            Replacement ``extent``, ``buffer``, ``tolerance``, ``method``,
            ``clip``, or ``on_collapse`` settings (see ``mvt_prepare``).
            ``clip=False`` disables per-tile spatial selection and clipping.

        Returns
        -------
        MVTSource
            A source sharing the indexed snapshot with the new tile policy.

        Raises
        ------
        GeometryError
            If a replacement setting is out of range or has an invalid value.
        TypeError
            If an option is unsupported or has the wrong type.
        """
        _check_tile_options(options)
        policy = _policy(
            extent=options.get('extent', self._policy.extent),
            buffer=options.get('buffer', self._policy.buffer),
            tolerance=options.get('tolerance', self._policy.tolerance),
            method=options.get('method', self._policy.method),
            clip=options.get('clip', self._policy.clip),
            on_collapse=options.get('on_collapse', self._policy.on_collapse),
            drop_zm=self._policy.drop_zm,
        )
        result = object.__new__(MVTSource)
        object.__setattr__(result, '_data', self._data)  # ruff: ignore[unnecessary-dunder-call] — initialize immutable instance
        object.__setattr__(result, '_policy', policy)  # ruff: ignore[unnecessary-dunder-call] — initialize immutable instance
        return result

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError('MVTSource is immutable')

    def __delattr__(self, name: str) -> None:
        raise AttributeError('MVTSource is immutable')

    def __copy__(self) -> MVTSource:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> MVTSource:
        return self


@overload
def mvt_prepare(
    features: _Ordinary, *, tile: Tile, **options: Unpack[PrepareOptions]
) -> MVTLayer: ...


@overload
def mvt_prepare(
    features: _Ordinary, *, frame: TileBounds, **options: Unpack[PrepareOptions]
) -> MVTLayer: ...


@overload
def mvt_prepare(features: MVTSource, *, tile: Tile) -> MVTLayer: ...


@overload
def mvt_prepare(features: MVTSource, *, frame: TileBounds) -> MVTLayer: ...


def mvt_prepare(
    features: Features | MVTSource | Iterable[Features],
    *,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    **options: Any,
) -> MVTLayer:
    """Prepare feature geometry on a tile's integer grid.

    Parameters
    ----------
    features : Features, MVTSource or iterable of Features
        Features, a reusable indexed source, or batches of features.
    tile : Tile
        XYZ address. Supply exactly one of ``tile`` and ``frame``.
    frame : TileBounds
        Custom tile frame.
    **options
        An ``MVTSource`` owns its settings and does not accept per-call
        options. For ordinary features the options are:

        - ``extent``: positive unsigned 32-bit grid size, default 4096.
        - ``buffer``: nonnegative integer clipping margin in grid units, default 64.
        - ``tolerance``: finite nonnegative scalar simplification tolerance
          in grid units, default 0 (no simplification).
        - ``method``: ``'vw'`` (Visvalingam-Whyatt, default) or ``'dp'``
          (Douglas-Peucker).
        - ``clip``: boolean, default True. Clip to the tile plus its buffer.
          False retains encodable out-of-buffer geometry from preselected
          rows. On an ``MVTSource``, False also bypasses per-tile spatial
          selection.
        - ``on_collapse``: ``'omit'`` (default) or ``'raise'`` when grid
          preparation collapses a component.
        - ``drop_zm``: boolean, default False. Allow the tile to discard
          Z and M after conversion.

    Returns
    -------
    MVTLayer
        Prepared local integer geometry and aligned properties and IDs.

    Raises
    ------
    TypeError
        For incompatible arguments, non-boolean flags, or unsupported
        property or ID types.
    OverflowError
        If an integer property does not fit in the MVT wire range.
    CRSError
        If the source and tile Spaces do not admit coordinate conversion.
    GeometryError
        If a preparation setting or UTF-8 property string is invalid, or
        geometry cannot be represented on the tile grid.
    GeometryTypeError
        If the input contains an unsupported geometry kind.

    Notes
    -----
    Coordinate conversion uses the original geometry's Space and a positional
    objective of 0.1 continuous grid units for this tile. Coordinates round to
    the nearest integer, with exact ties toward positive infinity, before
    optional simplification. Properties and IDs are checked before omission
    of missing or empty geometries. ``drop_zm=True`` permits Z/M loss in the tile;
    physical source Z still participates in coordinate conversion.
    """
    target = _prepare_target(tile, frame)
    if isinstance(features, MVTSource):
        if options:
            raise TypeError('an MVTSource owns its preparation settings')
        policy = features._policy
    else:
        policy = _policy(**options)
    if isinstance(features, (Features, MVTSource)):
        prepared = _prepare_batch(features, tile, frame, target, 0, policy)
    else:
        parts = []
        for batch, row_offset in _ordinary_batches(features):
            part = _prepare_batch(batch, tile, frame, target, row_offset, policy)
            if len(part):
                parts.append(_compact_features(part))
        prepared = _concatenate_features(parts)
    return MVTLayer._from_decoded(prepared, policy.extent)


def _prepare_target(tile: Tile | None, frame: TileBounds | None) -> Space:
    if (tile is None) == (frame is None):
        raise TypeError('choose exactly one tile or frame')
    if tile is not None:
        if not isinstance(tile, Tile):
            raise TypeError('tile must be a Tile')
        return Space(crs=3857, model='planar')
    if not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    return frame.space


def _ordinary_batches(
    features: _Ordinary,
) -> Generator[tuple[Features, int], None, None]:
    row_offset = 0
    for batch in (features,) if isinstance(features, Features) else features:
        if not isinstance(batch, Features):
            raise TypeError('feature batches must contain Features')
        yield batch, row_offset
        row_offset += len(batch)


@overload
def _prepare_batch(
    features: Features | MVTSource,
    tile: Tile | None,
    frame: TileBounds | None,
    target: Space,
    row_offset: int,
    policy: _Policy,
    *,
    commands: Literal[False] = False,
) -> Features: ...


@overload
def _prepare_batch(
    features: Features | MVTSource,
    tile: Tile | None,
    frame: TileBounds | None,
    target: Space,
    row_offset: int,
    policy: _Policy,
    *,
    commands: Literal[True],
) -> _CommandBatch: ...


def _prepare_batch(
    features: Features | MVTSource,
    tile: Tile | None,
    frame: TileBounds | None,
    target: Space,
    row_offset: int,
    policy: _Policy,
    *,
    commands: bool = False,
) -> Features | _CommandBatch:
    """Send admitted rows to either the local-geometry or wire-command sink."""
    direct_target = None
    native_sources: (
        GeometryArray[Geometry | None]
        | tuple[_MVTOriginalSource, ...]
        | _MVTCoverageSource
    )
    if isinstance(features, MVTSource):
        data = features._data
        data.target_space._validate_compatible(target, 'mvt_prepare')
        native_sources = data.sources
        properties = data.properties
        ids = data.ids
        id_column = data.id_column
        arrow_schema = data.arrow_schema
        geometry_column = data.geometry_column
    else:
        if tile is not None:
            _validate_features(
                features, drop_zm=policy.drop_zm, coverage=False, row_offset=row_offset
            )
            native_sources = features.geometries
            direct_target = target
        else:
            native_sources = (
                _capture_source_batch(
                    features,
                    target,
                    drop_zm=policy.drop_zm,
                    row_offset=row_offset,
                ),
            )
        properties = features._properties
        ids = cast('Sequence[int | None]', features.ids)
        id_column = features._id_column
        arrow_schema = features._arrow_schema
        geometry_column = features._geometry_column
    tile_address = None if tile is None else (tile.zoom, tile.x, tile.y)
    bounds = None if frame is None else frame.bounds
    encoded_buffer = policy.buffer.to_bytes(
        (policy.buffer.bit_length() + 7) // 8, 'little'
    )
    grid_args = (
        native_sources,
        bounds,
        tile_address,
        policy.extent,
        encoded_buffer,
        policy.clip,
        policy.on_collapse == 'raise',
        policy.tolerance,
        policy.method == 'dp',
        row_offset,
        direct_target,
    )
    if commands:
        return _mvt_prepare_grid(*grid_args, commands=True), properties, ids
    prepared, selected = _mvt_prepare_grid(*grid_args)
    selected_rows = tuple(selected)
    return Features._from_property_rows(
        prepared,
        properties._take(selected_rows),
        tuple(ids[row] for row in selected_rows),
        id_column,
        arrow_schema,
        geometry_column,
    )


@overload
def from_mvt(
    data: Buffer,
    *,
    layer: str,
    properties: Iterable[str] | None = None,
    target_space: None = None,
) -> MVTLayer: ...


@overload
def from_mvt(
    data: Buffer,
    *,
    layers: Iterable[str] | None = None,
    properties: Iterable[str] | None = None,
    target_space: None = None,
) -> dict[str, MVTLayer]: ...


@overload
def from_mvt(
    data: Buffer,
    *,
    layer: str,
    tile: Tile,
    properties: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> _MVTFeatures: ...


@overload
def from_mvt(
    data: Buffer,
    *,
    layer: str,
    frame: TileBounds,
    properties: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> _MVTFeatures: ...


@overload
def from_mvt(
    data: Buffer,
    *,
    tile: Tile,
    layers: Iterable[str] | None = None,
    properties: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> dict[str, _MVTFeatures]: ...


@overload
def from_mvt(
    data: Buffer,
    *,
    frame: TileBounds,
    layers: Iterable[str] | None = None,
    properties: Iterable[str] | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> dict[str, _MVTFeatures]: ...


def from_mvt(
    data: Buffer,
    *,
    layer: str | None = None,
    layers: Iterable[str] | None = None,
    properties: Iterable[str] | None = None,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    target_space: Space | None = None,
    tolerance: float | None = None,
    unit: Literal['meters'] | None = None,
) -> MVTLayer | dict[str, MVTLayer] | _MVTFeatures | dict[str, _MVTFeatures]:
    """Decode raw MVT bytes into local or located feature layers.

    Parameters
    ----------
    data : buffer
        One uncompressed byte buffer. Decompress compressed tile data first.
    layer : str or None
        Select one named layer and return it directly.
    layers : iterable of str or None
        Select named layers, returning a mapping. Mutually exclusive with
        ``layer``; if both are omitted, all layers are returned. Pass a
        sequence such as ``["places"]``, not a bare string. Repeated names
        are selected once.
    properties : iterable of str or None, default None
        Property names to retain, or ``None`` for all properties. Unknown
        fields are skipped and repeated names are selected once. Pass an
        iterable of names, not a bare string.
    tile : Tile or None
        Locate geometries in an XYZ tile. Mutually exclusive with ``frame``.
    frame : TileBounds or None
        Locate geometries in a custom frame.
    target_space : Space or None, default None
        Additional actual shape conversion after locating the grid in its
        planar tile/frame Space. Omission retains the placement Space; an
        explicit target supplies its complete model and epoch, including
        clearing the placement epoch with ``epoch=None``. Requires a tile
        or frame.
    tolerance : float or None
        Positional objective for located shape conversion, with the ordinary
        ``to_space`` meaning rather than tile-grid simplification units.
    unit : {'meters'} or None
        Unit for that objective. Omitted target retains the placement Space.

    Returns
    -------
    MVTLayer, Features or dict
        Local layers by default, or located features when a tile or frame is
        supplied. A single ``layer`` returns that value rather than a mapping.

    Raises
    ------
    CRSError
        If located geometries cannot be transformed to the requested frame.
    GeometryError
        If decoded geometry is invalid.
    ParseError
        If the vector tile is malformed.
    KeyError
        If a requested layer does not exist.
    """
    if layer is not None and layers is not None:
        raise TypeError('layer and layers are mutually exclusive')
    if tile is not None and frame is not None:
        raise TypeError('tile and frame are mutually exclusive')
    if (
        tile is None
        and frame is None
        and (target_space is not None or tolerance is not None or unit is not None)
    ):
        raise TypeError('conversion options require a tile or frame')
    if target_space is not None and not isinstance(target_space, Space):
        raise TypeError('target_space must be a Space')
    if tile is not None and not isinstance(tile, Tile):
        raise TypeError('tile must be a Tile')
    if frame is not None and not isinstance(frame, TileBounds):
        raise TypeError('frame must be a TileBounds')
    if layer is not None and not isinstance(layer, str):
        raise TypeError('layer must be a string')
    selected = [layer] if layer is not None else _names(layers, 'layers')
    fields = _names(properties, 'properties')
    decoded = _mvt_decode_local(data, selected, fields)
    result = {
        name: MVTLayer._from_decoded(features, extent)
        for name, (features, extent) in decoded.items()
    }
    if tile is not None or frame is not None:
        located = (
            {
                name: value.to_features(
                    tile=tile, target_space=target_space, tolerance=tolerance, unit=unit
                )
                for name, value in result.items()
            }
            if tile is not None
            else {
                name: value.to_features(
                    frame=cast('TileBounds', frame),
                    target_space=target_space,
                    tolerance=tolerance,
                    unit=unit,
                )
                for name, value in result.items()
            }
        )
        return located[layer] if layer is not None else located
    return result[layer] if layer is not None else result


@overload
def to_mvt(
    values: _Ordinary, *, layer: str, tile: Tile, **options: Unpack[PrepareOptions]
) -> bytes: ...


@overload
def to_mvt(
    values: _Ordinary,
    *,
    layer: str,
    frame: TileBounds,
    **options: Unpack[PrepareOptions],
) -> bytes: ...


@overload
def to_mvt(
    values: Mapping[str, _Ordinary], *, tile: Tile, **options: Unpack[PrepareOptions]
) -> bytes: ...


@overload
def to_mvt(
    values: Mapping[str, _Ordinary],
    *,
    frame: TileBounds,
    **options: Unpack[PrepareOptions],
) -> bytes: ...


@overload
def to_mvt(values: MVTSource, *, layer: str, tile: Tile) -> bytes: ...


@overload
def to_mvt(values: MVTSource, *, layer: str, frame: TileBounds) -> bytes: ...


@overload
def to_mvt(values: Mapping[str, _Ordinary | MVTSource], *, tile: Tile) -> bytes: ...


@overload
def to_mvt(
    values: Mapping[str, _Ordinary | MVTSource], *, frame: TileBounds
) -> bytes: ...


@overload
def to_mvt(values: MVTLayer, *, layer: str) -> bytes: ...


@overload
def to_mvt(values: Mapping[str, MVTLayer]) -> bytes: ...


def to_mvt(
    values: MVTLayer
    | Features
    | MVTSource
    | Iterable[Features]
    | Mapping[str, MVTLayer | Features | MVTSource | Iterable[Features]],
    *,
    layer: str | None = None,
    tile: Tile | None = None,
    frame: TileBounds | None = None,
    **options: Any,
) -> bytes:
    """Prepare and encode feature data as an uncompressed vector tile.

    Parameters
    ----------
    values : MVTLayer, Features, MVTSource, iterable or mapping
        A single layer or a mapping of names to layer inputs. Ordinary
        features are prepared in the supplied tile or frame; local layers
        are encoded directly.
    layer : str
        Name of a single layer. Omit for a mapping of layers.
    tile : Tile
        XYZ address used to prepare ordinary or source features.
    frame : TileBounds
        Custom tile frame, mutually exclusive with ``tile``.
    **options
        Preparation settings for ordinary features; see ``mvt_prepare``.
        Use ``clip=False`` for preselected ordinary features that may lie
        outside the buffered tile. Preparation rounds exact half-grid ties
        toward positive infinity. Local layers and indexed sources do not
        accept per-call settings; an indexed source owns its clipping policy.

    Returns
    -------
    bytes
        Uncompressed MVT data.

    Raises
    ------
    TypeError
        For invalid layer arguments or unsupported property or ID types.
    OverflowError
        If an integer property does not fit in the MVT wire range.
    GeometryError
        If layer names repeat, property text is not valid UTF-8, or geometry
        cannot be encoded on the tile grid. See ``mvt_prepare`` for preparation
        errors.
    """
    layers: Mapping[str, MVTLayer | Features | MVTSource | Iterable[Features]]
    if not isinstance(values, Mapping):
        if layer is None:
            raise TypeError('a single layer requires layer= as its name')
        if not isinstance(layer, str):
            raise TypeError('layer must be a string')
        layers = {layer: values}
    else:
        if layer is not None:
            raise TypeError('layer= is only valid for a single MVT layer')
        layers = cast(
            'Mapping[str, MVTLayer | Features | MVTSource | Iterable[Features]]',
            values,
        )
    if options and any(isinstance(value, MVTSource) for value in layers.values()):
        raise TypeError('source layers do not accept common preparation settings')
    return _mvt_encode_layers(_tile_layer_specs(layers.items(), tile, frame, options))


def _tile_layer_specs(
    layers: Iterable[tuple[str, MVTLayer | MVTSource | _Ordinary]],
    tile: Tile | None,
    frame: TileBounds | None,
    options: Mapping[str, Any],
) -> Generator[_EncodeSpec, None, None]:
    seen = set()
    target = None
    ordinary_policy = None
    for name, value in layers:
        if not isinstance(name, str):
            raise TypeError('layers must map string names to feature inputs')
        if name in seen:
            raise GeometryError(f'duplicate layer name {name!r}')
        seen.add(name)
        if isinstance(value, MVTLayer):
            if tile is not None or frame is not None or options:
                raise TypeError('local MVT layers do not accept preparation settings')
            if type(value) is MVTLayer and value._payload is not None:
                yield name, value._payload
            else:
                features = value.features
                yield (
                    name,
                    features.geometries,
                    features._properties,
                    features.ids,
                    value.extent,
                )
            continue
        if target is None:
            target = _prepare_target(tile, frame)
        if isinstance(value, MVTSource):
            policy = value._policy
            yield (
                name,
                policy.extent,
                (_prepare_batch(value, tile, frame, target, 0, policy, commands=True),),
            )
        else:
            if ordinary_policy is None:
                ordinary_policy = _policy(**options)
            yield (
                name,
                ordinary_policy.extent,
                _command_batches(value, tile, frame, target, ordinary_policy),
            )


def _command_batches(
    features: _Ordinary,
    tile: Tile | None,
    frame: TileBounds | None,
    target: Space,
    policy: _Policy,
) -> Generator[_CommandBatch, None, None]:
    for batch, row_offset in _ordinary_batches(features):
        yield _prepare_batch(
            batch, tile, frame, target, row_offset, policy, commands=True
        )


def _tile_block_regions(
    zoom: int,
    xmin: int,
    xmax: int,
    ymin: int,
    ymax: int,
    extent: int,
    buffer: int,
) -> list[tuple[float, float, float, float]]:
    world = Fraction(math.pi * 6_378_137)
    period = 2 * world
    span = (1 << zoom) * extent
    margin = buffer + 1
    left = -world + period * (xmin * extent - margin) / span
    right = -world + period * ((xmax + 1) * extent + margin) / span
    top = world - period * (ymin * extent - margin) / span
    bottom = world - period * ((ymax + 1) * extent + margin) / span
    if right - left >= period:
        intervals = [(-world, world)]
    else:
        start = left - ((left + world) // period) * period
        end = start + right - left
        intervals = (
            [(start, end)] if end <= world else [(start, world), (-world, end - period)]
        )
    return [
        (
            _outward(start, upper=False),
            _outward(bottom, upper=False),
            _outward(end, upper=True),
            _outward(top, upper=True),
        )
        for start, end in intervals
    ]


def _start_tile_generator(
    generator: Generator[tuple[Tile, bytes] | None, None, None],
) -> Generator[tuple[Tile, bytes], None, None]:
    # CPython 3.12 does not clear an unstarted generator's frame on close.
    # Suspend before consuming any input so close releases the retained sources.
    next(generator)
    return cast('Generator[tuple[Tile, bytes], None, None]', generator)


@overload
def mvt_tiles(
    sources: Mapping[str, MVTSource], *, tiles: Iterable[Tile]
) -> Generator[tuple[Tile, bytes], None, None]: ...


@overload
def mvt_tiles(
    sources: Mapping[str, MVTSource],
    *,
    min_zoom: SupportsIndex,
    max_zoom: SupportsIndex,
) -> Generator[tuple[Tile, bytes], None, None]: ...


def mvt_tiles(
    sources: Mapping[str, MVTSource],
    *,
    tiles: Iterable[Tile] | None = None,
    min_zoom: SupportsIndex | None = None,
    max_zoom: SupportsIndex | None = None,
) -> Generator[tuple[Tile, bytes], None, None]:
    """Generate addressed tiles lazily, or traverse nonempty tiles in zoom order.

    Parameters
    ----------
    sources : mapping of str to MVTSource
        Named layers indexed in EPSG:3857 without an epoch.
    tiles : iterable of Tile
        Explicit addresses to generate in input order, including empty tiles.
        Do not combine with a zoom range.
    min_zoom : int
        First zoom level for automatic traversal.
    max_zoom : int
        Last zoom level for automatic traversal. Both zoom bounds are
        inclusive and must lie between 0 and 29. Automatic traversal requires
        clipped sources and omits empty tiles.

    Returns
    -------
    generator of (Tile, bytes)
        Tile addresses and their uncompressed MVT data.

    Raises
    ------
    GeometryError
        If the automatic zoom range is invalid or any source disables clipping.
    CRSError
        If a source Space is incompatible with planar EPSG:3857 without an epoch.
    TypeError
        If layer or tile types are invalid, or explicit addresses and a zoom
        range are combined.
    """
    if not isinstance(sources, Mapping):
        raise TypeError('sources must map layer names to MVTSource objects')
    layers = tuple(sources.items())
    if any(
        not isinstance(name, str) or not isinstance(source, MVTSource)
        for name, source in layers
    ):
        raise TypeError('sources must map layer names to MVTSource objects')
    xyz_space = Space(crs=3857, model='planar')
    for _, source in layers:
        source._data.target_space._validate_compatible(xyz_space, 'mvt_tiles')
    if tiles is not None:
        if min_zoom is not None or max_zoom is not None:
            raise TypeError('tiles cannot be combined with a zoom range')
        iterator = iter(tiles)
        named_layers = dict(layers)

        def explicit() -> Generator[tuple[Tile, bytes] | None, None, None]:
            yield None
            for tile in iterator:
                if not isinstance(tile, Tile):
                    raise TypeError('tiles must contain Tile objects')
                yield tile, to_mvt(named_layers, tile=tile)

        return _start_tile_generator(explicit())
    if min_zoom is None or max_zoom is None:
        raise TypeError('supply tiles or both min_zoom and max_zoom')
    if isinstance(min_zoom, (bool, np.bool_)) or isinstance(max_zoom, (bool, np.bool_)):
        raise TypeError('zoom must be an integer from 0 to 29')
    low, high = index(min_zoom), index(max_zoom)
    if not 0 <= low <= high <= 29:
        raise GeometryError('zoom range must be within 0 through 29')
    if any(not source._policy.clip for _, source in layers):
        raise GeometryError('automatic tile traversal requires clip=True')

    def automatic() -> Generator[tuple[Tile, bytes] | None, None, None]:
        yield None

        def visit(
            zoom: int, xmin: int, xmax: int, ymin: int, ymax: int
        ) -> Generator[tuple[Tile, bytes], None, None]:
            possible = False
            for _, source in layers:
                policy = source._policy
                regions = _tile_block_regions(
                    zoom, xmin, xmax, ymin, ymax, policy.extent, policy.buffer
                )
                data_sources = source._data.sources
                snapshots = (
                    (data_sources,)
                    if isinstance(data_sources, _MVTCoverageSource)
                    else data_sources
                )
                if any(snapshot.candidates(regions, True) for snapshot in snapshots):
                    possible = True
                    break
            if not possible:
                return
            if xmin != xmax:
                middle = (xmin + xmax) // 2
                yield from visit(zoom, xmin, middle, ymin, ymax)
                yield from visit(zoom, middle + 1, xmax, ymin, ymax)
            elif ymin != ymax:
                middle = (ymin + ymax) // 2
                yield from visit(zoom, xmin, xmax, ymin, middle)
                yield from visit(zoom, xmin, xmax, middle + 1, ymax)
            else:
                tile = Tile(x=xmin, y=ymin, zoom=zoom)
                encoded = _mvt_encode_layers(
                    _tile_layer_specs(layers, tile, None, {}), skip_empty=True
                )
                if encoded:
                    yield tile, encoded

        for zoom in range(low, high + 1):
            yield from visit(zoom, 0, (1 << zoom) - 1, 0, (1 << zoom) - 1)

    return _start_tile_generator(automatic())
