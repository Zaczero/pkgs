"""Optional lonboard visualization glue using the Arrow capsule interface."""

from __future__ import annotations

import itertools
import math
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeAlias, overload

from gometry._lib import (
    CellArray,
    GeohashCell,
    Geometry,
    GeometryArray,
    GeometryError,
    H3Cell,
    S2Cell,
    Space,
    Tile,
    _FeaturePropertyColumn,
)
from gometry._optional import missing_optional_dependency
from gometry._types import Features, mapping_as_dict

# Runtime annotation resolution supplies the installed optional namespaces.
if TYPE_CHECKING:
    import pyarrow as pa
    from lonboard import Map

_MapCell: TypeAlias = H3Cell | S2Cell | GeohashCell | Tile

_LONBOARD_INSTALL = "install the 'gometry[viz]' extra"
_lonboard_available: bool | None = None
_VIZ_DEFAULTS: dict[str, dict[str, Any]] = {
    'scatterplot_kwargs': {
        'get_fill_color': [28, 119, 195],
        'radius_min_pixels': 4,
        'radius_max_pixels': 18,
        'opacity': 0.9,
        'pickable': True,
        'auto_highlight': True,
    },
    'path_kwargs': {
        'get_color': [24, 102, 172],
        'width_min_pixels': 2,
        'width_max_pixels': 8,
        'opacity': 0.9,
        'pickable': True,
        'auto_highlight': True,
    },
    'polygon_kwargs': {
        'get_fill_color': [70, 145, 209, 80],
        'get_line_color': [24, 102, 172, 220],
        'line_width_min_pixels': 1,
        'opacity': 0.5,
        'pickable': True,
        'auto_highlight': True,
    },
    'map_kwargs': {'height': 520},
}


def _lonboard_importable() -> bool:
    global _lonboard_available
    if _lonboard_available is None:
        try:
            import lonboard  # ruff: ignore[unused-import]
        except ModuleNotFoundError as error:
            if error.name != 'lonboard' and not (error.name or '').startswith(
                'lonboard.'
            ):
                raise
            _lonboard_available = False
        else:
            _lonboard_available = True
    return _lonboard_available


def _require_lonboard() -> Any:
    try:
        import lonboard
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error,
            'lonboard',
            f'interactive map visualization requires lonboard; {_LONBOARD_INSTALL}',
        ) from error
    return lonboard


def _is_map_suitable(arr: GeometryArray[Geometry | None]) -> bool:
    if len(arr) == 0:
        return False
    bounds = arr.total_bounds
    if bounds is None or not all(math.isfinite(v) for v in bounds):
        return False
    return arr.crs is not None


def _array_for_map(
    arr: GeometryArray[Geometry | None],
) -> GeometryArray[Geometry | None]:
    crs = arr.crs
    assert crs is not None
    target = Space(crs=4326, model='planar')
    if arr.space == target:
        return arr
    return arr.to_space(target)


def _attribute_table(
    attributes: Any, row_count: int, geometry_name: str = 'geometry'
) -> Any | None:
    if attributes is None:
        return None
    import numpy as np
    from arro3.core import Array, ChunkedArray, DataType, Table, dictionary_dictionary

    from gometry._feature_columns import arro3_property_column, map_attribute
    from gometry._lib import _ArrowColumn

    def hover_values(column: ChunkedArray) -> ChunkedArray:
        # Lonboard rechunks before display. Combining distinct dictionaries
        # can overflow their index type, and its Parquet transport cannot
        # encode null labels. Decode to the actual Arrow label type first.
        if DataType.is_dictionary(column.type) and column.num_chunks:
            labels = dictionary_dictionary(column.chunk(0))
            if column.num_chunks > 1 or labels.null_count:
                return column.cast(labels.type)
        return column

    if isinstance(attributes, Mapping) or callable(getattr(attributes, 'keys', None)):
        # Accept keys()-only mappings and reject repeated keys.
        columns = mapping_as_dict(attributes)
        if geometry_name in columns:
            raise GeometryError(
                f'attributes must not contain the geometry column {geometry_name!r}'
            )
        if not columns:
            return None
        arrays = []
        names = []
        # Iterate mapping items (bounded by its own keys); bound non-Arrow
        # columns to row_count+1 so infinite iterators terminate.
        for name, values in columns.items():
            if not isinstance(name, str):
                raise TypeError('attribute column names must be strings')
            array: Array | ChunkedArray
            values = map_attribute(name, values)
            if isinstance(values, _ArrowColumn):
                array = ChunkedArray([
                    Array.from_arrow(chunk) for chunk in values._chunks()
                ])
            elif hasattr(values, '__arrow_c_array__') or hasattr(
                values, '__arrow_c_stream__'
            ):
                array = ChunkedArray.from_arrow(values)
            else:
                # Inferring with np.asarray first can turn True into 1 or round
                # an integer before the Arrow exporter ever sees the value.
                if not isinstance(values, np.ndarray):
                    values = list(itertools.islice(values, row_count + 1))
                array = arro3_property_column(name, values)
            # Table.from_arrays requires identical batch boundaries.
            if isinstance(array, ChunkedArray):
                array = hover_values(array).combine_chunks()
            names.append(name)
            arrays.append(array)
        table = Table.from_arrays(arrays, names=names)
    elif hasattr(attributes, '__arrow_c_stream__'):
        table = Table.from_arrow(attributes)
        for i, column in enumerate(table.columns):
            decoded = hover_values(column)
            if decoded is not column:
                table = table.set_column(i, table.column_names[i], decoded)
    else:
        raise TypeError(
            'attributes must be an Arrow table, mapping of columns, or None'
        )
    if geometry_name in table.column_names:
        raise GeometryError(
            f'attributes must not contain the geometry column {geometry_name!r}'
        )
    if table.num_rows != row_count:
        raise GeometryError(
            f'attributes length {table.num_rows} does not match geometry length {row_count}'
        )
    return table


def _lonboard_data(
    arr: GeometryArray[Geometry | None],
    attributes: Any | None,
    geometry_name: str = 'geometry',
) -> Any:
    if attributes is None and geometry_name == 'geometry':
        return arr
    from arro3.core import Array, Table

    # Import the native GeoArrow capsule directly.  `GeometryArray.to_arrow()`
    # intentionally materializes a PyArrow object and therefore belongs to the
    # `arrow` extra; visualization needs only lonboard's own arro3 dependency.
    column = Array.from_arrow(arr)
    if attributes is None:
        return Table.from_arrays([column], names=[geometry_name])
    return attributes.add_column(0, geometry_name, column)


def _viz_kwargs(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """Merge gometry's readable defaults with caller-supplied layer options."""
    configured = dict(kwargs)
    for name, defaults in _VIZ_DEFAULTS.items():
        values = configured.get(name)
        configured[name] = dict(defaults) | ({} if values is None else dict(values))
    return configured


def _lonboard_viz(
    arr: GeometryArray[Geometry | None],
    attributes: Any | None,
    *,
    geometry_name: str = 'geometry',
    **kwargs: Any,
) -> Any:
    """Hand lonboard one Arrow-compatible geometry object."""
    lonboard = _require_lonboard()
    configured = _viz_kwargs(kwargs)
    return lonboard.viz(_lonboard_data(arr, attributes, geometry_name), **configured)


@overload
def explore(
    values: Features,
    *,
    attributes: None = None,
    geometry: str | None = None,
    id_column: str | None = None,
    **kwargs: Any,
) -> Map: ...


@overload
def explore(
    values: Geometry | GeometryArray[Geometry | None] | _MapCell | CellArray,
    *,
    attributes: pa.Table | Mapping[str, Any] | None = None,
    geometry: str | None = None,
    id_column: None = None,
    **kwargs: Any,
) -> Map: ...


def explore(
    values: Geometry | GeometryArray[Geometry | None] | _MapCell | CellArray | Features,
    *,
    attributes: pa.Table | Mapping[str, Any] | None = None,
    geometry: str | None = None,
    id_column: str | None = None,
    **kwargs: Any,
) -> Map:
    """Build an interactive lonboard map from geometries, cells, or aligned features.

    Geometries are handed to lonboard through the Arrow capsule interface.
    Reprojection, attribute assembly, and widget construction may allocate.

    Parameters
    ----------
    values : Geometry, GeometryArray, Features, Cell, or CellArray
        Input geometries, discrete grid cells, or aligned feature data. A
        scalar geometry or cell is wrapped as a one-row array.
    attributes : Arrow table or mapping, optional
        Aligned feature columns carried into lonboard. Feature collections
        already own their attributes and do not accept this argument.
    geometry : str or None, optional
        Output geometry column name. Defaults to the imported name for
        ``Features`` or ``'geometry'`` otherwise.
    id_column : str or None, optional
        Output name for the existing feature ID column. Use this when a
        property would otherwise have the same name as the ID.
    kwargs : mapping, optional
        Keyword arguments forwarded to ``lonboard.viz``. The default map keeps
        points, lines, and polygons visually distinct and makes features
        inspectable on hover. Pass ``scatterplot_kwargs``, ``path_kwargs``,
        ``polygon_kwargs``, or ``map_kwargs`` to tailor individual settings.

    Returns
    -------
    lonboard.Map
        Interactive map widget for further customization.

    Raises
    ------
    ModuleNotFoundError
        If lonboard is not installed.
    TypeError
        If ``values`` is not a ``Geometry``, ``GeometryArray``, ``Features``,
        grid cell, or ``CellArray``, or if ``attributes`` is supplied with
        ``Features``, has incompatible column values or ``id_column`` is
        supplied without ``Features``.
    GeometryError
        If the input is empty, CRS-free, lacks finite bounds, or has misaligned
        or conflicting attribute columns, or has no ID column to rename.
    OverflowError
        If integer attribute values cannot fit a single Arrow integer type.
    """
    if geometry is not None and not isinstance(geometry, str):
        raise TypeError('geometry must be a column name or None')
    if id_column is not None and not isinstance(values, Features):
        raise TypeError('id_column requires Features')
    geometry_name = 'geometry' if geometry is None else geometry
    if isinstance(values, Features):
        if attributes is not None:
            raise TypeError('Features already contain attributes')
        from gometry._feature_arrow import _export_columns

        arr = values.geometries
        geometry_name, role_name, columns = _export_columns(
            values, geometry=geometry, id_column=id_column, classify=False
        )
        if role_name is not None:
            columns[role_name] = (
                values.ids._snapshot(detach=False)
                if isinstance(values.ids, _FeaturePropertyColumn)
                else values.ids
            )
        attributes = columns
    elif isinstance(values, GeometryArray):
        arr = values
    elif isinstance(values, Geometry):
        arr = GeometryArray([values])
    elif isinstance(values, CellArray):
        arr = values.polygon
    elif isinstance(values, _MapCell):
        arr = GeometryArray([values.polygon])
    else:
        raise TypeError(
            'explore() expects a Geometry, GeometryArray, Features, Cell, or CellArray'
        )

    if not _is_map_suitable(arr):
        raise GeometryError(
            'explore() requires a non-empty array with a CRS and finite bounds'
        )

    display_arr = _array_for_map(arr)
    attribute_table = _attribute_table(attributes, len(display_arr), geometry_name)
    return _lonboard_viz(
        display_arr, attribute_table, geometry_name=geometry_name, **kwargs
    )


_AUTO_MAP_MAX_ROWS = 100_000


def array_repr_html(arr: GeometryArray[Geometry | None]) -> str | None:
    """Return standalone lonboard HTML, or ``None`` to fall back to SVG."""
    if (
        not _lonboard_importable()
        or len(arr) > _AUTO_MAP_MAX_ROWS
        or not _is_map_suitable(arr)
    ):
        return None

    try:
        display_arr = _array_for_map(arr)
    except (GeometryError, OverflowError, ValueError):
        return None
    # Widget-state serialization runs in lonboard's worker pool after this call
    # returns. Materialize the Arrow object so workers do not outlive the
    # direct C-capsule handoff owned by ``display_arr``.
    try:
        data: pa.Array | GeometryArray[Geometry | None]
        data = display_arr.to_arrow()
    except ModuleNotFoundError:
        # Without PyArrow, lonboard serializes the direct capsule through arro3.
        data = display_arr
    return _require_lonboard().viz(data, **_viz_kwargs({})).to_html(title='gometry map')
