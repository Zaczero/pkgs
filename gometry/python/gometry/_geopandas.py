"""geopandas round-trip helpers — thin glue over WKB + CRS."""

from __future__ import annotations

from collections.abc import Hashable, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, TypeAlias, overload

from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
)
from gometry._optional import missing_optional_dependency

if TYPE_CHECKING:
    from collections.abc import Generator
    from types import EllipsisType

    import geopandas as gpd
    import pandas as pd

    from gometry._types import Features

_IndexLabels: TypeAlias = Sequence[Hashable]

_GEOPANDAS_INSTALL = "install the 'gometry[geopandas]' extra"


@contextmanager
def _geopandas_import() -> Generator[None, None, None]:
    """Keep the install hint local to a failed import, not a failed conversion."""
    try:
        yield
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error,
            'geopandas',
            f'geopandas interop requires geopandas; {_GEOPANDAS_INSTALL}',
        ) from error


def _require_planar_geometry(values: GeometryArray[Geometry | None]) -> None:
    if values.space.model != 'planar':
        raise GeometryError(
            'GeoPandas uses planar geometry; convert non-Planar Space before export'
        )


def _crs_to_geopandas(crs: object | None) -> str | None:
    if crs is None:
        return None
    return str(crs)


@overload
def from_geopandas(
    data: gpd.GeoSeries,
    *,
    geometry: None = None,
    id_column: EllipsisType | None = ...,
) -> GeometryArray[Geometry | None]: ...


@overload
def from_geopandas(
    data: gpd.GeoDataFrame,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
) -> Features: ...


def from_geopandas(
    data: gpd.GeoSeries | gpd.GeoDataFrame,
    *,
    geometry: str | None = None,
    id_column: str | EllipsisType | None = ...,
) -> GeometryArray[Geometry | None] | Features:
    """Convert a GeoSeries to geometries or a GeoDataFrame to aligned features.

    Parameters
    ----------
    data : GeoSeries or GeoDataFrame
        The geometry series or feature table to snapshot.
    geometry : str, optional
        Active geometry column in a GeoDataFrame. Defaults to its active column.
    id_column : str or None, optional
        Feature ID column. When omitted, use the ``gometry:feature_id`` entry
        in the frame's ``attrs``; explicit None disables the ID role.
        DataFrame indexes and columns named ``id`` are never guessed.

    Returns
    -------
    GeometryArray or Features
        Geometry series or aligned feature snapshot, with CRS retained.

    Raises
    ------
    ModuleNotFoundError
        If geopandas is not installed.
    TypeError
        If the input is not a ``GeoSeries`` or ``GeoDataFrame``, or a column
        name is not a string. Timezone-aware pandas datetime columns must
        be exactly representable as Python datetimes. For nanosecond precision,
        use ``Features.from_columns`` with a typed Arrow array instead.
    GeometryError
        If column names are duplicated, the geometry column is missing or
        ambiguous, or ``id_column`` is missing or names the geometry column.
    """
    with _geopandas_import():
        import geopandas as gpd

    if isinstance(data, gpd.GeoSeries):
        if geometry is not None or (id_column is not None and id_column is not ...):
            raise TypeError('geometry and id_column require a GeoDataFrame')
        return GeometryArray(data.array)
    if not isinstance(data, gpd.GeoDataFrame):
        raise TypeError(
            'expected geopandas.GeoSeries or geopandas.GeoDataFrame, '
            f'got {type(data).__name__}; use from_pandas for a '
            'pandas Series'
        )

    frame = data
    if id_column is ...:
        id_column = frame.attrs.get('gometry:feature_id')
    names = list(frame.columns)
    if any(not isinstance(name, str) for name in names):
        raise TypeError('GeoDataFrame column names must be strings')
    if len(set(names)) != len(names):
        raise GeometryError('GeoDataFrame column names must be unique')
    geometry_name = frame.active_geometry_name if geometry is None else geometry
    if geometry_name is None:
        candidates = [name for name in names if isinstance(frame[name], gpd.GeoSeries)]
        if len(candidates) != 1:
            raise GeometryError(
                'select a geometry column when none or several are present'
            )
        geometry_name = candidates[0]
    if not isinstance(geometry_name, str) or geometry_name not in names:
        raise GeometryError('geometry must name a geometry column')
    series = frame[geometry_name]
    if not isinstance(series, gpd.GeoSeries):
        raise TypeError(f'column {geometry_name!r} is not a geometry column')
    if id_column is not None and (
        not isinstance(id_column, str)
        or id_column not in names
        or id_column == geometry_name
    ):
        raise GeometryError('id_column must name a non-geometry column')

    from gometry._types import (
        Features,
        _snapshot_feature_columns,
        _snapshot_feature_ids,
    )

    geometries = GeometryArray(series.array)
    columns = {
        name: frame[name] for name in names if name not in (geometry_name, id_column)
    }
    ids = None if id_column is None else _dataframe_ids(frame[id_column])
    return Features._from_property_rows(
        geometries,
        _snapshot_feature_columns(columns, len(frame)),
        _snapshot_feature_ids(ids, len(frame)),
        id_column,
        None,
        geometry_name,
    )


def _dataframe_ids(series: Any) -> Any:
    import numpy as np

    # Only the GeoDataFrame ID role treats ordinary float/object NaN as missing.
    # Extension arrays keep their own masks through shared column admission.
    if series.dtype.kind in 'Mm':
        raise TypeError('feature ids must be strings, numbers, or None')
    if isinstance(series.dtype, np.dtype) and series.hasnans:
        return series.to_numpy(dtype=object, na_value=None)
    return series


@overload
def to_geopandas(
    values: GeometryArray[Geometry | None],
    *,
    index: pd.Index | _IndexLabels | None = None,
    name: Hashable | None = None,
) -> gpd.GeoSeries: ...


@overload
def to_geopandas(
    values: Features,
    *,
    index: pd.Index | _IndexLabels | None = None,
    geometry: str | None = None,
    id_column: str | None = None,
) -> gpd.GeoDataFrame: ...


def to_geopandas(
    values: GeometryArray[Geometry | None] | Features,
    *,
    index: pd.Index | _IndexLabels | None = None,
    name: Hashable | None = None,
    geometry: str | None = None,
    id_column: str | None = None,
) -> gpd.GeoSeries | gpd.GeoDataFrame:
    """Convert geometries or aligned features to a geopandas object.

    Parameters
    ----------
    values : GeometryArray or Features
        Planar geometries or a feature table with aligned attributes.
    index : sequence or pandas.Index, optional
        One label per output row, in order. Defaults to a RangeIndex.
    name : hashable, optional
        GeoSeries name for a GeometryArray.
    geometry, id_column : str or None, optional
        Output names for Features only. Defaults retain the geometry and ID
        names. Supplying ``id_column`` requires an existing ID column.

    Returns
    -------
    GeoSeries or GeoDataFrame
        ``GeoSeries`` for a ``GeometryArray``, or ``GeoDataFrame`` for
        ``Features``. Each geometry column retains its CRS.

    Raises
    ------
    GeometryError
        If an exported geometry array has a non-Planar Space, if Shapely
        cannot retain its declared coordinate axes, or if the
        geometry or feature ID column name conflicts with another column.
    GeometryTypeError
        If a geometry column contains curves or surfaces. Use ``linearize()``
        to choose a simple-feature representation first.
    ModuleNotFoundError
        If geopandas is not installed.
    """
    if isinstance(values, GeometryArray):
        if geometry is not None or id_column is not None:
            raise TypeError('geometry and id_column require Features')
        return values.to_geopandas(index=index, name=name)
    with _geopandas_import():
        import geopandas as gpd
    from gometry._types import Features, _pandas_index

    if isinstance(values, Features):
        if name is not None:
            raise TypeError('name applies only to GeometryArray, not Features')
        _require_planar_geometry(values.geometries)
        import pandas as pd

        from gometry._feature_arrow import _export_columns
        from gometry._feature_columns import property_column

        geometry_name, role_name, columns = _export_columns(
            values, geometry=geometry, id_column=id_column
        )
        for column_name, column_values in columns.items():
            if isinstance(column_values, GeometryArray):
                columns[column_name] = to_geopandas(column_values)
            else:
                columns[column_name] = property_column(
                    pd, column_values, 'pandas', column_name
                )
        if role_name is not None:
            columns[role_name] = pd.Series(list(values.ids), dtype=object)
        columns[geometry_name] = to_geopandas(values.geometries)
        frame = gpd.GeoDataFrame(columns, geometry=geometry_name)
        if index is not None:
            # Constructor index= would reindex each Series by label.
            frame.index = _pandas_index(index)
        if role_name is not None:
            frame.attrs['gometry:feature_id'] = role_name
        return frame

    raise TypeError('expected GeometryArray or Features')


def _to_geoseries(
    geometry_array: GeometryArray[Geometry | None],
    index: pd.Index | _IndexLabels | None,
    name: Hashable | None,
) -> gpd.GeoSeries:
    """Materialize the simple-feature array admitted by the native method."""
    from gometry._types import _pandas_index

    _require_planar_geometry(geometry_array)
    with _geopandas_import():
        import geopandas as gpd
    import shapely

    if (
        not hasattr(shapely, 'has_m') or shapely.geos_version < (3, 12, 0)
    ) and geometry_array.has_m.any():
        raise GeometryError(
            'to_geopandas: preserving M requires Shapely >= 2.1 with GEOS >= 3.12'
        )

    # One vectorized shapely decode of the batched WKB beats a per-blob loop.
    geoms = shapely.from_wkb(geometry_array.to_wkb())
    return gpd.GeoSeries(
        geoms,
        index=None if index is None else _pandas_index(index),
        name=name,
        crs=_crs_to_geopandas(geometry_array.crs),
    )
