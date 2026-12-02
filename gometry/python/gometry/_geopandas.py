"""geopandas round-trip helpers — thin glue over WKB + CRS."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, overload

from gometry._lib import (
    Geometry,
    GeometryArray,
    GeometryError,
    from_wkb,
)
from gometry._optional import missing_optional_dependency

if TYPE_CHECKING:
    from collections.abc import Generator
    from types import EllipsisType

    import geopandas as gpd

    from gometry._types import Features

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
        name is not a string.
    GeometryError
        If column names are duplicated, the geometry column is missing or
        ambiguous, or ``id_column`` is missing or names the geometry column.
    """
    with _geopandas_import():
        import geopandas as gpd

    if isinstance(data, gpd.GeoSeries):
        if geometry is not None or (id_column is not None and id_column is not ...):
            raise TypeError('geometry and id_column require a GeoDataFrame')
        return _from_geoseries(data)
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

    geometries = _from_geoseries(series)
    columns: dict[str, Any] = {}
    for name in names:
        if name in (geometry_name, id_column):
            continue
        column = frame[name]
        columns[name] = (
            _from_geoseries(column)
            if isinstance(column, gpd.GeoSeries)
            else _dataframe_values(column)
        )
    ids = None if id_column is None else _dataframe_ids(frame[id_column])
    return Features._from_property_rows(
        geometries,
        _snapshot_feature_columns(columns, len(frame)),
        _snapshot_feature_ids(ids, len(frame)),
        id_column,
        None,
        geometry_name,
    )


def _from_geoseries(series: gpd.GeoSeries) -> GeometryArray[Geometry | None]:
    # Vectorized WKB export in one shapely C call beats a per-element
    # ``geom.wkb`` Python loop by ~11x on a 10k shapely-backed GeoSeries.
    wkb_values = series.to_wkb()
    crs = _crs_to_geopandas(series.crs)
    return from_wkb(wkb_values, crs=crs)


def _dataframe_ids(series: Any) -> Any:
    # pandas can represent missing identifiers with NaN, even in an object column.
    # Do not box ordinary dense numeric IDs or coerce timestamps into epoch integers.
    if series.dtype.kind in 'Mm':
        raise TypeError('feature ids must be strings, numbers, or None')
    if series.hasnans:
        return series.to_numpy(dtype=object, na_value=None)
    return series.to_numpy()


def _dataframe_values(series: Any) -> Any:
    """Keep native dense columns bulk; normalize pandas null sentinels."""
    import pandas as pd

    values = (
        series.to_numpy(dtype=object, na_value=None)
        if pd.api.types.is_extension_array_dtype(series.dtype) and series.isna().any()
        else series.to_numpy()
    )
    if values.dtype.kind != 'O':
        return values
    return tuple(
        None if value is pd.NA or value is pd.NaT else value for value in values
    )


@overload
def to_geopandas(
    values: GeometryArray[Geometry | None],
) -> gpd.GeoSeries: ...


@overload
def to_geopandas(values: Features) -> gpd.GeoDataFrame: ...


def to_geopandas(
    values: GeometryArray[Geometry | None] | Features,
) -> gpd.GeoSeries | gpd.GeoDataFrame:
    """Convert geometries or aligned features to a geopandas object.

    Parameters
    ----------
    values : GeometryArray or Features
        Planar geometries or a feature table with aligned attributes.

    Returns
    -------
    GeoSeries or GeoDataFrame
        ``GeoSeries`` for a ``GeometryArray``, or ``GeoDataFrame`` for
        ``Features``. Each geometry column retains its CRS.

    Raises
    ------
    GeometryError
        If any exported geometry array has a non-Planar Space, or if the
        geometry or feature ID column name conflicts with another column.
    GeometryTypeError
        If a geometry column contains curves or surfaces. Use ``linearize()``
        to choose a simple-feature representation first.
    ModuleNotFoundError
        If geopandas is not installed.
    """
    if isinstance(values, GeometryArray):
        return values.to_geopandas()
    with _geopandas_import():
        import geopandas as gpd
    from gometry._lib import _ArrowColumn
    from gometry._types import Features

    if isinstance(values, Features):
        _require_planar_geometry(values.geometries)
        from gometry._feature_arrow import _property_columns

        features = values
        geometry_name = features._geometry_column or 'geometry'
        columns = _property_columns(features)
        if geometry_name in columns:
            raise GeometryError(
                f'geometry column {geometry_name!r} conflicts with a property'
            )
        for name, column_values in columns.items():
            if isinstance(column_values, GeometryArray):
                columns[name] = to_geopandas(column_values)
            elif isinstance(column_values, _ArrowColumn):
                import pandas as pd

                columns[name] = pd.Series(list(column_values), dtype=object)
        if features._id_column is not None:
            if features._id_column in columns or features._id_column == geometry_name:
                raise GeometryError('feature ID column conflicts with another column')
            import pandas as pd

            columns[features._id_column] = pd.Series(list(features.ids), dtype=object)
        columns[geometry_name] = to_geopandas(features.geometries)
        frame = gpd.GeoDataFrame(columns, geometry=geometry_name)
        if features._id_column is not None:
            frame.attrs['gometry:feature_id'] = features._id_column
        return frame

    raise TypeError('expected GeometryArray or Features')


def _to_geoseries(geometry_array: GeometryArray[Geometry | None]) -> gpd.GeoSeries:
    """Materialize the simple-feature array admitted by the native method."""
    _require_planar_geometry(geometry_array)
    with _geopandas_import():
        import geopandas as gpd
    from shapely import from_wkb

    # One vectorized shapely decode of the batched WKB beats a per-blob loop.
    geoms = from_wkb(geometry_array.to_wkb())
    return gpd.GeoSeries(geoms, crs=_crs_to_geopandas(geometry_array.crs))
