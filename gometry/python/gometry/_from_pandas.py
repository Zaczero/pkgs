"""Import-cheap pandas conversion entry point."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from gometry._lib import (
    Geometry,
    GeometryArray,
)

if TYPE_CHECKING:
    import pandas as pd


def from_pandas(series: pd.Series) -> GeometryArray[Geometry | None]:
    """Import a pandas Series of geometries.

    A Series backed by ``GeometryExtensionArray`` shares its native storage
    without copying. An ordinary object-dtype Series imports Geometry objects,
    WKB buffers, geometry mappings, and ``__geo_interface__`` rows; pandas
    missing values become missing geometry rows. A Series backed by
    ``pd.ArrowDtype`` imports its GeoArrow extension column through
    ``from_arrow``, preserving Arrow chunks and geometry metadata.

    Parameters
    ----------
    series : pandas.Series
        A geometry Series backed by gometry storage, GeoArrow ``ArrowDtype``, or
        geometry-like object rows. A GeoSeries or a Series backed by GeoPandas
        storage retains its CRS. Use ``from_geopandas`` for a full GeoDataFrame.

    Returns
    -------
    GeometryArray
        Imported geometries, with pandas nulls mapped to missing rows.

    Raises
    ------
    ModuleNotFoundError
        If pandas is not installed.
    TypeError
        If a row is not a supported geometry representation, or an Arrow-backed
        Series does not contain a supported GeoArrow geometry column.
    """
    from gometry._pandas import GeometryExtensionArray, pd

    if not isinstance(series, pd.Series):
        raise TypeError(f'expected pandas.Series, got {type(series).__name__}')

    data = series.array
    if isinstance(data, GeometryExtensionArray):
        return data.geometry_array
    if isinstance(series.dtype, pd.ArrowDtype):
        from gometry import from_arrow

        return from_arrow(cast('pd.arrays.ArrowExtensionArray', data).__arrow_array__())
    return GeometryArray(series)
