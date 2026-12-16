"""pandas extension storage and explicit conversion interop."""

from __future__ import annotations

import importlib
import subprocess
import sys
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo

import gometry as gm
import numpy as np
import pytest

from tests._support import canon

pd = pytest.importorskip('pandas', reason='pandas is an optional interop dependency')
from_pandas = importlib.import_module('gometry._from_pandas').from_pandas
_pandas = importlib.import_module('gometry._pandas')
GeometryDtype = _pandas.GeometryDtype
GeometryExtensionArray = _pandas.GeometryExtensionArray
to_pandas = _pandas.to_pandas


@pytest.fixture
def geopandas_available() -> None:
    pytest.importorskip(
        'geopandas', reason='GeoPandas is an optional interop dependency'
    )


@pytest.fixture
def points() -> gm.GeometryArray:
    return gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)),
        gm.Point(2, 3, space=gm.Space(crs=4326)),
    ])


def test_geometry_dtype_is_registered_for_string_construction() -> None:
    assert isinstance(GeometryDtype(), pd.api.extensions.ExtensionDtype)
    assert GeometryDtype.name == 'gometry.geometry'
    assert GeometryDtype.type is gm.Geometry
    assert pd.api.types.pandas_dtype('gometry.geometry') == GeometryDtype()


def test_geometry_dtype_string_series_and_astype(points: gm.GeometryArray) -> None:
    values = [points[0], None, points[2]]

    series = pd.Series(values, dtype='gometry.geometry')
    converted = pd.Series(values).astype('gometry.geometry')

    assert isinstance(series.array, GeometryExtensionArray)
    assert series.dtype == converted.dtype == GeometryDtype()
    assert list(series) == values
    assert list(converted) == values


def test_pandas_dtype_registration_stays_lazy_until_adapter_use() -> None:
    subprocess.run(
        [
            sys.executable,
            '-c',
            """
import sys
import gometry as gm

assert 'pandas' not in sys.modules
values = gm.points([1.0, 2.0], [3.0, 4.0])
series = values.to_pandas()
assert 'pandas' in sys.modules
assert series.dtype.name == 'gometry.geometry'
import pandas as pd
assert pd.api.types.pandas_dtype('gometry.geometry') == series.dtype
print(gm.__file__)
""",
        ],
        check=True,
    )


def test_geometry_dtype_from_arrow_roundtrip(points: gm.GeometryArray) -> None:
    pa = pytest.importorskip('pyarrow')
    source = to_pandas(points, name='geometry')
    table = pa.Table.from_pandas(source.to_frame())
    restored = GeometryDtype().__from_arrow__(table['geometry'])
    table_restored = table.to_pandas()['geometry']

    assert canon(restored.geometry_array) == canon(points)
    assert restored.geometry_array.crs.same_as(points.crs, mode='exact')
    assert isinstance(table_restored.array, GeometryExtensionArray)
    assert canon(table_restored.array.geometry_array) == canon(points)

    arrow = points.to_arrow()
    chunked = pa.chunked_array([arrow.slice(0, 1), arrow.slice(1)])
    rebuilt = GeometryDtype().__from_arrow__(chunked)
    assert canon(rebuilt.geometry_array) == canon(points)


def test_to_pandas(points: gm.GeometryArray) -> None:
    series = to_pandas(points)
    assert isinstance(series.dtype, GeometryDtype)
    assert len(series) == 3
    assert isinstance(series.array, GeometryExtensionArray)


@pytest.mark.parametrize(
    'indexer',
    [
        pytest.param([1, 2], id='integer-list'),
        pytest.param(slice(1, 3), id='slice'),
    ],
)
def test_extension_assignment_views_and_copies(
    points: gm.GeometryArray, indexer: list[int] | slice
) -> None:
    array = GeometryExtensionArray(points)
    view = array.view()
    copied = array.copy()

    replacement = gm.Point(9, 9, space=gm.Space(crs=4326))
    array[0] = replacement
    assert view[0] == replacement
    assert copied[0] == points[0]

    array[indexer] = [None, gm.Point(8, 8, space=gm.Space(crs=4326))]
    assert view[1] is None
    assert view[2] == gm.Point(8, 8, space=gm.Space(crs=4326))
    assert copied.geometry_array.to_wkt() == points.to_wkt()


def test_extension_array_view_rejects_dtype_argument(
    points: gm.GeometryArray,
) -> None:
    array = GeometryExtensionArray(points)

    with pytest.raises(NotImplementedError) as error:
        array.view(dtype=object)

    assert str(error.value) == 'GeometryExtensionArray.view supports only dtype=None'


def test_extension_array_pickle_preserves_view_state_aliasing(
    points: gm.GeometryArray,
) -> None:
    import pickle

    values = GeometryExtensionArray(points)
    view = values.view()
    restored, restored_view = pickle.loads(pickle.dumps((values, view)))
    assert restored._state is restored_view._state
    replacement = gm.GeometryArray([gm.Point(9, 9)] * len(points))
    restored._geoms = replacement
    assert canon(restored_view.geometry_array) == canon(replacement)


def test_extension_array_pickle_preserves_readonly(points: gm.GeometryArray) -> None:
    import pickle

    values = GeometryExtensionArray(points)
    values._readonly = True
    restored = pickle.loads(pickle.dumps(values))
    with pytest.raises(ValueError, match='read-only'):
        restored[0] = gm.Point(9, 8, space=gm.Space(crs=4326))
    with pytest.raises(ValueError, match='read-only'):
        restored[0:1] = [gm.Point(9, 8, space=gm.Space(crs=4326))]


def test_geometry_array_to_pandas_series_and_frame(points: gm.GeometryArray) -> None:
    series = points.to_pandas(name='geom')
    assert isinstance(series.dtype, GeometryDtype)
    assert series.name == 'geom'
    frame = points.to_pandas().to_frame(name='geometry')
    assert isinstance(frame.dtypes['geometry'], GeometryDtype)
    assert canon(from_pandas(frame['geometry'])) == canon(points)


def test_geometry_array_roundtrip(points: gm.GeometryArray) -> None:
    series = to_pandas(points)
    restored = from_pandas(series)
    assert restored is points
    assert canon(restored) == canon(points)
    assert restored.crs == points.crs


def test_from_pandas_imports_object_geometry_rows_and_missing_values() -> None:
    class GeoInterfacePoint:
        @property
        def __geo_interface__(self) -> dict[str, object]:
            return {'type': 'Point', 'coordinates': [7, 8]}

    series = pd.Series(
        [
            gm.Point(1, 2),
            pd.NA,
            gm.Point(3, 4).to_wkb(),
            {'type': 'Point', 'coordinates': [5, 6]},
            GeoInterfacePoint(),
            np.nan,
        ],
        dtype=object,
    )

    restored = from_pandas(series)

    assert restored.to_wkt() == [
        'POINT (1 2)',
        None,
        'POINT (3 4)',
        'POINT (5 6)',
        'POINT (7 8)',
        None,
    ]


def test_geometry_storage_preserves_metadata_through_pandas_views() -> None:
    geopandas = pytest.importorskip('geopandas')
    shapely = pytest.importorskip('shapely')
    point = shapely.Point(1, 2)
    source = geopandas.GeoSeries([point, None], crs=3857)
    space = gm.Space(crs=3857)
    for series in (source, source[:0], source[1:]):
        assert gm.from_geopandas(series).space == space
        assert from_pandas(series).space == space
        assert from_pandas(pd.Series(series.array)).space == space
        for column in (
            series,
            pd.Series(series.array),
            pd.Index(series.array),
            series.array,
        ):
            assert gm.GeometryArray(column).space == space
            assert gm.require(column).space == space
            assert gm.Features(column).geometries.space == space
            assert gm.SpatialIndex(column).space == space
            with pytest.raises(TypeError, match='GeoPandas'):
                gm.from_geojson(column)
    assert list(gm.GeometryArray(source)) == [gm.Point(1, 2, space=space), None]
    with pytest.raises(gm.CRSMismatchError):
        gm.GeometryArray(source, space=gm.Space(crs=4326))
    frame = geopandas.GeoDataFrame(geometry=source)
    with pytest.raises(TypeError, match='from_geopandas'):
        gm.from_geojson(frame)
    with pytest.raises(TypeError, match='from_geopandas'):
        gm.GeometryArray(frame)


def test_categorical_geopandas_storage_keeps_crs_and_missing_codes() -> None:
    geopandas = pytest.importorskip('geopandas')
    shapely = pytest.importorskip('shapely')
    source = geopandas.GeoSeries([shapely.Point(1, 2), shapely.Point(3, 4)], crs=3857)
    values = pd.Categorical.from_codes([1, -1, 0], categories=pd.Index(source))
    space = gm.Space(crs=3857)
    for column in (values, pd.Series(values), pd.CategoricalIndex(values)):
        assert list(gm.GeometryArray(column)) == [
            gm.Point(3, 4, space=space),
            None,
            gm.Point(1, 2, space=space),
        ]
        with pytest.raises(gm.CRSMismatchError):
            gm.GeometryArray(column, space=gm.Space(crs=4326))
    assert from_pandas(pd.Series(values[1:2])).space == space
    assert gm.GeometryArray(values[:0]).space == space


def test_geo_series_checks_embedded_srid_in_each_geometry_column() -> None:
    geopandas = pytest.importorskip('geopandas')
    shapely = pytest.importorskip('shapely')
    point = shapely.set_srid(shapely.Point(1, 2), 4326)
    bad = geopandas.GeoSeries([point], crs=3857)
    with pytest.raises(gm.CRSMismatchError):
        gm.from_geopandas(bad)
    with pytest.raises(gm.CRSMismatchError):
        gm.from_geopandas(
            geopandas.GeoDataFrame(
                {'extra': bad}, geometry=bad.set_crs(4326, allow_override=True)
            )
        )
    assert gm.from_geopandas(geopandas.GeoSeries([point])).space == gm.Space(crs=4326)


def test_native_pandas_storage_keeps_space_even_without_present_rows() -> None:
    space = gm.Space(crs=4326, epoch=2010.5, model='spherical')
    values = gm.GeometryArray([None], space=space).to_pandas()
    for column in (values, values.array, pd.Index(values), values[:0]):
        assert gm.GeometryArray(column).space == space
        assert gm.SpatialIndex(column).space == space


def test_format_readers_normalize_nullable_pandas_columns() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=4326))
    wkts = pd.Series(['POINT (1 2)', pd.NA], dtype='string')
    wkbs = pd.Series([point.to_wkb(), pd.NA], dtype=object)
    geojson = pd.Series(
        [{'type': 'Point', 'coordinates': [1, 2]}, pd.NA],
        dtype=object,
    )
    polylines = pd.Series([point.to_polyline(), pd.NA], dtype='string')

    assert gm.from_wkt(wkts).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_wkb(wkbs).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_geojson(geojson).to_wkt() == ['POINT (1 2)', None]
    assert gm.from_polyline(polylines).to_wkt() == ['POINT (1 2)', None]


@pytest.mark.parametrize(
    'key',
    [
        [0, 2**64 - 1],
        [0, 2**90],
        np.array([0, 2**64 - 2], dtype=np.uint64),
        pd.array([0, 2**64 - 1], dtype='UInt64'),
        pd.Index([0, 2**64 - 1], dtype='uint64'),
        pd.Series([0, 2**64 - 1], dtype='UInt64'),
        [0, True],
        [0, 1.5],
        np.array([1.0]),
        True,
        np.bool_(False),
    ],
)
def test_extension_invalid_positions_do_not_select_or_write(
    points: gm.GeometryArray, key: object
) -> None:
    data = GeometryExtensionArray(points)
    view = data.view()
    with pytest.raises(IndexError):
        _ = data[key]
    with pytest.raises(IndexError):
        view[key] = None
    assert data.geometry_array is points
    with pytest.raises(IndexError):
        data.take(key)
    with pytest.raises(IndexError):
        data.take(key, allow_fill=True)


def test_extension_positions_and_masks(points: gm.GeometryArray) -> None:
    data = GeometryExtensionArray(points)
    assert list(data[pd.array([2, 0], dtype='UInt64')]) == [points[2], points[0]]
    assert list(data.take([np.uint64(0), -1])) == [points[0], points[2]]
    signed = pd.array([0, -1], dtype='Int64')
    assert list(data.take(signed, allow_fill=True)) == [points[0], None]
    with pytest.raises(ValueError, match='NA values'):
        data.take(pd.array([0, pd.NA], dtype='UInt64'), allow_fill=True)
    mask = pd.Series([True, pd.NA, False], dtype='boolean')
    assert list(data[mask]) == [points[0]]
    with pytest.raises(IndexError):
        data.take(mask)
    view = data.view()
    view[mask] = None
    view[[2, -1]] = [None, points[0]]
    assert list(data) == [None, points[1], points[0]]


def test_extension_array_getitem_slice_take(points: gm.GeometryArray) -> None:
    data = GeometryExtensionArray(points)
    sliced = data[1:]
    assert len(sliced) == 2
    assert isinstance(sliced, GeometryExtensionArray)

    taken = data.take([2, 0])
    assert len(taken) == 2
    assert canon(taken.geometry_array) == canon(points[[2, 0]])


def test_extension_array_take_allow_fill_fills_missing(
    points: gm.GeometryArray,
) -> None:
    data = GeometryExtensionArray(points)
    taken = data.take([0, -1, 2], allow_fill=True)
    assert len(taken) == 3
    # default fill is MISSING (reindex/merge semantics), not an empty geometry
    assert taken.isna().tolist() == [False, True, False]
    assert taken[1] is None
    assert canon(taken.geometry_array[[0, 2]]) == canon(points[[0, 2]])


def test_extension_array_take_allow_fill_merges_existing_missing_mask(
    points: gm.GeometryArray,
) -> None:
    source = points._with_missing(np.array([False, True, False]))
    data = GeometryExtensionArray(source)

    taken = data.take([1, -1, 0], allow_fill=True)

    assert taken.isna().tolist() == [True, True, False]
    assert taken._geoms.to_wkb() == [None, None, source.to_wkb()[0]]
    assert taken._geoms.crs == source.crs
    assert taken._geoms.epoch == source.epoch


def test_extension_array_take_allow_fill_canonicalizes_missing_ordinates() -> None:
    """NA fill cannot retain the substituted row's packed Z/M ordinates."""
    hidden = gm.LineString([(0, 0, 100, 1000), (1, 1, 200, 2000)])
    visible = gm.LineString([(2, 2, 3, 30), (3, 3, 4, 40)])
    source = GeometryExtensionArray(gm.GeometryArray([hidden, visible]))

    taken = source.take([-1, 1], allow_fill=True).geometry_array
    direct = gm.GeometryArray([None, visible])

    assert np.isnan(taken.min_z[0])
    assert np.isnan(taken.max_z[0])
    assert np.isnan(taken.min_m[0])
    assert np.isnan(taken.max_m[0])
    assert taken.min_z.tolist()[1:] == [3.0]
    assert taken.max_z.tolist()[1:] == [4.0]
    assert taken.min_m.tolist()[1:] == [30.0]
    assert taken.max_m.tolist()[1:] == [40.0]
    assert taken.__reduce_ex__(5)[0].__name__ == direct.__reduce_ex__(5)[0].__name__
    assert taken.to_arrow().type.extension_name == direct.to_arrow().type.extension_name


def test_pandas_formatter_accepts_coordinate_epoch() -> None:
    values = gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326, epoch=2020.0))])
    assert 'POINT (1 2)' in str(values.to_pandas())


def test_extension_array_take_allow_fill_custom_fill(points: gm.GeometryArray) -> None:
    data = GeometryExtensionArray(points)
    fill = gm.from_wkt('POINT EMPTY', crs=4326)
    taken = data.take([-1, 1], allow_fill=True, fill_value=fill)
    filled = taken[0]
    assert filled is not None
    assert filled.is_empty
    assert filled.to_wkt() == 'POINT EMPTY'
    assert canon(taken[1]) == canon(points[1])


def test_extension_array_take_allow_fill_custom_fill_from_empty_source() -> None:
    source = gm.GeometryArray([], space=gm.Space(crs=4326)).with_space(
        gm.GeometryArray([], space=gm.Space(crs=4326)).space.__replace__(epoch=2020.0)
    )
    data = GeometryExtensionArray(source)
    fill = gm.Point(9, 9, space=gm.Space(crs=4326, epoch=2020.0))

    taken = data.take([-1, -1], allow_fill=True, fill_value=fill)

    assert taken.isna().tolist() == [False, False]
    assert taken.geometry_array.to_wkt() == [
        'POINT (9 9)',
        'POINT (9 9)',
    ]
    assert taken.geometry_array.crs == source.crs
    assert taken.geometry_array.epoch == source.epoch


def test_extension_array_take_allow_fill_custom_fill_scatter_preserves_rows() -> None:
    source = gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        None,
        gm.Point(2, 2, space=gm.Space(crs=4326)),
    ])
    data = GeometryExtensionArray(source)
    fill = gm.Point(9, 9, space=gm.Space(crs=4326))

    taken = data.take([-1, 2, -1, 0], allow_fill=True, fill_value=fill)

    assert taken.isna().tolist() == [False, False, False, False]
    assert taken.geometry_array.to_wkt() == [
        'POINT (9 9)',
        'POINT (2 2)',
        'POINT (9 9)',
        'POINT (0 0)',
    ]
    assert source.to_wkt() == ['POINT (0 0)', None, 'POINT (2 2)']


def test_extension_array_take_allow_fill_missing_fill_stays_missing(
    points: gm.GeometryArray,
) -> None:
    source = points._with_missing(np.array([False, True, False]))
    data = GeometryExtensionArray(source)

    taken = data.take([-1, 1, 0], allow_fill=True, fill_value=None)

    assert taken.isna().tolist() == [True, True, False]
    assert taken[0] is None
    assert taken[1] is None
    assert canon(taken[2]) == canon(points[0])


def test_extension_array_take_allow_fill_rejects_bad_negatives(
    points: gm.GeometryArray,
) -> None:
    data = GeometryExtensionArray(points)
    # pandas contract: with allow_fill=True only -1 marks a fill slot.
    with pytest.raises(ValueError, match='only -1'):
        data.take([0, -2], allow_fill=True)


@pytest.mark.parametrize(
    'indices',
    [[3, -1], [0, 3]],
    ids=['out-of-bounds-before-fill', 'one-past-end'],
)
def test_extension_array_take_allow_fill_rejects_out_of_bounds_indices(
    points: gm.GeometryArray,
    indices: list[int],
) -> None:
    data = GeometryExtensionArray(points)

    with pytest.raises(IndexError, match='take index out of bounds'):
        data.take(indices, allow_fill=True)


def test_extension_array_take_preserves_view_and_copy_ownership(
    points: gm.GeometryArray,
) -> None:
    data = GeometryExtensionArray(points)
    view = data.view()
    copied = data.copy()
    fill = gm.Point(9, 9, space=gm.Space(crs=4326))

    taken = data.take([-1, 1], allow_fill=True, fill_value=fill)

    assert data._state is view._state
    assert data._state is not copied._state
    assert taken._state is not data._state
    assert view.geometry_array.to_wkt() == points.to_wkt()
    assert copied.geometry_array.to_wkt() == points.to_wkt()


def test_extension_array_factorize_roundtrip(points: gm.GeometryArray) -> None:
    data = GeometryExtensionArray(points)
    codes, uniques = pd.factorize(data)
    assert codes.tolist() == [0, 1, 2]
    assert len(uniques) == 3
    assert isinstance(uniques, GeometryExtensionArray)
    assert canon(uniques.geometry_array) == canon(points)


def test_extension_array_factorize_groupby_unique(points: gm.GeometryArray) -> None:
    series = to_pandas(points)
    duplicated = pd.concat([series, series.iloc[[0]]], ignore_index=True)
    codes, uniques = pd.factorize(duplicated)
    grouped = duplicated.groupby(codes).size()
    assert grouped.tolist() == [2, 1, 1]
    assert len(uniques) == 3
    assert len(duplicated.unique()) == 3


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_factorize_and_unique_preserve_geographic_space(model: str) -> None:
    space = gm.Space(crs=4326, model=model)
    points = gm.GeometryArray(
        [
            gm.Point(1, 2, space=space),
            gm.Point(3, 4, space=space),
            gm.Point(1, 2, space=space),
        ],
        space=space,
    )
    series = to_pandas(points)

    codes, uniques = pd.factorize(series)

    assert codes.tolist() == [0, 1, 0]
    assert uniques.array.geometry_array.space == space
    assert pd.unique(series).geometry_array.space == space


@pytest.mark.parametrize('size', [0, 3])
def test_pandas_preserves_space_without_any_present_geometry(size: int) -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.5)
    geometries = gm.GeometryArray([None] * size, space=space)
    series = pd.Series(geometries, dtype='gometry.geometry')
    assert gm.from_pandas(series).space == space

    distinct = series.unique().geometry_array
    assert distinct.space == space
    assert list(distinct) == ([None] if size else [])
    for dropna in (False, True):
        counts = series.value_counts(dropna=dropna)
        assert counts.index.array.geometry_array.space == space
        assert counts.tolist() == ([size] if size and not dropna else [])


def test_factorize_unique_and_sort_keep_full_and_selected_right_values() -> None:
    space = gm.Space(crs=4326, model='spherical')
    full = gm.Polygon.full(space=space)
    right = gm.from_wkt(
        'POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))',
        space=space,
        convention='postgis_geography',
    )
    series = to_pandas(gm.GeometryArray([full, right, full, right], space=space))

    codes, uniques = pd.factorize(series)
    distinct = pd.unique(series)

    assert codes.tolist() == [0, 1, 0, 1]
    assert len(uniques) == len(distinct) == 2
    assert uniques.array.geometry_array.space == distinct.geometry_array.space == space
    assert any(value == full for value in distinct)
    assert any(value == right for value in distinct)
    assert series.sort_values().array.geometry_array.space == space


def test_empty_geometry_is_a_value_not_missing() -> None:
    """Empty geometries are VALUES (dropna keeps them); only None/pd.NA rows
    are missing — the geopandas-compatible model.
    """
    arr = gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.from_wkt('POINT EMPTY', crs=4326),
    ])
    data = GeometryExtensionArray(arr)
    assert data.isna().tolist() == [False, False]
    series = pd.Series(data)
    assert len(series.dropna()) == 2


def test_missing_rows_via_mask() -> None:
    data = GeometryExtensionArray._from_sequence([
        gm.Point(0, 0),
        None,
        gm.from_wkt('POINT EMPTY'),
    ])
    assert data.isna().tolist() == [False, True, False]
    assert data[1] is None
    series = pd.Series(data)
    assert len(series.dropna()) == 2


def test_core_missing_rows_are_first_class() -> None:
    arr = gm.GeometryArray([gm.Point(0, 0), None])
    data = GeometryExtensionArray(arr)

    assert data.isna().tolist() == [False, True]
    assert data[1] is None


@pytest.mark.parametrize(
    'rows',
    [
        [gm.Point(0, 0), None, gm.Point(2, 2)],
        [
            gm.LineString([(0, 0), (1, 1)]),
            None,
            gm.LineString([(2, 2), (3, 3)]),
        ],
        [gm.box(0, 0, 1, 1), None, gm.box(2, 2, 3, 3)],
    ],
)
def test_pandas_nullable_packed_roundtrip_preserves_payload_rows(
    rows: list[object],
) -> None:
    values = gm.GeometryArray(rows).with_space(gm.Space(crs=4326, epoch=2020.0))
    restored = from_pandas(to_pandas(values))
    assert restored.to_wkt() == values.to_wkt()
    assert restored.is_missing.tolist() == [False, True, False]
    assert restored.crs == values.crs
    assert restored.epoch == values.epoch


def test_from_pandas_imports_geoarrow_backed_arrow_dtype() -> None:
    pa = pytest.importorskip('pyarrow')
    authored = gm.CRS(4326)
    values = gm.GeometryArray(
        [
            gm.Point(1.0, 2.0, z=3.0, m=4.0, space=gm.Space(crs=authored)),
            None,
            gm.Point(5.0, 6.0, z=7.0, m=8.0, space=gm.Space(crs=authored)),
        ],
        space=gm.Space(crs=authored),
    ).with_space(
        gm.GeometryArray(
            [
                gm.Point(1.0, 2.0, z=3.0, m=4.0, space=gm.Space(crs=authored)),
                None,
                gm.Point(5.0, 6.0, z=7.0, m=8.0, space=gm.Space(crs=authored)),
            ],
            space=gm.Space(crs=authored),
        ).space.__replace__(epoch=2020.0)
    )
    arrow = values.to_arrow()
    chunks = pa.chunked_array([arrow.slice(0, 1), arrow.slice(1)])
    series = pd.Series(chunks, dtype=pd.ArrowDtype(chunks.type))

    assert isinstance(series.dtype, pd.ArrowDtype)
    assert not isinstance(series.array, GeometryExtensionArray)
    restored = from_pandas(series)

    assert restored.to_wkt() == values.to_wkt()
    assert restored.crs is not None
    assert restored.crs.definition == authored.definition
    assert restored.epoch == values.epoch
    assert restored.is_missing.tolist() == [False, True, False]
    assert restored.has_z.tolist() == values.has_z.tolist()
    assert restored.has_m.tolist() == values.has_m.tolist()


def test_categorical_geometry_storage_is_not_binary() -> None:
    pytest.importorskip('pyarrow')
    space = gm.Space(crs=4326, epoch=2010, model='spherical')
    point = gm.Point(1, 2, space=space)
    values = gm.GeometryArray([point])
    arrow = values.to_arrow(encoding='wkb')
    for series in (
        values.to_pandas(),
        pd.Series(arrow, dtype=pd.ArrowDtype(arrow.type)),
    ):
        column = pd.Categorical.from_codes([0, -1], categories=pd.Index(series))
        assert list(gm.require(column)) == [point, None]
        assert gm.GeometryArray(column[1:]).space == space
        with pytest.raises(TypeError, match=r'already decoded|from_arrow'):
            gm.from_wkb(column)
    binary = pd.Categorical([point.to_wkb(), None])
    assert list(gm.from_wkb(binary)) == [gm.Point(1, 2), None]
    features = gm.Features.from_columns([None, None], columns={'raw': binary})
    assert features.column('raw')[0] == point.to_wkb()


def test_arrow_geometry_storage_is_never_anonymous_wkb() -> None:
    pa = pytest.importorskip('pyarrow')
    space = gm.Space(crs=4326, epoch=2010, model='spherical')
    path = gm.LineString([(170, 10), (-170, 10)], space=space)
    column = gm.GeometryArray([path, None]).to_arrow(encoding='wkb')
    chunks = pa.chunked_array([column.slice(0, 1), column.slice(1)])
    series = pd.Series(chunks, dtype=pd.ArrowDtype(chunks.type))
    dictionary = pa.DictionaryArray.from_arrays([0, None], column.slice(0, 1))
    with pytest.raises(TypeError, match='nested Arrow extension'):
        gm.GeometryArray(pd.Series(dictionary, dtype=pd.ArrowDtype(dictionary.type)))
    for storage in (column, chunks, series, series.array, pd.Index(series)):
        assert gm.GeometryArray(storage).space == space
        assert list(gm.require(storage)) == [path, None]
        assert gm.SpatialIndex(storage).space == space
        assert gm.Features(storage).geometries.space == space
        with pytest.raises(gm.CRSMismatchError):
            gm.GeometryArray(storage, space=gm.Space(crs=3857))
        with pytest.raises(TypeError, match='from_arrow'):
            gm.from_wkb(storage)
    for subset in (series[:0], series[1:]):
        assert gm.require(subset).space == space
        assert gm.GeometryArray(subset.array).space == space
    values = gm.Features.from_columns(
        [None, None], columns={'track': series, 'bytes': column.storage}
    )
    assert values.column('track')[0] == path
    assert values.column('bytes')[0] == path.to_wkb()


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_extra_geometry_columns_keep_their_own_spaces() -> None:
    import geopandas as gpd

    pytest.importorskip('pyarrow')
    space = gm.Space(crs=4326, epoch=2010, model='spherical')
    station = gm.Point(1, 2, space=space)
    points = gm.GeometryArray([station])
    arrow = points.to_arrow()
    extras = {
        'arrow': pd.Series(arrow, dtype=pd.ArrowDtype(arrow.type)),
        'native': points.to_pandas(),
    }
    frame = gpd.GeoDataFrame(extras, geometry=gpd.points_from_xy([0], [0]), crs=3857)
    values = gm.from_geopandas(frame)
    assert values.geometries.space == gm.Space(crs=3857)
    assert values.column('arrow')[0] == station
    assert values.column('native')[0] == station


def test_plain_pandas_columns_supply_rows_not_geometry_metadata() -> None:
    space = gm.Space(crs=3857)
    point = gm.Point(1, 2, space=space)
    rows = pd.Series([point, pd.NA], dtype=object)
    assert list(gm.require(rows)) == [point, None]
    assert list(gm.GeometryArray(rows)) == [point, None]
    assert list(
        gm.require(pd.Series(['POINT (1 2)', pd.NA], dtype='string'), space=space)
    ) == [point, None]
    assert list(gm.GeometryArray(pd.Series([point.to_wkb(), pd.NA]), space=space)) == [
        point,
        None,
    ]
    assert list(gm.from_wkb(pd.Series([pd.NA], dtype=object))) == [None]
    with pytest.raises(TypeError, match=r'Features\.from_rows'):
        gm.Features(pd.Series([gm.Feature(point)]))


def test_from_pandas_keeps_unrelated_arrow_dtypes_out_of_geometry_import() -> None:
    pa = pytest.importorskip('pyarrow')
    series = pd.Series(
        pa.array(['not a geometry']),
        dtype=pd.ArrowDtype(pa.string()),
    )
    assert series.dtype == pd.ArrowDtype(pa.string())

    with pytest.raises(TypeError):
        from_pandas(series)


def test_empty_selection_take_and_all_missing_mutation_preserve_frame() -> None:
    arr = gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).with_space(
        gm.GeometryArray([gm.Point(0, 0, space=gm.Space(crs=4326))]).space.__replace__(
            epoch=2020.0
        )
    )
    series = to_pandas(arr)

    selected = series[np.array([False])]
    assert from_pandas(selected).crs == arr.crs
    assert from_pandas(selected).epoch == 2020.0

    empty = selected.array
    taken = empty.take([-1], allow_fill=True)
    assert taken.geometry_array.crs == arr.crs
    assert taken.geometry_array.epoch == 2020.0
    assert taken.isna().tolist() == [True]

    series.iloc[0] = None
    assert from_pandas(series).crs == arr.crs
    assert from_pandas(series).epoch == 2020.0
    assert series.isna().tolist() == [True]


def test_elementwise_equality() -> None:
    left = pd.Series(
        GeometryExtensionArray(gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)]))
    )
    right = pd.Series(
        GeometryExtensionArray(gm.GeometryArray([gm.Point(0, 0), gm.Point(9, 9)]))
    )
    assert (left == right).tolist() == [True, False]
    assert (left != right).tolist() == [False, True]
    # frames are part of the value (scalar __eq__ parity)
    tagged = pd.Series(
        GeometryExtensionArray(
            gm.GeometryArray([
                gm.Point(0, 0, space=gm.Space(crs=4326)),
                gm.Point(1, 1, space=gm.Space(crs=4326)),
            ])
        )
    )
    assert (left == tagged).tolist() == [False, False]


def test_extension_array_concat(points: gm.GeometryArray) -> None:
    left = GeometryExtensionArray(points[:2])
    right = GeometryExtensionArray(points[2:])
    merged = GeometryExtensionArray._concat_same_type([left, right])
    assert canon(merged.geometry_array) == canon(points)


@pytest.mark.usefixtures('geopandas_available')
def test_from_geopandas_roundtrip(points: gm.GeometryArray) -> None:
    geoseries = points.to_geopandas()
    restored = gm.from_geopandas(geoseries)
    assert canon(restored) == canon(points)
    assert restored.crs == points.crs


@pytest.mark.usefixtures('geopandas_available')
def test_to_geopandas_omits_coordinate_epoch_without_permission_flag(
    points: gm.GeometryArray,
) -> None:
    epoch_points = points.with_space(points.space.__replace__(epoch=2020.0))
    restored = gm.from_geopandas(epoch_points.to_geopandas())
    assert canon(restored) == canon(points)
    assert restored.crs == points.crs
    assert restored.epoch is None


@pytest.mark.usefixtures('geopandas_available')
@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_to_geopandas_rejects_non_planar_space(model: str) -> None:
    values = gm.points([1.0], [2.0], space=gm.Space(crs=4326, model=model))

    with pytest.raises(gm.GeometryError, match='GeoPandas uses planar geometry'):
        values.to_geopandas()
    with pytest.raises(gm.GeometryError, match='GeoPandas uses planar geometry'):
        gm.to_geopandas(gm.Features(values))


@pytest.mark.usefixtures('geopandas_available')
def test_from_geopandas_gdf_roundtrip(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    gdf = gpd.GeoDataFrame({'id': [1, 2, 3]}, geometry=points.to_geopandas())
    restored = gm.from_geopandas(gdf)
    assert canon(restored.geometries) == canon(points)
    assert restored.geometries.crs == points.crs
    assert restored.column('id')[:] == (1, 2, 3)
    assert restored.ids == (None, None, None)


@pytest.mark.parametrize('geo', [False, True])
def test_export_exact_labels(points: gm.GeometryArray, geo: bool) -> None:
    if geo:
        pytest.importorskip('geopandas')
    features = gm.Features(points, ids=[2**53, 2**53 + 1, 0.5])
    series = points.to_geopandas if geo else points.to_pandas
    table = features.to_geopandas if geo else features.to_pandas
    for last in (0.5, None):
        labels = [2**53, 2**53 + 1, last]
        expected = pd.Index(labels, dtype=object)
        exported = series(index=labels)
        frame = table(index=labels)
        assert exported.index.identical(expected)
        assert frame.index.identical(expected)
        assert exported.index.is_unique
        target = pd.DataFrame(index=expected.take([1, 0, 2]))
        target['result'] = exported
        target['fid'] = frame[frame.attrs['gometry:feature_id']]
        assert target['fid'].tolist() == [2**53 + 1, 2**53, 0.5]
        assert target['result'].iloc[0] == exported.iloc[1]
        assert target['result'].iloc[1] == exported.iloc[0]
    pairs = [('site', 1), ('site', 2), ('site', 3)]
    assert not isinstance(series(index=pairs).index, pd.MultiIndex)
    for axis in (
        pd.Index([1, 2, 3], dtype='UInt64', name='id'),
        pd.MultiIndex.from_tuples(pairs, names=['kind', 'id']),
    ):
        assert series(index=axis).index.identical(axis)
        assert table(index=axis).index.identical(axis)


@pytest.mark.usefixtures('geopandas_available')
def test_geoseries_export_index(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame(geometry=points.to_geopandas()).iloc[[2, 0, 1]]
    values = gm.from_geopandas(frame.geometry)
    assert isinstance(values.to_geopandas().index, pd.RangeIndex)
    frame['copy'] = values.to_geopandas(index=frame.index, name='copy')
    assert frame['copy'].equals(frame.geometry)
    series = gm.to_geopandas(values, index=['c', 'a', 'b'], name=('site', 0))
    assert series.name == ('site', 0)
    assert series.loc['a'] == frame.geometry.loc[0]
    duplicate = values.to_geopandas(index=(4, 4, 2))
    assert duplicate.index.tolist() == [4, 4, 2]
    assert duplicate.array.equals(frame.geometry.array)
    with pytest.raises(ValueError, match='Length'):
        values.to_geopandas(index=[1])


@pytest.mark.usefixtures('geopandas_available')
def test_features_export_index(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame(
        {
            'fid': [10, 11, 12],
            'shape': gm.GeometryArray([points[0], None, points[2]]).to_geopandas(),
            'outline': points.to_geopandas(),
            'rank': np.array([3, 5, 7], dtype=np.int16),
        },
        geometry='shape',
    )
    frame.index = pd.MultiIndex.from_tuples([(8, 1), (6, 2), (6, 3)], names=['u', 'v'])
    selected = gm.from_geopandas(frame, id_column='fid')[[2, 1]]
    expected = frame.iloc[[2, 1]]
    for result in (
        selected.to_pandas(index=expected.index),
        gm.to_geopandas(selected, index=expected.index),
    ):
        assert result.index.identical(expected.index)
        assert result.attrs['gometry:feature_id'] == 'fid'
        assert result['fid'].tolist() == [12, 11]
        assert result['rank'].equals(expected['rank'])
        for column in ('shape', 'outline'):
            actual = gm.from_pandas(result[column])
            assert actual.space == points.space
            assert actual.to_wkt() == gm.from_geopandas(expected[column]).to_wkt()
    with pytest.raises(ValueError, match='Length'):
        selected.to_pandas(index=frame.index)
    with pytest.raises(ValueError, match='Length'):
        selected.to_geopandas(index=frame.index)
    with pytest.raises(TypeError, match='name'):
        gm.to_geopandas(selected, name='renamed')


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_features_preserve_explicit_ids_and_attributes(
    points: gm.GeometryArray,
) -> None:
    import geopandas as gpd
    import pandas as pd

    frame = gpd.GeoDataFrame(
        {
            'fid': pd.array([0, None, 42], dtype='UInt64'),
            'rank': np.array([3, 5, 7], dtype=np.int16),
            'name': ['west', None, 'east'],
            'outline': points.to_geopandas(),
            'shape': points.to_geopandas(),
        },
        geometry='shape',
    )
    frame.index = [100, 200, 300]
    features = gm.from_geopandas(frame, id_column='fid')
    frame.loc[100, 'rank'] = 99
    assert features.ids == (0, None, 42)
    assert features.column('rank')[:] == (3, 5, 7)
    assert features.column('name')[:] == ('west', None, 'east')
    assert canon(features.column('outline')[:]) == canon(points)
    exported = gm.to_geopandas(features[[2, 0]])
    assert exported.geometry.name == 'shape'
    assert exported['fid'].tolist() == [42, 0]
    assert exported['rank'].tolist() == [7, 3]
    assert list(exported.index) == [0, 1]
    assert exported.attrs['gometry:feature_id'] == 'fid'
    restored = gm.from_geopandas(exported)
    assert restored.ids == (42, 0)
    assert canon(restored.geometries) == canon(points[[2, 0]])
    assert canon(restored.column('outline')[:]) == canon(points[[2, 0]])
    as_property = gm.from_geopandas(exported, id_column=None)
    assert as_property.ids == (None, None)
    assert as_property.column('fid')[:] == (42, 0)


@pytest.mark.usefixtures('geopandas_available')
def test_empty_geometry_column_name_is_not_an_absent_name() -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame(
        {'': gpd.points_from_xy([1], [2], crs=4326), 'geometry': ['label']},
        geometry='',
    )
    features = gm.from_geopandas(frame)
    result = gm.to_geopandas(features)
    assert result.active_geometry_name == ''
    assert result[''].crs == frame[''].crs
    assert result['geometry'].tolist() == ['label']


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_nullable_numeric_ids(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame(geometry=points.to_geopandas())
    for dtype in ('float64', 'object'):
        frame['fid'] = pd.Series([7, np.nan, 0], dtype=dtype)
        assert gm.from_geopandas(frame, id_column='fid').ids == (7, None, 0)
    frame['fid'] = [7.0, np.inf, np.nan]
    with pytest.raises(gm.GeometryError, match='finite'):
        gm.from_geopandas(frame, id_column='fid')
    frame['fid'] = pd.Series(['2020-01-01', None, None], dtype='datetime64[ns]')
    with pytest.raises(TypeError, match='feature ids'):
        gm.from_geopandas(frame, id_column='fid')


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_nullable_categorical_ids(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    # Casting to object after pandas fills missing codes can merge the two IDs.
    labels = [2**53, 2**53 + 1]
    keys = pd.Categorical.from_codes([0, -1, 1], categories=labels)
    frame = gpd.GeoDataFrame({'fid': keys, 'key': keys}, geometry=points.to_geopandas())
    rows = gm.from_geopandas(frame.iloc[::-1], id_column='fid')
    assert tuple(rows.ids) == tuple(rows.column('key')) == (labels[1], None, labels[0])


@pytest.mark.usefixtures('geopandas_available')
def test_arrow_categorical_labels_keep_units_and_validity(
    points: gm.GeometryArray,
) -> None:
    import geopandas as gpd

    pa = pytest.importorskip('pyarrow')
    # Python time truncates nanoseconds. NumPy interprets the first valid
    # duration as NaT even though Arrow stores validity separately.
    labels = {
        'clock': pa.array(
            [34_567_000_123_456, 34_568_000_234_567], type=pa.time64('ns')
        ),
        'elapsed': pa.array([-(2**63), 1], type=pa.duration('ns')),
    }
    columns = {
        name: pd.Categorical.from_codes(
            [0, -1, 1], categories=pd.Index(values, dtype=pd.ArrowDtype(values.type))
        )
        for name, values in labels.items()
    }
    frame = gpd.GeoDataFrame(columns, geometry=points.to_geopandas())
    rows = gm.from_geopandas(frame)[[2, 1, 0]]
    for data in (rows, gm.from_geopandas(rows.to_geopandas())):
        table = data.to_arrow()
        for name, values in labels.items():
            assert table[name].combine_chunks().equals(values.take([1, None, 0]))


@pytest.mark.parametrize('storage', ['category', 'str', 'python'])
def test_nullable_pandas_labels_have_a_missing_code(storage: str) -> None:
    labels = [2**64 - 2, 2**64 - 1] if storage == 'category' else ['A', 'B']
    expected = [labels[0], None, labels[1]]
    if storage == 'category':
        values = pd.Series(pd.Categorical.from_codes([0, -1, 1], categories=labels))
    elif storage == 'python':
        values = pd.Series(
            expected, dtype=pd.StringDtype(storage='python', na_value=np.nan)
        )
    else:
        values = pd.Series(expected, dtype=storage)
    for column in (values, values.array, pd.Index(values)):
        rows = gm.Features.from_columns([None] * 3, columns={'k': column}, ids=column)
        assert list(rows.column('k')) == list(rows.ids) == expected


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_preserves_nested_arrow_columns(points: gm.GeometryArray) -> None:
    import geopandas as gpd

    pa = pytest.importorskip('pyarrow')
    ids = [2**53, None, 2**53 + 1]
    fields = {
        'parcel': pa.array([{'id': i} for i in ids]),
        'related': pa.array([ids, [], None]),
    }
    frame = gpd.GeoDataFrame(
        {
            key: pd.Series(value, dtype=pd.ArrowDtype(value.type))
            for key, value in fields.items()
        },
        geometry=points.to_geopandas(),
    )
    table = gm.from_geopandas(frame).to_arrow()
    for name, value in fields.items():
        assert table[name].combine_chunks().equals(value)


@pytest.mark.parametrize('kind', ['datetime64', 'timedelta64'])
def test_native_pandas_timestamps_preserve_units_and_missing_values(kind: str) -> None:
    pa = pytest.importorskip('pyarrow')
    series = pd.Series([1, None], dtype=f'{kind}[ns]')
    for column in (series, pd.Categorical(series)):
        rows = gm.Features.from_columns([None, None], columns={'value': column})
        assert rows.column('value')[0] == series.to_numpy()[0]
        assert rows[1].properties['value'] is None
        assert (
            rows[[1]].to_arrow()['value'].combine_chunks().equals(pa.array(series[1:]))
        )


@pytest.mark.usefixtures('geopandas_available')
def test_arrow_number_masks_reach_dataframe_operations(
    points: gm.GeometryArray,
) -> None:
    pa = pytest.importorskip('pyarrow')
    fields = {
        'score': pa.chunked_array([[np.nan], [], [None, 0.5]], type=pa.float32()),
        'rank': pa.array([2**64 - 1, None, 3], type=pa.uint64()),
        'labels': pa.array([np.nan, None, 0.5]).dictionary_encode(),
        'lag': pa.array([-(2**63), None, 1], type=pa.duration('us')),
    }
    rows = gm.Features.from_columns(points, columns=fields)
    for frame in (rows.to_pandas(), rows.to_geopandas()):
        for name in ('score', 'labels'):
            assert frame[name].isna().tolist() == [False, True, False]
            assert np.isnan(frame.dropna(subset=[name])[name].iloc[0])
            assert frame[name].iloc[2] + 1 == 1.5
        assert frame['rank'].dtype.kind == 'u'
    selected = rows[[2, 1, 0, 2]].to_geopandas()
    assert selected['score'].isna().tolist() == [False, True, False, False]
    assert selected['score'].dtype == pd.Float32Dtype()
    assert rows[:0].to_pandas()['score'].dtype == pd.Float32Dtype()
    assert rows[:1].to_pandas()['score'].isna().tolist() == [False]
    assert rows[1:2].to_pandas()['rank'].dtype == pd.UInt64Dtype()
    table = gm.from_geopandas(selected).to_arrow()
    assert table['lag'].combine_chunks().equals(fields['lag'].take([2, 1, 0, 2]))
    assert table['rank'].to_pylist() == [3, None, 2**64 - 1, 3]
    selected.loc[0, 'score'] = 7
    assert rows[2].properties['score'] == 0.5


def test_pandas_feature_column_uses_the_export_it_inspected() -> None:
    pa = pytest.importorskip('pyarrow')

    class Observed(pd.arrays.ArrowExtensionArray):
        def __arrow_array__(self, type=None):
            if self.exported:
                raise AssertionError('exported twice')
            self.exported = True
            return super().__arrow_array__(type)

    array = Observed(pa.array([1, None], type=pa.timestamp('ns', tz='UTC')))
    array.exported = False
    rows = gm.Features.from_columns([None, None], columns={'observed': array})
    assert array.exported
    assert rows.column('observed')[0].value == 1
    assert rows.column('observed')[1] is None


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_explicit_geometry_and_id_validation(
    points: gm.GeometryArray,
) -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame(
        {
            'id': [2, 3, 4],
            'other': points.to_geopandas(),
            'shape': points.to_geopandas(),
        },
        geometry='shape',
    )
    selected = gm.from_geopandas(frame, geometry='other', id_column='id')
    assert selected.ids == (2, 3, 4)
    assert canon(selected.geometries) == canon(points)
    with pytest.raises(ValueError, match='id_column'):
        gm.from_geopandas(frame, id_column='shape')
    with pytest.raises(TypeError, match='geometry'):
        gm.from_geopandas(frame, geometry='id')
    frame.attrs['gometry:feature_id'] = 'missing'
    with pytest.raises(ValueError, match='id_column'):
        gm.from_geopandas(frame)
    assert gm.from_geopandas(frame, id_column=None).column('id')[:] == (2, 3, 4)


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_roundtrip_preserves_large_ids_and_absent_role() -> None:
    features = gm.Features(
        [gm.Point(1, 2), None],
        properties=[{'id': 'attribute'}, None],
        ids=[2**64 - 1, None],
    )
    with pytest.raises(ValueError, match='conflicts'):
        gm.to_geopandas(features)
    without_collision = features.select_columns([]).with_ids([2**64 - 1, None])
    frame = gm.to_geopandas(without_collision)
    assert frame['id'].tolist() == [2**64 - 1, None]
    assert gm.from_geopandas(frame).ids == (2**64 - 1, None)
    no_ids = gm.to_geopandas(features.with_ids(None))
    assert 'gometry:feature_id' not in no_ids.attrs
    assert gm.from_geopandas(no_ids).column('id')[:] == ('attribute', None)


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_selects_only_geometry_without_active_column(
    points: gm.GeometryArray,
) -> None:
    import geopandas as gpd

    frame = gpd.GeoDataFrame({'shape': points.to_geopandas(), 'name': ['a', 'b', 'c']})
    assert frame.active_geometry_name is None
    restored = gm.from_geopandas(frame)
    assert canon(restored.geometries) == canon(points)
    frame['other'] = points.to_geopandas()
    with pytest.raises(ValueError, match='geometry column'):
        gm.from_geopandas(frame)
    assert canon(gm.from_geopandas(frame, geometry='other').geometries) == canon(points)


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_snapshots_aware_datetimes(points: gm.GeometryArray) -> None:
    zone = ZoneInfo('America/New_York')
    early = datetime(2025, 11, 2, 1, 16, 24, 15433, tzinfo=zone)
    late = early.replace(fold=1)
    utc = early.astimezone(UTC)
    fixed = timezone(timedelta(hours=5, minutes=30))
    frame = gm.Features.from_columns(
        points,
        columns={
            'local': [early, None, late],
            'observed': [None, utc, None],
            'fixed': [datetime.min.replace(tzinfo=fixed)] * 3,
        },
    ).to_geopandas()
    assert isinstance(frame['observed'].dtype, pd.DatetimeTZDtype)
    back = gm.from_geopandas(frame.iloc[::-1])
    assert back.column('observed')[:] == (None, utc, None)
    assert back.column('fixed')[0] == datetime.min.replace(tzinfo=fixed)
    later, missing, earlier = back.column('local')[:]
    assert missing is None
    assert type(later) is datetime and type(earlier) is datetime
    assert later.tzinfo == earlier.tzinfo == zone
    assert (later.fold, earlier.fold) == (1, 0)
    assert later.astimezone(UTC) - earlier.astimezone(UTC) == timedelta(hours=1)


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_requires_exact_aware_datetimes(points: gm.GeometryArray) -> None:
    frame = gm.Features(points).to_geopandas()
    frame['at'] = pd.Series([-1000, None, 1000], dtype='datetime64[ns, UTC]')
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    tick = timedelta(microseconds=1)
    expected = (epoch - tick, None, epoch + tick)
    assert gm.from_geopandas(frame).column('at')[:] == expected
    assert (
        gm.Features.from_columns(points, columns={'at': frame['at']}).column('at')[:]
        == expected
    )
    frame['at'] = pd.Series([1000, None, 1], dtype='datetime64[ns, UTC]')
    with pytest.raises(TypeError, match=r'at.*exactly'):
        gm.from_geopandas(frame)
    with pytest.raises(TypeError, match=r'at.*exactly'):
        gm.Features.from_columns(points, columns={'at': frame['at']})
    with pytest.raises(TypeError, match='unsupported property value Timestamp'):
        gm.Features.from_columns(points, columns={'at': list(frame['at'])})
    frame['at'] = pd.Series([0, None, 253402300800], dtype='datetime64[s, UTC]')
    with pytest.raises(TypeError, match=r'at.*exactly'):
        gm.from_geopandas(frame)
    fractional = pd.DatetimeTZDtype(unit='us', tz=timezone(timedelta(seconds=3) + tick))
    frame['at'] = pd.Series([0, None, 1], dtype=fractional)
    with pytest.raises(TypeError, match='fractional timezone offset'):
        gm.from_geopandas(frame)

    class CustomZone(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta:
            return timedelta(hours=1)

        def dst(self, dt: datetime | None) -> timedelta:
            return timedelta()

    custom = pd.DatetimeTZDtype(unit='us', tz=CustomZone())
    frame['at'] = pd.Series([0, None, 1], dtype=custom)
    with pytest.raises(TypeError, match=r'at.*unsupported timezone'):
        gm.from_geopandas(frame)


@pytest.mark.usefixtures('geopandas_available')
def test_geodataframe_keeps_exact_arrow_origin_temporal_values(
    points: gm.GeometryArray,
) -> None:
    pa = pytest.importorskip('pyarrow')
    table = pa.table({
        'shape': points.to_arrow(),
        'at': pa.array([1, None, 2000], type=pa.timestamp('ns', tz='UTC')),
    })
    features = gm.from_arrow(table)
    result = gm.to_geopandas(features)
    assert isinstance(result['at'].iloc[0], gm.ArrowValue)
    assert result['at'].iloc[0].value == 1
    restored = gm.from_geopandas(result)
    assert isinstance(restored.column('at')[0], gm.ArrowValue)
    assert pa.array(restored.column('at')[0])[0].value == 1


@pytest.mark.usefixtures('geopandas_available')
def test_gometry_extension_array_from_geopandas(points: gm.GeometryArray) -> None:
    series = to_pandas(points)
    with pytest.raises(TypeError, match='use from_pandas'):
        gm.from_geopandas(series)
    restored = gm.from_pandas(series)
    assert restored is series.array.geometry_array


def test_extension_setitem_iterable_values() -> None:
    arr = gm.GeometryArray([
        gm.Point(0, 0, space=gm.Space(crs=4326)),
        gm.Point(1, 1, space=gm.Space(crs=4326)),
        gm.Point(2, 2, space=gm.Space(crs=4326)),
    ])
    data = GeometryExtensionArray(arr)

    data[[0, 1]] = iter([
        gm.Point(9, 9, space=gm.Space(crs=4326)),
        gm.Point(8, 8, space=gm.Space(crs=4326)),
    ])
    assert data.geometry_array.to_wkt()[:2] == ['POINT (9 9)', 'POINT (8 8)']
    assert data.geometry_array.crs == gm.CRS('EPSG:4326')

    data[[0, 1]] = [
        gm.Point(3, 3, space=gm.Space(crs=4326)),
        gm.Point(4, 4, space=gm.Space(crs=4326)),
    ]
    assert data.geometry_array.to_wkt()[:2] == ['POINT (3 3)', 'POINT (4 4)']

    with pytest.raises(ValueError, match='cannot set'):
        data[[0, 1]] = [gm.Point(0, 0, space=gm.Space(crs=4326))]


def test_pandas_setitem_identity() -> None:
    """Fancy-index assignment scatters into the column; CRS preserved.

    Selection-size scaling lives in ``benches/cases/case_pandas_setitem_scale.py``.
    """
    pytest.importorskip('pandas')
    import numpy as np
    from gometry._pandas import GeometryExtensionArray

    arr = gm.points([0.0, 1.0, 2.0, 3.0], [0.0, 1.0, 2.0, 3.0])
    ext = GeometryExtensionArray(arr)

    pt = gm.Point(9.0, 9.0)
    ext[2] = pt
    assert ext[2] == pt
    assert ext._geoms.crs == arr.crs

    positions = np.array([0, 1, 3], dtype=np.intp)
    values = [gm.Point(10.0, 10.0), gm.Point(11.0, 11.0), gm.Point(12.0, 12.0)]
    ext[positions] = values
    for position, expected in zip(positions, values, strict=True):
        assert ext[int(position)] == expected
    assert ext._geoms.crs == arr.crs


@pytest.mark.parametrize(
    ('key', 'selected_rows'),
    [
        pytest.param(slice(1, 6, 2), [1, 3, 5], id='positive-step'),
        pytest.param(slice(-5, -1, 2), [1, 3], id='negative-bounds'),
        pytest.param(slice(None, None, -2), [5, 3, 1], id='negative-step'),
        pytest.param(slice(None, None, 10**100), [0], id='oversized-positive-step'),
        pytest.param(slice(None, None, -(10**100)), [5], id='oversized-negative-step'),
        pytest.param(slice(2, 2, 1), [], id='empty-positive-slice'),
        pytest.param(slice(0, 0, -1), [], id='empty-negative-slice'),
    ],
)
def test_extension_array_slice_setitem_preserves_slice_positions(
    key: slice, selected_rows: list[int]
) -> None:
    original = gm.GeometryArray([
        gm.Point(float(i), float(i), space=gm.Space(crs=4326)) for i in range(6)
    ])
    data = GeometryExtensionArray(original)
    values = [
        gm.Point(10.0 + offset, -10.0 - offset, space=gm.Space(crs=4326))
        for offset in range(len(selected_rows))
    ]
    expected = original.to_wkt()
    for row, value in zip(selected_rows, values, strict=True):
        expected[row] = value.to_wkt()

    data[key] = values

    assert data.geometry_array.to_wkt() == expected
    assert data.geometry_array.crs == original.crs


def test_extension_array_slice_setitem_preserves_crs_errors() -> None:
    original = gm.GeometryArray([gm.Point(1.0, 2.0, space=gm.Space(crs=4326))])
    data = GeometryExtensionArray(original)

    with pytest.raises(gm.CRSMismatchError):
        data[0:1] = [gm.Point(3.0, 4.0, space=gm.Space(crs=3857))]

    assert canon(data.geometry_array) == canon(original)
    assert data.geometry_array.crs == original.crs


def test_extension_array_empty_slice_setitem_does_not_consume_values() -> None:
    original = gm.GeometryArray([gm.Point(float(i), float(i)) for i in range(4)])
    data = GeometryExtensionArray(original)

    def unexpected_values():
        raise AssertionError('empty slice consumed assignment values')
        yield gm.Point(9.0, 9.0)

    data[2:2] = unexpected_values()

    assert canon(data.geometry_array) == canon(original)


def test_pandas_series_slice_setitem_updates_selected_rows() -> None:
    series = pd.Series(
        GeometryExtensionArray(
            gm.GeometryArray([gm.Point(float(i), float(i)) for i in range(4)])
        )
    )
    replacements = [gm.Point(9.0, -9.0), gm.Point(8.0, -8.0)]

    series.iloc[1:3] = replacements

    assert series.array[1] == replacements[0]
    assert series.array[2] == replacements[1]
    assert series.array[0] == gm.Point(0.0, 0.0)
    assert series.array[3] == gm.Point(3.0, 3.0)


@pytest.mark.usefixtures('geopandas_available')
@pytest.mark.parametrize(
    'wkt',
    [
        'MULTIPOINT M EMPTY',
        'MULTILINESTRING ZM EMPTY',
        'MULTIPOLYGON Z EMPTY',
        'GEOMETRYCOLLECTION M EMPTY',
        'GEOMETRYCOLLECTION (POINT M (1 2 3), MULTIPOINT M EMPTY)',
    ],
)
def test_geopandas_export_rejects_loss_of_empty_member_axes(wkt: str) -> None:
    values = gm.GeometryArray([None, gm.from_wkt(wkt)])
    with pytest.raises(gm.GeometryError, match=r'cannot preserve .* axes .*row 1'):
        values.to_geopandas()
    features = gm.Features.from_columns(
        [gm.Point(1, 2), None], columns={'other': values}
    )
    with pytest.raises(gm.GeometryError, match=r'cannot preserve .* axes .*row 1'):
        features.to_geopandas()


@pytest.mark.usefixtures('geopandas_available')
def test_geopandas_export_preserves_representable_axes() -> None:
    import shapely

    values = gm.GeometryArray([
        gm.from_wkt('MULTIPOINT EMPTY'),
        gm.from_wkt('POINT Z EMPTY'),
        gm.from_wkt('POINT M EMPTY'),
        gm.from_wkt('LINESTRING M EMPTY'),
        gm.from_wkt('POLYGON ZM EMPTY'),
        gm.from_wkt('MULTIPOINT M (EMPTY)'),
        gm.from_wkt('GEOMETRYCOLLECTION (POINT M (1 2 3), POINT Z (1 2 4))'),
    ])
    if not hasattr(shapely, 'has_m') or shapely.geos_version < (3, 12, 0):
        with pytest.raises(gm.GeometryError, match='preserving M requires'):
            values.to_geopandas()
        values = values[:2]
    assert gm.from_geopandas(values.to_geopandas()).to_wkt() == values.to_wkt()
