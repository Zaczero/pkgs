"""Tests for optional lonboard visualization glue."""

from __future__ import annotations

import subprocess
import sys
from unittest import mock

import gometry as gm
import numpy as np
import pytest

pytest.importorskip(
    'lonboard',
    reason='optional lonboard visualization dependencies are not installed',
)


def _lonboard_html_markers() -> tuple[str, ...]:
    return (
        'application/vnd.jupyter.widget-state+json',
        'jupyter-widgets',
        'embed-amd.js',
    )


@pytest.fixture
def geographic_points() -> gm.GeometryArray:
    return gm.GeometryArray([
        gm.Point(2.35, 48.86, space=gm.Space(crs=4326)),
        gm.Point(2.36, 48.87, space=gm.Space(crs=4326)),
    ])


def test_lonboard_integration_in_subprocess() -> None:
    """Lonboard widget creation is isolated — one map per interpreter."""
    scripts = (
        """
import gometry as gm
arr = gm.GeometryArray([gm.Point(2.35, 48.86, space=gm.Space(crs=4326)), gm.Point(2.36, 48.87, space=gm.Space(crs=4326))])
assert gm.explore(arr).__class__.__name__ == 'Map'
""",
        """
import gometry as gm
projected = gm.GeometryArray([gm.Point(300000.0, 5000000.0, space=gm.Space(crs=32633))])
assert gm.explore(projected).__class__.__name__ == 'Map'
""",
        """
import gometry as gm
arr = gm.GeometryArray([gm.Point(2.35, 48.86, space=gm.Space(crs=4326)), gm.Point(2.36, 48.87, space=gm.Space(crs=4326))])
html = arr._repr_html_()
assert '<!DOCTYPE html>' in html
assert '<title>gometry map</title>' in html
assert 'application/vnd.jupyter.widget-state+json' in html
assert '<svg' in arr[0]._repr_html_()
""",
    )
    for script in scripts:
        subprocess.run([sys.executable, '-c', script], check=True)


def test_viz_extra_operates_without_pyarrow() -> None:
    subprocess.run(
        [
            sys.executable,
            '-c',
            """
import sys
sys.modules['pyarrow'] = None
import gometry as gm
arr = gm.points([2.35, 2.36], [48.86, 48.87], space=gm.Space(crs=4326))
assert gm.explore(arr).__class__.__name__ == 'Map'
assert gm.explore(arr, attributes={'name': ['a', 'b']}).__class__.__name__ == 'Map'
rows = gm.Features(arr, properties={'id': 'station', 'geometry': 'sensor'}, ids=[0, 7])
table = gm.explore(rows, geometry='point', id_column='fid').layers[0].table
assert table.column('id').to_pylist() == ['station', 'station']
assert table.column('fid').to_pylist() == [0, 7]
assert table.column('geometry').to_pylist() == ['sensor', 'sensor']
assert table.column_names[0] == 'point'
from arro3.core import Array, ChunkedArray, DataType
values = ChunkedArray([Array([v], type=DataType.int16()) for v in (9, None)])
table = gm.explore(arr, attributes={'count': values, 'name': ['a', 'b']}).layers[0].table
assert table.column('count').to_pylist() == [9, None]
assert table.column('count').type == DataType.int16()
""",
        ],
        check=True,
    )


def test_explore_pandas_series_without_pyarrow() -> None:
    pytest.importorskip('pandas')
    subprocess.run(
        [
            sys.executable,
            '-c',
            """
import sys
sys.modules['pyarrow'] = None
import pandas as pd
import gometry as gm
points = gm.points([2.35, 2.36], [48.86, 48.87], space=gm.Space(crs=4326))
columns = {
    'name': pd.Series(['west', None], dtype='str'),
    'count': pd.Series([7, None], dtype='Int64'),
    'label': [None, None],
    'time': pd.Series([1, None], dtype='datetime64[ns, UTC]'),
}
table = gm.explore(points, attributes=columns).layers[0].table
assert table.column('name').to_pylist() == ['west', None]
assert table.column('count').to_pylist() == [7, None]
assert table.column('label').to_pylist() == [None, None]
from arro3.core import DataType
assert table.column('time').type == DataType.timestamp('ns', tz='UTC')
assert table.column('time').cast(DataType.int64()).to_pylist() == [1, None]
""",
        ],
        check=True,
    )


def test_array_repr_html_falls_back_to_svg_when_empty() -> None:
    arr = gm.GeometryArray([], space=gm.Space(crs=4326))
    html = arr._repr_html_()
    assert '0 geometries' in html
    assert '<svg' not in html


def test_explore_requires_lonboard(geographic_points: gm.GeometryArray) -> None:
    with (
        mock.patch(
            'gometry._viz._require_lonboard',
            side_effect=ModuleNotFoundError(
                "interactive map visualization requires lonboard; install the 'gometry[viz]' extra"
            ),
        ),
        pytest.raises(ModuleNotFoundError, match=r'gometry\[viz\]'),
    ):
        gm.explore(geographic_points)


def test_array_repr_html_falls_back_without_lonboard(
    geographic_points: gm.GeometryArray,
) -> None:
    with mock.patch('gometry._viz._lonboard_available', False):
        html = geographic_points._repr_html_()
    assert '<svg' in html
    assert not any(marker in html for marker in _lonboard_html_markers())


def test_explore_rejects_unsuitable_input() -> None:
    with pytest.raises(gm.GeometryError, match='CRS and finite bounds'):
        gm.explore(gm.GeometryArray([gm.box(0, 0, 1, 1)]))


def test_map_normalizes_non_wgs84_geographic_crs() -> None:
    from gometry._viz import _array_for_map

    nad27 = gm.GeometryArray([gm.Point(-100.0, 40.0, space=gm.Space(crs=4267))])
    # PROJ lacks the CONUS and Kansas NAD27 grids, so map normalization degrades.
    with pytest.warns(
        gm.AccuracyWarning, match='us_noaa_conus[.]tif.*us_noaa_kshpgn[.]tif'
    ):
        normalized = _array_for_map(nad27)
    assert normalized.crs == gm.CRS('EPSG:4326')
    assert normalized[0] != nad27[0]


def test_explore_carries_attributes_into_lonboard(
    geographic_points: gm.GeometryArray,
) -> None:
    received: list[object] = []

    class FakeLonboard:
        @staticmethod
        def viz(data: object, **kwargs: object) -> object:
            del kwargs
            received.append(data)
            return object()

    with mock.patch('gometry._viz._require_lonboard', return_value=FakeLonboard):
        gm.explore(geographic_points, attributes={'name': ['a', 'b']})
    table = received[0]
    assert table.column_names == ['geometry', 'name']
    assert table.column('name').to_pylist() == ['a', 'b']


@pytest.mark.parametrize('values', [[2**53 + 1, 0.5], [1, True], ['x', b'x']])
def test_explore_rejects_lossy_attributes(
    geographic_points: gm.GeometryArray, values: list[object]
) -> None:
    columns = {'observation': values}
    with pytest.raises(TypeError, match='observation'):
        gm.explore(geographic_points, attributes=columns)
    with pytest.raises(TypeError, match='observation'):
        gm.explore(gm.Features.from_columns(geographic_points, columns=columns))


def test_explore_compatible_numbers(geographic_points: gm.GeometryArray) -> None:
    attributes = {
        'rate': [1, 2.5],
        'rank': np.array([1, 2], dtype=np.dtype('i8').newbyteorder('S')),
        'masked': np.ma.array([1, 2], mask=[True, False]),
    }
    table = gm.explore(geographic_points, attributes=attributes).layers[0].table
    assert table.column('rate').to_pylist() == [1.0, 2.5]
    assert table.column('rank').to_pylist() == [1, 2]
    assert table.column('masked').to_pylist() == [None, 2]


def test_explore_keeps_pandas_label_values(geographic_points: gm.GeometryArray) -> None:
    pd = pytest.importorskip('pandas')
    attributes = {
        'parcel': pd.Categorical.from_codes([0, -1], categories=[2**53 + 1]),
        'district': pd.Series(['west', None], dtype='str').array,
    }
    table = gm.explore(geographic_points, attributes=attributes).layers[0].table
    assert table.column('parcel').to_pylist() == [2**53 + 1, None]
    assert table.column('district').to_pylist() == ['west', None]


def test_explore_keeps_arrow_categorical_labels(
    geographic_points: gm.GeometryArray,
) -> None:
    pd = pytest.importorskip('pandas')
    pa = pytest.importorskip('pyarrow')
    labels = pa.array([34_567_000_123_456], type=pa.time64('ns'))
    clock = pd.Categorical.from_codes(
        [0, -1], categories=pd.Index(labels, dtype=pd.ArrowDtype(labels.type))
    )
    table = gm.explore(geographic_points, attributes={'clock': clock}).layers[0].table
    actual = pa.chunked_array(table.column('clock')).combine_chunks()
    assert actual.equals(labels.take([0, None]))


def test_explore_preserves_numpy_time_units_and_missing_values(
    geographic_points: gm.GeometryArray,
) -> None:
    pa = pytest.importorskip('pyarrow')
    attributes = {
        'instant': np.array([1, 'NaT'], dtype='datetime64[ns]'),
        'duration': np.ma.array(
            np.array([1, 2], dtype='timedelta64[2s]'), mask=[False, True]
        ),
        'day': np.array(['NaT', 1], dtype='datetime64[D]'),
    }
    expected = {
        'instant': pa.array([1, None], type=pa.timestamp('ns')),
        'duration': pa.array([2, None], type=pa.duration('s')),
        'day': pa.array([None, 1], type=pa.date32()),
    }
    for data in (
        gm.explore(geographic_points, attributes=attributes),
        gm.explore(gm.Features.from_columns(geographic_points, columns=attributes)),
    ):
        table = data.layers[0].table
        for name, values in expected.items():
            assert pa.chunked_array(table.column(name)).combine_chunks().equals(values)


def test_explore_chunked_features() -> None:
    pa = pytest.importorskip('pyarrow')
    points = gm.points([1, 2, 3], [4, 5, 6], space=gm.Space(crs=4326))
    ids = pa.chunked_array([
        pa.DictionaryArray.from_arrays([1, 0], ['b', 'a']),
        pa.DictionaryArray.from_arrays([0], ['c', 'unused']),
    ])
    values = pa.chunked_array([[float('nan')], [None, 3]], type=pa.float32())
    columns = {'value': values, 'orbit': np.array([4, 5, 6], dtype=np.int16)}
    rows = gm.Features.from_columns(points, columns=columns, ids=ids)
    table = gm.explore(rows[[2, 1, 0, 2]]).layers[0].table
    assert table.column('geometry').to_pylist() == [[3, 6], [2, 5], [1, 4], [3, 6]]
    assert table.column('id').to_pylist() == ['c', 'b', 'a', 'c']
    orbit = pa.chunked_array(table.column('orbit'))
    assert orbit.type == pa.int16()
    assert orbit.to_pylist() == [6, 5, 4, 6]
    actual = pa.chunked_array(table.column('value'))
    assert actual.type == pa.float32()
    assert actual.to_pylist()[:2] == [3, None]
    assert np.isnan(actual[2].as_py())
    assert actual[3].as_py() == 3


def test_explore_chunked_dictionary_labels() -> None:
    pa = pytest.importorskip('pyarrow')
    # Each dictionary fits int8; their union cannot.
    keys = pa.array(range(128), type=pa.int8())
    labels = pa.chunked_array([
        pa.DictionaryArray.from_arrays(keys, pa.array(range(128), type=pa.int16())),
        pa.DictionaryArray.from_arrays(
            keys, pa.array(range(128, 256), type=pa.int16())
        ),
    ])
    names = pa.DictionaryArray.from_arrays([0, 1, None, *([0] * 253)], ['a', None])
    points = gm.points(np.zeros(256), np.ones(256), space=gm.Space(crs=4326))
    columns = {'label': labels, 'name': names}
    for attrs in (columns, pa.table(columns)):
        table = gm.explore(points, attributes=attrs).layers[0].table
        actual = pa.chunked_array(table.column('label'))
        assert actual.type == pa.int16()
        assert actual.to_pylist() == list(range(256))
        assert table.column('name').to_pylist() == names.to_pylist()


def test_explore_features_preserves_selected_attributes_and_ids(
    geographic_points: gm.GeometryArray,
) -> None:
    pytest.importorskip('lonboard')
    features = gm.Features.from_columns(
        geographic_points,
        columns={'name': ['west', 'east'], 'rank': [3, 5]},
        ids=[0, 7],
    )
    result = gm.explore(features[[1, 0]])
    table = result.layers[0].table
    assert table.column_names == ['geometry', 'name', 'rank', 'id']
    assert table.column('name').to_pylist() == ['east', 'west']
    assert table.column('rank').to_pylist() == [5, 3]
    assert table.column('id').to_pylist() == [7, 0]
    with pytest.raises(TypeError, match='already contain'):
        gm.explore(features, attributes={'extra': [1, 2]})


def test_explore_features_preserves_nullable_large_ids(
    geographic_points: gm.GeometryArray,
) -> None:
    pytest.importorskip('lonboard')
    features = gm.Features(
        geographic_points,
        properties=[{'name': 'west'}, {'name': None}],
        ids=[2**64 - 1, None],
    )
    table = gm.explore(features).layers[0].table
    assert table.column('id').to_pylist() == [2**64 - 1, None]
    assert table.column('name').to_pylist() == ['west', None]


def test_explore_features_keeps_named_active_geometry(
    geographic_points: gm.GeometryArray,
) -> None:
    pytest.importorskip('lonboard')
    pytest.importorskip('pyarrow')
    features = gm.Features.from_columns(
        geographic_points, columns={'geometry': ['west', 'east']}
    )
    named = gm.from_arrow(features.to_arrow(geometry='shape'))
    table = gm.explore(named).layers[0].table
    assert table.column_names == ['shape', 'geometry']
    assert table.column('geometry').to_pylist() == ['west', 'east']


def test_explore_keeps_attribute_names_independent_of_the_display_geometry(
    geographic_points: gm.GeometryArray,
) -> None:
    attributes = {'geometry': ['west', 'east']}
    result = gm.explore(geographic_points, attributes=attributes, geometry='place')
    table = result.layers[0].table
    assert table.column_names == ['place', 'geometry']
    assert table.column('geometry').to_pylist() == ['west', 'east']
    bare = gm.explore(geographic_points, geometry='')
    assert bare.layers[0].table.column_names == ['']
    with pytest.raises(TypeError, match='id_column requires Features'):
        gm.explore(geographic_points, id_column='id')
    with pytest.raises(gm.GeometryError, match='conflicts'):
        gm.explore(gm.Features(geographic_points, ids=[0, 1]), id_column='geometry')


def test_explore_applies_readable_defaults_and_keeps_overrides(
    geographic_points: gm.GeometryArray,
) -> None:
    received: list[dict[str, object]] = []

    class FakeLonboard:
        @staticmethod
        def viz(data: object, **kwargs: object) -> object:
            del data
            received.append(kwargs)
            return object()

    with mock.patch('gometry._viz._require_lonboard', return_value=FakeLonboard):
        gm.explore(
            geographic_points,
            scatterplot_kwargs={'radius_min_pixels': 7},
            polygon_kwargs={'opacity': 0.7},
            map_kwargs={'height': 640},
        )

    kwargs = received[0]
    assert kwargs['scatterplot_kwargs'] == {
        'get_fill_color': [28, 119, 195],
        'radius_min_pixels': 7,
        'radius_max_pixels': 18,
        'opacity': 0.9,
        'pickable': True,
        'auto_highlight': True,
    }
    assert kwargs['path_kwargs']['width_min_pixels'] == 2  # type: ignore[index]
    assert kwargs['polygon_kwargs']['opacity'] == 0.7  # type: ignore[index]
    assert kwargs['map_kwargs']['height'] == 640  # type: ignore[index]


@pytest.mark.parametrize(
    'failure',
    [TypeError('capsule rejected'), ImportError('broken lonboard')],
)
def test_lonboard_capsule_errors_propagate_without_retry(
    geographic_points: gm.GeometryArray,
    failure: Exception,
) -> None:
    received: list[object] = []

    class FakeLonboard:
        @staticmethod
        def viz(data: object, **kwargs: object) -> object:
            del kwargs
            received.append(data)
            raise failure

    with (
        mock.patch('gometry._viz._require_lonboard', return_value=FakeLonboard),
        pytest.raises(type(failure), match=str(failure)),
    ):
        gm.explore(geographic_points, attributes={'name': ['a', 'b']})
    assert len(received) == 1


def test_lonboard_capsule_success_is_one_call(
    geographic_points: gm.GeometryArray,
) -> None:
    received: list[object] = []

    class FakeLonboard:
        @staticmethod
        def viz(data: object, **kwargs: object) -> object:
            del kwargs
            received.append(data)
            return object()

    with mock.patch('gometry._viz._require_lonboard', return_value=FakeLonboard):
        assert gm.explore(geographic_points) is not None
    assert len(received) == 1
    assert hasattr(received[0], '__arrow_c_array__')


def test_lonboard_unexpected_errors_are_not_masked(
    geographic_points: gm.GeometryArray,
) -> None:
    class FakeLonboard:
        @staticmethod
        def viz(data: object, **kwargs: object) -> object:
            del data, kwargs
            raise RuntimeError('lonboard bug')

    with (
        mock.patch('gometry._viz._require_lonboard', return_value=FakeLonboard),
        pytest.raises(RuntimeError, match='lonboard bug'),
    ):
        gm.explore(geographic_points)
