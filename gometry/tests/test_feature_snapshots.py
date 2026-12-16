"""Feature values remain snapshots across import, export and caller mutation."""

import io
import json
import pickle
import weakref
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import gometry as gm
import numpy as np
import pytest

from tests._support import read_parquet_buffer


def test_feature_snapshot_recursively_detaches_broadcast_values() -> None:
    values = {'nested': [{'name': 'original'}]}
    rows = gm.Features(gm.points([1, 2], [3, 4]), properties=values)
    values['nested'][0]['name'] = 'changed'
    assert rows.properties[0]['nested'][0]['name'] == 'original'
    assert rows.properties[1]['nested'][0]['name'] == 'original'
    with pytest.raises(TypeError):
        rows.properties[0]['nested'][0]['name'] = 'mutated'


def test_property_projection_preserves_non_utf8_python_strings() -> None:
    name = '\ud800'
    rows = gm.Features([None], properties={name: 4})
    selected = rows.select_columns([name])
    assert selected.column(name)[:] == (4,)
    assert list(selected[0].properties) == [name]


def test_native_geojson_admission_snapshots_nested_values() -> None:
    properties = {'values': [1, {'value': 2}]}
    feature = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': properties,
    }
    rows = gm.from_geojson(feature, as_features=True)
    properties['values'][1]['value'] = 9
    assert rows.properties[0]['values'][1]['value'] == 2


def test_geojson_export_and_pickle_do_not_alias_snapshot() -> None:
    rows = gm.Features(
        gm.GeometryArray([gm.Point(1, 2)]),
        properties={'nested': [{'value': 2}]},
        ids=[7],
    )
    exported = rows.__geo_interface__
    exported['features'][0]['properties']['nested'][0]['value'] = 9
    assert rows.properties[0]['nested'][0]['value'] == 2
    restored = pickle.loads(pickle.dumps(rows))
    assert restored.properties[0]['nested'][0]['value'] == 2
    assert restored.ids == (7,)


def test_cycles_are_rejected_with_property_path() -> None:
    cycle = []
    cycle.append(cycle)
    with pytest.raises(gm.GeometryError, match=r'properties.*cyclic'):
        gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties={'cycle': cycle})


def test_cycles_crossing_a_mapping_provider_are_rejected() -> None:
    class MappingProvider:
        def keys(self):
            return ('parent',)

        def __getitem__(self, key):
            assert key == 'parent'
            return parent

    parent = {'provider': MappingProvider()}
    with pytest.raises(gm.GeometryError, match=r'properties.*cyclic'):
        gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=parent)


def test_mapping_provider_is_consumed_once() -> None:
    class MappingProvider:
        def __init__(self):
            self.calls = 0

        def keys(self):
            self.calls += 1
            return iter(('items',))

        def __getitem__(self, key):
            assert key == 'items'
            return [1, 2]

    provider = MappingProvider()
    rows = gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=provider)
    assert provider.calls == 1
    assert rows.properties[0]['items'] == (1, 2)


def test_feature_rows_do_not_consume_past_first_extra_row() -> None:
    def properties():
        yield {'a': 1}
        yield {'a': 2}
        raise AssertionError('read beyond first excess row')

    with pytest.raises(gm.GeometryError, match='properties length'):
        gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=properties())


def test_nested_standard_scalars_are_preserved() -> None:
    values = {
        'day': date(2024, 2, 29),
        'instant': datetime(2024, 2, 29, tzinfo=UTC),
        'decimal': Decimal('0.000001'),
        'count': np.int64(42),
        'nested': (np.float32(1.25), None),
    }
    rows = gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=values)
    observed = rows.properties[0]
    assert observed['day'] == date(2024, 2, 29)
    assert observed['instant'] == datetime(2024, 2, 29, tzinfo=UTC)
    assert observed['decimal'] == Decimal('0.000001')
    assert type(observed['count']) is int
    assert observed['nested'] == (1.25, None)


def test_unsupported_value_does_not_invoke_copy_hooks() -> None:
    class ApplicationObject:
        def __deepcopy__(self, memo):
            raise AssertionError('must not invoke application code')

    with pytest.raises(TypeError, match='unsupported property value'):
        gm.Features(
            gm.GeometryArray([gm.Point(1, 2)]),
            properties={'value': ApplicationObject()},
        )


def test_numpy_temporal_scalar_preserves_unit() -> None:
    value = np.datetime64('2024-02-29T00:00:00.000000001', 'ns')
    rows = gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties={'at': value})
    observed = rows.properties[0]['at']
    assert isinstance(observed, np.datetime64)
    assert observed.dtype == value.dtype
    assert observed == value


def test_arrow_temporal_scalar_preserves_submicrosecond_precision() -> None:
    pa = pytest.importorskip('pyarrow')
    scalar = pa.array([1], type=pa.timestamp('ns', tz='UTC'))[0]
    rows = gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties={'at': scalar})
    observed = rows.properties[0]['at']
    assert isinstance(observed, gm.ArrowValue)
    assert pa.array(observed).type == scalar.type
    assert observed.value == 1


def test_native_arrow_value_preserves_type_and_exact_nanoseconds() -> None:
    pa = pytest.importorskip('pyarrow')
    from gometry._lib import _arrow_value, _snapshot_arrow_array

    source = pa.array([1, 2000, None], type=pa.timestamp('ns', tz='America/New_York'))
    column = _snapshot_arrow_array(source)
    value = _arrow_value(column, 0)
    assert isinstance(value, gm.ArrowValue)
    assert value.value == 1
    assert 'America/New_York' in value.type
    with pytest.raises(ValueError, match='exactly'):
        value.as_py()
    first = pa.array(value)
    second = pa.array(value.materialize())
    assert first.type == source.type
    assert first[0].value == 1
    assert second[0].value == 1
    assert first.buffers()[1].address != second.buffers()[1].address
    restored = pickle.loads(pickle.dumps(value))
    assert restored == value
    assert pa.array(restored).type == source.type
    assert pa.array(restored)[0].value == 1
    assert _arrow_value(column, 1).as_py() == datetime(
        1969, 12, 31, 19, 0, 0, 2, tzinfo=ZoneInfo('America/New_York')
    )
    with pytest.raises(ValueError, match='null'):
        _arrow_value(column, 2)
    with pytest.raises(IndexError):
        _arrow_value(column, 3)


def test_native_arrow_value_temporal_exact_conversion() -> None:
    pa = pytest.importorskip('pyarrow')

    from gometry._lib import _arrow_value, _snapshot_arrow_array

    duration = _snapshot_arrow_array(pa.array([-1000, -1], type=pa.duration('ns')))
    assert _arrow_value(duration, 0).as_py() == timedelta(microseconds=-1)
    with pytest.raises(ValueError, match='exactly'):
        _arrow_value(duration, 1).as_py()
    times = _snapshot_arrow_array(pa.array([3_723_004_005_000], type=pa.time64('ns')))
    assert _arrow_value(times, 0).as_py() == time(1, 2, 3, 4005)


def test_native_arrow_column_exposes_values_across_chunks_and_nested_types() -> None:
    pa = pytest.importorskip('pyarrow')

    values = pa.array(
        [
            {'name': 'west', 'scores': [1, None], 'at': 1},
            None,
            {'name': 'east', 'scores': [], 'at': 2000},
        ],
        type=pa.struct([
            ('name', pa.string()),
            ('scores', pa.list_(pa.int16())),
            ('at', pa.timestamp('ns', tz='UTC')),
        ]),
    )
    chunks = pa.chunked_array([values.slice(0, 1), values.slice(1, 2)])
    column = gm.Features.from_columns([None] * 3, columns={'detail': chunks}).column(
        'detail'
    )
    assert len(column) == 3
    assert column[0]['name'] == 'west'
    assert column[0]['scores'] == (1, None)
    assert isinstance(column[0]['at'], gm.ArrowValue)
    assert pa.array(column[0]['at'])[0].value == 1
    assert column[1] is None
    assert column[2]['scores'] == ()
    assert pa.array(column[2]['at'])[0].value == 2000
    assert column[-1]['name'] == 'east'
    assert column[::-1][0]['name'] == 'east'


def test_named_arrow_columns_keep_types_order_and_nulls() -> None:
    ac = pytest.importorskip('arro3.core')
    pa = pytest.importorskip('pyarrow')
    values = ac.ChunkedArray([
        ac.Array([v], type=ac.DataType.int16()) for v in (9, None)
    ])
    rows = (
        gm
        .Features([None, None])
        .with_columns({'n': values})
        .with_ids(values.combine_chunks())
    )
    assert rows.column('n')[:] == (9, None)
    assert rows.ids[:] == (9, None)
    for selected, expected in ((rows[[1, 0, 1]], [None, 9, None]), (rows[1:], [None])):
        table = selected.to_arrow()
        for name in ('n', 'id'):
            assert table[name].type == pa.int16()
            assert table[name].to_pylist() == expected


def test_named_arrow_stream_exports_once_and_preserves_struct() -> None:
    pa = pytest.importorskip('pyarrow')

    class Stream:
        calls = 0

        def __init__(self, data):
            self.data = data

        def __arrow_c_stream__(self, requested_schema=None):
            self.calls += 1
            return self.data.__arrow_c_stream__(requested_schema)

        def __iter__(self):
            raise AssertionError('must not fall back to iteration')

    nested = pa.chunked_array(
        [[], [{'x': 7}], [None]], type=pa.struct([('x', pa.int8())])
    )
    source = Stream(nested)
    rows = gm.Features.from_columns([None, None], columns={'nested': source})
    assert source.calls == 1
    assert rows.column('nested')[:] == ({'x': 7}, None)
    with pytest.raises(gm.GeometryError, match='length'):
        gm.Features([None]).with_columns({'too_long': Stream(nested)})
    with pytest.raises(TypeError, match='Arrow feature IDs'):
        gm.Features([None, None], ids=Stream(nested))
    with pytest.raises(gm.GeometryError, match='length'):
        gm.Features([None] * 3, ids=Stream(pa.chunked_array([[7], [8]])))

    empty = pa.chunked_array([], type=pa.int16())
    table = gm.Features.from_columns([], columns={'x': empty}, ids=empty).to_arrow()
    assert table['id'].type == table['x'].type == pa.int16()


def test_named_arrow_column_errors_do_not_retry_or_discard_metadata() -> None:
    pa = pytest.importorskip('pyarrow')

    class Broken:
        def __arrow_c_array__(self, requested_schema=None):
            raise RuntimeError('array unavailable')

        def __arrow_c_stream__(self, requested_schema=None):
            raise AssertionError('must not retry')

    class Extended:
        def __arrow_c_array__(self, requested_schema=None):
            field = pa.field(
                'code', pa.int16(), metadata={b'ARROW:extension:name': b'custom.code'}
            )
            return field.__arrow_c_schema__(), pa.array(
                [1], pa.int16()
            ).__arrow_c_array__()[1]

    rows = gm.Features([None])
    with pytest.raises(RuntimeError, match='array unavailable'):
        rows.with_ids(Broken())
    with pytest.raises(TypeError, match='extension'):
        rows.with_ids(Extended())
    with pytest.raises(TypeError, match='extension'):
        rows.with_columns({'code': Extended()})
    with pytest.raises(TypeError, match='single column'):
        rows.with_columns({'x': pa.table({'a': [1]})})


def test_arrow_c_table_preserves_attributes_and_explicit_id_role() -> None:
    arro3 = pytest.importorskip('arro3.core')
    geometry = gm.points([1, 2], [3, 4], space=gm.Space(crs=4326))
    table = arro3.Table.from_arrays(
        [
            arro3.Array.from_arrow(geometry),
            arro3.Array.from_numpy(np.array([0, 17], dtype=np.uint64)),
            arro3.Array.from_numpy(np.array([3, 5], dtype=np.int16)),
        ],
        names=['shape', 'fid', 'rank'],
    )
    table = table.with_schema(table.schema.with_metadata({'gometry:feature_id': 'fid'}))
    features = gm.from_arrow(table)
    assert isinstance(features, gm.Features)
    assert features.ids == (0, 17)
    assert features.column('rank')[:] == (3, 5)
    assert features.geometries.to_wkt() == ['POINT (1 3)', 'POINT (2 4)']
    without_ids = gm.from_arrow(table, id_column=None)
    assert without_ids.ids == (None, None)
    assert without_ids.column('fid')[:] == (0, 17)


def test_arrow_c_struct_parent_null_applies_to_all_feature_columns() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1, 2, 3], [4, 5, 6]).to_arrow()
    source = pa.StructArray.from_arrays(
        [geometry, pa.array([11, 13, 17])],
        names=['shape', 'rank'],
        mask=pa.array([False, True, False]),
    )

    class COnly:
        def __arrow_c_array__(self, requested_schema=None):
            return source.__arrow_c_array__(requested_schema)

    features = gm.from_arrow(COnly())
    assert isinstance(features, gm.Features)
    assert features.geometries.to_wkt() == ['POINT (1 4)', None, 'POINT (3 6)']
    assert features.column('rank')[:] == (11, None, 17)


def test_arrow_nested_scalar_does_not_expose_writable_snapshot_buffers() -> None:
    pa = pytest.importorskip('pyarrow')
    values = np.array([1, 2], dtype=np.int64)
    array = pa.ListArray.from_arrays(
        pa.array([0, 2], type=pa.int32()), pa.array(values)
    )
    rows = gm.Features(
        gm.GeometryArray([gm.Point(1, 2)]), properties={'items': array[0]}
    )
    values[0] = 99
    observed = rows.properties[0]['items']
    assert observed == (1, 2)


def test_arrow_table_snapshot_detaches_nested_dictionary_and_preserves_schema() -> None:
    pa = pytest.importorskip('pyarrow')

    source = bytearray(b'abc')
    dictionary = pa.Array.from_buffers(
        pa.string(),
        1,
        [None, pa.py_buffer(np.array([0, 3], dtype=np.int32)), pa.py_buffer(source)],
    )
    values = pa.DictionaryArray.from_arrays(pa.array([0, None]), dictionary)
    nested = pa.ListArray.from_arrays(pa.array([0, 2]), values)
    table = pa.table({'items': nested, 'geometry': gm.points([1], [2]).to_arrow()})
    original = table.replace_schema_metadata({b'role': b'value'})
    rows = gm.from_arrow(original)
    source[0] = ord('z')
    result = rows.to_arrow()
    assert result.schema.metadata[b'role'] == b'value'
    assert result.schema.field('items') == table.schema.field('items')
    assert result['items'].to_pylist() == [['abc', None]]
    copied_dictionary = result['items'].chunk(0).values.dictionary
    assert memoryview(copied_dictionary.buffers()[2]).readonly


def test_arrow_snapshot_preserves_binary_nested_field_metadata() -> None:
    pa = pytest.importorskip('pyarrow')
    metadata = {b'\xffkey': b'\xfe\x00value', b'text': b'ordinary'}
    field = pa.field('code', pa.int64(), nullable=False, metadata=metadata)
    source = pa.StructArray.from_arrays([pa.array([7, 11, 19])], fields=[field])
    features = gm.Features.from_columns(
        [None, None], columns={'nested': source.slice(1)}
    )
    exported = features.to_arrow().column('nested')
    assert exported.type.field('code').metadata == metadata
    assert not exported.type.field('code').nullable
    assert exported.to_pylist() == [{'code': 11}, {'code': 19}]


def test_native_arrow_snapshot_releases_producer_and_reexports_owned_buffers() -> None:
    pa = pytest.importorskip('pyarrow')
    from gometry._lib import _snapshot_arrow_array

    class Exporter:
        def __init__(self, array):
            self.array = array

        def __arrow_c_array__(self, requested_schema=None):
            return self.array.__arrow_c_array__(requested_schema)

    values = np.array([3, 5, 7], dtype=np.int64)
    source = pa.array(values)
    source_ref = weakref.ref(source)
    exporter = Exporter(source)
    owned = _snapshot_arrow_array(exporter)
    assert _snapshot_arrow_array(owned) is owned
    del source, exporter
    assert source_ref() is None
    values[:] = -1
    first = pa.array(owned)
    second = pa.array(owned)
    abandoned_capsules = owned.__arrow_c_array__()
    del abandoned_capsules, owned
    assert first.to_pylist() == [3, 5, 7]
    assert second.to_pylist() == [3, 5, 7]
    assert first.buffers()[1].address == second.buffers()[1].address
    assert memoryview(second.buffers()[1]).readonly


@pytest.mark.parametrize(
    'layout', ['list_view', 'large_list_view', 'string_view', 'run_end']
)
def test_feature_snapshot_preserves_sliced_arrow_layouts(layout) -> None:
    pa = pytest.importorskip('pyarrow')
    if layout == 'run_end':
        source = pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 4], type=pa.int16()), pa.array(['north', 'south'])
        )
        expected = ['north', 'south']
    elif layout == 'string_view':
        source = pa.array(
            ['discard', 'a string stored outside the inline view', None, 'last'],
            type=pa.string_view(),
        )
        expected = ['a string stored outside the inline view', None]
    else:
        data_type = getattr(pa, layout)(pa.int64())
        source = pa.array([[2], [3, None], [], [11, 13]], type=data_type)
        expected = [[3, None], []]
    features = gm.Features.from_columns(
        [None, None], columns={'value': source.slice(1, 2)}
    )
    result = features.to_arrow().column('value')
    assert result.type == source.type
    assert result.to_pylist() == expected


@pytest.mark.parametrize('encoding', ['wkb', 'geoarrow', 'geometry'])
def test_geoparquet_features_keep_ids_attributes_and_geometry_columns(encoding) -> None:
    pytest.importorskip('pyarrow')
    import io

    geometries = gm.points([1, 2, 3], [4, 5, 6], space=gm.Space(crs=4326))
    features = gm.Features.from_columns(
        geometries,
        columns={'name': ['west', None, 'east'], 'other': geometries},
        ids=[0, None, 2**64 - 1],
    )
    stream = io.BytesIO()
    features.to_geoparquet(stream, encoding=encoding)
    assert not stream.closed
    stream.seek(0)
    restored = gm.from_geoparquet(stream)
    assert not stream.closed
    assert restored.ids == (0, None, 2**64 - 1)
    assert restored.column('name')[:] == ('west', None, 'east')
    assert list(restored.geometries.to_wkt()) == list(geometries.to_wkt())
    assert [value.to_wkt() for value in restored.column('other')] == list(
        geometries.to_wkt()
    )
    stream.seek(0)
    selected = gm.from_geoparquet(stream, columns=[])
    assert selected.ids == (0, None, 2**64 - 1)
    with pytest.raises(KeyError):
        selected.column('name')
    stream.seek(0)
    ids_as_properties = gm.from_geoparquet(stream, id_column=None, columns=['id'])
    assert ids_as_properties.ids == (None, None, None)
    assert ids_as_properties.column('id')[:] == (0, None, 2**64 - 1)


def test_geoparquet_explicit_id_role_survives_projection_and_spatial_filter() -> None:
    pytest.importorskip('pyarrow')
    import io

    features = gm.Features.from_columns(
        gm.points([1, 5, 9], [1, 5, 9]),
        columns={'id': ['a', 'b', 'c'], 'rank': [2, 4, 6]},
        ids=[0, 11, 17],
    )
    renamed = gm.from_arrow(features.to_arrow(geometry='shape', id_column='fid'))
    stream = io.BytesIO()
    renamed.to_geoparquet(stream)
    stream.seek(0)
    selected = gm.from_geoparquet(
        stream, columns=['id'], bbox=(0, 0, 6, 6), filters=[('rank', '>', 2)]
    )
    assert selected.geometries.to_wkt() == ['POINT (5 5)']
    assert selected.ids == (11,)
    assert selected.column('id')[:] == ('b',)
    assert selected.to_arrow().column_names == ['shape', 'id', 'fid']
    with pytest.raises(KeyError):
        selected.column('rank')
    stream.seek(0)
    ordinary_ids = gm.from_geoparquet(stream, id_column=None, columns=['fid'])
    assert ordinary_ids.ids == (None, None, None)
    assert ordinary_ids.column('fid')[:] == (0, 11, 17)


def test_feature_arrow_export_preserves_columns_and_explicit_id_role() -> None:
    pa = pytest.importorskip('pyarrow')
    source = np.array([1, 2], dtype=np.int64)
    times = pa.array([1, 2], type=pa.timestamp('ns', tz='UTC'))
    features = gm.Features.from_columns(
        gm.points([1, 2], [3, 4]),
        columns={'id': ['a', 'b'], 'value': source, 'time': times},
        ids=[0, 2**64 - 1],
    )
    source[0] = 99
    with pytest.raises(ValueError, match='ID column'):
        features.to_arrow()
    table = features.to_arrow(id_column='fid', geometry='shape')
    assert table.column_names == ['shape', 'id', 'value', 'time', 'fid']
    assert table.schema.metadata[b'gometry:feature_id'] == b'fid'
    assert table['fid'].type == pa.uint64()
    assert table['fid'].to_pylist() == [0, 2**64 - 1]
    assert table['value'].to_pylist() == [1, 2]
    assert table['time'].type == times.type
    assert table['time'][0].value == 1
    exported_values = table['value'].chunk(0).buffers()[1]
    if not memoryview(exported_values).readonly:
        memoryview(exported_values).cast('q')[0] = 17
        assert features.column('value')[0] == 1


def test_arrow_exports_share_owned_whole_and_window_columns() -> None:
    pa = pytest.importorskip('pyarrow')
    source = np.arange(6, dtype=np.int64)
    features = gm.Features.from_columns(
        [None] * 6,
        columns={'rank': source, 'label': pa.array(['a', 'b', 'c', 'd', 'e', 'f'])},
        ids=np.arange(10, 16, dtype=np.uint64),
    )
    first = features.to_arrow()
    source[:] = -1
    whole = features.to_arrow()
    window = features[2:5].to_arrow()
    for name in ('rank', 'label', 'id'):
        before = first.column(name).chunk(0)
        repeated = whole.column(name).chunk(0)
        selected = window.column(name).chunk(0)
        assert repeated.buffers()[1].address == before.buffers()[1].address
        if name == 'label':
            assert selected.buffers()[1].address == before.buffers()[1].address
            assert selected.offset == 2
        else:
            assert np.shares_memory(before.to_numpy(), selected.to_numpy())
    assert window.column('rank').to_pylist() == [2, 3, 4]
    assert window.column('id').to_pylist() == [12, 13, 14]
    assert features[[4, 1, 4]].to_arrow().column('rank').to_pylist() == [4, 1, 4]
    detached = features[2:5].materialize().to_arrow()
    assert (
        detached.column('rank').chunk(0).buffers()[1].address
        != first.column('rank').chunk(0).buffers()[1].address
    )


def test_mixed_arrow_exports_share_unchanged_owned_columns() -> None:
    pa = pytest.importorskip('pyarrow')
    features = gm.Features.from_columns(
        [None] * 3,
        columns={'rank': pa.array([1, 2, 3]), 'name': pa.array(['a', 'b', 'c'])},
    )
    first = features.to_arrow()
    changed = features.with_columns({'name': ['x', 'y', 'z']})
    exported = changed.to_arrow()
    assert (
        exported.column('rank').chunk(0).buffers()[1].address
        == first.column('rank').chunk(0).buffers()[1].address
    )
    assert exported.column('name').to_pylist() == ['x', 'y', 'z']
    assert features.column('name')[:] == ('a', 'b', 'c')


def test_feature_arrow_export_normalizes_sparse_rows_and_checks_collisions() -> None:
    pytest.importorskip('pyarrow')
    features = gm.Features(
        [gm.Point(1, 2), None, gm.Point(3, 4)],
        properties=[{'a': 1}, None, {'b': None}],
    )
    table = features.to_arrow()
    assert table.column_names == ['geometry', 'a', 'b']
    assert table['a'].to_pylist() == [1, None, None]
    assert table['b'].to_pylist() == [None, None, None]
    assert b'gometry:feature_id' not in (table.schema.metadata or {})
    with pytest.raises(ValueError, match='no ID'):
        features.to_arrow(id_column='fid')
    with pytest.raises(ValueError, match='geometry column'):
        features.to_arrow(geometry='a')


def test_feature_arrow_export_preserves_all_null_id_role() -> None:
    pa = pytest.importorskip('pyarrow')
    features = gm.Features.from_columns([None, None], columns={}, ids=[None, None])
    table = features.to_arrow(id_column='fid')
    assert table.schema.metadata[b'gometry:feature_id'] == b'fid'
    assert table['fid'].type == pa.null()
    assert table['fid'].to_pylist() == [None, None]


def test_feature_arrow_export_preserves_selected_mixed_column_types() -> None:
    pa = pytest.importorskip('pyarrow')
    features = gm.Features(
        [None, None], properties=[{'name': 'first', 'omit': 1}, None], ids=[3, 4]
    )
    values = pa.array([1, 2], type=pa.timestamp('ns'))
    result = (
        features
        .with_columns({'instant': values, 'discard': [9, 9]})
        .select_columns(['instant', 'name'])[[1, 0]]
        .to_arrow()
    )
    assert result.column_names == ['geometry', 'instant', 'name', 'id']
    assert result['instant'].type == values.type
    assert [scalar.value for scalar in result['instant']] == [2, 1]
    assert result['name'].to_pylist() == [None, 'first']
    assert result['id'].to_pylist() == [4, 3]


@pytest.mark.parametrize(
    ('indices', 'expected_ids', 'expected_times'),
    [
        pytest.param([1, 0], [None, 0], [2, 1], id='selected'),
        pytest.param([], [], [], id='typed-empty'),
    ],
)
def test_arrow_feature_table_round_trip_preserves_names_metadata_and_ids(
    indices: list[int],
    expected_ids: list[int | None],
    expected_times: list[int],
) -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1, 2], [3, 4], space=gm.Space(crs=4326)).to_arrow()
    source = np.array([4, 8], dtype=np.int32)
    times = pa.array([1, 2], type=pa.timestamp('ns', tz='UTC'))
    fields = [
        pa.field('rank', pa.int32(), metadata={b'unit': b'priority'}),
        pa.field('shape', geometry.type, metadata={b'purpose': b'active'}),
        pa.field('fid', pa.uint64()),
        pa.field('id', pa.string()),
        pa.field('time', times.type),
    ]
    schema = pa.schema(
        fields, metadata={b'gometry:feature_id': b'fid', b'owner': b'test'}
    )
    table = pa.Table.from_arrays(
        [
            pa.array(source),
            geometry,
            pa.array([0, None], type=pa.uint64()),
            pa.array(['a', 'b']),
            times,
        ],
        schema=schema,
    )
    features = gm.from_arrow(table)
    assert isinstance(features, gm.Features)
    source[0] = 99
    assert features.column('rank')[:] == (4, 8)
    assert features.ids == (0, None)
    assert features[0].properties['id'] == 'a'
    assert features[0].properties['time'].value == 1
    restored = pickle.loads(pickle.dumps(features[indices]))
    exported = restored.to_arrow()
    assert exported.column_names == schema.names
    assert exported.schema.metadata[b'owner'] == b'test'
    assert exported.schema.metadata[b'gometry:feature_id'] == b'fid'
    assert exported.schema.field('rank').metadata == {b'unit': b'priority'}
    assert exported.schema.field('shape').metadata == {b'purpose': b'active'}
    assert exported['fid'].type == pa.uint64()
    assert exported['fid'].to_pylist() == expected_ids
    assert exported['time'].type == times.type
    assert exported['time'].cast(pa.int64()).to_pylist() == expected_times
    renamed = restored.to_arrow(geometry='geometry', id_column='feature_id')
    assert renamed.schema.metadata[b'gometry:feature_id'] == b'feature_id'
    assert 'geometry' in renamed.column_names


def test_arrow_pickle_shares_repeated_dictionary_labels() -> None:
    pa = pytest.importorskip('pyarrow')
    ids = pa.chunked_array([
        pa.array(['alpha', 'beta']).dictionary_encode(),
        pa.array(['gamma', 'delta']).dictionary_encode(),
    ])
    points = gm.points([1, 2, 3, 4], [5, 6, 7, 8], space=gm.Space(crs=4326))
    rows = gm.Features.from_columns(points, columns={}, ids=ids)
    restored = pickle.loads(pickle.dumps(rows[[0, 3, 1, 2]]))
    column = restored.to_arrow()['id']
    assert column.to_pylist() == ['alpha', 'delta', 'beta', 'gamma']
    addresses = [chunk.dictionary.buffers()[2].address for chunk in column.chunks]
    assert len(set(addresses)) == 2
    assert addresses == addresses[:2] * 2


def test_arrow_snapshot_shares_repeated_labels_without_unifying_codes() -> None:
    pa = pytest.importorskip('pyarrow')
    points = gm.points([1, 2, 3, 4], [5, 6, 7, 8])
    # Each batch has its own allocation. Preserve even unused labels, and
    # distinguish a missing code from one that names a missing label.
    ids = pa.chunked_array([
        pa.DictionaryArray.from_arrays(
            pa.array([key], pa.int8()), pa.array([None, name, unused]), ordered=True
        )
        for key, name, unused in (
            (1, 'a', 'x'),
            (1, 'a', 'y'),
            (None, 'a', 'x'),
            (0, 'a', 'y'),
        )
    ])
    nested = pa.chunked_array([
        pa.ListArray.from_arrays([0, 1], chunk) for chunk in ids.chunks
    ])
    rows = gm.Features.from_columns(points, columns={'tags': nested}, ids=ids)
    table = rows.to_arrow()

    class Stream:
        def __arrow_c_stream__(self, requested_schema=None):
            return table.__arrow_c_stream__(requested_schema)

    for data in (
        rows,
        gm.from_arrow(table),
        gm.from_arrow(table.to_reader()),
        gm.from_arrow(Stream()),
    ):
        for result in (data, pickle.loads(pickle.dumps(data))):
            output = result.to_arrow()
            assert output['id'].type == ids.type
            for chunks in (
                output['id'].chunks,
                [chunk.values for chunk in output['tags'].chunks],
            ):
                for actual, expected in zip(chunks, ids.chunks, strict=True):
                    assert actual.indices.equals(expected.indices)
                    assert actual.dictionary.equals(expected.dictionary)
                payloads = [x.dictionary.buffers()[2].address for x in chunks]
                assert len(set(payloads)) == 2
                assert payloads == payloads[:2] * 2


def test_arrow_empty_arrays_keep_labels_and_schema_only_readers_keep_types() -> None:
    pa = pytest.importorskip('pyarrow')
    labels = pa.array([1, None, 2], type=pa.timestamp('ns'))
    empty = pa.DictionaryArray.from_arrays(
        pa.array([], pa.int8()), labels, ordered=True
    )
    union = pa.UnionArray.from_dense(
        pa.array([], pa.int8()), pa.array([], pa.int32()), [pa.array([], pa.string())]
    )
    batch = pa.record_batch({
        'geometry': gm.points([], []).to_arrow(),
        'labels': empty,
        'detail': union,
    })
    reader = pa.RecordBatchReader.from_batches(batch.schema, [])
    result = gm.from_arrow(reader).to_arrow()
    assert result['labels'].type == empty.type
    assert result['detail'].type == union.type
    assert result.num_rows == 0

    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    rows = gm.from_arrow(reader)
    for selected in (rows, rows.materialize(), pickle.loads(pickle.dumps(rows))):
        column = selected.to_arrow()['labels']
        assert column.type == empty.type
        assert column.chunk(0).dictionary.equals(labels)

    nested = pa.ListArray.from_arrays([0, 0, 0], empty)
    features = gm.Features.from_columns([None, None], columns={'tags': nested})
    selected = features[::-1].materialize().to_arrow()['tags']
    assert selected.to_pylist() == [[], []]
    assert selected.chunk(0).values.dictionary.equals(labels)


def test_arrow_nested_field_names_checked_before_c_export() -> None:
    pa = pytest.importorskip('pyarrow')
    attr = pa.array([{'label\0en': 'Bolzano'}])
    codes = pa.DictionaryArray.from_arrays([0], attr)
    items = pa.array([[1]], type=pa.list_(pa.field('item\0x', pa.int64())))
    # PyArrow can treat differently named list children as equal types.
    chunks = pa.chunked_array([pa.array([[1]]), items])
    for column in (attr, codes, items, chunks, pa.chunked_array([], type=attr.type)):
        with pytest.raises(TypeError, match=r'columns\.info.*NUL'):
            gm.Features.from_columns([None] * len(column), columns={'info': column})
    with pytest.raises(TypeError, match=r'info.*NUL'):
        gm.Features([None], properties={'info': attr[0]})

    class COnly:
        @property
        def type(self):
            raise AssertionError('not a PyArrow array')

        def __arrow_c_array__(self, requested_schema=None):
            return attr.__arrow_c_array__(requested_schema)

    # A C-only provider already declares the shorter name.
    rows = gm.Features.from_columns([None], columns={'info': COnly()})
    assert rows[0].properties['info'] == {'label': 'Bolzano'}


def test_arrow_nested_field_names_in_pandas_storage() -> None:
    pa = pytest.importorskip('pyarrow')
    pd = pytest.importorskip('pandas')
    attr = pa.array([{'label\0en': 'Bolzano'}])
    series = pd.Series(attr, dtype=pd.ArrowDtype(attr.type))
    with pytest.raises(TypeError, match=r'columns\.info.*NUL'):
        gm.Features.from_columns([None], columns={'info': series})


def test_arrow_nested_field_names_in_empty_table_column() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([], []).to_arrow()
    # The table field can be ordinary even when the column declaration is not.
    values = pa.chunked_array([], type=pa.list_(pa.field('item\0x', pa.int64())))
    schema = pa.schema([('geometry', geometry.type), ('info', pa.list_(pa.int64()))])
    table = pa.Table.from_arrays([geometry, values], schema=schema)
    with pytest.raises(TypeError, match=r'columns\.info.*NUL'):
        gm.from_arrow(table)


def test_arrow_nested_field_names_in_tables_and_projected_files() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1], [2])
    attr = pa.array([{'label\0en': 'Bolzano', 'label': 'Bozen'}])
    name = 'town\0it'
    child = pa.field('名称', pa.string(), metadata={b'detail': b'\x00\xff'})
    valid = pa.StructArray.from_arrays([pa.array(['Bolzano'])], fields=[child])
    table = pa.table({'geometry': geometry.to_arrow(), 'info': attr, name: valid})
    empty = pa.RecordBatchReader.from_batches(table.schema, [])
    for source in (table, table.to_batches()[0], empty):
        with pytest.raises(TypeError, match=r'columns\.info.*NUL'):
            gm.from_arrow(source)
    assert gm.from_arrow(table.drop(['info']))[0].properties[name] == {
        '名称': 'Bolzano'
    }

    stream = io.BytesIO()
    geometry.to_geoparquet(stream, attributes={'info': attr, name: valid})
    with pytest.raises(TypeError, match=r'columns\.info.*NUL'):
        gm.from_geoparquet(stream)
    assert gm.from_geoparquet(stream, columns=[name])[0].properties[name] == {
        '名称': 'Bolzano'
    }


def test_arrow_reader_rejects_extensions_at_the_declaring_batch() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1], [2]).to_arrow()
    extension = {b'ARROW:extension:name': b'custom.code'}

    def batch(metadata=None):
        field = pa.field('code', pa.int64(), metadata=metadata)
        labels = pa.StructArray.from_arrays([pa.array([3])], fields=[field])
        codes = pa.DictionaryArray.from_arrays(pa.array([0], pa.int8()), labels)
        return pa.record_batch({'geometry': geometry, 'tags': codes})

    first, unknown = batch(), batch(extension)

    # Even metadata-aware schema equality can miss declarations in a
    # dictionary's value type. Do not lose a declaration or defer rejection.
    def source():
        yield first
        yield unknown
        raise AssertionError('read beyond unsupported extension')

    reader = pa.RecordBatchReader.from_batches(first.schema, source())
    with pytest.raises(TypeError, match=r'columns\.tags\.code'):
        gm.from_arrow(reader)
    table = pa.Table.from_batches([first, unknown])
    with pytest.raises(TypeError, match=r'columns\.tags\.code'):
        gm.from_arrow(table)
    batches = gm.from_arrow_batches(table)
    accepted = next(batches)
    with pytest.raises(TypeError, match=r'columns\.tags\.code'):
        next(batches)
    assert accepted.column('tags')[:] == ({'code': 3},)
    with pytest.raises(TypeError, match=r'columns\.tags\.code'):
        gm.Features.from_columns([None] * 2, columns={'tags': table['tags']})
    opaque = first.schema.field('tags').with_metadata(extension)
    declared = first.schema.set(1, opaque)
    with pytest.raises(TypeError, match=r'columns\.tags'):
        gm.from_arrow(pa.RecordBatchReader.from_batches(declared, [first]))
    ordinary = batch({b'detail': b'\x00\xff'})
    plain = pa.RecordBatchReader.from_batches(first.schema, [first, ordinary])
    assert gm.from_arrow(plain).column('tags')[:] == ({'code': 3}, {'code': 3})


def test_arrow_feature_export_updates_geometry_metadata_after_edits() -> None:
    pa = pytest.importorskip('pyarrow')
    first = gm.points([1, 2], [3, 4], space=gm.Space(crs=4326))
    second = gm.points([5, 6], [7, 8], space=gm.Space(crs=4326))
    geo = {
        'version': '1.1.0',
        'primary_column': 'shape',
        'columns': {
            'shape': {'encoding': 'point', 'geometry_types': ['Point']},
            'secondary': {'encoding': 'point', 'geometry_types': ['Point']},
        },
    }
    source = pa.table({
        'shape': first.to_arrow(),
        'secondary': second.to_arrow(),
        'name': ['a', 'b'],
    }).replace_schema_metadata({b'geo': json.dumps(geo).encode(), b'other': b'kept'})
    features = gm.from_arrow(source).select_columns(['name'])
    features = features.with_geometries(
        gm.points([10, 20], [30, 40], space=gm.Space(crs=4326))
    )
    exported = features.to_arrow(geometry='renamed')
    metadata = json.loads(exported.schema.metadata[b'geo'])
    assert metadata['primary_column'] == 'renamed'
    assert set(metadata['columns']) == {'renamed'}
    assert metadata['columns']['renamed']['bbox'] == [10, 30, 20, 40]
    assert exported.schema.metadata[b'other'] == b'kept'
    restored = gm.from_arrow(exported)
    assert restored.geometries.to_wkt() == ['POINT (10 30)', 'POINT (20 40)']


def test_arrow_table_id_role_is_explicit_and_never_guessed() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1], [2]).to_arrow()
    table = pa.table({'shape': geometry, 'id': [7]})
    ordinary = gm.from_arrow(table)
    assert ordinary.ids == (None,)
    assert ordinary.column('id')[:] == (7,)
    marked = table.replace_schema_metadata({b'gometry:feature_id': b'id'})
    assert gm.from_arrow(marked).ids == (7,)
    disabled = gm.from_arrow(marked, id_column=None)
    assert disabled.ids == (None,)
    assert disabled.column('id')[:] == (7,)
    assert b'gometry:feature_id' not in (disabled.to_arrow().schema.metadata or {})
    with pytest.raises(ValueError, match='ID column'):
        gm.from_arrow(
            table.replace_schema_metadata({b'gometry:feature_id': b'missing'})
        )


def test_arrow_feature_table_requires_unambiguous_active_geometry() -> None:
    pa = pytest.importorskip('pyarrow')
    first = gm.points([1], [2]).to_arrow()
    second = gm.points([3], [4]).to_arrow()
    table = pa.table({'first': first, 'second': second})
    with pytest.raises(ValueError, match='geometry column'):
        gm.from_arrow(table)
    features = gm.from_arrow(table, geometry='first')
    assert features.column('second')[0] == gm.Point(3, 4)
    exported = features.to_arrow()
    assert exported['second'].type.extension_name == 'geoarrow.point'


def test_arrow_binary_property_does_not_compete_with_geoarrow_geometry() -> None:
    pa = pytest.importorskip('pyarrow')
    table = pa.table({
        'shape': gm.points([1, 2], [3, 4]).to_arrow(),
        'payload': pa.array([b'first', b'second'], type=pa.binary()),
    })
    features = gm.from_arrow(table)
    assert features.geometries.to_wkt() == ['POINT (1 3)', 'POINT (2 4)']
    assert features.column('payload')[:] == (b'first', b'second')

    class COnly:
        def __arrow_c_stream__(self, requested_schema=None):
            return table.__arrow_c_stream__(requested_schema)

    native = gm.from_arrow(COnly())
    assert native.column('payload')[:] == (b'first', b'second')


def test_unknown_arrow_extension_values_are_rejected_for_every_provider() -> None:
    pa = pytest.importorskip('pyarrow')

    class OpaqueType(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.int64(), 'gometry.test.opaque')

        def __arrow_ext_serialize__(self):
            return b'extension-metadata'

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            assert storage_type == pa.int64()
            assert serialized == b'extension-metadata'
            return cls()

    extension = OpaqueType()
    pa.register_extension_type(extension)
    try:
        column = pa.ExtensionArray.from_storage(extension, pa.array([7, None]))
        with pytest.raises(TypeError, match=r'columns\.opaque'):
            gm.Features.from_columns([None, None], columns={'opaque': column})
        table = pa.table({
            'shape': gm.points([1, 2], [3, 4]).to_arrow(),
            'opaque': column,
        })

        class COnly:
            def __arrow_c_stream__(self, requested_schema=None):
                return table.__arrow_c_stream__(requested_schema)

        with pytest.raises(TypeError, match=r'columns\.opaque'):
            gm.from_arrow(COnly())
    finally:
        pa.unregister_extension_type('gometry.test.opaque')


def test_eager_arrow_reader_snapshots_aligned_columns_and_ids() -> None:
    pa = pytest.importorskip('pyarrow')
    space = gm.Space(crs=4326, model='spherical')
    shapes = gm.GeometryArray([gm.Point(1, 2, space=space), None], space=space)
    table = pa.table({
        'name': ['first', None],
        'shape': shapes.to_arrow(encoding='wkb'),
        'key': [None, 73],
    }).replace_schema_metadata({b'gometry:feature_id': b'key'})
    reader = pa.RecordBatchReader.from_batches(
        table.schema, iter(table.to_batches(max_chunksize=1))
    )

    result = gm.from_arrow(reader)

    assert result.geometries.space == space
    assert result.geometries.to_wkt() == ['POINT (1 2)', None]
    assert result.column('name')[:] == ('first', None)
    assert tuple(result.ids) == (None, 73)


def test_arrow_feature_batches_are_incremental_and_caller_owned() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1, 2], [3, 4]).to_arrow()
    table = pa.table({'shape': geometry, 'name': ['first', 'second']})
    reader = pa.RecordBatchReader.from_batches(
        table.schema, table.to_batches(max_chunksize=1)
    )
    batches = gm.from_arrow_batches(reader)
    first = next(batches)
    assert first.column('name')[:] == ('first',)
    batches.close()
    assert reader.read_next_batch()['name'].to_pylist() == ['second']


def test_arrow_feature_batches_forward_frame_hints() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.GeometryArray([gm.Point(1, 2)]).to_arrow(encoding='wkb')
    table = pa.table({'shape': geometry, 'name': ['row']})
    reader = pa.RecordBatchReader.from_batches(
        table.schema, table.to_batches(max_chunksize=1)
    )

    first = next(gm.from_arrow_batches(reader, crs=4326))
    assert first.geometries.crs == gm.CRS('EPSG:4326')


def test_arrow_feature_batches_forward_complete_space_to_empty_rows() -> None:
    pa = pytest.importorskip('pyarrow')
    space = gm.Space(crs=4326, model='spherical')
    geometry = gm.GeometryArray([None], space=space).to_arrow(encoding='wkb')
    table = pa.table({'shape': geometry, 'name': ['missing']})
    reader = pa.RecordBatchReader.from_batches(
        table.schema, table.to_batches(max_chunksize=1)
    )

    first = next(gm.from_arrow_batches(reader, space=space))

    assert first.geometries.space == space
    assert first.geometries.is_missing.tolist() == [True]


def test_arrow_c_feature_batches_are_incremental_and_closeable() -> None:
    pa = pytest.importorskip('pyarrow')
    geometry = gm.points([1, 2], [3, 4]).to_arrow()
    table = pa.table({'shape': geometry, 'name': ['first', 'second']})
    batches = table.to_batches(max_chunksize=1)
    produced = []

    def source():
        for index, batch in enumerate(batches):
            produced.append(index)
            yield batch

    reader = pa.RecordBatchReader.from_batches(table.schema, source())

    class StreamOnly:
        def __arrow_c_stream__(self, requested_schema=None):
            return reader.__arrow_c_stream__(requested_schema)

    result = gm.from_arrow_batches(StreamOnly())
    assert produced == []
    first = next(result)
    assert produced == [0]
    assert first.column('name')[:] == ('first',)
    result.close()
    assert first.column('name')[:] == ('first',)
    assert reader.read_next_batch()['name'].to_pylist() == ['second']


def test_arrow_c_batch_failure_preserves_previously_yielded_snapshot() -> None:
    pa = pytest.importorskip('pyarrow')
    table = pa.table({'shape': gm.points([1], [2]).to_arrow(), 'name': ['saved']})

    def source():
        yield table.to_batches()[0]
        raise RuntimeError('producer failed')

    reader = pa.RecordBatchReader.from_batches(table.schema, source())

    class StreamOnly:
        def __arrow_c_stream__(self, requested_schema=None):
            return reader.__arrow_c_stream__(requested_schema)

    batches = gm.from_arrow_batches(StreamOnly())
    first = next(batches)
    with pytest.raises((OSError, RuntimeError), match='producer failed'):
        next(batches)
    assert first.column('name')[:] == ('saved',)


def test_mapping_provider_duplicate_keys_are_not_overwritten() -> None:
    class MappingProvider:
        def keys(self):
            return iter(('name', 'name'))

        def __getitem__(self, key):
            return key

    with pytest.raises(gm.GeometryError, match='duplicate'):
        gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=MappingProvider())


def test_mapping_provider_keys_must_be_an_iterable_of_keys() -> None:
    class MappingProvider:
        def keys(self):
            return 'name'

        def __getitem__(self, key):
            return key

    with pytest.raises(TypeError, match=r'keys\(\)'):
        gm.Features(gm.GeometryArray([gm.Point(1, 2)]), properties=MappingProvider())


@pytest.mark.parametrize('storage', ['rows', 'broadcast', 'columns', 'replacement'])
def test_nullable_uint64_exports_exactly(storage: str) -> None:
    pa = pytest.importorskip('pyarrow')
    g = gm.points([1.0, 2.0], [3.0, 4.0])
    rank = 2**64 - 1
    f = gm.Features(g)
    expected = [rank, None]
    if storage == 'rows':
        f = gm.Features(g, [{'rank': rank}, None])
    elif storage == 'broadcast':
        f = gm.Features(g, {'rank': rank})
        expected = [rank, rank]
    elif storage == 'columns':
        f = gm.Features.from_columns(g, columns={'rank': iter(expected)})
    else:
        f = f.with_columns({'rank': expected})
    assert f.to_arrow()['rank'].type == pa.uint64()
    assert f.to_arrow()['rank'].to_pylist() == expected

    stream = io.BytesIO()
    f.to_geoparquet(stream)
    assert list(gm.from_geoparquet(stream).column('rank')) == expected
    if storage == 'columns':
        stream = io.BytesIO()
        g.to_geoparquet(stream, attributes={'rank': iter(expected)})
        assert list(gm.from_geoparquet(stream).column('rank')) == expected


@pytest.mark.parametrize('destination', ['pandas', 'geopandas', 'polars'])
def test_dataframe_does_not_round_integers(destination: str) -> None:
    pytest.importorskip(destination)
    cols = {
        'nullable': [2**64 - 1, None],
        'mixed': [0.5, 2**53 + 1],
        'unbounded': [2**140 + 1, None],
        'both_signs': [-1, 2**64 - 1],
    }
    f = gm.Features.from_columns(gm.points([0, 1], [0, 2]), columns=cols)
    frame = getattr(f, f'to_{destination}')()
    for key, values in cols.items():
        series = frame[key]
        actual = (
            series.to_list()
            if destination == 'polars'
            else series.to_numpy(dtype=object, na_value=None).tolist()
        )
        assert actual == values
        for got, want in zip(actual, values, strict=True):
            if type(want) is int:
                assert isinstance(got, (int, np.integer))
                assert int(got) == want


def test_nullable_numeric_properties_keep_their_mask_and_values() -> None:
    pytest.importorskip('geopandas')
    pytest.importorskip('pyarrow')
    points = gm.points([0, 1, 2], [1, 2, 3])
    rows = gm.Features.from_columns(
        points,
        columns={
            'rank': [1, None, 2],
            'count': [2**63 + 1, None, 0],
            'score': np.ma.array([np.nan, 99.0, 0.5], mask=[False, True, False]),
            'mixed': [None, 1, 0.5],
        },
    )
    for frame in (rows.to_pandas(), rows.to_geopandas()):
        assert frame['rank'].dtype.kind == 'i'
        assert frame['count'].dtype.kind == 'u'
        assert frame['score'].dtype.kind == 'f'
        assert frame['score'].isna().tolist() == [False, True, False]
        assert (frame['score'] + 1).iloc[2] == 1.5

    reordered = rows.to_geopandas().iloc[::-1]
    table = gm.from_geopandas(reordered).to_arrow()
    assert table['rank'].to_pylist() == [2, None, 1]
    assert table['count'].to_pylist() == [0, None, 2**63 + 1]
    assert table['mixed'].to_pylist() == [0.5, 1, None]
    assert table['score'].null_count == 1
    score = table['score'].to_pylist()
    assert score[:2] == [0.5, None]
    assert np.isnan(score[2])


def test_sparse_properties_do_not_confuse_nan_with_missing_keys() -> None:
    pytest.importorskip('geopandas')
    rows = gm.Features(
        gm.points([0, 1, 2], [1, 2, 3]),
        [{'a': 1.5, 'b': 'water'}, {'a': np.nan, 'b': np.nan}, {}],
    )
    back = gm.from_geopandas(rows.to_geopandas())
    for name in ('a', 'b'):
        assert np.isnan(back.column(name)[1])
        assert back.column(name)[2] is None


def test_pandas_attribute_columns_keep_valid_nan_on_disk() -> None:
    pd = pytest.importorskip('pandas')
    pytest.importorskip('pyarrow.parquet')
    points = gm.points([1, 2], [3, 4])
    stream = io.BytesIO()
    points.to_geoparquet(
        stream,
        attributes={
            'score': pd.Series([np.nan, pd.NA], dtype=object),
            'dense': pd.Series([0.5, np.nan]),
            'date': pd.Series([np.datetime64('2026-02-01', 'D'), pd.NA], dtype=object),
        },
    )
    stream.seek(0)
    table = read_parquet_buffer(stream)
    assert table['score'].null_count == 1
    assert np.isnan(table['score'][0].as_py())
    assert table['dense'].null_count == 0
    assert np.isnan(table['dense'][1].as_py())
    assert table['date'].to_pylist() == [date(2026, 2, 1), None]


def test_polars_mixed_numbers_ignore_first_non_null_type() -> None:
    pl = pytest.importorskip('polars')
    f = gm.Features.from_columns(
        [None, None, None],
        columns={
            'rank': [None, 1, 2.5],
            'wide': [None, 2**80, 2.5],
            'exact': [None, 2**80 + 1, 2.5],
        },
    )
    for selected in (f, f[::-1]):
        frame = selected.to_polars()
        assert frame['rank'].dtype == frame['wide'].dtype == pl.Float64
        assert frame['exact'].dtype == pl.Object
        for key in ('rank', 'wide', 'exact'):
            assert frame[key].to_list() == list(selected.column(key))


@pytest.mark.parametrize(
    'values',
    [
        ['a', b'a'],
        [1, True],
        [1.0, True],
        [date(2026, 1, 1), datetime(2026, 1, 1, 14, tzinfo=UTC)],
        [
            datetime(2026, 1, 1, tzinfo=UTC).replace(tzinfo=None),
            datetime(2026, 1, 1, tzinfo=UTC),
        ],
        [time(14, tzinfo=UTC), None],
    ],
)
def test_incompatible_property_scalars_are_not_coerced(values: list[object]) -> None:
    pytest.importorskip('pyarrow')
    pl = pytest.importorskip('polars')
    for column in (values, [{'items': [value]} for value in values]):
        f = gm.Features.from_columns([None, None], columns={'detail': column})
        for selected in (f, f[::-1]):
            with pytest.raises(TypeError, match='detail'):
                selected.to_arrow()
            with pytest.raises(TypeError, match='detail'):
                selected.to_geoparquet(io.BytesIO())
            series = selected.to_polars()['detail']
            assert series.dtype == pl.Object
            assert series.to_list() == list(selected.column('detail'))


def test_direct_geoparquet_object_attributes_use_scalar_inference() -> None:
    pytest.importorskip('pyarrow')
    pd = pytest.importorskip('pandas')
    points = gm.points([1, 2], [3, 4])
    for source in (
        np.array(['a', b'a'], dtype=object),
        pd.Series([1.0, True], dtype=object),
    ):
        with pytest.raises(TypeError, match='detail'):
            points.to_geoparquet(io.BytesIO(), attributes={'detail': source})
    stream = io.BytesIO()
    points.to_geoparquet(
        stream, attributes={'data': pd.Series([pd.NA, b'a'], dtype=object)}
    )
    assert list(gm.from_geoparquet(stream).column('data')) == [None, b'a']


@pytest.mark.parametrize('storage', ['list', 'numpy', 'series', 'index', 'extension'])
def test_direct_geoparquet_untyped_scalars_share_feature_admission(
    storage: str,
) -> None:
    pytest.importorskip('pyarrow')
    pd = pytest.importorskip('pandas')
    points = gm.points([1, 2], [3, 4])
    for pair in (
        [np.bool_(True), 1],
        [1.0, True],
        [np.str_('abc'), b'abc'],
        [date(2026, 1, 1), pd.Timestamp(1, tz='UTC')],
        [pd.Timestamp(1), pd.Timestamp(2, tz='UTC')],
    ):
        values = (
            pair
            if storage == 'list'
            else {
                'numpy': np.array,
                'series': pd.Series,
                'index': pd.Index,
                'extension': pd.array,
            }[storage](pair, dtype=object)
        )
        with pytest.raises(TypeError, match='observation'):
            points.to_geoparquet(io.BytesIO(), attributes={'observation': values})


def test_direct_geoparquet_pandas_timestamp_column_keeps_nanoseconds() -> None:
    pa = pytest.importorskip('pyarrow')
    pd = pytest.importorskip('pandas')
    points = gm.points([1, 2], [3, 4])
    stream = io.BytesIO()
    when = pd.Series([1, None], dtype='datetime64[ns, UTC]')
    typed = pa.array([4, 5], type=pa.int16())
    points.to_geoparquet(
        stream,
        attributes={
            'when': when,
            'index': when.array,
            'objects': pd.Index(list(when), dtype=object),
            'duration': [pd.Timedelta(1), pd.NaT],
            'arrow': list(typed),
        },
    )
    table = gm.from_geoparquet(stream).to_arrow()
    for name in ('when', 'index', 'objects'):
        assert table[name].combine_chunks().equals(pa.array(when))
    assert (
        table['duration']
        .combine_chunks()
        .equals(pa.array([1, None], type=pa.duration('ns')))
    )
    assert table['arrow'].combine_chunks().equals(typed)


@pytest.mark.parametrize(
    'values',
    [
        [Decimal('1E+37'), Decimal('0.1')],
        [Decimal('Infinity'), Decimal(1)],
        [Decimal('0E+40'), Decimal(1)],
        [Decimal('1E-40'), None],
        [[Decimal('1.0')], [Decimal('2.34')]],
        [timedelta.max, timedelta.min],
        [{'lag': timedelta(seconds=10**13)}, {'lag': timedelta(microseconds=1)}],
    ],
)
def test_polars_unsafe_inference_keeps_exact_objects(values: list[object]) -> None:
    pl = pytest.importorskip('polars')
    f = gm.Features.from_columns([None, None], columns={'detail': values})
    for selected in (f, f[::-1]):
        series = selected.to_polars()['detail']
        assert series.to_list() == list(selected.column('detail'))
        assert series.dtype == pl.Object


def test_polars_wide_arrow_decimals_keep_values_and_nulls() -> None:
    pl = pytest.importorskip('polars')
    pa = pytest.importorskip('pyarrow')
    values = [Decimal('1E+40'), None, Decimal(1)]
    amount = pa.array(values, type=pa.decimal256(41, 0))
    f = gm.Features.from_columns([None, None, None], columns={'amount': amount})
    series = f.to_polars()['amount']
    assert series.dtype == pl.Object
    assert series.to_list() == values


def test_polars_native_decimal_and_duration_ranges() -> None:
    pl = pytest.importorskip('polars')
    limits = [timedelta(microseconds=-(2**63)), timedelta(microseconds=2**63 - 1)]
    columns = {
        'amount': [Decimal('1.0'), Decimal('2.34')],
        'tiny': [Decimal(0), Decimal('1E-38')],
        'items': [[Decimal('1.23')], [Decimal('2.34')]],
        'lag': limits,
    }
    frame = gm.Features.from_columns([None, None], columns=columns).to_polars()
    assert frame['amount'].sum() == Decimal('3.34')
    assert frame['tiny'].sum() == Decimal('1E-38')
    assert frame['items'].list.sum().to_list() == [Decimal('1.23'), Decimal('2.34')]
    assert frame['lag'].dtype == pl.Duration('us')
    assert frame['lag'].to_list() == limits


def test_decimal_mixed_numbers_use_polars_objects() -> None:
    pl = pytest.importorskip('polars')
    amount = Decimal('1.1000000000000000001')
    f = gm.Features.from_columns(
        [None, None],
        columns={
            'rate': [2.5, amount],
            'count': [amount, 1],
            'nested': [[amount], [2.5]],
        },
    )
    for selected in (f, f[::-1]):
        frame = selected.to_polars()
        for key in ('rate', 'count', 'nested'):
            assert frame[key].dtype == pl.Object
            assert frame[key].to_list() == list(selected.column(key))


@pytest.mark.parametrize('destination', ['pandas', 'geopandas', 'polars'])
def test_fractional_utc_offset_keeps_the_exact_instant(destination: str) -> None:
    pytest.importorskip(destination)
    zone = timezone(timedelta(seconds=3, microseconds=21))
    observed = datetime(2026, 1, 1, tzinfo=zone)
    rows = gm.Features.from_columns([None, None], columns={'date': [observed, None]})
    actual = getattr(rows, f'to_{destination}')()['date'].to_list()
    assert actual == [observed, None]
    assert actual[0].astimezone(UTC) == observed.astimezone(UTC)


def test_aware_feature_datetimes_keep_instants_across_offset_change() -> None:
    pytest.importorskip('pyarrow')
    pytest.importorskip('polars')
    instants = [
        datetime.fromisoformat('2025-03-29T11:00:00.123456+01:00'),
        datetime.fromisoformat('2025-03-30T11:00:00.123456+02:00'),
    ]
    f = gm.Features.from_columns([gm.Point(1, 2), None], columns={'observed': instants})
    stream = io.BytesIO()
    f.to_geoparquet(stream)
    for values in (
        gm.from_geoparquet(stream).to_arrow()['observed'].to_pylist(),
        f.to_polars()['observed'].to_list(),
    ):
        assert values == instants


def test_compatible_feature_timezones_and_binary_columns_round_trip() -> None:
    pa = pytest.importorskip('pyarrow')
    observed = datetime(2026, 1, 1, 14, tzinfo=UTC)
    typed = pa.array([1, None], type=pa.timestamp('ns', tz='UTC'))
    f = gm.Features.from_columns(
        [gm.Point(1, 2), None],
        columns={'observed': [observed, None], 'ns': typed, 'data': [b'a', None]},
    )
    stream = io.BytesIO()
    f.to_geoparquet(stream)
    for restored in (gm.from_arrow(f.to_arrow()), gm.from_geoparquet(stream)):
        table = restored.to_arrow()
        assert table['ns'].combine_chunks().equals(typed)
        assert table['observed'].to_pylist() == [observed, None]
        assert table['data'].to_pylist() == [b'a', None]


def test_feature_selection_uses_live_property_type_facts() -> None:
    pa = pytest.importorskip('pyarrow')
    g = gm.points([0, 1, 2, 3], [0, 2, 4, 6])
    original = gm.Features.from_columns(g, columns={'n': [-1, 2**64 - 1, None, 1]})
    for selected in (original[1:3], original[[2, 1]][[1, 0]]):
        table = selected.select_columns(['n']).to_arrow()
        assert table['n'].type == pa.uint64()
        assert table['n'].to_pylist() == [2**64 - 1, None]
    replaced = original.with_columns({'n': [11, 12, 13, 14]})
    assert replaced.to_arrow()['n'].type == pa.int64()
    assert replaced.to_arrow()['n'].to_pylist() == [11, 12, 13, 14]


def test_arrow_property_and_id_export_from_byteswapped_numpy() -> None:
    pa = pytest.importorskip('pyarrow')
    swapped = '>' if np.little_endian else '<'
    values = np.array([2**64 - 1, 0], dtype=f'{swapped}u8')
    f = gm.Features.from_columns(
        gm.points([0, 1], [0, 2]), columns={'rank': values}, ids=values
    )[[1, 0]]
    exported = f.to_arrow()
    for name in ('rank', 'id'):
        assert exported[name].type == pa.uint64()
        assert exported[name].to_pylist() == [0, 2**64 - 1]
    assert not values.dtype.isnative
    assert list(f.column('rank')) == [0, 2**64 - 1]


def test_numpy_temporal_arrow_export_is_exact_in_nested_and_typed_columns() -> None:
    pa = pytest.importorskip('pyarrow')
    f = gm.Features.from_columns(
        gm.points([0, 1], [0, 2]),
        columns={
            'day': [np.datetime64('2026-01-01', 'D'), None],
            'instant': [
                {'values': [np.datetime64(1, 'ns'), np.datetime64('NaT', 'ns')]},
                None,
            ],
            'multiplied': np.array([1, 'NaT'], dtype='datetime64[2s]'),
        },
    )
    arrow = f.to_arrow()
    assert arrow['day'].to_pylist() == [date(2026, 1, 1), None]
    instants = arrow['instant'].chunk(0).field('values').values
    assert instants.type == pa.timestamp('ns')
    assert instants.cast(pa.int64()).to_pylist() == [1, None]
    assert arrow['multiplied'].cast(pa.int64()).to_pylist() == [2, None]
    stream = io.BytesIO()
    f.to_geoparquet(stream)
    restored = gm.from_geoparquet(stream).to_arrow()['instant'].chunk(0)
    assert restored.field('values').values.cast(pa.int64()).to_pylist() == [1, None]
    oversized = f.with_columns({'day': np.array([2**31, 'NaT'], dtype='datetime64[D]')})
    with pytest.raises(TypeError, match=r"column 'day'.*signed 32-bit Date"):
        oversized.to_arrow()


def test_masked_temporal_attributes_preserve_nat_and_the_mask() -> None:
    pa = pytest.importorskip('pyarrow')
    points = gm.points([0, 1, 2], [0, 2, 4])
    elapsed = np.ma.array(
        np.array([3, 5, 'NaT'], dtype='timedelta64[ms]'), mask=[True, False, False]
    )
    expected = pa.array([None, 5, None], type=pa.duration('ms'))
    stream = io.BytesIO()
    points.to_geoparquet(stream, attributes={'elapsed': elapsed})
    restored = gm.from_geoparquet(stream)
    assert restored.to_arrow()['elapsed'].combine_chunks().equals(expected)
    rows = gm.Features.from_columns(points, columns={'elapsed': elapsed})
    assert (
        rows[[0, 2]]
        .to_arrow()['elapsed']
        .combine_chunks()
        .equals(expected.take([0, 2]))
    )


def test_numpy_temporal_polars_export_uses_exact_units() -> None:
    pl = pytest.importorskip('polars')
    f = gm.Features(
        gm.points([0, 1], [0, 2]),
        [
            {
                'day': np.datetime64('2026-01-01', 'D'),
                'duration': np.timedelta64(1, 'ns'),
            },
            None,
        ],
    )
    frame = f.to_polars()
    assert frame['day'].to_list() == [date(2026, 1, 1), None]
    assert frame['duration'].dtype == pl.Duration('ns')
    assert frame['duration'].to_physical().to_list() == [1, None]


def test_nullable_dataframe_values_enter_through_all_feature_boundaries() -> None:
    pd = pytest.importorskip('pandas')
    gpd = pytest.importorskip('geopandas')
    g = gm.points([0, 1], [0, 2])
    values = pd.Series([2**64 - 1, None], dtype='UInt64')
    f = gm.Features.from_columns(g, columns={'n': values}, ids=values)
    assert list(f.column('n')) == list(f.ids) == [2**64 - 1, None]
    assert list(f.with_columns({'n': values.array}).column('n')) == list(f.ids)
    assert list(f.with_ids(values.array).ids) == list(f.ids)
    feature = gm.Feature(g[0], properties={'n': pd.NaT, 'x': float('nan')}, id=pd.NA)
    assert feature.id is None
    assert feature.properties['n'] is None
    assert np.isnan(feature.properties['x'])
    frame = gpd.GeoDataFrame({'n': values}, geometry=gpd.points_from_xy([0, 1], [0, 2]))
    assert list(gm.from_geopandas(frame).column('n')) == list(f.column('n'))


def test_arrow_scalar_ids_match_arrow_columns() -> None:
    pa = pytest.importorskip('pyarrow')
    g = gm.points([0, 1], [0, 2])
    ids = pa.array([2**64 - 1, None], type=pa.uint64())
    assert list(gm.Features(g, ids=list(ids)).ids) == list(gm.Features(g, ids=ids).ids)
    with pytest.raises(TypeError, match='feature ids'):
        gm.Feature(g[0], id=pa.scalar(1, type=pa.timestamp('ns')))


def test_arrow_property_does_not_narrow_unsupported_values() -> None:
    pytest.importorskip('pyarrow')
    g = gm.points([0, 1], [0, 2])
    f = gm.Features.from_columns(g, columns={'n': [2**64 - 1, -1]})
    with pytest.raises(TypeError, match=r"column 'n'.*single Arrow int64 or uint64"):
        f.to_arrow()
    if np.dtype(np.longdouble).itemsize <= 8:
        return
    f = f.with_columns({'n': [1, np.longdouble('1.000000000000000001')]})
    with pytest.raises(TypeError, match=r"column 'n'.*extended-precision"):
        f.to_arrow()
