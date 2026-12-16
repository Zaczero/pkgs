"""GeoJSON Feature and FeatureCollection boundary behavior."""

import copy
import json
import math
import pickle
import sys
import types

import gometry as gm
import numpy as np
import pytest


class _FeatureId(int):
    """Distinct int object used to prove object-lane identity is retained."""


def test_feature_to_geojson_and_geo_interface() -> None:
    point = gm.Point(1, 2)
    feature = gm.Feature(point, properties={'name': 'A'}, id=7)
    assert feature.__geo_interface__['geometry'] == point.__geo_interface__
    assert json.loads(feature.to_geojson()) == feature.__geo_interface__


def test_feature_writers_match_legacy_json_bytes() -> None:
    # The former public path dumped an oriented mapping with sorted geometry
    # keys, unlike the scalar writer. Protocol mappings no longer orient rings.
    geometry = gm.GeometryCollection([
        gm.Point(-0.0, 1e-5, z=1e16),
        gm.from_wkt('POINT EMPTY'),
        gm.LineString([(-1e-4, 1e-6), (0, 1)]),
        gm.from_wkt('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'),
        gm.from_wkt('MULTIPOINT ((1 0), (0 1))'),
        gm.from_wkt('MULTILINESTRING ((0 0, 1 1))'),
        gm.from_wkt('MULTIPOLYGON (((0 0, 0 2, 2 2, 2 0, 0 0)))'),
    ])
    properties = {
        'z📍': [True, False, None, -(2**100), 2**64 - 1, 2**63, 2**64],
        'a\x7f': {'z': 'é📍\t\b\f\r\n\x00"\\/', 'a': (-0.0, 1e-5, 1e-6, 1e-7)},
        'scales': [5e-324, 1.7976931348623157e308, 1e23, 1e15, 1e16],
    }
    rows = gm.Features(
        [geometry, None, gm.Point(1, 2)],
        properties=[properties, {}, None],
        ids=['a\ud800\x7f漢📍', 2**100, -0.0],
    )[[2, 0, 1, 0]]
    oriented = gm.Features(
        rows.geometries.orient_polygons(), properties=rows.properties, ids=rows.ids
    )
    expected = json.dumps(
        oriented.__geo_interface__, allow_nan=False, separators=(',', ':')
    )
    assert rows.to_geojson() == expected
    for feature, reference in zip(rows, oriented, strict=True):
        assert feature.to_geojson() == json.dumps(
            reference.__geo_interface__, allow_nan=False, separators=(',', ':')
        )
    assert b''.join(
        gm.to_geojson([rows[:1], rows[:0], rows[1:3], rows[3:]], stream=True)
    ) == (expected.encode('ascii'))


def test_geojson_document_bytes_match_text_and_stream() -> None:
    point = gm.Point(1, 2)
    feature = gm.Feature(point, properties={'name': 'Łódź📍'})
    rows = gm.Features([point, None], properties=[feature.properties, {}])
    for value in (point, feature, rows):
        document = gm.to_geojson(value)
        assert type(document) is bytes
        assert document == value.to_geojson().encode('utf-8')
        assert list(gm.to_geojson(value, stream=True)) == [document]
    assert gm.to_geojson(iter([rows[:1], rows[1:]])) == gm.to_geojson(rows)


def test_resident_collection_streams_before_a_late_feature_error() -> None:
    rows = gm.Features([None] * 4096)
    chunks = gm.to_geojson(rows, stream=True)
    assert b''.join(chunks) == gm.to_geojson(rows)
    bad = gm.Features([None] * 4096, properties=[{}] * 4095 + [{'bad': b'bytes'}])
    chunks = gm.to_geojson(bad, stream=True)
    assert next(chunks).endswith(b'[')
    assert b'"type":"Feature"' in next(chunks)
    with pytest.raises(gm.GeometryError, match=r"feature 4095 property 'bad'"):
        list(chunks)
    assert list(chunks) == []
    # The caller chose one page: do not split it or expose part of it on error.
    chunks = gm.to_geojson([bad], stream=True)
    assert next(chunks).endswith(b'[')
    with pytest.raises(gm.GeometryError, match=r"feature 4095 property 'bad'"):
        next(chunks)


def test_to_geojson_is_lazy_and_exhaustion_publishes_the_footer() -> None:
    observed: list[int] = []
    empty = gm.Features([])

    def pages():
        observed.append(0)
        yield empty
        observed.append(1)
        yield gm.Features([gm.Point(1, 2)])
        observed.append(2)
        yield gm.Features([None])

    chunks = gm.to_geojson(pages(), stream=True)
    assert next(chunks) == b'{"type":"FeatureCollection","features":['
    assert not observed
    assert next(chunks).startswith(b'{"type":"Feature",')
    assert observed == [0, 1]
    assert next(chunks).startswith(b',{"type":"Feature",')
    assert observed == [0, 1, 2]
    assert list(chunks) == [b']}']
    assert b''.join(gm.to_geojson([empty], stream=True)) == empty.to_geojson().encode(
        'ascii'
    )
    assert b''.join(gm.to_geojson([], stream=True)) == empty.to_geojson().encode(
        'ascii'
    )


def test_to_geojson_yields_no_part_of_the_failing_page() -> None:
    good = gm.Features([gm.Point(1, 2), None])
    bad = gm.Features([None, None], properties=[{}, {'payload': b'not JSON'}])
    chunks = gm.to_geojson([good, bad], stream=True)
    assert next(chunks).endswith(b'[')
    assert next(chunks).count(b'"type":"Feature"') == 2
    with pytest.raises(gm.GeometryError, match=r"feature 3 property 'payload'"):
        next(chunks)
    assert list(chunks) == []

    invalid_pages = gm.to_geojson([good, object()], stream=True)  # type: ignore[list-item]
    next(invalid_pages)
    next(invalid_pages)
    with pytest.raises(TypeError, match='pages must be Features'):
        next(invalid_pages)

    def failing_pages():
        yield good
        raise OSError('page source failed')

    with pytest.raises(OSError, match='page source failed'):
        list(gm.to_geojson(failing_pages(), stream=True))


def test_feature_properties_do_not_alias_input() -> None:
    """Exact-dict properties must be distinct from the caller's mapping.

    Regression: the PyDict fast path in mapping_as_dict returned the same
    object (new reference, not a copy), so mutating feature properties
    mutated the caller's dict.
    """
    props = {'a': 1}
    feature = gm.Feature(gm.Point(0, 0), properties=props).__geo_interface__
    assert feature['properties'] is not props
    assert feature['properties'] == {'a': 1}
    feature['properties']['a'] = 9
    assert props == {'a': 1}

    collection = gm.Features([gm.Point(0, 0)], properties=props).__geo_interface__
    row = collection['features'][0]['properties']
    assert row is not props
    row['a'] = 9
    assert props == {'a': 1}

    features = gm.Features(gm.GeometryArray([gm.Point(0, 0)]), properties=props)
    assert features.properties[0] is not props
    with pytest.raises(TypeError):
        features.properties[0]['a'] = 9
    assert props == {'a': 1}

    # Non-dict mapping still accepted and yields a real independent dict.
    proxy = types.MappingProxyType({'k': 2})
    feature = gm.Feature(gm.Point(0, 0), properties=proxy).__geo_interface__
    assert isinstance(feature['properties'], dict)
    assert feature['properties'] == {'k': 2}
    feature['properties']['k'] = 3
    assert proxy['k'] == 2


def test_features_sizeof_counts_retained_columns_and_len_counts_rows() -> None:
    small = gm.Features(gm.GeometryArray([gm.Point(0, 0)]), properties=[{'a': 1}])
    large = gm.Features(
        gm.GeometryArray([gm.Point(i, i) for i in range(100)]),
        properties=[{f'key_{key}': key for key in range(20)} for _ in range(100)],
    )

    assert sys.getsizeof(small) > 0
    assert sys.getsizeof(large) > sys.getsizeof(small)
    assert len(small) == 1
    assert small[0].geometry == small.geometries[0]
    assert small[0].properties == small.properties[0]
    assert small[0].id == small.ids[0]


def test_feature_helpers_preserve_properties_round_trip() -> None:
    point = gm.Point(1, 2)
    box = gm.box(0, 0, 1, 1)
    feature = gm.Feature(point, properties={'name': 'A'}, id=7).__geo_interface__
    assert feature['type'] == 'Feature'
    assert feature['geometry'] == point.__geo_interface__
    assert feature['properties'] == {'name': 'A'} and feature.get('id') == 7
    fc_obj = gm.Features(
        [point, box], properties=[{'name': 'A'}, {'name': 'B'}], ids=[7, None]
    )
    fc = fc_obj.__geo_interface__
    assert fc['type'] == 'FeatureCollection' and len(fc['features']) == 2
    assert fc['features'][0].get('id') == 7 and 'id' not in fc['features'][1]
    assert json.loads(fc_obj.to_geojson()) == fc
    bare = gm.Features([point, box], properties={}).__geo_interface__
    assert [f['properties'] for f in bare['features']] == [{}, {}]
    assert all('id' not in f for f in bare['features'])
    projected = gm.Point(1_000_000, 1_000_000, space=gm.Space(crs=3857))
    with pytest.raises(gm.GeometryError):
        gm.Feature(projected).to_geojson()
    with pytest.raises(gm.GeometryError):
        gm.Features([projected]).to_geojson()
    measured = gm.Point(1, 2, m=3)
    encoders = (
        lambda: gm.Feature(measured).to_geojson(),
        lambda: gm.Features([measured]).to_geojson(),
        lambda: gm.Features(gm.GeometryArray([measured])).to_geojson(),
    )
    for encode in encoders:
        with pytest.raises(gm.InvalidGeometryError, match='GeoJSON cannot represent M'):
            encode()
    features = gm.from_geojson(fc_obj.to_geojson(), as_features=True)
    assert isinstance(features, gm.Features)
    geometries, properties, ids = features.geometries, features.properties, features.ids
    assert isinstance(geometries, gm.GeometryArray)
    assert geometries.crs == gm.CRS('OGC:CRS84')
    assert [g.to_wkt() for g in geometries] == [point.to_wkt(), box.to_wkt()]
    assert properties == ({'name': 'A'}, {'name': 'B'})
    assert ids == (7, None)
    assert gm.from_geojson(feature, as_features=True).properties == ({'name': 'A'},)
    assert gm.from_geojson([feature, feature], as_features=True).ids == (7, 7)
    assert (
        gm.from_geojson(fc, as_features=True).geometries[0].to_wkt() == point.to_wkt()
    )
    assert gm.from_geojson(fc, crs=None, as_features=True).geometries.crs is None
    with pytest.raises(gm.GeometryError, match='does not match'):
        gm.Features([point], properties=[{}, {}])
    with pytest.raises(TypeError, match='feature id'):
        gm.Feature(point, id=object())
    with pytest.raises(gm.GeometryError, match='feature id'):
        gm.Feature(point, id=math.inf)
    with pytest.raises(ValueError, match='must have a geometry'):
        gm.from_geojson([{'type': 'Feature', 'properties': {}}], as_features=True)
    with pytest.raises(gm.ParseError):
        gm.from_geojson({'type': 'Nonsense'}, as_features=True)
    with pytest.raises(TypeError, match='GeoJSON'):
        gm.from_geojson(123, as_features=True)
    with pytest.raises(TypeError, match='mapping'):
        gm.from_geojson([123], as_features=True)
    with pytest.raises(gm.ParseError, match='features must be iterable'):
        gm.from_geojson(
            {'type': 'FeatureCollection', 'features': 123}, as_features=True
        )
    assert isinstance(
        gm.from_geojson([{'type': 'Point', 'coordinates': [1, 2]}], as_features=True),
        gm.Features,
    )
    with pytest.raises(gm.ParseError, match='properties must be a mapping'):
        gm.from_geojson(
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': 3,
            },
            as_features=True,
        )
    with pytest.raises(gm.ParseError, match='feature id'):
        gm.from_geojson(
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'id': object(),
            },
            as_features=True,
        )


def test_feature_null_geometry_mapping_matches_text_missing_rows() -> None:
    fc = gm.Features(
        gm.GeometryArray([gm.Point(1, 2, space=gm.Space(crs=4326)), None]),
        properties=[{'name': 'point'}, {'name': 'missing'}],
        ids=['a', 'b'],
    ).__geo_interface__
    mapping = gm.from_geojson(fc, as_features=True)
    text = gm.from_geojson(json.dumps(fc), as_features=True)
    geojson = gm.from_geojson(fc)
    assert (
        mapping.properties
        == text.properties
        == ({'name': 'point'}, {'name': 'missing'})
    )
    assert mapping.ids == text.ids == ('a', 'b')
    assert mapping.geometries.is_missing.tolist() == [False, True]
    assert text.geometries.is_missing.tolist() == [False, True]
    assert geojson.geometries.is_missing.tolist() == [False, True]
    null_feature = {'type': 'Feature', 'properties': {}, 'geometry': None}
    assert gm.from_geojson(null_feature).geometry is None
    assert (
        gm.from_geojson('{"type":"Feature","geometry":null,"properties":{}}').geometry
        is None
    )
    assert gm.from_geojson(fc['features'][1]).geometry is None
    collection = {
        'type': 'FeatureCollection',
        'features': [
            null_feature,
            {
                'type': 'Feature',
                'properties': {},
                'geometry': {'type': 'Point', 'coordinates': [1.0, 2.0]},
            },
        ],
    }
    arr = gm.from_geojson(collection)
    assert arr.geometries.is_missing.tolist() == [True, False]
    single = gm.from_geojson(fc['features'][1], as_features=True)
    assert single.geometries.is_missing.tolist() == [True]
    with pytest.raises(ValueError, match='must have a geometry'):
        gm.from_geojson([{'type': 'Feature', 'properties': {}}], as_features=True)


def test_from_geojson_features_requires_explicit_feature_mapping() -> None:
    class FeatureProvider:
        @property
        def __geo_interface__(self) -> dict[str, object]:
            return {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [9, 10]},
                'properties': {'name': 'provider'},
                'id': 'provider-1',
            }

    provider = FeatureProvider()
    for data in (
        provider,
        [provider],
        iter([provider]),
        {'type': 'FeatureCollection', 'features': [provider]},
    ):
        with pytest.raises(TypeError, match='from_geo_interface'):
            gm.from_geojson(data, as_features=True)
    mapping = provider.__geo_interface__
    scalar = gm.from_geojson(mapping, as_features=True)
    batched = (
        gm.from_geojson([mapping], as_features=True),
        gm.from_geojson(iter([mapping]), as_features=True),
    )

    assert scalar.geometries.to_wkt() == ['POINT (9 10)']
    assert scalar.properties == ({'name': 'provider'},)
    assert scalar.ids == ('provider-1',)
    for result in batched:
        assert result.geometries == scalar.geometries
        assert result.properties == scalar.properties
        assert result.ids == scalar.ids


def test_from_geojson_features_requires_explicit_geometry_mappings() -> None:
    class GeometryProvider:
        @property
        def __geo_interface__(self) -> dict[str, object]:
            return {'type': 'Point', 'coordinates': [9, 10]}

    with pytest.raises(TypeError, match='from_geo_interface'):
        gm.from_geojson([GeometryProvider()], as_features=True)
    assert gm.from_geojson(
        [GeometryProvider().__geo_interface__], as_features=True
    ).geometries.to_wkt() == ['POINT (9 10)']


def test_from_geojson_features_accepts_pandas_feature_columns() -> None:
    pd = pytest.importorskip('pandas')
    series = pd.Series(
        [
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {'name': 'A'},
                'id': 7,
            },
            {
                'type': 'Feature',
                'geometry': None,
                'properties': {'name': 'missing'},
            },
        ],
        dtype=object,
    )

    result = gm.from_geojson(series, as_features=True)

    assert result.geometries.to_wkt() == ['POINT (1 2)', None]
    assert result.properties == ({'name': 'A'}, {'name': 'missing'})
    assert result.ids == (7, None)


@pytest.mark.parametrize('provider', ['pandas', 'pyarrow', 'polars'])
def test_from_geojson_features_decodes_serialized_provider_columns(
    provider: str,
) -> None:
    reason = (
        'Polars integration is installed only on standard CPython cells; '
        'polars-runtime-32 has no CPython 3.14t wheel'
        if provider == 'polars'
        else None
    )
    module = pytest.importorskip(provider, reason=reason)
    feature = json.dumps({
        'type': 'Feature',
        'geometry': gm.Point(1, 2).__geo_interface__,
        'properties': {'name': 'A'},
        'id': 7,
    })
    rows = [feature, None]
    if provider == 'pandas':
        column = module.Series(rows, dtype=object)
    elif provider == 'pyarrow':
        column = module.array(rows, type=module.string())
    else:
        column = module.Series('features', rows, dtype=module.String)

    result = gm.from_geojson(column, as_features=True, crs=None)

    assert result.geometries.to_wkt() == ['POINT (1 2)', None]
    assert result.properties == ({'name': 'A'}, None)
    assert result.ids == (7, None)


def test_from_geojson_features_decodes_serialized_rows_and_missing_defaults() -> None:
    rows = [
        json.dumps({
            'type': 'Feature',
            'geometry': gm.Point(1, 2).__geo_interface__,
            'properties': {'name': 'first'},
            'id': 7,
        }),
        None,
        json.dumps({
            'type': 'Feature',
            'geometry': gm.Point(3, 4).__geo_interface__,
        }).encode(),
    ]

    for data in (rows, iter(rows), np.asarray(rows, dtype=object)):
        result = gm.from_geojson(data, as_features=True, crs=None)

        assert result.geometries.to_wkt() == ['POINT (1 2)', None, 'POINT (3 4)']
        assert result.properties == ({'name': 'first'}, None, {})
        assert result.ids == (7, None, None)


def test_from_geojson_native_object_lane_preserves_python_fidelity() -> None:
    assert gm.from_geojson.__module__ == 'gometry._lib'
    huge = 1 << 100
    identifier = _FeatureId(17)
    properties = types.MappingProxyType({
        'huge': huge,
        'tail': 'keeps insertion order',
    })
    feature = types.MappingProxyType({
        'type': 'Feature',
        'geometry': types.MappingProxyType({
            'type': 'Point',
            'coordinates': (1.0, 2.0),
        }),
        'properties': properties,
        'id': identifier,
    })
    collection = types.MappingProxyType({
        'type': 'FeatureCollection',
        'features': (feature,),
    })

    result = gm.from_geojson(collection, epoch=2020.5, as_features=True)
    assert isinstance(result, gm.Features)
    assert result.geometries.epoch == 2020.5
    assert [str(value) for value in result.geometries] == ['POINT (1 2)']
    assert list(result.properties[0]) == ['huge', 'tail']
    assert result.properties[0]['huge'] == huge
    assert result.ids[0] is identifier


def test_from_geojson_rejects_non_json_python_property_values() -> None:
    with pytest.raises(
        gm.ParseError,
        match='unsupported JSON value type object',
    ) as exc_info:
        gm.from_geojson(
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {'marker': object()},
            },
            as_features=True,
        )
    assert exc_info.value.format == 'geojson'


def test_from_geojson_validates_the_copied_properties_snapshot_once() -> None:
    numbers = [17, 23]

    class OneShotProperties:
        def __init__(self) -> None:
            self.keys_calls = 0

        def keys(self) -> tuple[str, str]:
            self.keys_calls += 1
            if self.keys_calls > 1:
                raise RuntimeError('Feature properties were enumerated twice')
            return ('name', 'numbers')

        def __getitem__(self, key: str) -> object:
            return {'name': 'example', 'numbers': numbers}[key]

    properties = OneShotProperties()
    result = gm.from_geojson(
        {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1, 2]},
            'properties': properties,
        },
        as_features=True,
    )

    assert properties.keys_calls == 1
    assert result.properties[0] == {'name': 'example', 'numbers': (17, 23)}
    numbers.append(29)
    assert result.properties[0]['numbers'] == (17, 23)


def test_from_geojson_rejects_invalid_values_from_the_copied_snapshot() -> None:
    invalid_value = object()

    class ChangingProperties:
        def __init__(self) -> None:
            self.keys_calls = 0

        def keys(self) -> tuple[str]:
            self.keys_calls += 1
            return ('value',)

        def __getitem__(self, key: str) -> object:
            assert key == 'value'
            return invalid_value if self.keys_calls == 1 else 17

    properties = ChangingProperties()
    feature = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': properties,
    }

    with pytest.raises(
        gm.ParseError,
        match='unsupported JSON value type object',
    ) as exc_info:
        gm.from_geojson(feature, as_features=True)

    assert exc_info.value.format == 'geojson'
    assert properties.keys_calls == 1


def test_from_geojson_mapping_side_data_is_snapshotted() -> None:
    nested: list[str] = []
    properties = {'nested': nested}
    feature = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': properties,
    }

    result = gm.from_geojson(feature, as_features=True)
    properties['after'] = 'not captured'

    assert result.properties[0] is not properties
    nested.append('changed')
    assert result.properties[0] == {'nested': ()}


def test_from_geojson_text_and_mapping_keep_distinct_side_data_order() -> None:
    large_id = 2**100 + 1
    text = (
        '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
        '"properties":{"z":1,"a":2,"z":3,"nested":{"b":1,"a":2,"b":4}},'
        f'"id":{large_id}'
        '}'
    )
    text_result = gm.from_geojson(text, as_features=True)
    assert list(text_result.properties[0]) == ['a', 'nested', 'z']
    assert text_result.properties[0]['z'] == 3
    assert list(text_result.properties[0]['nested']) == ['a', 'b']
    assert text_result.properties[0]['nested']['b'] == 4
    assert text_result.ids == (large_id,)

    mapping_result = gm.from_geojson(
        {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1, 2]},
            'properties': {'z': 3, 'a': 2, 'nested': {'b': 4, 'a': 2}},
            'id': large_id,
        },
        as_features=True,
    )
    assert list(mapping_result.properties[0]) == ['z', 'a', 'nested']
    assert list(mapping_result.properties[0]['nested']) == ['b', 'a']
    assert mapping_result.ids[0] == large_id


def test_from_geojson_text_wide_properties_keep_sorted_keys() -> None:
    properties = ','.join(f'"key_{index:04d}":{index}' for index in range(255, -1, -1))
    text = (
        '{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
        '"properties":{' + properties + '}}'
    )
    result = gm.from_geojson(text, as_features=True)
    assert list(result.properties[0]) == [f'key_{index:04d}' for index in range(256)]
    assert result.properties[0]['key_0255'] == 255


def test_from_geojson_native_generator_and_json_sequence_match() -> None:
    rows = [
        {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1, 2]},
            'properties': {'row': 0},
            'id': 'a',
        },
        {
            'type': 'Feature',
            'geometry': None,
            'properties': None,
        },
    ]
    generated = gm.from_geojson((row for row in rows), as_features=True)
    text = gm.from_geojson(json.dumps(rows), as_features=True)
    assert generated.geometries.to_wkt() == text.geometries.to_wkt()
    assert generated.geometries.is_missing.tolist() == [False, True]
    assert generated.properties == text.properties == ({'row': 0}, None)
    assert generated.ids == text.ids == ('a', None)


def test_from_geojson_stops_generator_at_first_malformed_row() -> None:
    consumed_after_failure = False

    def rows():
        nonlocal consumed_after_failure
        yield {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1, 2]},
            'properties': {},
        }
        yield {
            'type': 'Feature',
            'geometry': {'type': 'Point', 'coordinates': [1]},
            'properties': {},
        }
        consumed_after_failure = True
        raise AssertionError('from_geojson consumed a row after malformed geometry')

    with pytest.raises(gm.ParseError):
        gm.from_geojson(rows(), as_features=True)
    assert not consumed_after_failure


@pytest.mark.skipif(not hasattr(copy, 'replace'), reason='requires Python 3.13+')
def test_features_copy_replace_and_identity_eq() -> None:
    """``copy.replace`` restores the frozen-dataclass contract; ``__eq__``
    short-circuits on identity.
    """
    geometries = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])
    features = gm.Features(geometries, [{'a': 1}, {'a': 2}], [1, 2])

    replaced = copy.replace(features, ids=[8, 9])
    assert isinstance(replaced, gm.Features)
    assert replaced is not features
    assert replaced.ids == (8, 9)
    assert replaced.geometries == features.geometries
    assert replaced.properties == features.properties
    assert features.ids == (1, 2)

    props_replaced = copy.replace(features, properties=[{'b': 0}, None])
    assert props_replaced.properties == ({'b': 0}, None)
    assert props_replaced.ids == (1, 2)

    with pytest.raises(
        TypeError, match=r'Features\.__replace__\(\) got an unexpected keyword'
    ):
        copy.replace(features, banana=1)  # type: ignore[call-arg]

    # Identity short-circuit: equal to self without walking columns.
    assert features == features  # ruff: ignore[comparison-with-itself] — deliberate self-equality check
    assert features != replaced


def test_features_copy_shares_existing_columns() -> None:
    geometries = gm.GeometryArray([gm.Point(0, 0)])
    features = gm.Features(geometries, [{'score': 7}], ['alpha'])

    shallow = copy.copy(features)
    assert shallow is not features
    assert shallow.geometries is features.geometries
    assert shallow.properties is features.properties
    assert shallow.ids is features.ids


def test_features_deepcopy_shares_immutable_property_values() -> None:
    nested = ['source']
    features = gm.Features(
        gm.GeometryArray([gm.Point(0, 0)]), [{'nested': nested}], ['alpha']
    )
    deep = copy.deepcopy(features)
    assert deep is not features
    assert deep.properties is features.properties
    assert deep.geometries is features.geometries
    assert deep.ids is features.ids
    assert deep.properties[0]['nested'] is not nested
    with pytest.raises(AttributeError):
        deep.properties[0]['nested'].append('copy')
    assert nested == ['source']


@pytest.mark.skipif(not hasattr(copy, 'replace'), reason='requires Python 3.13+')
def test_features_replace_shares_omitted_fields_and_copies_changed_properties() -> None:
    geometries = gm.GeometryArray([gm.Point(0, 0)])
    features = gm.Features(geometries, [{'score': 7}], ['alpha'])

    unchanged = copy.replace(features)
    assert unchanged is not features
    assert unchanged.geometries is features.geometries
    assert unchanged.properties is features.properties
    assert unchanged.ids is features.ids

    replaced_ids = copy.replace(features, ids=[9])
    assert replaced_ids.geometries is features.geometries
    assert replaced_ids.properties is features.properties
    assert replaced_ids.ids == (9,)
    assert replaced_ids.ids is not features.ids

    cleared_properties = copy.replace(features, properties=None)
    assert cleared_properties.properties == (None,)
    assert cleared_properties.properties is not features.properties
    assert cleared_properties.geometries is features.geometries
    assert cleared_properties.ids is features.ids

    changed_properties = [{'score': 11}]
    replaced_properties = copy.replace(features, properties=changed_properties)
    assert replaced_properties.geometries is features.geometries
    assert replaced_properties.ids is features.ids
    assert replaced_properties.properties == ({'score': 11},)
    assert replaced_properties.properties[0] is not changed_properties[0]
    changed_properties[0]['score'] = 13
    assert replaced_properties.properties[0] == {'score': 11}

    with pytest.raises(gm.GeometryError, match='properties length'):
        copy.replace(
            features,
            geometries=gm.GeometryArray([gm.Point(1, 1), gm.Point(2, 2)]),
        )


def test_features_geo_interface_preserves_rows_and_round_trips_metadata() -> None:
    geometries = gm.GeometryArray([
        gm.Point(1, 2, space=gm.Space(crs=4326)),
        None,
        gm.Point(3, 4, space=gm.Space(crs=4326)),
    ])
    source_properties = [{'score': 7}, None, {'name': 'last'}]
    features = gm.Features(geometries, source_properties, ['alpha', None, 23])

    expected = {
        'type': 'FeatureCollection',
        'features': [
            {
                'type': 'Feature',
                'id': 'alpha',
                'properties': {'score': 7},
                'geometry': {'type': 'Point', 'coordinates': [1.0, 2.0]},
            },
            {'type': 'Feature', 'properties': None, 'geometry': None},
            {
                'type': 'Feature',
                'id': 23,
                'properties': {'name': 'last'},
                'geometry': {'type': 'Point', 'coordinates': [3.0, 4.0]},
            },
        ],
    }
    collection = features.__geo_interface__
    assert collection == expected
    assert collection is not features.__geo_interface__
    assert collection['features'] is not features.__geo_interface__['features']
    assert collection['features'][0]['properties'] is not features.properties[0]
    collection['features'][0]['properties']['score'] = 99
    assert features.properties[0] == {'score': 7}

    json_collection = json.loads(
        json.dumps(features, default=lambda value: value.__geo_interface__)
    )
    assert json_collection == expected

    with pytest.raises(TypeError, match='already decoded'):
        gm.from_geojson(features, as_features=True)
    restored = gm.from_geojson(features.__geo_interface__, as_features=True)
    assert restored.properties == tuple(source_properties)
    assert restored.ids == ('alpha', None, 23)
    assert restored.geometries.is_missing.tolist() == [False, True, False]


def test_features_record_validates_alignment_and_has_bounded_repr() -> None:
    geometries = gm.GeometryArray([gm.Point(i, i) for i in range(10)])
    features = gm.Features(geometries, [{'row': 0}] * 10, [None] * 10)
    assert features.properties == ({'row': 0},) * 10
    assert isinstance(features.ids, tuple)
    assert len(features) == 10
    assert 'rows=10' in repr(features)
    assert len(repr(features)) < 200
    huge = gm.Features(
        gm.GeometryArray([gm.Point(0, 0)]),
        ({'payload': 'x' * 10_000},),
        (None,),
    )
    assert len(repr(huge)) < 300
    assert len(gm.Features([gm.Point(0, 0)], {}, [None])) == 1
    with pytest.raises(gm.GeometryError, match='properties length'):
        gm.Features(geometries, iter([{}]), (None,) * 10)
    with pytest.raises(gm.GeometryError, match='ids length'):
        gm.Features(geometries, ({},) * 10, ())
    mapped = gm.Features(
        geometries,
        (types.MappingProxyType({'row': row}) for row in range(10)),
        (None for _ in range(10)),
    )
    assert mapped.properties[3] == {'row': 3}
    with pytest.raises(TypeError):
        mapped.properties[3]['row'] = 0
    with pytest.raises(TypeError, match='ids'):
        gm.Features(geometries, ({},) * 10, (True,) + (None,) * 9)


def test_features_defaults_and_mapping_broadcast_are_independent() -> None:
    geometries = gm.points([0, 1], [2, 3])
    empty = gm.Features(geometries)
    assert empty.properties == (None, None)
    assert empty.ids == (None, None)
    explicit_none = gm.Features(geometries, properties=None)
    assert explicit_none.properties == (None, None)
    exported = empty.__geo_interface__
    assert [feature['properties'] for feature in exported['features']] == [None, None]
    restored = gm.from_geojson(exported, as_features=True)
    assert restored.properties == (None, None)

    explicit = gm.Features(geometries, {})
    assert explicit.properties == ({}, {})
    assert explicit.properties[0] is not explicit.properties[1]
    with pytest.raises(TypeError):
        explicit.properties[0]['x'] = 1
    assert explicit.properties[1] == {}

    nested: list[int] = []
    broadcast = gm.Features(geometries, {'nested': nested})
    assert broadcast.properties == ({'nested': ()}, {'nested': ()})
    assert broadcast.properties[0] is not broadcast.properties[1]
    nested.append(1)
    assert broadcast.properties[0]['nested'] == ()
    assert broadcast.properties[1]['nested'] == ()
    with pytest.raises(TypeError):
        broadcast.properties[0]['row'] = 0
    assert 'row' not in broadcast.properties[1]

    with pytest.raises(TypeError, match='ids must be an iterable'):
        gm.Features(geometries, ids='ab')  # type: ignore[arg-type]


def test_features_pickle_revalidates_parallel_columns() -> None:
    geometries = gm.GeometryArray([gm.Point(0, 0)])

    class InvalidFeatures:
        def __reduce__(self):
            return (gm.Features, (geometries, (), ()))

    with pytest.raises(gm.GeometryError, match='properties length'):
        pickle.loads(pickle.dumps(InvalidFeatures()))


def test_features_pickle_rebuilds_metadata_independently() -> None:
    nested = ['source']
    features = gm.Features(
        gm.GeometryArray([gm.Point(0, 0)]), [{'nested': nested}], ['alpha']
    )

    restored = pickle.loads(pickle.dumps(features))
    assert restored == features
    assert restored.properties is not features.properties
    assert restored.properties[0] is not features.properties[0]
    assert restored.properties[0]['nested'] is not nested
    with pytest.raises(AttributeError):
        restored.properties[0]['nested'].append('restored')
    assert nested == ['source']


def test_feature_collection_broadcasts_mapping_and_bounds_alignment() -> None:
    points = [gm.Point(0, 0), gm.Point(1, 1)]
    nested: list[int] = []
    collection = gm.Features(
        points, properties=types.MappingProxyType({'nested': nested})
    ).__geo_interface__
    first, second = collection['features']
    assert first['properties'] == second['properties'] == {'nested': []}
    assert first['properties'] is not second['properties']
    assert first['properties']['nested'] is not nested

    consumed = 0

    def too_many() -> object:
        nonlocal consumed
        while True:
            consumed += 1
            yield {}

    with pytest.raises(gm.GeometryError, match='does not match'):
        gm.Features(points, properties=too_many())
    assert consumed == len(points) + 1

    for scalar in ('abc', b'abc', bytearray(b'abc'), 3):
        with pytest.raises((TypeError, gm.GeometryError), match=r'ids|iterable'):
            gm.Features(points, ids=scalar)  # type: ignore[arg-type]


def test_feature_collection_broadcasts_keys_only_mapping_once() -> None:
    nested: list[int] = []

    class OneShotProperties:
        def __init__(self) -> None:
            self.keys_calls = 0

        def keys(self):
            self.keys_calls += 1
            if self.keys_calls > 1:
                raise RuntimeError('keys stream was consumed twice')
            return iter(('nested',))

        def __getitem__(self, key: str) -> list[int]:
            assert key == 'nested'
            return nested

    properties = OneShotProperties()
    features = gm.Features(
        [gm.Point(0, 0), gm.Point(1, 1)], properties=properties
    ).__geo_interface__['features']

    assert properties.keys_calls == 1
    first, second = features
    assert first['properties'] is not second['properties']
    assert first['properties'] == second['properties'] == {'nested': []}


def test_feature_collection_accepts_exact_4097_row_iterables() -> None:
    row_count = 4097
    points = [gm.Point(index % 170 - 85, index % 80) for index in range(row_count)]

    class GeometryRows:
        def __len__(self) -> int:
            return row_count

        def __iter__(self):
            return iter(points)

    class PropertyRows:
        def __len__(self) -> int:
            return row_count

        def __iter__(self):
            return ({'row': index} for index in range(row_count))

    class IdRows:
        def __len__(self) -> int:
            return row_count

        def __iter__(self):
            return iter(range(row_count))

    features = gm.Features(
        GeometryRows(), properties=PropertyRows(), ids=IdRows()
    ).__geo_interface__['features']

    assert len(features) == row_count
    assert features[0]['properties'] == {'row': 0}
    assert features[-1]['properties'] == {'row': row_count - 1}
    assert features[-1]['id'] == row_count - 1


def test_feature_collection_accepts_lengthless_advisory_iterators() -> None:
    point = gm.Point(2, 3)

    class GeometryRows:
        def __iter__(self):
            return iter([point, point])

        def __length_hint__(self) -> int:
            return 1 << 40

    class PropertyRows:
        def __iter__(self):
            return iter([{'row': 0}, {'row': 1}])

        def __length_hint__(self) -> int:
            return 1 << 40

    features = gm.Features(GeometryRows(), properties=PropertyRows()).__geo_interface__[
        'features'
    ]

    assert len(features) == 2
    assert features[1]['properties'] == {'row': 1}


def test_feature_collection_accepts_one_geometry_or_null_geometry() -> None:
    point = gm.Point(1, 2)
    feature = gm.Features([point], properties={'name': 'one'}).__geo_interface__[
        'features'
    ][0]
    assert feature['geometry'] == point.__geo_interface__
    assert feature['properties'] == {'name': 'one'}
    null_feature = gm.Features([None]).__geo_interface__['features'][0]
    assert null_feature['geometry'] is None


def test_feature_properties_missing_and_explicit_null_are_distinct() -> None:
    base = {'type': 'Feature', 'geometry': {'type': 'Point', 'coordinates': [1, 2]}}
    parsed = gm.from_geojson([base, {**base, 'properties': None}], as_features=True)
    assert parsed.properties == ({}, None)
    encoded = gm.Features(
        parsed.geometries, properties=parsed.properties
    ).__geo_interface__
    assert encoded['features'][0]['properties'] == {}
    assert encoded['features'][1]['properties'] is None


def test_from_geojson_noncontiguous_utf8_memoryview() -> None:
    encoded = (
        b'{"type":"Feature","geometry":{"type":"Point",'
        b'"coordinates":[3,4]},"properties":{"name":"p"},"id":9}'
    )
    storage = bytearray(len(encoded) * 2)
    storage[::2] = encoded
    view = memoryview(storage)[::2]
    result = gm.from_geojson(view, as_features=True)
    assert result.geometries.to_wkt() == ['POINT (3 4)']
    assert result.properties == ({'name': 'p'},)
    assert result.ids == (9,)


def test_from_geojson_accepts_signed_one_byte_buffers() -> None:
    """D16: signed itemsize-1 buffers parse like from_geojson (not BufferError)."""
    import array

    payload = (
        b'{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]},'
        b'"properties":{"k":1},"id":7}'
    )
    signed = array.array('b', payload)
    assert gm.from_geojson(signed).geometry.to_wkt() == 'POINT (1 2)'
    feats = gm.from_geojson(signed, as_features=True)
    assert feats.geometries.to_wkt() == ['POINT (1 2)']
    assert feats.properties == ({'k': 1},)
    assert feats.ids == (7,)

    # Unsigned / bytes / bytearray / memoryview stay accepted (no over-rejection).
    for data in (
        array.array('B', payload),
        payload,
        bytearray(payload),
        memoryview(payload),
    ):
        other = gm.from_geojson(data, as_features=True)
        assert other.geometries.to_wkt() == ['POINT (1 2)']
        assert other.properties == feats.properties
        assert other.ids == feats.ids


def test_from_geojson_text_and_object_reconcile_embedded_geometry_crs() -> None:
    feature = {
        'type': 'Feature',
        'geometry': {
            'type': 'Point',
            'coordinates': [1, 2],
            'crs': {'type': 'name', 'properties': {'name': 'EPSG:3857'}},
        },
        'properties': {},
    }
    encoded = json.dumps(feature)
    escaped_key = encoded.replace('"crs"', '"c\\u0072s"')
    for value in (feature, encoded, encoded.encode(), escaped_key):
        with pytest.raises(gm.ParseError, match='conflicts with crs=EPSG:4326'):
            gm.from_geojson(value, crs=4326, as_features=True)


@pytest.mark.parametrize('container_kind', ['Feature', 'FeatureCollection'])
def test_from_geojson_reconciles_feature_envelope_legacy_crs(
    container_kind: str,
) -> None:
    feature = {
        'type': 'Feature',
        'geometry': {'type': 'Point', 'coordinates': [1, 2]},
        'properties': {},
    }
    value = (
        {**feature, 'crs': {'type': 'name', 'properties': {'name': 'EPSG:3857'}}}
        if container_kind == 'Feature'
        else {
            'type': 'FeatureCollection',
            'features': [feature],
            'crs': {'type': 'name', 'properties': {'name': 'EPSG:3857'}},
        }
    )
    encoded = json.dumps(value)
    escaped_key = encoded.replace('"crs"', '"c\\u0072s"')
    for input_value in (value, encoded, encoded.encode(), escaped_key):
        with pytest.raises(gm.ParseError, match='conflicts with crs=EPSG:4326'):
            gm.from_geojson(input_value, crs=4326, as_features=True)

    agreeing = dict(value)
    agreeing['crs'] = {'type': 'name', 'properties': {'name': 'EPSG:4326'}}
    assert gm.from_geojson(
        agreeing, crs=4326, as_features=True
    ).geometries.to_wkt() == ['POINT (1 2)']


@pytest.mark.parametrize(
    'geometry',
    [
        gm.Point(1, 2),
        gm.MultiPoint([(1, 2), (3, 4)]),
        gm.LineString([(0, 0), (1, 1)]),
        gm.MultiLineString([[(0, 0), (1, 1)], [(2, 2), (3, 3)]]),
        gm.Polygon([(0, 0), (2, 0), (2, 2), (0, 0)]),
        gm.MultiPolygon([gm.box(0, 0, 1, 1), gm.box(2, 2, 3, 3)]),
        gm.GeometryCollection([gm.Point(1, 2), gm.LineString([(0, 0), (1, 1)])]),
    ],
)
@pytest.mark.parametrize('as_text', [False, True], ids=['object', 'text'])
def test_from_geojson_native_lanes_cover_every_geometry_kind(
    geometry: gm.Geometry,
    as_text: bool,
) -> None:
    feature = {
        'type': 'Feature',
        'geometry': geometry.__geo_interface__,
        'properties': {},
    }
    result = gm.from_geojson(
        json.dumps(feature) if as_text else feature, as_features=True
    )
    assert result.geometries[0].to_wkt() == geometry.to_wkt()


def test_to_feature_collection_accepts_features_without_restatement() -> None:
    source = {
        'type': 'FeatureCollection',
        'features': [
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {'name': 'A'},
                'id': 'a',
            },
            {
                'type': 'Feature',
                'geometry': None,
                'properties': None,
                'id': 2,
            },
        ],
    }
    features = gm.from_geojson(source, as_features=True)

    assert features.__geo_interface__ == source
    assert json.loads(features.to_geojson()) == source


@pytest.mark.parametrize('depth', [65, 128])
def test_nested_mapping_all_surfaces(depth: int) -> None:
    geometry = gm.Point(-0.0, 1.0)
    for _ in range(depth):
        geometry = gm.GeometryCollection([geometry])
    array = gm.GeometryArray([None, geometry])
    feature = gm.Feature(geometry)
    features = gm.Features(array)
    for collection in (array, features):
        assert collection.__geo_interface__['features'][0]['geometry'] is None
    for mapping in (
        geometry.__geo_interface__,
        feature.__geo_interface__['geometry'],
        array.__geo_interface__['features'][1]['geometry'],
        features.__geo_interface__['features'][1]['geometry'],
    ):
        for _ in range(depth):
            assert mapping['type'] == 'GeometryCollection'
            (mapping,) = mapping['geometries']
        assert mapping == {'type': 'Point', 'coordinates': [-0.0, 1.0]}
        x, y = mapping['coordinates']
        assert math.copysign(1, x) == -1
        assert isinstance(y, float)


def test_large_feature_views_preview_only_the_first_rows() -> None:
    rows = gm.Features([None] * 1000, properties=[{'i': i} for i in range(1000)])
    for view in (rows.properties, rows.ids):
        assert 'rows=1000' in repr(view)
        assert len(repr(view)) < 200
        assert len(tuple(view)) == 1000
    assert '999' not in repr(rows.properties)
    assert rows.properties[-1] == {'i': 999}
