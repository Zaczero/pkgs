"""GeoJSON property and binary payload admission at interchange boundaries."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import gometry as gm
import numpy as np
import pytest


@pytest.mark.parametrize(
    'value',
    [
        float('nan'),
        float('inf'),
        float('-inf'),
        Decimal('1.01'),
        b'\x00',
        datetime(2026, 12, 6, tzinfo=UTC),
        gm.Point(1, 2),
        '\ud800',
    ],
    ids=['nan', 'inf', '-inf', 'decimal', 'bytes', 'datetime', 'geometry', 'surrogate'],
)
def test_geojson_property_rejection_is_located(value) -> None:
    rows = gm.Features(
        gm.points([0, 1], [0, 2]), properties=[{}, {'metadata': [value]}]
    )
    mapping = {
        'type': 'FeatureCollection',
        'features': [
            rows[0].__geo_interface__,
            {'type': 'Feature', 'geometry': None, 'properties': {'metadata': [value]}},
        ],
    }
    match = r"feature 1 property 'metadata': .*; .*"
    with pytest.raises(gm.GeometryError, match=match):
        _ = rows.__geo_interface__
    with pytest.raises(gm.GeometryError, match=match):
        rows.to_geojson()
    with pytest.raises(gm.ParseError, match=match):
        gm.from_geojson(mapping)
    with pytest.raises(gm.GeometryError, match=r"feature 0 property 'metadata'"):
        rows[1].to_geojson()


def test_geojson_property_text_range_is_located() -> None:
    document = (
        '{"type":"FeatureCollection","features":['
        '{"type":"Feature","geometry":null,"properties":null},'
        '{"type":"Feature","geometry":null,"properties":{"metadata":[1e400]}}]}'
    )
    with pytest.raises(
        gm.ParseError, match=r"feature 1 property 'metadata': .*finite.*; .*"
    ):
        gm.from_geojson(document)


def test_geojson_properties_round_trip_as_plain_json() -> None:
    properties = {'meta': {'exact': 2**80 + 1, 'data': [None, False, 'á', 1.25]}}
    rows = gm.Features(gm.points([0, 1], [0, 2]), properties=[None, properties])
    mapping = rows.__geo_interface__
    assert mapping == json.loads(rows.to_geojson())
    assert mapping['features'][0]['properties'] is None
    assert mapping['features'][1]['properties'] == properties
    assert gm.from_geojson(mapping) == gm.from_geojson(rows.to_geojson())


@pytest.mark.parametrize('dtype', [np.bytes_, np.void], ids=['S', 'V'])
@pytest.mark.parametrize('srid', [None, 4326], ids=['WKB', 'EWKB'])
def test_wkb_fixed_width_arrays_explain_how_to_preserve_original_bytes(
    dtype, srid
) -> None:
    point = gm.Point(1, 0, space=gm.Space(crs=srid))
    payload = point.to_wkb(srid=srid)
    fixed = np.asarray([payload], dtype=dtype)
    with pytest.raises(
        TypeError, match=r'fixed.width.*trailing NUL.*dtype=object.*list'
    ):
        gm.from_wkb(fixed)
    for batch in ([payload], np.asarray([payload], dtype=object)):
        assert gm.from_wkb(batch)[0] == point


def test_wkb_arrow_fixed_size_binary_preserves_trailing_bytes() -> None:
    pa = pytest.importorskip('pyarrow')
    point = gm.Point(1, 0)
    payload = point.to_wkb()
    binary = pa.array([payload, None], type=pa.binary(len(payload)))
    assert gm.from_wkb(binary).to_wkb() == [payload, None]


def test_mvt_fixed_width_array_is_not_a_byte_buffer() -> None:
    with pytest.raises(TypeError, match=r'fixed.width.*trailing NUL.*original.*bytes'):
        gm.from_mvt(np.asarray([b'\x00']))
