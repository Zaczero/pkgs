"""GeoJSON content errors are independent of the Python carrier."""

from __future__ import annotations

import json
from typing import Any

import gometry as gm
import pytest


class _Unsupported:
    pass


def _feature(geometry: dict[str, Any], **members: Any) -> dict[str, Any]:
    return {
        'type': 'Feature',
        'geometry': geometry,
        'properties': {},
        **members,
    }


def _deep_coordinates(depth: int) -> tuple[list[Any], str]:
    coordinates: list[Any] | int = 0
    for _ in range(depth):
        coordinates = [coordinates]
    return coordinates, '[' * depth + '0' + ']' * depth


def _malformed_documents(*, projection: bool = False) -> list[Any]:
    cases: list[Any] = []

    def add(
        name: str,
        mapping: dict[Any, Any],
        *,
        text: str | None = None,
        same_details: bool = True,
        valid_geometry: bool = False,
    ) -> None:
        if projection:
            cases.append(pytest.param(mapping, valid_geometry, id=name))
        else:
            document = text if text is not None else json.dumps(mapping, allow_nan=True)
            cases.append(pytest.param(mapping, document, same_details, id=name))

    add(
        'non-finite coordinate',
        _feature({'type': 'Point', 'coordinates': [float('nan'), 0]}),
        same_details=True,
    )
    add(
        'integer outside JSON number range',
        _feature({'type': 'Point', 'coordinates': [10**1000, 0]}),
        same_details=True,
    )
    add(
        'wrong Feature type value',
        {'type': 7, 'geometry': {'type': 'Point', 'coordinates': [0, 0]}},
    )
    add(
        'wrong geometry type value',
        _feature({'type': 7, 'coordinates': [0, 0]}),
    )
    add(
        'missing Feature geometry',
        {'type': 'Feature', 'properties': {}},
    )
    add(
        'unsupported geometry type',
        _feature({'type': 'CircularString', 'coordinates': [0, 0]}),
    )
    add(
        'missing coordinates',
        _feature({'type': 'Point'}),
    )
    add(
        'wrong coordinate member type',
        _feature({'type': 'Point', 'coordinates': 'not coordinates'}),
    )
    add(
        'wrong coordinate nesting',
        _feature({'type': 'LineString', 'coordinates': [0, 0]}),
    )
    add(
        'empty polygon ring',
        _feature({'type': 'Polygon', 'coordinates': [[]]}),
    )
    add(
        'short polygon ring',
        _feature({
            'type': 'Polygon',
            'coordinates': [[[0, 0], [1, 0], [0, 0]]],
        }),
    )
    add(
        'non-finite bbox',
        _feature(
            {'type': 'Point', 'coordinates': [0, 0]},
            bbox=[float('nan'), 0, 1, 1],
        ),
        same_details=True,
        valid_geometry=True,
    )
    add(
        'wrong bbox type',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, bbox='bad'),
        valid_geometry=True,
    )
    add(
        'wrong bbox length',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, bbox=[0, 0, 1]),
        valid_geometry=True,
    )
    add(
        'wrong FeatureCollection bbox type',
        {
            'type': 'FeatureCollection',
            'bbox': 'bad',
            'features': [_feature({'type': 'Point', 'coordinates': [0, 0]})],
        },
    )
    add(
        'unsupported legacy CRS',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, crs={}),
    )
    add(
        'wrong properties type',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, properties=[]),
        valid_geometry=True,
    )
    add(
        'unsupported nested property value',
        _feature(
            {'type': 'Point', 'coordinates': [0, 0]},
            properties={'value': _Unsupported()},
        ),
        text='{"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]},'
        '"properties":{"value":undefined}}',
        same_details=False,
        valid_geometry=True,
    )
    add(
        'wrong feature id type',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, id=[]),
        valid_geometry=True,
    )
    add(
        'non-finite feature id',
        _feature({'type': 'Point', 'coordinates': [0, 0]}, id=float('nan')),
        same_details=True,
        valid_geometry=True,
    )
    add(
        'non-string object key',
        {**_feature({'type': 'Point', 'coordinates': [0, 0]}), 7: 'bad'},
        text='{"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]},'
        '"properties":{},7:"bad"}',
        same_details=False,
    )
    add(
        'unsupported coordinate value',
        _feature({
            'type': 'Point',
            'coordinates': [_Unsupported(), 0],
        }),
        text='{"type":"Feature","geometry":{"type":"Point","coordinates":'
        '["not a number",0]},"properties":{}}',
        same_details=False,
    )

    coordinates, coordinates_text = _deep_coordinates(280)
    add(
        'JSON nesting limit',
        _feature({'type': 'Point', 'coordinates': coordinates}),
        text='{"type":"Feature","geometry":{"type":"Point","coordinates":'
        + coordinates_text
        + '},"properties":{}}',
        same_details=True,
    )
    return cases


def _read(reader: str, value: object) -> object:
    if reader == 'from_geojson':
        return gm.from_geojson(value, crs=None)
    if reader == 'from_geojson_features':
        return gm.from_geojson(value, crs=None, as_features=True)
    if reader == 'require':
        return gm.require(value, crs=None)
    raise AssertionError(f'unexpected reader: {reader}')


@pytest.mark.parametrize(
    'reader',
    [
        pytest.param('from_geojson', id='geometry-only'),
        pytest.param('from_geojson_features', id='features'),
        pytest.param('require', id='require'),
    ],
)
@pytest.mark.parametrize(
    ('mapping', 'text', 'same_details'),
    _malformed_documents(),
)
def test_geojson_mapping_errors_match_text(
    reader: str,
    mapping: dict[Any, Any],
    text: str,
    same_details: bool,
) -> None:
    errors = []
    for value in (text, text.encode() if reader == 'require' else mapping):
        with pytest.raises(gm.ParseError) as exc_info:
            _read(reader, value)
        assert exc_info.value.format == 'geojson'
        errors.append(exc_info.value)

    assert type(errors[0]) is type(errors[1])
    if same_details:
        assert str(errors[0]) == str(errors[1])
        assert errors[0].path == errors[1].path
        assert errors[0].position == errors[1].position


@pytest.mark.parametrize(
    ('mapping', 'valid_geometry'), _malformed_documents(projection=True)
)
def test_geometry_projection_uses_only_geometry_and_crs(
    mapping: dict[Any, Any], valid_geometry: bool
) -> None:
    for reader in (
        gm.from_geo_interface,
        gm.require,
        lambda row: gm.GeometryArray([row])[0],
    ):
        if valid_geometry:
            assert reader(mapping) == gm.Point(0, 0)
        else:
            with pytest.raises(gm.ParseError) as caught:
                reader(mapping)
            assert caught.value.format == 'geo_interface'


def test_require_keeps_geometric_validity_error_for_both_carriers() -> None:
    polygon = {
        'type': 'Polygon',
        'coordinates': [[[0, 0], [2, 2], [0, 2], [2, 0], [0, 0]]],
    }
    text = json.dumps(polygon)

    for value in (text, polygon):
        with pytest.raises(gm.InvalidGeometryError) as exc_info:
            gm.require(value)
        assert getattr(exc_info.value, 'format', None) is None


def test_from_geojson_property_depth_matches_text_and_mapping() -> None:
    nested: Any = 1
    for _ in range(130):
        nested = [nested]
    feature = _feature(
        {'type': 'Point', 'coordinates': [0, 0]},
        properties={'nested': nested},
    )
    text = json.dumps(feature)
    errors = []

    for value in (text, feature):
        with pytest.raises(gm.ParseError) as exc_info:
            gm.from_geojson(value, crs=None, as_features=True)
        assert exc_info.value.format == 'geojson'
        errors.append(exc_info.value)

    assert str(errors[0]) == str(errors[1])


def test_python_mapping_protocol_type_errors_remain_python_errors() -> None:
    class BrokenMapping:
        def keys(self) -> list[str]:
            raise TypeError('broken keys')

    with pytest.raises(TypeError, match='broken keys'):
        gm.from_geojson(BrokenMapping())
    with pytest.raises(TypeError):
        gm.from_geojson(object())
