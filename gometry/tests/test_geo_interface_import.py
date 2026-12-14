"""Import foreign planar coordinates without relaxing the GeoJSON wire contract."""

from collections.abc import Mapping
from types import MappingProxyType

import gometry as gm
import pytest


class _Provider:
    def __init__(self, value: Mapping[str, object]) -> None:
        self.value = value
        self.reads = 0

    @property
    def __geo_interface__(self) -> Mapping[str, object]:
        self.reads += 1
        return self.value


def test_provider_preserves_projected_coordinates_and_explicit_space() -> None:
    """The provider is read once and metadata does not override the supplied space."""
    value = MappingProxyType({
        'type': 'pOiNt',
        'coordinates': (500_000, 5_800_000, 3),
        'bbox': object(),
    })
    provider = _Provider(value)
    space = gm.Space(crs=32632, epoch=2025.0)
    point = gm.from_geo_interface(provider, space=space)
    assert provider.reads == 1
    assert isinstance(point, gm.Point)
    assert (point.x, point.y, point.z) == (500_000.0, 5_800_000.0, 3.0)
    assert point.space == space
    assert value['type'] == 'pOiNt'
    with pytest.raises(gm.CRSError, match='WGS84'):
        point.to_geojson()
    with pytest.raises(gm.CRSError, match='WGS84'):
        _ = point.__geo_interface__


@pytest.mark.parametrize('xy', [(181, 2), (1, 91)])
def test_literal_coordinate_admission_does_not_change_other_readers_or_writers(
    xy: tuple[int, int],
) -> None:
    """Legacy readers and output still enforce the wire coordinate domain."""
    mapping = {'type': 'Point', 'coordinates': xy}
    point = gm.from_geo_interface(mapping)
    assert point.space == gm.Space()
    assert isinstance(point, gm.Point)
    assert (point.x, point.y) == xy
    for read in (gm.from_geojson, gm.require, lambda item: gm.GeometryArray([item])):
        with pytest.raises(gm.ParseError, match='outside the WGS84 domain'):
            read(mapping)
    with pytest.raises(gm.InvalidGeometryError, match='outside the WGS84 domain'):
        point.to_geojson()
    with pytest.raises(gm.InvalidGeometryError, match='outside the WGS84 domain'):
        _ = point.__geo_interface__


def test_nested_collection_and_case_insensitive_types() -> None:
    """Every simple kind can appear in a collection, with independent member axes."""
    triangle = ((0, 0), (1, 0), (0, 1))
    collection = gm.from_geo_interface({
        'type': 'geometrycollection',
        'geometries': (
            {'type': 'POINT', 'coordinates': (1, 2, 3)},
            {'type': 'multipoint', 'coordinates': ((1, 2), (3, 4))},
            {
                'type': 'GeometryCollection',
                'geometries': (
                    {'type': 'linestring', 'coordinates': ((0, 0), (1, 1))},
                    {'type': 'MULTILINESTRING', 'coordinates': (((0, 0), (1, 1)),)},
                    {'type': 'polygon', 'coordinates': (triangle,)},
                    {'type': 'multipolygon', 'coordinates': ((triangle,),)},
                ),
            },
        ),
    })
    assert (
        collection.to_wkt()
        == gm.from_wkt(
            'GEOMETRYCOLLECTION (POINT Z (1 2 3), MULTIPOINT ((1 2), (3 4)), '
            'GEOMETRYCOLLECTION (LINESTRING (0 0, 1 1), MULTILINESTRING ((0 0, 1 1)), '
            'POLYGON ((0 0, 1 0, 0 1, 0 0)), MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)))))'
        ).to_wkt()
    )


def test_open_xyz_shell_and_hole_close_without_mutating_input() -> None:
    """Close both rings by copying their full first position, not just XY."""
    shell = [(0, 0, 5), (10, 0, 6), (0, 10, 7)]
    hole = [(1, 1, 10), (1, 2, 11), (2, 1, 12)]
    payload = {'type': 'Polygon', 'coordinates': [shell, hole]}
    polygon = gm.from_geo_interface(payload)
    assert polygon.to_wkt() == (
        'POLYGON Z ((0 0 5, 10 0 6, 0 10 7, 0 0 5), (1 1 10, 1 2 11, 2 1 12, 1 1 10))'
    )
    assert len(shell) == len(hole) == 3
    with pytest.raises(
        gm.ParseError, match=r'^invalid GeoJSON: .*at least 4 coordinates'
    ) as caught:
        gm.from_geojson(payload)
    assert caught.value.format == 'geojson'
    assert caught.value.path == '$.coordinates[0]'


@pytest.mark.parametrize(
    ('kind', 'payload_key'),
    [
        ('Point', 'coordinates'),
        ('MultiPoint', 'coordinates'),
        ('LineString', 'coordinates'),
        ('MultiLineString', 'coordinates'),
        ('Polygon', 'coordinates'),
        ('MultiPolygon', 'coordinates'),
        ('GeometryCollection', 'geometries'),
    ],
)
def test_whole_empty_geometries(kind: str, payload_key: str) -> None:
    """Empty shapes retain their declared kind."""
    value = gm.from_geo_interface({'type': kind, payload_key: ()})
    assert value.to_wkt() == f'{kind.upper()} EMPTY'


@pytest.mark.parametrize(
    ('kind', 'coords', 'path'),
    [
        ('Point', (True, 1), '$.coordinates[0]'),
        ('Point', (2**53 + 1, 1), '$.coordinates[0]'),
        ('Point', (1, 2**64 + 1), '$.coordinates[1]'),
        ('Point', (2**1024, 1), '$.coordinates[0]'),
        ('Point', (1, 2, 3, 4), '$.coordinates'),
        ('LineString', ((1, 2), (3,)), '$.coordinates[1]'),
        ('LineString', ((1, 2),), '$.coordinates'),
        ('LineString', ((1, 2), (3, 4, 5)), '$.coordinates[1]'),
        ('MultiPoint', ((1, 2, 3), (4, 5)), '$.coordinates[1]'),
        (
            'MultiLineString',
            (((0, 0), (1, 1)), ((0, 0, 1), (1, 1, 1))),
            '$.coordinates[1]',
        ),
        ('Polygon', ((),), '$.coordinates[0]'),
        ('Polygon', (((0, 0), (1, 0)),), '$.coordinates[0]'),
        (
            'Polygon',
            (((0, 0, 1), (1, 0, 1), (0, 1, 1), (0, 0, 2)),),
            '$.coordinates[0]',
        ),
        ('Polygon', (((0, 0), (1, 0), (0, 1)), ()), '$.coordinates[1]'),
        (
            'Polygon',
            (((0, 0), (1, 0), (0, 1)), ((0, 0, 1), (1, 0, 1), (0, 1, 1))),
            '$.coordinates[1]',
        ),
    ],
)
def test_malformed_coordinates_carry_path(kind: str, coords: object, path: str) -> None:
    """Report the structural site rather than only the root geometry."""
    with pytest.raises(
        gm.ParseError, match=r'^invalid __geo_interface__ mapping:'
    ) as caught:
        gm.from_geo_interface({'type': kind, 'coordinates': coords})
    assert caught.value.format == 'geo_interface'
    assert caught.value.path == path
    assert 'JSON' not in str(caught.value)
    assert 'serialization' not in str(caught.value)


def test_nonfinite_nested_coordinates_carry_path() -> None:
    """Failures during Python value capture carry the deepest input path too."""
    with pytest.raises(gm.ParseError, match='finite') as caught:
        gm.from_geo_interface({
            'type': 'GeometryCollection',
            'geometries': [{'type': 'Point', 'coordinates': (1, float('inf'))}],
        })
    assert caught.value.path == '$.geometries[0].coordinates[1]'
    assert caught.value.format == 'geo_interface'
    assert 'JSON' not in str(caught.value)


def test_exact_large_integers_remain_numeric() -> None:
    """Magnitude outside the JSON i64/u64 lanes is not itself an error."""
    point = gm.from_geo_interface({'type': 'Point', 'coordinates': (2**70, -(2**70))})
    assert isinstance(point, gm.Point)
    assert (point.x, point.y) == (2**70, -(2**70))


def test_crs_metadata_is_rejected_at_every_geometry_level() -> None:
    """Explicit space is not permission to overwrite a source declaration."""
    point = {'type': 'Point', 'coordinates': (1, 2), 'crs': None}
    with pytest.raises(gm.ParseError, match='crs member') as root:
        gm.from_geo_interface(point)
    assert root.value.path == '$.crs'
    point['crs'] = {'type': 'name', 'properties': {'name': 'EPSG:32632'}}
    with pytest.raises(gm.ParseError, match='crs member') as nested:
        gm.from_geo_interface(
            {'type': 'GeometryCollection', 'geometries': [point]},
            space=gm.Space(crs=32632),
        )
    assert nested.value.path == '$.geometries[0].crs'


def test_unsupported_carriers_and_nonplanar_space() -> None:
    """Accept only decoded geometry mappings or external geometry providers."""
    value = {'type': 'Point', 'coordinates': (1, 2)}
    native = gm.Point(500_000, 5_800_000, space=gm.Space(crs=32632))
    for carrier in (
        '{"type":"Point","coordinates":[1,2]}',
        b'{"type":"Point","coordinates":[1,2]}',
        [value],
        native,
        gm.GeometryArray([native]),
        gm.Feature(native),
        gm.Features(gm.GeometryArray([native])),
    ):
        with pytest.raises(TypeError, match='mapping or external'):
            gm.from_geo_interface(carrier)
    with pytest.raises(TypeError, match='Planar'):
        gm.from_geo_interface(value, space=gm.Space(crs=4326, model='spherical'))
    for feature in (
        {'type': 'fEaTuRe', 'geometry': value, 'properties': {}},
        {'type': 'FEATURECOLLECTION', 'features': []},
    ):
        with pytest.raises(gm.ParseError, match='not a Feature'):
            gm.from_geo_interface(_Provider(feature))


def test_cross_type_member_error_names_input_format() -> None:
    """Share the structural rule without pretending the mapping went through GeoJSON."""
    payload = {'type': 'GeometryCollection', 'coordinates': [], 'geometries': []}
    with pytest.raises(gm.ParseError, match='must not contain') as raw:
        gm.from_geo_interface(payload)
    assert raw.value.format == 'geo_interface'
    assert raw.value.path == '$'
    assert 'GeoJSON' not in str(raw.value)
    assert 'RFC 7946' not in str(raw.value)
    with pytest.raises(gm.ParseError, match=r'^invalid GeoJSON: .*RFC 7946') as wire:
        gm.from_geojson(payload)
    assert wire.value.format == 'geojson'


def test_cyclic_geometry_mapping_hits_a_nesting_limit() -> None:
    """A provider can return a Python graph rather than a JSON tree."""
    children: list[object] = []
    mapping = {'type': 'GeometryCollection', 'geometries': children}
    children.append(mapping)
    with pytest.raises(gm.ParseError, match='nesting') as caught:
        gm.from_geo_interface(mapping)
    assert caught.value.path.startswith('$.geometries[0].geometries[0]')
