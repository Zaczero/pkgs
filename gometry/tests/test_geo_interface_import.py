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
    assert point.__geo_interface__ == {
        'type': 'Point',
        'coordinates': [500_000, 5_800_000, 3],
    }
    assert gm.from_geo_interface(point.__geo_interface__, space=space) == point


@pytest.mark.parametrize('xy', [(181, 2), (1, 91)])
def test_literal_coordinate_admission_does_not_change_geojson(
    xy: tuple[int, int],
) -> None:
    """The mapping round-trip is literal; wire readers and writers are not."""
    mapping = {'type': 'Point', 'coordinates': xy}
    point = gm.from_geo_interface(mapping)
    assert point.space == gm.Space()
    assert isinstance(point, gm.Point)
    assert (point.x, point.y) == xy
    with pytest.raises(gm.ParseError, match='outside the WGS84 domain'):
        gm.from_geojson(mapping)
    with pytest.raises(gm.InvalidGeometryError, match='outside the WGS84 domain'):
        point.to_geojson()
    assert point.__geo_interface__ == {'type': 'Point', 'coordinates': list(xy)}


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


def test_named_crs_is_checked_at_every_geometry_level() -> None:
    """Explicit space is not permission to overwrite a source declaration."""
    point = {'type': 'Point', 'coordinates': (1, 2), 'crs': None}
    with pytest.raises(gm.ParseError, match='crs member') as root:
        gm.from_geo_interface(point)
    assert root.value.path == '$.crs'
    point['crs'] = {'type': 'name', 'properties': {'name': 'EPSG:32632'}}
    collection = {'type': 'geometrycollection', 'geometries': [point]}
    target = gm.Space(crs=32632)
    assert gm.from_geo_interface(collection).space == target
    assert gm.GeometryArray([collection], space=target).space == target
    for other in (gm.Space(), gm.Space(crs=4326)):
        with pytest.raises(gm.ParseError, match='crs member') as nested:
            gm.from_geo_interface(collection, space=other)
        assert nested.value.path == '$.geometries[0].crs'
    feature = {
        'type': 'fEaTuRe',
        'geometry': collection,
        'crs': {'type': 'name', 'properties': {'name': 'EPSG:3857'}},
    }
    with pytest.raises(gm.ParseError) as conflict:
        gm.require(feature)
    assert conflict.value.path == '$.geometry.geometries[0].crs'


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
    feature = {'type': 'fEaTuRe', 'geometry': value, 'properties': {}}
    assert gm.from_geo_interface(_Provider(feature)) == gm.Point(1, 2)
    for invalid in (
        {'type': 'Feature', 'geometry': feature},
        {'type': 'FEATURECOLLECTION', 'features': []},
    ):
        with pytest.raises(gm.ParseError, match='not a Feature'):
            gm.from_geo_interface(_Provider(invalid))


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


@pytest.mark.parametrize('wrapped', [False, True])
def test_projected_geometry_handoff_does_not_depend_on_the_consumer(
    wrapped: bool,
) -> None:
    # A GeoPandas iterfeatures() record can have non-JSON attributes.
    space = gm.Space(crs=32632, epoch=2025)
    mapping = {'type': 'Point', 'coordinates': (500_000, 5_800_000)}
    value = (
        {'type': 'Feature', 'properties': {'when': object()}, 'geometry': mapping}
        if wrapped
        else mapping
    )
    point = gm.Point(500_000, 5_800_000, space=space)
    assert gm.from_geo_interface(value, space=space) == point
    assert gm.require(value, space=space) == point
    assert gm.require(iter([value]), space=space)[0] == point
    assert gm.GeometryArray([value], space=space)[0] == point
    assert gm.SpatialIndex([value], space=space)[0] == point
    assert gm.union_all([value]) == point.with_space(gm.Space())
    with pytest.raises(gm.ParseError):
        gm.from_geojson(value)


def test_require_keeps_geojson_documents_distinct_from_raw_coordinates() -> None:
    for value in (
        '{"type":"Point","coordinates":[500000,5200000]}',
        b'{"type":"Point","coordinates":[500000,5200000]}',
    ):
        with pytest.raises(gm.ParseError) as caught:
            gm.require(value)
        assert caught.value.format == 'geojson'
    with pytest.raises(gm.CRSError, match='WGS84'):
        gm.require('{"type":"Point","coordinates":[1,2]}', crs=3857)


def test_native_feature_projection_keeps_space_and_missing_rows() -> None:
    point = gm.Point(1, 2, m=3, space=gm.Space(crs=3857, epoch=2010.5))
    feature = gm.Feature(point, properties={'opaque': b'bytes'})
    rows = [gm.Feature(None), feature]
    assert gm.require(feature) == point
    assert list(gm.require(iter(rows))) == [None, point]
    assert gm.GeometryArray(rows).space == point.space
    assert gm.SpatialIndex(rows)[1] == point
    with pytest.raises(gm.CRSMismatchError):
        gm.require(feature, crs=4326)
    with pytest.raises(gm.CRSMismatchError):
        gm.GeometryArray(rows, space=gm.Space(crs=4326))
    with pytest.raises(TypeError, match='geometry is None'):
        gm.require(rows[0])
    index = gm.SpatialIndex()
    with pytest.raises(gm.GeometryError, match='missing'):
        index.insert(rows)
    assert index.space is None and len(index) == 0


def test_native_objects_never_implicitly_become_unlabelled_wire_values() -> None:
    point = gm.Point(1, 2, space=gm.Space(crs=3857))
    feature = gm.Feature(point)
    for value in (
        point,
        feature,
        [feature],
        gm.Features([point]),
        {'type': 'Feature', 'geometry': point, 'properties': {}},
    ):
        with pytest.raises(TypeError, match='already decoded'):
            gm.from_geojson(value)
    # Passing a mapping explicitly is the caller's choice of interpretation.
    assert gm.from_geojson(point.__geo_interface__).crs == gm.CRS('OGC:CRS84')


def test_shapely_preserves_srid_without_reinterpreting_planar_edges() -> None:
    shapely = pytest.importorskip('shapely')
    raw = shapely.LineString([(179, 2), (-179, 2)])
    tagged = shapely.set_srid(raw, 4326)
    space = gm.Space(crs=4326)
    expected = gm.LineString([(179, 2), (-179, 2)], space=space)
    assert gm.from_geo_interface(tagged) == expected
    assert gm.require(tagged) == expected
    for rows in ([tagged], [None, tagged], (tagged,)):
        assert gm.GeometryArray(rows).space == space
        assert gm.SpatialIndex(rows).space == space
        for ctor in (gm.GeometryArray, gm.SpatialIndex, gm.require):
            with pytest.raises(gm.CRSMismatchError):
                ctor(rows, space=gm.Space(crs=3857))
            with pytest.raises(gm.GeometryError):
                ctor(rows, space=gm.Space(crs=4326, model='chart'))
    for mixed in ([tagged, raw], [raw, tagged]):
        assert list(gm.GeometryArray(mixed, space=space)) == [expected, expected]
        with pytest.raises(gm.GeometryError):
            gm.GeometryArray(mixed)
    with pytest.raises(gm.CRSMismatchError):
        gm.from_geo_interface(tagged, space=gm.Space())
    assert (
        gm.from_geo_interface(shapely.from_wkt('POINT Z EMPTY')).coordinate_axes
        == 'XYZ'
    )


def test_feature_null_is_missing_only_when_the_caller_accepts_missing_rows() -> None:
    missing = {'type': 'Feature', 'geometry': None, 'properties': {}}
    located = {'type': 'Point', 'coordinates': (500_000, 5_800_000)}
    rows = [missing, located, missing]
    expected = gm.Point(500_000, 5_800_000)
    assert list(gm.GeometryArray(rows)) == [None, expected, None]
    assert list(gm.require(iter(rows))) == [None, expected, None]
    assert gm.SpatialIndex(rows).query(expected).tolist() == [1]
    with pytest.raises(gm.ParseError) as caught:
        gm.from_geo_interface(missing)
    assert caught.value.path == '$.geometry'
    with pytest.raises(TypeError, match='geometry is None'):
        gm.require(missing)
    with pytest.raises(gm.ParseError) as caught:
        gm.GeometryArray([{'type': 'Feature', 'properties': {}}])
    assert caught.value.path == '$.geometry'
    text = '{"type":"Feature","geometry":null,"properties":{}}'
    serialized = gm.require([text, text.encode()])
    assert list(serialized) == [None, None]
    assert serialized.space == gm.Space(crs='OGC:CRS84')


def test_missing_feature_does_not_erase_a_crs_declaration() -> None:
    missing = {
        'type': 'Feature',
        'geometry': None,
        'crs': {'type': 'name', 'properties': {'name': 'EPSG:32632'}},
    }
    space = gm.Space(crs=32632)
    conflict = gm.Point(0, 0, space=gm.Space(crs=4326))
    for reader in (gm.GeometryArray, gm.SpatialIndex, gm.require):
        assert reader([None, missing]).space == space
        with pytest.raises(gm.CRSMismatchError):
            reader([missing, conflict])
        with pytest.raises(gm.ParseError):
            reader([missing], space=gm.Space())
