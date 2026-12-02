"""Geographic dissolves keep member membership around the antimeridian."""

from __future__ import annotations

import json
from pathlib import Path

import gometry as gm
import pytest

_COUNTRIES = (
    Path(__file__).resolve().parents[1] / 'fixtures' / 'osm_countries_0_1.geojson'
)


@pytest.fixture(scope='module')
def countries() -> dict[str, gm.Geometry]:
    text = _COUNTRIES.read_text(encoding='utf-8')
    codes = ('RU', 'CN')
    wanted = set(codes)
    features = {}
    for feature in json.loads(text)['features']:
        code = feature['properties']['tags'].get('ISO3166-1:alpha2')
        if code in wanted:
            features[code] = feature
    selected = json.dumps({
        'type': 'FeatureCollection',
        'features': [features[code] for code in codes],
    })
    collection = gm.from_geojson(selected, crs=4326)
    assert isinstance(collection, gm.Features)
    return dict(zip(codes, collection.geometries, strict=True))


def test_union_keeps_holes_of_a_member_bordering_an_antimeridian_member(
    countries: dict[str, gm.Geometry],
) -> None:
    # China's holes share no boundary with its shell; Russia crosses the
    # antimeridian and borders China, so the two unwrap as one chart component.
    russia, china = countries['RU'], countries['CN']

    union = gm.union_all([russia, china])

    assert union.area == pytest.approx(russia.area + china.area, rel=1e-12)


def test_collection_area_counts_overlapping_members_once() -> None:
    chart = gm.Space(crs=4326, model='chart')
    first = gm.box(0, 0, 2, 2, space=chart)
    second = gm.box(1, 0, 3, 2, space=chart)

    collection_area = gm.GeometryCollection([first, second], space=chart).area
    dissolved = gm.union_all([first, second])

    assert collection_area == pytest.approx(dissolved.area, rel=1e-12)
    assert collection_area < first.area + second.area


def test_spherical_dissolve_unions_each_group_and_retains_its_complete_space() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.0)
    west = gm.Polygon(
        [(-20, -10), (0, -10), (0, 10), (-20, 10)],
        z=[1.0, 2.0, 3.0, 4.0],
        m=[11.0, 12.0, 13.0, 14.0],
        space=space,
    )
    east = gm.Polygon(
        [(0, -10), (20, -10), (20, 10), (0, 10)],
        z=[2.0, 5.0, 6.0, 3.0],
        m=[12.0, 15.0, 16.0, 13.0],
        space=space,
    )
    point = gm.Point(80, 0, z=7.0, m=17.0, space=space)
    empty = gm.from_wkt('POLYGON ZM EMPTY', space=space)

    class MissingKey:
        def __hash__(self) -> int:
            raise AssertionError('missing-row key must not be hashed')

    rows = gm.GeometryArray([west, None, east, point, empty], space=space)
    dissolved, keys = rows.dissolve(
        by=['joined', MissingKey(), 'joined', 'point', 'empty']
    )

    assert keys == ['joined', 'point', 'empty']
    assert dissolved.space == space
    assert all(geometry.space == space for geometry in dissolved)

    joined = dissolved[0]
    assert joined.coordinate_axes == 'XYZM'
    assert gm.contains(joined, gm.Point(-10, 0, space=space))
    assert gm.contains(joined, gm.Point(10, 0, space=space))
    assert not gm.contains(joined, gm.Point(60, 0, space=space))
    assert joined.geometry_type in ('Polygon', 'MultiPolygon')
    polygons = [joined] if isinstance(joined, gm.Polygon) else list(joined.parts)
    records = {
        tuple(coordinate)
        for polygon in polygons
        for coordinate in polygon.exterior.coords
    }
    for record in (
        (-20.0, -10.0, 1.0, 11.0),
        (-20.0, 10.0, 4.0, 14.0),
        (20.0, -10.0, 5.0, 15.0),
        (20.0, 10.0, 6.0, 16.0),
    ):
        assert record in records

    dissolved_point = dissolved[1]
    assert gm.equals(dissolved_point, point)
    assert dissolved_point.coordinate_axes == 'XYZM'
    assert tuple(dissolved_point.coords[0]) == (80.0, 0.0, 7.0, 17.0)
    assert dissolved[2].geometry_type == 'Polygon'
    assert dissolved[2].is_empty
    assert dissolved[2].coordinate_axes == 'XYZM'


def test_union_with_a_member_touching_the_seam_stays_valid() -> None:
    crossing = gm.Polygon(
        [(170.0, 0.0), (-170.0, 0.0), (-170.0, 10.0), (170.0, 10.0), (170.0, 0.0)],
        space=gm.Space(crs=4326),
    )
    touching = gm.Polygon(
        [(178.0, 20.0), (180.0, 20.0), (180.0, 21.0), (178.0, 21.0), (178.0, 20.0)],
        space=gm.Space(crs=4326),
    )

    union = gm.union_all([crossing, touching])

    assert union.is_valid
    assert gm.contains(union, gm.Point(179.0, 20.5, space=gm.Space(crs=4326)))
    assert not gm.contains(union, gm.Point(-179.0, 20.5, space=gm.Space(crs=4326)))


def test_dissolve_stops_after_expected_plus_one() -> None:
    """R02: dissolve keys stop after expected+1 (unbounded iterators bound)."""
    import itertools

    arr = gm.GeometryArray([gm.Point(0, 0), gm.Point(1, 1)])
    geoms, keys = arr.dissolve(by=[0, 0])
    assert keys == [0]
    assert len(geoms) == 1

    with pytest.raises(gm.GeometryError, match='one key per geometry'):
        arr.dissolve(by=itertools.repeat(0))

    with pytest.raises(gm.GeometryError, match='one key per geometry'):
        arr.dissolve(by=['a'])


def test_overlay_consumers_keep_missing_empty_and_full_distinct() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.0)
    full = gm.Polygon.full(space=space)
    empty = gm.from_wkt('POLYGON EMPTY', space=space)
    point = gm.Point(20, 10, space=space)
    rows = gm.GeometryArray([None, full, empty], space=space)

    paired = rows & gm.GeometryArray([point, point, point], space=space)
    assert paired.space == space
    assert paired[0] is None
    assert gm.equals(paired[1], point)
    assert paired[2].is_empty
    assert (point & rows).to_wkt() == paired.to_wkt()

    assert gm.equals(gm.union_all(rows), full)
    assert gm.intersection_all(rows).is_empty
    with pytest.raises(gm.InvalidGeometryError) as absent:
        gm.intersection_all(rows[:1])
    assert absent.value.operation == 'intersection_all'

    dissolved, keys = rows.dissolve(by=['absent', 'full', 'empty'])
    assert keys == ['full', 'empty']
    assert dissolved.space == space
    assert gm.equals(dissolved[0], full)
    assert dissolved[1].is_empty
