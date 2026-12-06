"""Geometry-only operations use a feature table's native geometry column."""

import gometry as gm
import pytest


@pytest.mark.parametrize(
    'space',
    [
        gm.Space(crs=4326),
        gm.Space(crs=3857),
        gm.Space(crs=4326, model='spherical', epoch=2020.25),
    ],
)
def test_feature_column_declares_index_space_and_row_handles(space: gm.Space) -> None:
    a = gm.Point(1, 2, space=space)
    b = gm.Point(3, 4, space=space)
    features = gm.Features([a, None, b], ids=[7, 8, 9])
    index = gm.SpatialIndex(features)
    assert index.space == space
    assert list(index) == [0, 2]
    assert gm.GeometryArray(features).space == space
    assert gm.SpatialIndex(features[:0]).space == space
    left, right = gm.join(features, features)
    assert left.tolist() == right.tolist() == [0, 2]
    assert index.nearest(b).tolist() == [2]


def test_feature_insertion_is_atomic_with_the_same_rules_as_geometry_array() -> None:
    space = gm.Space(crs=3857)
    point = gm.Point(1, 2, space=space)
    index = gm.SpatialIndex()
    with pytest.raises(gm.GeometryError, match='missing geometries'):
        index.insert(gm.Features([point, None]))
    assert index.space is None
    assert index.insert(gm.Features([point])).tolist() == [0]
    assert index.space == space


def test_geometry_batches_admit_native_feature_columns() -> None:
    space = gm.Space(crs=3857)
    point = gm.Point(1, 2, space=space)
    features = gm.Features([point, None])
    assert gm.distance(features, point).tolist()[0] == 0
    assert gm.intersects(features, point)[0]
    assert gm.SpatialIndex(features).query(features)[0].tolist() == [0]


@pytest.mark.parametrize(
    ('factory', 'options'),
    [
        (gm.h3_cells, {'resolution': [4, 99, 5]}),
        (gm.s2_cells, {'level': [8, 99, 9]}),
        (gm.geohash_cells, {'precision': [4, 99, 5]}),
        (gm.tile_cells, {'zoom': [4, 99, 5]}),
        (gm.pluscode_encode, {}),
        (gm.osm_shortlink_encode, {}),
    ],
)
def test_point_factories_use_selected_logical_rows(factory, options) -> None:
    space = gm.Space(crs=3857)
    source = gm.GeometryArray(
        [
            gm.Point(1, 2, space=space),
            None,
            gm.Point(space=space),
            gm.Point(2, 3, space=space),
        ],
        space=space,
    )
    selected = source[~source.is_empty]
    expected = list(factory(gm.GeometryArray(list(selected), space=space), **options))
    assert expected[0] is not None and expected[1] is None and expected[2] is not None
    assert list(factory(selected, **options)) == expected
    assert list(factory(gm.Features(selected), **options)) == expected


def test_point_cell_admission_distinguishes_empty_from_missing() -> None:
    for value in (gm.GeometryArray([None, gm.Point()]), [None, gm.Point()]):
        with pytest.raises(gm.InvalidGeometryError, match='empty Point'):
            gm.h3_cells(value, resolution=4)
