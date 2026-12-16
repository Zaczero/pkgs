"""Longitude support of selected spherical regions with both poles on the boundary."""

import gometry as gm

_SPHERE = gm.Space(crs=4326, model='spherical')


def test_opposite_lunes_keep_the_selected_longitude_interval() -> None:
    # The same meridians bound a 340-degree lune and a 20-degree lune.
    # Repeat across the seam with single vertices for the poles.
    rows = gm.polygons(
        [
            [(-10, -90), (-10, 0), (-10, 90), (10, 90), (10, 0), (10, -90)],
            [(-10, -90), (10, -90), (10, 0), (10, 90), (-10, 90), (-10, 0)],
            [(170, -90), (-170, 0), (0, 90), (170, 0)],
            [(-170, -90), (170, 0), (0, 90), (-170, 0)],
        ],
        space=_SPHERE,
    )
    expected = [
        [10, -90, -10, 90],
        [-10, -90, 10, 90],
        [170, -90, -170, 90],
        [-170, -90, 170, 90],
    ]
    assert rows.bounds.tolist() == expected
    assert rows[:2].total_bounds == rows[2:].total_bounds == (-180, -90, 180, 90)
    assert rows[[0, 0]].total_bounds == (10, -90, -10, 90)
    site = gm.Point(100, 0, space=_SPHERE)
    assert gm.SpatialIndex(rows).query(site, predicate='intersects').tolist() == [0, 3]
    envelopes = rows.envelope(tolerance=10_000)
    for i, bounds in enumerate(expected):
        assert rows[i].bounds == rows[i].reverse().bounds == tuple(bounds)
        assert gm.equals(envelopes[i], rows[i])


def test_opposite_polar_exclusions_leave_every_longitude() -> None:
    region = gm.Polygon(
        [(-10, 30), (0, 90), (10, 30)],
        holes=[[(0, -90), (-10, -30), (10, -30)]],
        space=_SPHERE,
    )
    assert region.is_valid
    assert region.bounds == (-180, -90, 180, 90)
    assert region.envelope(tolerance=10_000) == gm.Polygon.full(space=_SPHERE)
