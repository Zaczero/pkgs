"""Index stored source pages before refining the rows that actually match."""

from typing import Literal

import gometry as gm
import pytest


def test_projected_partition_refines_only_source_candidates() -> None:
    # The normalized chord stays south of the tile edge. The original
    # polar-stereographic segment crosses it, and covers the first site.
    space = gm.Space(crs=3413)
    y = -2579051.985152372 + 2**-18
    line = gm.LineString([(-50, y), (50, y)], space=space)
    points = gm.points([0, 5, 0], [y, y + 1, y - 100], space=space)
    keys = gm.tile_cells(points, zoom=2)
    assert keys.token == ['01', '01', '03']
    assert gm.covers(line, points).tolist() == [True, False, False]

    pages = [points[:2], points[2:]]
    windows = [page.total_index_windows for page in pages]
    for query, expected in (
        (line, [(0, 0)]),
        (gm.LineString([(-50, y + 2**-16), (50, y + 2**-16)], space=space), []),
    ):
        selected = [
            i
            for i, page in enumerate(windows)
            if any(
                x0 <= r and x1 >= l and y0 <= t and y1 >= b
                for x0, y0, x1, y1 in page
                for l, b, r, t in query.index_windows
            )
        ]
        assert selected == [0]
        hits = [
            (i, j)
            for i in selected
            for j, hit in enumerate(gm.covers(query, pages[i]))
            if hit
        ]
        assert hits == expected


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_periodic_index_windows_preserve_row_selection_and_aliases(
    model: Literal['chart', 'spherical'],
) -> None:
    space = gm.Space(crs=4326, model=model, epoch=2020)
    pole = gm.Point(20, 90, space=space)
    seam = gm.Point(180, 30, space=space)
    points = gm.GeometryArray([
        gm.Point(179, 30, space=space),
        None,
        pole,
        gm.Point(181, 31, space=space),
        seam,
    ])
    assert sorted(seam.index_windows) == [(-180, 30, -180, 30), (180, 30, 180, 30)]
    assert pole.index_windows == ((-180, 90, 180, 90),)
    assert points[[1, 2, 1]].total_index_windows == pole.index_windows
    assert sorted(points[[3, 0, 0, 1]].total_index_windows) == [
        (-180, 30, -179, 31),
        (179, 30, 180, 31),
    ]
    assert points.total_index_windows == ((-180, 30, 180, 90),)
    assert points[[1, 1]].total_index_windows == ()
    assert points[:0].total_index_windows == ()
    empty = gm.from_wkt('POLYGON EMPTY', space=space)
    full = gm.Polygon.full(space=space)
    assert empty.index_windows == ()
    assert gm.GeometryArray([empty, None]).total_index_windows == ()
    assert full.index_windows == ((-180, -90, 180, 90),)
    assert (
        gm.GeometryArray([empty, full, pole]).total_index_windows == full.index_windows
    )


def test_index_windows_use_the_actual_model_and_native_frame() -> None:
    # Longitude is literal in Planar, and a grad-based chart is not degrees.
    literal = gm.Point(540, 90, space=gm.Space(crs=4326))
    assert literal.index_windows == ((540, 90, 540, 90),)
    pole = gm.Point(50, 100, space=gm.Space(crs=4807, model='chart'))
    assert pole.index_windows == ((-200, 100, 200, 100),)
    arc = gm.LineString(
        [(-60, 60), (60, 60)], space=gm.Space(crs=4326, model='spherical')
    )
    assert arc.index_windows[0][3] > 73
    assert gm.GeometryArray([arc, None]).total_index_windows == arc.index_windows
    circle = gm.CircularString([(5, 0), (3, 4), (-5, 0)])
    assert circle.index_windows == ((-5, 0, 5, 5),)
    assert gm.GeometryArray([circle, None]).total_index_windows == circle.index_windows


def test_unindexable_input_is_not_an_empty_page() -> None:
    chart = gm.Space(crs=4326, model='chart')
    bad = gm.LineString([(170, 100), (-170, 100)], space=chart)
    page = gm.GeometryArray([None, bad])
    # Inspection is permitted; its fallback must not become an index seed.
    assert page.total_bounds is None
    with pytest.raises(gm.GeometryError):
        _ = page.total_index_windows
    with pytest.raises(gm.GeometryError):
        _ = bad.index_windows

    # A non-crossing diagnostic can instead expose raw extrema.
    point = gm.Point(0, 100, space=chart)
    page = gm.GeometryArray([point, None])
    assert page.total_bounds == (0, 100, 0, 100)
    with pytest.raises(gm.GeometryError):
        _ = page.total_index_windows
    with pytest.raises(gm.GeometryError):
        _ = point.index_windows


def test_pole_only_rings_have_support_without_any_longitude_edges() -> None:
    chart = gm.Space(crs=4326, model='chart')
    north = gm.box(170, 90, -170, 90, space=chart)
    south = gm.box(10, -90, 10, -90, space=chart)
    q = gm.Point(0, 90, space=chart)
    assert gm.intersects(q, north)
    assert north.bounds is not None
    assert gm.equals(north.envelope(), q)
    assert north.index_windows == ((-180, 90, 180, 90),)

    poles = gm.GeometryCollection([north, south])
    pages = gm.GeometryArray([north, None, south])
    assert poles.bounds is not None
    assert pages.total_bounds == poles.bounds
    assert poles.envelope().geometry_type == 'LineString'
    assert gm.covers(poles.envelope(), poles)
    assert pages.total_index_windows == poles.index_windows == ((-180, -90, 180, 90),)
