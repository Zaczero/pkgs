"""Model-aware geometry enclosures preserve source support and Space."""

import gometry as gm


def test_chart_envelope_intersects_selected_sides_of_winding_rings() -> None:
    space = gm.Space(crs=4326, model='chart')
    shell = [(-180, -9), (-90, -9), (0, -9), (90, -9)]
    hole = [(-180, 9), (90, 9), (0, 9), (-90, 9)]
    cap = gm.Polygon(shell, space=space)
    belt = gm.Polygon(shell, holes=[hole], space=space)
    north = gm.Point(0, 90, space=space)
    assert gm.covers(cap, north) and not gm.covers(belt, north)
    assert len(gm.SpatialIndex([cap]).query(north, predicate='intersects')) == 1
    for source, expected in (
        (cap, (-180, -9, 180, 90)),
        (belt, (-180, -9, 180, 9)),
    ):
        assert source.bounds == source.reverse().bounds == expected
        envelope = source.envelope()
        assert envelope.bounds == expected
        assert gm.covers(envelope, source)


def test_chart_bounds_include_ordinary_complements_and_coordinate_free_full() -> None:
    space = gm.Space(crs=4326, model='chart')
    complement = gm.Polygon([(-10, -10), (-10, 10), (10, 10), (10, -10)], space=space)
    full = gm.Polygon.full(space=space)
    small = gm.box(-10, -10, 10, 10, space=space)
    world = (-180, -90, 180, 90)
    assert complement.bounds == world
    assert complement.envelope() == full
    rows = gm.GeometryArray([small, complement, full], space=space)
    assert rows.bounds.tolist() == [[-10, -10, 10, 10], list(world), list(world)]
    assert rows[:1].total_bounds == small.bounds
    assert rows[[1, 0]].total_bounds == rows[2:].total_bounds == world
    assert (
        gm.GeometryArray([gm.Point(0, 0, space=space), complement]).total_bounds
        == world
    )


def test_chart_bounds_distinguish_a_pole_vertex_from_an_interior_pole() -> None:
    space = gm.Space(crs=4326, model='chart')
    wedge = gm.Polygon([(-10, 30), (10, 30), (10, 90), (-10, 90)], space=space)
    outside = gm.Polygon([(-10, 30), (-10, 90), (10, 90), (10, 30)], space=space)
    assert wedge.bounds == (-10, 30, 10, 90)
    assert outside.bounds == (-180, -90, 180, 90)


def test_chart_lunes_use_selected_sectors_not_pole_gauges() -> None:
    space = gm.Space(crs=4326, model='chart')
    rows = gm.polygons(
        [
            [(-10, -90), (-10, 90), (10, 90), (10, -90)],
            [(-10, -90), (10, -90), (10, 90), (-10, 90)],
        ],
        space=space,
    )
    assert rows.bounds.tolist() == [[10, -90, -10, 90], [-10, -90, 10, 90]]
    assert rows.total_bounds == (-180, -90, 180, 90)
    assert rows[[0, 0]].total_bounds == (10, -90, -10, 90)
    site = gm.Point(100, 0, space=space)
    assert gm.covers(rows[0], site) and not gm.covers(rows[1], site)
    assert gm.SpatialIndex(rows).query(site, predicate='intersects').tolist() == [0]
    for row in rows:
        assert row.bounds == row.reverse().bounds == row.envelope().bounds
        assert gm.equals(row.envelope(), row)


def test_chart_opposite_polar_exclusions_cover_every_longitude() -> None:
    space = gm.Space(crs=4326, model='chart')
    wedges = gm.Polygon(
        [(-10, 30), (-10, 90), (10, 90), (10, 30)],
        holes=[[(-10, -90), (-10, -30), (10, -30), (10, -90)]],
        space=space,
    )
    # Both departures at each pole use the same longitude, but the exterior
    # sector between the two distinct tangents goes all the way around.
    outside = gm.Polygon([(0, -90), (-10, 0), (0, 90), (10, 0)], space=space)
    inside = gm.Polygon([(0, -90), (10, 0), (0, 90), (-10, 0)], space=space)
    assert inside.bounds == (-10, -90, 10, 90)
    for region in (wedges, outside):
        assert region.is_valid
        assert region.bounds == (-180, -90, 180, 90)
        assert region.envelope() == gm.Polygon.full(space=space)


def test_spherical_envelope_covers_curved_edge_extrema() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.0)
    line = gm.LineString(
        [(0.0, 30.0), (90.0, 30.0)],
        z=[5.0, 9.0],
        m=[10.0, 18.0],
        space=space,
    )

    envelope = line.envelope(tolerance=5_000.0)

    assert envelope.geometry_type == 'Polygon'
    assert envelope.coordinate_axes == 'XY'
    assert envelope.space == space
    assert envelope.bounds[3] > 39.0
    assert gm.covers(envelope, line)
    assert not gm.covers(envelope, gm.Point(45.0, 0.0, space=space))


def test_spherical_parallel_point_envelope_keeps_every_source_site() -> None:
    space = gm.Space(crs=4326, model='spherical')
    sites = gm.MultiPoint(
        [(0.0, 45.0), (90.0, 45.0), (180.0, 45.0)],
        z=[1.0, 2.0, 3.0],
        m=[4.0, 5.0, 6.0],
        space=space,
    )

    envelope = sites.envelope(tolerance=10_000.0)

    assert envelope.geometry_type == 'LineString'
    assert envelope.coordinate_axes == 'XY'
    assert envelope.space == space
    assert all(gm.covers(envelope, point) for point in sites)


def test_spherical_full_longitude_band_envelope_keeps_its_area() -> None:
    space = gm.Space(crs=4326, model='spherical')
    band = gm.Polygon(
        [
            (-180, -30),
            (-90, -30),
            (0, -30),
            (90, -30),
            (180, -30),
            (180, 30),
            (90, 30),
            (0, 30),
            (-90, 30),
            (-180, 30),
        ],
        space=space,
    )

    envelope = band.envelope(tolerance=10_000.0)

    assert envelope.geometry_type == 'Polygon'
    assert envelope.space == space
    assert gm.covers(envelope, band)
    assert not gm.covers(envelope, gm.Point(0.0, 89.0, space=space))


def test_spherical_pole_to_pole_meridian_envelope_keeps_line_dimension() -> None:
    space = gm.Space(crs=4326, model='spherical')
    meridian = gm.LineString([(0, -90), (0, 0), (0, 90)], space=space)

    envelope = meridian.envelope()

    assert envelope.geometry_type == 'LineString'
    assert envelope.space == space
    assert gm.covers(envelope, meridian)


def test_spherical_envelope_preserves_degenerate_empty_full_and_missing_rows() -> None:
    space = gm.Space(crs=4326, model='spherical', epoch=2020.0)
    point = gm.Point(12.0, 34.0, space=space)
    meridian = gm.LineString([(12.0, 20.0), (12.0, 60.0)], space=space)
    empty = gm.LineString([], space=space)
    full = gm.Polygon.full(space=space)

    assert point.envelope().geometry_type == 'Point'
    assert point.envelope().space == space
    assert meridian.envelope().geometry_type == 'LineString'
    assert meridian.envelope().space == space
    assert empty.envelope().geometry_type == 'Polygon'
    assert empty.envelope().is_empty
    assert empty.envelope().space == space
    assert full.envelope() == full

    rows = gm.GeometryArray([meridian, None, empty, full], space=space)
    envelopes = rows.envelope(tolerance=[1_000.0, 1_000.0, 1_000.0, 1_000.0])
    assert envelopes.space == space
    assert envelopes[0].geometry_type == 'LineString'
    assert envelopes[1] is None
    assert envelopes[2].geometry_type == 'Polygon'
    assert envelopes[2].is_empty
    assert envelopes[3] == full
