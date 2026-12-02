"""Model-aware geometry enclosures preserve source support and Space."""

import gometry as gm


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
