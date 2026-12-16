"""Flat point-code APIs: plus codes (Open Location Code) and OSM shortlinks.

Oracle values are hardcoded from Google's canonical OLC test CSVs
(``test_data/{encoding,decoding,shortCodeTests,validityTests}.csv``).
At decimal cell edges use the CSV codes, not a floating-point implementation
that can round into a neighboring cell when scaling degrees.
"""

import math
from collections.abc import Callable

import gometry as gm
import numpy as np
import pytest


def test_pluscode_collection_acquires_iterator_before_length() -> None:
    iter_error = RuntimeError('iter provider sentinel')
    len_error = RuntimeError('length provider sentinel')

    class Provider:
        def __iter__(self):
            raise iter_error

        def __len__(self) -> int:
            raise len_error

    with pytest.raises(RuntimeError) as excinfo:
        gm.pluscode_polygon(Provider())

    assert excinfo.value is iter_error


def test_pluscode_encodes_canonical_vectors() -> None:
    # encoding.csv vectors (lat, lon, length -> code).
    vectors = [
        (20.375, 2.775, 6, '7FG49Q00+'),
        (20.3700625, 2.7821875, 10, '7FG49QCJ+2V'),
        (20.3701125, 2.782234375, 11, '7FG49QCJ+2VX'),
        (20.3701135, 2.78223535156, 13, '7FG49QCJ+2VXGJ'),
        (47.0000625, 8.0000625, 10, '8FVC2222+22'),
        (-41.2730625, 174.7859375, 10, '4VCPPQGP+Q9'),
        (0.5, -179.5, 4, '62G20000+'),
        (-90, -180, 4, '22220000+'),
        (90, 1, 4, 'CFX30000+'),
        (37.539669125, -122.375069724, 15, '849VGJQF+VX7QR3J'),
    ]
    for lat, lon, length, expected in vectors:
        assert gm.pluscode_encode(lon, lat, length=length) == expected, expected
    assert gm.pluscode_encode(180.0, 0.0) == gm.pluscode_encode(-180.0, 0.0)
    # Point / array inputs are CRS-aware; bare pairs are lon, lat.
    assert (
        gm.pluscode_encode(gm.Point(8.628, 47.366, space=gm.Space(crs=4326)))
        == '8FVC9J8H+C6'
    )
    assert gm.pluscode_encode(
        gm.GeometryArray([
            gm.Point(0, 0, space=gm.Space(crs=4326)),
            gm.Point(1, 1, space=gm.Space(crs=4326)),
        ])
    ) == ['6FG22222+22', '6FH32222+22']
    # Validation: even short lengths only, 2..=15; invalid lengths are
    # rejected instead of clamped.
    with pytest.raises(gm.GeometryError, match='must be even'):
        gm.pluscode_encode(0, 0, length=5)
    with pytest.raises(gm.GeometryError, match='between 2 and 15'):
        gm.pluscode_encode(0, 0, length=16)


def test_pluscode_planar_cell_keeps_eastern_edge() -> None:
    east, west = gm.pluscode_polygon(['6VGX0000+', '62G20000+'])
    assert east is not None and west is not None
    assert east.bounds == (179.0, 0.0, 180.0, 1.0)
    assert west.bounds == (-180.0, 0.0, -179.0, 1.0)
    assert gm.pluscode_polygon('6VGX2X2X+2X').bounds == (179.999875, 0, 180, 0.000125)


def test_pluscode_decimal_grid_owns_its_lower_boundary() -> None:
    assert gm.pluscode_encode(-1e-14, 0) == '6CGX2X2X+2X'
    assert gm.pluscode_encode(-70.061, -55.574, length=12) == '37PFCWGQ+CJ22'
    assert gm.pluscode_encode(129.7, 40.6, length=8) == '8QGFJP22+'
    west = gm.pluscode_encode(math.nextafter(129.7, -math.inf), 40.6, length=8)
    assert gm.pluscode_polygon(west).bounds[2] == 129.7
    full = gm.pluscode_encode(-82.5, 76.1, length=15)
    assert full == 'C68V4G22+2222222'
    short = gm.pluscode_shorten(full, -82.5, 76.1)
    assert gm.pluscode_recover(short, -82.5, 76.1) == full
    assert (
        gm.pluscode_polygon(full).bounds[:2]
        == gm.pluscode_polygon('C68V4G22+').bounds[:2]
        == (-82.5, 76.1)
    )


def test_pluscode_validates_the_specified_full_code_length() -> None:
    """Open Location Code allows at most 15 digits: https://github.com/google/open-location-code/blob/main/Documentation/Specification/specification.md."""
    assert gm.pluscode_polygon('849VGJQF+VX7QR3J').geometry_type == 'Polygon'
    with pytest.raises(gm.ParseError, match='full plus code'):
        gm.pluscode_polygon('849VGJQF+VX7QR3J2')
    with pytest.raises(gm.ParseError, match='short plus code'):
        gm.pluscode_recover('22+22222223', -82.5, 76.1)
    # Padding fills the prefix through the separator but does not count as code digits.
    assert gm.pluscode_polygon('6GCR0000+').geometry_type == 'Polygon'


def test_pluscode_padding_must_end_at_the_separator() -> None:
    with pytest.raises(gm.ParseError, match='full plus code'):
        gm.pluscode_polygon('6GCR00XQ+')


def test_pluscode_rejects_out_of_range_bare_coordinates() -> None:
    # Bare lon/lat are domain-validated (no silent OLC clip/wrap): out-of-range
    # finite coordinates raise InvalidGeometryError rather than mint a code for
    # a different location. Non-finite and geometry inputs stay rejected.
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(181.0, 20.0)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(-181.0, 20.0)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(8.0, 91.0)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(8.0, -91.0)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(float('nan'), 0.0)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(0.0, float('inf'))
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_encode(gm.Point(181.0, 91.0, space=gm.Space(crs=4326)))
    match_point = r'invalid longitude/latitude \(0, 95\)'
    with pytest.raises(gm.InvalidGeometryError, match=match_point):
        gm.pluscode_encode(gm.Point(0.0, 95.0, space=gm.Space(crs=4326)))
    with pytest.raises(gm.InvalidGeometryError, match=match_point):
        gm.pluscode_encode(
            gm.GeometryArray([gm.Point(0.0, 95.0, space=gm.Space(crs=4326))])
        )
    projected = gm.Point(8.628, 47.366, space=gm.Space(crs=4326)).to_space(
        gm.Space(crs=3857, model='planar')
    )
    assert gm.pluscode_encode(projected) == '8FVC9J8H+C6'
    # In-domain still encodes.
    assert isinstance(gm.pluscode_encode(-179.0, 20.0), str)


def test_pluscode_polygon_short_codes_and_validity() -> None:
    # decoding.csv vectors: code -> (lng_lo, lat_lo, lng_hi, lat_hi).
    area = gm.pluscode_polygon('8FVC2222+22')
    assert area.crs == gm.CRS('OGC:CRS84')
    assert area.bounds == (8.0, 47.0, 8.000125, 47.000125)
    assert gm.pluscode_polygon('62G20000+').bounds == (-180.0, 0.0, -179.0, 1.0)
    assert gm.pluscode_polygon('8FVC2222+22GG').bounds == (
        8.000078125,
        47.00006,
        8.0000859375,
        47.000065,
    )
    # Locality-sensitive shortening retains two to six leading digits.
    assert gm.pluscode_shorten('9C3W9QCJ+2VX', -1.217765625, 51.3701125) == 'CJ+2VX'
    assert gm.pluscode_shorten('9C3W9QCJ+2VX', -1.232865625, 51.3701125) == '9QCJ+2VX'
    assert gm.pluscode_recover('CJ+2VX', -1.217765625, 51.3701125) == '9C3W9QCJ+2VX'
    assert gm.pluscode_recover('9QCJ+2VX', -1.217765625, 51.3852125) == '9C3W9QCJ+2VX'
    # Recovery wraps cell edges (R-row); a full code passes through
    # normalized.
    assert gm.pluscode_recover('2222+22', 0.0, 89.6) == 'CFX22222+22'
    assert gm.pluscode_recover('8fvc2222+22', 0, 0) == '8FVC2222+22'
    assert (
        gm.pluscode_shorten('9C3W9QCJ+2VX', reference=-1.217765625, lat=51.3701125)
        == 'CJ+2VX'
    )
    assert (
        gm.pluscode_recover('9QCJ+2VX', reference=-1.217765625, lat=51.3852125)
        == '9C3W9QCJ+2VX'
    )
    bulk = gm.pluscode_polygon(['8FVC2222+22', '62G20000+'])
    assert isinstance(bulk, gm.GeometryArray)
    assert bulk.crs == gm.CRS('OGC:CRS84')
    assert bulk.bounds.tolist() == [
        [8.0, 47.0, 8.000125, 47.000125],
        [-180.0, 0.0, -179.0, 1.0],
    ]
    assert gm.pluscode_shorten(
        ['9C3W9QCJ+2VX', '9C3W9QCJ+2VX'],
        [-1.217765625, -1.232865625],
        51.3701125,
    ) == ['CJ+2VX', '9QCJ+2VX']
    assert gm.pluscode_recover(
        ['9QCJ+2VX', '8fvc2222+22'],
        [-1.217765625, 0.0],
        [51.3852125, 0.0],
    ) == ['9C3W9QCJ+2VX', '8FVC2222+22']
    # validityTests.csv: non-full codes raise ParseError from area/shorten.
    for bad in ['8FWC2345+G', '8FWC2_45+G6', '8FWC2η45+G6', 'WC2345+G6g', '2345+G6']:
        with pytest.raises(gm.ParseError, match='full plus code'):
            gm.pluscode_polygon(bad)
    with pytest.raises(gm.GeometryError, match='padded'):
        gm.pluscode_shorten('7FG49Q00+', 2.775, 20.375)
    with pytest.raises(gm.ParseError, match='short plus code'):
        gm.pluscode_recover('not-a-code', 0, 0)
    with pytest.raises(gm.ParseError, match='short plus code'):
        gm.pluscode_recover('+2VX', -1.217765625, 51.3701125)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_shorten('9C3W9QCJ+2VX', -181.0, 51.37)
    with pytest.raises(gm.InvalidGeometryError):
        gm.pluscode_recover('9QCJ+2VX', -1.2, 91.0)


def test_pluscode_shortening_obeys_the_six_digit_limit() -> None:
    """Open Location Code short codes remove two to six digits: https://github.com/google/open-location-code/blob/main/Documentation/Specification/specification.md."""
    code = '9C3W9QCJ+2VX'
    assert gm.pluscode_shorten(code, -1.217765625, 51.3701125) == 'CJ+2VX'
    assert gm.pluscode_shorten(code, -1.217765625, 52.3701125) == '3W9QCJ+2VX'


def test_pluscode_reference_accepts_crs_aware_points() -> None:
    code = '9C3W9QCJ+2VX'
    point = gm.Point(-1.217765625, 51.3701125, space=gm.Space(crs=4326))
    expected_full = '9C3W9QCJ+2VX'
    expected_short = 'CJ+2VX'

    assert gm.pluscode_shorten(code, point) == expected_short
    assert (
        gm.pluscode_shorten(code, point.to_space(gm.Space(crs=3857, model='planar')))
        == expected_short
    )
    assert gm.pluscode_recover(expected_short, point) == expected_full
    assert (
        gm.pluscode_recover(
            expected_short, point.to_space(gm.Space(crs=3857, model='planar'))
        )
        == expected_full
    )

    assert gm.pluscode_recover(
        ['CJ+2VX', '9QCJ+2VX'],
        point,
    ) == [expected_full, expected_full]

    with pytest.raises(TypeError, match='lat must not be provided'):
        gm.pluscode_shorten(code, point, 51.3701125)


def test_pluscode_scalar_code_broadcasts_over_coordinate_columns() -> None:
    code = '9C3W9QCJ+2VX'
    expected_full = '9C3W9QCJ+2VX'
    expected_short = 'CJ+2VX'
    assert gm.pluscode_shorten(
        code,
        [-1.217765625, -1.232865625],
        [51.3701125, 51.3701125],
    ) == [expected_short, '9QCJ+2VX']
    assert gm.pluscode_recover(
        expected_short,
        [-1.217765625, -1.217765625],
        [51.3701125, 51.3701125],
    ) == [expected_full, expected_full]

    with pytest.raises(gm.InvalidGeometryError, match='same length'):
        gm.pluscode_shorten(code, [-1.217765625, -1.232865625], [51.3701125])


def test_osm_shortlink_round_trips() -> None:
    code = gm.osm_shortlink_encode(13.365, 52.5077, zoom=17)
    assert code == '0MbEUxVoG-'
    lon, lat, zoom = gm.osm_shortlink_location(code)
    assert (round(lon, 4), round(lat, 4), zoom) == (
        13.365,
        52.5077,
        17,
    )
    # The legacy '@' spelling decodes like '~'; '-' pads partial zooms.
    tilde = gm.osm_shortlink_encode(-1.2, 51.75, zoom=16)
    assert gm.osm_shortlink_location(tilde.replace('~', '@')) == (
        gm.osm_shortlink_location(tilde)
    )
    for zoom in [0, 3, 8, 16, 22]:
        trip_lon, trip_lat, trip_zoom = gm.osm_shortlink_location(
            gm.osm_shortlink_encode(-73.99, 40.73, zoom=zoom)
        )
        assert trip_zoom == zoom
        # One quadtile at this zoom bounds the round-trip error.
        cell = 360.0 / 2 ** (zoom + 8)
        assert trip_lon == pytest.approx(-73.99, abs=cell)
        assert trip_lat == pytest.approx(40.73, abs=cell)
    assert gm.osm_shortlink_encode(180.0, 0.0, zoom=17) == (
        gm.osm_shortlink_encode(-180.0, 0.0, zoom=17)
    )
    assert len(gm.osm_shortlink_encode(0.0, 0.0, zoom=22)) == 10
    # Point inputs and gates.
    assert gm.osm_shortlink_encode(
        gm.Point(13.365, 52.5077, space=gm.Space(crs=4326))
    ) == (gm.osm_shortlink_encode(13.365, 52.5077))
    codes = [
        gm.osm_shortlink_encode(13.365, 52.5077, zoom=17),
        gm.osm_shortlink_encode(-73.99, 40.73, zoom=8),
    ]
    lons, lats, zooms = gm.osm_shortlink_location(codes)
    assert isinstance(lons, np.ndarray)
    assert isinstance(lats, np.ndarray)
    assert isinstance(zooms, np.ndarray)
    np.testing.assert_array_equal(zooms, [17, 8])
    np.testing.assert_allclose(lons, [13.365, -73.99], atol=0.01)
    np.testing.assert_allclose(lats, [52.5077, 40.73], atol=0.01)
    with pytest.raises(gm.GeometryError, match='between 0 and 22'):
        gm.osm_shortlink_encode(0, 0, zoom=23)
    with pytest.raises(gm.ParseError, match='invalid OSM shortlink'):
        gm.osm_shortlink_location('ab!cd')
    # Non-ASCII must be rejected — never truncated to a low-byte alphabet digit.
    with pytest.raises(gm.ParseError, match='invalid OSM shortlink character'):
        gm.osm_shortlink_location('ŁŁŁŁ')
    with pytest.raises(gm.ParseError, match='empty'):
        gm.osm_shortlink_location('---')
    # A code too short to name a real zoom level is rejected, not returned
    # as an invalid negative zoom.
    with pytest.raises(gm.ParseError, match='too short'):
        gm.osm_shortlink_location('A')
    with pytest.raises(gm.ParseError, match='too long'):
        gm.osm_shortlink_location('A' * 11)
    with pytest.raises(gm.ParseError, match='invalid OSM shortlink character'):
        gm.osm_shortlink_location('A' * 11 + '!')
    assert isinstance(zoom, int)


def test_osm_shortlink_normalizes_admitted_pole_neighborhoods() -> None:
    for pole, away_from_equator in ((90.0, math.inf), (-90.0, -math.inf)):
        hemisphere = math.copysign(1.0, pole)
        for latitude in (
            pole,
            math.nextafter(pole, 0.0),
            math.nextafter(pole, away_from_equator),
            hemisphere * 89.999_999_999_9,
            hemisphere * 89.999_999,
            hemisphere * 89.99,
        ):
            code = gm.osm_shortlink_encode(
                gm.Point(10.0, latitude, space=gm.Space(crs=4326))
            )
            assert math.copysign(1.0, gm.osm_shortlink_location(code)[1]) == hemisphere
    north = gm.osm_shortlink_encode(0.0, 90.0)
    south = gm.osm_shortlink_encode(0.0, -90.0)
    assert north != south
    assert gm.osm_shortlink_encode(0.0, math.nextafter(90.0, math.inf)) == north
    assert gm.osm_shortlink_encode(0.0, 90.000_000_000_000_5) == north
    assert gm.osm_shortlink_encode([0.0, 0.0], [90.0, 90.000_000_000_000_5]) == [
        north,
        north,
    ]
    pole = gm.Point(0.0, 90.0, space=gm.Space(crs=4326))
    assert gm.osm_shortlink_encode(pole) == north
    assert (
        gm.osm_shortlink_encode(pole.to_space(gm.Space(crs=3995, model='planar')))
        == north
    )


def test_geocode_encoders_broadcast_coordinate_lanes_and_propagate_missing() -> None:
    lons = [8.628, 13.365]
    lats = [47.366, 52.5077]
    assert gm.pluscode_encode(lons, lats) == [
        gm.pluscode_encode(lon, lat) for lon, lat in zip(lons, lats, strict=True)
    ]
    assert gm.osm_shortlink_encode(lons, lats, zoom=17) == [
        gm.osm_shortlink_encode(lon, lat, zoom=17)
        for lon, lat in zip(lons, lats, strict=True)
    ]

    points = gm.GeometryArray([gm.Point(8.628, 47.366, space=gm.Space(crs=4326)), None])
    assert gm.pluscode_encode(points) == ['8FVC9J8H+C6', None]
    assert gm.osm_shortlink_encode(points) == [
        gm.osm_shortlink_encode(points[0]),
        None,
    ]

    projected = gm.GeometryArray([
        gm.Point(8.628, 47.366, space=gm.Space(crs=4326)).to_space(
            gm.Space(crs=3857, model='planar')
        ),
        None,
    ])
    assert gm.pluscode_encode(projected) == ['8FVC9J8H+C6', None]

    polygons = gm.pluscode_polygon(code for code in ['8FVC2222+22', '62G20000+'])
    assert all(isinstance(polygon, gm.Polygon) for polygon in polygons)

    with pytest.raises(gm.GeometryTypeError, match='Point'):
        gm.pluscode_encode(gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)))
    with pytest.raises(gm.GeometryTypeError, match='Point'):
        gm.osm_shortlink_encode(gm.box(0, 0, 1, 1, space=gm.Space(crs=4326)))


def test_geocode_decoders_preserve_nullable_code_rows() -> None:
    point = gm.Point(2.0, 48.0, space=gm.Space(crs=4326))
    full_code = gm.pluscode_encode(point)
    polygons = gm.pluscode_polygon([full_code, None])
    assert polygons.to_wkt() == [gm.pluscode_polygon(full_code).to_wkt(), None]

    short_code = '9C3W9QCJ+2VX'
    reference_lon = -1.217765625
    reference_lat = 51.3701125
    shortened = gm.pluscode_shorten([short_code, None], reference_lon, reference_lat)
    recovered = gm.pluscode_recover(['CJ+2VX', None], reference_lon, reference_lat)
    assert shortened == ['CJ+2VX', None]
    assert recovered == [short_code, None]

    code = gm.osm_shortlink_encode(point)
    lon, lat, zoom = gm.osm_shortlink_location([code, None])
    scalar_lon, scalar_lat, scalar_zoom = gm.osm_shortlink_location(code)
    assert lon.dtype == lat.dtype == np.dtype(np.float64)
    assert zoom.dtype == np.dtype(np.int64)
    assert lon[0] == scalar_lon and lat[0] == scalar_lat
    assert zoom.tolist() == [scalar_zoom, -1]
    assert np.isnan(lon[1]) and np.isnan(lat[1])


@pytest.mark.parametrize(
    'encoder',
    [
        pytest.param(gm.pluscode_encode, id='pluscode'),
        pytest.param(gm.osm_shortlink_encode, id='osm-shortlink'),
    ],
)
def test_projected_nullable_geocode_failure_keeps_gathered_logical_row(
    encoder: Callable[..., object],
) -> None:
    source = gm.GeometryArray([
        None,
        gm.Point(500000.0, 0.0, space=gm.Space(crs=32660)),
        None,
        gm.Point(1e300, 1e300, space=gm.Space(crs=32660)),
    ])
    selected = source[[1, 0, 3, 2]]

    assert selected.is_missing.tolist() == [False, True, False, True]
    assert isinstance(encoder(selected[0]), str)
    with pytest.raises(gm.TransformError, match='transverse Mercator domain') as error:
        encoder(selected)
    assert error.value.__notes__ == ['while processing array element 2']


@pytest.mark.parametrize(
    'encoder',
    [
        pytest.param(gm.pluscode_encode, id='pluscode'),
        pytest.param(gm.osm_shortlink_encode, id='osm-shortlink'),
    ],
)
def test_projected_gathered_geocode_failure_keeps_logical_row(
    encoder: Callable[..., object],
) -> None:
    source = gm.GeometryArray([
        gm.Point(1e300, 1e300, space=gm.Space(crs=32660)),
        gm.Point(500000.0, 0.0, space=gm.Space(crs=32660)),
        gm.Point(500000.0, 0.0, space=gm.Space(crs=32660)),
    ])
    selected = source[[1, 2, 0]]

    assert selected.is_missing.tolist() == [False, False, False]
    assert isinstance(encoder(selected[0]), str)
    with pytest.raises(gm.TransformError, match='transverse Mercator domain') as error:
        encoder(selected)
    assert error.value.__notes__ == ['while processing array element 2']


@pytest.mark.parametrize('encoder', [gm.pluscode_encode, gm.osm_shortlink_encode])
def test_geocentric_geocoding_retains_height_and_missing_positions(encoder) -> None:
    space = gm.Space(crs=4978)
    x, z = 4_517_590.878_848_932, 4_487_348.408_865_919
    point = gm.Point(x, 0, z=z, space=space)
    lon, lat, _ = gm.crs_transform(4978, 4326, x, 0, z)
    assert lat == pytest.approx(45)
    expected = encoder(lon, lat)
    assert encoder(point) == expected
    assert encoder(gm.GeometryArray([point])) == [expected]
    assert encoder(gm.GeometryArray([None, point])[[1, 0, 1]]) == [
        expected,
        None,
        expected,
    ]
    missing_z = gm.Point(x, 0, space=space)
    with pytest.raises(gm.TransformError, match='present physical Z') as error:
        encoder(gm.GeometryArray([None, missing_z]))
    assert error.value.__notes__ == ['while processing array element 1']
