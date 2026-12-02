"""PostGIS curve and surface kinds: exact interchange, arc measurements, and explicit linearization."""

import itertools
import json
import math
import pickle
import struct
from pathlib import Path

import gometry as gm
import pytest

# Every kind PostGIS stores beyond the simple features, with Z/M, holes, nesting and EMPTY.
CASES = (
    ('CircularString', 'CIRCULARSTRING (0 0, 1 1, 2 0)'),
    ('CircularString', 'CIRCULARSTRING ZM (0 0 1 5, 1 1 2 6, 2 0 3 7)'),
    ('CircularString', 'CIRCULARSTRING M (0 0 1, 1 1 2, 2 0 3)'),
    ('CircularString', 'CIRCULARSTRING EMPTY'),
    ('CompoundCurve', 'COMPOUNDCURVE (CIRCULARSTRING (0 0, 1 1, 2 0), (2 0, 3 0))'),
    (
        'CurvePolygon',
        'CURVEPOLYGON (CIRCULARSTRING (-3 0, 0 3, 3 0, 0 -3, -3 0), (0 0, 1 0, 1 1, 0 0))',
    ),
    ('MultiCurve', 'MULTICURVE ((0 0, 1 1), CIRCULARSTRING (0 0, 1 1, 2 0))'),
    (
        'MultiSurface',
        'MULTISURFACE (CURVEPOLYGON (CIRCULARSTRING (0 0, 1 1, 2 0, 1 -1, 0 0)), '
        '((5 5, 6 5, 6 6, 5 5)))',
    ),
    (
        'PolyhedralSurface',
        'POLYHEDRALSURFACE Z (((0 0 0, 0 1 0, 1 1 0, 0 0 0)), ((0 0 0, 1 0 0, 1 1 0, 0 0 0)))',
    ),
    ('TIN', 'TIN Z (((0 0 0, 0 1 0, 1 1 0, 0 0 0)), ((0 0 0, 1 0 0, 1 1 0, 0 0 0)))'),
    ('TIN', 'TIN EMPTY'),
    ('Triangle', 'TRIANGLE ((0 0, 0 1, 1 1, 0 0))'),
    (
        'GeometryCollection',
        'GEOMETRYCOLLECTION (POINT (1 1), CIRCULARSTRING (0 0, 1 1, 2 0))',
    ),
)
LINEARIZED = {
    'CircularString': 'LineString',
    'CompoundCurve': 'LineString',
    'CurvePolygon': 'Polygon',
    'MultiCurve': 'MultiLineString',
    'MultiSurface': 'MultiPolygon',
    'PolyhedralSurface': 'MultiPolygon',
    'TIN': 'MultiPolygon',
    'Triangle': 'Polygon',
    'GeometryCollection': 'GeometryCollection',
}
PROJECTED = gm.Space(crs=3857, model='planar')


def _values() -> list[gm.Geometry]:
    return [gm.from_wkt(text) for _, text in CASES]


@pytest.mark.parametrize(('kind', 'text'), CASES)
def test_every_kind_round_trips_exactly(kind: str, text: str) -> None:
    value = gm.from_wkt(text)
    assert type(value).__name__ == kind
    wkb = value.to_wkb()
    assert gm.from_wkb(wkb).to_wkb() == wkb
    assert gm.from_wkt(value.to_wkt()) == value
    assert pickle.loads(pickle.dumps(value)) == value
    # An SRID survives extended WKB in a projected frame.
    framed = value.with_space(PROJECTED)
    restored = gm.from_wkb(framed.to_wkb(srid='auto'))
    assert restored == framed
    assert restored.crs == gm.CRS('EPSG:3857')


def test_arrow_carries_curves_as_wkb_and_restores_their_types() -> None:
    values = _values()
    exported = gm.GeometryArray(values).to_arrow()
    restored = gm.from_arrow(exported)
    assert [type(value).__name__ for value in restored] == [kind for kind, _ in CASES]
    assert [value.to_wkb() for value in restored] == [
        value.to_wkb() for value in values
    ]


def test_arrow_wkb_rejects_nonplanar_curves_before_admitting_rows() -> None:
    pa = pytest.importorskip('pyarrow')
    arc = gm.from_wkt('CIRCULARSTRING (0 0, 1 1, 2 0)')
    nested = gm.from_wkt('GEOMETRYCOLLECTION (CIRCULARSTRING M EMPTY)')
    point = gm.Point(1, 2)
    packed = pa.array([point.to_wkb(), None])
    mixed = pa.array([packed[0].as_py(), None, nested.to_wkb()]).slice(1)
    for data in (pa.array([arc.to_wkb()]), mixed):
        with pytest.raises(
            gm.InvalidGeometryError, match='CircularString requires a planar Space'
        ):
            gm.from_arrow(data, crs=4326, model='chart')

    field = pa.field(
        'shape',
        pa.binary(),
        metadata={
            b'ARROW:extension:name': b'geoarrow.wkb',
            b'ARROW:extension:metadata': b'{"edges":"spherical","crs":"EPSG:4326"}',
        },
    )
    for interior in (None, 'smaller'):
        curved = pa.Table.from_arrays([mixed], schema=pa.schema([field]))
        with pytest.raises(
            gm.InvalidGeometryError, match='CircularString requires a planar Space'
        ):
            gm.from_arrow(curved, interior=interior)
    simple = pa.Table.from_arrays([packed], schema=pa.schema([field]))
    restored = gm.from_arrow(simple).geometries
    assert restored.space == gm.Space(crs=4326, model='spherical')
    assert restored.to_wkb() == [point.to_wkb(), None]
    assert gm.from_arrow(mixed, crs=4326, model='planar').to_wkb() == mixed.to_pylist()


def test_geoparquet_rejects_curves_even_when_the_kind_inventory_is_unknown(
    tmp_path: Path,
) -> None:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')
    space = gm.Space(crs=3857)
    shapes = gm.GeometryArray([
        gm.Point(1, 2, space=space),
        None,
        gm.from_wkt('GEOMETRYCOLLECTION (CIRCULARSTRING EMPTY)').with_space(space),
    ])
    column = shapes.to_arrow(encoding='wkb')
    geo = {
        'version': '1.1.0',
        'primary_column': 'shape',
        'columns': {'shape': {'encoding': 'WKB', 'geometry_types': [], 'crs': None}},
    }
    legacy = pa.table({'shape': column.storage}).replace_schema_metadata({
        b'geo': json.dumps(geo).encode()
    })
    native = pa.table({'shape': column})
    for name, table in [('legacy', legacy), ('native', native)]:
        path = tmp_path / f'{name}.parquet'
        pq.write_table(table, path, row_group_size=2)
        assert (
            gm.from_geoparquet(path, row_groups=[0]).geometries.to_wkb()
            == shapes[:2].to_wkb()
        )
        with pytest.raises(
            gm.GeometryTypeError, match=r'GeoParquet.*CircularString.*linearize\(\)'
        ):
            gm.from_geoparquet(path)


def test_iso_and_extended_type_codes_decode() -> None:
    ring = struct.pack('<I', 4) + struct.pack(
        '<12d', 0, 0, 0, 0, 1, 1, 1, 1, 0, 0, 0, 0
    )
    iso_triangle_z = struct.pack('<BII', 1, 1017, 1) + ring
    ewkb_triangle_z = struct.pack('<BII', 1, 0x8000_0000 | 17, 1) + ring
    iso_tin_z = struct.pack('<BII', 1, 1016, 1) + iso_triangle_z
    for payload, kind in (
        (iso_triangle_z, 'Triangle'),
        (ewkb_triangle_z, 'Triangle'),
        (iso_tin_z, 'TIN'),
    ):
        value = gm.from_wkb(payload)
        assert type(value).__name__ == kind
        assert value.has_z
    arc = struct.pack('<BII', 1, 8, 3) + struct.pack('<6d', 0, 0, 1, 1, 2, 0)
    assert gm.from_wkb(arc) == gm.CircularString([(0, 0), (1, 1), (2, 0)])


def test_measurements_follow_the_true_arcs() -> None:
    half = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    assert half.length == pytest.approx(math.pi, rel=1e-15)
    centroid = half.centroid()
    assert (centroid.x, centroid.y) == pytest.approx((1, 2 / math.pi), rel=1e-15)
    # The arc bulges beyond its control points: its apex (0, 5) is not one of them.
    over_the_top = gm.CircularString([(5, 0), (3, 4), (-5, 0)])
    assert over_the_top.bounds == pytest.approx((-5, 0, 5, 5))
    assert over_the_top.length == pytest.approx(5 * math.pi, rel=1e-15)
    holed = gm.from_wkt(CASES[5][1])
    assert holed.area == pytest.approx(9 * math.pi - 0.5, rel=1e-15)
    road = gm.CompoundCurve([half, [(2, 0), (4, 0)]])
    assert road.length == pytest.approx(math.pi + 2, rel=1e-15)
    # A closed arc ring: down, right, up and back is counterclockwise.
    ring = gm.CircularString([(0, 0), (1, -1), (2, 0), (1, 1), (0, 0)])
    assert ring.is_ccw
    assert not ring.reverse().is_ccw
    full = gm.CurvePolygon(gm.CircularString([(-1, 0), (1, 0), (-1, 0)]))
    assert full.area == pytest.approx(math.pi, rel=1e-15)
    assert gm.Triangle([(0, 0), (4, 0), (0, 3)]).area == 6.0


def test_linearize_returns_the_simple_feature_counterpart() -> None:
    for value in _values():
        line = value.linearize()
        assert type(line).__name__ == LINEARIZED[type(value).__name__]
        assert line.space == value.space
        assert line.coordinate_axes == value.coordinate_axes
    half = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    # The PostGIS default: 32 chords per quarter circle.
    assert len(half.linearize().coords) == 65
    assert half.linearize(quadrant_segments=1).to_wkt() == 'LINESTRING (0 0, 1 1, 2 0)'
    deviation = 0.01
    coords = half.linearize(max_deviation=deviation).coords
    for (x0, y0), (x1, y1) in itertools.pairwise(coords):
        # Each chord's midpoint is its farthest point from the arc of radius 1 about (1, 0).
        sag = 1 - math.hypot((x0 + x1) / 2 - 1, (y0 + y1) / 2)
        assert 0 <= sag <= deviation
    with pytest.raises(gm.GeometryError, match='not both'):
        half.linearize(quadrant_segments=2, max_deviation=0.1)
    with pytest.raises(
        gm.GeometryError, match='quadrant_segments must be a positive integer'
    ):
        half.linearize(quadrant_segments=0)
    with pytest.raises(
        gm.GeometryError, match='max_deviation must be a positive finite distance'
    ):
        half.linearize(max_deviation=-1.0)


def test_similarity_transforms_keep_arcs_circular() -> None:
    half = gm.CircularString([(0, 0), (1, 1), (2, 0)])
    assert isinstance(half.rotate(90), gm.CircularString)
    assert half.translate(3, 4).length == pytest.approx(math.pi, rel=1e-15)
    assert half.scale(2, 2).length == pytest.approx(2 * math.pi, rel=1e-15)
    with pytest.raises(gm.GeometryTypeError, match='ellipses'):
        half.scale(2, 1)
    # Straight-edged surfaces take any affine transform.
    tin = gm.TIN([[(0, 0), (1, 0), (1, 1)]])
    assert tin.scale(2, 1).area == pytest.approx(1.0)


def test_curves_and_surfaces_need_a_planar_space() -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    with pytest.raises(gm.InvalidGeometryError, match='planar Space'):
        gm.CircularString([(0, 0), (1, 1), (2, 0)], space=spherical)
    with pytest.raises(gm.InvalidGeometryError, match='planar Space'):
        gm.from_wkt('TIN (((0 0, 0 1, 1 1, 0 0)))', crs=4326, model='spherical')


def test_geodesic_measurement_names_the_cartesian_call() -> None:
    geographic = gm.CircularString(
        [(0, 0), (1, 1), (2, 0)], space=gm.Space(crs=4326, model='planar')
    )
    with pytest.raises(
        gm.GeometryTypeError, match=r"gm\.length\(geom, metric='cartesian'\)"
    ):
        _ = geographic.length
    with pytest.raises(gm.GeometryTypeError, match=r"centroid\(metric='cartesian'\)"):
        geographic.centroid()
    assert gm.length(geographic, metric='cartesian') == pytest.approx(
        math.pi, rel=1e-15
    )
    assert geographic.centroid(metric='cartesian').x == pytest.approx(1.0)


def test_simple_feature_operations_name_linearize() -> None:
    probe = gm.Point(1, 0.5)
    operations = {
        'buffer': lambda g: g.buffer(1),
        'simplify': lambda g: g.simplify(0.1),
        'convex_hull': lambda g: g.convex_hull(),
        'is_valid': lambda g: g.is_valid,
        'repair': lambda g: g.make_valid(),
        'to_space': lambda g: g.to_space(gm.Space(crs=3857, model='planar')),
        'intersects': lambda g: gm.intersects(g, probe),
        'distance': lambda g: gm.distance(g, probe),
        'union': lambda g: gm.union(g, probe),
        'geojson': lambda g: g.__geo_interface__,
    }
    for value in _values():
        if value.is_empty or isinstance(value, gm.GeometryCollection):
            continue
        for name, operation in operations.items():
            with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
                operation(value)
            # The linearized value takes the same operation.
            if name not in {'to_space', 'geojson'}:
                operation(value.linearize())


def test_constructors_report_the_broken_rule() -> None:
    with pytest.raises(
        gm.InvalidGeometryError, match='odd number of at least 3 points, got 2'
    ):
        gm.CircularString([(0, 0), (1, 1)])
    with pytest.raises(
        gm.InvalidGeometryError, match='start where the previous one ends'
    ):
        gm.CompoundCurve([[(0, 0), (1, 0)], [(5, 5), (6, 6)]])
    with pytest.raises(gm.InvalidGeometryError, match='rings must be closed'):
        gm.CurvePolygon(gm.CircularString([(0, 0), (1, 1), (2, 0)]))
    with pytest.raises(
        gm.InvalidGeometryError, match='Triangle requires 3 vertices, got 4'
    ):
        gm.Triangle([(0, 0), (1, 0), (1, 1), (0, 1)])
    with pytest.raises(gm.InvalidGeometryError, match='cannot contain Point'):
        gm.MultiCurve([gm.Point(0, 0)])
    assert gm.TIN([[(0, 0), (1, 0), (1, 1), (0, 0)]]) == gm.TIN([
        [(0, 0), (1, 0), (1, 1)]
    ])


def test_svg_draws_true_arcs() -> None:
    svg = gm.CircularString([(0, 0), (1, 1), (2, 0)])._repr_svg_()
    assert ' A' in svg or '"A' in svg


def test_exact_envelope_includes_arc_extrema_and_preserves_nulls() -> None:
    curve = gm.CircularString([(5, 0), (3, 4), (-5, 0)], space=PROJECTED)
    group = gm.GeometryCollection([curve])
    empty = gm.CircularString(space=PROJECTED)
    for value, box in zip(
        (curve, group, empty),
        gm.GeometryArray([curve, group, empty]).envelope(),
        strict=True,
    ):
        assert box == value.envelope()
        assert box.bounds == value.bounds
        assert box.space == PROJECTED
    assert curve.envelope().bounds == (-5, 0, 5, 5)
    assert gm.GeometryArray([curve, None]).envelope()[1] is None


def test_linearized_sections_keep_measure_jumps_and_shallow_rings() -> None:
    road = gm.from_wkt('COMPOUNDCURVE M ((0 0 0,1 0 1),(1 0 5,2 0 6))')
    assert road.linearize().to_wkt() == 'LINESTRING M (0 0 0, 1 0 1, 1 0 5, 2 0 6)'
    parcel = gm.from_wkt(
        'CURVEPOLYGON (COMPOUNDCURVE(CIRCULARSTRING(0 0,1 0.1,2 0),(2 0,0 0)))'
    )
    assert parcel.linearize(quadrant_segments=1).area == pytest.approx(0.1)
    # An unrepresentable subdivision count must reach the output limit, not become one chord.
    with pytest.raises(gm.ResourceLimitError, match='max_deviation'):
        gm.CircularString([(10, 0), (0, 10), (-10, 0)]).linearize(max_deviation=5e-324)


def test_surface_closure_counts_hole_boundaries_and_accepts_signed_zero() -> None:
    sides = ',((0 0 0,0 0 4,4 0 0,0 0 0)),((0 0 0,0 4 0,0 0 4,0 0 0)),((4 0 0,0 0 4,0 4 0,4 0 0))'
    base = '(-0 0 0,4 0 0,0 4 0,-0 0 0)'
    assert gm.from_wkt('POLYHEDRALSURFACE Z ((' + base + ')' + sides + ')').is_closed
    hole = '(1 1 0,1.5 1 0,1 1.5 0,1 1 0)'
    assert not gm.from_wkt(
        'POLYHEDRALSURFACE Z ((' + base + ',' + hole + ')' + sides + ')'
    ).is_closed


@pytest.mark.parametrize(
    'wkt',
    [
        'TIN (((0 0,1 0,0 0,0 0)))',
        'POLYHEDRALSURFACE (((0 0,1 0,2 0,1 0,0 0)))',
        'POLYHEDRALSURFACE (((0 0,1 0,0 1,0 0),(0 0,1 0,0 1,0 0)))',
    ],
)
def test_a_single_patch_cannot_close_its_own_edges(wkt: str) -> None:
    assert not gm.from_wkt(wkt).is_closed


def test_ordinate_open_ring_linearizes_to_roundtrippable_polygon() -> None:
    ring = gm.from_wkt('CURVEPOLYGON M (CIRCULARSTRING M (0 0 1,1 1 2,0 0 3))')
    simple = ring.linearize(quadrant_segments=1)
    assert gm.from_wkb(simple.to_wkb()) == simple
    assert simple.to_wkt().endswith('0 0 3, 0 0 1))')


def test_linearized_rings_preserve_ordinate_seams_and_signed_zero() -> None:
    polygon = gm.from_wkt(
        'CURVEPOLYGON ZM ('
        'COMPOUNDCURVE ZM (CIRCULARSTRING ZM (0 0 1 11, 2 0 2 12, 4 0 3 13), '
        '(4 0 5 15, 4 4 6 16, 0 4 7 17, -0 0 8 18)), '
        '(1 1 0 -0, 1 2 0 20, 2 1 0 21, 1 1 0 0))'
    )
    expected = gm.from_wkt(
        'POLYGON ZM ((0 0 1 11, 2 0 2 12, 4 0 3 13, 4 0 5 15, 4 4 6 16, '
        '0 4 7 17, -0 0 8 18, 0 0 1 11), (1 1 0 -0, 1 2 0 20, 2 1 0 21, 1 1 0 0))'
    )
    assert polygon.linearize(quadrant_segments=1).to_wkb() == expected.to_wkb()


@pytest.mark.parametrize(
    ('ring', 'count'),
    [
        ('(0 0, 0 0)', 2),
        ('CIRCULARSTRING (0 0, 0 0, 0 0)', 3),
    ],
)
def test_linearize_reports_short_ring_not_bad_closure(ring: str, count: int) -> None:
    polygon = gm.from_wkt(f'CURVEPOLYGON ({ring})')
    with pytest.raises(
        gm.InvalidGeometryError,
        match=rf'four including the closing coordinate; got {count}',
    ):
        polygon.linearize(quadrant_segments=1)


def test_closed_three_point_full_circle_draws_a_valid_ring() -> None:
    circle = gm.from_wkt('CURVEPOLYGON (CIRCULARSTRING (-1 0, 1 0, -1 0))')
    polygon = circle.linearize(quadrant_segments=1)
    assert len(polygon.exterior.coords) == 5
    assert polygon.area == pytest.approx(2)


def test_simple_feature_files_require_explicit_curve_conversion(tmp_path: Path) -> None:
    pytest.importorskip('pyarrow.parquet')
    array = gm.GeometryArray([
        gm.GeometryCollection([gm.from_wkt('CIRCULARSTRING (0 0,1 1,2 0)')]),
        None,
    ])
    target = tmp_path / 'routes.parquet'
    for encoding in ('wkb', 'geometry', 'geoarrow'):
        with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
            gm.Features(array).to_geoparquet(target, encoding=encoding)
        assert not target.exists()
    array.linearize().to_geoparquet(target)
    assert gm.from_geoparquet(target).geometries[0] == array[0].linearize()


def test_dataframe_exchange_preserves_native_or_requires_conversion() -> None:
    pytest.importorskip('polars')
    array = gm.GeometryArray([
        gm.from_wkt('CIRCULARSTRING ZM (0 0 0 0,1 1 2 3,2 0 4 5)').with_space(
            PROJECTED
        ),
        None,
    ])
    assert gm.from_polars(array.to_polars())[0] == array[0]
    for export in (array.to_geopandas, lambda: gm.to_geopandas(array)):
        with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
            export()


def test_pandas_preserves_curves_geopandas_accepts_the_explicit_drawing() -> None:
    pytest.importorskip('geopandas')
    arr = gm.GeometryArray([
        gm.CircularString([(0, 0), (1, 1), (2, 0)], space=PROJECTED),
        None,
    ])
    assert gm.from_pandas(arr.to_pandas())[0] == arr[0]
    with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
        gm.to_geopandas(gm.Features(arr))
    drawing = arr.linearize()
    restored = gm.from_geopandas(drawing.to_geopandas())
    assert restored[0] == drawing[0]
    assert restored[1] is None


@pytest.mark.parametrize('model', ['chart', 'spherical'])
def test_empty_curves_need_a_planar_target(model: str) -> None:
    arc = gm.from_wkt('CIRCULARSTRING M EMPTY')
    for value in (arc, gm.GeometryArray([None, arc])):
        with pytest.raises(gm.GeometryTypeError, match=r'linearize\(\)'):
            value.to_space(gm.Space(crs=4326, model=model))
    assert arc.to_space(PROJECTED).to_wkt() == 'CIRCULARSTRING M EMPTY'
    assert gm.LineString().to_space(gm.Space(crs=4326, model=model)).is_empty


def test_changing_axes_preserves_typed_empty_members() -> None:
    curve = gm.from_wkt('MULTICURVE (EMPTY, CIRCULARSTRING (0 0,1 1,2 0))')
    expected = gm.from_wkt('MULTICURVE Z (EMPTY, CIRCULARSTRING Z (0 0 4,1 1 4,2 0 4))')
    assert curve.force_3d(4).to_wkb() == expected.to_wkb()
    array = gm.GeometryArray([None, curve])
    assert array.force_3d(4)[1].to_wkb() == expected.to_wkb()
    measured = array.with_coordinates(m=[3, 5, 7])
    assert measured[0] is None
    assert (
        measured[1].to_wkb()
        == gm.from_wkt(
            'MULTICURVE M (EMPTY, CIRCULARSTRING M (0 0 3,1 1 5,2 0 7))'
        ).to_wkb()
    )
    empty = gm.from_wkt('MULTICURVE (EMPTY)')
    assert empty.force_3d(4).to_wkb() == gm.from_wkt('MULTICURVE Z (EMPTY)').to_wkb()
