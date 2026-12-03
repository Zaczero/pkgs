"""Coverage tiles keep feature ownership and shared grid events."""

import math

import gometry as gm
import pytest


def test_coverage_preparation_routes_shared_border_jointly() -> None:
    geometries = gm.GeometryArray([
        gm.from_wkt('POLYGON ((0 8,8 8,8 4,0 8))'),
        gm.from_wkt('POLYGON ((0 8,8 4,0 4,0 8),(3 6.4,3 5.5,4 5.5,3 6.4))'),
    ])
    assert gm.coverage_is_valid(geometries)
    features = gm.Features(
        geometries, properties=[{'owner': 'a'}, {'owner': 'b'}], ids=[0, 1]
    )
    source = gm.MVTSource(
        features, target_space=gm.Space(), coverage=True, extent=8, buffer=0
    )
    frame = gm.TileBounds((0, 0, 8, 8))
    layer = gm.mvt_prepare(source, frame=frame)
    assert layer.features.ids == (0, 1)
    assert layer.features.column('owner')[:] == ('a', 'b')
    assert gm.union_all(layer.features.geometries).area == 31.5
    assert (
        gm.intersection(layer.features.geometries[0], layer.features.geometries[1]).area
        == 0
    )


def test_geographic_coverage_conversion_keeps_one_nonlinear_shared_border() -> None:
    space = gm.Space(crs=4326, model='chart')
    geometries = gm.GeometryArray([
        gm.Polygon([(0, 40), (8, 40), (8, 60), (0, 40)], space=space),
        gm.Polygon([(0, 40), (8, 60), (0, 60), (0, 40)], space=space),
    ])
    assert gm.coverage_is_valid(geometries)
    source = gm.MVTSource(
        gm.Features(geometries, ids=[3, 7]), coverage=True, extent=256, buffer=0
    )
    radius = 6_378_137
    frame = gm.TileBounds(
        (
            0,
            radius * math.asinh(math.tan(math.radians(40))),
            radius * math.radians(8),
            radius * math.asinh(math.tan(math.radians(60))),
        ),
        space=gm.Space(crs=3857, model='planar'),
    )
    layer = gm.mvt_prepare(source, frame=frame)
    assert layer.features.ids == (3, 7)
    assert gm.coverage_is_valid(layer.features.geometries)
    assert gm.union_all(layer.features.geometries).area == 256 * 256


def test_disconnected_mixed_coverage_keeps_each_shared_meridian() -> None:
    sphere = gm.Space(crs='OGC:CRS84', model='spherical')
    chart = gm.Space(crs='OGC:CRS84', model='chart')
    plane = gm.Space(crs='OGC:CRS84', model='planar')

    def parcel(x: float, space: gm.Space) -> gm.Geometry:
        return gm.Polygon([(x, 0), (x + 1, 0), (x + 1, 30), (x, 30)], space=space)

    # The spherical owner is west of the first shared border and east of the second.
    spheres = gm.Features([parcel(0, sphere), parcel(5, sphere)], ids=[1, 4])
    charts = gm.Features([parcel(1, chart), parcel(4, chart)], ids=[2, 3])
    frame = gm.TileBounds((-1, 10, 7, 20), space=plane)
    for batches, ids in [
        ((spheres, charts), (1, 4, 2, 3)),
        ((charts, spheres), (2, 3, 1, 4)),
    ]:
        source = gm.MVTSource(
            batches, target_space=plane, coverage=True, extent=256, buffer=0
        )
        decoded = gm.from_mvt(
            gm.to_mvt(source, layer='parcels', frame=frame), layer='parcels'
        ).features
        assert decoded.ids == ids
        assert gm.coverage_is_valid(decoded.geometries)
        left = {1: 32, 2: 64, 3: 160, 4: 192}
        for ident, shape in zip(ids, decoded.geometries, strict=True):
            assert shape.bounds == (left[ident], 0, left[ident] + 32, 256)
            assert shape.area == 32 * 256

    # One genuine shared edge does not legitimize an overlap in the other pair.
    bad = gm.Features([
        parcel(1, chart),
        gm.Polygon([(4.75, 5), (5.25, 5), (5.25, 25), (4.75, 25)], space=chart),
    ])
    for batches in [(spheres, bad), (bad, spheres)]:
        with pytest.raises(gm.InvalidGeometryError):
            gm.MVTSource(batches, target_space=plane, coverage=True)


def test_cross_space_coverage_keeps_row_alignment_through_policy_changes() -> None:
    source_space = gm.Space(crs=4326, model='chart')
    target = gm.Space(crs=3857)
    projected = gm.Point(1, 1, space=source_space).to_space(target)
    batches = [
        gm.Features(
            [
                None,
                gm.box(-projected.x, 0, 0, projected.y, space=target),
                gm.Polygon([], space=target),
            ],
            properties=[{'left': 'missing'}, {'left': 'west'}, {'left': 'empty'}],
            ids=[2, 0, 13],
        ),
        gm.Features(
            [
                gm.Polygon([], space=source_space),
                gm.box(0, 0, 1, 1, space=source_space),
                None,
            ],
            properties=[{'right': 'empty'}, {'right': 'east'}, {'right': 'missing'}],
            ids=[17, 19, 23],
        ),
    ]
    source = gm.MVTSource(iter(batches), coverage=True, extent=256, buffer=0)
    frame = gm.TileBounds(
        (-projected.x, 0, projected.x, projected.y),
        space=target,
    )
    replacement = source.with_options(extent=128)
    for prepared_source, extent in [(source, 256), (replacement, 128), (source, 256)]:
        layer = gm.mvt_prepare(prepared_source, frame=frame)
        assert layer.extent == extent
        assert layer.features.ids == (0, 19)
        assert layer.features.properties[:] == ({'left': 'west'}, {'right': 'east'})
        assert gm.coverage_is_valid(layer.features.geometries)
        assert gm.union_all(layer.features.geometries).area == extent * extent


@pytest.mark.parametrize(
    'reverse', [False, True], ids=['spherical-first', 'chart-first']
)
@pytest.mark.parametrize('mercator', [False, True], ids=['ordinary', 'mercator'])
def test_mixed_bounded_coverage_survives_public_mvt_roundtrip(
    reverse: bool, mercator: bool
) -> None:
    spherical = gm.Space(crs='OGC:CRS84', model='spherical')
    chart = gm.Space(crs='OGC:CRS84', model='chart')
    target = gm.Space(crs=3857 if mercator else 'OGC:CRS84', model='planar')
    batches = [
        gm.Features(
            [
                gm.from_wkt(
                    'POLYGON Z ((0 0 1,1 0 2,1 30 3,0 30 4,0 0 1))',
                    space=spherical,
                    convention='left',
                )
            ],
            ids=[13],
            properties=[{'side': 'west'}],
        ),
        gm.Features(
            [
                gm.from_wkt(
                    'POLYGON Z ((1 0 10,2 0 20,2 30 30,1 30 40,1 0 10))',
                    space=chart,
                    convention='left',
                )
            ],
            ids=[29],
            properties=[{'side': 'east'}],
        ),
    ]
    if reverse:
        batches.reverse()
    source = gm.MVTSource(
        iter(batches),
        target_space=target,
        coverage=True,
        extent=256,
        buffer=0,
        drop_zm=True,
    )
    lower = gm.Point(0.5, 10, space=chart).to_space(target)
    upper = gm.Point(1.5, 20, space=chart).to_space(target)
    frame = gm.TileBounds((lower.x, lower.y, upper.x, upper.y), space=target)
    encoded = gm.to_mvt(source, layer='coverage', frame=frame)
    decoded = gm.from_mvt(encoded, layer='coverage').features

    assert decoded.ids == ((29, 13) if reverse else (13, 29))
    assert decoded.properties[:] == (
        ({'side': 'east'}, {'side': 'west'})
        if reverse
        else ({'side': 'west'}, {'side': 'east'})
    )
    by_id = dict(zip(decoded.ids, decoded.geometries, strict=True))
    west, east = by_id[13], by_id[29]
    assert west.bounds == (0, 0, 128, 256)
    assert east.bounds == (128, 0, 256, 256)
    assert west.area == east.area == 128 * 256
    assert gm.intersection(west, east).area == 0
    assert gm.union_all(decoded.geometries).area == 256 * 256
    assert gm.coverage_is_valid(decoded.geometries)


@pytest.mark.parametrize(
    'reverse', [False, True], ids=['spherical-first', 'chart-first']
)
def test_excluded_cross_space_peer_keeps_visible_row_metadata(reverse: bool) -> None:
    spherical = gm.Space(crs=4326, model='spherical')
    chart = gm.Space(crs=4326, model='chart')
    target = gm.Space(crs=4326, model='planar')
    batches = [
        gm.Features(
            [
                None,
                gm.Polygon([(0, 0), (1, 0), (1, 30), (0, 30), (0, 0)], space=spherical),
                gm.Polygon([], space=spherical),
            ],
            properties=[{'side': 'missing'}, {'side': 'west'}, {'side': 'empty'}],
            ids=[2, 13, 17],
        ),
        gm.Features(
            [
                gm.Polygon([], space=chart),
                gm.Polygon([(1, 0), (2, 0), (2, 30), (1, 30), (1, 0)], space=chart),
                None,
            ],
            properties=[{'side': 'empty'}, {'side': 'east'}, {'side': 'missing'}],
            ids=[19, 29, 31],
        ),
    ]
    if reverse:
        batches.reverse()
    source = gm.MVTSource(
        iter(batches), target_space=target, coverage=True, extent=256, buffer=0
    )
    smaller = source.with_options(extent=128)
    for prepared, bounds, extent, feature_id, side in [
        (source, (0.1, 10, 0.9, 20), 256, 13, 'west'),
        (smaller, (1.1, 10, 1.9, 20), 128, 29, 'east'),
        (source, (0.1, 10, 0.9, 20), 256, 13, 'west'),
    ]:
        layer = gm.mvt_prepare(prepared, frame=gm.TileBounds(bounds, space=target))
        assert layer.extent == extent
        assert layer.features.ids == (feature_id,)
        assert layer.features.properties[:] == ({'side': side},)
        assert layer.features.geometries[0].area == extent * extent


@pytest.mark.parametrize('reverse', [False, True], ids=['south-first', 'north-first'])
def test_full_turn_chart_bands_keep_shared_equator_across_epochs(reverse: bool) -> None:
    south_space = gm.Space(crs='OGC:CRS84', model='chart')
    north_space = gm.Space(crs='OGC:CRS84', model='chart', epoch=2020.0)
    target = gm.Space(crs='OGC:CRS84', model='planar')

    def band(lower, upper, space):
        turns = [0, 90, 180, 270, 360]
        return gm.Polygon(
            [(x, lower) for x in turns] + [(x, upper) for x in reversed(turns)],
            space=space,
        )

    features = [
        gm.Features(
            [band(-30, 0, south_space)], ids=[13], properties=[{'side': 'south'}]
        ),
        gm.Features(
            [band(0, 30, north_space)], ids=[29], properties=[{'side': 'north'}]
        ),
    ]
    if reverse:
        features.reverse()
    source = gm.MVTSource(
        features, target_space=target, coverage=True, extent=256, buffer=0
    )
    for low, high in [(-179, -169), (-5, 5), (169, 179)]:
        frame = gm.TileBounds((low, -10, high, 10), space=target)
        decoded = gm.from_mvt(
            gm.to_mvt(source, layer='bands', frame=frame), layer='bands'
        ).features
        assert decoded.ids == ((29, 13) if reverse else (13, 29))
        assert tuple(row['side'] for row in decoded.properties[:]) == (
            ('north', 'south') if reverse else ('south', 'north')
        )
        by_id = dict(zip(decoded.ids, decoded.geometries, strict=True))
        south, north = by_id[13], by_id[29]
        assert north.bounds == (0, 0, 256, 128)
        assert south.bounds == (0, 128, 256, 256)
        assert gm.equals(
            gm.intersection(north, south), gm.LineString([(0, 128), (256, 128)])
        )
        assert gm.coverage_is_valid(decoded.geometries)

    # The actual unchanged map cannot turn overlapping original latitude
    # intervals into a valid shared equator, irrespective of batch order.
    overlap = [
        gm.Features([band(-30, 0, south_space)]),
        gm.Features([band(-5, 30, north_space)]),
    ]
    if reverse:
        overlap.reverse()
    with pytest.raises(gm.InvalidGeometryError, match='coverage'):
        gm.MVTSource(overlap, target_space=target, coverage=True)


@pytest.mark.parametrize('model', ['chart', 'spherical'])
@pytest.mark.parametrize('reverse', [False, True])
def test_cross_space_coverage_rejects_overlap_behind_target_horizon(
    model, reverse
) -> None:
    geographic = gm.Space(crs=4326, model=model)
    mercator = gm.Space(crs=3857)
    target = gm.Space(
        crs='+proj=gnom +lat_0=0 +lon_0=180 +datum=WGS84 +units=m +type=crs'
    )
    batches = [
        gm.Features([
            gm.Polygon([(-1, -1), (1, -1), (1, 1), (-1, 1)], space=geographic)
        ]),
        gm.Features([gm.box(1000, 1000, 2000, 2000, space=mercator)]),
    ]
    if reverse:
        batches.reverse()
    # The projected rectangle is strictly inside the degree-sized one.
    # Both lie behind this target's horizon: coverage admission must compare
    # their originals rather than defer validity to a projected tile image.
    with pytest.raises(gm.InvalidGeometryError):
        gm.MVTSource(iter(batches), target_space=target, coverage=True)


@pytest.mark.parametrize('reverse', [False, True])
def test_cross_space_coverage_retains_one_spherical_hole_host(reverse) -> None:
    sphere = gm.Space(crs=4326, model='spherical')
    mercator = gm.Space(crs=3857)
    host = gm.Polygon(
        [(-2, -2), (2, -2), (2, 2), (-2, 2)],
        holes=[
            [(-1, -1), (-1, -0.5), (-0.5, -0.5), (-0.5, -1)],
            [(0.001, 0.001), (0.001, 0.03), (0.03, 0.03), (0.03, 0.001)],
        ],
        space=sphere,
    )
    island = gm.box(1000, 1000, 2000, 2000, space=mercator)
    batches = [gm.Features([host], ids=[1]), gm.Features([island], ids=[2])]
    if reverse:
        batches.reverse()
    source = gm.MVTSource(
        batches, target_space=mercator, coverage=True, extent=256, buffer=0
    )
    # This window is strictly within the second hole, with 500 m of
    # clearance to the island. It must not receive any fragment of the host.
    layer = gm.mvt_prepare(
        source, frame=gm.TileBounds((500, 500, 2500, 2500), space=mercator)
    )
    assert layer.features.ids == (2,)
    assert layer.features.geometries[0].area == 128**2


def test_cross_space_coverage_admits_disjoint_originals_behind_target_horizon() -> None:
    chart = gm.Space(crs=4326, model='chart')
    mercator = gm.Space(crs=3857)
    target = gm.Space(
        crs='+proj=gnom +lat_0=0 +lon_0=180 +datum=WGS84 +units=m +type=crs'
    )
    batches = [
        gm.Features([gm.box(-2, 0, -1, 1, space=chart)]),
        gm.Features([gm.box(1000, 1000, 2000, 2000, space=mercator)]),
    ]
    # Unlike overlap, an undefined global render image does not invalidate
    # this coverage: construction retains the disjoint original supports.
    gm.MVTSource(iter(batches), target_space=target, coverage=True)


@pytest.mark.parametrize('method', ['vw', 'dp'])
def test_coverage_simplification_replays_one_shared_chain(method: str) -> None:
    left = gm.Polygon([
        (0, 0),
        (8, 0),
        (9, 4),
        (8, 8),
        (9, 12),
        (8, 16),
        (0, 16),
        (0, 0),
    ])
    right = gm.Polygon([
        (8, 0),
        (16, 0),
        (16, 16),
        (8, 16),
        (9, 12),
        (8, 8),
        (9, 4),
        (8, 0),
    ])
    geometries = gm.GeometryArray([left, right])
    assert gm.coverage_is_valid(geometries)
    frame = gm.TileBounds((0, 0, 16, 16))
    source = gm.MVTSource(
        gm.Features(geometries, ids=[0, 1]),
        target_space=gm.Space(),
        coverage=True,
        extent=16,
        buffer=0,
        tolerance=0,
    )
    baseline = gm.mvt_prepare(source, frame=frame).features.geometries
    simplified = gm.mvt_prepare(
        source.with_options(tolerance=4, method=method), frame=frame
    ).features.geometries
    assert gm.coverage_is_valid(simplified)
    assert gm.union_all(simplified).area == 256
    assert sum(simplified.num_coordinates) < sum(baseline.num_coordinates)
