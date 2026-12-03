"""Train everyday gometry workloads across geometry, indexing, grids, CRS, and codecs."""

from __future__ import annotations

import math
import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
ATOMIC_COUNTERS = False
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 216
EXPECTED_FUNCTIONS = [
    '15geographic_area',
    '7overlay',
    '13segment_index',
    '8str_tree',
    '8delaunay',
    '7voronoi',
    '6relate',
    '9hausdorff',
    '7frechet',
    '9polylabel',
    '9subdivide',
    '4snap',
    '8polyline',
    '8coverage',
    '3wkb',
    '3wkt',
    '7geojson',
]
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from gometry import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=EXPECTED_FUNCTIONS,
    )


def test(output: Path) -> None:
    pgo_process.run_tests(
        output,
        PACKAGE,
        ignore=('test_public_docs.py', 'test_viz.py', 'tooling'),
    )


def _regular_ngon(
    cx: float, cy: float, r: float, sides: int, phase: float
) -> list[tuple[float, float]]:
    ring = [
        (
            cx + r * math.cos(phase + 2.0 * math.pi * k / sides),
            cy + r * math.sin(phase + 2.0 * math.pi * k / sides),
        )
        for k in range(sides)
    ]
    ring.append(ring[0])
    return ring


def train() -> None:
    import gometry as gm
    import numpy as np
    from gometry import _lib

    rng = random.Random(2026112701)
    units = 0
    proj_space = gm.Space(crs=3857)
    geo_space = gm.Space(crs=4326)

    # 1. Projected Cartesian geometries: packed points, lines, rectangles,
    #    irregular polygons, holed polygons, and self-intersecting polygons.
    n_pts = 8_000
    px = np.array([rng.uniform(0.0, 50_000.0) for _ in range(n_pts)], dtype=np.float64)
    py = np.array([rng.uniform(0.0, 50_000.0) for _ in range(n_pts)], dtype=np.float64)
    pts_proj = gm.points(px, py, space=proj_space)
    units += 1

    # Grid of edge-sharing parcels for coverage operations & spatial indexing.
    grid_n = 28
    cell = 1_500.0
    parcels_list = []
    for r in range(grid_n):
        for c in range(grid_n):
            x0, y0 = c * cell, r * cell
            parcels_list.append(gm.box(x0, y0, x0 + cell, y0 + cell, space=proj_space))
    parcels = gm.GeometryArray(parcels_list, space=proj_space)
    units += 1

    # Irregular, holed, and bowtie polygons + lines for predicates, overlay,
    # validity repair, tessellation, and measurements.
    poly_a_list = []
    poly_b_list = []
    lines_list = []
    lines_b_list = []
    holed_list = []
    invalid_list = []
    for i in range(400):
        cx = rng.uniform(1_000.0, 48_000.0)
        cy = rng.uniform(1_000.0, 48_000.0)
        rad = rng.uniform(250.0, 1_400.0)
        sides = 7 + (i % 9)
        shell = _regular_ngon(cx, cy, rad, sides, i * 0.31)
        poly_a_list.append(gm.Polygon(shell, space=proj_space))
        shell_b = _regular_ngon(
            cx + rad * 0.45, cy + rad * 0.35, rad * 0.9, sides, i * 0.17
        )
        poly_b_list.append(gm.Polygon(shell_b, space=proj_space))
        if i % 3 == 0:
            hole = _regular_ngon(cx, cy, rad * 0.42, 6, 0.2)
            holed_list.append(gm.Polygon(shell, [hole], space=proj_space))
        if i < 60:
            invalid_list.append(
                gm.Polygon(
                    [
                        (cx - rad, cy - rad),
                        (cx + rad, cy + rad),
                        (cx + rad, cy - rad),
                        (cx - rad, cy + rad),
                        (cx - rad, cy - rad),
                    ],
                    space=proj_space,
                )
            )
        line_pts = [
            (cx + rng.uniform(-rad, rad), cy + rng.uniform(-rad, rad))
            for _ in range(4 + (i % 6))
        ]
        lines_list.append(gm.LineString(line_pts, space=proj_space))
        lines_b_list.append(
            gm.LineString(
                [(x + rad * 0.15, y - rad * 0.1) for x, y in line_pts],
                space=proj_space,
            )
        )

    polys_a = gm.GeometryArray(poly_a_list, space=proj_space)
    polys_b = gm.GeometryArray(poly_b_list, space=proj_space)
    lines = gm.GeometryArray(lines_list, space=proj_space)
    lines_b = gm.GeometryArray(lines_b_list, space=proj_space)
    holed_polys = gm.GeometryArray(holed_list, space=proj_space)
    invalid_polys = gm.GeometryArray(invalid_list, space=proj_space)
    mixed_proj = gm.GeometryArray(
        [
            *[
                gm.Point(float(px[i]), float(py[i]), space=proj_space)
                for i in range(250)
            ],
            *lines_list[:250],
            *parcels_list[:250],
            *holed_list[:130],
        ],
        space=proj_space,
    )
    site_cloud = gm.MultiPoint(
        [(float(px[i]), float(py[i])) for i in range(180)], space=proj_space
    )
    units += 6

    # 2. Spatial indexing, exact rectangle queries, nearest neighbor, and joins.
    vx0 = np.array([rng.uniform(0.0, 44_000.0) for _ in range(128)])
    vy0 = np.array([rng.uniform(0.0, 44_000.0) for _ in range(128)])
    vw = np.array([rng.uniform(1_200.0, 5_500.0) for _ in range(128)])
    vh = np.array([rng.uniform(1_200.0, 5_500.0) for _ in range(128)])
    viewports = gm.boxes(vx0, vy0, vx0 + vw, vy0 + vh, space=proj_space)
    scalar_rect = gm.box(5_000.0, 5_000.0, 22_000.0, 22_000.0, space=proj_space)

    idx_mixed = gm.SpatialIndex(mixed_proj)
    idx_parcels = gm.SpatialIndex(parcels)
    for _ in range(6):
        _ = idx_mixed.candidates(viewports).to_pairs()
        _ = idx_mixed.query(viewports, predicate='intersects')
        _ = idx_parcels.query(viewports, predicate='intersects')
        _ = idx_mixed.query(scalar_rect, predicate='intersects')
        _ = idx_parcels.nearest(pts_proj[:1_000], k=1)
        _ = gm.join(pts_proj[:2_000], parcels, predicate='within')
        units += 6

    # 3. Pairwise predicates, DE-9IM relate, validity, distances, linear
    #    referencing, hulls, constructive editing, overlay, and tessellation.
    affine_matrix = (1.0, 0.1, -0.1, 1.0, 10.0, -5.0)
    for _ in range(4):
        _ = gm.intersects(polys_a, polys_b)
        _ = gm.contains(parcels[:400], pts_proj[:400])
        _ = gm.relate(polys_a[:100], polys_b[:100])
        _ = gm.distance(polys_a[:200], polys_b[:200])
        _ = gm.hausdorff_distance(polys_a[:120], polys_b[:120])
        _ = gm.frechet_distance(lines[:120], lines_b[:120])
        _ = polys_a.area
        _ = lines.length
        _ = gm.intersection(polys_a[:120], polys_b[:120])
        _ = gm.difference(polys_a[:80], polys_b[:80])
        _ = gm.union_all(polys_a[:120])
        _ = gm.coverage_union_all(parcels[:256])
        _ = lines[:150].buffer(120.0)
        _ = polys_a[:200].simplify(25.0)
        _ = polys_a[:200].is_valid
        _ = invalid_polys.is_valid
        _ = invalid_polys.make_valid()
        _ = lines[:150].line_interpolate(0.5, normalized=True)
        _ = lines[:150].line_locate(pts_proj[:150])
        _ = polys_a[:150].convex_hull()
        _ = site_cloud.concave_hull(concavity=2.0)
        _ = polys_a[:80].subdivide(max_vertices=12)
        _ = gm.snap(polys_a[:80], polys_b[:80], 15.0)
        _ = polys_a[:200].affine_transform(affine_matrix)
        _ = polys_a[:150].minimum_rotated_rectangle()
        _ = holed_polys[:60].polylabel(tolerance=1.0)
        units += 26

    for _ in range(3):
        _ = site_cloud.triangulate(method='delaunay')
        _ = site_cloud.voronoi()
        _ = polys_a[:40].triangulate(method='constrained')
        units += 3

    # 4. Planar longitude/latitude records, as read from ordinary WKB and
    #    GeoJSON: spatial joins, measurements and reprojection.
    lons_a = np.array([rng.uniform(-165.0, 165.0) for _ in range(4_000)])
    lats_a = np.array([rng.uniform(-65.0, 65.0) for _ in range(4_000)])
    lons_b = np.array([rng.uniform(-165.0, 165.0) for _ in range(4_000)])
    lats_b = np.array([rng.uniform(-65.0, 65.0) for _ in range(4_000)])
    gpts_a = gm.points(lons_a, lats_a, space=geo_space)
    gpts_b = gm.points(lons_b, lats_b, space=geo_space)

    geo_polys_list = []
    geo_lines_list = []
    for i in range(180):
        lon0 = rng.uniform(-160.0, 160.0)
        lat0 = rng.uniform(-58.0, 58.0)
        rad = rng.uniform(0.6, 4.5)
        shell = _regular_ngon(lon0, lat0, rad, 10 + (i % 12), i * 0.23)
        if i % 4 == 0:
            hole = _regular_ngon(lon0, lat0, rad * 0.35, 6, 0.1)
            geo_polys_list.append(gm.Polygon(shell, [hole], space=geo_space))
        else:
            geo_polys_list.append(gm.Polygon(shell, space=geo_space))
        geo_lines_list.append(
            gm.LineString(
                [
                    (lon0 + k * 0.05, lat0 + math.sin(k + i) * 0.04)
                    for k in range(6 + (i % 5))
                ],
                space=geo_space,
            )
        )
    geo_polys = gm.GeometryArray(geo_polys_list, space=geo_space)
    geo_lines = gm.GeometryArray(geo_lines_list, space=geo_space)
    gvx0 = np.array([rng.uniform(-155.0, 145.0) for _ in range(64)])
    gvy0 = np.array([rng.uniform(-55.0, 45.0) for _ in range(64)])
    geo_viewports = gm.boxes(gvx0, gvy0, gvx0 + 6.0, gvy0 + 5.0, space=geo_space)
    idx_geo = gm.SpatialIndex(geo_polys)

    for _ in range(3):
        _ = gm.distance(gpts_a, gpts_b)
        _ = geo_polys.area
        _ = idx_geo.query(geo_viewports, predicate='intersects')
        _ = gm.join(gpts_a[:2_000], geo_polys, predicate='within')
        _ = gpts_a[:2_000].to_space(proj_space)
        _ = pts_proj[:2_000].to_space(geo_space)
        units += 6

    # A geographic CRS does not choose the edge model. Exercise both kinds
    # of geographic boundary on a region with nearby and distant probes.
    for model in ('chart', 'spherical'):
        space = gm.Space(crs=4326, model=model)
        region = gm.Polygon(_regular_ngon(7.5, 48.0, 0.6, 24, 0.0), space=space)
        stops = gm.points(
            7.5 + lons_a[:256] / 180, 48.0 + lats_a[:256] / 90, space=space
        )
        _ = gm.contains(region, stops)
        _ = gm.area(region, metric=gm.Sphere())
        units += 2

    # A nullable SQL/MM road column: retain arcs in EWKB, and explicitly
    # linearize when the destination wants ordinary line strings.
    routes = gm.from_wkt(
        [
            f'CIRCULARSTRING ({x} 0,{x + 25} 25,{x + 50} 0)' if x % 9 else None
            for x in range(64)
        ],
        space=proj_space,
    )
    encoded_routes = routes.to_wkb_column(srid='auto')
    restored_routes = gm.from_wkb(encoded_routes)
    _ = restored_routes.linearize(max_deviation=0.25)
    units += 3

    # 5. Discrete global grids: H3, S2, Geohash, and XYZ tiles.
    cover_region = gm.Polygon(_regular_ngon(10.0, 48.0, 1.8, 16, 0.1), space=geo_space)
    h3_region_cells = gm.h3_cover(cover_region, 6)
    for _ in range(2):
        _ = gm.h3_cells(gpts_a[:2_000], resolution=8)
        _ = h3_region_cells.compact()
        _ = gm.s2_cells(gpts_a[:2_000], level=12)
        _ = gm.s2_cover(cover_region, min_level=6, max_level=10, target_cells=64)
        _ = gm.geohash_cells(gpts_a[:2_000], precision=6)
        _ = gm.tile_cover(cover_region, 9)
        units += 6

    # 6. Serialization & interchange: 2D/3D/4D WKB/WKT/GeoJSON, Polylines,
    #    Arrow, and MVT.
    wkb = polys_a.to_wkb()
    wkt = polys_a[:200].to_wkt()
    geojson = geo_polys[:80].to_geojson()
    geojson_features = gm.Features(
        geo_polys[:80],
        [{'z_key': i, 'a_key': f'item-{i}', 'name': f'parcel-{i}'} for i in range(80)],
    ).to_geojson()
    arrow_arr = polys_a.to_arrow()
    mvt_tile = gm.Tile(x=532, y=348, zoom=10)
    layer_geom = gm.GeometryArray(
        [
            gm.Polygon(
                _regular_ngon(7.0 + i * 0.01, 50.5 + (i % 7) * 0.01, 0.008, 6, 0.0),
                space=geo_space,
            )
            for i in range(60)
        ],
        space=geo_space,
    )
    mvt_features = gm.Features(layer_geom, [{'height': i} for i in range(60)])
    prepared_mvt = gm.mvt_prepare(mvt_features, tile=mvt_tile)
    mvt_bytes = gm.to_mvt(prepared_mvt, layer='buildings')

    geoms_z = gm.from_wkt(
        [
            f'LINESTRING Z ({i * 0.1} {48.0 + i * 0.01} {100.0 + i}, '
            f'{i * 0.1 + 0.05} {48.02 + i * 0.01} {105.0 + i})'
            for i in range(80)
        ],
        crs=4326,
    )
    geoms_zm = gm.from_wkt(
        [
            f'LINESTRING ZM ({i * 10.0} {i * 5.0} {10.0 + i} {i * 0.5}, '
            f'{i * 10.0 + 4.0} {i * 5.0 + 3.0} {12.0 + i} {i * 0.5 + 1.0})'
            for i in range(80)
        ],
        crs=3857,
    )
    for _ in range(2):
        _ = gm.from_wkb(wkb)
        _ = gm.from_wkt(wkt)
        _ = gm.from_geojson(geojson, as_features=False)
        _ = gm.from_geojson(geojson_features, as_features=True)
        _ = gm.from_arrow(arrow_arr)
        _ = gm.from_mvt(mvt_bytes, tile=mvt_tile)
        polylines = geo_lines.to_polyline()
        _ = gm.from_polyline(polylines)
        wkb_z = geoms_z.to_wkb()
        wkb_zm = geoms_zm.to_wkb()
        _ = gm.from_wkb(wkb_z)
        _ = gm.from_wkb(wkb_zm)
        wkt_z = geoms_z.to_wkt()
        wkt_zm = geoms_zm.to_wkt()
        _ = gm.from_wkt(wkt_z)
        _ = gm.from_wkt(wkt_zm)
        geojson_z = geoms_z.to_geojson()
        _ = gm.from_geojson(geojson_z, as_features=False)
        units += 11

    if units != OPERATIONS:
        raise RuntimeError(f'PGO unit count mismatch: {units} != {OPERATIONS}')
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()
