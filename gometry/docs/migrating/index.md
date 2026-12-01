---
description: Migrating to gometry from Shapely, pyproj, h3-py, s2sphere, and rtree with side-by-side workflow examples.
---

# Migrating to gometry

gometry consolidates workflows commonly split across
**[Shapely](https://shapely.readthedocs.io/)**,
**[pyproj](https://pyproj4.github.io/pyproj/)**,
**[h3-py](https://uber.github.io/h3-py/)**,
**[s2sphere](https://s2sphere.readthedocs.io/)**, and
**[rtree](https://rtree.readthedocs.io/)**.

[:octicons-arrow-right-24: Migration cheatsheet](cheatsheet.md){ .md-button .md-button--primary }

## Coming from Shapely

gometry keeps the seven OGC Simple Features types, predicates, overlays, and
WKB/WKT/GeoJSON/`__geo_interface__` support without GEOS. Key behavioral shifts:

- **Binary predicates and overlays are free functions** (`gm.contains(a, b)`,
  `gm.intersection(a, b)`), vectorized over [`GeometryArray`][gometry.GeometryArray].
- **Metrics follow the CRS** — on `crs=4326`, `.area` returns ellipsoidal m²,
  `gm.distance` returns geodesic meters, and `.buffer(100)` buffers by 100 m
  (use `unit='planar'` for raw degrees).
- **No `prepare()` step** — geometries index themselves automatically after
  repeated probes.
- **Validation** — [`geom.validate()`][gometry.Geometry.validate] returns a
  structured [`ValidationReport`][gometry.ValidationReport] (`.is_valid`,
  `.reason`, `.location`, `.code`) alongside [`geom.make_valid()`][gometry.Geometry.make_valid].
- **Z/M and overlays** — vertex-subset ops (`simplify`, `convex_hull`,
  `triangulate`) preserve Z/M where Shapely drops them, and point-set overlays
  retain the higher-dimensional operand's stored coordinates (see
  [Overlay (set operations)](../guide/constructive.md#overlay-set-operations)).

=== "Shapely"

    ```python title="partial: source ecosystem example"
    from shapely import STRtree, make_valid, prepare
    from shapely.validation import explain_validity

    if not geom.is_valid:
        print(explain_validity(geom))
    fixed = make_valid(geom)

    tree = STRtree(pts)
    hits = tree.query(area, predicate="contains")
    prepare(area)
    area.contains(pts[0])
    ```

=== "gometry"

    ```python exec="on" source="block" result="text"
    import gometry as gm

    bowtie = gm.from_wkt("POLYGON((0 0, 1 1, 1 0, 0 1, 0 0))")
    print("reason:", bowtie.validate().reason, "| repaired valid:", bowtie.make_valid().is_valid)

    area = gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)
    pts = gm.points([20.25, 21.0, 30.0], [51.25, 52.0, 52.0], crs=4326)
    idx = gm.SpatialIndex(pts)
    print("ellipsoidal area (m²):", round(area.area), "| hits:", idx.query(area, predicate="contains").tolist())
    ```

## Coming from pyproj

gometry bundles [PROJ](https://proj.org/) and replaces `Transformer` with
[`geom.to_crs(...)`][gometry.Geometry.to_crs] (for geometries) and stateless
[`gm.crs_transform(...)`][gometry.crs_transform] /
[`gm.crs_transform_bounds(...)`][gometry.crs_transform_bounds] (for bare
coordinate columns, always in X/Y order). `Geod` maps onto geographic
[`gm.distance`][gometry.distance], [`gm.bearing`][gometry.bearing],
[`point.destination`][gometry.Point.destination],
[`gm.point_between`][gometry.point_between], and CRS-aware `.area` / `.length`
on whichever geographic CRS the geometry carries. Use
[`geom.estimate_local_crs()`][gometry.Geometry.estimate_local_crs] to pick a
local UTM/UPS or conformal projection automatically.

=== "pyproj"

    ```python title="partial: source ecosystem example"
    from pyproj import Geod, Transformer

    t = Transformer.from_crs(4326, 3857, always_xy=True)
    x2, y2 = t.transform(21.0, 52.0)

    g = Geod(ellps="WGS84")
    az, _, dist = g.inv(21.0, 52.0, 22.0, 52.0)
    ```

=== "gometry"

    ```python exec="on" source="block" result="text"
    import gometry as gm

    x2, y2 = gm.crs_transform(4326, 3857, 21.0, 52.0)
    a, b = gm.Point(21.0, 52.0, crs=4326), gm.Point(22.0, 52.0, crs=4326)
    print("3857:", (round(x2), round(y2)))
    print("distance (m):", round(gm.distance(a, b)), "| bearing:", round(gm.bearing(a, b), 1))
    print("destination:", a.destination(90.0, 1000.0).to_wkt(precision=4))
    ```

## Coming from h3-py & s2sphere

gometry unifies H3 and S2 under typed [`CellArray`][gometry.CellArray] values
with explicit `cell_rule` (`'within'`, `'center'`, `'overlap'` default, `'bbox'`)
and hierarchy-aware set algebra (`|`, `&`, `-`, `compact`, `uncompact`). Covers
return candidate keys — retain the source geometry for exact predicates. Note
that S2 covers and set algebra are spherical, while boolean geometry overlays
stay in gometry's planar-chart model (distinct from
[Spherely](https://spherely.readthedocs.io/)).

=== "h3-py"

    ```python title="partial: h3-py example"
    import h3
    cells = h3.polygon_to_cells(h3.LatLngPoly(shell), 8)
    ```

=== "gometry"

    ```python exec="on" source="block" result="text"
    import gometry as gm

    a = gm.s2_cover(gm.box(0.0, 0.0, 2.0, 2.0, crs=4326), level=8)
    b = gm.s2_cover(gm.box(1.0, 1.0, 3.0, 3.0, crs=4326), level=8)
    print("shared S2:", len(a & b), "| compacted:", len((a & b).compact()))

    area = gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)
    print("H3 cells:", len(gm.h3_cover(area, resolution=5, cell_rule="overlap")),
          "| exact covers:", gm.covers(area, gm.Point(21.0, 52.0, crs=4326)))
    ```

## Coming from rtree & STRtree

[`gm.SpatialIndex`][gometry.SpatialIndex] separates bbox prefiltering
([`candidates`][gometry.SpatialIndex.candidates]) from exact refinement
([`query(..., predicate=...)`][gometry.SpatialIndex.query]), enforces strict CRS
and epoch matching, supports mutable `insert`/`remove` with stable handles, and
uses CRS-aware distances in [`nearest`][gometry.SpatialIndex.nearest] and
`'dwithin'`. [`gm.join`][gometry.join] is the geometry-only analogue of
GeoPandas `sjoin`, returning matched `(left, right)` `int64` index arrays.

=== "rtree / GeoPandas"

    ```python title="partial: source ecosystem example"
    nearest = list(idx.nearest(point.bounds, num_results=2))
    joined = geopandas.sjoin(points, polygons, predicate="within")
    ```

=== "gometry"

    ```python exec="on" source="block" result="text"
    import gometry as gm

    pts = gm.points([21.0, 30.0, 21.2], [52.0, 52.0, 52.1], crs=4326)
    polys = gm.GeometryArray([gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)])
    idx = gm.SpatialIndex(pts)
    print("nearest 2:", idx.nearest(gm.Point(21.0, 52.0, crs=4326), k=2, unit="planar").tolist())
    left, right = gm.join(pts, polys, predicate="within")
    print("join pairs:", list(zip(left.tolist(), right.tolist(), strict=True)))
    ```

See [measure candidate selectivity](../guide/indexing.md#measure-candidate-selectivity)
for tuning envelopes, and
[Pickle](../ecosystem/text-formats.md#pickle-multiprocessing-and-copies) for
index serialization. For complete symbol-by-symbol mappings across all covered
libraries, use the [Migration cheatsheet](cheatsheet.md).
