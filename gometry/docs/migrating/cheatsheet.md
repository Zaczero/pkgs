---
description: Searchable symbol-to-symbol migration tables from Shapely, pyproj, h3-py, s2sphere, rtree, pygeohash, Mercantile, and polyline to gometry.
---

# Migration cheatsheet

Conventions: `import gometry as gm`, `geom` is a [`Geometry`][gometry.Geometry],
and `idx = gm.SpatialIndex(...)`. See [Migrating to gometry](index.md) for
workflow examples.

## [Shapely](https://shapely.readthedocs.io/)

### Construction

| Shapely | gometry | Notes |
| --- | --- | --- |
| `Point(x, y)` | [`gm.Point(x, y, crs=...)`][gometry.Point] | `(x, y)` = `(lon, lat)` under geographic CRS; explicit `z=` / `m=`. |
| `LineString` / `Polygon` / `Multi*` / `GeometryCollection` | [`gm.LineString`][gometry.LineString] / [`gm.Polygon`][gometry.Polygon] / [`gm.Multi*`][gometry.MultiPolygon] / [`gm.GeometryCollection`][gometry.GeometryCollection] | Same 7 OGC types; pass `crs=`, `z=`, `m=`. |
| `box(minx, miny, maxx, maxy)` | [`gm.box(minx, miny, maxx, maxy, crs=...)`][gometry.box] | Geographic `west > east` splits across antimeridian. |
| `shape(geojson)` | [`gm.from_geojson(obj)`][gometry.from_geojson] | GeoJSON text/mapping or `__geo_interface__`. |
| `shapely.points(...)` / array | [`gm.points(xs, ys, crs=...)`][gometry.points] / [`gm.GeometryArray([...])`][gometry.GeometryArray] | Packed native array. |

### Inspection

| Shapely | gometry | Notes |
| --- | --- | --- |
| `geom.geom_type` | [`geom.geometry_type`][gometry.Geometry.geometry_type] | |
| `geom.bounds` | [`geom.bounds`][gometry.Geometry.bounds] / [`arr.bounds`][gometry.GeometryArray.bounds] | `(n, 4)` ndarray on arrays. |
| `geom.has_z` | [`geom.has_z`][gometry.Geometry.has_z] / [`geom.has_m`][gometry.Geometry.has_m] / [`coordinate_axes`][gometry.Geometry.coordinate_axes] | |
| — | [`geom.crs`][gometry.Geometry.crs] / [`geom.epoch`][gometry.Geometry.epoch] | Frame metadata. |
| `shapely.get_coordinates(geom)` | [`geom.coords`][gometry.Geometry.coords] (`np.asarray(view)`, `.x`/`.y`, `.row_index`) | Flattened view; `.row_index` maps vertices to array rows. |
| `get_parts(...)` | [`geom.parts`][gometry.Geometry.parts] | Sequence view (scalar) or [`ListArray`][gometry.ListArray] (array). |
| `get_rings(...)` | [`poly.exterior`][gometry.Polygon.exterior] / [`poly.interiors`][gometry.Polygon.interiors] | Use [`geom.boundary()`][gometry.Geometry.boundary] for topological boundary. |
| `str(geom)` / `bool(geom)` | `str(geom)`, `f"{geom:.2f}"`, `f"{geom:x}"`, `bool(geom)` | Also supports `match geom: case gm.Point(x, y):`. |

### Predicates

| Shapely | gometry |
| --- | --- |
| `a.contains(b)` / `contains_properly` | [`gm.contains(a, b)`][gometry.contains] / [`gm.contains_properly(a, b)`][gometry.contains_properly] |
| `a.within(b)` / `covers` / `covered_by` | [`gm.within(a, b)`][gometry.within] / [`gm.covers(a, b)`][gometry.covers] / [`gm.covered_by(a, b)`][gometry.covered_by] |
| `a.intersects(b)` / `disjoint` / `touches` / `crosses` / `overlaps` | [`gm.intersects`][gometry.intersects] / [`gm.disjoint`][gometry.disjoint] / [`gm.touches`][gometry.touches] / [`gm.crosses`][gometry.crosses] / [`gm.overlaps`][gometry.overlaps] |
| `a.equals(b)` / normalized equality | [`gm.equals(a, b)`][gometry.equals] / [`gm.equals_exact(a.normalize(), b.normalize())`][gometry.equals_exact] |
| `a.relate(b)` / `relate_pattern(b, p)` | [`gm.relate(a, b)`][gometry.relate] / [`gm.relate_pattern(a, b, p)`][gometry.relate_pattern] |
| `contains_xy(g, x, y)` / `intersects_xy` | [`gm.contains(g, x=x, y=y)`][gometry.contains] / [`gm.intersects(g, x=x, y=y)`][gometry.intersects] |
| `a.dwithin(b, d)` | [`gm.dwithin(a, b, d, unit=...)`][gometry.dwithin] / `idx.query(..., predicate="dwithin", distance=d)` |

### Measurement

| Shapely | gometry | Notes |
| --- | --- | --- |
| `geom.area` / `geom.length` | [`geom.area`][gometry.Geometry.area] / [`geom.length`][gometry.Geometry.length] (or [`gm.area`][gometry.area] / [`gm.length`][gometry.length] with `unit=`) | `GeometryCollection.area` counts overlapping members once; `length` sums all members. |
| `a.distance(b)` | [`gm.distance(a, b, unit=...)`][gometry.distance] | Geodesic on geographic CRSs. |
| `minimum_clearance(g)` | [`g.minimum_clearance()`][gometry.Geometry.minimum_clearance] | |
| `hausdorff_distance` / `frechet_distance` | [`gm.hausdorff_distance`][gometry.hausdorff_distance] / [`gm.frechet_distance`][gometry.frechet_distance] | Planar Hausdorff accepts absolute `max_error`; geographic is linework-only. |

### Constructive operations

| Shapely | gometry | Notes |
| --- | --- | --- |
| `intersection` / `union` / `difference` / `symmetric_difference` | [`gm.intersection`][gometry.intersection] (`&`), [`gm.union`][gometry.union] (<code>\|</code>), [`gm.difference`][gometry.difference] (`-`), [`gm.symmetric_difference`][gometry.symmetric_difference] (`^`) | |
| `unary_union` / `intersection_all` / `symmetric_difference_all` | [`gm.union_all`][gometry.union_all] / [`gm.intersection_all`][gometry.intersection_all] / [`gm.symmetric_difference_all`][gometry.symmetric_difference_all] | Rejects conflicting CRSs. |
| `geom.buffer(d)` | [`geom.buffer(d, quadrant_segments=8, miter_limit=5.0)`][gometry.Geometry.buffer] | `quadrant_segments` = `quad_segs` (pass `16` to match GeoPandas). |
| `geom.buffer(d, single_sided=True)` | <code>geom.buffer(abs(d), side='left' \| 'right')</code> | Explicit side, non-negative distance, flat ends. |
| `simplify` / `offset_curve` / `segmentize` | [`simplify`][gometry.Geometry.simplify] / [`offset_curve`][gometry.Geometry.offset_curve] / [`segmentize`][gometry.Geometry.segmentize] | |
| `clip_by_rect` | [`gm.intersection(g, gm.box(..., crs=g.crs, epoch=g.epoch))`][gometry.intersection] | Supports geographic `west > east` boxes. |
| `convex_hull` / `concave_hull` | [`convex_hull()`][gometry.Geometry.convex_hull] / [`concave_hull(concavity=..., length_threshold=...)`][gometry.Geometry.concave_hull] | `concavity` is an edge-length ratio, not Shapely's `ratio`. |
| `centroid` / `envelope` / `point_on_surface` / `polylabel` | `g.centroid()` / `g.envelope()` / `g.point_on_surface()` / `g.polylabel()` | |
| `maximum_inscribed_circle(g)` | [`g.maximum_inscribed_circle()`][gometry.Geometry.maximum_inscribed_circle] | Returns [`Circle`][gometry.Circle] (`.center`, `.radius`, `.to_polygon()`). |
| `shortest_line` / `ops.nearest_points` | [`gm.shortest_line(a, b)`][gometry.shortest_line] / [`gm.nearest_points(a, b)`][gometry.nearest_points] | Compare geographic length with `distance` using the same `unit=`. |
| `delaunay_triangles` / `voronoi_polygons` | <code>g.triangulate(method='delaunay' \| 'constrained' \| 'earcut')</code> / [`g.voronoi`][gometry.Geometry.voronoi] (`output='polygons'` or `'edges'`) | |
| `ops.polygonize` / `polygonize_full` | [`gm.polygonize_all(values, diagnostics=...)`][gometry.polygonize_all] / `arr.polygonize()` | See [Polygonize diagnostics](../guide/constructive.md#polygonize-diagnostics). |
| `build_area` / `node` / `line_merge` / `shared_paths` | `g.build_area()` / `g.node()` / `g.line_merge()` / [`gm.shared_paths`][gometry.shared_paths] | |
| `snap(g, ref, tol)` | [`gm.snap(g, ref, tol)`][gometry.snap] | Snaps every source vertex at `<= tol` to nearest reference vertex. |
| `remove_repeated_points` / `minimum_rotated_rectangle` / `reverse` / `orient` / `normalize` | `remove_repeated_points()` / `minimum_rotated_rectangle()` / [`reverse()`][gometry.Geometry.reverse] / `orient_polygons()` / `normalize()` | |
| `affinity.*` | [`translate`][gometry.Geometry.translate] / `rotate` / `scale` / `skew` / `affine_transform` | |

### Linear referencing

| Shapely | gometry | Notes |
| --- | --- | --- |
| `line.interpolate(d)` / `project(pt)` / `substring(line, a, b)` | `line.line_interpolate(d)` / `line.line_locate(pt)` / `line.line_substring(a, b)` | Also supports `basis='m'`. |
| `ops.split(geom, splitter)` | [`gm.split(geom, splitter)`][gometry.split] | Array line inputs return [`ListArray`][gometry.ListArray]. |

### Validation, repair, and precision

| Shapely | gometry | Notes |
| --- | --- | --- |
| `is_valid` / `explain_validity` / `make_valid` | [`is_valid`][gometry.Geometry.is_valid] / [`validate()`][gometry.Geometry.validate] / [`make_valid()`][gometry.Geometry.make_valid] | `validate()` exposes `.reason`, `.code`, `.location`, `.path`. |
| `set_precision(g, grid_size)` | [`g.snap_to_grid(grid_size=..., repair=...)`][gometry.Geometry.snap_to_grid] | Positive finite `grid_size`; optional `repair=True`. |
| — | [`g.quantize(precision)`][gometry.Geometry.quantize] / [`gm.require(obj, crs=..., axes=...)`][gometry.require] | Decimal rounding / boundary contract check. |
| `is_empty` / `is_ring` / `is_simple` / `is_closed` / `is_ccw` | [`is_empty`][gometry.Geometry.is_empty] / [`is_ring`][gometry.Geometry.is_ring] / [`is_simple`][gometry.Geometry.is_simple] / [`is_closed`][gometry.Geometry.is_closed] / [`is_ccw`][gometry.Geometry.is_ccw] | |
| `force_2d` / `force_3d` | `g.force_2d()` / `g.force_3d(z)` / `g.with_coordinates(z=..., m=...)` | `None` removes an axis. |

### I/O

| Shapely | gometry |
| --- | --- |
| `from_wkb` / `to_wkb` (and EWKB) | [`gm.from_wkb(b)`][gometry.from_wkb] / [`g.to_wkb(include_srid=..., precision=...)`][gometry.Geometry.to_wkb] |
| `from_wkt` / `to_wkt` | [`gm.from_wkt(s)`][gometry.from_wkt] / [`g.to_wkt(include_srid=..., precision=...)`][gometry.Geometry.to_wkt] (use `force_2d()` for 2D output) |
| GeoJSON / `__geo_interface__` | [`gm.from_geojson(obj)`][gometry.from_geojson] / `g.to_geojson()` / [`g.__geo_interface__`](../ecosystem/text-formats.md#__geo_interface__) / [`Features.__geo_interface__`](../ecosystem/text-formats.md#features__geo_interface__) |
| GeoArrow | [`gm.from_arrow(obj)`][gometry.from_arrow] / [`g.to_arrow()`][gometry.Geometry.to_arrow] |

### Indexing

| Shapely / rtree / GeoPandas | gometry | Notes |
| --- | --- | --- |
| `STRtree(geoms)` / `rtree.Index` | [`gm.SpatialIndex(geoms)`][gometry.SpatialIndex] | Mutable, CRS-checked. |
| `tree.query(g)` / `rtree.intersection(bbox)` | [`idx.candidates(g)`][gometry.SpatialIndex.candidates] | Bbox prefilter only. |
| `tree.query(g, predicate=...)` | [`idx.query(g, predicate=...)`][gometry.SpatialIndex.query] | Exact refinement. |
| `tree.query_nearest(g, exclusive=...)` | [`idx.nearest(g, k=..., exclusive=..., unit=...)`][gometry.SpatialIndex.nearest] | |
| `prepare(g)` + predicate | `gm.<predicate>(g, geom)` | Auto-indexed on repeated probes. |
| `geopandas.sjoin(a, b, predicate=...)` | [`gm.join(a, b, predicate=...)`][gometry.join] | Returns `(left, right)` `int64` index arrays. |

## [pyproj](https://pyproj4.github.io/pyproj/)

| pyproj | gometry | Notes |
| --- | --- | --- |
| `CRS.from_epsg(4326)` | [`gm.CRS(4326)`][gometry.CRS] | Always X/Y on geometry & transform APIs. |
| `gdf.set_crs(c)` / `to_crs(c)` | [`geom.with_crs(c)`][gometry.Geometry.with_crs] / [`geom.to_crs(c)`][gometry.Geometry.to_crs] | |
| `Transformer.transform` / `transform_bounds` | [`gm.crs_transform(a, b, x, y, z=..., t=...)`][gometry.crs_transform] / [`gm.crs_transform_bounds`][gometry.crs_transform_bounds] | Stateless, always X/Y. |
| `query_utm_crs_info` / polar UPS | [`geom.estimate_local_crs()`][gometry.Geometry.estimate_local_crs] | 0.1% scale-error admission. |
| `crs.is_geographic` / `axis_info` / `to_authority` / `to_epsg` | [`CRS.is_geographic`][gometry.CRS.is_geographic] / [`axis_order`][gometry.CRS.axis_order] / [`to_authority()`][gometry.CRS.to_authority] / [`to_epsg()`][gometry.CRS.to_epsg] | |
| `to_wkt` / `to_proj4` / `to_json` | [`to_wkt()`][gometry.CRS.to_wkt] / [`to_proj()`][gometry.CRS.to_proj] / [`to_projjson(as_dict=...)`][gometry.CRS.to_projjson] | |
| `crs == other` / `to_2d` / `to_3d` | `CRS == CRS` (structural) / [`same_as`][gometry.CRS.same_as] (operational) / [`to_2d()`][gometry.CRS.to_2d] / [`to_3d()`][gometry.CRS.to_3d] | |
| `factors` / `crs_unit` / catalog / `operation` / grids | [`CRS.factors`][gometry.CRS.factors] / [`gm.crs_unit`][gometry.crs_unit] / [`gm.crs_catalog`][gometry.crs_catalog] / [`CRS.operation`][gometry.CRS.operation] / [`gm.crs_apply`][gometry.crs_apply] / [`gm.crs_grid`][gometry.crs_grid] | |
| `Geod.inv` / `fwd` / `npts` / `line_length` / `geometry_area_perimeter` | [`gm.distance`][gometry.distance] / [`gm.bearing`][gometry.bearing] / `point.destination` / [`gm.point_between`][gometry.point_between] / `line.length` / `poly.area` | Uses the geometry's CRS ellipsoid automatically. |

## Grids & geocodes

| Source library | gometry | Notes |
| --- | --- | --- |
| `h3.latlng_to_cell` / `cell_to_boundary` / `polygon_to_cells` / `compact_cells` | [`gm.H3Cell(pt, resolution=r)`][gometry.H3Cell] / [`cell.polygon`][gometry.Cell.polygon] / [`gm.h3_cover(g, r, cell_rule="center")`][gometry.h3_cover] / `cells.compact()` | Exact membership: [`gm.covers(g, pts)`][gometry.covers]. |
| `s2sphere.CellId` / `RegionCoverer` / `CellUnion` | [`gm.S2Cell(pt, level=L)`][gometry.S2Cell] / [`gm.s2_cover`][gometry.s2_cover] (`level` or `target_cells`) / <code>a \| b</code>, `a & b`, `a - b` | `max_cells` is the hard cap. |
| `pygeohash.encode` / `decode` / `bbox` / `neighbors` | [`gm.GeohashCell(lon, lat, precision=p).token`][gometry.GeohashCell] / `.center` / `.polygon.bounds` / `.neighbors` / [`gm.geohash_cover`][gometry.geohash_cover] | |
| `mercantile.tile` / `quadkey` / `bounds` / `tiles` | [`gm.Tile(lon, lat, zoom=z)`][gometry.Tile] / `.token` / `.polygon.bounds` / [`gm.tile_cover`][gometry.tile_cover] | |
| `polyline.decode` / `encode` | [`gm.from_polyline(s)`][gometry.from_polyline] / [`geom.to_polyline()`][gometry.Geometry.to_polyline] | |
| `openlocationcode` / OSM shortlink | [`gm.pluscode_encode`][gometry.pluscode_encode] / [`pluscode_polygon`][gometry.pluscode_polygon] / [`pluscode_shorten`][gometry.pluscode_shorten] / [`pluscode_recover`][gometry.pluscode_recover] / [`gm.osm_shortlink_encode`][gometry.osm_shortlink_encode] / [`osm_shortlink_location`][gometry.osm_shortlink_location] | |
| `sklearn` / `scipy` clustering & interpolation | `np.asarray(geom.coords, dtype=np.float64)` | Project to a metric CRS first via `estimate_local_crs()`. |
