---
description: H3, S2, geohash, and XYZ tile grids in gometry, plus point geocodes, spherical cells, space-filling keys, and cell-selection rules.
---

# Grids & geocodes

gometry supports four discrete global grid systems under one typed API —
[H3](https://h3geo.org/) (`resolution` 0–15),
[S2](https://s2geometry.io/) (`level` 0–30),
[Geohash](https://en.wikipedia.org/wiki/Geohash) (`precision` 1–12), and
[Web Mercator](https://epsg.org/crs_3857/WGS-84-Pseudo-Mercator.html) XYZ tiles
(`zoom` 0–29) — plus Open Location Code (plus codes) and OSM shortlinks.

Grid covers materialize **candidate cell keys**, not exact geometry membership.
Keep the source geometry and refine matched candidates with exact predicates
([`gm.covers`][gometry.covers], [`gm.contains`][gometry.contains],
[`gm.intersects`][gometry.intersects]).

## Cells and `CellArray`

Construct scalar cells with [`gm.H3Cell`][gometry.H3Cell],
[`gm.S2Cell`][gometry.S2Cell], [`gm.GeohashCell`][gometry.GeohashCell], or
[`gm.Tile`][gometry.Tile] (from a `Point`, `(lon, lat)` + depth keyword, numeric
ID, token/quadkey, or keyword-only `Tile(x=..., y=..., zoom=...)`). Build
columns with the plural factories ([`gm.h3_cells`][gometry.h3_cells],
[`gm.s2_cells`][gometry.s2_cells], [`gm.geohash_cells`][gometry.geohash_cells],
[`gm.tile_cells`][gometry.tile_cells]), which accept coordinate arrays, `Point`
iterables (preserving `None` as missing rows), or `(N, 2+)` WGS 84 matrices.

Every cell type satisfies the [`gm.Cell`][gometry.Cell] protocol:
[`.depth`][gometry.Cell.depth] (alongside the native `resolution`/`level`/`precision`/`zoom`
name), [`.token`][gometry.Cell.token], [`.center`][gometry.Cell.center],
[`.polygon`][gometry.Cell.polygon], [`.neighbors`][gometry.Cell.neighbors],
[`.area`][gometry.Cell.area], [`.parent()`][gometry.Cell.parent],
[`.children()`][gometry.Cell.children], and cell-hierarchy
[`.contains()`][gometry.Cell.contains] / [`.intersects()`][gometry.Cell.intersects].
`parent()` and `children()` step by one level by default (or jump to an explicit
target depth); a depth-0 cell raises on `parent()`.

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, crs=4326)
h = gm.H3Cell(p, resolution=8)
s = gm.S2Cell(p, level=14)

print("H3:", h.id, "parent:", h.parent(7).id, "children(9):", len(h.children(9)))
print("S2:", s.token, "parent(10):", s.parent(10).token)
print("Geohash:", gm.GeohashCell(p, precision=6).token, "| Tile:", gm.Tile(p, zoom=12).token)
```

[`CellArray`][gometry.CellArray] is a homogeneous sequence of typed cells (order
and duplicates preserved; missing rows tracked as `None`). Construct directly
from cell objects (`gm.CellArray([c1, c2])`) or from raw IDs/tokens with
`type=gm.H3Cell`. Because a `CellArray` may be generic over cell kind, its
hierarchy methods take positional `depth` (`cells.parent(5)`,
`cells.compact(5)`, `cells.uncompact(7)`). H3 vertices and directed edges use
dedicated types ([`H3Vertex`][gometry.H3Vertex]/[`H3VertexArray`][gometry.H3VertexArray],
[`H3Edge`][gometry.H3Edge]/[`H3EdgeArray`][gometry.H3EdgeArray]).

H3 also exposes adjacency and local grid-algebra methods
([`grid_disk`][gometry.H3Cell.grid_disk], [`grid_ring`][gometry.H3Cell.grid_ring],
[`grid_path`][gometry.H3Cell.grid_path], [`is_neighbor`][gometry.H3Cell.is_neighbor],
[`local_ij`][gometry.H3Cell.local_ij], [`cell_from_local_ij`][gometry.H3Cell.cell_from_local_ij])
plus [`gm.h3_pentagons`][gometry.h3_pentagons] and
[`gm.h3_base_cells`][gometry.h3_base_cells].

```python exec="on" html="true"
from _figures import cell_polys, figure
import gometry as gm

cell = gm.H3Cell(gm.Point(21.0, 52.0, crs=4326), resolution=6)
print(figure(
    {'source': cell.polygon, 'result': cell_polys(cell.neighbors), 'anchor': cell.center},
    "neighbors around one H3 cell",
    alt="Six neighbor cells ring the centered cell, sharing one edge with it each.",
))
```

Cell `.area` is in square meters using each grid's native model: H3 and S2 use
an authalic sphere (so `cell.polygon.area` over straight lon/lat edges need not
equal `cell.area`), while geohash and tiles use the WGS 84 ellipsoidal area of
their lon/lat rectangle.

## The spherical model

S2 cells, coverings, and range-exact set algebra use a spherical model, so the
antimeridian and poles do not introduce a seam in cell selection. Boolean
geometry predicates and overlays remain in gometry's planar-chart model rather
than spherical great-circle topology (as in
[Spherely](https://spherely.readthedocs.io/)). See
[Geographic topology & antimeridian](geographic.md#crossing-the-antimeridian)
for planar seam handling.

```python exec="on" source="block" result="text"
import gometry as gm

seam = gm.box(175.0, -5.0, -175.0, 5.0, crs=4326)
covering = gm.s2_cover(seam, max_cells=24)
east = sum(1 for cell in covering.polygon if cell.bounds[0] >= 0)
print("cells:", len(covering), "| levels:", sorted({c.level for c in covering}), "| E/W split:", (east, len(covering) - east))
```

## Covering geometries and `cell_rule`

[`gm.h3_cover`][gometry.h3_cover], [`gm.s2_cover`][gometry.s2_cover],
[`gm.geohash_cover`][gometry.geohash_cover], and
[`gm.tile_cover`][gometry.tile_cover] return a `CellArray` for a scalar geometry
and a [`ListArray`][gometry.ListArray] of `CellArray` for a geometry array or
iterable (`None` rows remain missing; empty geometries yield empty cell arrays).
Supported projected or non-WGS 84 inputs are transformed to WGS 84 lon/lat
automatically — attach the source CRS rather than passing raw non-degree values.
All cover factories cap output at `max_cells=1_000_000` by default (raising
[`ResourceLimitError`][gometry.ResourceLimitError]; pass `max_cells=None` for
unlimited output).

| `cell_rule` | Included cells | Typical use |
| --- | --- | --- |
| `"within"` | Entirely inside the geometry | Subset fully owned by the area |
| `"center"` | Cell center falls inside the geometry | Unique point/h3-py-style binning |
| `"overlap"` (default) | Intersects the geometry at any point | Complete-coverage superset for join keys |
| `"bbox"` | Meets the geometry envelope (split at antimeridian) | Fastest envelope-only prefilter |

```python exec="on" source="block" result="text" session="grid-rules"
import gometry as gm

area = gm.Polygon(
    [(20.0, 51.25), (20.25, 51.0), (22.0, 52.75), (21.75, 53.0), (20.0, 51.25)],
    crs=4326,
)
for rule in ("within", "center", "overlap", "bbox"):
    print(f"{rule:>8}: {len(gm.h3_cover(area, resolution=5, cell_rule=rule)):>3} cells")
```

```python exec="on" html="true" session="grid-rules"
from _figures import panels
print(panels(
    [
        (
            f'cell_rule={rule!r}',
            {'candidate': gm.h3_cover(area, resolution=5, cell_rule=rule).polygon, 'source': area},
            conclusion,
        )
        for rule, conclusion in (
            ('within', 'Every selected cell lies wholly inside the polygon.'),
            ('center', 'Every selected cell has its center inside the polygon.'),
            ('overlap', 'Every cell touching the polygon is selected, spilling past every edge.'),
            ('bbox', 'Every cell meeting the polygon envelope is selected.'),
        )
    ],
    caption='From strictest to loosest: within ⊆ center ⊆ overlap ⊆ bbox.',
    alt='Four panels show within, center, overlap, and bbox H3 covers of a diagonal rectangle.',
))
```

### S2 fixed vs. adaptive covers

- **Fixed level** (`gm.s2_cover(geom, level=8)`) emits cells only at that level
  and raises `ResourceLimitError` rather than coarsening if `max_cells` is
  exceeded.
- **Adaptive** (`gm.s2_cover(geom, target_cells=8, min_level=..., max_level=..., level_mod=1)`)
  refines multi-resolution cells toward `target_cells` (advisory) while obeying
  `max_cells` (hard cap). Fixed `level` cannot be combined with non-default
  adaptive options.

### Geohash and XYZ tiles

Geohash and tiles produce uniform single-depth rectangular coverings. Tile
boundaries are west/north-inclusive and east/south-exclusive and reject
non-polar latitudes outside the square Web Mercator extent (±85.0511°) rather
than clamping.

## Exact membership with the source geometry

Join on default `"overlap"` cell keys, then refine matches against the source
geometry (or use [`gm.join`][gometry.join] for in-memory many-to-many joins):

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)
points = gm.points([21.0, 22.1, 30.0], [52.0, 52.0, 52.0], crs=4326)
cover_tokens = {cell.token for cell in gm.h3_cover(area, resolution=5)}
point_cells = gm.h3_cells(points.coords.x, points.coords.y, resolution=5)

candidates = [i for i, cell in enumerate(point_cells) if cell.token in cover_tokens]
exact = [i for i, pt in enumerate(points) if gm.covers(area, pt)]
print("candidates:", candidates, "| exact covered:", exact)
```

```python exec="on" html="true"
from _figures import figure
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, crs=4326)
cells = gm.h3_cover(area, resolution=5)
print(figure(
    {'candidate': cells.polygon, 'source': area},
    'H3 overlap cells are candidate join keys, not membership answers.',
    alt='H3 overlap cells extend beyond the source box, requiring exact predicate refinement.',
))
```

## Bounding cells, dissolving, and cell-set algebra

- **Single bounding cell** — [`gm.h3_bounding_cell`][gometry.h3_bounding_cell],
  [`gm.s2_bounding_cell`][gometry.s2_bounding_cell],
  [`gm.geohash_bounding_cell`][gometry.geohash_bounding_cell], and
  [`gm.tile_bounding_cell`][gometry.tile_bounding_cell] return the deepest
  single cell certified to enclose the full geometry or `(minx, miny, maxx, maxy)`
  bounds (including interior and curved-edge bulges).
- **Dissolving to geometry** — [`cells.to_polygon()`][gometry.CellArray.to_polygon]
  dissolves any `CellArray` (including compacted mixed-resolution sets) into one
  WGS 84 outline, preserving antimeridian crossings on both sides of ±180°
  without filling through the map center. This dissolves *grid cells*; for exact
  polygonal parcel fabrics, see
  [Polygonal coverages (`coverage_*`)](constructive.md#polygonal-coverages-coverage_).
- **Hierarchy-aware set algebra** — `|` ([`union`][gometry.CellArray.union]),
  `&` ([`intersection`][gometry.CellArray.intersection]), and `-`
  ([`difference`][gometry.CellArray.difference]), plus
  [`compact(min_depth)`][gometry.CellArray.compact] and
  [`uncompact(depth)`][gometry.CellArray.uncompact], work across all four grids
  (skipping `None` rows and returning cells in canonical grid order). Mixed H3
  resolutions normalize under compact cell-ID algebra; S2 is range-exact;
  geohash/tiles are prefix-exact.

```python exec="on" source="block" result="text"
import gometry as gm

berlin = gm.box(13.0, 52.3, 13.7, 52.7, crs=4326)
print("bounding:", gm.h3_bounding_cell(berlin).token, gm.s2_bounding_cell(berlin).token,
      gm.geohash_bounding_cell(berlin).token, gm.tile_bounding_cell(berlin).token)

a = gm.h3_cover(gm.box(20.0, 51.0, 22.0, 53.0, crs=4326), resolution=5)
b = gm.h3_cover(gm.box(21.0, 52.0, 23.0, 54.0, crs=4326), resolution=5)
print("h3 intersection:", len(a & b), "| dissolved:", (a & b).to_polygon().geometry_type)

cell = gm.S2Cell(13.4, 52.5, level=10)
children = cell.children()
print("s2 sibling merge:", list(children[:2] | children[2:]) == [cell])
```

## Aggregation and space-filling curves

Aggregate cell columns directly with
[`value_counts()`][gometry.CellArray.value_counts] and
[`factorize()`][gometry.CellArray.factorize]:

```python exec="on" source="block" result="text"
import gometry as gm

cells = gm.h3_cells([2.3479, 2.3490, 2.3600, 2.3470], [48.8589, 48.8590, 48.8650, 48.8580], resolution=8)
unique, counts = cells.value_counts()
codes, _ = cells.factorize()
print("counts:", list(zip(unique.token, counts.tolist())), "| codes:", codes.tolist())
```

For spatial clustering in [GeoParquet](../ecosystem/arrow.md) row groups or
index builds, [`spatial_key(curve='hilbert'|'morton', level=16, bounds=...)`][gometry.GeometryArray.spatial_key]
maps each row's envelope center onto a space-filling curve over one shared
extent (`total_bounds` by default; pass explicit `bounds=` to compare keys
across arrays), and
[`sort_by_spatial_key(...)`][gometry.GeometryArray.sort_by_spatial_key] reorders
the array by that key. S2 cell IDs (Hilbert), tile packed IDs / `.morton`
(Morton), and geohash tokens (Morton / Z-order) carry locality orderings
natively. Space-filling keys cluster nearby rows for I/O locality, not exact
distance — every curve has discontinuities, so use bounds or predicates for
spatial queries. Note that `level=16` is gometry's default; GeoParquet does not
standardize a single Hilbert level.

```python exec="on" html="true"
from _figures import curve_through, panels
import gometry as gm

grid = gm.GeometryArray([gm.Point(x, y) for y in range(8) for x in range(8)])
print(panels([
    ("sort_by_spatial_key(curve='hilbert')", curve_through(grid, curve="hilbert", level=3)),
    ("sort_by_spatial_key(curve='morton')", curve_through(grid, curve="morton", level=3)),
]))
```

## Point geocodes

[Open Location Code](https://github.com/google/open-location-code) (plus codes)
and OSM shortlinks are exposed as direct codec functions:
[`gm.pluscode_encode`][gometry.pluscode_encode] (CRS-aware for `Point` /
`GeometryArray` or coordinate columns),
[`gm.pluscode_polygon`][gometry.pluscode_polygon],
[`gm.pluscode_shorten`][gometry.pluscode_shorten],
[`gm.pluscode_recover`][gometry.pluscode_recover],
[`gm.osm_shortlink_encode`][gometry.osm_shortlink_encode], and
[`gm.osm_shortlink_location`][gometry.osm_shortlink_location] (accepting legacy
`@` separators).

```python exec="on" source="block" result="text"
import gometry as gm

code = gm.pluscode_encode(8.628, 47.366)
link = gm.osm_shortlink_encode(13.365, 52.5077, zoom=17)
print("plus code:", code, "| bounds:", gm.pluscode_polygon(code).bounds)
print("shortlink:", link, "| decoded:", gm.osm_shortlink_location(link))
```
