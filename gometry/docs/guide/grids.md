---
description: H3, S2, geohash, and XYZ tile grids in gometry, plus point geocodes, spherical cells, space-filling keys, and cell-selection rules.
---

# Grids & geocodes

Discrete global grids turn locations into compact cell IDs for grouping,
partitioning data, and drawing coverage maps.

gometry covers four grids in one API — [H3](https://h3geo.org/),
[S2](https://s2geometry.io/), [Geohash](https://en.wikipedia.org/wiki/Geohash),
and XYZ tiles — that other ecosystems split across separate packages:

- **H3** — Uber's hexagonal grid, addressed by *resolution* (0 coarse … 15 fine).
- **S2** — Google's quadrilateral grid on the sphere, addressed by *level*
  (0 coarse … 30 fine).
- **Geohash** — the base-32 lon/lat bisection code, addressed by
  *precision* (1 coarse … 12 fine).
- **XYZ tiles** — the slippy-map [Web Mercator](https://epsg.org/crs_3857/WGS-84-Pseudo-Mercator.html) grid, addressed by *zoom*
  (0 coarse … 29 fine).

All four share **one cell-array shape** and the same `cell_rule` semantics.
[`gm.Cell`][gometry.Cell] is the structural protocol every cell type satisfies.

Use `*_cells` to assign a key to each point, `*_cover` to select cells by geometry,
and [a spatial index](#exact-membership-with-the-source-geometry) to find all
matching source rows. The three operations answer different questions.

## Cells from points

Point cells are constructed with [`gm.H3Cell(...)`][gometry.H3Cell] and
[`gm.h3_cells(...)`][gometry.h3_cells] (likewise
[`gm.S2Cell(...)`][gometry.S2Cell] / [`gm.s2_cells(...)`][gometry.s2_cells]). The scalar
constructor returns a typed cell object; the plural `cells(...)` function returns a
typed [`CellArray`][gometry.CellArray] (one cell per coordinate).

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical'))

h = gm.H3Cell(p, resolution=8)
print("H3 cell:", h.id, "| resolution:", h.resolution)
print("parent (resolution 7):", h.parent(7).id, "| #children at resolution 9:", len(h.children(9)))

s = gm.S2Cell(p, level=14)
print("S2 cell token:", s.token, "| level:", s.level, "| id:", s.id)
print("parent (level 10) token:", s.parent(10).token)

```

The plural factories also accept an iterable of `Point` geometries or an
N×2-or-wider coordinate matrix. Point rows share one CRS and epoch just like a
`GeometryArray`; `None` rows remain missing cells. Bare coordinate matrices
are WGS84 longitude/latitude and use only their first two columns.

```python exec="on" source="block" result="text"
import gometry as gm

points = [gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical')), None]
cells = gm.h3_cells(points, resolution=7)
print("missing rows:", cells.is_missing.tolist())

```

Cell arrays include grouping helpers for “count by cell” analytics:

```python exec="on" source="block" result="text"
import gometry as gm

cells = gm.h3_cells([21.0, 21.0, 22.0], [52.0, 52.0, 52.5], resolution=7)
unique, counts = cells.value_counts()
print(list(zip(unique.token, counts.tolist())))

codes, uniques = cells.factorize()
print("codes:", codes.tolist(), "| uniques:", uniques.token)

```

Every cell class shares one uniform surface — [`.token`][gometry.Cell.token], [`.center`][gometry.Cell.center], [`.polygon`][gometry.Cell.polygon],
[`.neighbors`][gometry.Cell.neighbors], [`.area`][gometry.Cell.area], [`.parent(...)`][gometry.Cell.parent], [`.children(...)`][gometry.Cell.children], and
cell-hierarchy [`.contains(...)`][gometry.Cell.contains] / [`.intersects(...)`][gometry.Cell.intersects] — captured by the
`gm.Cell` protocol, so grid-system-agnostic
code type-checks against any of them.

Each cell class is constructed directly —
`H3Cell(value)` / `S2Cell(value)` / [`Tile(value)`][gometry.Tile] — accepting a cell object,
a numeric id (where the system has one), or a token string.

H3 topological
vertices and directed edges are separate scalar identities ([`H3Vertex(value)`][gometry.H3Vertex],
[`H3Edge(value)`][gometry.H3Edge]) with fixed arrays ([`H3VertexArray`][gometry.H3VertexArray], [`H3EdgeArray`][gometry.H3EdgeArray]) because
they do not have cell hierarchy or area/polygon operations.

Each system adds
its own vocabulary on top: [`H3Cell.resolution`][gometry.H3Cell.resolution],
[`.grid_disk(k)`][gometry.H3Cell.grid_disk] / [`.grid_ring(k)`][gometry.H3Cell.grid_ring] / [`.grid_path(...)`][gometry.H3Cell.grid_path]; [`S2Cell.level`][gometry.S2Cell.level].
Arbitrary [`CellArray`][gometry.CellArray] sets roll up and down with
[`cells.compact()`][gometry.CellArray.compact] / [`cells.uncompact(depth)`][gometry.CellArray.uncompact].

For a tile coordinate, name its frame: use `Tile(lon=..., lat=..., zoom=...)`
for WGS84 coordinates or `Tile(x=..., y=..., zoom=...)` for XYZ indices.
`Tile(Point(...), zoom=...)` is the geometry form. A two-number positional call
is rejected because it cannot say which frame those numbers occupy.

!!! note "Scalar cells keep native depth names; CellArray uses generic depth"
    H3 says `resolution`, S2 says `level`, geohash says `precision`, and XYZ
    tiles say `zoom` — scalar cells keep those native names on constructors,
    `parent`, and `children`. A `CellArray` may be generic over the cell kind,
    so its hierarchy methods use one positional `depth` argument:
    `cells.parent(5)`, `cells.compact(5)`, and `cells.uncompact(7)`.

!!! note "`.center` and `.polygon` are properties; `parent`/`children` step by one by default"
    `.center` and `.polygon` are *properties* (no parentheses) returning a
    [`Geometry`][gometry.Geometry] in the grid's complete WGS 84 Space. H3 and
    S2 cell polygons use Spherical Space
    and retain the grids' actual great-circle boundary arcs. Geohash and tile
    polygons use Chart Space, with straight meridian and parallel edges.
    `parent()` defaults to one step coarser and `children()` to one step finer;
    pass a target (`cell.parent(resolution)`, `cell.children(level)`) to jump
    straight to it. A maximum-depth cell yields an empty `CellArray` from
    `children()`; a depth-0 cell raises on `parent()`.

Cell `.area` uses each grid's native area model: H3 and S2 use an authalic
sphere, while geohash and tile use the WGS 84 ellipsoid. The cell polygon
retains its grid's boundary model: spherical arcs for H3/S2 and Chart
rectangles for geohash/tile.

### The geometry behind a cell ID

A cell ID is shorthand for an area on the ground. Scalar cells expose `.polygon`,
and [`CellArray.polygon`][gometry.CellArray.polygon] returns a whole batch:

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm
cell = gm.H3Cell(
    gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical')),
    resolution=6,
)
poly = cell.polygon
print('cell', cell.id, '→', poly.geometry_type)
print('WKT:', poly.to_wkt()[:48], '...')
print('batch:', type(cell.grid_disk(1).polygon).__name__)

```

The polygon exposes the cell boundary as a geometry in the grid's declared
curve model. Grid-ID operations use the discrete hierarchy and adjacency:
`neighbors` lists the edge-adjacent ring,
[`is_neighbor`][gometry.H3Cell.is_neighbor] tests one candidate, and [`local_ij`][gometry.H3Cell.local_ij]/[`cell_from_local_ij`][gometry.H3Cell.cell_from_local_ij] move through
the local grid-algebra space around an anchor. Resolution metadata lives in the
H3-prefixed global family — [`gm.h3_pentagons`][gometry.h3_pentagons] and
[`gm.h3_base_cells`][gometry.h3_base_cells]:

```python exec="on" html="true"
from _figures import cell_polys, figure
import gometry as gm

cell = gm.H3Cell(
    gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical')),
    resolution=6,
)
print(figure(
    {'source': cell.polygon, 'result': cell_polys(cell.children())},
    "cell.children() in one H3 hierarchy",
    alt="Seven finer-resolution cells are shown as children in the H3 hierarchy, with their individual spherical boundaries.",
))

```

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

cell = gm.H3Cell(
    gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical')),
    resolution=6,
)
neighbor = cell.neighbors[0]
print("adjacent:", cell.is_neighbor(neighbor), "| base cell:", cell.base_cell)
i, j = neighbor.local_ij(cell)
print("local ij:", (i, j), "→", cell.cell_from_local_ij(i, j) == neighbor)
print("pentagons at res 4:", len(gm.h3_pentagons(4)))

```

```python exec="on" html="true"
from _figures import cell_polys, figure
import gometry as gm

cell = gm.H3Cell(gm.Point(21.0, 52.0, space=gm.Space(crs=4326, model='spherical')), resolution=6)
print(figure(
    {'source': cell.polygon, 'result': cell_polys(cell.neighbors), 'anchor': cell.center},
    "neighbors around one H3 cell",
    alt="Six neighbor cells ring the centered cell, sharing one edge with it each.",
))

```

## The spherical model

S2 cells and coverings use Spherical Space, so the antimeridian and poles do not
create a longitude seam in cell selection. Cell boundaries remain actual
spherical arcs when returned as geometries or dissolved from a cell set.

```python exec="on" source="block" result="text"
import gometry as gm

seam = gm.box(
    175.0, -5.0, -175.0, 5.0, space=gm.Space(crs=4326, model='spherical')
)
covering = gm.s2_cover(seam, max_cells=24)
positive_lon = sum(1 for cell in covering.polygon if cell.bounds[0] >= 0)

print("cells:", len(covering), "| levels:", sorted({cell.level for cell in covering}))
print("cells at 175°E..180°:", positive_lon, "| at 180°..175°W:", len(covering) - positive_lon)
print("covered / requested area:", round(covering.to_polygon().area / seam.area, 2))

```

The covering spans both sides of the meridian and stays a single cell set.

For WGS 84 planar *geometry* crossing ±180 (as opposed to cells), see
[Crossing the antimeridian](geographic.md#crossing-the-antimeridian).

```python exec="on" source="block" result="text"
import gometry as gm

p = gm.Point(179.9, 0.5, space=gm.Space(crs=4326, model='spherical'))
cell = gm.S2Cell(p, level=12)
print("S2 cell level:", cell.level, "| token:", cell.token)
print("parent level 8:", cell.parent(8).token)

poly = gm.box(
    20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='spherical')
)
covering = gm.s2_cover(poly, level=10, max_cells=None)
print("covering cells:", len(covering))

```

## Covering an area

[`gm.h3_cover(geom, resolution=...)`][gometry.h3_cover], fixed-level
[`gm.s2_cover(geom, level=...)`][gometry.s2_cover], and adaptive
[`gm.s2_cover(geom, target_cells=...)`][gometry.s2_cover] calls return a typed
`CellArray` directly:

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
cov = gm.h3_cover(area, resolution=5)

print("# cells:", len(cov))
print("first cell id:", cov[0].id)

```

Cover functions also accept an iterable of geometries. They return one
`ListArray` row per input item. A `None` input produces a missing row, while a
present empty geometry produces an empty `CellArray`.

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
groups = gm.h3_cover([area, None], resolution=5)
print("rows:", len(groups), "| missing:", groups.is_missing.tolist())
print("missing row:", groups[1])

```

### `cell_rule` is explicit semantics

The `cell_rule` argument selects which cells are included. The same four
modes apply to H3, S2, geohash, and tiles. They test the geometry **after**
[normalization to WGS 84](#input-is-normalized-to-wgs-84-lonlat).

| `cell_rule` | A cell is included when… | Typical use |
| --- | --- | --- |
| `"within"` | the cell lies **entirely inside** the geometry | a *subset* — cells the area fully owns |
| `"center"` | the geometry covers the cell's **center** | select by a representative site; boundary cells may be omitted |
| `"overlap"` (default) | the cell **intersects** the geometry at any point (interior or boundary) | draw every cell touched by a route or area |
| `"bbox"` | the cell meets the geometry's **envelope** (one window per part, split at the antimeridian) | select cells without testing the detailed shape |

For Chart and Spherical inputs, `bbox` follows the selected region. A polygon
that selects the complement of a small patch can have a world envelope. At
the antimeridian, a point touches cells on both banks; at a pole, it touches
every geohash in the outermost row. Neither contact widens the rest of the
envelope.

```python exec="on" source="block" result="text" session="grid-rules"
import gometry as gm

area = gm.Polygon([(20.0, 51.25), (20.25, 51.0), (22.0, 52.75), (21.75, 53.0), (20.0, 51.25)], space=gm.Space(crs=4326, model='spherical'))
for rule in ("within", "center", "overlap", "bbox"):
    cov = gm.h3_cover(area, resolution=5, cell_rule=rule)
    if rule == 'within':
        assert all(gm.covers(area, cell.polygon) for cell in cov)
    elif rule == 'center':
        assert all(gm.covers(area, cell.center) for cell in cov)
    elif rule == 'overlap':
        assert all(gm.intersects(area, cell.polygon) for cell in cov)
    elif rule == 'bbox':
        assert all(gm.intersects(area.envelope(), cell.polygon) for cell in cov)
    print(f"{rule:>8}: {len(cov):>3} cells")

```

For this rotated rectangle and resolution, the selected cell sets form these
nested sets: `"within"` ⊆ `"center"` ⊆ `"overlap"` ⊆ `"bbox"`.

```python exec="on" html="true" session="grid-rules"
from _figures import panels
print(panels(
    [
        (
            f'cell_rule={rule!r}',
            {'candidate': gm.h3_cover(area, resolution=5, cell_rule=rule).polygon,
             'source': area},
            conclusion,
        )
        for rule, conclusion in (
            ('within', 'Every selected cell lies wholly inside the polygon, so the cells stop short of its edges.'),
            ('center', 'Every selected cell has its center inside the polygon, so the cells reach the edges and overhang them slightly.'),
            ('overlap', 'Every cell touching the polygon is selected, so the cells cover it completely and spill past every edge.'),
            ('bbox', 'Every cell meeting the polygon envelope is selected, filling the whole bounding rectangle around the diagonal shape.'),
        )
    ],
    caption='Each rule keeps the one before it and adds the cells its looser test admits.',
    alt='The within cells sit inside the polygon, center adds cells on the boundary, overlap adds every touching cell, and bbox fills the surrounding rectangle.',
))

```

The rotated rectangle has a much wider envelope than its area, so each panel
adds cells for a distinct reason: the cell is inside the shape, its center is
inside, the cell intersects the shape, or the cell reaches the envelope.

The returned cell set depends on `cell_rule`; exact geometry predicates still use
the source geometry.

A point key and an overlap cover answer different questions. `gm.s2_cells`
assigns one identifier to a point. At a shared corner, a fixed-level
`gm.s2_cover` can instead return four cells. For spherical inputs, contact is
tested against the great-circle edges of `cell.polygon`, including its published
corners. Select a fixed level when comparing neighboring cell polygons; an
adaptive cover may stop at a parent, whose rounded edges need not pass through
every finer corner. Spherical points and curves retain their original angular
coordinates for close calls. For spherical areas in other angular frames,
the cell corners are expressed in the area's axes, units and prime meridian
before resolving close contacts. That conversion can round the coordinates.
The S2 `center` rule checks whether the source covers the center expressed
in its angular frame. A spherical line through the center qualifies even if
the center isn't one of its vertices.

For Chart data, tiles and geohashes can touch the antimeridian without
crossing it. A line ending on the seam can meet cells on both sides. A line
that only approaches it does not select a whole column of cells just because
its bounding box reaches that column.

For H3 `within`, a Planar or Chart source must contain the entire spherical
cell, including its corners and the great-circle arcs between them. Rebuilding
a polygon from `cell.polygon.exterior.coords` in a Chart space draws different
edges. Even if every arc midpoint lies inside, a native corner can lie just
outside the rounded chart boundary. If the boundary calculation cannot
resolve contact, `h3_cover` raises `InvalidGeometryError` naming the cell; it
does not return a partial cover. Use `cell.polygon` itself when you mean the
spherical cell, rather than a chart polygon through its displayed coordinates.

### Input is normalized to WGS 84 lon/lat

All four grid factories accept a **WGS 84 lon/lat interchange domain** (and
transform supported projected input into that domain first). The grids themselves
are not one model: H3 is an icosahedral discrete global grid, S2 a spherical
cube, geohash a lon/lat rectangle hierarchy, and tiles the Web Mercator XYZ
scheme.

If you hand `gm.h3_cover` / `gm.s2_cover` a geometry in a supported
projected CRS, gometry transforms it to WGS 84 lon/lat first. WGS 84 and CRS-free
lon/lat pass through; other supported frames are reprojected before cover keys
are generated.
For S2, a Spherical source remains Spherical through this normalization, so its
great-circle boundaries control coverage.

This normalization is a grid-factory boundary: do not pass native
radian or grad values as bare WGS 84 coordinates. Attach the source CRS to a
geometry and let the factory transform it first.

```python exec="on" source="block" result="text"
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
projected = area.to_space(gm.Space(crs=3857, model="planar"))
cov = gm.h3_cover(projected, resolution=5)
print('# cells:', len(cov))
print('projected candidate:', gm.covers(projected, gm.Point(21.0, 52.0, space=area.space).to_space(gm.Space(crs=3857, model="planar"))))

```

## Exact membership with the source geometry

**Don't discard points whose IDs are absent from a cover.** A projected line
can curve between its transformed vertices. Near a cell corner, a point on the
original line can land in a tile the normalized line misses. Even without
reprojection, a grid's point assignment can differ from contact with its
published cell polygon at a rounded edge. Neither `overlap` nor `bbox` guarantees
that a join on point IDs keeps every match. Refinement can't recover a row
already discarded.

For a single area, use [`gm.covers(area, points)`][gometry.covers]. For repeated
queries, index the points in their original Space. Here the index admits two
candidates, but only one is in the triangle. Take its H3 key **after** matching:

```python exec="on" source="block" result="text"
import gometry as gm

chart = gm.Space(crs=4326, model='chart')
area = gm.Polygon([(20, 51), (22, 51), (20, 53), (20, 51)], space=chart)
points = gm.points([20.5, 21.8, 30], [52, 52, 52], space=chart)
keys = gm.h3_cells(points, resolution=5)
index = gm.SpatialIndex(points)
rows = index.query(area, predicate='covers')

print('candidates:', index.candidates(area).tolist())
print('covered rows:', rows.tolist())
print('matched cell IDs:', keys[rows].token)
assert rows.tolist() == [0]

```

To match a **stream of points** against fixed regions, build
`areas = gm.SpatialIndex(regions)` once and use
`areas.query(batch, predicate='covered_by').to_pairs()` for each batch. The
query is the left operand, so the pairs give point rows first, then region
rows. For a one-off many-to-many join, use [`gm.join`][gometry.join].

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
points = gm.points([21.0, 30.0], [52.0, 52.0], space=gm.Space(crs=4326, model='chart'))
print('covers:', repr(gm.covers(area, points)))
print('edge point:', gm.covers(area, gm.Point(20.0, 52.0, space=gm.Space(crs=4326, model='chart'))), '| strictly inside:', gm.contains(area, gm.Point(20.0, 52.0, space=gm.Space(crs=4326, model='chart'))))
print('raw lon/lat stream:', repr(gm.intersects(area, x=[21.0, 30.0], y=[52.0, 52.0])))

```

```python exec="on" html="true"
from _figures import figure
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
cells = gm.h3_cover(area, resolution=5)
print(figure(
    {'candidate': cells.polygon, 'source': area},
    'These cells touch the area. A point in one can still lie outside it.',
    alt='H3 overlap cells can extend beyond the source area, so exact membership still uses the source geometry.',
))

```

!!! tip "Querying a database or partitioned dataset"
    Keep the IDs for layout. To skip reads, [index the original bounds of
    each partition](indexing.md#filter-database-or-file-partitions), including
    any rows with a missing key. If the store exposes only cell IDs, request
    the source rows without an ID filter or add those summaries first.

## From cells back to geometry

A cell ID is shorthand for a polygon, and a covering is a mesh of them. A
single-cell bound or a dissolved covering recovers geometry.

### The single cell that bounds a geometry

A covering returns *many* cells. A bounding-cell operation returns the **one** cell
that wholly contains a geometry, which serves as a coarse partition key or spatial
bucket.
Each grid spells it by return type: [`gm.h3_bounding_cell`][gometry.h3_bounding_cell] / [`gm.s2_bounding_cell`][gometry.s2_bounding_cell]
/ [`gm.geohash_bounding_cell`][gometry.geohash_bounding_cell] return their cell type, and [`gm.tile_bounding_cell`][gometry.tile_bounding_cell]
returns a `Tile`.

```python exec="on" source="block" result="text"
import gometry as gm

berlin = gm.box(13.0, 52.3, 13.7, 52.7, space=gm.Space(crs=4326, model='chart'))

h3_cell = gm.h3_bounding_cell(berlin)
s2_cell = gm.s2_bounding_cell(berlin)
print("h3:", h3_cell, "res", h3_cell.resolution)
print("s2:", s2_cell, "level", s2_cell.level)
print("geohash:", gm.geohash_bounding_cell(berlin).token)
print("tile:", gm.tile_bounding_cell(berlin))

```

Each returns the *deepest* single cell whose certified extent covers the complete
lon/lat bounding region, not just the input vertices. The proof includes region
interiors and curved cell-edge bulges; seam and pole extents are normalized
before checking, and polygon holes do not shrink the bounding region. A
candidate that cannot be proved is replaced by a coarser proven ancestor. Pass
a geometry, an array, or a raw `(minx, miny, maxx, maxy)` bounds tuple.

### Dissolving a covering back to one outline

To recover one geometry from a covering, [`to_polygon()`][gometry.CellArray.to_polygon] dissolves it into one
outline; shared cell edges cancel, so the interior costs no geometry:

```python exec="on" source="block" result="text"
import gometry as gm

cov = gm.h3_cover(gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart')), resolution=5)
print("dissolved:", cov.to_polygon().geometry_type)

```

The outline uses WGS 84 longitude/latitude coordinates. When the selected cells cross the
antimeridian, it preserves the occupied regions on both sides of ±180° rather
than filling the longitude span through the middle of the map; the chart-cut
edge is not part of the represented cell boundary.

When you have a *detached* list of cell IDs rather than a coverage — rows from a
database, the output of `compact`/`union`, a hand-built set — build a
`CellArray` and call `cells.to_polygon()` (mixed resolutions allowed, so
compacted sets work as-is):

```python exec="on" source="block" result="text"
import gometry as gm

area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
cells = gm.h3_cover(area, resolution=6).compact()
print(cells.to_polygon().geometry_type, "from", len(cells), "compacted cells")

```

Floor-bounded compaction keeps detail where you ask it to stop:
`cells.compact(4)` for H3 resolution 4, `cells.compact(9)` for S2 level 9,
`cells.compact(5)` for geohash precision 5, and `cells.compact(8)` for tile
zoom 8.

!!! note "`cov.to_polygon()` is not `coverage_*`"
    `to_polygon()` dissolves *grid cells* — an approximate outline of the
    source under the grid. Polygonal-coverage operations work on source
    polygons: [`coverage_union_all`][gometry.coverage_union_all] and
    [`coverage_simplify`][gometry.coverage_simplify] require a valid coverage;
    [`coverage_clean`][gometry.coverage_clean] rebuilds a near-coverage.

<a id="cell-set-algebra"></a>

## Cell-set algebra (all four grids)

Use [`CellArray.union`][gometry.CellArray.union] (`|`),
[`CellArray.intersection`][gometry.CellArray.intersection] (`&`), and
[`CellArray.difference`][gometry.CellArray.difference] (`-`) for H3, S2, geohash, and tile
cell IDs. At least one operand must be a typed cell or `CellArray`; it selects
the grid for raw IDs, tokens, and iterables on the other side. Two raw operands
cannot identify a grid, and operands from different grids are rejected. Missing
entries inside an iterable or `CellArray` are skipped; use an empty iterable for
an empty set.

These operations use each grid's hierarchy, not its polygon geometry. Contained
cells are absorbed, complete sibling groups merge into parents, and results use
the grid's public identity order. H3 child IDs nest in their parent even though
their closed geographic polygons do not; use geometry predicates on
`cell.polygon` for spatial relationships.

```python exec="on" source="block" result="text"
import gometry as gm

a = gm.h3_cover(gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart')), resolution=5)
b = gm.h3_cover(gm.box(21.0, 52.0, 23.0, 54.0, space=gm.Space(crs=4326, model='chart')), resolution=5)
print("h3 intersection:", len(a & b))
mixed = a | gm.h3_cover(gm.box(21.0, 52.0, 23.0, 54.0, space=gm.Space(crs=4326, model='chart')), resolution=6)
print("h3 mixed-res union resolutions:", sorted({c.resolution for c in mixed}))
print("s2 union sample:", len(
    gm.s2_cover(gm.box(20.0, 51.0, 21.0, 52.0, space=gm.Space(crs=4326, model='chart')), level=8)
    | gm.s2_cover(gm.box(21.0, 52.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart')), level=8)
))

```

S2 IDs nest as ranges. Intersecting an ancestor with a descendant keeps
the finer cell; subtracting a descendant splits the ancestor exactly.

```python exec="on" source="block" result="text"
import gometry as gm
cell = gm.S2Cell(13.4, 52.5, level=10)
children = cell.children()
print('union:', list(gm.CellArray(children[:2]) | children[2:]) == [cell])
print('intersection:', [c.level for c in gm.CellArray([cell]) & children[:2]])
print('difference:', len(gm.CellArray([cell]) - children[:1]), 'cells remain')

```

## S2 coverings: fixed levels and adaptive budgets

Use a fixed level for uniform cells or adaptive refinement for a mixed-level
cover under a budget.

### A budget and a rule

`gm.s2_cover(geom, level=...)` materializes cells only at the requested level.
It never coarsens to fit `max_cells`. Fixed and adaptive modes use the same
four `cell_rule` values:

```python exec="on" source="block" result="text"
import gometry as gm
area = gm.box(20.0, 51.0, 22.0, 53.0, space=gm.Space(crs=4326, model='chart'))
cov = gm.s2_cover(area, level=8, max_cells=64)
print('# cells:', len(cov))
print('levels present:', sorted({c.level for c in cov}))

```

Omit `level` to use adaptive refinement through the same
[`gm.s2_cover`][gometry.s2_cover] operation. `target_cells`, `min_level`,
`max_level`, and `level_mod` control that mode. The target guides refinement
but is not a hard limit; the legal minimum cover can exceed it. Refinement may
retain coarser cells within the requested level range when children would
exceed `max_cells`. A fixed `level` cannot be combined with non-default
adaptive controls.

An adaptive `overlap` cover of isolated points tries the finest level of the
form `min_level + k * level_mod` up to `max_level` first. It steps back as
needed to fit all the closed contacts together, counting shared cells once.
For example, with `min_level=1`, `level_mod=2` and `max_level=30`, the
finest eligible level is 29. Spherical lines and areas instead refine the
boundary together from `min_level`, keeping the previous complete cover if
the next step does not fit. Fully covered cells can stay coarser. Neither
approach assumes a finer published corner lies on the coarser published arc.

Both S2 modes default `max_cells` to `1_000_000`; grouped calls apply it to the
total returned cells. Discarded candidates do not consume the cap. Pass
`max_cells=None` for an unlimited cover (bounded only by memory). The cap does
not bound classifier or traversal CPU work. The cells are spatial keys
materialized according to `cell_rule`; exact geometry predicates remain free
functions such as `gm.covers` and [`gm.contains`][gometry.contains] with its
coordinate-keyword form.

## Geohash and XYZ tiles

Geohash and XYZ tile covers use the cells' longitude/latitude rectangles,
not a separate approximation of the cells. Both grids use the same
[`CellArray`][gometry.CellArray] API as H3 and S2.

When assigning a geographic point to a tile, gometry uses the same binary64
edges it returns for the tile footprint. At shared edges a tile includes its
west and north edges and excludes its east and south edges. Independently
calculated Web Mercator bounds can round differently near an edge.

```python exec="on" source="block" result="text"
import gometry as gm
point = gm.Point(13.4, 52.5, space=gm.Space(crs=4326, model='chart'))
print('geohash:', gm.GeohashCell(point, precision=6).token)
print('tile:', gm.Tile(point, zoom=12).token)
area = gm.box(13.2, 52.4, 13.6, 52.6, space=gm.Space(crs=4326, model='chart'))
cov = gm.geohash_cover(area, precision=5, cell_rule='overlap')
print('# geohash cells:', len(cov))
print('covers a point:', gm.covers(area, gm.Point(13.4, 52.5, space=gm.Space(crs=4326, model='chart'))))
tiles = gm.tile_cover(area, zoom=10)
print('# tiles:', len(tiles), 'first quadkey:', tiles[0].token)

```

A geohash or tile cover is built as a **uniform single-depth tiling** —
every cell is the same precision/zoom, which makes the returned `CellArray` a
uniform spatial key. Exact predicates test the source geometry supplied by the caller;
token lookup alone is not the answer. Cell-set methods operate on the returned
`CellArray` directly.

[`GeohashCell`][gometry.GeohashCell] and `Tile` carry the full cell surface — `center`,
`polygon`, `area`, `parent`/`children`/`neighbors`, ordering, and pickle —
and `CellArray` adds the set operations (`cells.compact()` /
`cells.uncompact(depth)`) while H3 vertex/edge arrays expose only their valid
topological surfaces. `Tile` keeps the quadkey constructor
(`gm.Tile('0313102310')`).

The square Web Mercator tile grid ends at ±85.0511287798066°, even where the
projection itself is finite. `Tile`, `tile_cells` and `tile_bounding_cell`
reject positions or bounds outside that closed band. They never clamp.

`tile_cover` checks each point, line and polygon (shell and holes together)
before applying any cell rule. It checks the occupied latitude range, not
just the vertices. For example, the spherical arc from (0°, 85°) to
(60°, 85°) reaches about 85.67° north and raises `InvalidGeometryError`;
the straight Chart edge stays at 85° and fits.

Only a part that covers the north pole may extend beyond the northern edge;
the same rule applies independently in the south. A pole in another part
doesn't count, nor does a pole excluded by a hole. A line to a pole can
therefore include intermediate vertices outside the grid. The rule still
selects only existing tiles: a lone pole gives an empty cover.

## Aggregate by cell, then refine

Cell arrays provide global bucketing, while a spatial index provides exact
polygon refinement. The grid step groups rows before the geometry predicate.

```python exec="on" source="block" result="text"
import gometry as gm

lons = [2.3479, 2.3490, 2.3600, 2.3470]
lats = [48.8589, 48.8590, 48.8650, 48.8580]
points = gm.points(lons, lats, space=gm.Space(crs=4326, model='chart'))

h3_cells = gm.h3_cells(lons, lats, resolution=8)
unique_h3, counts = h3_cells.value_counts()
codes, unique_for_codes = h3_cells.factorize()

s2_cells = gm.s2_cells(lons, lats, level=12)
unique_s2, _ = s2_cells.value_counts()

districts = gm.GeometryArray([
    gm.box(2.34, 48.85, 2.35, 48.86, space=gm.Space(crs=4326, model='chart')),
    gm.box(2.35, 48.86, 2.37, 48.87, space=gm.Space(crs=4326, model='chart')),
])
point_to_district = gm.SpatialIndex(districts).query(points, predicate="within")

print("H3 counts:", list(zip(unique_h3.token, counts.tolist())))
print("H3 codes:", codes.tolist(), "unique rows:", len(unique_for_codes))
print("unique S2 cells:", len(unique_s2))
print("refined district rows:", point_to_district.values.tolist())

```

[`value_counts()`][gometry.CellArray.value_counts] is the direct aggregation primitive. [`factorize()`][gometry.CellArray.factorize] is the
handoff shape for pandas/NumPy-style grouping: `codes[i]` points at a row in the
returned unique `CellArray`.

Join on cell equality when you mean *same bin*. For district membership,
match the original geometries as above, not the bins.

## Render point counts as a cluster layer

For one map marker per occupied cell, assign WGS 84 longitude and latitude
points (in degrees) to H3 cells in bulk. Count rows per cell and use the cell
centres as the marker geometry. The centres are not averages of the points;
changing the resolution changes the bins. Count the dataset before selecting
individual tiles so a cell keeps the same count across tile boundaries.

```python exec="on" source="block" result="text"
import gometry as gm

space = gm.Space(crs=4326)
points = gm.points([-73.9857, -73.9856, -73.9855], [40.7484, 40.7485, 40.7486], space=space)
cells = gm.h3_cells(points, resolution=8)
occupied, counts = cells.value_counts()
clusters = gm.Features.from_columns(
    occupied.center,
    columns={"point_count": counts, "cell": occupied.token},
)
tile = gm.Tile(x=1206, y=1539, zoom=12)
payload = gm.to_mvt(clusters, tile=tile, layer="clusters")
local = gm.from_mvt(payload, layer="clusters")
print(sum(local.features.column("point_count")))
```

The example uses nonempty XY points. [`value_counts`][gometry.CellArray.value_counts]
counts the cells, and [`center`][gometry.CellArray.center] and
[`token`][gometry.CellArray.token] produce the point and string columns in
that same order. Use the tokens, not cell objects, for tile attributes.
The [MVT encoder](../ecosystem/vector-tiles.md#clipping-buffer-and-grid-rounding)
projects the centres to Web Mercator and clips and quantises them for the tile.

## Ordering & locality

A [space-filling curve](https://en.wikipedia.org/wiki/Hilbert_curve) threads a
single line through a 2-D grid. Encoding each geometry as its position along that
curve produces an **integer key whose sorted blocks tend to cluster nearby
locations** for [GeoParquet](https://geoparquet.org/) row-group packing, spatial
shuffles, and index builds. Numeric key distance is not geographic distance:
every curve has discontinuities, so use bounds or exact predicates for spatial
decisions.

gometry exposes one keying and sorting API with an explicit `curve=` choice.
S2 and tile cell identifiers also encode locality-preserving orderings:

- **Hilbert** — the default `curve='hilbert'`, a recursive locality-preserving
  order.
- **Morton (Z-order)** — `curve='morton'`. Cheaper to compute (bit
  interleave), with one diagonal jump per quadrant — the [Z-order curve](https://en.wikipedia.org/wiki/Z-order_curve).

### Keys from geometries

[`spatial_key`][gometry.GeometryArray.spatial_key] discretizes each row's
bounding-box center onto a `2**level × 2**level` grid over one shared frame, the
array's [`total_bounds`][gometry.GeometryArray.total_bounds] unless `bounds=` is
given, and returns its position along the selected curve. Keys compare only
within one frame, so pass the same `bounds=` when keying separate arrays.
Sorting keys tends to group nearby locations into blocks, but numerically close
keys can be geographically distant at curve discontinuities.

```python exec="on" source="block" result="text"
import gometry as gm
cities = gm.GeometryArray([gm.Point(-0.13, 51.51), gm.Point(2.35, 48.86), gm.Point(-73.94, 40.72), gm.Point(-74.01, 40.71)])
keys = cities.spatial_key(level=16)
print(repr(keys))

```

The default `level=16` is **gometry's default only**. GeoParquet does not define a
Hilbert level or a canonical key algorithm. Bit-identical ordering across tools
requires matching bounds, level, quantization, coordinate convention, and
algorithm. Another writer may use different defaults.

### Sorting an array

[`sort_by_spatial_key`][gometry.GeometryArray.sort_by_spatial_key] returns the
array reordered by the selected key, so sorted blocks tend to hold nearby
geometries — useful packing for row-group min/max filters and block reads. It is
not a spatial predicate or a distance order.

```python exec="on" source="block" result="text" interactive="off"
import gometry as gm

grid = gm.GeometryArray([gm.Point(x, y) for y in range(4) for x in range(4)])
ordered = grid.sort_by_spatial_key(level=8)
print([(round(p.x), round(p.y)) for p in ordered])

```

```python exec="on" html="true"
from _figures import curve_through, panels
import gometry as gm

grid = gm.GeometryArray([gm.Point(x, y) for y in range(8) for x in range(8)])
print(panels([
    ("sort_by_spatial_key()", curve_through(grid, curve="hilbert", level=3)),
    ("sort_by_spatial_key(curve='morton')", curve_through(grid, curve="morton", level=3)),
]))

```

The sorted order can be written to GeoParquet or passed to [`gm.SpatialIndex`][gometry.SpatialIndex]; each
block then contains a spatially compact run of geometries.

### The grids are curves too

S2, tile, and geohash identifiers encode these orderings, so sorting their keys
can provide the same block-locality benefit. It does not make numeric differences
geographic distances or remove discontinuities:

- **[S2](https://s2geometry.io/) cell ids are Hilbert order.** `sorted(s2_cells)`
  tends to group spatial neighbors because an S2 id is the cell's position along
  a face Hilbert curve. The cell-set algebra relies on its range hierarchy.
- **Tile ids and [quadkeys](https://learn.microsoft.com/en-us/bingmaps/articles/bing-maps-tile-system) are Morton order.** A `Tile`'s packed id interleaves
  [`x`][gometry.Tile.x]/[`y`][gometry.Tile.y] so it sorts in quadkey order; [`tile.morton`][gometry.Tile.morton] is that index directly.
- **[Geohash](https://en.wikipedia.org/wiki/Geohash) token order is a Z-ish curve.**
  Base-32 tokens sort lexicographically into an order that tends to preserve
  locality, which is why a `GeohashCell` token carries that ordering directly.

Geometry arrays use `spatial_key()` for GeoParquet or index packing, with
`curve='morton'` selecting Morton order. Cell identities carry their grid's
ordering directly.

## Point geocodes

[Open Location Code](https://github.com/google/open-location-code) (plus codes)
and OSM shortlinks are compact point codes rather than cell systems. gometry
exposes them as direct, codec-named functions:

```python exec="on" source="block" result="text"
import gometry as gm

code = gm.pluscode_encode(8.628, 47.366)
print("plus code:", code)
print("cell:", gm.pluscode_polygon(code).bounds)

link = gm.osm_shortlink_encode(13.365, 52.5077, zoom=17)
print("shortlink:", link)
print("decoded:", gm.osm_shortlink_location(link))

```

`pluscode_encode` accepts a `Point` or `GeometryArray` (CRS-aware), as well as
coordinate columns. [`pluscode_shorten`][gometry.pluscode_shorten] and
[`pluscode_recover`][gometry.pluscode_recover] accept a `Point` reference or
broadcast longitude and latitude columns; one scalar code is applied to each
coordinate row. [`osm_shortlink_location`][gometry.osm_shortlink_location]
accepts the legacy `@` spelling.

`pluscode_polygon` returns a planar CRS84 rectangle. Its east edge can be
+180°: `6VGX0000+` spans 179° to 180°. Encoding a shared edge chooses the
cell to the north or east, using those same floating-point bounds. Longitude
+180° encodes like −180°; latitude +90° stays in the northernmost row.

Coming from h3-py or s2sphere? See [Migrating](../migrating/index.md#coming-from-h3-py-s2sphere).

## See also

- [Spatial indexing](indexing.md) — candidate vs exact refine on geometry, and
  rebuilding an index after a spatial sort.
- [Arrow & storage](../ecosystem/arrow.md) — exporting cell IDs and geohash tokens
  as Arrow columns without retaining grid-kind metadata.
- [The mental model](../mental-model.md) — the three operation models.
- [API: h3_cover][gometry.h3_cover] · [s2_cover][gometry.s2_cover] ·
  [H3Cell][gometry.H3Cell] · [S2Cell][gometry.S2Cell] ·
  [SpatialIndex][gometry.SpatialIndex] ·
  [GeometryArray.spatial_key][gometry.GeometryArray.spatial_key] ·
  [GeometryArray.sort_by_spatial_key][gometry.GeometryArray.sort_by_spatial_key]
