---
description: Query PostGIS with Gres and gometry, match CRSs to database SRIDs, use spatial indexes, and transfer GeoArrow or EWKB data.
---

# PostGIS

Gres transfers [PostGIS](https://postgis.net/documentation/) `geometry` and `geography` in binary. The `postgis` extra decodes them as [gometry](https://gometry.monicz.dev/) objects with the database's CRS and edge model. For [raw EWKB](#exact-ewkb-transport) without `gometry`, use `Decoding(geometry='exact')`.

```bash
uv add 'gres[postgis]'
```

The target database needs `CREATE EXTENSION postgis` with its types and functions on the session's `search_path`.

## Example

```{.python data-min-python="3.14"}
import asyncio

import gometry as gm
from gres import Connection, scalar

# geometry(..., 4326): longitude and latitude joined by straight edges
WGS84 = gm.Space(crs=4326, model='planar')
# geography: great-circle edges
GEODETIC = gm.Space(crs=4326, model='spherical')


async def main() -> None:
    async with Connection() as db:
        await db.execute("""
            CREATE TEMP TABLE station(
                id int PRIMARY KEY,
                name text NOT NULL,
                location geometry(Point, 4326) NOT NULL
            );
            CREATE INDEX ON station USING gist ((location::geography));
        """)
        await db.copy_from_rows(
            'station',
            [
                (1, 'Harbour', gm.Point(10.74, 59.91, space=WGS84)),
                (2, 'Airport', gm.Point(11.10, 60.19, space=WGS84)),
                (3, 'Bergen', gm.Point(5.32, 60.39, space=WGS84)),
            ],
            columns=['id', 'name', 'location'],
        )

        here = gm.Point(10.75, 59.92, space=GEODETIC)
        nearby = await db.fetch_all(
            t"""SELECT name FROM station
                WHERE ST_DWithin(location::geography, {here}, 50000)
                ORDER BY location::geography <-> {here}""",
            row=scalar(str),
        )
        print(nearby)  # ['Harbour', 'Airport']

        harbour = await db.fetch_one(
            'SELECT location FROM station WHERE id = 1',
            row=scalar(gm.Geometry),
        )
        print(harbour.space.model, harbour.crs)  # planar EPSG:4326


asyncio.run(main())
```

The table stores planar points. Casting `location` to `geography` matches the spherical `here` parameter and gives `ST_DWithin` a radius in meters. The GiST index on that cast supports both the radius filter and `<->` ordering.

## `geometry`, `geography`, and gometry models

| PostGIS type | gometry model | Edges between vertices | Distance and area units in PostGIS |
| --- | --- | --- | --- |
| `geometry` | `planar` | Straight lines in the stored coordinates | The CRS's units: degrees for EPSG:4326, meters for most projected CRSs |
| `geography` | `spherical` | Great-circle arcs | Meters and square meters |

A model mismatch raises `EncodingError`. The gometry [`chart` model](https://gometry.monicz.dev/mental-model/) has no PostGIS counterpart. Reinterpret it with `with_space(...)` before binding. See the [PostGIS geography guide](https://postgis.net/docs/using_postgis_dbmanagement.html#PostGIS_Geography) for the trade-offs between `geography` and `geometry`.

## SRIDs and coordinate reference systems

An SRID identifies a row in `spatial_ref_sys`, not necessarily an EPSG code. Resolving a gometry CRS requires `SELECT` on that table. [Exact EWKB transport](#exact-ewkb-transport) bypasses the lookup.

- **Reading:** nonzero SRIDs resolve to the authority code (`EPSG:4326`) when known to gometry, or the stored WKT/PROJ definition. SRID 0 produces a CRS-less value; missing SRIDs raise `DecodingError`.
- **Writing:** Gres checks CRS equivalence in the X/Y order used by Gometry. An authority match alone does not establish equivalence, even at confidence 100. Without a declared destination SRID, zero matches raise `EncodingError`; multiple matches require [`SpatialParameter(value, srid)`][gres.SpatialParameter] for scalar values. Values without a CRS send SRID 0.
- **No implicit reprojection:** Gres never transforms coordinates. Reproject with gometry's [`to_space`](https://gometry.monicz.dev/guide/crs/) or PostGIS's [`ST_Transform`](https://postgis.net/docs/ST_Transform.html). Binding a mismatched CRS to a typed column such as `geometry(Point, 4326)` raises `DataError`.

Typed columns such as `geometry(Point, 4326)` enforce kind and SRID and let Gres read a single CRS definition.

On `INSERT`, PostgreSQL does not report the column's SRID for parameters. A value with SRID 0 takes the column's SRID **without transforming coordinates**. Attach a gometry `Space` to specify the source CRS. Store coordinate epochs separately: EWKB has no epoch field.

### Custom SRIDs

Gres reuses the `spatial_ref_sys` rows a session has read. After an autocommit `INSERT` of a new SRID, a parameter wrapped in `SpatialParameter(value, srid)` and a column declaring that SRID find the new row without further action. A result with no declared SRID, such as `ST_GeomFromEWKT(...)`, can raise `DecodingError` until you call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration).

## Query with spatial indexes

- A [GiST index](https://postgis.net/workshops/postgis-intro/indexing.html) stores bounding boxes; `&&` returns bounding-box candidates, not exact intersections.
- [`ST_Intersects`](https://postgis.net/docs/ST_Intersects.html) and [`ST_DWithin`](https://postgis.net/docs/ST_DWithin.html) can use the index to narrow the search before checking exact matches. For a radius search, use `ST_DWithin(a, b, r)` instead of `ST_Distance(a, b) < r`, which cannot use the index.
- Queries casting `location::geography` need an expression index on that cast, as in the example above.

## Extents: `box2d` and `box3d`

[`ST_Extent`](https://postgis.net/docs/ST_Extent.html) and [`ST_3DExtent`](https://postgis.net/docs/ST_3DExtent.html) return `box2d` and `box3d` values as float tuples in [GeoJSON `bbox`](https://datatracker.ietf.org/doc/html/rfc7946#section-5) / gometry `bounds` order.

Use the temporary table inside the [station example](#example) before the connection closes:

```{.python .partial}
extent = await db.fetch_one(
    'SELECT ST_Extent(location) FROM station',
    row=scalar(tuple[float, float, float, float]),
)
print(extent)  # (5.32, 59.91, 11.1, 60.39)
coverage = gm.box(*extent, space=WGS84)
```

- **Order:** `(xmin, ymin, xmax, ymax)` for `box2d`; `(xmin, ymin, zmin, xmax, ymax, zmax)` for `box3d`. The same tuples and PostGIS `BOX(...)` strings bind as parameters; an empty extent returns `None`.
- **No SRID:** attach a `Space` in Python or use `ST_SetSRID(ST_Extent(location)::geometry, 4326)` in SQL.
- **Precision:** PostGIS transmits boxes as text, which can round bounds; use [`ST_XMin`](https://postgis.net/docs/ST_XMin.html) and siblings for exact floats.
- **Arrow:** `stream_arrow` emits GeoArrow `geoarrow.box` structs (`xmin`, `ymin`, `xmax`, `ymax`, plus `zmin`/`zmax` for `box3d`).

## GeoArrow and COPY

### Read PostGIS columns as GeoArrow

`stream_arrow` emits PostGIS columns as [GeoArrow](https://geoarrow.org/). gometry's [`from_arrow`](https://gometry.monicz.dev/ecosystem/arrow/) also restores PostGIS curve and surface types. The column's type modifier chooses the layout before any rows arrive:

| PostGIS column | GeoArrow encoding |
| --- | --- |
| Single point, line, or polygon kind (or multi form), e.g. `geometry(Point,4326)` or `geography(MultiPolygonZ)` | Native layout (`geoarrow.point`, etc.) with the column's dimensions |
| Curves, surfaces, geometry collections, or untyped columns | `geoarrow.wkb` |

- **CRS:** Gres resolves the column's SRID via `spatial_ref_sys` and gometry. For expressions without a declared SRID (such as `ST_Transform(geom, 3857)`), Gres uses the first non-`NULL` value it sees during read-ahead.
- **Read-ahead:** before exposing the schema at context entry, Gres reads batches until all CRSs resolve, the result ends, or the batches total at least 64 MiB. It then replays those batches in order. Unresolved `geometry` fields have no CRS; unresolved `geography` fields default to WGS 84. A later CRS mismatch raises `DecodingError`. For long runs of leading `NULL`s, specify the CRS in `schema=` or use `geometry='exact'`.
- **Edges:** `geometry` uses planar edges; `geography` uses spherical edges (polygon interiors on the left of rings).
- **Overrides and nested fields:** pass a GeoArrow field in `schema=` (e.g. `geoarrow.wkb`) to override one column. PostGIS arrays and composite fields stay exact EWKB unless overridden in `schema=`.
- **Arrays:** `fetch_arrow` and `stream_arrow` accept a list of GeoArrow items in `schema=` for a `geometry[]` or `geography[]` column, such as `List<geoarrow.point>`; use one list level per array dimension. `copy_from_arrow` loads the same layout.
- **Layout:** native output uses separated coordinate arrays and 32-bit list offsets (interleaved coordinates and 64-bit offsets are accepted on import); WKB supports 32-bit and 64-bit binary offsets.
- Pass `geometry='exact'` to stream Arrow `large_binary` EWKB with `gres.postgis` metadata (preserving mixed SRIDs in one column; see [Exact EWKB transport](#exact-ewkb-transport)).

### Load spatial data with COPY

`copy_from_rows` accepts gometry objects and exact EWKB carriers. Because row COPY inspects the destination column's SRID, copying a CRS-less gometry value into `geometry(Point, 4326)` raises `EncodingError`.

`copy_from_arrow` loads GeoArrow, WKB, or EWKB columns:

- GeoArrow converts to the destination PostGIS type: declared destination SRIDs are verified and applied; undeclared destinations require an unambiguous match in `spatial_ref_sys`.
- Plain WKB/EWKB follows the destination type; `gres.postgis` field metadata must match the destination family. When copying exact EWKB across databases, ensure matching SRID definitions.
- Async iterables exposing an Arrow `schema` attribute let Gres prepare conversions (or skip CRS lookups for exact EWKB) before pulling batches.

### Exchange features with gometry

Use `features = gm.from_arrow(await db.fetch_arrow(sql))` to work with a query result in gometry. For a round trip without PyArrow, keep the original Arrow table and pass it to `copy_from_arrow`.

With `SyncConnection`, gometry can also read batches directly from an open stream:

```python
import gometry as gm
from gres import SyncConnection, scalar

with SyncConnection() as db:
    db.execute("""
        CREATE TEMP TABLE site(id int, location geometry(Point, 4326));
        CREATE TEMP TABLE site_copy(LIKE site);
        INSERT INTO site VALUES (1, ST_Point(10.75, 59.91, 4326));
    """)

    table = db.fetch_arrow('SELECT id, location FROM site')
    features = gm.from_arrow(table)

    with db.stream_arrow('SELECT id, location FROM site') as stream:
        streamed = gm.to_geojson(gm.from_arrow_batches(stream))
    assert streamed == gm.to_geojson(features)

    print(db.copy_from_arrow('site_copy', table).row_count)  # 1
    copied = db.fetch_one(
        'SELECT ST_AsText(location) FROM site_copy', row=scalar(str)
    )
    print(copied)  # POINT(10.75 59.91)
```

To write changed features instead, install `gometry[arrow]` and pass `features.to_arrow()` to `copy_from_arrow`. Match the output field names to the target columns.

## Exact EWKB transport

Use [`Decoding(geometry='exact')`][gres.Decoding] for [`EwkbGeometry`][gres.EwkbGeometry] and [`EwkbGeography`][gres.EwkbGeography] row values. These carriers preserve EWKB bytes (including SRID and Z/M ordinates), require neither `gometry` nor `SELECT` on `spatial_ref_sys`, and bind only to their own family. For Arrow's binary representation, use `stream_arrow(..., geometry='exact')` instead.

To select exact decoding for just one column, request `scalar(EwkbGeometry)` or `scalar(EwkbGeography)`, or annotate the corresponding field in a typed row. An explicit geometry mode on the connection or call takes precedence. A [column constructor](queries.md#column-conversions) can rewrap the bytes in the other carrier, but that doesn't perform a PostGIS cast. Use `::geometry` or `::geography` in SQL to change families on the server.

Read `value.geometry_type` to identify the shape without parsing the bytes. `EwkbGeometry` returns a [`GeometryType`][gres.GeometryType] name such as `'Point'`, `'CircularString'` or `'TIN'`. `EwkbGeography` returns the narrower [`GeographyType`][gres.GeographyType]: points, lines, polygons, their multi forms and geometry collections.

## Curves and surfaces

Gres preserves SRID and Z/M ordinates in byte-for-byte round trips of gometry's `CircularString`, `CompoundCurve`, `CurvePolygon`, `MultiCurve`, `MultiSurface`, `PolyhedralSurface`, `TIN`, and `Triangle`.

Use the imports from the [station example](#example) with an open connection `db`:

```{.python .partial}
arc = await db.fetch_one(
    "SELECT 'CIRCULARSTRING(0 0, 1 1, 2 0)'::geometry",
    row=scalar(gm.CircularString),
)
print(arc.length)  # 3.141592653589793
print(type(arc.linearize()).__name__)  # LineString
```

- **Exact arcs:** gometry computes length, area, bounds, and centroid from the true arcs (`gm.length(arc, metric='cartesian')` measures in degrees on geographic CRSs).
- **Straight-edge operations:** buffers, overlays, and other straight-edge operations raise `GeometryTypeError` directing you to `linearize()` (equivalent to SQL [`ST_CurveToLine`](https://postgis.net/docs/ST_CurveToLine.html)). See gometry's [Curves & surfaces](https://gometry.monicz.dev/guide/curves/).
- **Planar only:** PostGIS `geography` stores neither curves nor surfaces.
- **Arrow:** curves and surfaces stream as `geoarrow.wkb` (restored by `copy_from_arrow` and gometry's `from_arrow`; linearize in gometry before exporting to GeoPandas/Shapely).

## Values as stored

Gres does not validate or repair geometries: Z/M ordinates, empty geometries, SRIDs, and invalid rings round-trip as stored. Check validity with [`ST_IsValid`](https://postgis.net/docs/ST_IsValid.html) or gometry's [validation guide](https://gometry.monicz.dev/guide/validation/). SQL `NULL` is `None`. For `geometry[]` and `geography[]` arrays, see [Arrays](types.md#arrays).
