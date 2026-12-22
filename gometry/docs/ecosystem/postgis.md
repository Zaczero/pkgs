---
description: Read a PostGIS parcel with Gres, calculate a setback in meters with gometry, and save the result.
---

# PostgreSQL & PostGIS

Read PostGIS `geometry` and `geography` columns as gometry values with
[Gres](https://gres.monicz.dev/), then bind the results back to SQL without
handling WKB yourself. **A buffer of 3 means 3 meters** for the parcel below
because its projected CRS uses meters. For longitude and latitude or a CRS
with other units, see [CRS, units & measurement](../guide/crs.md).

## Calculate and save a parcel setback

Use Python 3.14 or newer and a database with PostGIS enabled. The script
creates a temporary table and needs permission to create it.
[Set the PostgreSQL connection variables](https://gres.monicz.dev/quickstart/)
and install Gres with its gometry extra:

```bash
uv add 'gres[postgis]'
```

Save this as `parcel.py` and run `uv run python parcel.py`. The parcel is a
20 × 20 meter square in UTM zone 31N (EPSG:32631); the buildable area lies
3 meters inside its boundary.

```{.python .partial data-min-python="3.14"}
import asyncio

import gometry as gm
from gres import Connection, scalar


async def main() -> None:
    parcel_id = 7
    async with Connection() as db:
        await db.execute('''
            CREATE TEMP TABLE parcel (
                id integer PRIMARY KEY,
                boundary geometry(Polygon, 32631),
                buildable geometry(Polygon, 32631)
            )
        ''')
        await db.execute(t'''
            INSERT INTO parcel (id, boundary) VALUES (
                {parcel_id},
                ST_MakeEnvelope(448000, 5411000, 448020, 5411020, 32631)
            )
        ''')
        boundary = await db.fetch_one(
            t'SELECT boundary FROM parcel WHERE id = {parcel_id}',
            row=scalar(gm.Geometry),
        )
        buildable = boundary.buffer(-3)
        area = await db.fetch_one(
            t'''UPDATE parcel SET buildable = {buildable}
                WHERE id = {parcel_id}
                RETURNING ST_Area(buildable)''',
            row=scalar(float),
        )
        print(f'{area:.0f} m²')  # 196 m²


asyncio.run(main())
```

On Python 3.11–3.13, use [positional query parameters](https://gres.monicz.dev/quickstart/#positional-placeholders)
instead of template strings.

## Who owns what

Use PostGIS spatial indexes and SQL predicates to narrow a large table before
fetching rows. Use gometry for geometry work in Python. Gres resolves SRIDs
using the database's `spatial_ref_sys` and checks the value against the
PostGIS type when binding it. It does not reproject coordinates: use
[`to_space`](../guide/crs.md#with_space-vs-to_space) or PostGIS `ST_Transform`.

## Edge models

PostGIS `geometry` values use gometry's Planar model. `geography` values use
Spherical. PostGIS has no Chart type; if you need to write Chart geometry,
choose explicitly how to represent its edges before storing it.

EWKB does not carry a coordinate epoch. Store the decimal year in a separate
column if you need it when reading the geometry back.

The Gres [PostGIS guide](https://gres.monicz.dev/guide/spatial/) also covers
index-backed searches, streaming to Arrow, and `COPY`.

## Without Gres

With a database driver that exposes binary values, use `to_wkb(srid=...)` to
write EWKB and `from_wkb(payloads, srids=...)` to read it. Supply the
[database's SRID mapping](text-formats.md#the-database-boundary).
