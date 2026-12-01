"""Export nullable PostGIS geography to native GeoArrow points with equivalent space and IDs."""

import gometry as gm
from arro3.core import Array, DataType

BATCH = 1024
SQL = 'SELECT id,p FROM pg_temp.locations ORDER BY id'


async def prepare(driver, db):
    await db.execute('CREATE TEMP TABLE locations(id int, p geography(Point,4326))')
    await db.execute(
        'INSERT INTO pg_temp.locations SELECT i, CASE WHEN i%13<>0 THEN ST_SetSRID(ST_Point(i/8192.0,-i/8192.0),4326)::geography END FROM generate_series(1,8192)i'
    )
    if driver == 'asyncpg':
        schema = await db.fetchval(
            "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname='postgis'"
        )
        await db.set_type_codec(
            'geography', schema=schema, encoder=bytes, decoder=bytes, format='binary'
        )
    crs = gm.CRS(4326)
    expected = [
        (i, None if i % 13 == 0 else {'x': i / 8192, 'y': -i / 8192})
        for i in range(1, 8193)
    ]

    def points(wire):
        return Array.from_arrow(
            gm.from_wkb(
                Array(wire, type=DataType.large_binary()),
                srids={4326: crs},
                convention='postgis_geography',
            )
        )

    def columns(records):
        return Array([r[0] for r in records], type=DataType.int32()), points([
            r[1] for r in records
        ])

    async def run():
        batches = []
        async with db.transaction() as tx:
            if driver == 'gres':
                # The column's type modifier already fixes the GeoArrow layout and CRS.
                async with tx.stream_arrow(SQL, fetch_size=BATCH) as stream:
                    return [
                        (batch.column(0), batch.column(1)) async for batch in stream
                    ]
            elif driver == 'asyncpg':
                cursor = await db.cursor(SQL)
                while records := await cursor.fetch(BATCH):
                    batches.append(columns(records))
            else:
                async with db.cursor(name='points_export', binary=True) as cursor:
                    await cursor.execute(SQL)
                    while records := await cursor.fetchmany(BATCH):
                        batches.append(columns(records))
        return batches

    def unpack(batches):
        result = []
        for ids, geometry in batches:
            values = gm.from_arrow(geometry)
            if (
                ids.type != DataType.int32()
                or values.crs != crs
                or values.space.model != 'spherical'
                or geometry.field.metadata.get(b'ARROW:extension:name')
                != b'geoarrow.point'
            ):
                raise ValueError(
                    'lost the declared GeoArrow point layout, CRS or spherical edge model'
                )
            result.extend(zip(ids.to_pylist(), geometry.to_pylist(), strict=True))
        return result

    return run, unpack, expected
