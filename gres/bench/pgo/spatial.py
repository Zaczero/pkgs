"""Consume streamed Arrow columns from actual nullable PostGIS geometry, checking EWKB per row.

Exact transport trains the native EWKB column path that the GeoArrow default also runs;
the GeoArrow conversion itself belongs to Gometry.
"""

import asyncio
import hashlib
import json
from pathlib import Path
from struct import pack

from gres import Connection, _lib


def native_sha256() -> str:
    with Path(_lib.__file__).open('rb') as image:
        return hashlib.file_digest(image, 'sha256').hexdigest()


async def sample():
    reads = 0
    async with Connection() as db:
        await db.execute(
            'CREATE TEMP TABLE pgo_points (id integer, p geometry(Point,4326))'
        )
        await db.execute(
            'INSERT INTO pgo_points SELECT i, CASE WHEN i % 13 <> 0 THEN ST_SetSRID(ST_Point(i/4096.0,-i/4096.0),4326) END FROM generate_series(1,4096) i'
        )
        # Numeric endian marker and the EWKB SRID bit are part of the interchange contract.
        for _ in range(4):
            i = 1
            async with db.stream_arrow(
                'SELECT id,p FROM pgo_points ORDER BY id',
                fetch_size=256,
                geometry='exact',
            ) as stream:
                async for batch in stream:
                    for key, blob in zip(
                        batch.column(0).to_pylist(),
                        batch.column(1).to_pylist(),
                        strict=True,
                    ):
                        if key != i:
                            raise ValueError('spatial stream lost ordering')
                        if i % 13:
                            if not blob or blob[0] not in (0, 1):
                                raise ValueError('invalid EWKB byte order')
                            expected = pack(
                                ('<' if blob[0] else '>') + 'BIIdd',
                                blob[0],
                                0x20000001,
                                4326,
                                i / 4096,
                                -i / 4096,
                            )
                        else:
                            expected = None
                        if blob != expected:
                            raise ValueError(
                                'spatial stream changed SRID, point or null'
                            )
                        i += 1
            if i != 4097:
                raise ValueError('spatial stream lost rows')
            reads += 1
    return {'units': reads, 'native_sha256': native_sha256()}


if __name__ == '__main__':
    print(json.dumps(asyncio.run(sample())))
