"""Database and Gometry independently classify an interior across a geography bind."""

from __future__ import annotations

import asyncio
import json
import struct
import sys
from typing import TYPE_CHECKING, Any, assert_type, get_args

import pytest
from gres import (
    Decoding,
    EwkbGeography,
    EwkbGeometry,
    GeographyType,
    GeometryType,
    SpatialParameter,
    errors,
    scalar,
)

if TYPE_CHECKING:
    from conftest import Postgres


def test_exact_geometry_types() -> None:
    # A point has coordinates; the other empty shapes have a zero count.
    point = struct.pack('<BIdd', 1, 1, 1, 2)
    geometry: set[str] = set()
    geography: set[str] = set()
    # WKB types 13 and 14 are abstract (Curve and Surface).
    for code in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 16, 17):
        wkb = point if code == 1 else struct.pack('<BII', 1, code, 0)
        kind = assert_type(EwkbGeometry(wkb).geometry_type, GeometryType)
        geometry.add(kind)
        if code <= 7:
            shared = assert_type(EwkbGeography(wkb).geometry_type, GeographyType)
            assert shared == kind
            geography.add(shared)
        else:
            with pytest.raises(ValueError, match='geography'):
                EwkbGeography(wkb)
    assert geometry == set(get_args(GeometryType))
    assert geography == set(get_args(GeographyType))


def test_late_geoarrow_is_one_copy(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from arro3.core import DataType, Field

    # Gometry and arro3 exchange capsules; no PyArrow consumer is needed here.
    monkeypatch.setitem(sys.modules, 'pyarrow', None)
    pytest.importorskip('gometry')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; CREATE TEMP TABLE late_points(g geometry); '
                'CREATE TEMP TABLE copy_sizes(n bigint); '
                'CREATE FUNCTION pg_temp.copy_size() RETURNS trigger LANGUAGE plpgsql AS $$ '
                'BEGIN INSERT INTO copy_sizes SELECT count(*) FROM added; RETURN NULL; END $$; '
                'CREATE TRIGGER copy_size AFTER INSERT ON late_points REFERENCING NEW TABLE AS added '
                'FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.copy_size()'
            )
            async with db.stream_arrow('SELECT ST_Point(1,2,3857) AS g') as stream:
                exact = await anext(stream)
            field = Field(
                'g',
                DataType.large_binary(),
                metadata={
                    'ARROW:extension:name': 'geoarrow.wkb',
                    'ARROW:extension:metadata': '{"crs":"EPSG:4326"}',
                },
            )
            async with db.stream_arrow(
                'SELECT ST_Point(3,4,4326) AS g', schema={'g': field}
            ) as stream:
                computational = await anext(stream)

            async def mixed():
                yield exact
                yield computational

            assert (
                await db.copy_from_arrow('late_points', mixed(), columns=['g'])
            ).row_count == 2
            assert await db.fetch_all(
                'SELECT ST_SRID(g),ST_AsText(g) FROM late_points ORDER BY ST_X(g)',
                row=tuple,
            ) == [(3857, 'POINT(1 2)'), (4326, 'POINT(3 4)')]
            assert await db.fetch_all('SELECT n FROM copy_sizes', row=scalar(int)) == [
                2
            ]
            from arro3.core import Array, RecordBatch, struct_array

            await db.execute(
                'CREATE TYPE pg_temp.station AS (g geometry(Point,4326)); CREATE TEMP TABLE stations(v pg_temp.station)'
            )
            wkb = computational.column(0).to_pylist()[0]
            masked = struct_array(
                [Array([b'not WKB', wkb], type=field)],
                fields=[field],
                mask=Array([True, False], type=DataType.bool()),
            )
            await db.copy_from_arrow(
                'stations',
                RecordBatch.from_arrays([masked], names=['v']),
                columns=['v'],
            )
            assert await db.fetch_all(
                'SELECT record_send(v) IS NULL,ST_AsEWKT((v).g) FROM stations ORDER BY v IS NULL DESC',
                row=tuple,
            ) == [(True, None), (False, 'SRID=4326;POINT(3 4)')]
            output = Field('v', DataType.struct([field]))
            async with db.stream_arrow(
                'SELECT v FROM stations ORDER BY v IS NULL DESC', schema={'v': output}
            ) as stream:
                nested = await anext(stream)
            assert nested.column(0).to_pylist() == [None, {'g': wkb}]
            assert nested.field(0).equals(output)
            await db.copy_from_arrow('stations', nested, columns=['v'])
            assert await db.fetch_one(
                'SELECT count(*),count(v),max(ST_SRID((v).g)) FROM stations', row=tuple
            ) == (4, 2, 4326)
            await db.execute(
                'CREATE TYPE pg_temp.gspan AS RANGE (SUBTYPE=geometry, MULTIRANGE_TYPE_NAME=pg_temp.gspans); CREATE TEMP TABLE spatial_extents(m pg_temp.gspans)'
            )
            spans_sql = (
                'SELECT pg_temp.gspans(pg_temp.gspan(ST_Point(3,4,4326),NULL)) AS m'
            )
            async with db.stream_arrow(spans_sql) as stream:
                range_item = stream.schema.field(0).type.value_field
            assert range_item is not None
            children = [
                field.with_name(c.name) if c.name in ('lower', 'upper') else c
                for c in range_item.type.fields or ()
            ]
            extent_type = DataType.large_list(
                range_item.with_type(DataType.struct(children))
            )
            async with db.stream_arrow(spans_sql, schema={'m': extent_type}) as stream:
                extent = await anext(stream)
            assert extent.column(0).to_pylist()[0][0]['lower'] == wkb
            await db.copy_from_arrow('spatial_extents', extent, columns=['m'])
            assert await db.fetch_one(
                'SELECT ST_AsEWKT(lower(m)),upper_inf(m) FROM spatial_extents',
                row=tuple,
            ) == ('SRID=4326;POINT(3 4)', True)
            # A GeoArrow conversion must not erase an explicitly supplied SQL domain identity.
            wrong = field.with_metadata(
                dict(field.metadata)
                | {b'gres.domain.schema': b'app', b'gres.domain.name': b'other'}
            )
            mislabeled = RecordBatch.from_arrays(
                [struct_array([Array([wkb], type=wrong)], fields=[wrong])], names=['v']
            )
            with pytest.raises(errors.EncodingError, match='domain identity'):
                await db.copy_from_arrow('stations', mislabeled, columns=['v'])
            required = Field('v', DataType.struct([field.with_nullable(False)]))
            async with db.stream_arrow(
                'SELECT v FROM stations ORDER BY v IS NULL DESC', schema={'v': required}
            ) as stream:
                assert (await anext(stream)).column(0).null_count == 2

            async def read_missing() -> None:
                async with db.stream_arrow(
                    'SELECT ROW(NULL)::pg_temp.station AS v', schema={'v': required}
                ) as stream:
                    await anext(stream)

            with pytest.raises(errors.DecodingError, match='nonnullable'):
                await read_missing()
            # A general PostgreSQL array carries its coordinate column one large-list level deeper.
            await db.execute('CREATE TEMP TABLE routes(g geometry(Point,4326)[])')
            route_sql = 'SELECT array_append(array_fill(ST_Point(3,4,4326), ARRAY[1], ARRAY[0]), NULL::geometry) AS g'
            async with db.stream_arrow(route_sql) as raw_routes:
                root = raw_routes.schema.field(0)
            children = list(root.type.fields or ())
            assert children
            item = field.with_name('item')
            children[0] = children[0].with_type(DataType.large_list(item))
            target = root.with_type(DataType.struct(children))
            async with db.stream_arrow(
                route_sql, schema={'g': target.type}
            ) as geo_routes:
                routed = await anext(geo_routes)
            assert routed.column(0).to_pylist() == [
                {'values': [wkb, None], 'dimensions': [2], 'lower_bounds': [0]}
            ]
            await db.copy_from_arrow('routes', routed, columns=['g'])
            assert await db.fetch_one(
                'SELECT ST_AsEWKT(g[0]),g[1] IS NULL FROM routes', row=tuple
            ) == ('SRID=4326;POINT(3 4)', True)
            from arro3.core import list_array

            plain = list_array(
                Array([0, 2], type=DataType.int32()),
                Array([wkb, None], type=item),
                type=DataType.list(item),
            )
            await db.copy_from_arrow(
                'routes', RecordBatch.from_arrays([plain], names=['g']), columns=['g']
            )
            assert await db.fetch_one(
                'SELECT ST_AsEWKT(g[1]),g[2] IS NULL FROM routes WHERE array_lower(g,1)=1',
                row=tuple,
            ) == ('SRID=4326;POINT(3 4)', True)
            async with db.transaction() as tx:
                await tx.execute(
                    'REVOKE SELECT ON spatial_ref_sys FROM PUBLIC; CREATE ROLE late_writer; GRANT USAGE ON SCHEMA spatial TO late_writer; GRANT INSERT(g) ON late_points TO late_writer; SET LOCAL ROLE late_writer'
                )
                with pytest.raises(
                    errors.EncodingError, match='database CRS definitions'
                ):
                    async with tx.transaction() as sp:
                        await sp.copy_from_arrow('late_points', mixed(), columns=['g'])
                await tx.execute('RESET ROLE')
                assert (
                    await tx.fetch_one(
                        'SELECT count(*) FROM late_points', row=scalar(int)
                    )
                    == 2
                )
                assert await tx.fetch_all(
                    'SELECT n FROM copy_sizes', row=scalar(int)
                ) == [2]
                await tx.rollback()

    asyncio.run(run())


def test_spatial_arrays_preserve_each_frame_and_subscript(postgres: Postgres) -> None:
    from gres import Array

    gm = pytest.importorskip('gometry')

    from gometry import Geometry

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial; CREATE TEMP TABLE paths(g geometry[], h geography[])'
            )
            left, right, spherical = await db.fetch_one(
                'SELECT ST_Point(1,2,4326), ST_Point(3,4,3857), ST_Point(5,6,4326)::geography',
                row=tuple,
            )
            assert (
                isinstance(left, Geometry)
                and isinstance(right, Geometry)
                and isinstance(spherical, Geometry)
            )
            g = Array([left, None, right], lower_bounds=(-1,))
            h = Array([spherical], lower_bounds=(0,))
            await db.execute('INSERT INTO paths VALUES ($1,$2)', (g, h))
            # PostGIS parses text forms (WKT, EWKT or hex EWKB), also inside a list.
            assert await db.fetch_one(
                'SELECT ST_SRID($1::geometry), ST_AsText($2::geography)',
                ('SRID=3857;POINT(1 2)', 'POINT(5 6)'),
                row=tuple,
            ) == (3857, 'POINT(5 6)')
            assert await db.fetch_one(
                'SELECT ARRAY(SELECT ST_SRID(x) FROM unnest($1::geometry[]) x)',
                ([left, 'SRID=3857;POINT(3 4)', None],),
                row=tuple,
            ) == ([4326, 3857, None],)
            await db.copy_from_rows('paths', [(g, h)], columns=['g', 'h'])
            policy = Decoding(arrays='exact')
            grid, globe = await db.fetch_one(
                'SELECT g,h FROM paths LIMIT 1',
                row=tuple[Array[Any], Array[Any]],
                decoding=policy,
            )
            assert grid.lower_bounds == (-1,) and globe.lower_bounds == (0,)
            assert (
                grid.values[0].crs == gm.CRS(4326)
                and grid.values[1] is None
                and grid.values[2].crs == gm.CRS(3857)
            )
            assert (
                grid.values[0].space.model == 'planar'
                and globe.values[0].space.model == 'spherical'
            )
            await db.execute(
                'CREATE TYPE pg_temp.path_record AS (points geometry[], origin geography)'
            )
            (record,) = await db.fetch_one(
                'SELECT ROW(g,h[0])::pg_temp.path_record FROM paths LIMIT 1',
                row=tuple[dict[str, Any]],
                decoding=policy,
            )
            assert (
                record['points'].lower_bounds == (-1,)
                and record['points'].values[1] is None
            )
            assert record['points'].values[0].space.model == 'planar' and record[
                'points'
            ].values[2].crs == gm.CRS(3857)
            assert record['origin'].space.model == 'spherical' and record[
                'origin'
            ].crs == gm.CRS(4326)
            await db.execute(
                'CREATE TEMP TABLE record_paths(route pg_temp.path_record)'
            )
            await db.copy_from_rows('record_paths', [(record,)], columns=['route'])
            from gres import Adapter, Identifier

            observed = []

            def explicit(item: SpatialParameter) -> SpatialParameter:
                observed.append(item.srid)
                return item

            adapter = Adapter(
                Identifier('spatial', 'geometry'), SpatialParameter, encode=explicit
            )
            bound = {
                'points': Array(
                    [SpatialParameter(left, 4326), None, SpatialParameter(right, 3857)],
                    lower_bounds=(-1,),
                ),
                'origin': spherical,
            }
            await db.execute(
                'INSERT INTO record_paths VALUES ($1)', (bound,), adapters=(adapter,)
            )
            assert observed == [4326, 3857]
            assert (
                await db.fetch_all(
                    'SELECT ST_SRID((route).points[-1]), (route).points[0] IS NULL,ST_SRID((route).points[1]),ST_SRID((route).origin::geometry),ST_X((route).origin::geometry) FROM record_paths',
                    row=tuple,
                )
                == [(4326, True, 3857, 4326, 5.0)] * 2
            )
            from gres import MultiRange, Range

            await db.execute(
                'CREATE TYPE pg_temp.geometry_window AS RANGE (SUBTYPE=geometry, MULTIRANGE_TYPE_NAME=pg_temp.geometry_windows)'
            )
            point = SpatialParameter(left, 4326)
            singleton = Range(point, point, bounds='[]')
            observed.clear()
            assert await db.fetch_one(
                'SELECT ST_SRID(lower($1::pg_temp.geometry_window)), ST_Equals(lower($1),upper($1))',
                (singleton,),
                row=tuple,
                adapters=(adapter,),
            ) == (4326, True)
            assert observed == [4326, 4326]
            observed.clear()
            assert await db.fetch_one(
                'SELECT ST_SRID(lower(r)), upper_inf(r) FROM unnest($1::pg_temp.geometry_windows) r',
                (MultiRange([Range(point, None)]),),
                row=tuple,
                adapters=(adapter,),
            ) == (4326, True)
            assert observed == [4326]
            # The input type belongs to each array element, not to the enclosing record.
            namespace = await db.fetch_one(
                'SELECT nspname FROM pg_namespace WHERE oid=pg_my_temp_schema()',
                row=scalar(str),
            )
            await db.execute(
                'CREATE TYPE pg_temp.itinerary AS (routes pg_temp.path_record[]); CREATE TEMP TABLE visits(v pg_temp.itinerary)'
            )
            routes = []

            def route(label: str) -> object:
                routes.append(label)
                return record if label == 'present' else None

            binding = Adapter(
                Identifier(namespace, 'path_record'),
                str,
                encode=route,
                decode=lambda _: 'present',
            )
            itinerary = {
                'routes': Array(['present', 'absent', None], lower_bounds=(-3,))
            }
            await db.execute(
                'INSERT INTO visits VALUES ($1)', (itinerary,), adapters=(binding,)
            )
            await db.copy_from_rows(
                'visits', [(itinerary,)], columns=['v'], adapters=(binding,)
            )
            assert routes == ['present', 'absent'] * 2
            for (v,) in await db.fetch_all(
                'SELECT v FROM visits',
                row=tuple[dict[str, Any]],
                adapters=(binding,),
                decoding=policy,
            ):
                assert v['routes'].lower_bounds == (-3,) and v['routes'].values == (
                    'present',
                    None,
                    None,
                )
            async with db.stream_arrow('SELECT g,h FROM paths LIMIT 1') as stream:
                batch = await anext(stream)
            for i, label in enumerate((b'geometry', b'geography')):
                fields = batch.field(i).type.fields
                assert fields is not None and fields[0].type.value_field is not None
                assert (
                    fields[0].type.value_field.metadata[b'gres.postgis'] == label
                    and b'gres.postgis' not in batch.field(i).metadata
                )
            await db.copy_from_arrow('paths', batch, columns=['g', 'h'])
            assert (
                await db.fetch_all(
                    'SELECT ST_SRID(g[-1]), g[0] IS NULL, ST_SRID(g[1]), ST_X(h[0]::geometry) FROM paths',
                    row=tuple,
                )
                == [(4326, True, 3857, 5.0)] * 3
            )
            wire_g, wire_h = await db.fetch_one(
                'SELECT g,h FROM paths LIMIT 1',
                row=tuple[Array[EwkbGeometry | None], Array[EwkbGeography | None]],
                decoding=Decoding(geometry='exact', arrays='exact'),
            )
            assert isinstance(wire_g.values[0], EwkbGeometry) and isinstance(
                wire_h.values[0], EwkbGeography
            )
            with pytest.raises(errors.EncodingError, match='family'):
                await db.execute('INSERT INTO paths(h) VALUES ($1)', (wire_g,))

    asyncio.run(run())


def test_spatial_read_bind_and_catalog_visibility(postgres: Postgres) -> None:
    gm = pytest.importorskip(
        'gometry', reason='spatial integration requires the Space-capable Gometry wheel'
    )

    from gometry import Geometry

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            values = await db.fetch_one(
                'SELECT ST_SetSRID(ST_Point(1,2),4326) AS planar, ST_SetSRID(ST_Point(1,2),4326)::geography AS spherical, NULL::geography AS missing',
                row=tuple,
            )
            planar, spherical, missing = values
            assert isinstance(planar, Geometry) and isinstance(spherical, Geometry)
            assert (
                planar.space.model == 'planar'
                and spherical.space.model == 'spherical'
                and missing is None
            )
            assert planar.crs == gm.CRS(4326)
            observed = gm.Point(1, 2, z=3, m=4, space=gm.Space(crs=4326, epoch=2020.5))
            stored = await db.fetch_one(
                'SELECT $1::geometry', (observed,), row=scalar(gm.Geometry)
            )
            assert stored.crs == observed.crs and stored.epoch is None
            assert stored.to_wkt() == 'POINT ZM (1 2 3 4)'
            assert observed.epoch == 2020.5
            with pytest.raises(errors.EncodingError, match='model'):
                await db.fetch_one('SELECT $1::geography', (planar,))
            # Only the requested row is materialized: a later unrepresentable
            # computational geometry need not prevent reading an earlier point.
            async with db.stream(
                "SELECT g FROM (VALUES (ST_Point(1,2,4326)), (ST_GeomFromText('CIRCULARSTRING(0 0,1 1,2 0)',4326))) AS shapes(g)",
                row=scalar(gm.Geometry),
            ) as rows:
                assert (await anext(rows)).crs == planar.crs
            band = gm.from_wkt(
                'POLYGON((-135 80,135 80,45 80,-45 80,-135 80),(-135 60,-45 60,45 60,135 60,-135 60))',
                space=spherical.space,
                convention='left',
            )
            assert await db.fetch_one(
                'SELECT ST_Covers($1::geography,ST_Point(0,70,4326)::geography) AS band, ST_Covers($1::geography,ST_Point(0,90,4326)::geography) AS pole',
                (band,),
            ) == {'band': True, 'pole': False}
            # Retain the database column itself, then import its slice in one
            # Gometry operation; neither package needs Python bytes per cell.
            async with db.stream_arrow(
                "SELECT g FROM (VALUES (0,ST_Point(0,90,4326)::geography),(1,$1::geography),(2,NULL::geography),(3,'SRID=4326;POLYGON EMPTY'::geography)) AS v(i,g) ORDER BY i",
                (band,),
                geometry='exact',
            ) as exported:
                batches = [batch async for batch in exported]
            from arro3.core import DataType, Field, Table

            declared = Field(
                'g',
                DataType.binary(),
                metadata={
                    'ARROW:extension:name': 'geoarrow.wkb',
                    'ARROW:extension:metadata': '{"edges":"spherical","crs":"EPSG:4326"}',
                },
            )
            async with db.stream_arrow(
                "SELECT g FROM (VALUES ($1::geography), (NULL::geography), ('SRID=4326;POLYGON EMPTY'::geography)) AS v(g)",
                (band,),
                schema={'g': declared},
            ) as exported:
                assert exported.schema.field(0).metadata == declared.metadata
                batch = await anext(exported)
            annotated = gm.from_arrow(batch.column(0))
            assert gm.covers(annotated[0], gm.Point(0, 70, space=spherical.space))
            assert not gm.covers(annotated[0], gm.Point(0, 90, space=spherical.space))
            assert annotated[1] is None and annotated[2].is_empty
            with pytest.raises(errors.QueryShapeError, match='planar'):
                async with db.stream_arrow(
                    'SELECT NULL::geometry AS g WHERE false', schema={'g': declared}
                ):
                    pass
            table = Table.from_batches(batches)
            packed = table.column(0).combine_chunks().slice(1, 3)
            restored = gm.from_wkb(
                packed, srids={4326: planar.crs}, convention='postgis_geography'
            )
            assert gm.covers(restored[0], gm.Point(0, 70, space=spherical.space))
            assert not gm.covers(restored[0], gm.Point(0, 90, space=spherical.space))
            assert restored[1] is None and restored[2].is_empty
            from arro3.core import Array, RecordBatch

            values = gm.GeometryArray([
                spherical,
                band,
                None,
                gm.from_wkt('POLYGON EMPTY', space=spherical.space),
            ])
            column = Array.from_arrow(
                values.to_wkb_column(
                    srid=4326, srids={4326: planar.crs}, convention='postgis_geography'
                )
            ).slice(1, 3)
            await db.execute(
                'CREATE TEMP TABLE packed_regions(id bigint GENERATED ALWAYS AS IDENTITY, g geography)'
            )
            cmd = await db.copy_from_arrow(
                'packed_regions',
                RecordBatch.from_arrays([column], names=['g']),
                columns=['g'],
            )
            assert cmd.row_count == 3
            assert await db.fetch_all(
                'SELECT g IS NULL, ST_IsEmpty(g::geometry), ST_Covers(g,ST_Point(0,70,4326)::geography), ST_Covers(g,ST_Point(0,90,4326)::geography) FROM packed_regions ORDER BY id',
                row=tuple,
            ) == [
                (False, False, True, False),
                (True, None, None, None),
                (False, True, False, False),
            ]
            await db.execute('TRUNCATE packed_regions')
            command = await db.copy_from_arrow('packed_regions', batch, columns=['g'])
            assert command.row_count == 3
            assert await db.fetch_all(
                'SELECT g IS NULL, ST_IsEmpty(g::geometry), ST_Covers(g,ST_Point(0,70,4326)::geography),ST_Covers(g,ST_Point(0,90,4326)::geography) FROM packed_regions ORDER BY id',
                row=tuple,
            ) == [
                (False, False, True, False),
                (True, None, None, None),
                (False, True, False, False),
            ]
            # The consuming schema uses packed coordinate buffers, not WKB.
            field = Array.from_arrow(gm.GeometryArray([band])).field.with_name('g')
            assert field.metadata[b'ARROW:extension:name'] == b'geoarrow.polygon'
            async with db.stream_arrow(
                'SELECT g FROM packed_regions ORDER BY id', schema={'g': field}
            ) as native_stream:
                native = await anext(native_stream)
            await db.execute('TRUNCATE packed_regions')
            await db.copy_from_arrow('packed_regions', native, columns=['g'])
            assert await db.fetch_all(
                'SELECT ST_Covers(g,ST_Point(0,70,4326)::geography),ST_Covers(g,ST_Point(0,90,4326)::geography) FROM packed_regions ORDER BY id',
                row=tuple,
            ) == [(True, False), (None, None), (False, False)]
            async with db.stream_arrow(
                'SELECT NULL::geography AS g', schema={'g': field}
            ) as null_stream:
                assert (await anext(null_stream)).column(0).to_pylist() == [None]
            returned = await db.fetch_one(
                'SELECT $1::geography', (band,), row=scalar(gm.Geometry)
            )
            assert gm.covers(returned, gm.Point(0, 70, space=returned.space))
            assert not gm.covers(returned, gm.Point(0, 90, space=returned.space))
            await db.execute(
                'BEGIN; INSERT INTO spatial_ref_sys SELECT 920001,auth_name,auth_srid,srtext,proj4text FROM spatial_ref_sys WHERE srid=4326'
            )
            (local,) = await db.fetch_one(
                'SELECT ST_SetSRID(ST_Point(3,4),920001)', row=tuple
            )
            assert isinstance(local, Geometry)
            assert local.crs == planar.crs
            point_field = Array.from_arrow(gm.GeometryArray([planar])).field.with_name(
                'g'
            )
            async with db.stream_arrow(
                "SELECT g FROM (VALUES (1,NULL::geometry),(2,ST_Point(3,4,920001)),(3,ST_Point(5,6,4326)),(4,ST_GeomFromText('POINT EMPTY',4326))) v(i,g) ORDER BY i",
                schema={'g': point_field},
                fetch_size=2,
            ) as points:
                restored_points = [
                    g async for piece in points for g in gm.from_arrow(piece.column(0))
                ]
                assert restored_points[0] is None and restored_points[3].is_empty
                assert [(v.crs, v.x, v.y) for v in restored_points[1:3]] == [
                    (planar.crs, 3, 4),
                    (planar.crs, 5, 6),
                ]
            async with db.stream_arrow(
                'SELECT ST_Point(i,i,id) AS g FROM (VALUES (1,920001),(2,3857)) v(i,id) ORDER BY i',
                schema={'g': point_field},
                fetch_size=1,
            ) as changing:
                assert (await anext(changing)).column(0).to_pylist() == [
                    {'x': 1.0, 'y': 1.0}
                ]
                with pytest.raises(errors.DecodingError, match='another CRS'):
                    await anext(changing)
            planar_field = declared.with_metadata({
                'ARROW:extension:name': 'geoarrow.wkb',
                'ARROW:extension:metadata': '{"crs":"EPSG:4326"}',
            })
            async with db.stream_arrow(
                'SELECT ST_Point(1,2,srid) AS g FROM (VALUES (4326), (920001)) v(srid)',
                schema={'g': planar_field},
            ) as alias_stream:
                alias_batch = await anext(alias_stream)
            standard_field = planar_field.with_metadata({
                'ARROW:extension:name': 'geoarrow.wkb',
                'ARROW:extension:metadata': '{"crs":"OGC:CRS84"}',
            })
            async with db.stream_arrow(
                'SELECT ST_Point(1,2,4326) AS g', schema={'g': standard_field}
            ) as standard:
                standard_batch = await anext(standard)
                assert (
                    standard_batch.schema.field(0).metadata == standard_field.metadata
                )
                assert standard_batch.column(0).to_pylist() == [
                    struct.pack('<BIdd', 1, 1, 1.0, 2.0)
                ]
            assert gm.from_arrow(alias_batch.column(0)).space == planar.space
            assert (
                alias_batch.column(0).to_pylist()
                == [struct.pack('<BIdd', 1, 1, 1.0, 2.0)] * 2
            )
            await db.execute(
                'CREATE TEMP TABLE "target.with.dot"(g geometry(Point,920001))'
            )
            await db.copy_from_arrow('target.with.dot', alias_batch, columns=['g'])
            assert await db.fetch_all(
                'SELECT ST_SRID(g) FROM "target.with.dot"', row=scalar(int)
            ) == [920001, 920001]
            await db.execute(
                'CREATE ROLE spatial_result_reader; GRANT USAGE ON SCHEMA spatial TO spatial_result_reader; '
                'GRANT SELECT ON "target.with.dot", spatial_ref_sys TO spatial_result_reader; '
                'REVOKE EXECUTE ON FUNCTION spatial.postgis_typmod_srid(integer) FROM PUBLIC; '
                'SET LOCAL ROLE spatial_result_reader'
            )
            (constrained,) = await db.fetch_one(
                'SELECT g FROM "target.with.dot" LIMIT 1', row=tuple
            )
            assert isinstance(constrained, Geometry)
            assert constrained.crs == gm.CRS(4326)
            constrained, other = await db.fetch_one(
                'SELECT g, ST_Point(5,6,3857)::geometry(Point) FROM "target.with.dot" LIMIT 1',
                row=tuple,
            )
            assert isinstance(constrained, Geometry) and isinstance(other, Geometry)
            assert constrained.crs == gm.CRS(4326) and other.crs == gm.CRS(3857)
            await db.execute('RESET ROLE')
            await db.execute(
                'CREATE DOMAIN pg_temp.local_point AS geometry(Point,920001); CREATE TEMP TABLE domain_points(g pg_temp.local_point); CREATE TEMP TABLE domain_routes(history pg_temp.local_point[])'
            )
            await db.copy_from_arrow('domain_points', alias_batch, columns=['g'])
            # A top-level domain is flattened by PostgreSQL's RowDescription;
            # the field of a named composite keeps the domain from its catalog.
            async with db.stream_arrow(
                'SELECT d AS v FROM domain_points d',
                schema={'v': DataType.struct([standard_field])},
            ) as domain_stream:
                domain_batch = await anext(domain_stream)
                children = domain_batch.schema.field(0).type.fields
                assert (
                    children
                    and children[0].metadata[b'gres.domain.name'] == b'local_point'
                )
                assert domain_batch.column(0).to_pylist() == [
                    {'g': v} for v in alias_batch.column(0).to_pylist()
                ]
            await db.copy_from_rows(
                'domain_routes', [([local, None],)], columns=['history']
            )
            assert await db.fetch_one(
                'SELECT count(*), min(ST_SRID(g)) FROM domain_points', row=tuple
            ) == (2, 920001)
            assert await db.fetch_one(
                'SELECT ST_SRID(history[1]),history[2] IS NULL FROM domain_routes',
                row=tuple,
            ) == (920001, True)
            await db.copy_from_rows('target.with.dot', [(local,)], columns=['g'])
            assert (
                await db.fetch_one(
                    'SELECT count(*) FROM "target.with.dot" WHERE ST_SRID(g)=920001 AND ST_X(g)=3 AND ST_Y(g)=4',
                    row=scalar(int),
                )
                == 1
            )
            await db.execute(
                'CREATE TYPE pg_temp.local_fix AS (point geometry(Point,920001), history geometry(Point,4326)[]); CREATE TEMP TABLE local_fixes(v pg_temp.local_fix)'
            )
            fix = {'point': local, 'history': [local, None]}
            await db.execute('INSERT INTO local_fixes VALUES ($1)', (fix,))
            await db.copy_from_rows('local_fixes', [(fix,)], columns=['v'])
            assert (
                await db.fetch_all(
                    'SELECT ST_SRID((v).point), ST_SRID((v).history[1]), (v).history[2] IS NULL FROM local_fixes',
                    row=tuple,
                )
                == [(920001, 4326, True)] * 2
            )
            with pytest.raises(
                errors.EncodingError, match='conflicts with destination SRID'
            ) as conflict:
                await db.execute(
                    'INSERT INTO local_fixes VALUES ($1)',
                    ({**fix, 'point': SpatialParameter(local, srid=4326)},),
                )
            assert conflict.value.dispatch_state == 'not_sent'
            for bad in (0, 3857):
                async with db.stream_arrow(
                    'SELECT ST_Point(1,2,$1) AS g', (bad,), schema={'g': planar_field}
                ) as bad_stream:
                    with pytest.raises(errors.DecodingError, match='another CRS'):
                        await anext(bad_stream)
            with pytest.raises(errors.EncodingError, match='unique database SRID'):
                await db.fetch_one('SELECT $1::geometry', (local,))
            assert (
                await db.fetch_one(
                    'SELECT ST_SRID($1::geometry)',
                    (SpatialParameter(local, srid=920001),),
                    row=scalar(int),
                )
                == 920001
            )
            (paris,) = await db.fetch_one(
                "SELECT ST_GeogFromText('SRID=4807;POINT(2 48)')", row=tuple
            )
            assert isinstance(paris, Geometry)
            assert paris.crs is not None and paris.crs.to_authority() is None
            assert await db.fetch_one(
                'SELECT ST_SRID($1::geography), ST_AsText($1::geography)',
                (SpatialParameter(paris, srid=4807),),
                row=tuple,
            ) == (4807, 'POINT(2 48)')
            # PostGIS geography carries degree coordinates even when the catalog CRS uses grads.
            native_point = Array.from_arrow(gm.GeometryArray([paris])).field.with_name(
                'g'
            )
            async with db.stream_arrow(
                "SELECT ST_GeogFromText('SRID=4807;POINT(2 48)') AS g",
                schema={'g': native_point},
            ) as points:
                point_batch = await anext(points)
            point = gm.from_arrow(point_batch.column(0))[0]
            assert point.space == paris.space and (point.x, point.y) == (2, 48)
            await db.execute('CREATE TEMP TABLE paris_points(g geography(Point,4807))')
            await db.copy_from_arrow('paris_points', point_batch, columns=['g'])
            assert await db.fetch_one(
                'SELECT ST_SRID(g), ST_AsText(g) FROM paris_points', row=tuple
            ) == (4807, 'POINT(2 48)')
            with pytest.raises(errors.EncodingError) as mismatch:
                await db.execute(
                    'SELECT $1::geography', (SpatialParameter(paris, srid=4326),)
                )
            assert mismatch.value.dispatch_state == 'not_sent'
            await db.execute('ROLLBACK')
            assert await db.fetch_one(
                'SELECT ST_SRID($1::geometry) AS srid', (local,)
            ) == {'srid': 4326}

    asyncio.run(run())


@pytest.mark.parametrize('via_arrow', [False, True], ids=['scalar', 'geoarrow'])
def test_spatial_srid_ignores_nonequivalent_authority_match(
    postgres: Postgres, via_arrow: bool
) -> None:
    from arro3.core import Array, RecordBatch

    gm = pytest.importorskip('gometry')
    standard = gm.CRS(32632)
    wkt = standard.to_wkt().replace('0.017453292519943295', '0.0174532925199433')
    rounded = gm.CRS(wkt)
    assert not rounded.same_as(standard, mode='ignore_axis_order')
    point = gm.Point(500_000, 5_800_000, space=gm.Space(crs=rounded))
    batch = RecordBatch.from_arrays(
        [Array.from_arrow(gm.GeometryArray([point]))], names=['g']
    )

    async def run() -> None:
        async with postgres.connect() as db:

            async def write() -> None:
                if via_arrow:
                    await db.copy_from_arrow('rounded_points', batch, columns=['g'])
                else:
                    await db.execute('INSERT INTO rounded_points VALUES ($1)', (point,))

            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; CREATE TEMP TABLE rounded_points(g geometry)'
            )
            await db.execute('BEGIN')
            await db.execute(
                'INSERT INTO spatial_ref_sys (srid,srtext) VALUES (920002,$1)', (wkt,)
            )
            assert (
                await db.fetch_one(
                    'SELECT ST_SRID($1::geometry)',
                    (gm.Point(500_000, 5_800_000, space=gm.Space(crs=standard)),),
                    row=scalar(int),
                )
                == 32632
            )
            await write()
            assert await db.fetch_all(
                'SELECT ST_SRID(g), ST_X(g), ST_Y(g) FROM rounded_points', row=tuple
            ) == [(920002, 500_000, 5_800_000)]

            await db.execute(
                'INSERT INTO spatial_ref_sys (srid,srtext) VALUES (920003,$1)', (wkt,)
            )
            with pytest.raises(errors.EncodingError, match='no unique database SRID'):
                await write()
            await db.execute('ROLLBACK')

            with pytest.raises(errors.EncodingError, match='no unique database SRID'):
                await write()

    asyncio.run(run())


def test_spatial_catalog_reuse_follows_role_and_transaction(postgres: Postgres) -> None:
    """A session reuses one spatial_ref_sys index, but a role that cannot read it fails as a cold one does."""
    gm = pytest.importorskip(
        'gometry', reason='spatial integration requires the Space-capable Gometry wheel'
    )
    setup = 'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
    unconstrained = 'SELECT ST_Buffer(ST_Point(1,2,4326), 1)'
    switch = "SELECT set_config('role', 'spatial_blind', true)"

    async def blind_read(db: Any) -> str | None:
        async def attempt() -> None:
            async with db.transaction() as tx:
                await tx.fetch_one(switch)
                await tx.fetch_one(unconstrained, row=scalar(gm.Geometry))

        with pytest.raises(errors.ServerError) as denied:
            await attempt()
        return denied.value.sqlstate

    async def run() -> None:
        async with postgres.connect() as admin, postgres.connect() as db:
            await admin.execute(setup)
            await db.execute(setup)
            await db.fetch_one(unconstrained, row=scalar(gm.Geometry))
            # The counter includes this backend's unflushed earlier scans: compare deltas.
            scans = (
                "SELECT pg_stat_get_xact_numscans('spatial.spatial_ref_sys'::regclass)"
            )
            async with db.transaction() as tx:
                before = await tx.fetch_one(scans, row=scalar(int))
                for _ in range(10):
                    shape = await tx.fetch_one(unconstrained, row=scalar(gm.Geometry))
                    assert shape.crs == gm.CRS(4326)
                assert await tx.fetch_one(scans, row=scalar(int)) == before
            await admin.execute(
                'CREATE ROLE spatial_blind; GRANT USAGE ON SCHEMA spatial TO spatial_blind; '
                'REVOKE SELECT ON spatial.spatial_ref_sys FROM PUBLIC'
            )
            try:
                warm = await blind_read(db)
                async with postgres.connect() as cold:
                    await cold.execute(setup)
                    assert warm == await blind_read(cold) == '42501'
            finally:
                await admin.execute(
                    'GRANT SELECT ON spatial.spatial_ref_sys TO PUBLIC; '
                    'REVOKE USAGE ON SCHEMA spatial FROM spatial_blind; DROP ROLE spatial_blind'
                )

    asyncio.run(run())


def test_spatial_catalog_reuse_after_explicit_role_invalidation(
    postgres: Postgres,
) -> None:
    gm = pytest.importorskip('gometry')
    row = scalar(gm.Geometry)
    sql = 'SELECT ST_Buffer(ST_Point(1,2,4326), 1)'

    async def run() -> None:
        async with postgres.connect() as admin, postgres.connect() as db:
            await admin.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; '
                'CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'CREATE ROLE spatial_reader; CREATE ROLE spatial_restricted; '
                'GRANT USAGE ON SCHEMA spatial TO spatial_reader, spatial_restricted; '
                'REVOKE SELECT ON spatial.spatial_ref_sys FROM PUBLIC; '
                'GRANT SELECT ON spatial.spatial_ref_sys TO spatial_reader'
            )
            try:
                await db.execute(
                    'SET search_path=pg_catalog,spatial; SET ROLE spatial_reader'
                )
                async with db.transaction() as tx:
                    for _ in range(3):
                        assert (await tx.fetch_one(sql, row=row)).crs == gm.CRS(4326)
                    # The cache is warm within this transaction. Both roles are
                    # non-superusers, so is_superuser stays unchanged.
                    await tx.execute(
                        "SELECT set_config('role','spatial_restricted',true)"
                    )
                    tx.invalidate_types()
                    with pytest.raises(errors.ServerError) as denied:
                        await tx.fetch_one(sql, row=row)
                    assert denied.value.sqlstate == '42501'
                    await tx.rollback()
            finally:
                await db.execute('RESET ROLE')
                await admin.execute(
                    'GRANT SELECT ON spatial.spatial_ref_sys TO PUBLIC; '
                    'DROP OWNED BY spatial_reader, spatial_restricted; '
                    'DROP ROLE spatial_reader, spatial_restricted'
                )

    asyncio.run(run())


def test_exact_carriers_need_no_crs_access(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    from gres import Array as PgArray

    monkeypatch.setitem(sys.modules, 'gometry', None)
    point = struct.pack('>BI3d', 0, 2001, 1.5, -7, 81.0)
    carrier = EwkbGeometry(point, srid=4326)
    raw = carrier.ewkb
    assert type(raw) is bytes and carrier != raw and carrier != EwkbGeography(raw)
    assert len({carrier, EwkbGeometry(raw), EwkbGeography(raw), raw}) == 3
    assert carrier.srid == 4326 and carrier.has_m and not carrier.has_z
    assert carrier.geometry_type == 'Point' and memoryview(carrier).readonly
    with pytest.raises(ValueError, match='conflicts'):
        EwkbGeometry(carrier, srid=3857)
    with pytest.raises(ValueError, match='trailing'):
        EwkbGeometry(point + b'x')

    async def run() -> None:
        async with postgres.connect(
            decoding=Decoding(geometry='exact'),
        ) as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            await db.execute(
                'CREATE TYPE pg_temp.exact_record AS (g geometry,trail geometry[])'
            )
            await db.execute(
                'BEGIN; REVOKE SELECT ON spatial_ref_sys FROM PUBLIC; REVOKE EXECUTE ON FUNCTION spatial.postgis_typmod_srid(integer) FROM PUBLIC; CREATE ROLE exact_reader; GRANT USAGE ON SCHEMA spatial TO exact_reader; CREATE TEMP TABLE raw_target(g geometry, path geometry[], v pg_temp.exact_record); GRANT INSERT(g,path,v) ON raw_target TO exact_reader; SET LOCAL ROLE exact_reader'
            )
            assert (
                await db.fetch_one(
                    'SELECT ST_M($1::geometry)', (carrier,), row=scalar()
                )
                == 81
            )
            from arro3.core import Array, DataType, RecordBatch

            record = RecordBatch.from_arrays(
                [Array([raw], type=DataType.binary())], names=['g']
            )

            async def blocks():
                yield record

            assert (
                await db.copy_from_arrow('raw_target', blocks(), columns=['g'])
            ).row_count == 1
            actual = await db.fetch_one(
                'SELECT $1::geometry', (carrier,), row=scalar(EwkbGeometry)
            )
            assert type(actual) is EwkbGeometry and actual.has_m and actual.srid == 4326
            path = PgArray([carrier, None], lower_bounds=(0,))
            from gres import Adapter, Identifier

            calls = []

            def exact(payload: bytes) -> EwkbGeometry:
                calls.append(payload)
                return EwkbGeometry(payload)

            adapted = Adapter(Identifier('spatial', 'geometry'), bytes, encode=exact)
            (converted,) = await db.fetch_one(
                'SELECT $1::geometry[]',
                (PgArray([raw, None], lower_bounds=(0,)),),
                row=tuple[PgArray[EwkbGeometry | None]],
                decoding=Decoding(arrays='exact'),
                adapters=(adapted,),
            )
            assert (
                calls == [raw]
                and converted.lower_bounds == (0,)
                and converted.values[1] is None
            )
            # PostgreSQL emits in server endianness; compare its exact output with the unadapted round trip below.
            (restored,) = await db.fetch_one(
                'SELECT $1::geometry[]',
                (path,),
                row=tuple[PgArray[EwkbGeometry | None]],
                decoding=Decoding(arrays='exact'),
            )
            assert converted.values[0] is not None and restored.values[0] is not None
            assert converted.values[0].ewkb == restored.values[0].ewkb
            (nested,) = await db.fetch_one(
                'SELECT ROW($1::geometry,$2::geometry[])::pg_temp.exact_record',
                (carrier, path),
                row=tuple[dict[str, Any]],
                decoding=Decoding(arrays='exact'),
            )
            assert nested['g'].ewkb == actual.ewkb and nested['trail'] == restored
            assert (
                await db.copy_from_rows('raw_target', [(nested,)], columns=['v'])
            ).row_count == 1
            await db.execute('INSERT INTO raw_target(v) VALUES ($1)', (nested,))
            await db.execute('RESET ROLE')
            assert (
                await db.fetch_all(
                    'SELECT ST_M((v).g),ST_SRID(((v).trail)[0]),array_lower((v).trail,1) FROM raw_target WHERE (v).g IS NOT NULL',
                    row=tuple,
                )
                == [(81, 4326, 0)] * 2
            )
            await db.execute('SET LOCAL ROLE exact_reader')
            assert restored.lower_bounds == (0,) and restored.values[1] is None
            assert restored.values[0].srid == 4326 and restored.values[0].has_m
            assert (
                await db.copy_from_rows('raw_target', [(path,)], columns=['path'])
            ).row_count == 1
            async with db.stream_arrow(
                'SELECT $1::geometry[] AS path', (path,)
            ) as stream:
                packed_path = await anext(stream)
            assert (
                await db.copy_from_arrow('raw_target', packed_path, columns=['path'])
            ).row_count == 1
            curve = await db.fetch_one(
                "SELECT ST_GeomFromText('CIRCULARSTRING(0 0,1 1,2 0)',4326)",
                row=scalar(EwkbGeometry),
            )
            assert curve.geometry_type == 'CircularString'
            with pytest.raises(ValueError, match='geography'):
                EwkbGeography(curve)
            with pytest.raises(errors.EncodingError, match='different PostGIS family'):
                await db.fetch_one('SELECT $1::geography', (carrier,))
            await db.execute('ROLLBACK')

    asyncio.run(run())


def test_postgis_columns_stream_as_geoarrow(
    postgres: Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    from arro3.core import DataType, Field

    pytest.importorskip('gometry')

    def geoarrow(field: Field) -> tuple[str, object, object]:
        options = json.loads(field.metadata.get(b'ARROW:extension:metadata') or b'{}')
        crs = options.get('crs')
        return (
            field.metadata[b'ARROW:extension:name'].decode(),
            crs['id']['code'] if crs else None,
            options.get('edges'),
        )

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; '
                'CREATE TEMP TABLE sites(id int, p geography(Point,4326), area geometry(PolygonZ,3857), g geometry, trail geometry[]); '
                'CREATE TEMP TABLE mirror (LIKE sites)'
            )
            await db.execute(
                "INSERT INTO sites VALUES (1, 'POINT(1 2)', 'SRID=3857;POLYGON Z((0 0 1,1 0 1,1 1 1,0 0 1))', NULL, ARRAY['SRID=3857;POINT(1 1)'::geometry]), "
                "(2, NULL, NULL, 'SRID=4326;LINESTRING(0 0,1 1)', NULL)"
            )
            # The type modifier fixes the layout; an untyped column takes the CRS of its
            # first non-NULL value; arrays stay exact EWKB.
            async with db.stream_arrow('SELECT * FROM sites ORDER BY id') as stream:
                schema = stream.schema
                batches = [batch async for batch in stream]
            assert [geoarrow(schema.field(i)) for i in (1, 2, 3)] == [
                ('geoarrow.point', 4326, 'spherical'),
                ('geoarrow.polygon', 3857, None),
                ('geoarrow.wkb', 4326, None),
            ]
            assert schema.field(4).metadata.get(b'ARROW:extension:name') is None
            for batch in batches:
                await db.copy_from_arrow(
                    'mirror', batch, columns=['id', 'p', 'area', 'g', 'trail']
                )
            text = 'SELECT id, ST_AsEWKT(p), ST_AsEWKT(area), ST_AsEWKT(g), ST_AsEWKT(trail[1]) FROM {} ORDER BY id'
            assert await db.fetch_all(text.format('mirror'), row=tuple) == (
                await db.fetch_all(text.format('sites'), row=tuple)
            )

            async with db.stream_arrow(
                'SELECT ST_Transform(g, 3857) AS t FROM sites WHERE g IS NOT NULL'
            ) as stream:
                assert geoarrow(stream.schema.field(0)) == ('geoarrow.wkb', 3857, None)
            async with db.stream_arrow('SELECT g FROM sites WHERE false') as stream:
                assert geoarrow(stream.schema.field(0)) == ('geoarrow.wkb', None, None)
                assert [batch async for batch in stream] == []
            async with db.stream_arrow(
                'SELECT a.p, b.p FROM sites a, sites b WHERE a.id = 1 AND b.id = 1'
            ) as stream:
                assert [geoarrow(field) for field in stream.schema] == [
                    ('geoarrow.point', 4326, 'spherical')
                ] * 2

            # Different columns resolve in different batches. nextval witnesses
            # that lookahead never re-executes the target SQL.
            await db.execute('CREATE TEMP SEQUENCE delivered')
            query = (
                "SELECT nextval('delivered') AS n, g, CASE WHEN id=1 THEN "
                'ST_Point(3,4,3857) END AS h FROM sites ORDER BY id'
            )
            async with db.stream_arrow(query, fetch_size=1) as stream:
                assert [geoarrow(stream.schema.field(i))[1] for i in (1, 2)] == [
                    4326,
                    3857,
                ]
                assert [batch.column(0).to_pylist() async for batch in stream] == [
                    [1],
                    [2],
                ]
            async with db.stream_arrow(
                'SELECT NULL::geometry AS g FROM sites', fetch_size=1
            ) as stream:
                assert geoarrow(stream.schema.field(0))[1] is None
                assert [batch.column(0).to_pylist() async for batch in stream] == [
                    [None],
                    [None],
                ]
            with monkeypatch.context() as tiny:
                tiny.setattr('gres._arrow_schema._PREFIX_LIMIT', 1)
                # Read-ahead stops, but the result can still stream past the limit.
                async with db.stream_arrow(
                    'SELECT id, NULL::geometry, NULL::geography FROM sites ORDER BY id',
                    fetch_size=1,
                ) as stream:
                    assert [geoarrow(stream.schema.field(i))[1] for i in (1, 2)] == [
                        None,
                        4326,
                    ]
                    assert [batch.column(0).to_pylist() async for batch in stream] == [
                        [1],
                        [2],
                    ]
                # Never relabel a value arriving after the schema was fixed.
                async with db.stream_arrow(query, fetch_size=1) as stream:
                    assert [geoarrow(stream.schema.field(i))[1] for i in (1, 2)] == [
                        None,
                        3857,
                    ]
                    assert (await anext(stream)).column(0).to_pylist() == [3]
                    with pytest.raises(
                        errors.DecodingError, match='another CRS'
                    ) as late:
                        await anext(stream)
                    assert late.value.dispatch_state == 'possibly_sent'

            # A mapping refines the defaults; a complete schema replaces them.
            wkb = Field(
                'p',
                DataType.binary(),
                metadata={
                    'ARROW:extension:name': 'geoarrow.wkb',
                    'ARROW:extension:metadata': '{"edges":"spherical","crs":"EPSG:4326"}',
                },
            )
            async with db.stream_arrow(
                'SELECT id, p, area FROM sites',
                schema={'p': wkb},
            ) as stream:
                assert stream.schema.field(1).metadata == wkb.metadata
                assert geoarrow(stream.schema.field(2))[0] == 'geoarrow.polygon'
            async with db.stream_arrow(
                'SELECT id, p FROM sites', geometry='exact'
            ) as stream:
                exact = stream.schema
            assert exact.field(1).type == DataType.large_binary()
            assert exact.field(1).metadata == {b'gres.postgis': b'geography'}
            async with db.stream_arrow(
                'SELECT id, p FROM sites', schema=exact
            ) as stream:
                assert stream.schema == exact

            # A GeoArrow column has one CRS; Gres reports rather than relabels.
            mixed = "SELECT g FROM (VALUES (1, 'SRID=4326;POINT(0 0)'::geometry), (2, 'SRID=3857;POINT(0 0)'::geometry)) v(i, g) ORDER BY i"
            with pytest.raises(errors.DecodingError, match="geometry='exact'"):
                async with db.stream_arrow(mixed) as stream:
                    await anext(stream)
            async with db.stream_arrow(mixed, fetch_size=1) as stream:
                assert len((await anext(stream)).column(0)) == 1
                with pytest.raises(
                    errors.DecodingError, match='ST_Transform'
                ) as mixed_crs:
                    await anext(stream)
                assert mixed_crs.value.dispatch_state == 'possibly_sent'
            async with db.stream_arrow(mixed, geometry='exact') as stream:
                assert len((await anext(stream)).column(0)) == 2

            # Without Gometry, exact transport and spatial arrays still stream.
            monkeypatch.setitem(sys.modules, 'gometry', None)
            async with db.prepare(
                'INSERT INTO mirror(id) VALUES (9) RETURNING g'
            ) as stmt:
                assert (await stmt.execute()).row_count == 1
            with pytest.raises(errors.UnsupportedTypeError, match="geometry='exact'"):
                async with db.stream_arrow('SELECT p AS without_gometry FROM sites'):
                    pass
            async with db.stream_arrow(
                'SELECT p AS exact_without_gometry FROM sites', geometry='exact'
            ) as stream:
                assert len((await anext(stream)).column(0)) == 2
            async with db.stream_arrow('SELECT trail FROM sites') as stream:
                assert len((await anext(stream)).column(0)) == 2

    asyncio.run(run())


_CURVE_RING = 'CIRCULARSTRING(0 0,1 1,2 0,1 -1,0 0)'
# Every PostGIS curve and surface kind, with Z/M, an SRID, holes, nesting and EMPTY.
_CURVES_AND_SURFACES = (
    ('CircularString', 'CIRCULARSTRING(0 0,1 1,2 0)'),
    ('CircularString', 'SRID=3857;CIRCULARSTRING ZM(0 0 1 5,1 1 2 6,2 0 3 7)'),
    ('CircularString', 'CIRCULARSTRING M(0 0 1,1 1 2,2 0 3)'),
    ('CircularString', 'CIRCULARSTRING EMPTY'),
    ('CompoundCurve', 'COMPOUNDCURVE(CIRCULARSTRING(0 0,1 1,2 0),(2 0,3 0))'),
    (
        'CurvePolygon',
        'CURVEPOLYGON(CIRCULARSTRING(-3 0,0 3,3 0,0 -3,-3 0),(0 0,1 0,1 1,0 0))',
    ),
    ('MultiCurve', 'MULTICURVE((0 0,1 1),CIRCULARSTRING(0 0,1 1,2 0))'),
    (
        'MultiSurface',
        f'MULTISURFACE(CURVEPOLYGON({_CURVE_RING}),((5 5,6 5,6 6,5 5)))',
    ),
    (
        'PolyhedralSurface',
        'POLYHEDRALSURFACE Z(((0 0 0,0 1 0,1 1 0,0 0 0)),((0 0 0,1 0 0,1 1 0,0 0 0)))',
    ),
    ('TIN', 'TIN Z(((0 0 0,0 1 0,1 1 0,0 0 0)),((0 0 0,1 0 0,1 1 0,0 0 0)))'),
    ('TIN', 'TIN EMPTY'),
    ('Triangle', 'TRIANGLE((0 0,0 1,1 1,0 0))'),
    (
        'GeometryCollection',
        'GEOMETRYCOLLECTION(POINT(1 1),CIRCULARSTRING(0 0,1 1,2 0))',
    ),
)


def test_curves_and_surfaces_round_trip(postgres: Postgres) -> None:
    gm = pytest.importorskip('gometry')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; '
                'CREATE TEMP TABLE shapes(id int, g geometry); '
                'CREATE TEMP TABLE from_rows (LIKE shapes); '
                'CREATE TEMP TABLE from_arrow (LIKE shapes); '
                'CREATE TEMP TABLE arcs(id int, g geometry(CircularStringZM, 3857)); '
                'CREATE TEMP TABLE arcs_copy (LIKE arcs)'
            )
            values = []
            for i, (kind, ewkt) in enumerate(_CURVES_AND_SURFACES):
                await db.execute(
                    'INSERT INTO shapes VALUES ($1, ST_GeomFromEWKT($2))', (i, ewkt)
                )
                value = await db.fetch_one(
                    'SELECT g FROM shapes WHERE id = $1', (i,), row=scalar(object)
                )
                # Rows decode into the matching Gometry type and bind back byte for byte.
                assert type(value).__name__ == kind, ewkt
                assert await db.fetch_one(
                    'SELECT ST_AsEWKB($1::geometry) = ST_AsEWKB(g) FROM shapes WHERE id = $2',
                    (value, i),
                    row=scalar(bool),
                ), ewkt
                values.append((i, value))
            await db.copy_from_rows('from_rows', values, columns=['id', 'g'])
            # A GeoArrow column has one CRS, so the SRID 3857 value travels separately.
            async with db.stream_arrow(
                'SELECT id, g FROM shapes WHERE ST_SRID(g) = 0 ORDER BY id'
            ) as stream:
                field = stream.schema.field('g')
                batches = [batch async for batch in stream]
            assert field.metadata[b'ARROW:extension:name'] == b'geoarrow.wkb'
            kinds = {
                type(value).__name__
                for batch in batches
                for value in gm.from_arrow(batch.column('g'))
            }
            assert kinds == {kind for kind, _ in _CURVES_AND_SURFACES}
            await db.copy_from_arrow('from_arrow', batches)
            async with db.stream_arrow(
                'SELECT id, g FROM shapes WHERE ST_SRID(g) <> 0', geometry='exact'
            ) as stream:
                exact = [batch async for batch in stream]
            await db.copy_from_arrow('from_arrow', exact)
            for copy in ('from_rows', 'from_arrow'):
                assert not await db.fetch_all(
                    f'SELECT id FROM shapes FULL JOIN {copy} c USING (id) '
                    'WHERE ST_AsEWKB(shapes.g) IS DISTINCT FROM ST_AsEWKB(c.g)',
                    row=scalar(int),
                ), copy
            # A curve type modifier fixes the CRS; the values stay well-known binary.
            await db.execute(
                "INSERT INTO arcs VALUES (1, 'SRID=3857;CIRCULARSTRING ZM(0 0 1 5,1 1 2 6,2 0 3 7)')"
            )
            async with db.stream_arrow('SELECT * FROM arcs') as stream:
                field = stream.schema.field('g')
                arcs = [batch async for batch in stream]
            assert field.metadata[b'ARROW:extension:name'] == b'geoarrow.wkb'
            assert b'3857' in field.metadata[b'ARROW:extension:metadata']
            await db.copy_from_arrow('arcs_copy', arcs)
            assert await db.fetch_one(
                'SELECT ST_AsEWKB(a.g) = ST_AsEWKB(c.g) FROM arcs a, arcs_copy c',
                row=scalar(bool),
            )

    asyncio.run(run())


def test_survey_composites_through_prepared_queries_and_sliced_copy(
    postgres: Postgres,
) -> None:
    from gres import Array, Codec, Identifier

    gm = pytest.importorskip('gometry')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; '
                'CREATE TYPE pg_temp.survey AS (alignment geometry, controls geometry[], origin geography); '
                'CREATE TEMP TABLE surveyed(id int PRIMARY KEY, detail pg_temp.survey); '
                'CREATE TEMP TABLE row_mirror (LIKE surveyed INCLUDING ALL); '
                'CREATE TEMP TABLE arrow_mirror (LIKE surveyed INCLUDING ALL); '
                'INSERT INTO surveyed VALUES '
                "(0,ROW(NULL,ARRAY['POINT(-1 -2)'::geometry],NULL)::pg_temp.survey), "
                "(1,ROW('SRID=3857;CIRCULARSTRING ZM(0 0 1 4,1 1 2 5,2 0 3 6)'::geometry, "
                'array_fill(ST_Point(1,2,3857), ARRAY[1], ARRAY[-1]) || ARRAY[NULL::geometry,ST_Point(3,4,4326)], '
                "'SRID=4326;POINT(3 4)'::geography)::pg_temp.survey), "
                "(2,ROW('SRID=3857;CIRCULARSTRING EMPTY'::geometry, ARRAY[]::geometry[], NULL)::pg_temp.survey), "
                '(3,ROW(NULL,NULL,NULL)::pg_temp.survey), (4,NULL), '
                "(5,ROW(NULL,NULL,'POINT(-3 -4)'::geography)::pg_temp.survey)"
            )
            query = (
                'SELECT id, detail FROM surveyed WHERE id = ANY($1::int[]) ORDER BY id'
            )
            policy = Decoding(arrays='exact')
            async with db.prepare(
                query, row=tuple[int, dict[str, Any] | None], decoding=policy
            ) as read:
                [(ident, detail)] = await read.fetch_all(([1],))
                assert ident == 1
                assert detail is not None
                assert isinstance(detail['alignment'], gm.CircularString)
                assert detail['alignment'].crs == gm.CRS(3857)
                controls = detail['controls']
                assert isinstance(controls, Array)
                assert controls.lower_bounds == (-1,)
                assert [v.crs if v is not None else None for v in controls.values] == [
                    gm.CRS(3857),
                    None,
                    gm.CRS(4326),
                ]
                assert detail['origin'].space.model == 'spherical'
                assert detail['origin'].crs == gm.CRS(4326)
                assert await read.fetch_all(([],)) == []
                (empty_id, empty), all_null, missing = await read.fetch_all((
                    [4, 2, 3],
                ))
                assert empty_id == 2
                assert empty is not None
                assert empty['alignment'].is_empty
                assert empty['controls'].values == ()
                assert all_null == (
                    3,
                    {'alignment': None, 'controls': None, 'origin': None},
                )
                assert missing == (4, None)

            async with db.prepare(
                'SELECT record_send($1::pg_temp.survey) = record_send(detail) FROM surveyed WHERE id = $2',
                row=scalar(bool),
            ) as matches:
                assert await matches.fetch_one((detail, 1)) is True
                assert await matches.fetch_one((empty, 2)) is True

            raw_alignment = Codec(
                Identifier('spatial', 'geometry'), bytes, format='binary', decode=bytes
            )
            async with db.prepare(
                'SELECT (detail).alignment, (detail).alignment AS wire, '
                'ST_AsEWKB((detail).alignment) FROM surveyed WHERE id = $1',
                row=tuple,
                column_adapters={'wire': raw_alignment},
            ) as projected:
                for ident in (1, 2):
                    alignment, wire, ewkb = await projected.fetch_one((ident,))
                    assert isinstance(alignment, gm.CircularString)
                    assert wire == ewkb
                assert await projected.fetch_one((4,)) == (None, None, None)

            ids = ([1, 2, 3, 4],)
            async with db.stream(
                query, ids, row=tuple, decoding=policy, fetch_size=2
            ) as rows:
                selected = [row async for row in rows]
            assert [row[0] for row in selected] == ids[0]
            copied = await db.copy_from_rows(
                'row_mirror', selected, columns=['id', 'detail']
            )
            assert copied.row_count == 4

            async with db.stream_arrow(
                query, ([0, 1, 2, 3, 4, 5],), geometry='exact', fetch_size=3
            ) as stream:
                batches = [batch async for batch in stream]
            assert [batch.num_rows for batch in batches] == [3, 3]
            # Drop the guard rows after the stream closes. The first slice skips
            # nested list data; the second keeps both present and absent records.
            slices = [batches[0].slice(1), batches[1].slice(0, 2)]
            assert slices[1].column('detail').to_pylist() == [all_null[1], None]
            assert (await db.copy_from_arrow('arrow_mirror', slices)).row_count == 4

            # Let PostgreSQL compare the complete binary record, including per-value
            # SRIDs, Z/M coordinates, array lower bounds, NULL, and EMPTY distinctions.
            for mirror in ('row_mirror', 'arrow_mirror'):
                assert not await db.fetch_all(
                    f'SELECT id FROM ({query}) s FULL JOIN {mirror} m USING (id) '
                    'WHERE s.id IS NULL OR m.id IS NULL '
                    'OR record_send(s.detail) IS DISTINCT FROM record_send(m.detail)',
                    ids,
                    row=scalar(int),
                ), mirror

    asyncio.run(run())


def test_extents_read_and_bind_as_bounds_tuples(postgres: Postgres) -> None:
    from gres import Literal

    pa = pytest.importorskip('pyarrow')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; CREATE TEMP TABLE pts(g geometry); '
                "INSERT INTO pts VALUES ('POINT(1 2 3)'), ('POINT(-4.5 6 7)'), (NULL)"
            )
            # GeoJSON bbox order: every minimum, then every maximum.
            assert await db.fetch_one(
                'SELECT ST_Extent(g), ST_3DExtent(g) FROM pts', row=tuple
            ) == ((-4.5, 2.0, 1.0, 6.0), (-4.5, 2.0, 3.0, 1.0, 6.0, 7.0))
            assert (
                await db.fetch_one(
                    'SELECT ST_Extent(g) FROM pts WHERE false', row=scalar(object)
                )
                is None
            )
            # A bound needing all 17 digits reaches PostGIS unchanged.
            exact = (0.30000000000000004, -1e-300, 1e300, 2.5)
            assert (
                await db.fetch_one(
                    'SELECT ST_XMin(b), ST_YMin(b), ST_XMax(b), ST_YMax(b) '
                    'FROM (SELECT $1::box2d AS b) s',
                    (exact,),
                    row=tuple,
                )
                == exact
            )
            assert await db.fetch_one(
                'SELECT $1::box3d, $2::box2d',
                ([1, 2, 3, 4, 5, 6], 'BOX(1 2,3 4)'),
                row=tuple,
            ) == ((1.0, 2.0, 3.0, 4.0, 5.0, 6.0), (1.0, 2.0, 3.0, 4.0))
            with pytest.raises(
                errors.EncodingError,
                match=r'box2d parameter requires \(xmin, ymin, xmax, ymax\)',
            ):
                await db.execute('SELECT $1::box2d', ((1, 2, 3, 4, 5, 6),))
            box2 = (1, 2, 3, 4)
            box3 = (1, 2, 3, 4, 5, 6)
            assert await db.fetch_one(
                'SELECT $1::box2d[], $2::box3d[]',
                ([box2, None], [[box3, None], [None, box3]]),
                row=tuple,
            ) == ([box2, None], [[box3, None], [None, box3]])
            assert await db.fetch_one(
                'SELECT $boxes', {'boxes': Literal([box3], type='box3d[]')}, row=tuple
            ) == ([box3],)
            async with db.stream_arrow(
                'SELECT ST_Extent(g) AS e2, ST_3DExtent(g) AS e3 FROM pts '
                'UNION ALL SELECT NULL, NULL'
            ) as stream:
                schema = pa.schema(stream.schema)
                table = pa.Table.from_batches([
                    pa.record_batch(b) async for b in stream
                ])
            for name in ('e2', 'e3'):
                field = schema.field(name)
                assert field.metadata[b'ARROW:extension:name'] == b'geoarrow.box'
                assert all(not child.nullable for child in field.type)
            assert table.column('e2').to_pylist() == [
                {'xmin': -4.5, 'ymin': 2.0, 'xmax': 1.0, 'ymax': 6.0},
                None,
            ]
            assert table.column('e3').to_pylist()[0] == {
                'xmin': -4.5,
                'ymin': 2.0,
                'zmin': 3.0,
                'xmax': 1.0,
                'ymax': 6.0,
                'zmax': 7.0,
            }

    asyncio.run(run())


def test_exact_scalar_selects_postgis_carrier(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            sql = 'SELECT ST_Point(1,2,4326)'
            geometry = await db.fetch_one(sql, row=scalar(EwkbGeometry))
            geography = await db.fetch_one(
                sql + '::geography', row=scalar(EwkbGeography | None)
            )
            assert type(geometry) is EwkbGeometry and geometry.srid == 4326
            assert type(geography) is EwkbGeography and geography.srid == 4326
            assert await db.fetch_one(sql, row=tuple[EwkbGeometry]) == (geometry,)
            async with db.prepare(sql, row=tuple[EwkbGeometry]) as prepared:
                assert await prepared.fetch_one() == (geometry,)
            async with db.stream(sql, row=tuple[EwkbGeometry]) as stream:
                assert await anext(stream) == (geometry,)
            mixed = 'SELECT ST_Point(1,2,4326), ST_Point(3,4,4326)'
            first, second = await db.fetch_one(mixed, row=tuple[EwkbGeometry, object])
            assert first == geometry
            import gometry

            assert isinstance(second, gometry.Point)
            with pytest.raises(errors.DecodingError) as failed:
                await db.fetch_one(
                    sql, row=tuple[EwkbGeometry], decoding=Decoding(geometry='gometry')
                )
            assert failed.value.phase == 'decode'
            assert isinstance(failed.value.__cause__, TypeError)
            async with db.prepare(sql, row=scalar(EwkbGeometry)) as statement:
                assert await statement.fetch_one() == geometry
            async with db.stream(sql, row=scalar(EwkbGeometry)) as rows:
                assert await anext(rows) == geometry

    asyncio.run(run())


def test_exact_scalar_constructs_from_other_postgis_family(postgres: Postgres) -> None:
    async def run() -> None:
        exact = Decoding(geometry='exact')
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            sql = 'SELECT ST_Point(1,2,4326)::geography'
            source = await db.fetch_one(sql, row=scalar(), decoding=exact)
            assert type(source) is EwkbGeography
            geometry = await db.fetch_one(sql, row=scalar(EwkbGeometry), decoding=exact)
            assert type(geometry) is EwkbGeometry and geometry == EwkbGeometry(source)

    asyncio.run(run())


@pytest.mark.parametrize('provider', ['shapely', 'bytes'])
@pytest.mark.parametrize('with_gometry', [True, False])
def test_spatial_parameter_migration_hint(
    postgres: Postgres,
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    with_gometry: bool,
) -> None:
    if not with_gometry:
        monkeypatch.setitem(sys.modules, 'gometry', None)
    if provider == 'shapely':
        shapely = pytest.importorskip('shapely')
        value = shapely.set_srid(shapely.Point(1, 2), 4326)
        ewkb = shapely.to_wkb(value, include_srid=True)
        match = r'EwkbGeometry\(shapely\.to_wkb\(.*include_srid=True'
    else:
        value = ewkb = EwkbGeometry(struct.pack('<BIdd', 1, 1, 1, 2), srid=4326).ewkb
        match = r'EwkbGeometry\(.*\)'

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            sql = 'SELECT ST_SRID($shape::geometry)'
            with pytest.raises(errors.EncodingError, match=match) as rejected:
                await db.fetch_one(sql, {'shape': value})
            assert rejected.value.parameter_name == 'shape'
            assert (
                await db.fetch_one(sql, {'shape': EwkbGeometry(ewkb)}, row=scalar(int))
                == 4326
            )

    asyncio.run(run())


def test_arrow_list_geoarrow_override_for_spatial_arrays(postgres: Postgres) -> None:
    gm = pytest.importorskip('gometry')
    from typing import LiteralString

    from arro3.core import DataType, Field, RecordBatch, Table

    wkb_geom = Field(
        'item',
        DataType.large_binary(),
        metadata={
            'ARROW:extension:name': 'geoarrow.wkb',
            'ARROW:extension:metadata': '{"crs":"EPSG:4326"}',
        },
    )
    wkb_geog = Field(
        'item',
        DataType.large_binary(),
        metadata={
            'ARROW:extension:name': 'geoarrow.wkb',
            'ARROW:extension:metadata': '{"edges":"spherical","crs":"EPSG:4326"}',
        },
    )
    point_geom = Field(
        'item',
        DataType.struct([
            Field('x', DataType.float64()),
            Field('y', DataType.float64()),
        ]),
        metadata={
            'ARROW:extension:name': 'geoarrow.point',
            'ARROW:extension:metadata': '{"crs":"EPSG:4326"}',
        },
    )
    point_geog = Field(
        'item',
        DataType.struct([
            Field('x', DataType.float64()),
            Field('y', DataType.float64()),
        ]),
        metadata={
            'ARROW:extension:name': 'geoarrow.point',
            'ARROW:extension:metadata': '{"edges":"spherical","crs":"EPSG:4326"}',
        },
    )
    expected_wkb = struct.pack('<BIdd', 1, 1, 1.0, 2.0)
    expected_wkb2 = struct.pack('<BIdd', 1, 1, 3.0, 4.0)
    geom_sql = (
        'SELECT pts FROM (VALUES '
        '(1, ARRAY[ST_Point(1,2,4326), NULL::geometry(Point,4326), ST_Point(3,4,4326)]::geometry(Point,4326)[]), '
        '(2, ARRAY[]::geometry(Point,4326)[]), '
        '(3, NULL::geometry(Point,4326)[]) '
        ') AS v(i, pts) ORDER BY i'
    )
    geog_sql = (
        'SELECT pts FROM (VALUES '
        '(1, ARRAY[ST_Point(1,2,4326)::geography, NULL::geography(Point,4326), ST_Point(3,4,4326)::geography]::geography(Point,4326)[]), '
        '(2, ARRAY[]::geography(Point,4326)[]), '
        '(3, NULL::geography(Point,4326)[]) '
        ') AS v(i, pts) ORDER BY i'
    )
    grid_sql = (
        'SELECT ARRAY[ARRAY[ST_Point(1,2,4326), NULL::geometry(Point,4326)], '
        'ARRAY[ST_Point(3,4,4326), ST_Point(5,6,4326)]]::geometry(Point,4326)[] AS pts'
    )
    expected_wkb_rows = [[expected_wkb, None, expected_wkb2], [], None]
    expected_point_rows = [
        [{'x': 1.0, 'y': 2.0}, None, {'x': 3.0, 'y': 4.0}],
        [],
        None,
    ]
    expected_grid_rows = [
        [
            [{'x': 1.0, 'y': 2.0}, None],
            [{'x': 3.0, 'y': 4.0}, {'x': 5.0, 'y': 6.0}],
        ]
    ]

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; SET search_path=pg_catalog,spatial'
            )
            cases: tuple[tuple[LiteralString, Field, Field], ...] = (
                (geom_sql, wkb_geom, point_geom),
                (geog_sql, wkb_geog, point_geog),
            )
            for sql, wkb_item, pt_item in cases:
                wkb_field = Field('pts', DataType.list(wkb_item))
                pt_field = Field('pts', DataType.list(pt_item))
                table = await db.fetch_arrow(sql, schema={'pts': wkb_field})
                assert table.schema.field(0).equals(wkb_field)
                assert table.column(0).to_pylist() == expected_wkb_rows
                async with db.stream_arrow(
                    sql, schema={'pts': pt_field}, fetch_size=2
                ) as stream:
                    assert stream.schema.field(0).equals(pt_field)
                    batches = [batch async for batch in stream]
                assert (
                    Table.from_batches(batches).column(0).to_pylist()
                    == expected_point_rows
                )
                # Empty-only batch exercises 0-length GeoArrow leaf export.
                empty_sql = (
                    'SELECT ARRAY[]::geometry(Point,4326)[] AS pts'
                    if sql is geom_sql
                    else 'SELECT ARRAY[]::geography(Point,4326)[] AS pts'
                )
                empty_tbl = await db.fetch_arrow(empty_sql, schema={'pts': pt_field})
                assert empty_tbl.column(0).to_pylist() == [[]]
            # Nested 2D List<List<geoarrow.point>> override on a 2D PostgreSQL array.
            grid_field = Field('pts', DataType.list(DataType.list(point_geom)))
            grid = await db.fetch_arrow(grid_sql, schema={'pts': grid_field})
            assert grid.schema.field(0).equals(grid_field)
            assert grid.column(0).to_pylist() == expected_grid_rows
            # Non-PostGIS array must still be rejected.
            with pytest.raises(
                errors.UnsupportedTypeError, match='requires a PostGIS source'
            ):
                await db.fetch_arrow(
                    'SELECT ARRAY[1, 2] AS pts',
                    schema={'pts': Field('pts', DataType.list(wkb_geom))},
                )
            # Round-trip a flat List<geoarrow.point> batch back through copy_from_arrow.
            await db.execute('CREATE TEMP TABLE geom_lists(pts geometry(Point,4326)[])')
            pt_table = await db.fetch_arrow(
                geom_sql, schema={'pts': Field('pts', DataType.list(point_geom))}
            )
            await db.copy_from_arrow('geom_lists', pt_table, columns=['pts'])
            assert await db.fetch_all(
                'SELECT array_length(pts, 1), ST_AsEWKT(pts[1]), pts[2] IS NULL FROM geom_lists',
                row=tuple,
            ) == [
                (3, 'SRID=4326;POINT(1 2)', True),
                (None, None, True),
                (None, None, True),
            ]

    asyncio.run(run())

    with postgres.sync_connect() as db:
        db.execute('SET search_path=pg_catalog,spatial')
        sync_cases: tuple[tuple[LiteralString, Field, Field], ...] = (
            (geom_sql, wkb_geom, point_geom),
            (geog_sql, wkb_geog, point_geog),
        )
        for sql, wkb_item, pt_item in sync_cases:
            wkb_field = Field('pts', DataType.list(wkb_item))
            pt_field = Field('pts', DataType.list(pt_item))
            table = db.fetch_arrow(sql, schema={'pts': wkb_field})
            assert table.column(0).to_pylist() == expected_wkb_rows
            with db.stream_arrow(sql, schema={'pts': pt_field}, fetch_size=2) as stream:
                batches: list[RecordBatch] = list(stream)
            assert (
                Table.from_batches(batches).column(0).to_pylist() == expected_point_rows
            )
    assert gm is not None


def test_spatial_plan_caches_lazy_crs_definitions() -> None:
    gm = pytest.importorskip('gometry')
    from gres._postgis import SpatialPlan

    # More than 4 rows selects the bulk snapshot path storing 'EPSG:<code>' strings.
    rows: list[tuple[str, str, str, str, str]] = [
        ('4326', 'EPSG', '4326', '', ''),
        ('3857', 'EPSG', '3857', '', ''),
        ('4269', 'EPSG', '4269', '', ''),
        ('32631', 'EPSG', '32631', '', ''),
        ('32632', 'EPSG', '32632', '', ''),
    ]
    plan = SpatialPlan.from_snapshot(rows)
    assert isinstance(plan.definitions[4326], str)
    first = plan[4326]
    assert isinstance(first, gm.CRS)
    assert plan.definitions[4326] is first
    assert plan[4326] is first
    # Invalid string definition still raises CRSError and is not cached.
    plan.definitions[999999] = 'NOT_A_VALID_CRS_DEFINITION'
    with pytest.raises(gm.CRSError):
        _ = plan[999999]
    assert isinstance(plan.definitions[999999], str)


def test_autocommit_spatial_ref_sys_insert_refreshes_explicit_srid(
    postgres: Postgres,
) -> None:
    gm = pytest.importorskip('gometry')

    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute(
                'CREATE SCHEMA IF NOT EXISTS spatial; CREATE EXTENSION IF NOT EXISTS postgis SCHEMA spatial; '
                'SET search_path=pg_catalog,spatial; '
                'CREATE TEMP TABLE custom_srid_pts(g geometry(Point,900012))'
            )
            # Populate the session's complete spatial_ref_sys snapshot before any DML.
            warm = await db.fetch_one(
                'SELECT ST_Point(1,2,4326)', row=scalar(gm.Geometry)
            )
            assert warm.crs == gm.CRS(4326)
            try:
                # Autocommit INSERT into spatial_ref_sys clears transaction_writes at ReadyForQuery('I').
                await db.execute(
                    'INSERT INTO spatial_ref_sys '
                    'SELECT 900012, auth_name, auth_srid, srtext, proj4text '
                    'FROM spatial_ref_sys WHERE srid = 4326 '
                    'ON CONFLICT (srid) DO NOTHING'
                )
                # Explicit SRID via SpatialParameter refreshes the missing SRID without invalidate_types().
                bound = await db.fetch_one(
                    'SELECT ST_SRID($1::geometry)',
                    (SpatialParameter(gm.Point(1, 2, space=gm.Space(crs=4326)), 900012),),
                    row=scalar(int),
                )
                assert bound == 900012
                # Typmod-fixed column with the newly inserted SRID also refreshes without DDL or invalidate_types().
                await db.execute(
                    'INSERT INTO custom_srid_pts VALUES (ST_Point(3,4,900012))'
                )
                loaded = await db.fetch_one(
                    'SELECT g FROM custom_srid_pts', row=scalar(gm.Geometry)
                )
                assert loaded.crs == gm.CRS(4326)
            finally:
                await db.execute('DELETE FROM spatial_ref_sys WHERE srid = 900012')

    asyncio.run(run())


def test_copy_from_arrow_invalid_batch_element_error(postgres: Postgres) -> None:
    async def run() -> None:
        async with postgres.connect() as db:
            await db.execute('CREATE TEMP TABLE bad_items(i int)')
            with pytest.raises(TypeError, match=r'RecordBatch.*__arrow_c_array__'):
                await db.copy_from_arrow('bad_items', [123], columns=['i'])  # pyright: ignore[reportArgumentType]

    asyncio.run(run())
