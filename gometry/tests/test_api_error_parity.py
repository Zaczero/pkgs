"""Exception registration, attribute parity, standardized APIs, and PyO3 fast paths."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import gometry as gm
import numpy as np
import pytest
from gometry import _lib


def _stub_exception_attrs() -> dict[str, set[str]]:
    """Parse exception class attributes declared in ``_lib.pyi``."""
    stub_path = Path(__file__).resolve().parents[1] / 'python' / 'gometry' / '_lib.pyi'
    tree = ast.parse(stub_path.read_text(encoding='utf-8'))
    attrs: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        if not (node.name.endswith('Error') or node.name.endswith('Warning')):
            continue
        declared: set[str] = set()
        for item in node.body:
            if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
                declared.add(item.target.id)
        attrs[node.name] = declared
    return attrs


def test_exception_registration_hierarchy_and_stub_attribute_parity() -> None:
    """Every native exception is exported, properly rooted, and stub-parity checked."""
    lib_exceptions = {
        name: getattr(_lib, name)
        for name in dir(_lib)
        if isinstance(getattr(_lib, name), type)
        and issubclass(getattr(_lib, name), BaseException)
    }
    assert set(lib_exceptions) == {
        'AccuracyWarning',
        'CRSError',
        'CRSMismatchError',
        'GeometryError',
        'GeometryTypeError',
        'InvalidGeometryError',
        'ParseError',
        'RepresentabilityError',
        'ResourceLimitError',
        'TransformError',
    }
    for name, cls in lib_exceptions.items():
        assert name in gm.__all__, f'{name} missing from gometry.__all__'
        assert getattr(gm, name) is cls

    # 3-root + RepresentabilityError inheritance contract.
    assert issubclass(gm.GeometryError, ValueError)
    assert issubclass(gm.InvalidGeometryError, gm.GeometryError)
    assert issubclass(gm.ParseError, gm.GeometryError)
    assert issubclass(gm.CRSError, gm.GeometryError)
    assert issubclass(gm.CRSMismatchError, gm.CRSError)
    assert issubclass(gm.TransformError, gm.CRSError)
    assert issubclass(gm.GeometryTypeError, TypeError)
    assert issubclass(gm.ResourceLimitError, RuntimeError)
    assert issubclass(gm.RepresentabilityError, OverflowError)
    assert issubclass(gm.AccuracyWarning, UserWarning)

    # Built-in OverflowError must NEVER be monkey-patched.
    assert not hasattr(OverflowError, 'code')
    assert not hasattr(OverflowError, 'operation')

    # GeoParquet-only .category was removed from GeometryError.
    assert not hasattr(gm.GeometryError, 'category')

    # Every attribute declared in _lib.pyi exists on the runtime class with None default.
    stub_attrs = _stub_exception_attrs()
    assert set(stub_attrs) == set(lib_exceptions)
    for name, expected_attrs in stub_attrs.items():
        cls = lib_exceptions[name]
        for attr in expected_attrs:
            assert hasattr(cls, attr), f'{name}.{attr} missing at runtime'
            assert getattr(cls, attr) is None, f'{name}.{attr} default must be None'


def test_error_attributes_populated_across_subsystems() -> None:
    """GeometryTypeError.got, CRSError.crs, ParseError.position, ResourceLimitError."""
    with pytest.raises(gm.GeometryTypeError) as exc_scalar:
        gm.Point(0, 0).line_merge()
    assert exc_scalar.value.got == 'Point'

    with pytest.raises(gm.GeometryTypeError) as exc_arr:
        gm.GeometryArray([gm.Point(0, 0)]).line_merge()
    assert exc_arr.value.got == 'Point'

    with pytest.raises(gm.GeometryTypeError) as exc_cov:
        gm.coverage_is_valid([gm.Point(0, 0)])
    assert exc_cov.value.got == 'Point'

    with pytest.raises(gm.CRSError) as exc_crs:
        gm.CRS('INVALID_AUTH:999999')
    assert exc_crs.value.crs == 'INVALID_AUTH:999999'

    with pytest.raises(gm.ParseError) as exc_poly:
        gm.from_polyline('_p~iF')
    assert exc_poly.value.format == 'polyline'
    assert exc_poly.value.position is not None

    with pytest.raises(gm.ResourceLimitError) as exc_budget:
        gm.h3_cover(
            gm.box(0, 0, 10, 10, space=gm.Space(crs=4326)), resolution=7, max_cells=1
        )
    assert exc_budget.value.code == 'output_limit'
    assert exc_budget.value.parameter == 'max_cells'

    with pytest.raises(gm.ParseError) as exc_plus:
        gm.pluscode_polygon('INVALID')
    assert exc_plus.value.format == 'pluscode'

    with pytest.raises(gm.ParseError) as exc_pickle:
        _lib._unpickle_cell_array_v1([1], 'unknown_grid', None)
    assert exc_pickle.value.format == 'pickle'


def test_mvt_error_classifications() -> None:
    with pytest.raises(gm.GeometryError):
        gm.TileBounds((0, 0, 1), space=gm.Space(crs=3857))
    with pytest.raises(gm.GeometryError):
        gm.TileBounds((1, 0, 1, 1), space=gm.Space(crs=3857))
    with pytest.raises(gm.GeometryError):
        gm.MVTLayer(gm.Features([gm.Point(1, 1)]), extent=0)
    with pytest.raises(gm.CRSError):
        gm.MVTLayer(gm.Features([gm.Point(1, 1, space=gm.Space(crs=4326))]))
    with pytest.raises(gm.GeometryTypeError) as exc_gc:
        gm.MVTLayer(gm.Features([gm.GeometryCollection([gm.Point(1, 1)])]))
    assert exc_gc.value.got == 'GeometryCollection'


def test_crs_transform_returns_column_tuple_even_for_two_points() -> None:
    xs, ys = gm.crs_transform(4326, 3857, [0.0, 1.0], [0.0, 2.0])
    assert isinstance(xs, np.ndarray) and isinstance(ys, np.ndarray)
    assert xs.shape == (2,) and ys.shape == (2,)
    assert not xs.flags.writeable and not ys.flags.writeable
    assert xs[0] == pytest.approx(0.0) and ys[0] == pytest.approx(0.0)
    assert xs[1] > 100_000.0 and ys[1] > 200_000.0

    xs3, ys3, zs3 = gm.crs_transform(4979, 4978, [0.0, 1.0], [0.0, 2.0], [10.0, 20.0])
    assert xs3.shape == ys3.shape == zs3.shape == (2,)
    assert not zs3.flags.writeable


def test_removed_legacy_exports_absent() -> None:
    removed = [
        'Groups',
        'GroupsIterator',
        'TileFrame',
        'to_feature',
        'to_feature_collection',
        'h3_union',
        'h3_intersection',
        'h3_difference',
        's2_union',
        's2_intersection',
        's2_difference',
        'geohash_union',
        'geohash_intersection',
        'geohash_difference',
        'tile_union',
        'tile_intersection',
        'tile_difference',
    ]
    for name in removed:
        assert not hasattr(gm, name), f'removed export {name} still present on gometry'
    assert not hasattr(gm.Point(0, 0), 'repair')
    assert not hasattr(gm.GeometryArray([gm.Point(0, 0)]), 'repair')
    assert not hasattr(gm.Point(0, 0).validate(), 'valid')


def test_uniform_cell_depth_and_tile_positional_lonlat() -> None:
    h3 = gm.H3Cell(13.4, 52.5, resolution=7)
    s2 = gm.S2Cell(13.4, 52.5, level=12)
    gh = gm.GeohashCell(13.4, 52.5, precision=6)
    tile = gm.Tile(13.4, 52.5, zoom=12)
    assert (h3.depth, s2.depth, gh.depth, tile.depth) == (7, 12, 6, 12)
    assert tile == gm.Tile(x=tile.x, y=tile.y, zoom=12)


def test_features_interop_methods_and_geometry_to_geoparquet(tmp_path: Path) -> None:
    import importlib.util

    import pandas as pd
    import pyarrow as pa

    wgs84_planar = gm.Space(crs=4326, model='planar')
    pts = gm.GeometryArray([
        gm.Point(1, 2, space=wgs84_planar),
        gm.Point(3, 4, space=wgs84_planar),
    ])
    feats = gm.Features.from_columns(pts, columns={'name': ['a', 'b']}, ids=[10, 20])

    # Feature / Features.to_geojson()
    feat_json = json.loads(feats[0].to_geojson())
    assert feat_json['type'] == 'Feature' and feat_json['id'] == 10
    fc_json = json.loads(feats.to_geojson())
    assert fc_json['type'] == 'FeatureCollection' and len(fc_json['features']) == 2

    # Features.{to_pandas, to_polars, to_geopandas}
    df = feats.to_pandas()
    assert isinstance(df, pd.DataFrame)
    assert list(df.columns) == ['geometry', 'name', 'id']
    assert len(df) == 2

    if importlib.util.find_spec('polars') is not None:
        import polars as pl

        pl_df = feats.to_polars()
        assert isinstance(pl_df, pl.DataFrame)
        assert pl_df.columns == ['geometry', 'name', 'id']
        assert len(pl_df) == 2

    if importlib.util.find_spec('geopandas') is not None:
        import geopandas as gpd

        gdf = feats.to_geopandas()
        assert isinstance(gdf, gpd.GeoDataFrame)
        assert len(gdf) == 2

    # Geometry.to_geoparquet()
    pq_file = tmp_path / 'single.parquet'
    gm.Point(1, 2, space=wgs84_planar).to_geoparquet(
        pq_file, attributes={'tag': ['ok']}
    )
    loaded = gm.from_geoparquet(pq_file)
    assert len(loaded) == 1
    assert loaded.geometries[0] == gm.Point(1, 2, space=wgs84_planar)
    assert loaded.properties[0] == {'tag': 'ok'}

    # from_arrow_batches(..., crs=..., epoch=...)
    raw_table = pa.table({
        'geometry': gm.GeometryArray([gm.Point(1, 2), gm.Point(3, 4)]).to_arrow(),
        'k': [1, 2],
    })
    reader = pa.RecordBatchReader.from_batches(
        raw_table.schema, raw_table.to_batches(max_chunksize=1)
    )
    batches = list(gm.from_arrow_batches(reader, crs=4326, epoch=2020.5))
    assert len(batches) == 2
    for batch in batches:
        assert batch.geometries.crs == gm.CRS(4326)
        assert batch.geometries.epoch == 2020.5


def test_pyo3_fast_paths_geojson_index_and_coords() -> None:
    # GeoJSON unescaped/escaped strings, numbers, key interning, unsorted keys.
    payload = json.dumps({
        'type': 'FeatureCollection',
        'features': [
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [1, 2]},
                'properties': {
                    'plain': 'hello',
                    'escaped': 'line1\n"quoted"\t\\slash\u00e9',
                    'neg': -42,
                    'big': 9007199254740993,
                    'sci': 1.25e-4,
                },
            },
            {
                'type': 'Feature',
                'geometry': {'type': 'Point', 'coordinates': [3, 4]},
                'properties': {
                    'sci': -2.5,
                    'plain': 'world',
                    'escaped': 'ok',
                    'neg': 0,
                    'big': 1,
                },
            },
        ],
    })
    feats = gm.from_geojson(payload, as_features=True)
    assert feats.properties[0] == {
        'plain': 'hello',
        'escaped': 'line1\n"quoted"\t\\slash\u00e9',
        'neg': -42,
        'big': 9007199254740993,
        'sci': 1.25e-4,
    }
    assert feats.properties[1] == {
        'sci': -2.5,
        'plain': 'world',
        'escaped': 'ok',
        'neg': 0,
        'big': 1,
    }

    # SpatialIndex root-envelope miss + rect.covers(entry) shortcut + domain caching.
    geoms = gm.GeometryArray([
        gm.Point(1, 1),
        gm.LineString([(2, 2), (3, 3)]),
        gm.box(4, 4, 5, 5),
    ])
    idx = gm.SpatialIndex(geoms)
    assert idx.query(gm.box(100, 100, 101, 101)).tolist() == []
    assert idx.query(gm.box(0, 0, 10, 10), predicate='intersects').tolist() == [0, 1, 2]
    assert idx.query(gm.box(0, 0, 10, 10), predicate='contains').tolist() == [0, 1, 2]

    # Coordinates single_seq fast path & exact float64 dtype fast path.
    line = gm.LineString([(0, 1), (2, 3), (4, 5)], z=[10, 20, 30], m=[100, 200, 300])
    mat64: Any = np.asarray(line.coords, dtype=np.float64)
    mat32: Any = np.asarray(line.coords, dtype=np.float32)
    assert mat64.dtype == np.float64 and mat64.shape == (3, 4)
    assert mat32.dtype == np.float32 and mat32.shape == (3, 4)
    np.testing.assert_array_equal(
        mat64,
        [[0.0, 1.0, 10.0, 100.0], [2.0, 3.0, 20.0, 200.0], [4.0, 5.0, 30.0, 300.0]],
    )
