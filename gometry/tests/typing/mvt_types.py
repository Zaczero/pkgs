"""Static return types for local MVT decoding."""

from collections.abc import Generator, Sequence
from typing import assert_type

import gometry as gm


def local_results(payload: bytes) -> None:
    assert_type(gm.from_mvt(payload, layer='roads'), gm.MVTLayer)
    assert_type(gm.from_mvt(payload), dict[str, gm.MVTLayer])
    assert_type(gm.from_mvt(payload, layer='roads').features.ids, Sequence[int | None])
    tile = gm.Tile(x=0, y=0, zoom=0)
    assert_type(
        gm.from_mvt(payload, layer='roads', tile=tile),
        gm.Features[gm.Geometry, str | bool | int | float | None, int],
    )
    target = gm.Space(crs=4326, model='spherical')
    assert_type(
        gm.from_mvt(
            payload,
            layer='roads',
            tile=tile,
            target_space=target,
            tolerance=1,
            unit='meters',
        ),
        gm.Features[gm.Geometry, str | bool | int | float | None, int],
    )
    assert_type(
        gm.from_mvt(payload, layer='roads').to_features(tile=tile, target_space=target),
        gm.Features[gm.Geometry, str | bool | int | float | None, int],
    )
    assert_type(gm.from_mvt(payload, target_space=None), dict[str, gm.MVTLayer])


def prepared_source(features: gm.Features) -> None:
    source = gm.MVTSource(features, extent=4096, tolerance=0)
    tile = gm.Tile(x=0, y=0, zoom=0)
    frame = gm.TileBounds((0, 0, 1, 1))
    assert_type(frame.space, gm.Space)
    custom = gm.MVTSource(features, target_space=frame.space)
    assert_type(gm.mvt_prepare(custom, frame=frame), gm.MVTLayer)
    assert_type(gm.mvt_prepare(source, tile=tile), gm.MVTLayer)
    assert_type(gm.mvt_prepare(features, frame=frame, method='dp'), gm.MVTLayer)
    assert_type(gm.to_mvt(source, layer='places', tile=tile), bytes)
    assert_type(gm.mvt_query_regions(frame=frame), tuple[gm.TileBounds, ...])
    assert_type(
        gm.mvt_tiles({'places': source}, tiles=[tile]),
        Generator[tuple[gm.Tile, bytes], None, None],
    )
