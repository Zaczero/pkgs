"""GeoJSON return types follow the input's semantic shape."""

from collections.abc import Iterator
from typing import assert_type

import gometry as gm
import pyarrow as pa
from gometry._types import GeoJsonFeature, GeoJsonFeatureCollection, GeoJsonGeometry

point: GeoJsonGeometry = {'type': 'Point', 'coordinates': [1.0, 2.0]}
feature: GeoJsonFeature = {'type': 'Feature', 'geometry': None}
collection: GeoJsonFeatureCollection = {
    'type': 'FeatureCollection',
    'features': [feature],
}

assert_type(gm.from_geojson(point), gm.Geometry)
assert_type(gm.from_geojson(feature), gm.Feature)
assert_type(gm.from_geojson(collection), gm.Features)
assert_type(gm.from_geojson([point, None]), gm.GeometryArray[gm.Geometry | None])
assert_type(
    gm.from_geojson([feature, None]), gm.GeometryArray[gm.Geometry | None] | gm.Features
)
assert_type(gm.from_geojson([point, None], as_features=True), gm.Features)
assert_type(
    gm.from_geojson('{}'),
    gm.Geometry | gm.GeometryArray[gm.Geometry | None] | gm.Feature | gm.Features,
)


def serialized_column(rows: pa.StringArray) -> None:
    # The column dtype does not tell us whether any text row contains a Feature.
    assert_type(
        gm.from_geojson(rows), gm.GeometryArray[gm.Geometry | None] | gm.Features
    )
    assert_type(
        gm.from_geojson(rows, space=gm.Space(crs=4326)),
        gm.GeometryArray[gm.Geometry | None] | gm.Features,
    )


def encoded_document(rows: gm.Features, stream: bool) -> None:
    assert_type(gm.to_geojson(gm.Point(1, 2)), bytes)
    assert_type(gm.to_geojson(rows, stream=True), Iterator[bytes])
    assert_type(gm.to_geojson(iter([rows]), stream=stream), bytes | Iterator[bytes])
