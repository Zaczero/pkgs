"""GeoJSON return types follow the input's semantic shape."""

from collections.abc import Iterator, Mapping
from typing import assert_type

import gometry as gm
import pyarrow as pa
from gometry import _types as gt
from gometry._types import GeoJsonFeature, GeoJsonFeatureCollection, GeoJsonGeometry

point: GeoJsonGeometry = {'type': 'Point', 'coordinates': [1.0, 2.0]}
feature: GeoJsonFeature = {'type': 'Feature', 'geometry': None}
collection: GeoJsonFeatureCollection = {
    'type': 'FeatureCollection',
    'features': [feature],
}

assert_type(gm.from_geojson(point), gm.Geometry)
assert_type(gm.from_geo_interface(point), gm.Geometry)
assert_type(gm.from_geojson(feature), gm.Feature)
assert_type(gm.GeometryArray([feature]), gm.GeometryArray[gm.Geometry | None])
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


class _ExternalGeometry:
    @property
    def __geo_interface__(self) -> Mapping[str, object]:
        return {'type': 'point', 'coordinates': (500_000, 5_800_000)}


assert_type(
    gm.from_geo_interface(_ExternalGeometry(), space=gm.Space(crs=32632)), gm.Geometry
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
    assert_type(rows.__geo_interface__, GeoJsonFeatureCollection)
    assert_type(rows.geometries.__geo_interface__, GeoJsonFeatureCollection)
    assert_type(rows[0].__geo_interface__, GeoJsonFeature)
    assert_type(gm.to_geojson(gm.Point(1, 2)), bytes)
    assert_type(gm.to_geojson(rows, stream=True), Iterator[bytes])
    assert_type(gm.to_geojson(iter([rows]), stream=stream), bytes | Iterator[bytes])


def check_scalar_mapping_types(
    shape: gm.Geometry,
    point: gm.Point,
    points: gm.MultiPoint,
    line: gm.LineString,
    lines: gm.MultiLineString,
    polygon: gm.Polygon,
    polygons: gm.MultiPolygon,
    geometries: gm.GeometryCollection,
) -> None:
    assert_type(shape.__geo_interface__, GeoJsonGeometry)
    assert_type(point.__geo_interface__, gt.GeoJsonPointGeometry)
    assert_type(points.__geo_interface__, gt.GeoJsonMultiPointGeometry)
    assert_type(line.__geo_interface__, gt.GeoJsonLineStringGeometry)
    assert_type(lines.__geo_interface__, gt.GeoJsonMultiLineStringGeometry)
    assert_type(polygon.__geo_interface__, gt.GeoJsonPolygonGeometry)
    assert_type(polygons.__geo_interface__, gt.GeoJsonMultiPolygonGeometry)
    assert_type(geometries.__geo_interface__, gt.GeoJsonGeometryCollectionGeometry)
    for ring in polygon.__geo_interface__['coordinates']:
        for position in ring:
            assert_type(position, gt.GeoJsonPosition)
