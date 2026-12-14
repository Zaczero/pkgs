//! Geometry deserialization free functions: WKT, WKB, and `GeoJSON` input.
//!
//! `from_wkt`/`from_wkb`/`from_geojson` parse single geometries or sequences
//! into `Geometry`/`GeometryArray`, sharing the crate-root codecs and array
//! packing via `use super::*`. (Serialization lives on the `#[pymethods]`.)

mod feature;
mod from;
mod geojson;
mod pickle;

pub(crate) use feature::{
    _to_feature, _to_feature_collection, feature_collection_geojson,
    feature_collection_geojson_frame, feature_collection_geojson_page, feature_geojson,
    geojson_document_bytes,
};
pub(crate) use from::{apply_wire_convention_to_array, from_wkb, from_wkt, import_context};
pub(crate) use geojson::{from_geo_interface, from_geojson};
pub(crate) use pickle::{
    _unpickle_geometry_array_v2, _unpickle_geometry_v2, _unpickle_packed_array_v2, reduce_geometry,
    reduce_geometry_array, unpickle_coordinates_v1,
};
