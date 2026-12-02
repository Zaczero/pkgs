//! Geometry data model: every type and its inherent/core-trait impls.
//!
//! The `Shape` enum, coordinate storage (`CoordSeq`, `Point`, `Ring`,
//! `Polygon`, `Bounds`, `Segment`), the `Coordinates` trait, the option/kind
//! enums, and `GeometryErrorKind`. Behavior lives in the sibling concern
//! modules; the shared geometry kernel stays in the module root.

mod areal;
mod coordseq;
mod csr;
mod error;
mod point;
pub(in crate::geometry) mod point_key;
mod primitives;
pub(in crate::geometry) mod results;
mod ring;
mod shape;
pub(in crate::geometry) mod shape_data;
mod shared_slice;

pub(crate) use areal::{Polygon, PolygonRegion, StoredRings, SurfaceRing, SurfaceSide};
pub(crate) use coordseq::{
    CoordIter, CoordSeq, CoordSeqBuilder, CoordWindow, MColumn, VisiblePointRunKey, VisibleXYKey,
    coerce_to_common_axes, coordinate_columns_eq,
};
pub(crate) use csr::{
    CsrOffsetBuilder, CsrOffsetColumn, CsrOffsetWindow, GeometryKind, PolygonLevel, RingLevel,
    ensure_coordseq_vertex_capacity, extended_kind,
};
pub(crate) use error::{GeometryErrorKind, PrecisionAddress};
pub(in crate::geometry) use primitives::GeographicMetricKey;
pub(crate) use primitives::{
    Bounds, CoordinateAxes, DistanceParts, HasM, HasZ, MOrdinate, Point, Segment, XY, ZOrdinate,
};
pub(crate) use ring::{Coordinates, Ring};
pub(crate) use shape::{
    BufferCapStyle, BufferJoinStyle, BufferSide, ExtendedParts, ExtendedShape, LineSeq,
    MAX_NESTING, MultiLineString, MultiMember, MultiPoint, MultiPolygon, OffsetMode, RepairMethod,
    Shape, ShapeCountQuery, ShapeHeapMemo, ShapeOwnerKey, SimplifyMethod, SmoothMethod,
    VoronoiBoundary,
};
pub(crate) use shared_slice::{SharedSlice, SharedSliceIter};

#[cfg(test)]
mod tests;
