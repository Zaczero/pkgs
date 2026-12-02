mod bounds;
mod occurrences;
mod ordinates;
mod owners;
mod parts;
mod points;
mod runs;
pub(crate) use occurrences::{
    for_each_parity_leaf_with_work, for_each_weighted_leaf, for_each_weighted_leaf_with_work,
};
pub(crate) use ordinates::shape_axes_all_z;
pub(crate) use owners::{RunIdentity, SharedShapeOwners, SupportRunKind};
pub(crate) use points::PointSet;
pub(crate) use runs::{
    Component, CoordRun, Lineal, MetricSupportRun, Polygonal, linework_first_point,
};
#[cfg(test)]
mod tests;
use std::convert::Infallible;
use std::hash::Hash;
use std::ops::ControlFlow;

use crate::collections::{FastHashMap, FastHashSet, HashSet, fast_hash_state};
use crate::error::Result;
use crate::geometry::access::{bounds_from_iter, canonicalize_zero, column_minmax, line_length};
use crate::geometry::{
    Bounds, CoordSeq, CoordinateAxes, Coordinates as _, Dimension, GeometryErrorKind, GeometryKind,
    HasM, HasZ, LineSeq, MultiLineString, MultiMember, MultiPoint, MultiPolygon, Point, PointKey,
    Polygon, Shape, ShapeCountQuery, ShapeOwnerKey, VisiblePointRunKey, VisibleXYKey,
    line_length_3d,
};

impl Shape {
    /// Whether an explicit Full polygon occurs in this value's union support.
    ///
    /// Shared collection owners are visited once. A union may also cover the
    /// whole surface without containing an explicit Full member.
    pub(crate) fn has_full_polygon(&self) -> bool {
        fn visit(shape: &Shape, owners: &mut SharedShapeOwners) -> bool {
            match shape {
                Shape::Polygon(polygon) => polygon.is_full(),
                Shape::MultiPolygon(polygons) => polygons.iter().any(Polygon::is_full),
                Shape::GeometryCollection(parts) => {
                    owners.first_collection(parts.as_slice(), parts.members_are_shared())
                        && parts.iter().any(|part| visit(part, owners))
                },
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::Empty(..)
                | crate::geometry::Shape::Extended(_) => false,
            }
        }
        visit(self, &mut SharedShapeOwners::for_collections())
    }

    pub(crate) fn scaled_length<const HAS_Z: bool>(&self, scale: f64) -> f64 {
        let mut total = 0.0;
        self.for_each_segment_chain(|chain| {
            total += super::scaled_line_length_columns::<HAS_Z>(
                chain.xs(),
                chain.ys(),
                if HAS_Z {
                    chain.zs().expect("3D length already admitted Z")
                } else {
                    &[]
                },
                scale,
            );
        });
        total
    }

    /// Sum stored rings in an admitted coordinate-plane interpretation.
    ///
    /// The caller must have admitted Planar Space; this reducer does not
    /// interpret selected geographic surface sides or coordinate-free Full.
    pub fn area(&self) -> f64 {
        canonicalize_zero(match self {
            Self::Polygon(polygon) => polygon.area(),
            Self::MultiPolygon(polygons) => polygons.iter().map(Polygon::area).sum(),
            Self::GeometryCollection(geometries) => geometries.iter().map(Self::area).sum(),
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::Empty(..) => 0.0,
            Self::Extended(extended) => extended.area(),
        })
    }

    pub fn length(&self) -> f64 {
        canonicalize_zero(match self {
            Self::Point(_) | Self::MultiPoint(_) | Self::Empty(..) => 0.0,
            Self::LineString(points) => line_length(points),
            Self::MultiLineString(lines) => lines.iter().map(|line| line_length(line)).sum(),
            Self::Polygon(polygon) => polygon.length(),
            Self::MultiPolygon(polygons) => polygons.iter().map(Polygon::length).sum(),
            Self::GeometryCollection(geometries) => geometries.iter().map(Self::length).sum(),
            Self::Extended(extended) => extended.length(),
        })
    }

    /// Total 3D (Euclidean) length, folding `sqrt(dx² + dy² + dz²)` over every
    /// segment. Every vertex that participates in a segment must carry a Z
    /// ordinate; otherwise [`GeometryErrorKind::MissingZ`] is returned rather than
    /// silently treating the missing elevation as 0.
    pub fn length_3d(&self) -> Result<f64> {
        match self {
            Self::Point(_) | Self::MultiPoint(_) | Self::Empty(..) => Ok(0.0),
            Self::LineString(points) => line_length_3d(points),
            Self::MultiLineString(lines) => lines.iter().map(line_length_3d).sum(),
            Self::Polygon(polygon) => polygon.rings().map(|ring| line_length_3d(&ring)).sum(),
            Self::MultiPolygon(polygons) => polygons
                .iter()
                .flat_map(Polygon::rings)
                .map(|ring| line_length_3d(&ring))
                .sum(),
            Self::GeometryCollection(geometries) => geometries.iter().map(Self::length_3d).sum(),
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
        .map(canonicalize_zero)
    }
}
