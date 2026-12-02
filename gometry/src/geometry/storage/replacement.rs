//! Coordinate replacement payload shared by array packed/mixed paths and the
//! `Coordinates` setter surface.

use std::cell::Cell;

use crate::error::Result;
use crate::geometry::storage::packed_columns::validate_replacement_ring;
use crate::geometry::{
    CoordSeq, CoordinateAxes, GeometryErrorKind, MColumn, MOrdinate, Point, Shape, SharedSlice,
    ZOrdinate,
};
#[cfg(test)]
use crate::test_support::boundary_probe;

#[derive(Clone)]
pub(crate) enum ReplacementAxis {
    Replace(SharedSlice<f64>),
    Carry,
    Drop,
}

#[derive(Clone)]
pub(crate) struct CoordinateReplacement {
    pub(crate) xs: Option<SharedSlice<f64>>,
    pub(crate) ys: Option<SharedSlice<f64>>,
    pub(crate) zs: ReplacementAxis,
    pub(crate) ms: ReplacementAxis,
    pub(crate) len: usize,
    pub(crate) axes: CoordinateAxes,
    pub(crate) positional: bool,
}

fn replacement_seq(
    old: &CoordSeq,
    replacement: &CoordinateReplacement,
    cursor: &Cell<usize>,
) -> Result<CoordSeq> {
    // Union-layout matrices preserve each sequence's axes; padded columns do
    // not add an ordinate to a member that lacked it.
    if replacement.positional
        && ((old.axes().has_z() && !replacement.axes.has_z())
            || (old.axes().has_m() && !replacement.axes.has_m()))
    {
        return Err(GeometryErrorKind::message(
            "coordinates must preserve each coordinate sequence axes",
        ));
    }
    let start = cursor.get();
    let end = start.wrapping_add(old.len());
    cursor.set(end);
    let range = start..end;
    let window = |values: &SharedSlice<f64>| replacement_window(values, range.clone());
    CoordSeq::from_shared_columns(
        replacement
            .xs
            .as_ref()
            .map_or_else(|| old.carried_xs(), window),
        replacement
            .ys
            .as_ref()
            .map_or_else(|| old.carried_ys(), window),
        replacement.axis_column_for_seq(
            &replacement.zs,
            old.axes().has_z(),
            || old.carried_zs(),
            std::convert::identity,
            range.clone(),
        ),
        replacement.axis_column_for_seq(
            &replacement.ms,
            old.axes().has_m(),
            || old.carried_ms(),
            MColumn::Shared,
            range,
        ),
    )
}

fn replacement_point(
    old: &Point,
    replacement: &CoordinateReplacement,
    cursor: &Cell<usize>,
) -> Result<Point> {
    if replacement.positional
        && ((old.axes.has_z() && !replacement.axes.has_z())
            || (old.axes.has_m() && !replacement.axes.has_m()))
    {
        return Err(GeometryErrorKind::message(
            "coordinates must preserve each coordinate sequence axes",
        ));
    }
    let index = cursor.get();
    cursor.set(index.wrapping_add(1));
    Point::new_axes(
        replacement.x_at(*old, index),
        replacement.y_at(*old, index),
        ZOrdinate(replacement.z_at(*old, index)),
        MOrdinate(replacement.m_at(*old, index)),
    )
}

fn validate_shape_rings(shape: &Shape) -> Result<()> {
    match shape {
        Shape::Polygon(polygon) => {
            for ring in polygon.rings() {
                validate_replacement_ring(ring, 0..ring.len())?;
            }
        },
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons {
                for ring in polygon.rings() {
                    validate_replacement_ring(ring, 0..ring.len())?;
                }
            }
        },
        Shape::GeometryCollection(items) => {
            for item in items {
                validate_shape_rings(item)?;
            }
        },
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..) => {},
        // Curve and surface rebuilds re-run their own admission; polygon patches still
        // need the ring check.
        Shape::Extended(extended) => {
            if let crate::geometry::ExtendedParts::Members(members) = extended.parts() {
                for member in members {
                    validate_shape_rings(member)?;
                }
            }
        },
    }
    Ok(())
}

pub(crate) fn replace_shape_coordinates(
    shape: &Shape,
    replacement: &CoordinateReplacement,
) -> Result<Shape> {
    #[cfg(test)]
    boundary_probe::record("shape replacement");
    let cursor = Cell::new(0);
    let replaced = shape.try_map_coordinate_axes(
        |axes| {
            if replacement.positional {
                axes
            } else {
                replacement.output_axes(axes)
            }
        },
        |seq| replacement_seq(seq, replacement, &cursor),
        |point| replacement_point(point, replacement, &cursor),
    )?;
    if cursor.get() != replacement.len {
        return Err(GeometryErrorKind::message(format!(
            "coordinates must have length {}, got length {}",
            replacement.len,
            cursor.get(),
        )));
    }
    validate_shape_rings(&replaced)?;
    #[cfg(test)]
    boundary_probe::record("shape replacement finished");
    Ok(replaced)
}

pub(crate) fn slice_replacement_for_shape(
    replacement: &CoordinateReplacement,
    start: usize,
    len: usize,
) -> CoordinateReplacement {
    let end = start.wrapping_add(len);
    let slice = |values: &SharedSlice<f64>| replacement_window(values, start..end);
    let axis = |values: &ReplacementAxis| match values {
        ReplacementAxis::Replace(values) => ReplacementAxis::Replace(slice(values)),
        ReplacementAxis::Carry => ReplacementAxis::Carry,
        ReplacementAxis::Drop => ReplacementAxis::Drop,
    };
    CoordinateReplacement {
        xs: replacement.xs.as_ref().map(slice),
        ys: replacement.ys.as_ref().map(slice),
        zs: axis(&replacement.zs),
        ms: axis(&replacement.ms),
        len,
        axes: replacement.axes,
        positional: replacement.positional,
    }
}

/// Keep the full immutable column when it is the requested window. A small edit
/// extracted from a large owner copies only its visible values and does not pin the rest.
fn replacement_window(
    values: &SharedSlice<f64>,
    range: std::ops::Range<usize>,
) -> SharedSlice<f64> {
    if range == (0..values.len()) {
        values.clone()
    } else {
        SharedSlice::from_vec(
            values
                .get(range)
                .expect("replacement window is inside admitted coordinates")
                .to_vec(),
        )
    }
}

impl CoordinateReplacement {
    pub(crate) const fn output_axes(&self, input: CoordinateAxes) -> CoordinateAxes {
        let has_z = match &self.zs {
            ReplacementAxis::Replace(_) => true,
            ReplacementAxis::Carry => input.has_z(),
            ReplacementAxis::Drop => false,
        };
        let has_m = match &self.ms {
            ReplacementAxis::Replace(_) => true,
            ReplacementAxis::Carry => input.has_m(),
            ReplacementAxis::Drop => false,
        };
        input.with_axes(has_z, has_m)
    }

    /// Positional matrices use the geometry's *union* axes (NaN-padded for
    /// members that lack Z/M). Each independent sequence keeps its own axes:
    /// ignore padded columns rather than fabricating or rejecting them.
    const fn ignore_union_padding_for_missing_axis(&self, member_has_axis: bool) -> bool {
        self.positional && !member_has_axis
    }

    fn axis_column_for_seq<T>(
        &self,
        axis: &ReplacementAxis,
        member_has_axis: bool,
        carry: impl FnOnce() -> Option<T>,
        wrap: impl FnOnce(SharedSlice<f64>) -> T,
        range: std::ops::Range<usize>,
    ) -> Option<T> {
        match axis {
            ReplacementAxis::Replace(values) => (!self
                .ignore_union_padding_for_missing_axis(member_has_axis))
            .then(|| wrap(replacement_window(values, range))),
            ReplacementAxis::Carry => carry(),
            ReplacementAxis::Drop => None,
        }
    }

    pub(crate) fn x_at(&self, old: Point, index: usize) -> f64 {
        self.xs.as_ref().map_or(old.x, |values| {
            *values
                .get(index)
                .expect("replacement index is bounded by its admitted coordinate count")
        })
    }

    pub(crate) fn y_at(&self, old: Point, index: usize) -> f64 {
        self.ys.as_ref().map_or(old.y, |values| {
            *values
                .get(index)
                .expect("replacement index is bounded by its admitted coordinate count")
        })
    }

    fn axis_at(
        &self,
        axis: &ReplacementAxis,
        member_has_axis: bool,
        carried: Option<f64>,
        index: usize,
    ) -> Option<f64> {
        match axis {
            ReplacementAxis::Replace(values) => {
                if self.ignore_union_padding_for_missing_axis(member_has_axis) {
                    return None;
                }
                Some(
                    *values
                        .get(index)
                        .expect("replacement index is bounded by its admitted coordinate count"),
                )
            },
            ReplacementAxis::Carry => carried,
            ReplacementAxis::Drop => None,
        }
    }

    pub(crate) fn z_at(&self, old: Point, index: usize) -> Option<f64> {
        self.axis_at(&self.zs, old.z().is_some(), old.z(), index)
    }

    pub(crate) fn m_at(&self, old: Point, index: usize) -> Option<f64> {
        self.axis_at(&self.ms, old.m().is_some(), old.m(), index)
    }

    /// Build a full `CoordSeq` from this replacement applied to `old`.
    pub(crate) fn apply_to_seq(&self, old: &CoordSeq) -> Result<CoordSeq> {
        if self.positional && old.axes() != self.axes {
            return Err(GeometryErrorKind::message(
                "coordinates must preserve each coordinate sequence axes",
            ));
        }
        let xs = self.xs.clone().unwrap_or_else(|| old.carried_xs());
        let ys = self.ys.clone().unwrap_or_else(|| old.carried_ys());
        let zs = match &self.zs {
            ReplacementAxis::Replace(values) => Some(values.clone()),
            ReplacementAxis::Carry => old.carried_zs(),
            ReplacementAxis::Drop => None,
        };
        let ms = match &self.ms {
            ReplacementAxis::Replace(values) => Some(MColumn::Shared(values.clone())),
            ReplacementAxis::Carry => old.carried_ms(),
            ReplacementAxis::Drop => None,
        };
        CoordSeq::from_shared_columns(xs, ys, zs, ms)
    }
}
