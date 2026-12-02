//! Preserve coordinate field dimensions while assembling independently selected overlay parts.

use crate::geometry::{CoordSeq, CoordinateAxes, Point, Polygon};

/// Parts sharing a coordinate dimensionality in the published geometry.
#[derive(Default)]
pub(super) struct AxisParts {
    pub(super) points: Vec<Point>,
    pub(super) lines: Vec<CoordSeq>,
    pub(super) polygons: Vec<Polygon>,
}

impl AxisParts {
    const fn is_empty(&self) -> bool {
        self.points.is_empty() && self.lines.is_empty() && self.polygons.is_empty()
    }
}

/// Output groups keyed by the admitted Z/M bits in `CoordinateAxes`.
#[derive(Default)]
pub(super) struct OutputAxesGroups([AxisParts; 4]);

impl OutputAxesGroups {
    /// Append only parts admitted for these exact coordinate axes.
    pub(super) fn for_axes(&mut self, axes: CoordinateAxes) -> &mut AxisParts {
        self.0
            .get_mut(usize::from(axes.bits()))
            .expect("coordinate axes select one of four output groups")
    }

    /// Publish occupied groups in canonical dimensional order, independent of insertion.
    pub(super) fn into_nonempty(self) -> impl Iterator<Item = (CoordinateAxes, AxisParts)> {
        [
            CoordinateAxes::XY,
            CoordinateAxes::XYZ,
            CoordinateAxes::XYM,
            CoordinateAxes::XYZM,
        ]
        .into_iter()
        .zip(self.0)
        .filter(|(_, parts)| !parts.is_empty())
    }
}
