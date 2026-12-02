//! Correlated construction geometry retained only within one mapped attempt.
//!
//! The coordinate owner qualifies and issues the cell while its actual request
//! is held. Positions retain only its geometry, not the request or a receipt;
//! replacing an image retires these facts with its coordinate observations.

use crate::error::Result;
use crate::geometry::ExactRational;

/// An admitted raw cell after the exact affine into this position's frame.
///
/// These four cyclic vertices describe the complete correlated set, including
/// degenerate cells. Its bounding rectangle is not an admissible substitute.
#[derive(Clone)]
pub(in crate::geometry::space_conversion) struct CartesianConstructionCell {
    vertices: [[ExactRational; 2]; 4],
}

impl CartesianConstructionCell {
    /// Freeze geometry already admitted by the actual coordinate-operation owner.
    pub(in crate::geometry::space_conversion) const fn from_admitted(
        vertices: [[ExactRational; 2]; 4],
    ) -> Self {
        Self { vertices }
    }

    /// Transport every correlated vertex through the same actual frame affine.
    pub(in crate::geometry::space_conversion) fn transform(
        &mut self,
        mut affine: impl FnMut([ExactRational; 2]) -> Result<[ExactRational; 2]>,
    ) -> Result<()> {
        for vertex in &mut self.vertices {
            let previous =
                std::mem::replace(vertex, [ExactRational::zero(), ExactRational::zero()]);
            *vertex = affine(previous)?;
        }
        Ok(())
    }

    /// Cyclic vertices in the SAME frame as the owning coordinate observation.
    pub(in crate::geometry::space_conversion) const fn vertices(&self) -> &[[ExactRational; 2]; 4] {
        &self.vertices
    }
}

/// Construction freedom of one actual use, independent of sampling resolution.
pub(in crate::geometry::space_conversion) enum CartesianConstructionConstraint<'position> {
    /// Complete affine evaluation remains pinned to its rational coordinates.
    Pinned(&'position [ExactRational; 2]),
    /// Only this provider-admitted correlated set permits movement.
    Cell(&'position CartesianConstructionCell),
    /// No qualified local family model/applicable suffix was available.
    Unavailable,
}
