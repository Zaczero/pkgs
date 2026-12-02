//! Cartesian target-native sampling without an intermediate scalar image.
//!
//! This view borrows the same coordinate preparation as tile sampling. It changes
//! no axes, units or handedness and creates no alternate coordinate executor.

use super::cartesian::WorldPosition;
use super::sampling::{CoordinateSampling, PreparedCoordinateSampling};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::ExactRational;

/// Borrowed actual target-native Cartesian geometry and field execution.
#[derive(Clone, Copy)]
pub(super) struct WorldSampling<'map, 'request> {
    execution: CoordinateSampling<'map, 'request>,
}

impl<'request> PreparedCoordinateSampling<'_, 'request> {
    /// Borrow actual world-coordinate lineage without a tile affine.
    pub(super) fn world(&self) -> WorldSampling<'_, 'request> {
        WorldSampling {
            execution: self.view(),
        }
    }
}

impl<'map, 'request> WorldSampling<'map, 'request> {
    /// The same held request for metadata and independent original-field work.
    pub(super) const fn coordinate_request(self) -> &'map SpaceCoordinateRequest<'request> {
        self.execution.coordinate_request()
    }

    /// Observe admitted geometry once and preserve its actual target-native XY.
    pub(super) fn sample_geometry_position(
        self,
        source: &[ExactRational; 2],
    ) -> Result<WorldPosition> {
        self.execution
            .sample_geometry_coordinate(source)?
            .in_frame(Ok, Ok)
    }

    /// Enclose a source-positioning box through this exact prepared relation.
    ///
    /// Raw finalization needs its own complete range capability. Ordinary
    /// native-f64 output boxes cannot replace that missing rational enclosure.
    pub(super) fn exact_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        self.execution.exact_box_image(lower, upper)
    }
}
