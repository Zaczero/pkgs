//! Candidate degree windows derived from an S2 cell's outward bounds.

use crate::geometry::Bounds;
use crate::grid::spherical_arc::{
    Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees, DegreeWindowResult,
};

const HALF_TURN_DEGREES: f64 = 180.0;

/// The selected source query owns the relation; this retains only the cell's
/// canonical degree-window spelling for conservative bound probes.
#[derive(Clone, Copy, Debug)]
pub(super) struct RectangularCandidate {
    windows: DegreeWindowResult,
}

impl RectangularCandidate {
    pub(super) fn from_bounds(bounds: Bounds) -> Self {
        Self {
            windows: degree_windows_from_bounds(bounds),
        }
    }

    pub(super) const fn windows(&self) -> DegreeWindowResult {
        self.windows
    }
}

fn degree_windows_from_bounds(bounds: Bounds) -> DegreeWindowResult {
    let (Some(latitude), Some(longitude)) = (
        Bound::new(bounds.miny(), bounds.maxy()),
        if bounds.minx() <= -HALF_TURN_DEGREES && bounds.maxx() >= HALF_TURN_DEGREES {
            Some(CertifiedLongitudeDegrees::Full)
        } else if bounds.minx() > bounds.maxx() {
            Bound::new(bounds.minx(), HALF_TURN_DEGREES)
                .zip(Bound::new(-HALF_TURN_DEGREES, bounds.maxx()))
                .map(|(west, east)| CertifiedLongitudeDegrees::Two((west, east).into()))
        } else {
            Bound::new(bounds.minx(), bounds.maxx()).map(CertifiedLongitudeDegrees::One)
        },
    ) else {
        return DegreeWindowResult::Boundary;
    };
    DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    })
}
