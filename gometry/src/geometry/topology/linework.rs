//! Native quotient linework operations, cycle nesting and diagnostic records.
//!
//! Retained Q lends directed curves and coarsened faces. This layer owns their
//! shell/hole nesting policy and each diagnostic's original recipient.

mod nesting;
pub(super) use nesting::{
    FaceBoundaryCycle, FaceCycleRole, face_nesting_selection, unbounded_face_from_cycle_roles,
};

use super::exact::SourceRowId;
use crate::geometry::CoordSeq;

/// Construction policy over the complete admitted quotient linework.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry) enum QProducer {
    /// Publish every native atom as noded curve support.
    Node,
    /// Publish minimal bounded faces and optionally their unused source curves.
    Polygonize,
    /// Compose nested native cycles into occupied areas.
    BuildArea,
}

impl QProducer {
    pub(in crate::geometry::topology) const fn operation(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Polygonize => "polygonize",
            Self::BuildArea => "build_area",
        }
    }
}

/// Why an original source curve does not contribute a selected polygon.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology) enum DiagnosticKind {
    /// An unused connecting span remains after bounded faces are selected.
    Cut,
    /// A terminal chain has no enclosing face.
    Dangle,
    /// A closed source walk cannot bound a classified region.
    InvalidRing,
}

/// An actual native curve with attributes resolved for its original source row.
#[derive(Clone)]
pub(in crate::geometry::topology) struct QDiagnosticLine {
    pub(in crate::geometry::topology) kind: DiagnosticKind,
    pub(in crate::geometry::topology) source_row: SourceRowId,
    pub(in crate::geometry::topology) coordinates: CoordSeq,
}
