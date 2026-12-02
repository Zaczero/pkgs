//! Original polygon face ancestry in the canonical sewn bank namespace.
//!
//! Bounded face IDs retain their piece ancestry. The bank owner's scoped
//! selection projects original span and node membership through actual sewn uses.

use super::{DerivedBankView, RegionSource};
use crate::geometry::graph::CellTopology as _;
use crate::geometry::graph::support::PolygonFaces;

impl<C: RegionSource> DerivedBankView<C> {
    /// Compose piece face ancestry without staging a cell mask per polygon.
    pub(super) fn original_polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        let source = self.source.polygon_faces()?;
        // The piece correspondence retains face closure; it restricts actual
        // original span/site uses through the bank owner's scoped selection.
        Some(source.assemble(
            self.face_count(),
            self.pieces.iter().map(|part| {
                (
                    part.offset.face as usize,
                    part.piece
                        .view
                        .polygon_faces()
                        .expect("bank pieces share the prepared original support"),
                )
            }),
        ))
    }
}
