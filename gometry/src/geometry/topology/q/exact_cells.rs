//! Incidence of the original sewn quotient, before native encoding.

use super::{ExactGeographicQ, QDartId};
use crate::geometry::graph::CellTopology;

/// Incidence adapter for the original (not yet encoded) quotient.
pub(super) struct ExactCells<'a>(pub(super) &'a ExactGeographicQ);

impl ExactCells<'_> {
    pub(super) fn pole_face(&self, north: bool) -> u32 {
        let ids = &self.0.cut_interval_faces;
        let face = if north { ids.last() } else { ids.first() };
        face.expect("the sewn Q includes a pole-to-pole cut").0
    }
}

impl CellTopology for ExactCells<'_> {
    fn node_count(&self) -> usize {
        self.0.nodes.len()
    }
    fn span_count(&self) -> usize {
        self.0.darts.len() / 2
    }
    fn face_count(&self) -> usize {
        self.0.global_face_count
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.0.rotation().span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.0.sewn_left_face(QDartId(dart)).0
    }
    fn successor(&self, dart: u32) -> u32 {
        self.0.rotation().left_successor(super::QDartId(dart)).0
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.0.node_fan(node as usize).iter().map(|dart| dart.0)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.0
            .source_node_faces
            .iter()
            .enumerate()
            .filter_map(|(node, host)| {
                host.map(|face| (u32::try_from(node).expect("admitted Q node"), face.0))
            })
    }
}
