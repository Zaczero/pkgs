//! Original quotient-node facts used by periodic station admission.
//!
//! Root counts follow original point occurrences even when a contact receipt
//! authorizes a shared native image. Degrees count the unchanged original atoms.

use super::{MandatoryPointStation, NodedExactChart, QuotientNodeId, Result, Work};

pub(super) struct OriginalPointCounts(Vec<usize>);

impl OriginalPointCounts {
    pub(super) fn new(nodes: usize) -> Self {
        Self(vec![0; nodes])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "counts cover the issuing original node bank"
    )]
    pub(super) fn at(&self, node: QuotientNodeId) -> usize {
        self.0[node.0 as usize]
    }

    /// Retain the root count for one station image, not its published topology.
    #[expect(
        clippy::indexing_slicing,
        reason = "counts cover the issuing original node bank"
    )]
    pub(super) fn set(&mut self, node: QuotientNodeId, count: usize) {
        self.0[node.0 as usize] = count;
    }

    /// Add independent original point occurrences. The disjoint input rows
    /// bound the total even when several original nodes share a station.
    #[expect(
        clippy::indexing_slicing,
        reason = "counts cover the issuing original node bank"
    )]
    pub(super) fn add(&mut self, node: QuotientNodeId, count: usize) {
        let total = &mut self.0[node.0 as usize];
        *total = total.wrapping_add(count);
    }
}

pub(super) struct OriginalNodeDegrees(Vec<usize>);

impl OriginalNodeDegrees {
    /// Count both ends of each original atom, in the original traversal order.
    /// The caller owns the row debit so it can include its other same-domain columns.
    #[expect(
        clippy::indexing_slicing,
        reason = "atom ports resolve to nodes of the same chart"
    )]
    pub(super) fn measure(chart: &NodedExactChart, work: &mut impl Work) -> Result<Self> {
        let mut counts = vec![0_usize; chart.nodes.len()];
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            for port in atom.ports {
                let count = &mut counts[chart.port(port).node.0 as usize];
                *count = count.wrapping_add(1);
            }
        }
        Ok(Self(counts))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "degrees cover the issuing original node bank"
    )]
    pub(super) fn at(&self, node: QuotientNodeId) -> usize {
        self.0[node.0 as usize]
    }
}

/// Whether all incidences at a proposed station are authored wire germs.
/// Unseen nodes are not evidence; one other occurrence vetoes the station.
pub(super) struct AuthoredWireStations(Vec<Option<bool>>);

impl AuthoredWireStations {
    pub(super) fn new(nodes: usize) -> Self {
        Self(vec![None; nodes])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the original chart supplies both the row count and observed nodes"
    )]
    pub(super) fn observe(&mut self, node: QuotientNodeId, authored_wire: bool) {
        let state = &mut self.0[node.0 as usize];
        *state = Some(state.unwrap_or(true) && authored_wire);
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "station queries name nodes of the original chart that sized the census"
    )]
    fn admits(&self, node: QuotientNodeId) -> bool {
        self.0[node.0 as usize] == Some(true)
    }
}

/// Optional evidence for a proposed visit at an occupied original station.
#[derive(Default)]
pub(super) struct VisitBackings {
    /// Counts exclude original nodes with span incidence.
    pub(super) points: Option<OriginalPointCounts>,
    /// Authored wire fans exclude point roots and every other kind of germ.
    pub(super) wires: Option<AuthoredWireStations>,
}

impl VisitBackings {
    pub(super) const fn is_enabled(&self) -> bool {
        self.points.is_some() || self.wires.is_some()
    }

    /// Return the number of independent point roots, or zero for an authored
    /// wire station. An occupied but unsupported image cannot back a visit.
    pub(super) fn at(&self, node: QuotientNodeId) -> Option<usize> {
        let roots = self.points.as_ref().map_or(0, |counts| counts.at(node));
        (roots != 0 || self.wires.as_ref().is_some_and(|wires| wires.admits(node))).then_some(roots)
    }
}

/// Presence means point attachments are being reviewed against this chart.
#[derive(Default)]
pub(super) struct StationAliases(Vec<Option<MandatoryPointStation>>);

impl StationAliases {
    pub(super) fn new(nodes: usize) -> Self {
        Self(vec![None; nodes])
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "prepared aliases cover the issuing original node bank"
    )]
    pub(super) fn at(&self, node: QuotientNodeId) -> Option<MandatoryPointStation> {
        self.0[node.0 as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "prepared aliases cover the issuing original node bank"
    )]
    pub(super) fn record(&mut self, node: QuotientNodeId, station: MandatoryPointStation) {
        self.0[node.0 as usize] = Some(station);
    }
}

/// A drawing's correspondence for original stations. Synthetic original nodes
/// without live station duties legitimately have no image in this table.
pub(super) struct StationImages(Vec<Option<QuotientNodeId>>);

impl StationImages {
    pub(super) fn new(nodes: usize) -> Self {
        Self(vec![None; nodes])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "correspondence rows are issued for every original node"
    )]
    pub(super) fn at(&self, original: QuotientNodeId) -> Option<QuotientNodeId> {
        self.0[original.0 as usize]
    }

    /// Record a native station whose original incidence has been established.
    #[expect(
        clippy::indexing_slicing,
        reason = "correspondence rows are issued for every original node"
    )]
    pub(super) fn record(&mut self, original: QuotientNodeId, native: QuotientNodeId) {
        self.0[original.0 as usize] = Some(native);
    }

    /// Transfer the original-order roster to the caller reviewing this drawing.
    pub(super) fn into_rows(self) -> Vec<Option<QuotientNodeId>> {
        self.0
    }
}
