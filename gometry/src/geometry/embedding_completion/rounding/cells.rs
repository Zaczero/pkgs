//! Planar incidence and global faces of the complete encoded arrangement.
//!
//! This owner imports encoded atoms without another noder. Source support and
//! constructive selection consume its paired darts, global faces and hosts.

use super::{RoundedAtom, RoundedGraph, RoundedUse};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::GeometryErrorKind;
use crate::geometry::arrangement::{
    IndexedTopology, indexed_edge_slots_with_work, indexed_topology_from_edges_with_work,
};
use crate::geometry::embedding_completion::points::ExactPoints;
#[cfg(test)]
use crate::geometry::graph::{
    CellSelection, FaceDual, FaceLabel, FaceWalkStep, SelectedLayout, selected_layout,
};
use crate::geometry::graph::{
    CellTopology, GlobalFaces, RayPointsWithWork, compare_departures_with_work,
    graph_global_faces_with_work,
};
use crate::work::Work;

mod literal;
pub(in crate::geometry) use literal::KnownPlanarCells;

/// Input incidence shared by exact-source and literal planar cell owners.
/// Coordinate observations do not confer literal publication authority.
pub(in crate::geometry) trait PlanarInputCells: CellTopology {
    /// A supplied input node for every native node, in native order.
    fn input_node_ordinals(&self) -> &[u32];
    /// Every supplied edge use on the directed canonical span.
    fn input_uses(&self, span: usize) -> &[RoundedUse];
    /// Native image of an admitted input node.
    fn input_node_image(&self, node: u32) -> u32;
    /// Coordinate observation in the cell owner's frame.
    fn node_observation(&self, node: u32) -> crate::geometry::XY;
}

impl PlanarInputCells for RoundedCells {
    fn input_node_ordinals(&self) -> &[u32] {
        &self.graph.representatives
    }

    fn input_uses(&self, span: usize) -> &[RoundedUse] {
        self.span_inputs(span)
    }

    fn input_node_image(&self, node: u32) -> u32 {
        self.graph.node_image(node)
    }

    fn node_observation(&self, node: u32) -> crate::geometry::XY {
        self.graph.site_xy(node)
    }
}

/// One encoded incidence owner shared by every selected output.
pub(in crate::geometry) struct RoundedCells {
    pub(in crate::geometry) graph: RoundedGraph,
    topology: IndexedTopology,
    faces: GlobalFaces,
    /// Encoded atom ordinal for each nondegenerate graph edge.
    atom_of_span: Vec<usize>,
    edge_of_slot: Vec<u32>,
    slots: Vec<[u32; 2]>,
}

/// Complete native incidence of one graph, before taking ownership of its coordinates.
struct RoundedIncidence {
    topology: IndexedTopology,
    faces: GlobalFaces,
    /// Encoded atom for each nondegenerate native span.
    atom_of_span: Vec<usize>,
    /// Span that supplies each rotation slot.
    edge_of_slot: Vec<u32>,
    /// Forward and reverse rotation slots of each span.
    slots: Vec<[u32; 2]>,
}

/// Output-specific source-region labels bound to their encoded incidence.
#[cfg(test)]
pub(in crate::geometry) struct RoundedRegions<'a> {
    cells: &'a RoundedCells,
    source_faces: Vec<u32>,
}

#[cfg(test)]
impl RoundedRegions<'_> {
    /// Select transported regions and original residual support, closing once.
    ///
    /// A residual original line atom that collapsed to one encoded site remains
    /// a point. An erased areal face does not fabricate residual linework.
    pub(in crate::geometry) fn layout<F: FaceLabel>(
        &self,
        face_selected: impl Fn(u32) -> F,
        line_selected: impl Fn(usize) -> bool,
        point_selected: impl Fn(usize) -> bool,
    ) -> SelectedLayout {
        let faces = self
            .source_faces
            .iter()
            .map(|&face| face_selected(face))
            .collect();
        let cells = self.cells;
        let selected_atom = |atom: usize| {
            cells
                .graph
                .atom_uses(&cells.graph.atoms[atom])
                .iter()
                .any(|source| line_selected(source.input))
        };
        let spans = cells
            .atom_of_span
            .iter()
            .map(|&atom| selected_atom(atom))
            .collect();
        let mut nodes = vec![false; cells.node_count()];
        for (original, &image) in cells.graph.node_images.iter().enumerate() {
            nodes[image as usize] |= point_selected(original);
        }
        for (atom, record) in cells.graph.atoms.iter().enumerate() {
            if record.ends[0] == record.ends[1] && selected_atom(atom) {
                nodes[record.ends[0] as usize] = true;
            }
        }
        selected_layout(cells, &CellSelection {
            faces,
            spans,
            nodes,
        })
    }
}

impl RoundedCells {
    /// Containing native face of a site with no incident span in this drawing.
    #[expect(
        clippy::indexing_slicing,
        reason = "site components and their sewn hosts share this admitted topology"
    )]
    pub(in crate::geometry) fn host_of_isolated_site(&self, node: u32) -> u32 {
        let node = node as usize;
        debug_assert!(self.topology.node_slots(node).is_empty());
        let component = self.topology.component_of[node] as usize;
        self.faces.component_hosts[component]
    }

    /// Import encoded atoms without another noder or another overlay operation.
    pub(in crate::geometry) fn build(graph: RoundedGraph, work: &mut impl Work) -> Result<Self> {
        Self::build_with_coordinates(graph, None, work)
    }

    /// Build the same incidence with exact source coordinates when supplied.
    ///
    /// Source views need not have a literal absolute-coordinate embedding before
    /// their target conditioning. Those callers keep this owner behind the
    /// source-only `KnownPlanarCells` interface.
    fn build_with_coordinates(
        graph: RoundedGraph,
        source: Option<&ExactPoints>,
        work: &mut impl Work,
    ) -> Result<Self> {
        let RoundedIncidence {
            topology,
            faces,
            atom_of_span,
            edge_of_slot,
            slots,
        } = match source {
            Some(source) => Self::incidence(&graph, source, work)?,
            None => Self::incidence(&graph, &graph, work)?,
        };
        Ok(Self {
            graph,
            topology,
            faces,
            atom_of_span,
            edge_of_slot,
            slots,
        })
    }

    /// Native adjacency and global faces over one complete coordinate owner.
    fn incidence(
        graph: &RoundedGraph,
        points: &impl RayPointsWithWork,
        work: &mut impl Work,
    ) -> Result<RoundedIncidence> {
        let atom_of_span = graph
            .atoms
            .iter()
            .enumerate()
            .filter_map(|(atom, record)| (record.ends[0] != record.ends[1]).then_some(atom))
            .collect::<Vec<_>>();
        let edges = atom_of_span
            .iter()
            .map(|&atom| graph.atom(atom).ends)
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "both topology queries issue edge slots from this same incidence roster"
        )]
        let edge_ends = |edge: usize| edges[edge];
        let (topology, edge_of_slot) = indexed_topology_from_edges_with_work(
            graph.sites.len(),
            &edges,
            work,
            |origin, a, b, work| {
                let target = |edge: usize| {
                    let [a, b] = edge_ends(edge);
                    if a == origin { b } else { a }
                };
                compare_departures_with_work(points, origin, target(a), target(b), work)
            },
        )?;
        let faces = graph_global_faces_with_work(
            points,
            &topology,
            edges.len(),
            |edge| Ok(edge_ends(edge)),
            &edge_of_slot,
            None,
            work,
        )?;
        let slots = indexed_edge_slots_with_work(&edges, &topology, &edge_of_slot, work)?;
        drop(edges);
        Ok(RoundedIncidence {
            topology,
            faces,
            atom_of_span,
            edge_of_slot,
            slots,
        })
    }

    /// Transport region transitions over the shared encoded geometry.
    ///
    /// Sides follow each original atom's endpoint order; omitted transitions
    /// are transparent. `outside` labels the planar outside of this chart.
    #[cfg(test)]
    pub(in crate::geometry) fn regions(
        &self,
        source_sides: impl Fn(usize) -> Option<[u32; 2]>,
        outside: u32,
        work: &mut impl Work,
    ) -> Result<RoundedRegions<'_>> {
        Ok(RoundedRegions {
            cells: self,
            source_faces: self.transport_faces(source_sides, outside, work)?,
        })
    }

    /// Map a rotation slot back to its paired dart through the admitted inverse table.
    #[expect(
        clippy::indexing_slicing,
        reason = "each rotation slot names a span with exactly two verified directional slots"
    )]
    fn dart_for_slot(&self, slot: u32) -> u32 {
        let span = self.edge_of_slot[slot as usize];
        let [forward, _] = self.slots[span as usize];
        span.wrapping_mul(2) | u32::from(slot != forward)
    }

    /// Locate the departure slot for an admitted paired dart.
    #[expect(
        clippy::indexing_slicing,
        reason = "the span owns both directions of an admitted paired dart"
    )]
    fn slot_for_dart(&self, dart: u32) -> u32 {
        self.slots[(dart / 2) as usize][(dart & 1) as usize]
    }

    /// Encoded atom of an admitted positive span. Point atoms have no span ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "span ordinals and their encoded atom IDs are admitted together"
    )]
    fn span_atom(&self, span: usize) -> &RoundedAtom {
        &self.graph.atoms[self.atom_of_span[span]]
    }

    /// Directed contributions to the admitted span, in the encoded atom's order.
    pub(in crate::geometry) fn span_inputs(&self, span: usize) -> &[RoundedUse] {
        self.graph.atom_uses(self.span_atom(span))
    }

    /// Iterate positive spans in topology order with their original encoded atom IDs.
    #[expect(
        clippy::indexing_slicing,
        reason = "every stored span references an admitted atom in its own graph"
    )]
    pub(in crate::geometry) fn span_atoms(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, &RoundedAtom)> + '_ {
        self.atom_of_span
            .iter()
            .map(|&atom| (atom, &self.graph.atoms[atom]))
    }

    /// The contribution rows of positive spans in topology order.
    pub(in crate::geometry) fn span_input_rows(
        &self,
    ) -> impl ExactSizeIterator<Item = &[RoundedUse]> + '_ {
        self.span_atoms()
            .map(|(_, atom)| self.graph.atom_uses(atom))
    }

    /// First contribution, which does not establish exclusive ownership.
    pub(in crate::geometry) fn first_span_input(&self, span: usize) -> &RoundedUse {
        self.graph.first_atom_use(self.span_atom(span))
    }

    /// The positive span corresponding to an encoded atom, if any.
    pub(in crate::geometry) fn span_of_atom(&self, atom: usize) -> Option<usize> {
        self.atom_of_span.binary_search(&atom).ok()
    }

    #[cfg(test)]
    fn transport_faces(
        &self,
        source_sides: impl Fn(usize) -> Option<[u32; 2]>,
        outside: u32,
        work: &mut impl Work,
    ) -> Result<Vec<u32>> {
        let mut transitions = Vec::with_capacity(self.span_count());
        let mut coefficients = Vec::new();
        for inputs in self.span_input_rows() {
            coefficients.clear();
            for source in inputs {
                work.charge_into_error(1)?;
                let Some(mut sides) = source_sides(source.input) else {
                    continue;
                };
                if source.reversed {
                    sides.reverse();
                }
                if sides[0] != sides[1] {
                    coefficients.push((sides[0], 1_i64));
                    coefficients.push((sides[1], -1_i64));
                }
            }
            coefficients.sort_unstable_by_key(|&(face, _)| face);
            let mut left = None;
            let mut right = None;
            for group in coefficients.chunk_by(|a, b| a.0 == b.0) {
                let coefficient = group
                    .iter()
                    .fold(0_i64, |sum, &(_, value)| sum.wrapping_add(value));
                let slot = match coefficient {
                    0 => continue,
                    1 => &mut left,
                    -1 => &mut right,
                    _ => return Err(transport_error()),
                };
                if slot.replace(group[0].0).is_some() {
                    return Err(transport_error());
                }
            }
            transitions.push(match (left, right) {
                (Some(left), Some(right)) => Some([left, right]),
                (None, None) => None,
                (Some(_), None) | (None, Some(_)) => return Err(transport_error()),
            });
        }
        let arcs = FaceDual::from_topology(self);
        let mut labels = vec![outside; self.face_count()];
        let mut walk = arcs.walk(0_u32);
        for step in walk.by_ref() {
            work.charge_into_error(1)?;
            let FaceWalkStep::Cross { arc, enters_face } = step else {
                continue;
            };
            let label = if let Some(mut sides) = transitions[arc.span] {
                if !arc.forward {
                    sides.reverse();
                }
                if labels[arc.from as usize] != sides[0] {
                    return Err(transport_error());
                }
                sides[1]
            } else {
                labels[arc.from as usize]
            };
            if enters_face {
                labels[arc.to as usize] = label;
            } else if labels[arc.to as usize] != label {
                return Err(transport_error());
            }
        }
        if !walk.is_complete() {
            return Err(transport_error());
        }
        Ok(labels)
    }
}

impl CellTopology for RoundedCells {
    fn node_count(&self) -> usize {
        self.graph.sites.len()
    }
    fn span_count(&self) -> usize {
        self.atom_of_span.len()
    }
    fn face_count(&self) -> usize {
        self.faces.count as usize
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.span_atom(span).ends
    }
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "face sewing maps every local walk issued by the topology"
    )]
    fn left_face(&self, dart: u32) -> u32 {
        let slot = self.slot_for_dart(dart);
        self.faces.walk_faces[self.topology.face_of[slot as usize] as usize]
    }
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "each admitted span has two directional slots mapped to global faces"
    )]
    fn span_faces(&self, span: usize) -> [u32; 2] {
        let [fwd, rev] = self.slots[span];
        [
            self.faces.walk_faces[self.topology.face_of[fwd as usize] as usize],
            self.faces.walk_faces[self.topology.face_of[rev as usize] as usize],
        ]
    }
    fn successor(&self, dart: u32) -> u32 {
        self.dart_for_slot(self.topology.successor_slot(self.slot_for_dart(dart)))
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.topology
            .node_slots(node as usize)
            .map(|slot| self.dart_for_slot(slot as u32))
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.topology.isolated_nodes().map(|node| {
            let node = node as u32;
            (node, self.host_of_isolated_site(node))
        })
    }
}

#[cfg(test)]
fn transport_error() -> crate::error::Error {
    GeometryErrorKind::message(
        "side-constrained publication has inconsistent source-face transport",
    )
}
