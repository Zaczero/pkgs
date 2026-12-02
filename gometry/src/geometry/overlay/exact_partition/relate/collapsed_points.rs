//! Point-sized collapsed shells, still subject to their own polygon's holes.
//!
//! Only source shell occurrences can create this state. Winding faces cover
//! those points through the ordinary occupied-side walk; an unrelated line or
//! explicit point at the same site does not borrow the shell's exclusion.

use std::collections::hash_map::Entry;

use super::{
    ExactPartition, ExactSourceInventory, GlobalFaces, IndexedTopology, NodeId, ResourceError,
    Result, RingKind, ring_occupied,
};
use crate::geometry::HashMap;

/// Hole exclusion belongs to a particular original polygon, not its node alone.
struct PointShell {
    node: NodeId,
    polygon: u32,
    excluded: bool,
}

/// Source-qualified shell points and their incident original face requests.
pub(super) struct PointShells<'a, 'p> {
    source: &'a ExactSourceInventory,
    partition: &'a ExactPartition<'p>,
    topology: &'a IndexedTopology,
    edges: &'a [u32],
    states: Vec<PointShell>,
    requests_by_face: Vec<(u32, u32)>,
    point_sources_by_node: Vec<(NodeId, u32)>,
}

impl<'a, 'p> PointShells<'a, 'p> {
    /// Enroll each source/member point once; retain all its incident face requests.
    #[expect(
        clippy::indexing_slicing,
        reason = "point provenance, ring, component and face IDs are admitted by this partition"
    )]
    pub(super) fn prepare(
        source: &'a ExactSourceInventory,
        partition: &'a ExactPartition<'p>,
        topology: &'a IndexedTopology,
        edges: &'a [u32],
        global: &GlobalFaces,
    ) -> Result<Self> {
        // Preserve hash admission before any fallible winding preparation,
        // but allocate only for points that actually need shell state.
        let mut index = HashMap::with_hasher(crate::collections::collection_hash_state()?.clone());
        let mut states = Vec::new();
        let mut requests_by_face = Vec::new();
        for &(node, root) in &partition.point_sources {
            let Some(ring) = source.source_rings[root as usize].map(|ring| ring as usize) else {
                continue;
            };
            if source.ring_holes[ring] || source.ring_kinds[ring] != RingKind::Collapsed {
                continue;
            }
            let polygon = source.polygon_for_ring(ring);
            let state = match index.entry((node, polygon)) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let state =
                        u32::try_from(states.len()).map_err(|_| ResourceError::SizeOverflow)?;
                    entry.insert(state);
                    states.push(PointShell {
                        node,
                        polygon,
                        excluded: false,
                    });
                    state
                },
            };
            let slots = topology.node_slots(node.0 as usize);
            if slots.is_empty() {
                let component = topology.component_of[node.0 as usize] as usize;
                requests_by_face.push((global.component_hosts[component], state));
            } else {
                for slot in slots {
                    requests_by_face
                        .push((global.walk_faces[topology.face_of[slot] as usize], state));
                }
            }
        }
        drop(index);
        requests_by_face.sort_unstable_by_key(|&(face, _)| face);
        let mut point_sources_by_node = Vec::new();
        if !states.is_empty() {
            point_sources_by_node.extend_from_slice(&partition.point_sources);
            point_sources_by_node.sort_unstable_by_key(|(node, _)| node.0);
        }
        Ok(Self {
            source,
            partition,
            topology,
            edges,
            states,
            requests_by_face,
            point_sources_by_node,
        })
    }

    /// Accumulate each original member's hole exclusion at this incident face.
    #[expect(
        clippy::indexing_slicing,
        reason = "binary-search bounds belong to the same face requests, and states and rings are admitted at enrollment"
    )]
    pub(super) fn observe_face(&mut self, face: u32, winding: &[i64], odd: bool) {
        let start = self
            .requests_by_face
            .partition_point(|&(requested, _)| requested < face);
        let tail = &self.requests_by_face[start..];
        let end = tail.partition_point(|&(requested, _)| requested == face);
        let source = self.source;
        for &(_, state) in &tail[..end] {
            let state = &mut self.states[state as usize];
            let hole = source.polygon_ring_ranges[state.polygon as usize]
                .clone()
                .skip(1)
                .any(|ring| match source.ring_kinds[ring] {
                    RingKind::Winding => ring_occupied(winding[ring], odd),
                    RingKind::Collapsed => collapsed_ring_at_node(
                        self.partition,
                        self.topology,
                        self.edges,
                        source,
                        &self.point_sources_by_node,
                        state.node,
                        ring as u32,
                    ),
                });
            state.excluded |= hole;
        }
    }

    /// Original shell points whose own holes did not cover them.
    pub(super) fn occupied(self) -> impl Iterator<Item = (NodeId, u32)> + use<> {
        self.states
            .into_iter()
            .filter_map(|state| (!state.excluded).then_some((state.node, state.polygon)))
    }
}

/// A collapsed hole covers a point on one of its own curve or point occurrences.
#[expect(
    clippy::indexing_slicing,
    reason = "incidence and source IDs belong to the same admitted partition"
)]
fn collapsed_ring_at_node(
    partition: &ExactPartition<'_>,
    topology: &IndexedTopology,
    edges: &[u32],
    source: &ExactSourceInventory,
    point_sources_by_node: &[(NodeId, u32)],
    node: NodeId,
    ring: u32,
) -> bool {
    if topology.node_slots(node.0 as usize).any(|slot| {
        partition
            .owners(edges[slot] as usize)
            .iter()
            .any(|&(root, _)| source.source_rings[root as usize] == Some(ring))
    }) {
        return true;
    }
    let start = point_sources_by_node.partition_point(|(record_node, _)| record_node.0 < node.0);
    point_sources_by_node[start..]
        .iter()
        .take_while(|&&(record_node, _)| record_node == node)
        .any(|&(_, root)| source.source_rings[root as usize] == Some(ring))
}
