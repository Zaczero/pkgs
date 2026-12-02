//! Source linework components on an existing canonical cell embedding.
//!
//! Omitted structural interfaces coarsen faces. Dangling trees peel by source
//! degree; the remaining source bridges have the same coarsened face on both
//! sides. Distinct parallel curves retain their own paired-span identities.

use super::CellTopology;
use crate::collections::directed_components::DirectedComponents;

/// Face recipients and unused source curves, all in the supplied cell domains.
pub(in crate::geometry) struct LineworkPartition {
    /// Coarsened face representative after omitting source-free interfaces.
    pub(in crate::geometry) faces: Vec<usize>,
    /// Source spans removed while peeling degree-one trees.
    pub(in crate::geometry) dangles: Vec<bool>,
    /// Nondangling source spans whose two sides have the same coarsened face.
    pub(in crate::geometry) cuts: Vec<bool>,
}

/// Join adjacent open faces across omitted spans of this SAME native embedding.
///
/// Representatives belong to the supplied native face namespace. Equal labels
/// on disconnected regions do not identify them: only an omitted separating
/// span joins its two sides. No geometry, point location or exterior is inferred.
/// Supply one retention decision per canonical span, in span order.
pub(in crate::geometry) fn coarsened_faces<T: CellTopology, I: ExactSizeIterator<Item = bool>>(
    topology: &T,
    retained: I,
) -> Vec<usize> {
    debug_assert_eq!(retained.len(), topology.span_count());
    let mut components = DirectedComponents::new(topology.face_count());
    for (span, keep) in retained.enumerate() {
        if !keep {
            let [left, right] = topology.span_faces(span);
            components.join_into(left as usize, right as usize);
        }
    }
    components.into_representatives()
}

/// Classify source curves without rebuilding incidence or testing membership.
///
/// `source` has one bit per canonical paired span. Removing dangles and cuts
/// does not further change `faces`: neither separates two source face regions.
/// On the supported planar and spherical embeddings, a nondangling source
/// curve with the same face on both sides is a bridge.
pub(in crate::geometry) fn linework_partition(
    topology: &impl CellTopology,
    source: &[bool],
) -> LineworkPartition {
    let faces = coarsened_faces(topology, source.iter().copied());
    #[expect(
        clippy::indexing_slicing,
        reason = "coarsening emits one representative per admitted topology face, addressed only by that topology's face IDs"
    )]
    let representative = |face: u32| faces[face as usize];
    let dangles = dangling_spans(topology, Some(source));
    let cuts = source
        .iter()
        .zip(&dangles)
        .enumerate()
        .map(|(span, (&source, &dangle))| {
            source && !dangle && {
                let [left, right] = topology.span_faces(span);
                representative(left) == representative(right)
            }
        })
        .collect();
    LineworkPartition {
        faces,
        dangles,
        cuts,
    }
}

/// Peel retained degree-one spans on the canonical graph. Without a source
/// mask, every canonical span belongs to the source and the existing fan
/// lengths provide the initial degrees. Loops retain both of their darts.
#[expect(
    clippy::indexing_slicing,
    reason = "the paired-span mask and results share the topology span domain; degrees are indexed only by its admitted node IDs"
)]
pub(in crate::geometry) fn dangling_spans<T: CellTopology>(
    topology: &T,
    source: Option<&[bool]>,
) -> Vec<bool> {
    let mut degree = source.map_or_else(
        || {
            (0..topology.node_count())
                .map(|node| {
                    topology
                        .incident_darts(u32::try_from(node).expect("admitted canonical node"))
                        .count()
                })
                .collect()
        },
        |source| {
            debug_assert_eq!(source.len(), topology.span_count());
            let mut degree = vec![0_usize; topology.node_count()];
            for (span, &retained) in source.iter().enumerate() {
                if retained {
                    for node in topology.span_nodes(span) {
                        let slot = &mut degree[node as usize];
                        *slot = slot.wrapping_add(1);
                    }
                }
            }
            degree
        },
    );
    let mut pending = degree
        .iter()
        .enumerate()
        .filter_map(|(node, &count)| (count == 1).then_some(node))
        .collect::<Vec<_>>();
    let mut dangles = vec![false; topology.span_count()];
    while let Some(node) = pending.pop() {
        if degree[node] != 1 {
            continue;
        }
        let span = topology
            .incident_darts(u32::try_from(node).expect("admitted canonical node"))
            .map(|dart| (dart / 2) as usize)
            .find(|&span| source.is_none_or(|mask| mask[span]) && !dangles[span])
            .expect("degree-one source node has one surviving curve");
        dangles[span] = true;
        for end in topology.span_nodes(span) {
            let end = end as usize;
            let slot = &mut degree[end];
            *slot = slot.wrapping_sub(1);
            if *slot == 1 {
                pending.push(end);
            }
        }
    }
    dangles
}
