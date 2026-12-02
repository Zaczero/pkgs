use std::collections::BTreeSet;

use super::shared_spans::offer_ring_pair;
use super::{ExactGeographicTopology, IssueKind, SourceRingId, node_witness, span_boundary_rings};
use crate::error::Result;
use crate::geometry::{GeometryErrorKind, fan_alternations};

pub(super) fn crossing_issues(
    topology: &ExactGeographicTopology,
    best: &mut super::RowIssues,
) -> Result<()> {
    let q = &topology.q;
    let mut boundary_rings = Vec::new();
    let fans = q.node_fans().rows();
    debug_assert_eq!(fans.len(), q.nodes.len());
    for (node, fan) in q.nodes.iter().zip(fans) {
        let fan_len = fan.len();
        if fan_len < 4 {
            continue;
        }
        let node_id = node.id;
        let mut rings_by_ray = Vec::<BTreeSet<SourceRingId>>::with_capacity(fan_len);
        let mut all_rings = BTreeSet::new();
        for dart_id in fan {
            let dart = q
                .darts
                .get(dart_id.0 as usize)
                .ok_or_else(|| GeometryErrorKind::Invalid("Q fan has an unknown dart".into()))?;
            let span = q
                .spans
                .get(dart.span.0 as usize)
                .ok_or_else(|| GeometryErrorKind::Invalid("Q fan has an unknown span".into()))?;
            let mut rings = BTreeSet::new();
            span_boundary_rings(topology, span, &mut boundary_rings)?;
            for &ring in &boundary_rings {
                rings.insert(ring);
                all_rings.insert(ring);
            }
            rings_by_ray.push(rings);
        }
        let rings: Vec<_> = all_rings.into_iter().collect();
        for (index, &left) in rings.iter().enumerate() {
            for &right in rings.iter().skip(index).skip(1) {
                let left_record = topology.sources.rings.get(left.0 as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q fan has an unknown source ring".into())
                })?;
                let right_record =
                    topology
                        .sources
                        .rings
                        .get(right.0 as usize)
                        .ok_or_else(|| {
                            GeometryErrorKind::Invalid("Q fan has an unknown source ring".into())
                        })?;
                let labels = rings_by_ray.iter().filter_map(|ray| {
                    let has_left = ray.contains(&left);
                    let has_right = ray.contains(&right);
                    match (has_left, has_right) {
                        (true, false) => Some(false),
                        (false, true) => Some(true),
                        _ => None,
                    }
                });
                if fan_alternations(labels) {
                    offer_ring_pair(
                        topology,
                        best,
                        IssueKind::RingIntersection,
                        left_record.polygon,
                        left,
                        right_record.polygon,
                        right,
                        node_witness(topology, node_id)?,
                    )?;
                }
            }
        }
    }
    Ok(())
}
