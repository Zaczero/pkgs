use std::collections::BTreeSet;

use super::{
    Candidate, ExactChartPoint, ExactGeographicTopology, IssueKind, SourcePolygonId, SourceRingId,
    compare_witness, offer, ring_witness,
};
use crate::error::Result;
use crate::geometry::GeometryErrorKind;
use crate::geometry::tessellation::exact::ExactRational;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum FaceIssue {
    OutsideHole(SourcePolygonId, SourceRingId),
    HoleOverlap(SourcePolygonId, SourceRingId, SourceRingId),
    PolygonOverlap(SourcePolygonId, SourcePolygonId),
}

pub(super) fn face_issues(
    topology: &ExactGeographicTopology,
    best: &mut super::RowIssues,
) -> Result<()> {
    let mut issues = BTreeSet::new();
    let evidence = topology.q.support.validity();
    for (index, &ring) in evidence.outside_holes.iter().enumerate() {
        if let Some(ring) = ring {
            let polygon = SourcePolygonId(u32::try_from(index).expect("admitted polygon"));
            issues.insert(FaceIssue::OutsideHole(polygon, ring));
        }
    }
    for (index, &rings) in evidence.hole_overlaps.iter().enumerate() {
        if let Some((first, second)) = rings {
            let polygon = SourcePolygonId(u32::try_from(index).expect("admitted polygon"));
            issues.insert(FaceIssue::HoleOverlap(polygon, first, second));
        }
    }
    issues.extend(
        evidence
            .polygon_overlaps
            .iter()
            .flatten()
            .map(|&(first, second)| FaceIssue::PolygonOverlap(first, second)),
    );
    for issue in issues {
        match issue {
            FaceIssue::OutsideHole(polygon, ring) => offer(
                best,
                Candidate {
                    kind: IssueKind::HoleOutsideShell,
                    polygon,
                    other_polygon: None,
                    rings: Some((ring, None)),
                    witness: ring_witness(topology, ring)?,
                },
                &topology.sources,
            )?,
            FaceIssue::HoleOverlap(polygon, first, second) => offer(
                best,
                Candidate {
                    kind: IssueKind::HoleOverlap,
                    polygon,
                    other_polygon: None,
                    rings: Some((first, Some(second))),
                    witness: minimum_witness(
                        ring_witness(topology, first)?,
                        ring_witness(topology, second)?,
                    )?,
                },
                &topology.sources,
            )?,
            FaceIssue::PolygonOverlap(first, second) => {
                let first_polygon =
                    topology
                        .sources
                        .polygons
                        .get(first.0 as usize)
                        .ok_or_else(|| {
                            GeometryErrorKind::Invalid("Q overlap has no first polygon".into())
                        })?;
                let second_polygon = topology
                    .sources
                    .polygons
                    .get(second.0 as usize)
                    .ok_or_else(|| {
                        GeometryErrorKind::Invalid("Q overlap has no second polygon".into())
                    })?;
                let first_ring = first_polygon.rings.clone().next();
                let second_ring = second_polygon.rings.clone().next();
                let witness = match (first_ring, second_ring) {
                    (Some(first), Some(second)) => minimum_witness(
                        ring_witness(
                            topology,
                            SourceRingId(
                                u32::try_from(first).expect("source ring IDs were admitted"),
                            ),
                        )?,
                        ring_witness(
                            topology,
                            SourceRingId(
                                u32::try_from(second).expect("source ring IDs were admitted"),
                            ),
                        )?,
                    )?,
                    (Some(ring), None) | (None, Some(ring)) => ring_witness(
                        topology,
                        SourceRingId(u32::try_from(ring).expect("source ring IDs were admitted")),
                    )?,
                    // Both sources are Full. This diagnostic witness belongs
                    // to their shared interior and creates no stored record.
                    (None, None) => ExactChartPoint::from_rationals(
                        ExactRational::zero(),
                        ExactRational::zero(),
                    ),
                };
                offer(
                    best,
                    Candidate {
                        kind: IssueKind::PolygonOverlap,
                        polygon: first.min(second),
                        other_polygon: Some(first.max(second)),
                        rings: None,
                        witness,
                    },
                    &topology.sources,
                )?;
            },
        }
    }
    Ok(())
}

fn minimum_witness(left: ExactChartPoint, right: ExactChartPoint) -> Result<ExactChartPoint> {
    if compare_witness(&left, &right)?.is_le() {
        Ok(left)
    } else {
        Ok(right)
    }
}
