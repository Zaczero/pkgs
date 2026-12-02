//! Continuous physical proximity of selected native coverage interfaces.
//!
//! Canonical owners supply curves and native endpoint identity. Auxiliary-sphere
//! envelopes nominate other rows; the existing nearest and clearance owners
//! refine complete curves without reconstructing their geometry.

use rstar::AABB;
use rstar::primitives::{GeomWithData, Rectangle};

use super::support::{LinearAreaOwner, LinearCurve, LinearSection, LinearSupport};
use super::{LinearSource, LinearTarget};
use crate::crs::{
    ChartEdge, GeodesicBoxEnvelopeBound, GeodesicChartBox, GeodesicMetric, PointEdgeScratch,
};
use crate::error::Result;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, search_clearance,
};
use crate::geometry::{BulkRTree, ExactRational, ExpansionBudget, GeodesicMetric as _, Point};

/// Actual selected native curve, with its original model's parameterization.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum CoverageLinearCurve {
    Literal([Point; 2]),
    Chart(ChartEdge),
}

/// A selected unmatched native span and the canonical identities of its ends.
pub(in crate::geometry) struct CoverageLinearBoundary {
    pub(in crate::geometry) curve: CoverageLinearCurve,
    pub(in crate::geometry) nodes: [usize; 2],
}

/// Classification retains uncertainty instead of inventing diagnostic geometry.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::geometry) enum BoundaryProximity {
    Clear,
    Near,
    Unresolved,
}

impl LinearSupport {
    fn coverage_boundaries(
        boundaries: &[CoverageLinearBoundary],
        metric: &GeodesicMetric,
    ) -> Result<Self> {
        let sections = boundaries
            .iter()
            .map(|boundary| LinearSection {
                curve: match boundary.curve {
                    CoverageLinearCurve::Literal(points) => LinearCurve::Literal(points),
                    CoverageLinearCurve::Chart(edge) => LinearCurve::Chart(edge),
                },
                chart_identity: None,
                parameters: [ExactRational::zero(), ExactRational::one()],
                construction_angle: None,
            })
            .collect();
        Self::finish(
            LinearAreaOwner::Literal(None),
            sections,
            Vec::new(),
            Vec::new(),
            false,
            metric.frame,
        )
    }
}

/// One row's boundary identities and the prepared comparisons in their order.
struct PreparedBoundaryRow<'a> {
    boundaries: &'a [CoverageLinearBoundary],
    support: LinearSupport,
    comparison_boxes: Vec<GeodesicChartBox>,
}

/// Classify each supplied boundary against other rows' unmatched boundaries.
///
/// Row/section order is retained. Native endpoint contact is handled by the
/// geometric coverage owner, rather than relabelled as a disjoint narrow gap.
pub(in crate::geometry) fn boundary_proximity(
    rows: &[Vec<CoverageLinearBoundary>],
    width: f64,
    metric: &GeodesicMetric,
) -> Result<Vec<Vec<BoundaryProximity>>> {
    let mut result = rows
        .iter()
        .map(|row| vec![BoundaryProximity::Clear; row.len()])
        .collect::<Vec<_>>();
    if width == 0.0 {
        return Ok(result);
    }
    let comparison = GeodesicBoxEnvelopeBound::new(metric.geodesic.a, metric.geodesic.f);
    let prepared = rows
        .iter()
        .map(|boundaries| {
            let support = LinearSupport::coverage_boundaries(boundaries, metric)?;
            let comparison_boxes = support
                .envelopes
                .iter()
                .map(|&bounds| comparison.prepare(bounds))
                .collect();
            Ok(PreparedBoundaryRow {
                boundaries,
                support,
                comparison_boxes,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let nomination = BulkRTree::bulk_load_with_params(
        prepared
            .iter()
            .enumerate()
            .flat_map(|(row, prepared)| {
                prepared.comparison_boxes.iter().map(move |bounds| {
                    let bounds = bounds.envelope();
                    GeomWithData::new(Rectangle::from_corners(bounds.lower(), bounds.upper()), row)
                })
            })
            .collect(),
    );
    let floor = metric
        .geodesic_numerical_policy()
        .evaluation_allowance(64.0);
    let padding = ((width + floor) / (metric.geodesic.a * (1.0 - metric.geodesic.f))).min(2.0);
    let upper = metric.normal_displacement_upper(std::f64::consts::PI);
    let query = |_point: Point, _physical: bool| Ok(false);
    let mut neighbors = Vec::new();
    // Transfer one reusable optimizer/visit scratch owner into each scoped
    // query. Preparation remains per row, never per boundary pair.
    let mut scratch = PointEdgeScratch::new();
    let mut stack = Vec::new();
    for (row, (source, outcomes)) in prepared.iter().zip(&mut result).enumerate() {
        let sections = source
            .comparison_boxes
            .iter()
            .zip(&source.support.envelopes)
            .zip(source.boundaries)
            .zip(outcomes);
        for (section, (((&source_box, &native_source), boundary), outcome)) in sections.enumerate()
        {
            let envelope = source_box.envelope();
            let window = AABB::from_corners(
                envelope.lower().map(|value| value - padding),
                envelope.upper().map(|value| value + padding),
            );
            neighbors.clear();
            neighbors.extend(
                nomination
                    .locate_in_envelope_intersecting(window)
                    .map(|entry| entry.data),
            );
            neighbors.sort_unstable();
            neighbors.dedup();
            for &other in &neighbors {
                if row == other {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "nominees name rows in this same prepared boundary census"
                )]
                let target_row = &prepared[other];
                let eligible = |index: usize| {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "target section IDs index their original boundary identities"
                    )]
                    let destination = &target_row.boundaries[index];
                    !boundary
                        .nodes
                        .iter()
                        .any(|node| destination.nodes.contains(node))
                };
                let mut lower = f64::INFINITY;
                let targets = target_row
                    .comparison_boxes
                    .iter()
                    .zip(&target_row.support.envelopes);
                for (index, (&target_box, &native_target)) in targets.enumerate() {
                    if !eligible(index) {
                        continue;
                    }
                    let mut bound = comparison.lower_bound_prepared(source_box, target_box);
                    if bound < width {
                        bound = bound.max(
                            comparison.physical_chord_lower_bound(native_source, native_target),
                        );
                    }
                    lower = lower.min(bound);
                }
                if lower >= width {
                    continue;
                }
                let mut target = LinearTarget::<_, false, false> {
                    support: &target_row.support,
                    metric,
                    scratch: std::mem::take(&mut scratch),
                    area_query: &query,
                    stack: std::mem::take(&mut stack),
                    source_allowance: 0.0,
                    eligible_section: Some(&eligible),
                };
                let measured = search_clearance(
                    &mut LinearSource::<_, false> {
                        support: &source.support,
                        metric,
                        area_query: &query,
                        only_section: Some(section),
                        covered_center: false,
                    },
                    &mut target,
                    ClearanceAccuracy::new(Some(floor), floor),
                    ClearanceBounds { lower, upper },
                    ClearanceGoal::Within(width),
                    &mut ExpansionBudget::new("coverage_invalid_edges", "gap_width"),
                )?;
                scratch = target.scratch;
                stack = target.stack;
                if measured.bounds.upper < width {
                    *outcome = BoundaryProximity::Near;
                    break;
                }
                if measured.bounds.lower < width {
                    *outcome = BoundaryProximity::Unresolved;
                }
            }
        }
    }
    Ok(result)
}
