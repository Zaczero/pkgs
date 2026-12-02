//! Repair selection on the original Chart quotient, before region publication.

use std::cmp::Ordering;

use super::scores::{ChartScores, ScoreRegion};
use super::{ExactGeographicTopology, RetainedQDrawing};
use crate::error::Result;
use crate::geometry::graph::{CellSelection, RingWindings, selected_layout};
use crate::geometry::topology::q::{AreaState, RingFaceRule};
use crate::geometry::{CoordinateAxes, GeometryErrorKind, RepairMethod, Shape, SourceArcContext};
use crate::work::Work;

impl RetainedQDrawing {
    /// Preserve admitted ring sides, replacing only the winding gauges of
    /// rejected rings. Publish the resulting shell-minus-holes from the same
    /// directed faces and source-field inventory.
    pub(in crate::geometry::topology) fn repair_regions(
        &self,
        topology: &ExactGeographicTopology,
        method: RepairMethod,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let windings = self.ring_windings(topology, work)?;
        let rules = match &topology.q.support {
            AreaState::Admitted { support, .. } => support.ring_rules.to_vec(),
            AreaState::Rejected { rejected, .. } => {
                let scorer = ChartScores::new(topology);
                let original = scorer.windings(work)?;
                rejected
                    .ring_rules
                    .iter()
                    .enumerate()
                    .map(|(ring, known)| {
                        let Some(rule) = known else {
                            return compact_rule(
                                &scorer, topology, &original, ring, method, context, work,
                            );
                        };
                        Ok(*rule)
                    })
                    .collect::<Result<Vec<_>>>()?
            },
        };
        let (rows, _) = self.compose_support::<false>(topology, windings, &rules, work)?;
        self.emit_layout(
            topology,
            selected_layout(self, &CellSelection::row(&rows, 0)),
            axes,
            false,
            None,
            context.metric_access(),
            work,
        )
    }
}

fn compact_rule(
    scorer: &ChartScores<'_>,
    topology: &ExactGeographicTopology,
    windings: &RingWindings,
    ring: usize,
    method: RepairMethod,
    context: &SourceArcContext<'_, '_>,
    work: &mut impl Work,
) -> Result<RingFaceRule> {
    let parity = method == RepairMethod::Linework;
    let level = |winding: i64| {
        if parity {
            winding.rem_euclid(2)
        } else {
            winding
        }
    };
    let mut classes = windings
        .changes(ring)
        .iter()
        .map(|change| level(change.value))
        .collect::<Vec<_>>();
    classes.sort_unstable();
    classes.dedup();
    if classes.len() <= 1 {
        return Ok(RingFaceRule::Collapsed);
    }
    let metric = context.metric_access().ok_or_else(|| {
        GeometryErrorKind::message("Chart repair requires the source CRS surface metric")
    })?()?;
    let frame = topology.sources.frame;
    let density = crate::geometry::ChartMetric::chart_area_density(
        metric,
        0.0,
        crate::geographic::GeodeticPole::North,
    );
    let mut best: Option<(i64, f64, ScoreRegion)> = None;
    for class in classes {
        let mut region = scorer.region(|face| level(windings.value(ring, face)) == class, work)?;
        let area = region.score(frame, &density, work)?;
        let better = match &mut best {
            None => true,
            Some((_, score, other)) => match area.total_cmp(score) {
                Ordering::Greater => true,
                Ordering::Less => false,
                Ordering::Equal => match region.compare(other, work)? {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => {
                        return Err(GeometryErrorKind::repair_failed(
                            "distinct Chart winding classes have identical directed support",
                        ));
                    },
                },
            },
        };
        if better {
            best = Some((class, area, region));
        }
    }
    Ok(RingFaceRule::Repair {
        background: best.expect("nonempty winding classes").0,
        parity,
    })
}
