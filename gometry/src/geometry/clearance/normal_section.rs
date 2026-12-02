//! Continuous original normal sections and a single-shortcut distance target.
//!
//! Callers retain their original curves, endpoint qualifications and measuring
//! surface. This adapter lends those sections to the shared clearance frontier;
//! it neither reconstructs a Shape nor changes source-field provenance.

use super::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceResult, ClearanceSample, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::crs::{
    GeodesicMetric, NormalDistanceSection, PointEdgeScratch, point_normal_section_bounds,
    point_normal_section_query,
};
use crate::error::Result;
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, NearestDistanceBounds, Point,
    PointEdgeQuery, PointEdgeQueryResult,
};

#[cfg(test)]
mod tests;

/// Cover an original section's parameter interval in physical metres.
///
/// `interval` is an ordered subinterval of `[0, 1]`. The cover includes both
/// native endpoint projection uncertainty and the measuring backend's floor;
/// neither allowance qualifies projected endpoints as original source records.
pub(crate) fn section_probe(
    metric: &GeodesicMetric,
    section: &NormalDistanceSection<'_>,
    interval: [f64; 2],
) -> Result<ClearanceProbe<()>> {
    let sample = section.physical_patch_sample(metric, interval)?;
    let parameter = f64::midpoint(interval[0], interval[1]);
    Ok(ClearanceProbe {
        center: sample.center,
        selected: section
            .interior_is_selected(&metric.geodesic, parameter)
            .then_some(()),
        witness_error: sample.sample_error,
        radius: sample.radius,
    })
}

/// Maximum distance from complete original sections to one proposed shortcut.
///
/// The iterator must lend every original section in the replaced window,
/// including sections whose intermediate vertices were removed earlier. Its
/// clones must visit the same support. All positions use the sections' common
/// admitted source frame; `metric` selects only the measuring surface.
///
/// Values and `limit` are metres. Only `bounds.upper <= limit` admits a removal.
/// Straddling bounds retain the original vertices; attained estimates alone do
/// not establish admissibility. Refinement spends the caller's existing growth
/// account. The target section keeps its endpoint qualification unchanged.
pub(crate) fn sections_deviation<'section, 'curve: 'section>(
    metric: &GeodesicMetric,
    sections: impl Clone + Iterator<Item = &'section NormalDistanceSection<'curve>>,
    shortcut: &NormalDistanceSection<'_>,
    limit: f64,
    work: &mut ExpansionBudget,
) -> Result<ClearanceResult<(), ()>> {
    let mut source = SectionSource { metric, sections };
    let mut target = SectionTarget {
        metric,
        section: shortcut,
        scratch: PointEdgeScratch::default(),
    };
    search_clearance(
        &mut source,
        &mut target,
        ClearanceAccuracy::new(
            Some(0.0),
            metric
                .geodesic_numerical_policy()
                .evaluation_allowance(64.0),
        ),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Above(limit),
        work,
    )
}

/// A borrowed original section and its locally refined parameter interval.
struct SectionPatch<'section, 'curve> {
    section: &'section NormalDistanceSection<'curve>,
    interval: [f64; 2],
}

/// Input-sized original support, independent of the changing shortcut target.
struct SectionSource<'metric, I> {
    metric: &'metric GeodesicMetric,
    sections: I,
}

impl<'section, 'curve: 'section, I, T> ClearanceSource<T> for SectionSource<'_, I>
where
    I: Clone + Iterator<Item = &'section NormalDistanceSection<'curve>>,
    T: ClearanceObjective,
{
    type Patch = SectionPatch<'section, 'curve>;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        Ok(self
            .sections
            .clone()
            .map(|section| SectionPatch {
                section,
                interval: [0.0, 1.0],
            })
            .collect())
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        for section in self.sections.clone() {
            for parameter in [0.0, 1.0] {
                visit(ClearanceWitness {
                    point: section.source_point(parameter)?,
                    locator: (),
                })?;
            }
        }
        Ok(())
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<()>>> {
        section_probe(self.metric, patch.section, patch.interval).map(Some)
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        let [low, high] = patch.interval;
        let middle = f64::midpoint(low, high);
        Ok((middle > low && middle < high).then_some([
            SectionPatch {
                section: patch.section,
                interval: [low, middle],
            },
            SectionPatch {
                section: patch.section,
                interval: [middle, high],
            },
        ]))
    }
}

/// One existing point-to-normal-section minimizer with reusable query scratch.
struct SectionTarget<'metric, 'section, 'curve> {
    metric: &'metric GeodesicMetric,
    section: &'section NormalDistanceSection<'curve>,
    scratch: PointEdgeScratch,
}

impl ClearanceObjective for SectionTarget<'_, '_, '_> {
    type Witness = ();

    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        _work: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        let policy = self.metric.geodesic_numerical_policy();
        let position = self
            .section
            .metric_position_allowance(&self.metric.geodesic);
        if !position.is_finite() {
            return Ok(NearestDistanceBounds::unknown(f64::INFINITY).into());
        }
        let allowance = (position + policy.evaluation_allowance(2.0)).next_up();
        let result = if let Some(error) = absolute_error {
            point_normal_section_bounds::<false>(
                &self.metric.geodesic,
                point,
                self.section,
                f64::INFINITY,
                (error - 2.0 * allowance).max(0.0),
                policy,
                &mut self.scratch,
            )?
        } else {
            point_normal_section_query(
                &self.metric.geodesic,
                point,
                self.section,
                PointEdgeQuery::Minimum {
                    cutoff: f64::INFINITY,
                },
                policy,
                &mut self.scratch,
            )?
        };
        let PointEdgeQueryResult::Minimum(minimum) = result else {
            return Err(GeometryErrorKind::unrepresentable_output("simplify"));
        };
        if minimum.distance.is_nan() {
            return Err(GeometryErrorKind::unrepresentable_output("simplify"));
        }
        if absolute_error.is_none() || !minimum.distance.is_finite() || !allowance.is_finite() {
            return Ok(NearestDistanceBounds::unknown(minimum.distance).into());
        }
        Ok(NearestDistanceBounds {
            estimate: minimum.distance,
            lower: (minimum.lower_bound.min(minimum.distance) - allowance)
                .max(0.0)
                .next_down()
                .max(0.0),
            upper: (minimum.distance + allowance).next_up(),
        }
        .into())
    }
}
