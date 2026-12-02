//! Selected-metric proximity of disjoint unmatched original-row interfaces.
//!
//! Original-section envelopes nominate rows spatially. Nearest indexes are
//! prepared lazily per nominated original row, borrowing the same cells; every
//! source interval uses the shared continuous minimum owner and point optimizer.

use std::collections::hash_map::Entry;

use rstar::{AABB, RTreeObject};

use super::SphericalCoverage;
use crate::collections::{HashMap, try_hash_map};
use crate::crs::{GeodesicMetric, NormalDistanceSection, ResolvedMetric};
use crate::error::Result;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceSample, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::coverage::CoverageMetricAccess;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::{
    ExpansionBudget, GeodesicMetric as _, GeometryErrorKind, Point, SelectedNormalSearch,
};

struct Envelope {
    row: usize,
    bounds: AABB<[f64; 3]>,
}
impl RTreeObject for Envelope {
    type Envelope = AABB<[f64; 3]>;
    fn envelope(&self) -> Self::Envelope {
        self.bounds
    }
}

/// A fixed eligible boundary subset borrowing the existing row's prepared tree.
struct ScopedRowTarget<'query, 'source> {
    search: &'query mut SelectedNormalSearch<'source>,
    eligible: &'query dyn Fn(usize) -> bool,
}

impl SphericalCoverage {
    /// Accumulate tolerance diagnostics in the same owner as exact violations.
    pub(crate) fn check_proximity(
        &mut self,
        width: f64,
        measurement: &CoverageMetricAccess<'_>,
    ) -> Result<()> {
        if !(width.is_finite() && width >= 0.0) {
            return Err(GeometryErrorKind::NonNegativeFinite("gap_width", width).into());
        }
        if width == 0.0
            || self
                .facts
                .by_row
                .iter()
                .filter(|row| !row.unmatched.is_empty())
                .count()
                < 2
        {
            return Ok(());
        }
        let ResolvedMetric::Geodesic(selected) = measurement()? else {
            return Err(GeometryErrorKind::message(
                "spherical proximity requires physical measurement",
            ));
        };
        selected.ensure_measuring_surface()?;
        let metric = selected.unit_surface();
        let sphere = metric.spherical_radius();
        let mut unresolved = self.proximity_unresolved;
        let width = width / selected.geodesic.a;
        let mut all = self
            .facts
            .by_row
            .iter()
            .flat_map(|row| row.unmatched.iter().copied())
            .collect::<Vec<_>>();
        all.sort_unstable();
        all.dedup();
        let envelopes = {
            let view = super::super::support_view::SelectedSphericalSupport::linework(
                &self.cells,
                &self.rows,
                None,
                &all,
            );
            let search = SelectedNormalSearch::new(view, &metric)?;
            let mut entries = Vec::new();
            for entry in search.source_sections_where(|_| true) {
                match entry {
                    Ok(entry) => {
                        let row = search.support().source_row(entry.root);
                        if self
                            .facts
                            .row(row)
                            .unmatched
                            .binary_search(&entry.span)
                            .is_ok()
                        {
                            entries.push(Envelope {
                                row,
                                bounds: entry.envelope,
                            });
                        }
                    },
                    Err(error) if unrepresentable(&error) => unresolved = true,
                    Err(error) => return Err(error),
                }
            }
            entries
        };
        let nomination = crate::geometry::BulkRTree::bulk_load_with_params(envelopes);
        let minimum_radius = (1.0 - metric.geodesic.f).powi(2);
        let padding = (width / minimum_radius
            + metric.geodesic_numerical_policy().evaluation_allowance(8.0))
        .next_up();
        let mut targets: HashMap<usize, SelectedNormalSearch<'_>> = try_hash_map()?;
        let mut neighbors = Vec::new();
        let mut additions = vec![Vec::new(); self.facts.by_row.len()];
        for (row, (facts, added)) in self.facts.by_row.iter().zip(&mut additions).enumerate() {
            if facts.unmatched.is_empty() {
                continue;
            }
            let source = targets
                .remove(&row)
                .map_or_else(|| self.proximity_target(row, &metric), Ok)?;
            {
                let sections = source.source_sections_where(|_| true);
                for entry in sections {
                    let entry = match entry {
                        Ok(entry) => entry,
                        Err(error) if unrepresentable(&error) => {
                            unresolved = true;
                            continue;
                        },
                        Err(error) => return Err(error),
                    };
                    if facts.invalid.binary_search(&entry.span).is_ok()
                        || added.contains(&entry.span)
                    {
                        continue;
                    }
                    neighbors.clear();
                    let bounds = AABB::from_corners(
                        entry.envelope.lower().map(|value| value - padding),
                        entry.envelope.upper().map(|value| value + padding),
                    );
                    for candidate in nomination.locate_in_envelope_intersecting(bounds) {
                        if candidate.row != row {
                            neighbors.push(candidate.row);
                        }
                    }
                    neighbors.sort_unstable();
                    neighbors.dedup();
                    'neighbor: for &other in &neighbors {
                        let target = match targets.entry(other) {
                            Entry::Occupied(cached) => cached.into_mut(),
                            Entry::Vacant(slot) => {
                                slot.insert(self.proximity_target(other, &metric)?)
                            },
                        };
                        let source_nodes = self.cells.span_nodes(entry.span);
                        // Contact exempts this boundary pair, never the whole
                        // other row (which may have unrelated nearby components).
                        let eligible = |span| {
                            !self
                                .cells
                                .span_nodes(span)
                                .iter()
                                .any(|node| source_nodes.contains(node))
                        };
                        let floor = metric
                            .geodesic_numerical_policy()
                            .evaluation_allowance(32.0);
                        let upper = metric.normal_displacement_upper(std::f64::consts::PI);
                        let mut whole_target_lower = f64::INFINITY;
                        let mut sphere_needs_refinement = false;
                        let mut sphere_unresolved = false;
                        for candidate in target.source_sections_where(eligible) {
                            let candidate = match candidate {
                                Ok(candidate) => candidate,
                                Err(error) if unrepresentable(&error) => {
                                    whole_target_lower = 0.0;
                                    if sphere.is_some() {
                                        sphere_unresolved = true;
                                        continue;
                                    }
                                    break;
                                },
                                Err(error) => return Err(error),
                            };
                            let lower = entry
                                .section
                                .unit_surface_distance_lower(&candidate.section);
                            let allowance =
                                entry.section.metric_position_allowance(&metric.geodesic)
                                    + candidate
                                        .section
                                        .metric_position_allowance(&metric.geodesic)
                                    + metric.geodesic_numerical_policy().evaluation_allowance(2.0);
                            let lower = (lower - allowance).next_down().max(0.0);
                            whole_target_lower = whole_target_lower.min(lower);
                            if let Some(radius) = sphere
                                && lower < width
                            {
                                let upper = spherical_pair_sample_upper(
                                    &entry.section,
                                    &candidate.section,
                                    &metric,
                                    radius,
                                )?;
                                match classify_spherical_pair(lower, upper, width, floor) {
                                    SphericalPairDecision::Near => {
                                        added.push(entry.span);
                                        break 'neighbor;
                                    },
                                    SphericalPairDecision::Unresolved => sphere_unresolved = true,
                                    SphericalPairDecision::Refine => sphere_needs_refinement = true,
                                }
                            }
                        }
                        if sphere.is_some() && !sphere_needs_refinement {
                            unresolved |= sphere_unresolved;
                            continue;
                        }
                        if whole_target_lower >= width {
                            continue;
                        }
                        if width > upper {
                            added.push(entry.span);
                            break;
                        }
                        let result = search_clearance(
                            &mut SectionSource {
                                section: &entry.section,
                                metric: &metric,
                                whole_target_lower,
                            },
                            &mut ScopedRowTarget {
                                search: target,
                                eligible: &eligible,
                            },
                            ClearanceAccuracy::new(Some(floor), floor),
                            ClearanceBounds { lower: 0.0, upper },
                            ClearanceGoal::Within(width),
                            &mut ExpansionBudget::new("coverage_invalid_edges", "gap_width"),
                        )?;
                        if result.bounds.upper > 0.0 && result.bounds.upper < width {
                            added.push(entry.span);
                            break;
                        }
                        if result.bounds.lower < width && result.bounds.upper != 0.0 {
                            unresolved = true;
                        }
                    }
                }
            }
            targets.insert(row, source);
        }
        drop(targets);
        self.proximity_unresolved = unresolved;
        for (facts, added) in self.facts.by_row.iter_mut().zip(additions) {
            facts.invalid.extend(added);
            facts.invalid.sort_unstable();
            facts.invalid.dedup();
        }
        Ok(())
    }

    fn proximity_target<'a>(
        &'a self,
        row: usize,
        metric: &'a GeodesicMetric,
    ) -> Result<SelectedNormalSearch<'a>> {
        let spans = &self.facts.row(row).unmatched;
        let view = super::super::support_view::SelectedSphericalSupport::linework(
            &self.cells,
            &self.rows,
            Some(row),
            spans,
        );
        SelectedNormalSearch::new(view, metric)
    }
}

enum SphericalPairDecision {
    Near,
    Unresolved,
    Refine,
}

fn classify_spherical_pair(
    lower: f64,
    upper: f64,
    width: f64,
    floor: f64,
) -> SphericalPairDecision {
    if upper > 0.0 && upper < width {
        SphericalPairDecision::Near
    } else if upper - lower <= floor {
        SphericalPairDecision::Unresolved
    } else {
        SphericalPairDecision::Refine
    }
}

/// Tight attained upper bound for disjoint minor-arc sections on the unit sphere.
///
/// A positive minimum of distance on two disjoint great-circle arcs has an
/// endpoint on at least one arc: distinct supporting circles intersect, and
/// at a noncoincident, nonantipodal interior stationary pair both tangents
/// are perpendicular to both endpoint rays. Moving both along their common
/// tangent increases their dot product to second order, reducing distance. For
/// coincident carriers the finite intervals are disjoint, so endpoint pairs
/// suffice. The conditioned projection only proposes a source parameter;
/// both ends are also tried, including near a projection branch or when the
/// other span is degenerate in the probe direction. No estimated contact or
/// endpoint identity is inferred. The measured upper bound includes each
/// source sample's displacement, and remains an upper bound even if the
/// conditioned curves intersect or their finite endpoints are uncertain.
fn spherical_pair_sample_upper(
    first: &NormalDistanceSection<'_>,
    second: &NormalDistanceSection<'_>,
    metric: &GeodesicMetric,
    radius: crate::crs::SphereRadius,
) -> Result<f64> {
    let mut upper = f64::INFINITY;
    for (source, target) in [(first, second), (second, first)] {
        for end in [0.0, 1.0] {
            let point = source.source_point(end)?;
            let source_error = source.physical_sample_error(metric, end)?;
            let ray = metric.frame.spherical_direction(point)?;
            let foot = target.local_parameter_unqualified(ray);
            for parameter in [0.0, foot, 1.0] {
                let witness = target.source_point(parameter)?;
                let distance = crate::geometry::round_nonnegative_distance(
                    crate::crs::spherical_point_distance_wide(
                        metric.frame,
                        radius,
                        point,
                        witness,
                    )?,
                )?;
                let target_error = target.physical_sample_error(metric, parameter)?;
                let error = source_error
                    + target_error
                    + metric
                        .point_distance_policy(distance)
                        .evaluation_allowance(2.0);
                upper = upper.min((distance + error).next_up());
            }
        }
    }
    Ok(upper)
}

fn unrepresentable(error: &crate::error::Error) -> bool {
    matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
    )
}

impl ClearanceObjective for ScopedRowTarget<'_, '_> {
    type Witness = ();
    fn evaluate(
        &mut self,
        point: Point,
        error: Option<f64>,
        _work: &mut ExpansionBudget,
    ) -> Result<ClearanceSample<()>> {
        Ok(self
            .search
            .boundary_search_bounds_where(point, error, self.eligible)?
            .into())
    }
}

struct SectionSource<'a, 'section> {
    section: &'a NormalDistanceSection<'section>,
    metric: &'a GeodesicMetric,
    /// Comparison over every target contributor, not only a nominated feature.
    whole_target_lower: f64,
}

impl ClearanceSource<ScopedRowTarget<'_, '_>> for SectionSource<'_, '_> {
    type Patch = [f64; 2];
    type Witness = ();
    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        Ok(vec![[0.0, 1.0]])
    }
    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        for parameter in [0.0, 1.0] {
            visit(ClearanceWitness {
                point: self.section.source_point(parameter)?,
                locator: (),
            })?;
        }
        Ok(())
    }
    fn probe(&mut self, &[low, high]: &Self::Patch) -> Result<Option<ClearanceProbe<()>>> {
        let middle = f64::midpoint(low, high);
        Ok(Some(ClearanceProbe {
            center: self.section.source_point(middle)?,
            selected: Some(()),
            witness_error: 0.0,
            radius: self.metric.normal_displacement_upper(
                self.section.angular_extent().next_up()
                    * (middle - low).max(high - middle).next_up(),
            ) + self
                .section
                .metric_position_allowance(&self.metric.geodesic)
                + self.metric.geodesic_numerical_policy().backend_floor(),
        }))
    }
    fn split(&self, &[low, high]: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        let middle = f64::midpoint(low, high);
        Ok((middle > low && middle < high).then_some([[low, middle], [middle, high]]))
    }
    fn additional_lower(
        &self,
        _patch: &Self::Patch,
        _target: &mut ScopedRowTarget<'_, '_>,
        _error: Option<f64>,
    ) -> Result<Option<f64>> {
        Ok(Some(self.whole_target_lower))
    }
}
