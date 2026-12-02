//! Physical Hausdorff traversal of selected literal and retained Chart support.
//!
//! Immutable support owns native selection and original curve windows. Source
//! adapters supply continuous covers; prepared target search owns nearest
//! evaluation. Both directions reuse the same two canonical source products.

use support::{LinearAreaOwner, LinearSupport};
use target::{LinearNearestWitness, LinearTarget};

use super::native_area::NativeAreaBounds;
use super::{TargetWitnessCover, full_to_points, same_source_records};
use crate::crs::{GeodesicMetric, PointEdgeScratch};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective, ClearanceProbe,
    ClearanceResult, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::distance::CirclePointTarget;
use crate::geometry::distance::hausdorff::PreparedSupport;
use crate::geometry::distance::physical_circle::CircleSeed;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::relate::Loc;
use crate::geometry::{
    AreaLocationLabels, ExactLocationIndex, ExpansionBudget, GeodesicMetric as _, Point, Shape,
    TopologyDomain,
};

mod coverage_proximity;
mod feature;
mod support;
mod target;
pub(in crate::geometry) use support::{
    original_affine_cover, original_chart_nearest_between, original_exact_point_envelope,
    original_literal_envelope, original_literal_nearest, original_literal_nearest_between,
    original_point_envelope,
};

/// Bound a complete original affine walk against one retained point or edge.
/// This reuses the physical clearance frontier and source-model sections; no
/// emitted child geometry or topology construction participates in admission.
pub(in crate::geometry) fn original_affine_window_within(
    metric: &GeodesicMetric,
    original: &[Point],
    retained: &[Point],
    chart: bool,
    tolerance: f64,
    work: &mut crate::geometry::ExpansionBudget,
) -> Result<bool> {
    let source = LinearSupport::original_walk(original, chart, metric.frame)?;
    let target = LinearSupport::original_walk(retained, chart, metric.frame)?;
    let no_area = |_, _| Ok(false);
    let mut source = LinearSource::<_, false> {
        support: &source,
        metric,
        area_query: &no_area,
        only_section: None,
        covered_center: false,
    };
    let mut target = LinearTarget::<_, false, false> {
        support: &target,
        metric,
        scratch: PointEdgeScratch::new(),
        area_query: &no_area,
        stack: Vec::new(),
        source_allowance: 0.0,
        eligible_section: None,
    };
    let result = search_clearance(
        &mut source,
        &mut target,
        ClearanceAccuracy::new(
            Some(0.0),
            metric
                .geodesic_numerical_policy()
                .evaluation_allowance(64.0),
        ),
        ClearanceBounds::UNKNOWN,
        ClearanceGoal::Above(tolerance),
        work,
    )?;
    Ok(result.bounds.upper <= tolerance)
}
pub(in crate::geometry) use coverage_proximity::{
    BoundaryProximity, CoverageLinearBoundary, CoverageLinearCurve, boundary_proximity,
};
pub(in crate::geometry::distance) use feature::linear_feature_clearance;

/// Whole-gap physical clearance of canonical literal planar contours.
///
/// Membership stays on the original longitude sheet. Only distance to this
/// component's own complete boundary uses periodic physical images.
pub(in crate::geometry) fn selected_literal_gap_is_small(
    cycles: Vec<Vec<crate::geometry::XY>>,
    width: f64,
    metric: &GeodesicMetric,
) -> Result<bool> {
    let support = LinearSupport::selected_literal_cycles(&cycles, metric.frame)?;
    let locator = PreparedSupport::from_selected_cycles(cycles)?;
    let source_query = |point: Point, _physical: bool| locator.covers_area_xy(point.xy());
    measure_gap(&support, width, metric, source_query)
}

/// Whole-gap physical clearance with a shared native Q face locator.
///
/// Bounds and native edge positions are conservative covers supplied by the
/// same incidence owner as `covers`; they do not reclassify the selected region.
pub(in crate::geometry) fn selected_chart_gap_is_small(
    edges: Vec<crate::crs::ChartEdge>,
    native_edges: Vec<[[crate::geometry::ExactRational; 2]; 2]>,
    bounds: crate::geometry::Bounds,
    width: f64,
    metric: &GeodesicMetric,
    covers: impl Fn(Point) -> Result<bool>,
) -> Result<bool> {
    let support =
        LinearSupport::selected_chart_boundary(edges, native_edges, bounds, metric.frame)?;
    measure_gap(&support, width, metric, |point, _physical| covers(point))
}

fn measure_gap(
    support: &LinearSupport,
    width: f64,
    metric: &GeodesicMetric,
    source_query: impl Fn(Point, bool) -> Result<bool>,
) -> Result<bool> {
    let target_query = |_point: Point, _physical: bool| Ok(false);
    let floor = metric
        .geodesic_numerical_policy()
        .evaluation_allowance(64.0);
    let limit = width * 0.5;
    let mut upper = metric.normal_displacement_upper(std::f64::consts::PI);
    if let Some(latitude_upper) = latitude_exit_upper(support, metric, true) {
        upper = upper.min(latitude_upper);
    }
    if upper <= limit {
        return Ok(true);
    }
    let error = floor.max(limit * f64::EPSILON.sqrt());
    let result = search_clearance(
        &mut LinearSource::<_, false> {
            support,
            metric,
            area_query: &source_query,
            only_section: None,
            covered_center: false,
        },
        &mut LinearTarget::<_, false, false> {
            support,
            metric,
            scratch: PointEdgeScratch::new(),
            area_query: &target_query,
            stack: Vec::new(),
            source_allowance: 0.0,
            eligible_section: None,
        },
        ClearanceAccuracy::new(Some(error), floor),
        ClearanceBounds { lower: 0.0, upper },
        ClearanceGoal::Above(limit),
        &mut ExpansionBudget::new("coverage_clean", "gap_width"),
    )?;
    Ok(result.bounds.upper <= limit)
}
/// Prepared literal support and reusable scratch for physical point queries.
///
/// The caller admits the source and every query point to the metric's
/// geographic frame before construction or search.
pub(crate) struct LiteralPointSearch<'a, const WITNESS: bool> {
    support: LinearSupport,
    metric: &'a GeodesicMetric,
    scratch: PointEdgeScratch,
    stack: Vec<(u32, f64)>,
}

/// Find contact on two already-prepared literal supports.
fn literal_contact(
    metric: &GeodesicMetric,
    left: &LinearSupport,
    right: &LinearSupport,
) -> Result<Option<(LinearNearestWitness, LinearNearestWitness)>> {
    if let (Some(left_index), Some(right_index)) = (&left.index, &right.index)
        && !left_index.may_overlap(right_index)
    {
        return Ok(None);
    }
    let no_area = |_, _| Ok(false);
    for (source, destination, swapped) in [(left, right, false), (right, left, true)] {
        let mut query = LinearTarget::<_, false, true> {
            support: destination,
            metric,
            scratch: PointEdgeScratch::new(),
            area_query: &no_area,
            stack: Vec::new(),
            source_allowance: 0.0,
            eligible_section: None,
        };
        if matches!(&destination.area_owner, LinearAreaOwner::Literal(Some(_))) {
            for (index, section) in source.sections.iter().enumerate() {
                for parameter in section.original_parameters() {
                    let coordinates = section.literal_coordinates(parameter, metric.frame)?;
                    if let Some(preimage) =
                        destination.literal_area_preimage(coordinates, metric.frame)?
                    {
                        let own = LinearNearestWitness::Section {
                            index,
                            parameter: parameter.clone(),
                            exact: true,
                        };
                        let other = LinearNearestWitness::Area(preimage);
                        return Ok(Some(if swapped { (other, own) } else { (own, other) }));
                    }
                }
            }
        }
        for index in 0..source.points.len() {
            let coordinates = source.literal_point_coordinates(index)?;
            if let Some(other) = query.literal_contact(&coordinates)? {
                let own = LinearNearestWitness::Point(index);
                return Ok(Some(if swapped { (other, own) } else { (own, other) }));
            }
        }
    }
    let mut stack = Vec::new();
    for (left_index, section) in left.sections.iter().enumerate() {
        let mut visit = |right_index: usize| {
            if let Some(other) = right.sections.get(right_index) {
                Ok(section
                    .literal_contact(other, metric.frame)?
                    .map(|[first, second]| {
                        (
                            LinearNearestWitness::Section {
                                index: left_index,
                                parameter: first,
                                exact: true,
                            },
                            LinearNearestWitness::Section {
                                index: right_index,
                                parameter: second,
                                exact: true,
                            },
                        )
                    }))
            } else {
                let point_index = right_index.wrapping_sub(right.sections.len());
                let coordinates = right.literal_point_coordinates(point_index)?;
                Ok(section
                    .literal_preimage_exact(&coordinates, metric.frame)?
                    .map(|first| {
                        (
                            LinearNearestWitness::Section {
                                index: left_index,
                                parameter: first,
                                exact: true,
                            },
                            LinearNearestWitness::Point(point_index),
                        )
                    }))
            }
        };
        if let Some(index) = &right.index {
            if let Some(contact) = index.visit_box_candidates(
                |index| {
                    *right
                        .envelopes
                        .get(index)
                        .expect("BVH entries have envelopes")
                },
                *left
                    .envelopes
                    .get(left_index)
                    .expect("selected sections have envelopes"),
                &mut stack,
                &mut visit,
            )? {
                return Ok(Some(contact));
            }
        } else {
            for right_index in 0..right.envelopes.len() {
                if let Some(contact) = visit(right_index)? {
                    return Ok(Some(contact));
                }
            }
        }
    }
    Ok(None)
}

type LiteralMinimum = ClearanceResult<Option<LinearNearestWitness>, Option<LinearNearestWitness>>;

/// Two selected literal supports and their original source bindings.
pub(crate) struct LiteralPairSearch<'a, const WITNESS: bool> {
    left: LinearSupport,
    right: LinearSupport,
    metric: &'a GeodesicMetric,
}

impl<'a, const WITNESS: bool> LiteralPairSearch<'a, WITNESS> {
    /// Prepare admitted source supports once for contact and minimum search.
    pub(crate) fn new(left: &Shape, right: &Shape, metric: &'a GeodesicMetric) -> Result<Self> {
        let fields = |shape: &Shape| {
            WITNESS && {
                let axes = shape.axes();
                axes.has_z() || axes.has_m()
            }
        };
        Ok(Self {
            left: LinearSupport::literal_with_sources::<true>(left, metric.frame, fields(left))?,
            right: LinearSupport::literal_with_sources::<true>(right, metric.frame, fields(right))?,
            metric,
        })
    }

    const fn empty(&self) -> bool {
        self.left.empty() || self.right.empty()
    }

    fn minimum<const THRESHOLD: bool>(
        &self,
        operation: &'static str,
        goal: ClearanceGoal,
    ) -> Result<(LiteralMinimum, bool)> {
        // Keep wide multi-turn carriers in the target, whose point query can
        // narrow them using exact meridian-dominance windows.
        let swapped = self.right.literal_longitude_span() < self.left.literal_longitude_span();
        let (source_support, target_support) = if swapped {
            (&self.right, &self.left)
        } else {
            (&self.left, &self.right)
        };
        let area_query = |support: &LinearSupport, point, physical| {
            let LinearAreaOwner::Literal(locator) = &support.area_owner else {
                unreachable!("literal support has a planar area locator")
            };
            locator.as_ref().map_or(Ok(false), |locator| {
                if physical {
                    locator.covers_geographic_point(self.metric.frame, point)
                } else {
                    locator.locate_xy(point.x, point.y)
                }
            })
        };
        let source_area = |point, physical| area_query(source_support, point, physical);
        let target_area = |point, physical| area_query(target_support, point, physical);
        let mut source = LinearSource::<_, WITNESS> {
            support: source_support,
            metric: self.metric,
            area_query: &source_area,
            only_section: None,
            covered_center: false,
        };
        let mut target = LinearTarget::<_, WITNESS, true, false, THRESHOLD> {
            support: target_support,
            metric: self.metric,
            scratch: PointEdgeScratch::new(),
            area_query: &target_area,
            stack: Vec::new(),
            // Selected endpoint witnesses already belong to their source.
            // Rounded interior probes carry their own witness_error through
            // the frontier; a blanket backend floor is not source displacement.
            source_allowance: if THRESHOLD {
                0.0
            } else {
                self.metric
                    .geodesic_numerical_policy()
                    .evaluation_allowance(2.0)
            },
            eligible_section: None,
        };
        let floor = self
            .metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0);
        let result = search_clearance(
            &mut source,
            &mut target,
            ClearanceAccuracy::new(None, floor),
            ClearanceBounds::UNKNOWN,
            goal,
            &mut ExpansionBudget::new(operation, "refinement"),
        )?;
        Ok((result, swapped))
    }
}

impl LiteralPairSearch<'_, false> {
    /// Estimate minimum physical separation over the complete selected supports.
    pub(crate) fn distance(&self) -> Result<f64> {
        if self.empty() {
            return Ok(f64::INFINITY);
        }
        if literal_contact(self.metric, &self.left, &self.right)?.is_some() {
            return Ok(0.0);
        }
        self.minimum::<false>("distance", ClearanceGoal::Minimum)?
            .0
            .estimate()
            .ok_or_else(|| crate::geometry::GeometryErrorKind::unrepresentable_output("distance"))
    }

    /// Classify an inclusive threshold from attained source samples and complete
    /// negative bounds, using the point kernel's ordinary numerical comparison.
    pub(crate) fn dwithin(&self, limit: f64) -> Result<crate::geometry::DwithinOutcome> {
        use crate::geometry::DwithinOutcome;
        if self.empty() {
            return Ok(DwithinOutcome::Outside);
        }
        if limit.is_infinite() && limit.is_sign_positive() {
            return Ok(DwithinOutcome::Within);
        }
        if literal_contact(self.metric, &self.left, &self.right)?.is_some() {
            return Ok(DwithinOutcome::Within);
        }
        if limit.abs().to_bits() == 0 {
            return Ok(DwithinOutcome::Outside);
        }
        let (minimum, _) = self.minimum::<true>("dwithin", ClearanceGoal::Within(limit))?;
        Ok(if minimum.bounds.upper <= limit {
            DwithinOutcome::Within
        } else if minimum.bounds.lower > limit {
            DwithinOutcome::Outside
        } else {
            DwithinOutcome::Unresolved
        })
    }
}

impl LiteralPairSearch<'_, true> {
    /// Return original-source witnesses for the physical minimum.
    pub(crate) fn nearest(
        &self,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<Option<(Point, Point)>> {
        if self.empty() {
            return Ok(None);
        }
        let pair = if let Some(pair) = literal_contact(self.metric, &self.left, &self.right)? {
            pair
        } else {
            let (result, swapped) =
                self.minimum::<false>("nearest_points", ClearanceGoal::Minimum)?;
            let attained = result.attained.ok_or_else(|| {
                crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
            })?;
            let pair = (
                attained.source.locator.ok_or_else(|| {
                    crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
                })?,
                attained.sample.witness.ok_or_else(|| {
                    crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
                })?,
            );
            if swapped { (pair.1, pair.0) } else { pair }
        };
        Ok(Some((
            self.left
                .resolve_literal_witness(pair.0, axes, self.metric)?,
            self.right
                .resolve_literal_witness(pair.1, axes, self.metric)?,
        )))
    }
}

impl<'a, const WITNESS: bool> LiteralPointSearch<'a, WITNESS> {
    /// Prepare an admitted literal support for measurement or attributed witnesses.
    pub(crate) fn new(shape: &Shape, metric: &'a GeodesicMetric) -> Result<Self> {
        let fields = WITNESS && {
            let axes = shape.axes();
            axes.has_z() || axes.has_m()
        };
        Ok(Self {
            support: LinearSupport::literal_with_sources::<true>(shape, metric.frame, fields)?,
            metric,
            scratch: PointEdgeScratch::new(),
            stack: Vec::new(),
        })
    }

    fn nearest<const THRESHOLD: bool>(
        &mut self,
        point: Point,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<Option<(crate::geometry::NearestDistanceBounds, Option<Point>)>> {
        if self.support.empty() {
            return Ok(None);
        }
        let LinearAreaOwner::Literal(locator) = &self.support.area_owner else {
            unreachable!("literal support has a planar area locator")
        };
        let metric = self.metric;
        let area_query = |point, physical| {
            locator.as_ref().map_or(Ok(false), |locator| {
                if physical {
                    locator.covers_geographic_point(metric.frame, point)
                } else {
                    locator.locate_xy(point.x, point.y)
                }
            })
        };
        let mut target = LinearTarget::<_, WITNESS, true, false, THRESHOLD> {
            support: &self.support,
            metric,
            scratch: std::mem::take(&mut self.scratch),
            area_query: &area_query,
            stack: std::mem::take(&mut self.stack),
            source_allowance: 0.0,
            eligible_section: None,
        };
        let floor = metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0);
        let nearest = target.sample(point, floor.is_finite().then_some(floor));
        self.scratch = target.scratch;
        self.stack = target.stack;
        let nearest = nearest?;
        let position = if WITNESS {
            let witness = nearest.witness.ok_or_else(|| {
                crate::geometry::GeometryErrorKind::unrepresentable_output("nearest_points")
            })?;
            Some(
                self.support
                    .resolve_literal_witness(witness, axes, metric)?,
            )
        } else {
            None
        };
        Ok(Some((nearest.bounds.into(), position)))
    }
}

impl LiteralPointSearch<'_, false> {
    /// Measure or classify one point against this selected support.
    pub(crate) fn search(
        &mut self,
        point: Point,
        limit: Option<f64>,
    ) -> Result<(Option<f64>, crate::geometry::DwithinOutcome)> {
        use crate::geometry::DwithinOutcome;
        if self.support.empty() {
            return Ok((None, DwithinOutcome::Outside));
        }
        if limit.is_some_and(|limit| limit.is_infinite() && limit.is_sign_positive()) {
            return Ok((None, DwithinOutcome::Within));
        }
        let nearest = if limit.is_some_and(|limit| limit > 0.0) {
            self.nearest::<true>(point, crate::geometry::CoordinateAxes::XY)?
        } else {
            self.nearest::<false>(point, crate::geometry::CoordinateAxes::XY)?
        };
        let Some((bounds, _)) = nearest else {
            return Ok((None, DwithinOutcome::Outside));
        };
        let outcome = match limit {
            Some(limit) if limit.abs().to_bits() == 0 => {
                if bounds.upper.abs().to_bits() == 0 {
                    DwithinOutcome::Within
                } else {
                    DwithinOutcome::Outside
                }
            },
            Some(limit) if bounds.upper <= limit => DwithinOutcome::Within,
            Some(limit) if bounds.lower > limit => DwithinOutcome::Outside,
            Some(_) | None => DwithinOutcome::Unresolved,
        };
        Ok((Some(bounds.estimate), outcome))
    }
}

impl LiteralPointSearch<'_, true> {
    /// Return the retained source witness for one admitted point.
    pub(crate) fn nearest_point(
        &mut self,
        point: Point,
        axes: crate::geometry::CoordinateAxes,
    ) -> Result<Option<Point>> {
        Ok(self
            .nearest::<false>(point, axes)?
            .map(|(_, point)| point.expect("witness query returns a point")))
    }
}

struct LinearSource<'source, Q, const WITNESS: bool> {
    support: &'source LinearSupport,
    metric: &'source GeodesicMetric,
    area_query: &'source Q,
    /// Restrict diagnostic traversal to one retained source section.
    only_section: Option<usize>,
    /// Whether an emitted point must itself be covered by the selected source.
    covered_center: bool,
}

enum LinearSourcePatch {
    Section {
        section: usize,
        interval: [f64; 2],
    },
    Point(usize),
    Area {
        area: usize,
        bounds: NativeAreaBounds,
    },
}

/// Optional closures for native rectangle and original curve patches.
trait LinearPatchObjective: ClearanceObjective {
    fn source_patch_lower(
        &mut self,
        _: &LinearSupport,
        _: &GeodesicMetric,
        _: &LinearSourcePatch,
    ) -> Result<Option<f64>> {
        Ok(None)
    }

    fn source_patch_upper(
        &mut self,
        _: &LinearSupport,
        _: &GeodesicMetric,
        _: &LinearSourcePatch,
        _: Option<f64>,
    ) -> Result<Option<f64>> {
        Ok(None)
    }
}

impl LinearPatchObjective for CirclePointTarget<'_> {
    fn source_patch_upper(
        &mut self,
        support: &LinearSupport,
        metric: &GeodesicMetric,
        patch: &LinearSourcePatch,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        let (bounds, allowance) = match *patch {
            LinearSourcePatch::Section { section, interval } => {
                let section = support.section(section);
                (
                    section.native_bounds(metric.frame, interval)?,
                    section.construction_allowance(metric)?,
                )
            },
            LinearSourcePatch::Area { bounds, .. } => (bounds, 0.0),
            LinearSourcePatch::Point(_) => return Ok(None),
        };
        Ok(bounds
            .spherical_distance_upper(metric, self.point)?
            .map(|upper| {
                if allowance == 0.0 {
                    upper
                } else {
                    (upper + allowance).next_up()
                }
            }))
    }
}

impl<
    Q: Fn(Point, bool) -> Result<bool>,
    const WITNESS: bool,
    const EXACT_CONTACT: bool,
    const BOUNDARY: bool,
    const THRESHOLD: bool,
> LinearPatchObjective for LinearTarget<'_, Q, WITNESS, EXACT_CONTACT, BOUNDARY, THRESHOLD>
{
    fn source_patch_lower(
        &mut self,
        support: &LinearSupport,
        metric: &GeodesicMetric,
        patch: &LinearSourcePatch,
    ) -> Result<Option<f64>> {
        let LinearSourcePatch::Section { section, interval } = *patch else {
            return Ok(None);
        };
        // Literal line sections have exact retained native endpoints. Filled
        // interiors and selected rounded points need their own covers.
        if !matches!(&self.support.area_owner, LinearAreaOwner::Literal(None))
            || !self.support.areas.is_empty()
            || !self.support.points.is_empty()
            || self.support.full
            || metric.geodesic.f < 0.0
        {
            return Ok(None);
        }
        let section = support.section(section);
        let source =
            support::physical_box(section.native_bounds(metric.frame, interval)?, metric.frame)?;
        let allowance = section.construction_allowance(metric)?;
        let bound = crate::crs::GeodesicBoxEnvelopeBound::new(metric.geodesic.a, metric.geodesic.f);
        let prepared = bound.prepare(source);
        let lower = |target| {
            bound
                .lower_bound_prepared(prepared, bound.prepare(target))
                .max(bound.physical_chord_lower_bound(source, target))
                .max(bound.meridian_lower_bound(source, target, &metric.geodesic))
        };
        let target = self.support;
        let eligible_section = self.eligible_section;
        let eligible = |index: usize| eligible_section.is_none_or(|eligible| eligible(index));
        let Some(index) = &target.index else {
            return Ok(None);
        };
        let result = index.minimum_box_bound(
            |index| target.envelope(index),
            lower,
            eligible,
            &mut self.stack,
        );
        Ok(result.map(|value| (value - allowance).next_down().max(0.0)))
    }

    fn source_patch_upper(
        &mut self,
        support: &LinearSupport,
        metric: &GeodesicMetric,
        patch: &LinearSourcePatch,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        match *patch {
            LinearSourcePatch::Area { bounds, .. } => self.native_rectangle_upper(bounds),
            LinearSourcePatch::Section { section, interval } => {
                let section = support.section(section);
                let bounds = section.native_bounds(metric.frame, interval)?;
                if let Some(upper) = self.native_rectangle_upper(bounds)? {
                    let allowance = section.construction_allowance(metric)?;
                    return Ok(Some(upper + allowance));
                }
                let Some(view) = section.chart_view(metric, interval)? else {
                    return Ok(None);
                };
                Ok(self
                    .chart_curve_upper(&view.edge, view.parameters)?
                    .map(|upper| {
                        if view.displacement == 0.0 {
                            upper
                        } else {
                            (upper + view.displacement).next_up()
                        }
                    }))
            },
            LinearSourcePatch::Point(_) => Ok(None),
        }
    }
}

impl<A: Fn(Point, bool) -> Result<bool>, T: LinearPatchObjective, const WITNESS: bool>
    ClearanceSource<T> for LinearSource<'_, A, WITNESS>
{
    type Patch = LinearSourcePatch;
    type Witness = Option<LinearNearestWitness>;

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        if let Some(section) = self.only_section {
            return Ok(vec![LinearSourcePatch::Section {
                section,
                interval: [0.0, 1.0],
            }]);
        }
        if self.covered_center && !self.support.areas.is_empty() {
            // Area covers include their boundaries. The inscribed objective is
            // zero on any separate line or point, so those patches cannot
            // improve a positive area clearance.
            return Ok(self
                .support
                .areas
                .iter()
                .enumerate()
                .map(|(area, region)| LinearSourcePatch::Area {
                    area,
                    bounds: region.bounds,
                })
                .collect());
        }
        let mut output = Vec::with_capacity(
            self.support
                .sections
                .len()
                .saturating_add(self.support.points.len())
                .saturating_add(self.support.areas.len()),
        );
        output.extend(
            (0..self.support.sections.len()).map(|section| LinearSourcePatch::Section {
                section,
                interval: [0.0, 1.0],
            }),
        );
        output.extend((0..self.support.points.len()).map(LinearSourcePatch::Point));
        output.extend(self.support.areas.iter().enumerate().map(|(area, region)| {
            LinearSourcePatch::Area {
                area,
                bounds: region.bounds,
            }
        }));
        Ok(output)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<Self::Witness>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        if self.covered_center && self.only_section.is_none() {
            for area in &self.support.areas {
                let point = area.bounds.center();
                if (self.area_query)(point, false)? {
                    visit(ClearanceWitness {
                        point,
                        locator: None,
                    })?;
                }
            }
        }
        if !WITNESS && self.only_section.is_none() {
            for &point in &self.support.chart_sites {
                visit(ClearanceWitness {
                    point,
                    locator: None,
                })?;
            }
        }
        let sections = self
            .only_section
            .map_or(0..self.support.sections.len(), |index| {
                index..index.wrapping_add(1)
            });
        for index in sections {
            let section = self.support.section(index);
            if !section.has_selected_literal_interval() {
                continue;
            }
            for local in [0.0, 1.0] {
                let (point, parameter) = section.source_probe(self.metric.frame, local, true)?;
                let Some(parameter) = parameter else {
                    continue;
                };
                visit(ClearanceWitness {
                    point,
                    locator: WITNESS.then_some(LinearNearestWitness::Section {
                        index,
                        parameter,
                        exact: true,
                    }),
                })?;
            }
        }
        if self.only_section.is_some() {
            return Ok(());
        }
        for index in 0..self.support.points.len() {
            let (point, selected) =
                self.support
                    .source_point_probe(self.metric.frame, index, true)?;
            if !selected {
                continue;
            }
            visit(ClearanceWitness {
                point,
                locator: WITNESS.then_some(LinearNearestWitness::Point(index)),
            })?;
        }
        Ok(())
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<Self::Witness>>> {
        Ok(Some(match *patch {
            LinearSourcePatch::Section {
                section: index,
                interval,
            } => {
                let section = self.support.section(index);
                let local = f64::midpoint(interval[0], interval[1]);
                let (center, covered_parameter) =
                    section.source_probe(self.metric.frame, local, self.covered_center)?;
                let position_error = section.probe_position_error(self.metric, local, center)?;
                let covered_chart = self.covered_center
                    && !WITNESS
                    && section.has_selected_chart_span()
                    && (self.area_query)(center, false)?;
                let selected = covered_parameter.is_some()
                    || covered_chart
                    || (!self.covered_center
                        && (section.has_selected_literal_interval()
                            || (!WITNESS && section.has_selected_chart_span())));
                let covered = covered_parameter.is_some() || covered_chart;
                let witness = if selected {
                    Some(if WITNESS {
                        Some(LinearNearestWitness::Section {
                            index,
                            parameter: match covered_parameter {
                                Some(parameter) => parameter,
                                None => section.parameter(local)?,
                            },
                            exact: true,
                        })
                    } else {
                        None
                    })
                } else {
                    None
                };
                let add_upper = |left: f64, right: f64| {
                    if left == 0.0 {
                        right
                    } else if right == 0.0 {
                        left
                    } else {
                        (left + right).next_up()
                    }
                };
                let construction = section.construction_allowance(self.metric)?;
                let radius = add_upper(
                    add_upper(
                        section.physical_patch_cover(self.metric, interval)?,
                        position_error,
                    ),
                    construction,
                );
                ClearanceProbe {
                    center,
                    selected: witness,
                    witness_error: if selected && !covered {
                        add_upper(position_error, construction)
                    } else {
                        0.0
                    },
                    radius,
                }
            },
            LinearSourcePatch::Point(index) => {
                let (center, selected) = self.support.source_point_probe(
                    self.metric.frame,
                    index,
                    self.covered_center,
                )?;
                let radius = self
                    .support
                    .point_position_error(self.metric, index, center)?;
                ClearanceProbe {
                    center,
                    selected: (selected || !self.covered_center)
                        .then_some(WITNESS.then_some(LinearNearestWitness::Point(index))),
                    witness_error: if selected || !self.covered_center {
                        radius
                    } else {
                        0.0
                    },
                    radius,
                }
            },
            LinearSourcePatch::Area { area, bounds } => {
                let region = self.support.area(area);
                let center = bounds.center();
                let selected = (self.area_query)(center, false)?;
                if !region.may_intersect(bounds, selected)? {
                    return Ok(None);
                }
                ClearanceProbe {
                    center,
                    selected: selected.then_some(None),
                    witness_error: 0.0,
                    radius: bounds.physical_radius(self.metric)?,
                }
            },
        }))
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        Ok(match *patch {
            LinearSourcePatch::Section {
                section,
                interval: [low, high],
            } => {
                let middle = f64::midpoint(low, high);
                (middle > low && middle < high).then_some([
                    LinearSourcePatch::Section {
                        section,
                        interval: [low, middle],
                    },
                    LinearSourcePatch::Section {
                        section,
                        interval: [middle, high],
                    },
                ])
            },
            LinearSourcePatch::Point(_) => None,
            LinearSourcePatch::Area { area, bounds } => bounds
                .split(self.metric.frame)?
                .map(|children| children.map(|bounds| LinearSourcePatch::Area { area, bounds })),
        })
    }

    fn patch_nonempty(&self, patch: &Self::Patch) -> bool {
        match *patch {
            LinearSourcePatch::Point(_) | LinearSourcePatch::Section { .. } => true,
            LinearSourcePatch::Area { .. } => false,
        }
    }

    fn additional_lower(
        &self,
        patch: &Self::Patch,
        target: &mut T,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        target.source_patch_lower(self.support, self.metric, patch)
    }

    fn additional_upper(
        &self,
        patch: &Self::Patch,
        target: &mut T,
        absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        target.source_patch_upper(self.support, self.metric, patch, absolute_error)
    }
}

/// Measure selected literal or Chart support with the resolved physical metric.
pub(super) fn hausdorff(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    left: &Shape,
    right: &Shape,
    max_error: Option<f64>,
) -> Result<f64> {
    let identical = same_source_records(left, right);
    let left = LinearSupport::build(left, domain, metric)?;
    if left.empty() {
        return Ok(f64::INFINITY);
    }
    if identical {
        return Ok(0.0);
    }
    let right = LinearSupport::build(right, domain, metric)?;
    if left.empty() || right.empty() {
        return Ok(f64::INFINITY);
    }
    match (&left.area_owner, &right.area_owner) {
        (LinearAreaOwner::Literal(left_locator), LinearAreaOwner::Literal(right_locator)) => {
            let query = |locator: &Option<ExactLocationIndex<AreaLocationLabels>>,
                         point: Point,
                         physical: bool| {
                locator.as_ref().map_or(Ok(false), |locator| {
                    if physical {
                        locator.covers_geographic_point(metric.frame, point)
                    } else {
                        locator.locate_xy(point.x, point.y)
                    }
                })
            };
            measure(
                metric,
                &left,
                &right,
                max_error,
                |point, physical| query(left_locator, point, physical),
                |point, physical| query(right_locator, point, physical),
            )
        },
        (LinearAreaOwner::Chart(left_complex), LinearAreaOwner::Chart(right_complex)) => {
            let left_query = left_complex.area_query()?;
            let right_query = right_complex.area_query()?;
            measure(
                metric,
                &left,
                &right,
                max_error,
                |point, _| Ok(left_query.area_location(point)? != Loc::Exterior),
                |point, _| Ok(right_query.area_location(point)? != Loc::Exterior),
            )
        },
        (LinearAreaOwner::Literal(_), LinearAreaOwner::Chart(_))
        | (LinearAreaOwner::Chart(_), LinearAreaOwner::Literal(_)) => {
            unreachable!("both operands were prepared in the same source domain")
        },
    }
}

fn measure<A: Fn(Point, bool) -> Result<bool>, B: Fn(Point, bool) -> Result<bool>>(
    metric: &GeodesicMetric,
    left: &LinearSupport,
    right: &LinearSupport,
    max_error: Option<f64>,
    left_query: A,
    right_query: B,
) -> Result<f64> {
    let accuracy = ClearanceAccuracy::new(
        max_error,
        metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0)
            + 4.0
                * left.sections.iter().chain(&right.sections).try_fold(
                    0.0_f64,
                    |maximum, section| {
                        Ok::<_, crate::error::Error>(
                            maximum.max(section.construction_allowance(metric)?),
                        )
                    },
                )?,
    );
    let direct = |source: &LinearSupport, target: &LinearSupport| {
        if source.full && target.sections.is_empty() && target.areas.is_empty() {
            full_to_points(metric, &target.points)
        } else {
            Ok(None)
        }
    };
    let mut work = ExpansionBudget::new("hausdorff_distance", "max_error");
    let (forward, forward_lower) = if right.full {
        (0.0, 0.0)
    } else if let Some(value) = direct(left, right)? {
        (value, 0.0)
    } else {
        let result = search_clearance(
            &mut LinearSource::<_, false> {
                support: left,
                metric,
                area_query: &left_query,
                only_section: None,
                covered_center: false,
            },
            &mut LinearTarget::<_, false, false> {
                support: right,
                metric,
                scratch: PointEdgeScratch::new(),
                area_query: &right_query,
                stack: Vec::new(),
                source_allowance: 0.0,
                eligible_section: None,
            },
            accuracy,
            ClearanceBounds {
                lower: 0.0,
                upper: support_coverage_upper(right, metric)?,
            },
            ClearanceGoal::Maximum,
            &mut work,
        )?;
        let estimate = result.estimate().ok_or_else(|| {
            crate::geometry::GeometryErrorKind::message(
                "hausdorff_distance could not resolve a selected source sample",
            )
        })?;
        (estimate, result.bounds.lower)
    };
    let reverse = if left.full {
        0.0
    } else if let Some(value) = direct(right, left)? {
        value
    } else {
        let result = search_clearance(
            &mut LinearSource::<_, false> {
                support: right,
                metric,
                area_query: &right_query,
                only_section: None,
                covered_center: false,
            },
            &mut LinearTarget::<_, false, false> {
                support: left,
                metric,
                scratch: PointEdgeScratch::new(),
                area_query: &left_query,
                stack: Vec::new(),
                source_allowance: 0.0,
                eligible_section: None,
            },
            accuracy,
            ClearanceBounds {
                lower: 0.0,
                upper: support_coverage_upper(left, metric)?,
            },
            ClearanceGoal::MaximumWithIncumbent(forward_lower),
            &mut work,
        )?;
        match result.estimate() {
            Some(value) => value,
            None if result.bounds.upper <= forward_lower + accuracy.target(forward) => 0.0,
            None => {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "hausdorff_distance could not resolve a selected source sample",
                ));
            },
        }
    };
    Ok(forward.max(reverse))
}

/// Maximize physical boundary clearance over one selected literal or chart area.
pub(in crate::geometry::distance) fn inscribed_circle(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<super::super::physical_circle::PhysicalInscribedCircle>> {
    use super::super::physical_circle::PhysicalInscribedCircle;
    shape
        .polygonal()
        .ok_or(crate::geometry::GeometryErrorKind::PolygonRequired)?;
    let axes = shape.axes();
    let support = if matches!(domain, TopologyDomain::Cartesian) && (axes.has_z() || axes.has_m()) {
        LinearSupport::literal_with_sources::<false>(shape, metric.frame, true)?
    } else {
        LinearSupport::build(shape, domain, metric)?
    };
    if support.empty() {
        return Ok(None);
    }
    if support.full {
        let center = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        return Ok(Some(PhysicalInscribedCircle::Unbounded { center }));
    }
    if support.areas.is_empty() {
        let center = match &support.area_owner {
            LinearAreaOwner::Literal(_) => {
                let mut center = None;
                for index in 0..support.points.len() {
                    if support.source_point_probe(metric.frame, index, true)?.1 {
                        center = Some(support.resolve_literal_point(index, axes)?);
                        break;
                    }
                }
                if center.is_none() {
                    'sections: for (index, section) in support.sections.iter().enumerate() {
                        for local in [0.0, 1.0, 0.5] {
                            if let Some(parameter) =
                                section.source_probe(metric.frame, local, true)?.1
                            {
                                center = Some(support.resolve_literal_section(
                                    index, &parameter, axes, metric, true,
                                )?);
                                break 'sections;
                            }
                        }
                    }
                }
                center
            },
            LinearAreaOwner::Chart(complex) => {
                let center = metric.with_original_source_context(domain, |context| {
                    complex.lower_dimensional_site(axes, context)
                })?;
                if center.is_none() {
                    return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                        "maximum_inscribed_circle",
                    ));
                }
                center
            },
        };
        if let Some(center) = center {
            return Ok(Some(PhysicalInscribedCircle::Finite {
                center,
                radius: 0.0,
                axis: metric.geodesic.a,
            }));
        }
    }
    let solution = match &support.area_owner {
        LinearAreaOwner::Literal(locator) => {
            let query = |point: Point, physical: bool| {
                locator.as_ref().map_or(Ok(false), |locator| {
                    if physical {
                        locator.covers_geographic_point(metric.frame, point)
                    } else {
                        locator.locate_xy(point.x, point.y)
                    }
                })
            };
            inscribed_selected_conditioned::<_, true>(metric, shape, &support, tolerance, &query)
        },
        LinearAreaOwner::Chart(complex) => {
            let area = complex.area_query()?;
            // The source-center query admits all selected support, including
            // residual lines. The target query needs areal membership only;
            // its retained line and point providers handle the other dimensions.
            let query = |point: Point, physical| {
                if physical {
                    Ok(area.area_location(point)? != Loc::Exterior)
                } else {
                    area.covers(point)
                }
            };
            inscribed_selected_conditioned::<_, false>(metric, shape, &support, tolerance, &query)
        },
    }?;
    solution
        .map(|(center, radius, axis)| {
            let center = if support.areas.is_empty()
                && matches!(&support.area_owner, LinearAreaOwner::Literal(_))
            {
                support.resolve_literal_coordinate(
                    [
                        crate::geometry::ExactRational::from_f64(center.x),
                        crate::geometry::ExactRational::from_f64(center.y),
                    ],
                    center,
                    axes,
                    true,
                )?
            } else {
                center
            };
            Ok(PhysicalInscribedCircle::Finite {
                center,
                radius,
                axis,
            })
        })
        .transpose()
}

/// Reuse selected linear support and membership when an inscribed radius needs
/// a different numerical scale.
fn inscribed_selected_conditioned<Q: Fn(Point, bool) -> Result<bool>, const EXACT_CONTACT: bool>(
    selected_metric: &GeodesicMetric,
    shape: &Shape,
    support: &LinearSupport,
    tolerance: Option<f64>,
    area_query: &Q,
) -> Result<Option<(Point, f64, f64)>> {
    use crate::geometry::distance::physical_circle::{
        compare_work_radii, initial_search_axis, search_tolerance,
    };

    let large_axis = crate::geometry::scale_by_power_of_two(1.0, 500);
    let unit = (selected_metric.geodesic.a.to_bits() != 1.0_f64.to_bits())
        .then(|| selected_metric.scaled_surface(1.0));
    let unit_metric = unit.as_ref().unwrap_or(selected_metric);
    let native = shape
        .bounds()
        .map(super::native_area::NativeAreaBounds::from_bounds);
    let axes = if initial_search_axis(unit_metric, native)?.to_bits() == 1.0_f64.to_bits() {
        [selected_metric.geodesic.a, 1.0, large_axis, f64::MAX]
    } else {
        [large_axis, selected_metric.geodesic.a, 1.0, f64::MAX]
    };
    let mut work = ExpansionBudget::new("maximum_inscribed_circle", "tolerance");
    let mut retained = None;
    for (index, axis) in axes.into_iter().enumerate() {
        if axes
            .iter()
            .take(index)
            .any(|earlier| earlier.to_bits() == axis.to_bits())
        {
            continue;
        }
        let scaled = (axis.to_bits() != selected_metric.geodesic.a.to_bits())
            .then(|| selected_metric.scaled_surface(axis));
        let metric = scaled.as_ref().unwrap_or(selected_metric);
        let work_tolerance = search_tolerance(tolerance, selected_metric.geodesic.a, axis);
        let Some((center, radius, qualified)) = inscribed_selected::<_, EXACT_CONTACT>(
            metric,
            support,
            work_tolerance,
            area_query,
            &mut work,
        )?
        else {
            break;
        };
        if support.areas.is_empty() {
            return Ok(Some((center, 0.0, axis)));
        }
        if !radius.is_finite() || radius == 0.0 {
            continue;
        }
        let replace = if let Some((_, previous, previous_axis)) = retained {
            compare_work_radii(radius, axis, previous, previous_axis)?.is_gt()
        } else {
            true
        };
        if replace {
            retained = Some((center, radius, axis));
        }
        if radius.is_normal() && qualified {
            break;
        }
    }
    if retained.is_none() {
        return Err(crate::geometry::GeometryErrorKind::message(
            "maximum_inscribed_circle could not resolve positive selected-area clearance",
        ));
    }
    Ok(retained)
}

/// Minimize physical covering radius over one selected literal or chart support.
pub(in crate::geometry::distance) fn bounding_circle(
    metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    tolerance: Option<f64>,
) -> Result<Option<(Point, f64, f64)>> {
    let selected_metric = metric;
    let working = metric.scaled_surface(1.0);
    let metric = &working;
    let point_set = shape.point_set_only();
    let axes = shape.axes();
    let support = if matches!(domain, TopologyDomain::Cartesian) && (axes.has_z() || axes.has_m()) {
        LinearSupport::literal_with_sources::<false>(shape, metric.frame, true)?
    } else {
        LinearSupport::build(shape, domain, metric)?
    };
    if support.empty() {
        return Ok(None);
    }
    if support.full {
        if matches!(domain, TopologyDomain::Cartesian) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the solved physical circle covers the full surface in Planar Space; \
                 use to_space() to convert to a geographic Space",
            ));
        }
        let center = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let radius = super::full_to_point(metric)?.next_up();
        return Ok(Some((center, radius, metric.geodesic.a)));
    }
    if matches!(domain, TopologyDomain::Cartesian) {
        admit_planar_enclosing_source(&support, metric.frame)?;
    }
    if let super::super::physical_circle::OriginalSiteCoincidence::Coincident(point) =
        super::super::physical_circle::coincident_original_sites(metric, domain, shape)?
    {
        let center = if axes.has_z() || axes.has_m() {
            let resolved = match &support.area_owner {
                LinearAreaOwner::Literal(_) => support.resolve_literal_point(0, axes)?,
                LinearAreaOwner::Chart(complex) => selected_metric
                    .with_original_source_context(domain, |context| {
                        complex.lower_dimensional_site(axes, context)
                    })?
                    .expect("a coincident point set has a selected source site"),
            };
            resolved.with_xy_raw(point.x, point.y)
        } else {
            point.to_xy()
        };
        return Ok(Some((center, 0.0, metric.geodesic.a)));
    }
    if support.sections.is_empty()
        && support.areas.is_empty()
        && support.points.len() == 1
        && !point_set
        && support.source_point_probe(metric.frame, 0, true)?.1
    {
        let center = match &support.area_owner {
            LinearAreaOwner::Literal(_) => support.resolve_literal_point(0, axes)?,
            LinearAreaOwner::Chart(complex) => selected_metric
                .with_original_source_context(domain, |context| {
                    complex.lower_dimensional_site(axes, context)
                })?
                .expect("a selected point resolves to one original source site"),
        };
        return Ok(Some((center, 0.0, metric.geodesic.a)));
    }
    match &support.area_owner {
        LinearAreaOwner::Literal(locator) => {
            let query = |point: Point, physical: bool| {
                locator.as_ref().map_or(Ok(false), |locator| {
                    if physical {
                        locator.covers_geographic_point(metric.frame, point)
                    } else {
                        locator.locate_xy(point.x, point.y)
                    }
                })
            };
            bounding_selected_conditioned(
                selected_metric,
                &working,
                domain,
                shape,
                &support,
                tolerance,
                &query,
            )
        },
        LinearAreaOwner::Chart(complex) => {
            let area = complex.area_query()?;
            let query = |point: Point, _| Ok(area.area_location(point)? != Loc::Exterior);
            bounding_selected_conditioned(
                selected_metric,
                &working,
                domain,
                shape,
                &support,
                tolerance,
                &query,
            )
        },
    }
}

/// Admit the solved physical disk against complete selected literal support.
///
/// This checks the retained unconstrained solution; it does not substitute a
/// different center or decide whether some larger Planar disk could exist.
fn admit_solved_planar_disk(
    metric: &GeodesicMetric,
    support: &LinearSupport,
    center: Point,
    normalized: &crate::geometry::ExactRational,
) -> Result<()> {
    use crate::geometry::ExactRational;

    let center_xy = [center.x, center.y].map(ExactRational::from_f64);
    let check = |[longitude, latitude]: [ExactRational; 2]| -> Result<()> {
        if normalized.is_zero() {
            if longitude.try_cmp(&center_xy[0])?.is_ne() || latitude.try_cmp(&center_xy[1])?.is_ne()
            {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "the solved zero-radius circle cannot cover distinct Planar positions; \
                     use to_space() to convert to a geographic Space",
                ));
            }
            return Ok(());
        }
        let pole = ExactRational::from_f64(metric.frame.pole().abs());
        if latitude.try_cmp(&pole)?.is_ge()
            || latitude
                .try_cmp(&ExactRational::zero().try_subtract(&pole)?)?
                .is_le()
        {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the solved physical circle contains a pole in Planar Space; \
                 use to_space() to convert to a geographic Space",
            ));
        }
        let displacement = longitude.try_subtract(&center_xy[0])?;
        let (_, lift) = split_rational_native_site_with_work(
            &displacement,
            metric.frame.longitude().period(),
            metric.frame.longitude().half_period(),
            &mut crate::work::Unmetered,
        )?;
        if !lift.is_zero() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the solved physical circle cannot cover the Planar source longitude sheet; \
                 use to_space() to convert to a geographic Space",
            ));
        }
        Ok(())
    };
    support.visit_literal_vertices(metric.frame, check)?;
    if !normalized.is_zero() {
        admit_planar_disk_poles(metric, center, normalized)?;
    }
    Ok(())
}

/// A selected pole plus distinct literal positions rules out every Planar disk.
///
/// A positive enclosing disk must contain that selected pole; a zero disk
/// cannot cover distinct literal positions even when they are physical aliases.
/// Cancelled input records do not establish this constraint.
fn admit_planar_enclosing_source(support: &LinearSupport, frame: GeographicFrame) -> Result<()> {
    use crate::geometry::ExactRational;

    let north = ExactRational::from_f64(frame.pole().abs());
    let south = ExactRational::zero().try_subtract(&north)?;
    let mut first: Option<[ExactRational; 2]> = None;
    let mut distinct = false;
    let mut pole = false;
    support.visit_literal_vertices(frame, |coordinates| {
        if !pole {
            pole =
                coordinates[1].try_cmp(&north)?.is_ge() || coordinates[1].try_cmp(&south)?.is_le();
        }
        if let Some([first_x, first_y]) = &first {
            if !distinct {
                distinct = coordinates[0].try_cmp(first_x)?.is_ne()
                    || coordinates[1].try_cmp(first_y)?.is_ne();
            }
        } else {
            first = Some(coordinates);
        }
        if pole && distinct {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the selected support forces a pole-reaching physical circle in Planar Space; \
                 use to_space() to convert to a geographic Space",
            ));
        }
        Ok(())
    })
}

/// Exclude pole-reaching solved disks after exact source-sheet checks.
fn admit_planar_disk_poles(
    metric: &GeodesicMetric,
    center: Point,
    normalized: &crate::geometry::ExactRational,
) -> Result<()> {
    use crate::geometry::ExactRational;

    let unit = metric.scaled_surface(1.0);
    for latitude in [metric.frame.pole(), -metric.frame.pole()] {
        let pole = Point::new_raw_xy(center.x, latitude);
        let (lower, upper) =
            if let Some(sphere) = unit.spherical_radius() {
                let distance = ExactRational::from_dyadic(
                    crate::crs::spherical_point_distance_wide(metric.frame, sphere, center, pole)?,
                );
                let margin = crate::geometry::GeodesicNumericalPolicy::SPHERICAL_LOCAL_RELATIVE;
                (
                    distance.try_product(&ExactRational::from_f64(1.0 - margin))?,
                    distance.try_product(&ExactRational::from_f64(1.0 + margin))?,
                )
            } else {
                let distance = unit.segment_length(center, pole);
                if !distance.is_finite() {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "minimum_bounding_circle could not resolve its solved disk's pole distance",
                    ));
                }
                let error = unit.geodesic_numerical_policy().evaluation_allowance(2.0);
                (
                    ExactRational::from_f64((distance - error).next_down().max(0.0)),
                    ExactRational::from_f64((distance + error).next_up()),
                )
            };
        if metric.frame.same_physical_site(center, pole)? || normalized.try_cmp(&upper)?.is_ge() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "the solved physical circle reaches a pole in Planar Space; \
                 use to_space() to convert to a geographic Space",
            ));
        }
        if normalized.try_cmp(&lower)?.is_ge() {
            return Err(crate::geometry::GeometryErrorKind::message(
                "minimum_bounding_circle could not resolve whether its solved disk reaches a pole",
            ));
        }
    }
    Ok(())
}

/// Reuse the selected source and membership query across numerical scales.
fn bounding_selected_conditioned<Q: Fn(Point, bool) -> Result<bool>>(
    selected_metric: &GeodesicMetric,
    unit_metric: &GeodesicMetric,
    domain: TopologyDomain,
    shape: &Shape,
    support: &LinearSupport,
    tolerance: Option<f64>,
    area_query: &Q,
) -> Result<Option<(Point, f64, f64)>> {
    use crate::geometry::distance::physical_circle::{
        compare_work_radii, initial_search_axis, original_point_line_seed, point_pair_seed,
        search_tolerance,
    };

    let native = shape
        .bounds()
        .map(super::native_area::NativeAreaBounds::from_bounds);
    let large_axis = crate::geometry::scale_by_power_of_two(1.0, 500);
    let first_axis = initial_search_axis(unit_metric, native)?;
    let axes = if first_axis.to_bits() == 1.0_f64.to_bits() {
        [1.0, large_axis, f64::MAX]
    } else {
        [large_axis, 1.0, f64::MAX]
    };
    let mut retained = None;
    let mut work = ExpansionBudget::new("minimum_bounding_circle", "tolerance");
    let selected_pair = support.enclosing_seed_pair(unit_metric)?;
    for axis in axes {
        let scaled =
            (axis.to_bits() != 1.0_f64.to_bits()).then(|| selected_metric.scaled_surface(axis));
        let metric = scaled.as_ref().unwrap_or(unit_metric);
        let point_seed = if let Some([first, last]) = selected_pair {
            Some(point_pair_seed(metric, first, last)?)
        } else {
            original_point_line_seed(metric, shape)?
        };
        let work_tolerance = search_tolerance(tolerance, selected_metric.geodesic.a, axis);
        let Some((center, radius, qualified)) = bounding_selected(
            metric,
            support,
            work_tolerance,
            area_query,
            point_seed,
            native,
            domain,
            &mut work,
        )?
        else {
            break;
        };
        if !radius.is_finite() || radius == 0.0 {
            continue;
        }
        let replace = if let Some((_, previous, previous_axis)) = retained {
            compare_work_radii(radius, axis, previous, previous_axis)?.is_lt()
        } else {
            true
        };
        if replace {
            retained = Some((center, radius, axis));
        }
        if radius.is_normal() && qualified {
            break;
        }
    }
    if retained.is_none() {
        return Err(crate::geometry::GeometryErrorKind::message(
            "minimum_bounding_circle could not resolve the selected support radius",
        ));
    }
    if matches!(domain, TopologyDomain::Cartesian)
        && let Some((center, radius, axis)) = retained
    {
        let scaled = (axis.to_bits() != unit_metric.geodesic.a.to_bits())
            .then(|| selected_metric.scaled_surface(axis));
        let metric = scaled.as_ref().unwrap_or(unit_metric);
        let normalized = if let Some(angle) =
            super::super::physical_circle::spherical_enclosing_angle(metric, domain, shape, center)?
        {
            angle
        } else {
            crate::geometry::ExactRational::new(
                crate::geometry::ExactDyadic::from_f64(radius),
                crate::geometry::ExactDyadic::from_f64(axis),
            )?
        };
        admit_solved_planar_disk(metric, support, center, &normalized)?;
    }
    Ok(retained)
}

fn bounding_selected<Q: Fn(Point, bool) -> Result<bool>>(
    metric: &GeodesicMetric,
    support: &LinearSupport,
    tolerance: Option<f64>,
    area_query: &Q,
    point_seed: Option<CircleSeed>,
    native: Option<super::native_area::NativeAreaBounds>,
    domain: TopologyDomain,
    work: &mut ExpansionBudget,
) -> Result<Option<(Point, f64, bool)>> {
    use crate::geometry::clearance::AUTOMATIC_CIRCLE_RELATIVE_ERROR;
    use crate::geometry::clearance::world::WorldSurface;
    use crate::geometry::distance::physical_circle::{CircleCenterSurface, FarthestSupport};

    let seed = if let Some(&point) = support.points.first() {
        Some(point.to_xy())
    } else if let Some(section) = support.sections.first() {
        Some(section.point(metric.frame, 0.0)?.to_xy())
    } else {
        None
    };
    let (seed, lower, seed_floor) = point_seed.map_or((seed, 0.0, 0.0), |seed| {
        (Some(seed.center), seed.lower, seed.accuracy_floor(metric))
    });
    let initial = if let Some(seed) = seed {
        seed
    } else {
        metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(0.0, 0.0))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?
    };
    let mut source = LinearSource::<_, false> {
        support,
        metric,
        area_query,
        only_section: None,
        covered_center: false,
    };
    let mut objective = FarthestSupport {
        source: &mut source,
        target: CirclePointTarget {
            metric,
            point: initial,
        },
    };
    let floor = if metric.spherical_radius().is_some() {
        seed_floor
    } else {
        metric.geodesic_numerical_policy().backend_floor()
    };
    let accuracy = ClearanceAccuracy::circle(tolerance, floor);
    let result = search_clearance(
        &mut CircleCenterSurface {
            world: WorldSurface {
                metric,
                region: None,
                seed,
            },
            native,
            domain,
        },
        &mut objective,
        accuracy,
        ClearanceBounds {
            lower,
            upper: metric.normal_displacement_upper(PI_UPPER),
        },
        ClearanceGoal::Minimum,
        work,
    )?;
    let Some(attained) = result.attained else {
        return Ok(None);
    };
    let mut center = attained.source.point;
    let mut radius = attained.sample.bounds.upper;
    let lower = result.bounds.lower.min(attained.sample.bounds.lower);
    if matches!(domain, TopologyDomain::Cartesian) {
        // Use selected support, rather than an arbitrary stored (possibly
        // cancelled) record, to choose the literal longitude sheet.
        let reference = if support.points.is_empty() {
            let section = support
                .sections
                .first()
                .expect("nonempty bounded literal support has a point or boundary");
            section.literal_coordinates(&section.original_parameters()[0], metric.frame)?[0]
                .round()?
        } else {
            support.literal_point_coordinates(0)?[0].round()?
        };
        let longitude = metric
            .frame
            .longitude()
            .nearest_longitude_alias(reference, center.x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let published = center.with_xy_raw(longitude, center.y);
        if !metric.frame.same_physical_site(center, published)? {
            // Alias publication can round to a nearby physical center. Keep
            // that actual center and remeasure the complete source with the
            // same objective and operation account; do not re-optimize it.
            let requested = tolerance
                .unwrap_or(AUTOMATIC_CIRCLE_RELATIVE_ERROR * radius)
                .max(floor);
            radius = objective
                .evaluate(published, Some(requested * 0.25), work)?
                .bounds
                .upper;
        }
        center = published;
    }
    let gap = (radius - lower).max(0.0);
    let requested = tolerance
        .unwrap_or(AUTOMATIC_CIRCLE_RELATIVE_ERROR * radius)
        .max(floor);
    Ok(Some((center, radius, gap <= requested)))
}

fn inscribed_selected<Q: Fn(Point, bool) -> Result<bool>, const EXACT_CONTACT: bool>(
    metric: &GeodesicMetric,
    support: &LinearSupport,
    tolerance: Option<f64>,
    area_query: &Q,
    work: &mut ExpansionBudget,
) -> Result<Option<(Point, f64, bool)>> {
    const RELATIVE_RADIUS_ERROR: f64 = 0.002;
    let source_allowance = support
        .sections
        .iter()
        .try_fold(0.0_f64, |maximum, section| {
            Ok::<_, crate::error::Error>(maximum.max(section.construction_allowance(metric)?))
        })?;
    let backend_floor = if metric.spherical_radius().is_some() {
        0.0
    } else {
        metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0)
    };
    let floor = backend_floor + 4.0 * source_allowance;
    let accuracy = tolerance.map_or_else(
        || ClearanceAccuracy::relative(RELATIVE_RADIUS_ERROR, floor),
        |value| ClearanceAccuracy::new(Some(value), floor),
    );
    let mut upper = support_coverage_upper(support, metric)?;
    if let Some(latitude_upper) = latitude_exit_upper(support, metric, false) {
        upper = upper.min(latitude_upper);
    }
    let result = search_clearance(
        &mut LinearSource::<_, false> {
            support,
            metric,
            area_query,
            only_section: None,
            covered_center: true,
        },
        &mut LinearTarget::<_, false, EXACT_CONTACT, true> {
            support,
            metric,
            scratch: PointEdgeScratch::new(),
            area_query,
            stack: Vec::new(),
            source_allowance: 0.0,
            eligible_section: None,
        },
        accuracy,
        ClearanceBounds { lower: 0.0, upper },
        ClearanceGoal::Maximum,
        work,
    )?;
    Ok(result.attained.map(|attained| {
        let radius = attained.sample.bounds.lower;
        let upper = result.bounds.upper.max(attained.sample.bounds.upper);
        let gap = (upper - radius).max(0.0);
        let requested = tolerance.unwrap_or(RELATIVE_RADIUS_ERROR * radius);
        (attained.source.point, radius, gap <= requested)
    }))
}

/// Bound clearance by exits from the whole selected latitude band.
///
/// Two available meridional exits give half the full meridian length. At one
/// retained pole only the opposite exit is available; a band containing both
/// poles supplies no such bound. On a surface of revolution every path between
/// two latitudes is at least their meridional separation, attained by the
/// constant-longitude meridian for oblate and prolate surfaces alike.
fn latitude_exit_upper(
    support: &LinearSupport,
    metric: &GeodesicMetric,
    allow_pole: bool,
) -> Option<f64> {
    if !matches!(&support.area_owner, LinearAreaOwner::Literal(_)) {
        return None;
    }
    let first = support.areas.first()?;
    let [south, north] = support
        .areas
        .iter()
        .skip(1)
        .fold(first.bounds.y, |bounds, area| {
            [
                bounds[0].min(area.bounds.y[0]),
                bounds[1].max(area.bounds.y[1]),
            ]
        });
    let pole = metric.frame.pole().abs();
    if south < -pole || north > pole {
        return None;
    }
    let south_pole = south <= -pole;
    let north_pole = north >= pole;
    if (south_pole && north_pole) || (!allow_pole && (south_pole || north_pole)) {
        return None;
    }
    let length =
        metric.segment_length(Point::new_raw_xy(0.0, south), Point::new_raw_xy(0.0, north));
    if !length.is_finite() {
        return None;
    }
    Some(
        ((if south_pole || north_pole {
            length
        } else {
            0.5 * length
        }) + metric
            .geodesic_numerical_policy()
            .evaluation_allowance(64.0))
        .next_up(),
    )
}

/// Whole-surface nearest-support bound using selected source sites.
fn support_coverage_upper(support: &LinearSupport, metric: &GeodesicMetric) -> Result<f64> {
    let mut cover = TargetWitnessCover::new();
    let mut allowance: f64 = 0.0;
    for (index, &point) in support.points.iter().enumerate() {
        cover.include_point(metric.frame, point)?;
        allowance = allowance.max(support.point_position_error(metric, index, point)?);
    }
    for section in &support.sections {
        let construction = section.construction_allowance(metric)?;
        for local in [0.0, 1.0] {
            let point = section.point(metric.frame, local)?;
            cover.include_point(metric.frame, point)?;
            let displacement = section.probe_position_error(metric, local, point)?;
            let error = if construction == 0.0 {
                displacement
            } else if displacement == 0.0 {
                construction
            } else {
                (construction + displacement).next_up()
            };
            allowance = allowance.max(error);
        }
    }
    Ok((cover.upper(metric) + allowance).next_up())
}

#[cfg(test)]
pub(in crate::geometry::distance) fn directed_chart_test(
    metric: &GeodesicMetric,
    source: &Shape,
    target: &Shape,
) -> Result<f64> {
    let source = LinearSupport::chart(source, metric.frame)?;
    let target = LinearSupport::chart(target, metric.frame)?;
    let (LinearAreaOwner::Chart(source_owner), LinearAreaOwner::Chart(target_owner)) =
        (&source.area_owner, &target.area_owner)
    else {
        unreachable!("the control prepared two Chart sources")
    };
    let source_area = source_owner.area_query()?;
    let target_area = target_owner.area_query()?;
    let source_query = |point, _| Ok(source_area.area_location(point)? != Loc::Exterior);
    let target_query = |point, _| Ok(target_area.area_location(point)? != Loc::Exterior);
    search_clearance(
        &mut LinearSource::<_, false> {
            support: &source,
            metric,
            area_query: &source_query,
            only_section: None,
            covered_center: false,
        },
        &mut LinearTarget::<_, false, false> {
            support: &target,
            metric,
            scratch: PointEdgeScratch::new(),
            area_query: &target_query,
            stack: Vec::new(),
            source_allowance: 0.0,
            eligible_section: None,
        },
        ClearanceAccuracy::new(
            None,
            metric
                .geodesic_numerical_policy()
                .evaluation_allowance(64.0),
        ),
        ClearanceBounds {
            lower: 0.0,
            upper: std::f64::consts::PI * metric.maximum_principal_radius(),
        },
        ClearanceGoal::Maximum,
        &mut ExpansionBudget::new("hausdorff_distance", "max_error"),
    )
    .map(|maximum| maximum.estimate().expect("the control source is nonempty"))
}

#[cfg(test)]
mod latitude_bound_tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
    fn literal_minimum_keeps_every_target_contributor() {
        use geographiclib_rs::InverseGeodesic as _;

        let metric =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("EPSG:4326")).unwrap())
                .unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 0.01,0.1 0.01)").unwrap();
        for (target, latitude) in [
            ("MULTILINESTRING((0 0,0.1 0),(0.2 0,0.2 0.1))", 0.0),
            ("MULTILINESTRING((0 0,0.1 0),(0 0.009,0.1 0.009))", 0.009),
        ] {
            let target = crate::io::parse_wkt(target).unwrap();
            let pair = LiteralPairSearch::<false>::new(&source, &target, &metric).unwrap();
            let expected: f64 =
                geographiclib_rs::Geodesic::wgs84().inverse(0.01, 0.0, latitude, 0.0);
            let source_support =
                LinearSupport::literal_with_sources::<true>(&source, metric.frame, false).unwrap();
            let target_support =
                LinearSupport::literal_with_sources::<true>(&target, metric.frame, false).unwrap();
            let no_area = |_, _| Ok(false);
            let mut objective = LinearTarget::<_, false, true> {
                support: &target_support,
                metric: &metric,
                scratch: PointEdgeScratch::new(),
                area_query: &no_area,
                stack: Vec::new(),
                source_allowance: 0.0,
                eligible_section: None,
            };
            let lower = objective
                .source_patch_lower(&source_support, &metric, &LinearSourcePatch::Section {
                    section: 0,
                    interval: [0.0, 1.0],
                })
                .unwrap()
                .expect("literal line sections have a complete box lower");
            assert!(lower <= expected, "{lower} exceeds {expected}");
            assert!(expected - lower < 0.01, "{lower} is loose for {expected}");
            assert!((pair.distance().unwrap() - expected).abs() < 0.01);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
    fn broad_literal_parallel_minimum_has_a_complete_meridional_lower() {
        use geographiclib_rs::InverseGeodesic as _;

        let metric =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("EPSG:4326")).unwrap())
                .unwrap();
        let source = crate::io::parse_wkt("LINESTRING(0 40,10 40)").unwrap();
        let source_support =
            LinearSupport::literal_with_sources::<true>(&source, metric.frame, false).unwrap();
        for (target, latitude) in [
            ("LINESTRING(170 10,-170 10)", 10.0),
            ("MULTILINESTRING((170 10,-170 10),(0 39,10 39))", 39.0),
        ] {
            let target = crate::io::parse_wkt(target).unwrap();
            let target_support =
                LinearSupport::literal_with_sources::<true>(&target, metric.frame, false).unwrap();
            let no_area = |_, _| Ok(false);
            let mut objective = LinearTarget::<_, false, true> {
                support: &target_support,
                metric: &metric,
                scratch: PointEdgeScratch::new(),
                area_query: &no_area,
                stack: Vec::new(),
                source_allowance: 0.0,
                eligible_section: None,
            };
            let lower = objective
                .source_patch_lower(&source_support, &metric, &LinearSourcePatch::Section {
                    section: 0,
                    interval: [0.0, 1.0],
                })
                .unwrap()
                .expect("literal target sections provide a complete lower bound");
            let expected: f64 =
                geographiclib_rs::Geodesic::wgs84().inverse(40.0, 0.0, latitude, 0.0);
            assert!(lower <= expected, "{lower} exceeds {expected}");
            assert!(expected - lower < 0.01, "{lower} is loose for {expected}");
            let pair = LiteralPairSearch::<false>::new(&source, &target, &metric).unwrap();
            assert!((pair.distance().unwrap() - expected).abs() < 0.01);
        }
        // A matching latitude lower is not itself an attained pair when both
        // target sections are disconnected in longitude from the source.
        let disconnected =
            crate::io::parse_wkt("MULTILINESTRING((50 10,60 10),(80 10,90 10))").unwrap();
        let pair = LiteralPairSearch::<false>::new(&source, &disconnected, &metric).unwrap();
        let meridian: f64 = geographiclib_rs::Geodesic::wgs84().inverse(40.0, 0.0, 10.0, 0.0);
        assert!(pair.distance().unwrap() > meridian + 10_000.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
    fn literal_band_bound_keeps_holes_components_and_poles_distinct() {
        let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("geographic metric")
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1000.0).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        for (wkt, witnessed_degrees) in [
            // At (30, 0), the outer parallels are ten degrees away and
            // the hole is farther away. Its latitude span is not an upper bound.
            (
                "POLYGON((-60 -10,60 -10,60 10,-60 10,-60 -10),\
                 (-5 -5,-5 5,5 5,5 -5,-5 -5))",
                10.0_f64,
            ),
            (
                "MULTIPOLYGON(((-60 -10,60 -10,60 0,-60 0,-60 -10)),\
                 ((-60 10,60 10,60 30,-60 30,-60 10)))",
                10.0_f64,
            ),
        ] {
            let source = crate::io::parse_wkt(wkt).unwrap();
            let support =
                LinearSupport::build(&source, TopologyDomain::Cartesian, &metric).unwrap();
            let upper = latitude_exit_upper(&support, &metric, false)
                .expect("bounded literal area avoids the poles");
            assert!(upper >= 1000.0 * witnessed_degrees.to_radians());
        }
        let polar = crate::io::parse_wkt("POLYGON((-60 80,60 80,60 90,-60 90,-60 80))").unwrap();
        let support = LinearSupport::build(&polar, TopologyDomain::Cartesian, &metric).unwrap();
        assert!(latitude_exit_upper(&support, &metric, false).is_none());
        assert!(latitude_exit_upper(&support, &metric, true).is_some());

        let both_poles =
            crate::io::parse_wkt("POLYGON((-60 -90,60 -90,60 90,-60 90,-60 -90))").unwrap();
        let support =
            LinearSupport::build(&both_poles, TopologyDomain::Cartesian, &metric).unwrap();
        assert!(latitude_exit_upper(&support, &metric, true).is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
    fn prolate_literal_band_uses_the_meridional_exit_bound() {
        use crate::geometry::GeodesicMetric as _;

        // Exercise the bound with an admitted prolate measurement surface
        // directly; PROJ rejects the former b>a fixture before this consumer.
        let metric = GeodesicMetric::from_retained(
            "OGC:CRS84",
            GeographicFrame::crs84(),
            1000.0,
            -0.01,
            None,
        )
        .unwrap();
        assert!(metric.geodesic.f < 0.0);
        let shape = crate::io::parse_wkt("POLYGON((-60 -80,60 -80,60 80,-60 80,-60 -80))").unwrap();
        let support = LinearSupport::build(&shape, TopologyDomain::Cartesian, &metric).unwrap();
        let upper = latitude_exit_upper(&support, &metric, false)
            .expect("a prolate band has a meridional upper bound");
        let equator = Point::new_raw_xy(0.0, 0.0);
        let south = Point::new_raw_xy(0.0, -80.0);
        let north = Point::new_raw_xy(0.0, 80.0);
        let split_meridian =
            metric.segment_length(south, equator) + metric.segment_length(equator, north);
        assert!(upper >= 0.5 * split_meridian);
        assert!(latitude_exit_upper(&support, &metric, true).is_some());

        let small = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
        assert!(matches!(
            crate::geometry::physical_inscribed_circle(
                &metric,
                TopologyDomain::Cartesian,
                &small,
                Some(100.0),
            )
            .unwrap(),
            Some(crate::geometry::PhysicalInscribedCircle::Finite { .. })
        ));
    }
}
