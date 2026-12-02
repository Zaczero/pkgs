//! Continuous disk checks on the actual published edge models.
//!
//! These are geometry-only target-curve receipts. They retain their own
//! parameter intervals and lend covers to the shared clearance frontier;
//! sampled coordinates never become an original source catalog.

use crate::crs::{
    ChartEdge, GeodesicMetric, NormalDistanceCurve, NormalDistanceSection, PointEdgeScratch,
    point_normal_section_bounds, point_normal_section_query,
};
use crate::error::Result;
use crate::geometry::clearance::{
    ClearanceAccuracy, ClearanceBounds, ClearanceGoal, ClearanceObjective as _, ClearanceProbe,
    ClearanceResult, ClearanceSource, ClearanceWitness, search_clearance,
};
use crate::geometry::distance::CirclePointTarget;
use crate::geometry::interval::Interval;
use crate::geometry::{
    ChartMetric as _, ExactDyadic, ExactRational, ExpansionBudget, GeodesicMetric as _, Point,
    PointEdgeQuery, PointEdgeQueryResult, TopologyDomain, interpolate_f64,
};

/// One actual edge and its model-owned geometric parameterization.
enum IntrinsicCurve {
    /// Coincident normal endpoints still own one actual geometric point.
    Point(Point),
    /// An affine native or retained Chart edge, with its complete angular rate.
    Affine {
        source: [Point; 2],
        sampling: AffineSampling,
        angular_rate: ExactDyadic,
        /// Source-evaluation error before native-coordinate neighbor rounding.
        evaluation_error: ExactDyadic,
    },
    /// An original minor normal arc, not an endpoint geodesic replacement.
    Normal(NormalDistanceCurve),
}

/// Each affine carrier retains at most one chart. A literal only borrows it
/// for metric queries when the physical path matches; a Chart also samples it.
enum AffineSampling {
    Literal { metric_chart: Option<ChartEdge> },
    Chart(ChartEdge),
}

impl IntrinsicCurve {
    fn new(source: [Point; 2], domain: TopologyDomain, metric: &GeodesicMetric) -> Result<Self> {
        match domain {
            TopologyDomain::Spherical(frame) => Ok(NormalDistanceCurve::new(frame, source)?
                .map_or(Self::Point(source[0]), Self::Normal)),
            TopologyDomain::Cartesian => {
                if source[0].xy() == source[1].xy() {
                    return Ok(Self::Point(source[0]));
                }
                let longitude = ExactDyadic::from_f64(source[1].x)
                    .try_subtract(ExactDyadic::from_f64(source[0].x))?;
                let chart = ChartEdge::new(source[0], source[1], metric.frame)?;
                let query_chart = longitude
                    .cmp(&chart_delta(&chart)?)
                    .is_eq()
                    .then_some(chart);
                let longitude_scale = ExactDyadic::from_f64(source[0].x.abs())
                    .try_add(ExactDyadic::from_f64(source[1].x.abs()))?;
                let evaluation_error = angular_evaluation_error(
                    &longitude_scale,
                    source,
                    metric.frame.longitude().radians_per_unit(),
                    metric.frame.latitude_radians_per_unit(),
                )?;
                let angular_rate = angular_rate(
                    longitude,
                    source,
                    metric.frame.longitude().radians_per_unit(),
                    metric.frame.latitude_radians_per_unit(),
                )?;
                Ok(Self::Affine {
                    source,
                    sampling: AffineSampling::Literal {
                        metric_chart: query_chart,
                    },
                    angular_rate,
                    evaluation_error,
                })
            },
            TopologyDomain::Chart(frame) => {
                if frame.quotient_vertex(source[0].x, source[0].y)
                    == frame.quotient_vertex(source[1].x, source[1].y)
                {
                    return Ok(Self::Point(source[0]));
                }
                let retained = frame
                    .longitude()
                    .chart_connection(source[0].x, source[1].x)
                    .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?
                    .retained();
                let [start, end] = retained.endpoints();
                let longitude = ExactDyadic::from_f64(end.get())
                    .try_subtract(ExactDyadic::from_f64(start.get()))?
                    .try_add(
                        ExactDyadic::from_f64(frame.longitude().period())
                            .try_product(&ExactDyadic::from_i64(retained.periods()))?,
                    )?;
                let angular_rate = angular_rate(
                    longitude,
                    source,
                    frame.longitude().radians_per_unit(),
                    frame.latitude_radians_per_unit(),
                )?;
                let longitude_scale = ExactDyadic::from_f64(start.get().abs())
                    .try_add(ExactDyadic::from_f64(end.get().abs()))?
                    .try_add(
                        ExactDyadic::from_f64(frame.longitude().period())
                            .try_product(&ExactDyadic::from_i64(retained.periods()).abs())?,
                    )?;
                let evaluation_error = angular_evaluation_error(
                    &longitude_scale,
                    source,
                    frame.longitude().radians_per_unit(),
                    frame.latitude_radians_per_unit(),
                )?;
                Ok(Self::Affine {
                    source,
                    sampling: AffineSampling::Chart(ChartEdge::from_retained(
                        source[0], source[1], frame, retained,
                    )?),
                    angular_rate,
                    evaluation_error,
                })
            },
        }
    }

    const fn metric_chart(&self) -> Option<&ChartEdge> {
        match self {
            Self::Affine {
                sampling: AffineSampling::Chart(edge),
                ..
            } => Some(edge),
            Self::Affine {
                sampling: AffineSampling::Literal { metric_chart },
                ..
            } => metric_chart.as_ref(),
            Self::Point(_) | Self::Normal(_) => None,
        }
    }

    fn point(&self, parameter: f64) -> Result<Point> {
        match self {
            Self::Point(point) => Ok(*point),
            Self::Affine {
                source,
                sampling: AffineSampling::Chart(edge),
                ..
            } => edge.source_xy_at(*source, parameter),
            Self::Affine {
                source: [start, end],
                sampling: AffineSampling::Literal { .. },
                ..
            } => Ok(Point::new_raw_xy(
                interpolate_f64(start.x, end.x, parameter),
                interpolate_f64(start.y, end.y, parameter),
            )),
            Self::Normal(curve) => curve.point_at_parameter(parameter),
        }
    }

    fn affine_placement(&self, metric: &GeodesicMetric, point: Point) -> Result<f64> {
        let error = match self {
            Self::Affine {
                evaluation_error, ..
            } => metric_cover(metric, evaluation_error)?,
            Self::Point(_) | Self::Normal(_) => 0.0,
        };
        Ok((coordinate_allowance(metric, point)? + error).next_up())
    }
}

fn chart_delta(edge: &ChartEdge) -> Result<ExactDyadic> {
    let retained = edge.retained_displacement();
    let [start, end] = retained.endpoints();
    ExactDyadic::from_f64(end.get())
        .try_subtract(ExactDyadic::from_f64(start.get()))?
        .try_add(
            ExactDyadic::from_f64(edge.frame().longitude().period())
                .try_product(&ExactDyadic::from_i64(retained.periods()))?,
        )
}

fn angular_rate(
    longitude: ExactDyadic,
    source: [Point; 2],
    longitude_unit: f64,
    latitude_unit: f64,
) -> Result<ExactDyadic> {
    longitude
        .abs()
        .try_product(&ExactDyadic::from_f64(longitude_unit))?
        .try_add(
            ExactDyadic::from_f64(source[1].y)
                .try_subtract(ExactDyadic::from_f64(source[0].y))?
                .abs()
                .try_product(&ExactDyadic::from_f64(latitude_unit))?,
        )
}

fn angular_evaluation_error(
    longitude_scale: &ExactDyadic,
    source: [Point; 2],
    longitude_unit: f64,
    latitude_unit: f64,
) -> Result<ExactDyadic> {
    longitude_scale
        .try_product(&ExactDyadic::from_f64(longitude_unit))?
        .try_add(
            ExactDyadic::from_f64(source[0].y.abs())
                .try_add(ExactDyadic::from_f64(source[1].y.abs()))?
                .try_product(&ExactDyadic::from_f64(latitude_unit))?,
        )?
        .try_product(&ExactDyadic::from_f64(8.0 * f64::EPSILON))
}

/// A source-parameter patch on one actual output edge.
pub(super) struct IntrinsicPatch {
    curve: usize,
    interval: [f64; 2],
}

/// A complete ring boundary in its target Space and selected measuring surface.
pub(super) struct IntrinsicBoundary<'metric> {
    metric: &'metric GeodesicMetric,
    unit: geographiclib_rs::Geodesic,
    curves: Vec<IntrinsicCurve>,
}

/// Complete-edge bounds and an optional minimum proposal on an unchanged edge.
struct CurvePreparation {
    minimum: Option<(f64, Option<f64>)>,
    maximum: Option<f64>,
}

impl CurvePreparation {
    /// Retain the tighter of two independent distance upper bounds.
    fn tighten_maximum(&mut self, upper: f64) {
        self.maximum = Some(self.maximum.map_or(upper, |existing| existing.min(upper)));
    }
}

/// Preparation needed by the requested boundary objective.
#[derive(Clone, Copy)]
enum BoundaryPreparation {
    /// Retain the point-to-curve minimum needed by both-range and minimum work.
    Range,
    /// Bound each edge cheaply when only the maximum side is requested.
    MaximumSide,
}

/// One fixed objective and its borrowed-curve preparation, owned by the search.
struct PreparedBoundary<'metric> {
    metric: &'metric GeodesicMetric,
    unit: geographiclib_rs::Geodesic,
    curves: Vec<IntrinsicCurve>,
    prepared: Vec<CurvePreparation>,
}

impl<'metric> IntrinsicBoundary<'metric> {
    /// Bind admitted, closed output coordinates to their actual edge model.
    pub(super) fn new(
        points: &[Point],
        domain: TopologyDomain,
        metric: &'metric GeodesicMetric,
    ) -> Result<Self> {
        let curves = points
            .array_windows()
            .map(|&pair| IntrinsicCurve::new(pair, domain, metric))
            .collect::<Result<_>>()?;
        Ok(Self {
            metric,
            unit: geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f),
            curves,
        })
    }

    /// Continuous minimum and maximum distance to the same fixed disk center.
    ///
    /// All values and accuracy inputs use `metric`'s working metres. Frontier
    /// refinement has its own temporary work account; `publication`
    /// remains reserved against the caller's final-record budget.
    pub(super) fn distance_range(
        self,
        center: Point,
        absolute_error: Option<f64>,
        numerical_floor: f64,
        publication: usize,
        work: &ExpansionBudget,
    ) -> Result<(ClearanceBounds, ClearanceBounds)> {
        let mut target = CirclePointTarget {
            metric: self.metric,
            point: center,
        };
        work.check_additional(publication)?;
        let mut refinement = ExpansionBudget::for_input(work.operation(), "boundary refinement");
        let mut source = self.prepare(
            &mut target,
            absolute_error,
            BoundaryPreparation::Range,
            &mut refinement,
        )?;
        let accuracy = ClearanceAccuracy::new(absolute_error, numerical_floor);
        let (minimum_domain, maximum_domain) = source.prepared_bounds();
        let minimum = search_clearance(
            &mut source,
            &mut target,
            accuracy,
            minimum_domain,
            ClearanceGoal::Minimum,
            &mut refinement,
        )?;
        let maximum = search_clearance(
            &mut source,
            &mut target,
            accuracy,
            maximum_domain,
            ClearanceGoal::Maximum,
            &mut refinement,
        )?;
        Ok((minimum.bounds, maximum.bounds))
    }

    /// Decide one side of the complete boundary without optimizing the other.
    ///
    /// `threshold` is a finite nonnegative directed rounding of the retained
    /// radius. Complete bounds and the independent attained point stay separate;
    /// exhaustion or a straddling interval remains unresolved.
    pub(super) fn side_distance(
        self,
        center: Point,
        threshold: f64,
        policy: super::DiskPolicy,
        absolute_error: Option<f64>,
        numerical_floor: f64,
        publication: usize,
        work: &ExpansionBudget,
    ) -> Result<ClearanceResult<(), ()>> {
        let mut target = CirclePointTarget {
            metric: self.metric,
            point: center,
        };
        work.check_additional(publication)?;
        let mut refinement = ExpansionBudget::for_input(work.operation(), "boundary refinement");
        let (preparation, goal) = match policy {
            super::DiskPolicy::Inscribed => (
                BoundaryPreparation::MaximumSide,
                ClearanceGoal::Above(threshold),
            ),
            super::DiskPolicy::Enclosing => {
                (BoundaryPreparation::Range, ClearanceGoal::Within(threshold))
            },
        };
        let mut source = self.prepare(&mut target, absolute_error, preparation, &mut refinement)?;
        let (minimum, maximum) = source.prepared_bounds();
        let domain = match policy {
            super::DiskPolicy::Inscribed => maximum,
            super::DiskPolicy::Enclosing => minimum,
        };
        search_clearance(
            &mut source,
            &mut target,
            ClearanceAccuracy::new(absolute_error, numerical_floor),
            domain,
            goal,
            &mut refinement,
        )
    }

    fn prepare(
        self,
        target: &mut CirclePointTarget<'_>,
        error: Option<f64>,
        preparation: BoundaryPreparation,
        work: &mut ExpansionBudget,
    ) -> Result<PreparedBoundary<'metric>> {
        let mut scratch = PointEdgeScratch::default();
        let mut prepared = Vec::with_capacity(self.curves.len());
        for curve in &self.curves {
            let result = if matches!(preparation, BoundaryPreparation::MaximumSide) {
                None
            } else {
                match curve {
                    IntrinsicCurve::Normal(curve) => {
                        let section = NormalDistanceSection::original(curve, &self.unit)?;
                        Some(if let Some(error) = error {
                            point_normal_section_bounds::<false>(
                                &self.metric.geodesic,
                                target.point,
                                &section,
                                f64::INFINITY,
                                error,
                                self.metric.geodesic_numerical_policy(),
                                &mut scratch,
                            )?
                        } else {
                            point_normal_section_query(
                                &self.metric.geodesic,
                                target.point,
                                &section,
                                PointEdgeQuery::Minimum {
                                    cutoff: f64::INFINITY,
                                },
                                self.metric.geodesic_numerical_policy(),
                                &mut scratch,
                            )?
                        })
                    },
                    IntrinsicCurve::Point(_) | IntrinsicCurve::Affine { .. } => {
                        if let Some(edge) = curve.metric_chart() {
                            Some(self.metric.point_chart_query_with_accuracy::<false>(
                                target.point,
                                edge,
                                f64::INFINITY,
                                error,
                                &mut scratch,
                            )?)
                        } else {
                            None
                        }
                    },
                }
            };
            let minimum = if let Some(PointEdgeQueryResult::Minimum(minimum)) = result {
                if minimum.distance.is_finite() {
                    let point = curve.point(minimum.parameter)?;
                    let sample = target.evaluate(point, error, work)?;
                    let allowance = (sample.bounds.estimate - minimum.distance).abs()
                        + (sample.bounds.estimate - sample.bounds.lower).max(0.0)
                        + coordinate_allowance(self.metric, point)?;
                    Some((
                        (minimum.lower_bound - allowance).next_down().max(0.0),
                        Some(minimum.parameter),
                    ))
                } else {
                    None
                }
            } else {
                None
            };
            let maximum = if matches!(curve, IntrinsicCurve::Normal(_))
                && self.metric.spherical_radius().is_some()
            {
                let mut upper = 0.0_f64;
                for parameter in [0.0, 1.0] {
                    upper = upper.max(
                        target
                            .evaluate(curve.point(parameter)?, error, work)?
                            .bounds
                            .upper,
                    );
                }
                let half = ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2)
                    .try_product(&ExactDyadic::from_f64(self.metric.geodesic.a))?;
                (upper.is_finite() && ExactDyadic::from_f64(upper).cmp(&half).is_le())
                    .then_some(upper)
            } else {
                None
            };
            prepared.push(CurvePreparation { minimum, maximum });
        }
        let mut boundary = PreparedBoundary {
            metric: self.metric,
            unit: self.unit,
            curves: self.curves,
            prepared,
        };
        for index in 0..boundary.curves.len() {
            let patch = IntrinsicPatch {
                curve: index,
                interval: [0.0, 1.0],
            };
            let maximum_side = matches!(preparation, BoundaryPreparation::MaximumSide);
            if maximum_side && let Some(probe) = boundary.probe(&patch)? {
                let sample = target.evaluate(probe.center, error, work)?;
                let lower = (sample.bounds.lower - probe.radius).next_down().max(0.0);
                let prepared = boundary.preparation_mut(index);
                prepared.minimum = Some((lower, None));
                let upper = (sample.bounds.upper + probe.radius).next_up();
                if upper.is_finite() {
                    prepared.tighten_maximum(upper);
                }
            }
            if (maximum_side || boundary.preparation(index).maximum.is_none())
                && let Some((_, upper)) = boundary.distance_taylor_bounds(&patch, target.point)?
            {
                boundary.preparation_mut(index).tighten_maximum(upper);
            }
        }
        Ok(boundary)
    }
}

impl ClearanceSource<CirclePointTarget<'_>> for PreparedBoundary<'_> {
    type Patch = IntrinsicPatch;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        let mut patches = Vec::with_capacity(self.curves.len().saturating_mul(2));
        for (curve, prepared) in self.prepared.iter().enumerate() {
            patches.push(IntrinsicPatch {
                curve,
                interval: [0.0, 1.0],
            });
            if let Some((_, Some(parameter))) = prepared.minimum {
                patches.push(IntrinsicPatch {
                    curve,
                    interval: [parameter, parameter],
                });
            }
        }
        Ok(patches)
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<()>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        let seeds = self.prepared_seed_curves();
        for (index, curve) in self.curves.iter().enumerate() {
            if seeds.is_some_and(|seeds| !seeds.contains(&index)) {
                continue;
            }
            for parameter in [0.0, 1.0] {
                visit(ClearanceWitness {
                    point: curve.point(parameter)?,
                    locator: (),
                })?;
            }
        }
        Ok(())
    }

    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<()>>> {
        let curve = self.curve(patch);
        let [low, high] = patch.interval;
        let middle = low.midpoint(high);
        let (center, placement, radius) = match curve {
            IntrinsicCurve::Point(point) => (*point, 0.0, 0.0),
            IntrinsicCurve::Affine { angular_rate, .. } => {
                let center = curve.point(middle)?;
                let placement = curve.affine_placement(self.metric, center)?;
                let half_width = (middle - low).max(high - middle).next_up();
                let radius = metric_cover(
                    self.metric,
                    &angular_rate.try_product(&ExactDyadic::from_f64(half_width))?,
                )?;
                (center, placement, (radius + placement).next_up())
            },
            IntrinsicCurve::Normal(curve) => {
                let section = NormalDistanceSection::original(curve, &self.unit)?;
                let sample = section.physical_patch_sample(self.metric, patch.interval)?;
                (sample.center, sample.sample_error, sample.radius)
            },
        };
        Ok(Some(ClearanceProbe {
            center,
            selected: Some(()),
            witness_error: placement,
            radius,
        }))
    }

    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        let [low, high] = patch.interval;
        let middle = low.midpoint(high);
        Ok((middle > low && middle < high).then_some([
            IntrinsicPatch {
                curve: patch.curve,
                interval: [low, middle],
            },
            IntrinsicPatch {
                curve: patch.curve,
                interval: [middle, high],
            },
        ]))
    }

    fn patch_nonempty(&self, _: &Self::Patch) -> bool {
        // Every retained edge, including a constant one, has selected support.
        // This supplies no represented center or original-record qualification.
        true
    }

    fn additional_upper(
        &self,
        patch: &Self::Patch,
        target: &mut CirclePointTarget<'_>,
        _: Option<f64>,
    ) -> Result<Option<f64>> {
        let mut upper = self.preparation(patch.curve).maximum;
        if let Some((_, pole_upper)) = self.pole_bounds(patch, target.point)? {
            upper = Some(upper.map_or(pole_upper, |upper| upper.min(pole_upper)));
        }
        if let Some(edge) = self.curve(patch).metric_chart()
            && let Some(pole_upper) =
                self.metric
                    .chart_edge_pole_distance_upper_bound(edge, patch.interval, target.point)
        {
            upper = Some(upper.map_or(pole_upper, |upper| upper.min(pole_upper)));
        }
        if let Some((_, taylor)) = self.distance_taylor_bounds(patch, target.point)? {
            upper = Some(upper.map_or(taylor, |upper| upper.min(taylor)));
        }
        Ok(upper)
    }

    fn additional_lower(
        &self,
        patch: &Self::Patch,
        target: &mut CirclePointTarget<'_>,
        _: Option<f64>,
    ) -> Result<Option<f64>> {
        let mut lower = self
            .preparation(patch.curve)
            .minimum
            .map(|(lower, _)| lower);
        if let Some((pole_lower, _)) = self.pole_bounds(patch, target.point)? {
            lower = Some(lower.map_or(pole_lower, |lower| lower.max(pole_lower)));
        }
        if let Some((taylor, _)) = self.distance_taylor_bounds(patch, target.point)? {
            lower = Some(lower.map_or(taylor, |lower| lower.max(taylor)));
        }
        Ok(lower)
    }
}

impl PreparedBoundary<'_> {
    /// Original curve named by a clearance patch of this search.
    #[expect(
        clippy::indexing_slicing,
        reason = "patches are issued only for curves in this retained boundary"
    )]
    fn curve(&self, patch: &IntrinsicPatch) -> &IntrinsicCurve {
        &self.curves[patch.curve]
    }

    /// Whole-curve bounds in the same ordinal space as the retained curves.
    #[expect(
        clippy::indexing_slicing,
        reason = "each curve was enrolled with one aligned preparation"
    )]
    fn preparation(&self, curve: usize) -> &CurvePreparation {
        &self.prepared[curve]
    }

    /// Refine the already-enrolled preparation for an admitted original curve.
    #[expect(
        clippy::indexing_slicing,
        reason = "the second preparation pass enumerates the same original curve census"
    )]
    fn preparation_mut(&mut self, curve: usize) -> &mut CurvePreparation {
        &mut self.prepared[curve]
    }

    /// Combine independently prepared bounds over every actual boundary curve.
    ///
    /// A missing minimum or maximum contributes its ordinary unknown bound.
    /// The minimum's native proposal is not an attained source point here.
    fn prepared_bounds(&self) -> (ClearanceBounds, ClearanceBounds) {
        let (minimum, maximum) =
            self.prepared
                .iter()
                .fold((f64::INFINITY, 0.0_f64), |(minimum, maximum), prepared| {
                    (
                        minimum.min(prepared.minimum.map_or(0.0, |(lower, _)| lower)),
                        maximum.max(prepared.maximum.unwrap_or(f64::INFINITY)),
                    )
                });
        (
            ClearanceBounds {
                lower: minimum,
                upper: f64::INFINITY,
            },
            ClearanceBounds {
                lower: 0.0,
                upper: maximum,
            },
        )
    }

    /// Nominate endpoint seeds only when complete preparation bounds both goals.
    ///
    /// The minimum bound can come from an unqualified proposal or a complete
    /// cover. Endpoint seeds from its curve and the largest bounded curve
    /// initialize the search; their complete covers still remain.
    fn prepared_seed_curves(&self) -> Option<[usize; 2]> {
        let first = self.prepared.first()?;
        let (mut minimum, _) = first.minimum?;
        let mut maximum = first.maximum?;
        let mut seeds = [0, 0];
        for (index, prepared) in self.prepared.iter().enumerate().skip(1) {
            let (lower, _) = prepared.minimum?;
            let upper = prepared.maximum?;
            if lower < minimum {
                minimum = lower;
                seeds[0] = index;
            }
            if upper > maximum {
                maximum = upper;
                seeds[1] = index;
            }
        }
        Some(seeds)
    }

    /// The shared normal owner closes polar objectives analytically; no nested
    /// frontier or unaccounted optimization runs in these optional hooks.
    fn pole_bounds(&self, patch: &IntrinsicPatch, pole: Point) -> Result<Option<(f64, f64)>> {
        let IntrinsicCurve::Normal(curve) = self.curve(patch) else {
            return Ok(None);
        };
        NormalDistanceSection::original(curve, &self.unit)?.pole_distance_bounds(
            &self.metric.geodesic,
            patch.interval,
            pole,
        )
    }

    /// Quadratic distance bounds in the retained curve's own parameterization.
    ///
    /// Point inverse/differential evaluation is analytic work here; no inner
    /// optimizer or fresh refinement account is hidden in the hook. The minimum
    /// hook must tighten with this patch: the prepared whole-edge minimum may
    /// have stopped at its own, wider numerical accuracy target.
    fn distance_taylor_bounds(
        &self,
        patch: &IntrinsicPatch,
        target: Point,
    ) -> Result<Option<(f64, f64)>> {
        let curve = self.curve(patch);
        let Some((lower, _)) = self.preparation(patch.curve).minimum else {
            return Ok(None);
        };
        if lower <= 0.0 {
            return Ok(None);
        }
        // The Hessian owner declines every interval at or beyond this normal
        // radius. Do not sample its midpoint and derivative only to rediscover
        // that no Taylor bound is available.
        if crate::crs::normal_radius_lower_bound(&self.metric.geodesic)
            .is_none_or(|radius| lower >= radius)
        {
            return Ok(None);
        }
        let [low, high] = patch.interval;
        let middle = low.midpoint(high);
        let half = (middle - low).max(high - middle).next_up();
        let point = curve.point(middle)?;
        let (differential, bounds, placement) = match curve {
            IntrinsicCurve::Normal(curve) => {
                let section = NormalDistanceSection::original(curve, &self.unit)?;
                let (differential, bounds) =
                    section.differential_with_bounds(&self.metric.geodesic, middle)?;
                (
                    differential,
                    bounds,
                    section.physical_sample_error(self.metric, middle)?,
                )
            },
            IntrinsicCurve::Affine { .. } => {
                let Some(edge) = curve.metric_chart() else {
                    return Ok(None);
                };
                (
                    self.metric.chart_edge_differential(edge, middle),
                    self.metric.chart_edge_differential_bounds(edge),
                    curve.affine_placement(self.metric, point)?,
                )
            },
            IntrinsicCurve::Point(_) => return Ok(None),
        };
        let sample = self.metric.chart_point_distance_sample(
            point,
            target,
            differential.speed,
            differential.azimuth,
        )?;
        if !sample.distance.is_finite()
            || !sample.derivative.is_finite()
            || sample.distance < lower
            || !bounds.speed.is_finite()
            || !bounds.covariant_acceleration.is_finite()
        {
            return Ok(None);
        }
        // This analytic gradient uses the inverse backend, so retain its own
        // qualified error rather than importing the source-conditioned Sphere
        // point owner's narrower error into a different calculation.
        let allowance = self
            .metric
            .geodesic_numerical_policy()
            .evaluation_allowance(2.0);
        let upper = Interval::exact(sample.distance)
            .add(Interval::exact(allowance))
            .add(Interval::exact(placement))
            .add(Interval::exact(bounds.speed).mul(Interval::exact(half)))
            .upper();
        let hessian = self
            .metric
            .geodesic_distance_hessian_upper_bound(lower, upper);
        if !hessian.is_finite() {
            return Ok(None);
        }
        let speed = Interval::exact(bounds.speed);
        let second = Interval::exact(hessian)
            .mul(speed)
            .mul(speed)
            .add(Interval::exact(bounds.covariant_acceleration));
        let derivative_error = Interval::exact(64.0 * f64::EPSILON).mul(speed).add(
            Interval::exact(hessian)
                .mul(speed)
                .mul(Interval::exact(placement).add(Interval::exact(allowance))),
        );
        let variation = Interval::exact(sample.derivative.abs())
            .add(derivative_error)
            .mul(Interval::exact(half))
            .add(
                second
                    .mul(Interval::exact(0.5))
                    .mul(Interval::exact(half))
                    .mul(Interval::exact(half)),
            );
        let upper = Interval::exact(sample.distance)
            .add(Interval::exact(allowance))
            .add(Interval::exact(placement))
            .add(variation)
            .upper();
        // The scalar distance is one inverse evaluation, as in CirclePointTarget.
        // Its derivative keeps the separate, wider inverse/differential allowance
        // above. Do not import the inner minimizer's stopping gap as uncertainty
        // in an independently evaluated point distance.
        let lower = Interval::exact(sample.distance)
            .sub(Interval::exact(
                self.metric.geodesic_numerical_policy().backend_floor(),
            ))
            .sub(Interval::exact(placement))
            .sub(variation)
            .lower()
            .max(0.0);
        Ok(upper.is_finite().then_some((lower, upper)))
    }
}

/// Convert an angular L1 cover without narrowing before semimajor-axis scaling.
fn metric_cover(metric: &GeodesicMetric, angular: &ExactDyadic) -> Result<f64> {
    if angular.is_zero() {
        return Ok(0.0);
    }
    let numerator = angular.try_product(&ExactDyadic::from_f64(metric.geodesic.a))?;
    let denominator = ExactDyadic::from_f64((1.0 - metric.geodesic.f).next_down());
    Ok(ExactRational::new(numerator, denominator)?
        .round()?
        .next_up())
}

fn coordinate_allowance(metric: &GeodesicMetric, point: Point) -> Result<f64> {
    let neighbor = |value: f64| {
        if value >= 0.0 {
            value.next_down()
        } else {
            value.next_up()
        }
    };
    let longitude = ExactDyadic::from_f64(point.x)
        .try_subtract(ExactDyadic::from_f64(neighbor(point.x)))?
        .abs()
        .try_product(&ExactDyadic::from_f64(
            metric.frame.longitude().radians_per_unit(),
        ))?;
    let latitude = ExactDyadic::from_f64(point.y)
        .try_subtract(ExactDyadic::from_f64(neighbor(point.y)))?
        .abs()
        .try_product(&ExactDyadic::from_f64(
            metric.frame.latitude_radians_per_unit(),
        ))?;
    metric_cover(
        metric,
        &longitude
            .try_add(latitude)?
            .try_product(&ExactDyadic::from_f64(8.0))?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::clearance::counters;

    #[test]
    #[cfg_attr(miri, ignore = "native spherical metric construction")]
    fn side_queries_keep_complete_bounds_and_attained_violations_distinct() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let points = [
            Point::new_raw_xy(-10.0, -10.0),
            Point::new_raw_xy(10.0, -10.0),
            Point::new_raw_xy(10.0, 10.0),
            Point::new_raw_xy(-10.0, 10.0),
            Point::new_raw_xy(-10.0, -10.0),
        ];
        let center = Point::new_raw_xy(0.0, 0.0);
        let query = |policy, threshold| {
            IntrinsicBoundary::new(&points, TopologyDomain::Spherical(frame), &metric)
                .unwrap()
                .side_distance(
                    center,
                    threshold,
                    policy,
                    Some(1e-5),
                    1e-12,
                    points.len(),
                    &ExpansionBudget::new("buffer", "boundary side"),
                )
                .unwrap()
        };

        let outside = query(super::super::DiskPolicy::Inscribed, 0.05);
        assert!(
            outside
                .attained
                .as_ref()
                .is_some_and(|point| point.sample.bounds.lower > 0.05)
        );
        let contained = query(super::super::DiskPolicy::Inscribed, 0.4);
        assert!(contained.bounds.upper <= 0.4);
        assert!(
            contained.attained.is_none(),
            "a complete upper bound does not fabricate an attained point"
        );

        let too_small = query(super::super::DiskPolicy::Enclosing, 0.4);
        assert!(
            too_small
                .attained
                .as_ref()
                .is_some_and(|point| point.sample.bounds.upper < 0.4)
        );
        let enclosing = query(super::super::DiskPolicy::Enclosing, 0.05);
        assert!(enclosing.bounds.lower > 0.05);
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical metric construction")]
    fn maximum_side_finds_a_violation_between_safe_endpoints() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(0.0, 0.0);
        let points = [
            Point::new_raw_xy(120.0, 0.0),
            Point::new_raw_xy(-120.0, 0.0),
            Point::new_raw_xy(-120.0, 10.0),
            Point::new_raw_xy(120.0, 10.0),
            Point::new_raw_xy(120.0, 0.0),
        ];
        let threshold = 2.8;
        assert!(
            points
                .iter()
                .all(|&point| metric.segment_length(center, point) < threshold)
        );
        let result = IntrinsicBoundary::new(&points, TopologyDomain::Spherical(frame), &metric)
            .unwrap()
            .side_distance(
                center,
                threshold,
                super::super::DiskPolicy::Inscribed,
                Some(1e-5),
                1e-12,
                points.len(),
                &ExpansionBudget::new("buffer", "boundary side"),
            )
            .unwrap();
        assert!(
            result
                .attained
                .as_ref()
                .is_some_and(|point| point.sample.bounds.lower > threshold)
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical metric construction")]
    fn prepared_spherical_annulus_closes_before_revisiting_every_edge() {
        use geographiclib_rs::DirectGeodesic as _;

        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let center = Point::new_raw_xy(0.0, 0.0);
        let radius = 0.1_f64;
        let sides = 64_u32;
        let mut points = Vec::with_capacity(usize::try_from(sides).unwrap() + 1);
        for side in 0..sides {
            let heading = 360.0 * f64::from(side) / f64::from(sides);
            let (latitude, longitude): (f64, f64) =
                metric.geodesic.direct(0.0, 0.0, heading, radius);
            points.push(Point::new_raw_xy(longitude, latitude));
        }
        points.push(points[0]);
        // The side midpoint is the perpendicular foot on a great-circle chord.
        let expected_minimum =
            (radius.tan() * (std::f64::consts::PI / f64::from(sides)).cos()).atan();
        let boundary =
            IntrinsicBoundary::new(&points, TopologyDomain::Spherical(frame), &metric).unwrap();
        let work = ExpansionBudget::new("buffer", "prepared spherical annulus");
        counters::reset();
        counters::set_source_evaluation_limit(32);
        let result = boundary.distance_range(center, Some(1e-8), 1e-12, points.len(), &work);
        let probes = counters::source_evaluations();
        counters::reset();
        let (minimum, maximum) = result.unwrap();
        assert!(probes > 0);
        assert!(minimum.lower <= expected_minimum && expected_minimum <= minimum.upper);
        assert!(maximum.lower <= radius && radius <= maximum.upper);
        assert!(minimum.upper - minimum.lower <= 1e-8);
        assert!(maximum.upper - maximum.lower <= 1e-8);
    }

    #[test]
    #[cfg_attr(miri, ignore = "native ellipsoidal metric construction")]
    fn normal_annulus_uses_quadratic_bounds_on_the_measuring_ellipsoid() {
        use geographiclib_rs::DirectGeodesic as _;

        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 1.0 / 298.257_223_563, None)
                .unwrap();
        let center = Point::new_raw_xy(15.0, 30.0);
        let radius = 0.02;
        let sides = 128_u32;
        let mut points = Vec::with_capacity(usize::try_from(sides).unwrap() + 1);
        for side in 0..sides {
            let heading = 360.0 * f64::from(side) / f64::from(sides);
            let (latitude, longitude): (f64, f64) =
                metric.geodesic.direct(center.y, center.x, heading, radius);
            points.push(Point::new_raw_xy(longitude, latitude));
        }
        points.push(points[0]);
        let boundary =
            IntrinsicBoundary::new(&points, TopologyDomain::Spherical(frame), &metric).unwrap();
        let work = ExpansionBudget::new("buffer", "ellipsoidal normal annulus");
        counters::reset();
        counters::set_source_evaluation_limit(4096);
        let result = boundary.distance_range(center, Some(1e-6), 1e-12, points.len(), &work);
        let probes = counters::source_evaluations();
        counters::reset();
        let (minimum, maximum) = result.unwrap();
        assert!(probes > 0);
        assert!(minimum.upper - minimum.lower <= 1e-6);
        assert!(maximum.upper - maximum.lower <= 1e-6);
        assert!(maximum.lower <= radius && radius <= maximum.upper);
        // Independently form normal-circle midpoints from endpoint unit rays.
        // They are interior candidates, so the minimum cannot exceed any of
        // their distances and the maximum cannot fall below them.
        for pair in points.array_windows::<2>() {
            let normal = pair.map(|point| {
                let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
                let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
                [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
            });
            let [x, y, z] =
                std::array::from_fn::<_, 3, _>(|axis| normal[0][axis] + normal[1][axis]);
            let midpoint =
                Point::new_raw_xy(y.atan2(x).to_degrees(), z.atan2(x.hypot(y)).to_degrees());
            let distance = metric.segment_length(center, midpoint);
            assert!(minimum.lower <= distance);
            assert!(distance <= maximum.upper);
        }
    }

    #[rstest::rstest]
    #[case::literal(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "native ellipsoidal metric construction")]
    fn small_affine_annulus_refines_below_the_prepared_minimum_gap(#[case] domain: TopologyDomain) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 1.0 / 298.257_223_563, None)
                .unwrap();
        let points = [
            Point::new_raw_xy(-1e-4, -9e-5),
            Point::new_raw_xy(1e-4, -9e-5),
            Point::new_raw_xy(1e-4, 9e-5),
            Point::new_raw_xy(-1e-4, 9e-5),
            Point::new_raw_xy(-1e-4, -9e-5),
        ];
        let center = Point::new_raw_xy(0.0, 0.0);
        // Reflection symmetry puts the minimum at a north/south side midpoint,
        // and the maximum at a corner of this small equatorial affine box.
        let expected_minimum = metric.segment_length(center, Point::new_raw_xy(0.0, 9e-5));
        let expected_maximum = metric.segment_length(center, points[0]);
        let boundary = IntrinsicBoundary::new(&points, domain, &metric).unwrap();
        let work = ExpansionBudget::new("buffer", "intrinsic annulus");
        counters::reset();
        counters::set_source_evaluation_limit(512);
        let (minimum, maximum) = boundary
            .distance_range(
                center,
                Some(4e-11),
                metric.geodesic_numerical_policy().backend_floor(),
                points.len(),
                &work,
            )
            .unwrap();
        let probes = counters::source_evaluations();
        counters::reset();
        assert!(probes > 0);
        assert!(minimum.lower <= expected_minimum && expected_minimum <= minimum.upper);
        assert!(maximum.lower <= expected_maximum && expected_maximum <= maximum.upper);
        assert!(minimum.upper - minimum.lower <= 4e-11);
        assert!(maximum.upper - maximum.lower <= 4e-11);
    }
}
