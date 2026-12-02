//! Physical point-to-source-curve minimum and threshold queries.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use geographiclib_rs::Geodesic;

use super::chart_edge::ChartEdge;
use super::ellipsoid_metric::inverse_distance_azimuths;
use crate::error::Result;
use crate::geographic::lonlat::invalid_lonlat_error;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geographic::{GeodeticPole, GeographicFrame, NormalArc};
#[cfg(test)]
use crate::geometry::GeodesicMetric as _;
use crate::geometry::interval::{Interval as CertifiedInterval, PI_LOWER, PI_UPPER};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{
    GeodesicNumericalPolicy, Point, PointEdgeMinimum, PointEdgeQuery, PointEdgeQueryResult,
    PointEdgeSampleOrigin, SourceCurveDifferential, SourceCurveDifferentialBounds,
};

const MAX_POINT_EDGE_MINIMUM_EVALUATIONS: usize = 128;
pub(crate) const EVALUATION_SAFETY_CEILING: usize = 0x4000;
// Midpoint depth supplies a threshold work scale; safeguarded secant steps
// and previously resolved branches can exhaust the allowance before parameter
// resolution.
const BINARY64_MIDPOINT_DEPTH_SCALE: usize =
    f64::MIN_EXP.unsigned_abs() as usize + f64::MANTISSA_DIGITS as usize + 1;

#[derive(Default)]
pub(crate) struct PointEdgeScratch {
    frontier: BinaryHeap<EdgeInterval>,
    sequence: u64,
}

#[cfg(test)]
pub(crate) mod test_counters {
    use std::cell::Cell;

    thread_local! {
        static SAMPLES: Cell<u64> = const { Cell::new(0) };
        static SAMPLE_LIMIT: Cell<Option<u64>> = const { Cell::new(None) };
    }

    pub(crate) fn reset() {
        SAMPLES.set(0);
        SAMPLE_LIMIT.set(None);
    }

    pub(crate) fn set_sample_limit(limit: u64) {
        SAMPLE_LIMIT.set(Some(limit));
    }

    pub(crate) fn sampled() -> bool {
        let samples = SAMPLES.get().saturating_add(1);
        SAMPLES.set(samples);
        SAMPLE_LIMIT.get().is_none_or(|limit| samples <= limit)
    }

    pub(crate) fn samples() -> u64 {
        SAMPLES.get()
    }
}

impl PointEdgeScratch {
    pub(crate) const fn new() -> Self {
        Self {
            frontier: BinaryHeap::new(),
            sequence: 0,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.frontier.clear();
        self.sequence = 0;
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.frontier
            .capacity()
            .saturating_mul(std::mem::size_of::<EdgeInterval>())
    }
}

#[derive(Clone, Copy, Debug)]
struct EdgeInterval {
    lower_bound: f64,
    sequence: u64,
    t0: f64,
    d0: f64,
    g0: f64,
    t1: f64,
    d1: f64,
    g1: f64,
}

impl PartialEq for EdgeInterval {
    fn eq(&self, other: &Self) -> bool {
        self.lower_bound.total_cmp(&other.lower_bound) == Ordering::Equal
            && self.sequence == other.sequence
    }
}

impl Eq for EdgeInterval {}

impl PartialOrd for EdgeInterval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for EdgeInterval {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .lower_bound
            .total_cmp(&self.lower_bound)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

pub(crate) fn point_edge_query(
    geodesic: &Geodesic,
    frame: GeographicFrame,
    point: Point,
    edge: &ChartEdge,
    envelope_lower: f64,
    query: PointEdgeQuery,
    policy: GeodesicNumericalPolicy,
    scratch: &mut PointEdgeScratch,
) -> Result<PointEdgeQueryResult> {
    let source = DirectChartEdge(edge);
    point_curve_query(
        geodesic,
        frame,
        point,
        &source,
        envelope_lower,
        query,
        policy,
        None,
        scratch,
    )
}

impl super::GeodesicMetric {
    /// Search a selected parameter window of the original retained Chart edge.
    ///
    /// Reparameterization keeps the original curve's positions and differential
    /// bounds; rounded selected endpoints do not define a replacement edge.
    /// `None` uses the ordinary point-query policy; a supplied target is finite
    /// and nonnegative, including zero for highest practical accuracy.
    pub(crate) fn point_chart_section_query_with_accuracy<const WITNESS: bool>(
        &self,
        point: Point,
        edge: &ChartEdge,
        interval: [f64; 2],
        absolute_error: Option<f64>,
        scratch: &mut PointEdgeScratch,
    ) -> Result<PointEdgeQueryResult> {
        point_curve_query(
            &self.geodesic,
            self.frame,
            point,
            &ChartDistanceSection {
                edge,
                start: interval[0],
                end: interval[1],
                extent: interval[1] - interval[0],
            },
            0.0,
            if WITNESS {
                PointEdgeQuery::Nearest {
                    cutoff: f64::INFINITY,
                }
            } else {
                PointEdgeQuery::Minimum {
                    cutoff: f64::INFINITY,
                }
            },
            GeodesicNumericalPolicy::new(self.geodesic.a),
            absolute_error,
            scratch,
        )
    }

    /// Use the shared original-curve optimizer with a physical accuracy target.
    ///
    /// The returned lower bound remains meaningful if the target cannot be met;
    /// callers compose every candidate's bound before claiming whole-support
    /// accuracy. This changes neither source interpretation nor witness ranking.
    /// `None` uses the ordinary point-query policy, never an infinite tolerance.
    pub(crate) fn point_chart_query_with_accuracy<const WITNESS: bool>(
        &self,
        point: Point,
        edge: &ChartEdge,
        cutoff: f64,
        absolute_error: Option<f64>,
        scratch: &mut PointEdgeScratch,
    ) -> Result<PointEdgeQueryResult> {
        point_curve_query(
            &self.geodesic,
            self.frame,
            point,
            edge,
            0.0,
            if WITNESS {
                PointEdgeQuery::Nearest { cutoff }
            } else {
                PointEdgeQuery::Minimum { cutoff }
            },
            GeodesicNumericalPolicy::new(self.geodesic.a),
            absolute_error,
            scratch,
        )
    }
}

/// Qualification of source-native sampling for a curve.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NativeSampling {
    /// Only a general numerical allowance covers the whole curve.
    Numerical,
    /// Native positions form an affine source-coordinate segment.
    ExactAffine,
    /// Original Normal samples carry a source-local displacement bound.
    SourceLocal,
}

/// Operations needed by the shared physical point-to-source-curve search.
///
/// Bounds apply to physical speed and covariant acceleration over the entire
/// original parameter interval. A projection is an optional search proposal,
/// not a witness or an assertion that the proposal is nearest.
trait DistanceCurve {
    /// Degree/Greenwich position defining the distance and azimuth reference frame.
    fn position(&self, parameter: f64) -> Result<Point>;
    /// Original-frame position when the curve can retain it before conversion.
    fn native_position(&self, _parameter: f64) -> Result<Option<Point>> {
        Ok(None)
    }
    /// Original native position before coordinate rounding, when available.
    fn exact_native_position(
        &self,
        _parameter: f64,
    ) -> Result<Option<[crate::geometry::ExactDyadic; 2]>> {
        Ok(None)
    }
    /// Qualification of the positions supplied by `exact_native_position`.
    fn native_sampling(&self) -> NativeSampling {
        NativeSampling::Numerical
    }
    /// Source-model membership, or `None` when the source cannot settle it.
    fn native_membership(&self, _point: Point) -> Result<Option<bool>> {
        Ok(None)
    }
    /// Uniform physical displacement introduced by the source sampler.
    fn sampling_displacement(&self, _geodesic: &Geodesic) -> Result<f64> {
        Ok(0.0)
    }
    /// Numerical supporting-circle distance; the caller subtracts global
    /// backend and positioning allowances. Zero declines this optional bound.
    fn coarse_spherical_lower(&self, _point: Point, _radius: f64) -> f64 {
        0.0
    }
    /// Physical parameter velocity, with azimuth in `position(parameter)`'s frame.
    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential>;
    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds>;
    fn projection(&self, point: Point) -> Result<Option<f64>>;
    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole;
    fn pole_endpoint_minimum(&self) -> bool;
    /// Whether the whole source interval is physically one point.
    fn is_stationary(&self) -> bool {
        false
    }
}

/// Affine reparameterization of an original Chart curve, without endpoint refits.
struct ChartDistanceSection<'a> {
    edge: &'a ChartEdge,
    start: f64,
    end: f64,
    extent: f64,
}

impl DistanceCurve for ChartDistanceSection<'_> {
    fn native_sampling(&self) -> NativeSampling {
        NativeSampling::ExactAffine
    }
    fn position(&self, parameter: f64) -> Result<Point> {
        self.edge.position(self.start + self.extent * parameter)
    }

    fn native_position(&self, parameter: f64) -> Result<Option<Point>> {
        Ok(Some(
            self.edge
                .chart_position(self.start + self.extent * parameter)?,
        ))
    }

    fn exact_native_position(
        &self,
        parameter: f64,
    ) -> Result<Option<[crate::geometry::ExactDyadic; 2]>> {
        let start = crate::geometry::ExactDyadic::from_f64(self.start);
        let extent =
            crate::geometry::ExactDyadic::from_f64(self.end).try_subtract(start.clone())?;
        let parameter = start
            .try_add(extent.try_product(&crate::geometry::ExactDyadic::from_f64(parameter))?)?;
        self.edge.exact_chart_position(&parameter).map(Some)
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        let source_parameter = self.start + self.extent * parameter;
        let mut differential = DistanceCurve::differential(self.edge, source_parameter, geodesic)?;
        if geodesic.f == 0.0
            && self.extent > 0.0
            && (!differential.speed.is_finite()
                || (differential.speed > 0.0 && differential.speed * self.extent == 0.0))
        {
            return self.edge.conditioned_spherical_differential(
                source_parameter,
                geodesic,
                self.extent,
            );
        }
        differential.speed *= self.extent;
        Ok(differential)
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        let mut bounds = DistanceCurve::bounds(self.edge, geodesic)?;
        if geodesic.f == 0.0
            && (!bounds.speed.is_finite() || !bounds.covariant_acceleration.is_finite())
        {
            let extent = CertifiedInterval::exact(self.end)
                .sub(CertifiedInterval::exact(self.start))
                .upper();
            return self.edge.conditioned_spherical_bounds(geodesic, extent);
        }
        let extent = CertifiedInterval::exact(self.end).sub(CertifiedInterval::exact(self.start));
        bounds.speed = CertifiedInterval::exact(bounds.speed).mul(extent).upper();
        bounds.covariant_acceleration = CertifiedInterval::exact(bounds.covariant_acceleration)
            .mul(extent)
            .mul(extent)
            .upper();
        Ok(bounds)
    }

    fn projection(&self, point: Point) -> Result<Option<f64>> {
        Ok(self.edge.projection(point)?.map(|parameter| {
            if self.extent > 0.0 {
                ((parameter - self.start) / self.extent).clamp(0.0, 1.0)
            } else {
                0.0
            }
        }))
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        self.edge.witness_role(self.start + self.extent * parameter)
    }

    fn pole_endpoint_minimum(&self) -> bool {
        true
    }

    fn is_stationary(&self) -> bool {
        self.extent.to_bits() == 0.0_f64.to_bits() || self.edge.is_degenerate()
    }
}

impl DistanceCurve for ChartEdge {
    fn native_sampling(&self) -> NativeSampling {
        NativeSampling::ExactAffine
    }
    fn position(&self, parameter: f64) -> Result<Point> {
        self.geodetic_position(parameter)
    }

    fn native_position(&self, parameter: f64) -> Result<Option<Point>> {
        self.chart_position(parameter).map(Some)
    }

    fn exact_native_position(
        &self,
        parameter: f64,
    ) -> Result<Option<[crate::geometry::ExactDyadic; 2]>> {
        self.exact_chart_position(&crate::geometry::ExactDyadic::from_f64(parameter))
            .map(Some)
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        let value = self.derivatives(parameter, geodesic);
        if geodesic.f == 0.0
            && !self.is_degenerate()
            && self.needs_conditioned_spherical_differential()
        {
            return self.conditioned_spherical_differential(parameter, geodesic, 1.0);
        }
        Ok(SourceCurveDifferential {
            speed: value.speed,
            azimuth: value.azimuth,
        })
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        if geodesic.f == 0.0 && self.needs_conditioned_spherical_differential() {
            return self.conditioned_spherical_bounds(geodesic, 1.0);
        }
        Ok(self.differential_bounds(geodesic))
    }

    fn projection(&self, point: Point) -> Result<Option<f64>> {
        self.projection_parameter(point).map(Some)
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        Self::witness_role(self, parameter)
    }

    fn pole_endpoint_minimum(&self) -> bool {
        true
    }

    fn is_stationary(&self) -> bool {
        self.is_degenerate()
    }
}

/// A directly supplied Chart edge, rather than a projected selected section.
///
/// Its retained curve is the operation's source, so its exact native
/// parameterization can decide zero-threshold membership.
struct DirectChartEdge<'a>(&'a ChartEdge);

/// Compare an admitted point with an exact native site on the geographic quotient.
fn matches_native_site(
    frame: GeographicFrame,
    point: Point,
    [longitude, endpoint_latitude]: [crate::geometry::ExactDyadic; 2],
) -> Result<bool> {
    use crate::geometry::{ExactDyadic, ExactRational};

    let latitude = crate::geographic::Latitude::from_admitted(frame, point.y).get();
    if endpoint_latitude
        .cmp(&ExactDyadic::from_f64(latitude))
        .is_ne()
    {
        return Ok(false);
    }
    if crate::geometry::same_topological_coordinate(latitude.abs(), frame.pole().abs()) {
        return Ok(true);
    }
    let displacement =
        ExactRational::from_f64(point.x).try_subtract(&ExactRational::from_dyadic(longitude))?;
    let (residual, _) = split_rational_native_site_with_work(
        &displacement,
        frame.longitude().period(),
        frame.longitude().half_period(),
        &mut crate::work::Unmetered,
    )?;
    Ok(residual.is_zero())
}

impl DistanceCurve for DirectChartEdge<'_> {
    fn native_sampling(&self) -> NativeSampling {
        NativeSampling::ExactAffine
    }
    fn position(&self, parameter: f64) -> Result<Point> {
        DistanceCurve::position(self.0, parameter)
    }

    fn native_position(&self, parameter: f64) -> Result<Option<Point>> {
        DistanceCurve::native_position(self.0, parameter)
    }

    fn exact_native_position(
        &self,
        parameter: f64,
    ) -> Result<Option<[crate::geometry::ExactDyadic; 2]>> {
        DistanceCurve::exact_native_position(self.0, parameter)
    }

    fn native_membership(&self, point: Point) -> Result<Option<bool>> {
        use crate::geometry::{ExactDyadic, ExactRational};

        if self.0.excludes_native_latitude(point) {
            return Ok(Some(false));
        }
        let frame = self.0.frame();
        let start = self.0.exact_chart_position(&ExactDyadic::zero())?;
        let end = self.0.exact_chart_position(&ExactDyadic::one())?;
        for endpoint in [&start, &end] {
            if matches_native_site(frame, point, (*endpoint).clone())? {
                return Ok(Some(true));
            }
        }
        let latitude = crate::geographic::Latitude::from_admitted(frame, point.y).get();
        let numerator = ExactDyadic::from_f64(latitude).try_subtract(start[1].clone())?;
        let denominator = end[1].clone().try_subtract(start[1].clone())?;
        if denominator.is_zero() {
            if !numerator.is_zero() {
                return Ok(Some(false));
            }
            let start_longitude = ExactRational::from_dyadic(start[0].clone());
            let span = ExactRational::from_dyadic(end[0].clone()).try_subtract(&start_longitude)?;
            let displacement = ExactRational::from_f64(point.x).try_subtract(&start_longitude)?;
            let (residual, _) = split_rational_native_site_with_work(
                &displacement,
                frame.longitude().period(),
                frame.longitude().half_period(),
                &mut crate::work::Unmetered,
            )?;
            let zero = ExactRational::zero();
            let period = ExactRational::from_f64(frame.longitude().period());
            let negative = span.try_cmp(&zero)?.is_lt();
            let candidate = if negative && residual.try_cmp(&zero)?.is_gt() {
                residual.try_subtract(&period)?
            } else if !negative && residual.try_cmp(&zero)?.is_lt() {
                residual.try_add(&period)?
            } else {
                residual.into_owned()
            };
            return if negative {
                Ok(Some(
                    !candidate.try_cmp(&span)?.is_lt() && !candidate.try_cmp(&zero)?.is_gt(),
                ))
            } else {
                Ok(Some(
                    !candidate.try_cmp(&zero)?.is_lt() && !candidate.try_cmp(&span)?.is_gt(),
                ))
            };
        }
        let parameter = ExactRational::new(numerator, denominator)?;
        if parameter.try_cmp(&ExactRational::zero())?.is_lt()
            || parameter.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(Some(false));
        }
        if crate::geometry::same_topological_coordinate(latitude.abs(), frame.pole().abs()) {
            return Ok(Some(true));
        }
        let longitude_delta = end[0].clone().try_subtract(start[0].clone())?;
        let longitude = ExactRational::from_dyadic(start[0].clone())
            .try_add(&ExactRational::from_dyadic(longitude_delta).try_product(&parameter)?)?;
        let displacement = ExactRational::from_f64(point.x).try_subtract(&longitude)?;
        let (residual, _) = split_rational_native_site_with_work(
            &displacement,
            frame.longitude().period(),
            frame.longitude().half_period(),
            &mut crate::work::Unmetered,
        )?;
        Ok(Some(residual.is_zero()))
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        DistanceCurve::differential(self.0, parameter, geodesic)
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        DistanceCurve::bounds(self.0, geodesic)
    }

    fn projection(&self, point: Point) -> Result<Option<f64>> {
        DistanceCurve::projection(self.0, point)
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        DistanceCurve::witness_role(self.0, parameter)
    }

    fn pole_endpoint_minimum(&self) -> bool {
        DistanceCurve::pole_endpoint_minimum(self.0)
    }

    fn is_stationary(&self) -> bool {
        self.0.is_degenerate()
    }
}

/// Geometry-only sample of a caller-bounded original-carrier continuation.
///
/// No field parameter, source endpoint receipt or ordinate qualification is
/// supplied outside the original arc.
pub(crate) struct NormalContinuationSample {
    /// Native XY and angular evaluator/publication displacement.
    pub(crate) sample: crate::geographic::NormalArcSample,
    /// Unit physical east/north in the published point's longitude gauge.
    pub(crate) tangent: [f64; 2],
    /// Source speed per original spherical radian, divided by selected semi-major axis.
    pub(crate) speed_per_axis: f64,
    /// Signed geodesic curvature times that axis; positive turns physically left.
    ///
    /// This is a numerical value, retained before narrowing so the caller can
    /// combine it with a normalized reduced length without losing its scale.
    pub(crate) curvature_times_axis: crate::geometry::ExactRational,
}

/// An admitted minor normal arc evaluated on the measuring spheroid.
pub(crate) struct NormalDistanceCurve {
    arc: crate::geographic::NormalArc,
    frame: GeographicFrame,
    source: [Point; 2],
    /// Short-arc evaluator/publication bound, before surface scaling. The
    /// ordinary arc carries no storage for the sparse exact-local payload.
    local_error_angle: Option<Box<crate::geometry::ExactRational>>,
}

impl NormalDistanceCurve {
    /// Admit an original directed edge once for repeated physical queries.
    /// Coincident endpoints return `None`; the caller can query that point.
    pub(crate) fn new(frame: GeographicFrame, source: [Point; 2]) -> Result<Option<Self>> {
        let Some(arc) = crate::geographic::NormalArc::from_admitted(frame, &source)? else {
            return Ok(None);
        };
        let local_error_angle = arc.local_error_bound(frame, source)?.map(Box::new);
        Ok(Some(Self {
            arc,
            frame,
            source,
            local_error_angle,
        }))
    }

    /// Original records used for endpoint and source-ordinate resolution.
    pub(crate) const fn source(&self) -> &[Point; 2] {
        &self.source
    }

    /// Return original endpoints when a selected incidence retains the whole arc.
    /// Native endpoint images may coincide without making the source constant.
    pub(crate) const fn whole_selected_source(
        &self,
        endpoints: [NormalSectionEndpoint; 2],
        eligibility: [f64; 2],
    ) -> Option<[Point; 2]> {
        if eligibility[0].to_bits() != 0.0_f64.to_bits()
            || eligibility[1].to_bits() != 1.0_f64.to_bits()
        {
            return None;
        }
        match endpoints {
            [
                NormalSectionEndpoint::Known {
                    parameter: first, ..
                },
                NormalSectionEndpoint::Known {
                    parameter: last, ..
                },
            ] if first.to_bits() == 0.0_f64.to_bits() && last.to_bits() == 1.0_f64.to_bits() => {
                Some(self.source)
            },
            _ => None,
        }
    }

    /// Original admitted normal arc used by the witness query.
    pub(crate) const fn arc(&self) -> &crate::geographic::NormalArc {
        &self.arc
    }

    /// Transfer the original arc after the metric search no longer needs its bounds.
    pub(crate) fn into_arc(self) -> crate::geographic::NormalArc {
        self.arc
    }

    /// Spherical perpendicular foot with an original parameter before publication.
    ///
    /// Absence leaves an endpoint or nonunique projection to the caller. This
    /// measures the original whole arc, independently of selected-section scope.
    #[cfg(test)]
    pub(crate) fn spherical_foot(
        &self,
        radius: crate::crs::SphereRadius,
        probe: Point,
    ) -> Result<Option<(f64, crate::geographic::NormalArcPoint)>> {
        use crate::geometry::ExactRational;

        let Some(projection) = self
            .arc
            .spherical_projection(self.frame, self.source, probe)?
        else {
            return Ok(None);
        };
        let distance = spherical_projected_distance(radius, projection.distance_components())?;
        Ok(projection
            .publish_in_interval(self.frame, self.source, [
                ExactRational::zero(),
                ExactRational::one(),
            ])?
            .map(|point| (distance, point)))
    }

    /// Evaluate a witness at an original angular parameter in `[0, 1]`.
    ///
    /// Endpoints retain their complete original records. An interior point
    /// contains XY only; Z/M must be resolved from `source` at this parameter.
    #[expect(
        clippy::float_cmp,
        reason = "the optimizer's exact endpoint parameters retain literal source records"
    )]
    pub(crate) fn point_at_parameter(&self, parameter: f64) -> Result<Point> {
        debug_assert!((0.0..=1.0).contains(&parameter));
        if parameter == 0.0 {
            Ok(self.source[0])
        } else if parameter == 1.0 {
            Ok(self.source[1])
        } else {
            self.arc
                .point_at_parameter(self.frame, self.source, parameter)
        }
    }

    /// Publish an exact original angular fraction without displacement accounting.
    /// Original endpoints retain their full records; interior positions are XY.
    pub(crate) fn source_point(&self, parameter: &crate::geometry::ExactDyadic) -> Result<Point> {
        self.source_endpoint(parameter).map_or_else(
            || {
                self.arc
                    .point_at_source_parameter(self.frame, self.source, parameter)
            },
            Ok,
        )
    }

    fn source_endpoint(&self, parameter: &crate::geometry::ExactDyadic) -> Option<Point> {
        if parameter.is_zero() {
            Some(self.source[0])
        } else if parameter.cmp(&crate::geometry::ExactDyadic::one()).is_eq() {
            Some(self.source[1])
        } else {
            None
        }
    }

    /// Forward native-frame sample with evaluator and publication displacement.
    /// Endpoints keep their original records. Interior phases retain the original
    /// parameter and use a local or general allowance as their footprint requires.
    pub(crate) fn sample_at_source_parameter(
        &self,
        parameter: &crate::geometry::ExactDyadic,
    ) -> Result<crate::geographic::NormalArcSample> {
        use crate::geometry::ExactRational;
        if let Some(point) = self.source_endpoint(parameter) {
            return Ok(crate::geographic::NormalArcSample {
                point,
                approximation_angle: ExactRational::zero(),
                publication_angle: ExactRational::zero(),
            });
        }
        self.arc.source_sample(self.frame, self.source, parameter)
    }

    /// Sample signed angular continuation from an actual original endpoint.
    ///
    /// `angle` is radians in the original forward orientation. Negative angles
    /// at the start continue before it; positive angles at the end continue
    /// beyond it. `from_end` selects that original endpoint. The caller admits
    /// its local interval within `[-pi/2, pi/2]` and owns contact/focal checks.
    ///
    /// Positioning retains the angular displacement before native publication;
    /// no displacement/original-extent ratio is narrowed. The selected surface's
    /// flattening supplies unit physical direction before radius or speed
    /// scaling. Zero displacement retains endpoint XY and its pole gauge, but
    /// every returned point is geometry-only, with no Z/M or field parameter.
    /// Speed per original spherical radian is divided by the selected axis;
    /// signed curvature is multiplied by it, with positive turning physically
    /// left of the original forward tangent. Neither quantity uses source extent.
    pub(crate) fn sample_continuation(
        &self,
        metric: &crate::crs::GeodesicMetric,
        from_end: bool,
        angle: &crate::geometry::ExactDyadic,
    ) -> Result<crate::crs::NormalContinuationSample> {
        let continuation = crate::geographic::NormalArcContinuation::from_endpoint(
            self.frame,
            self.source,
            from_end,
            angle,
        )?;
        let point = self
            .frame
            .to_geodesic_point(continuation.sample.point)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let (speed_per_axis, azimuth, curvature_times_axis) =
            super::normal_length::normal_continuation_unit_kinematics(
                &continuation,
                metric.geodesic.f,
                point.x.to_radians(),
            )?;
        let tangent = azimuth.sin_cos().into();
        Ok(NormalContinuationSample {
            sample: continuation.sample,
            tangent,
            speed_per_axis,
            curvature_times_axis,
        })
    }
}

impl DistanceCurve for NormalDistanceCurve {
    fn native_sampling(&self) -> NativeSampling {
        if self.local_error_angle.is_some() {
            NativeSampling::SourceLocal
        } else {
            NativeSampling::Numerical
        }
    }

    fn sampling_displacement(&self, geodesic: &Geodesic) -> Result<f64> {
        normal_sampler_displacement(geodesic, self.local_error_angle.as_deref())
    }

    fn coarse_spherical_lower(&self, point: Point, radius: f64) -> f64 {
        if self.native_sampling() != NativeSampling::Numerical {
            return 0.0;
        }
        let (normal, tangent) = self.arc.differential(0.0);
        spherical_plane_distance(point, radius, normal, tangent)
    }

    fn native_membership(&self, point: Point) -> Result<Option<bool>> {
        for source in self.source {
            let latitude = crate::geographic::Latitude::from_admitted(self.frame, source.y).get();
            let coordinates = [source.x, latitude].map(crate::geometry::ExactDyadic::from_f64);
            if matches_native_site(self.frame, point, coordinates)? {
                return Ok(Some(true));
            }
        }
        match crate::geographic::NormalArc::axis_position(self.frame, self.source, point)? {
            crate::geographic::NormalAxisPosition::Parameter(_) => Ok(Some(true)),
            crate::geographic::NormalAxisPosition::Outside => Ok(Some(false)),
            crate::geographic::NormalAxisPosition::Unsupported => Ok(None),
        }
    }

    fn position(&self, parameter: f64) -> Result<Point> {
        let point = self.point_at_parameter(parameter)?;
        Ok(self
            .frame
            .to_geodesic_point(point)
            .expect("normal-arc evaluation retains the admitted geographic frame"))
    }

    fn native_position(&self, parameter: f64) -> Result<Option<Point>> {
        self.point_at_parameter(parameter).map(Some)
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        let point = self.position(parameter)?;
        super::normal_length::normal_arc_differential_in_frame(
            &self.arc,
            geodesic,
            parameter,
            point.x.to_radians(),
        )
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        scaled_normal_curve_bounds(geodesic, self.arc.angle())
    }

    fn projection(&self, _point: Point) -> Result<Option<f64>> {
        Ok(None)
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        if parameter > 0.0 && parameter < 1.0 {
            crate::geometry::WitnessRole::Interior
        } else {
            crate::geometry::WitnessRole::Point
        }
    }

    fn pole_endpoint_minimum(&self) -> bool {
        false
    }
}

/// One selected node's position on an original normal curve.
///
/// Known parameters are original or retained-conditioning values. A native
/// node ray is an unqualified projection onto the original curve; its node ID
/// remains distinct even when two global parameter estimates would coincide.
#[derive(Clone, Copy)]
pub(crate) enum NormalSectionEndpoint {
    /// An original endpoint or retained conditioning parameter.
    Known {
        /// Canonical selected-complex node identity.
        node: u32,
        /// Original angular source parameter.
        parameter: f64,
    },
    /// A canonical node whose inverse on the original source is unqualified.
    Projected {
        /// Canonical selected-complex node identity.
        node: u32,
        /// Native encoded normal direction at that node.
        ray: [f64; 3],
    },
}

impl NormalSectionEndpoint {
    /// Canonical selected node, independent of inverse qualification.
    pub(crate) const fn node(self) -> u32 {
        match self {
            Self::Known { node, .. } | Self::Projected { node, .. } => node,
        }
    }
}

/// Original-curve position of a selected-section witness.
pub(crate) enum NormalSourcePosition {
    /// A node with a retained original angular parameter.
    RetainedNode(u32),
    /// A selected node whose inverse source parameter is unqualified.
    ProjectedNode(u32),
    /// A numerical interior position with an unqualified inverse parameter.
    ProjectedInterior,
}

/// Actual geometric attainment, independent of an original-parameter inverse.
#[derive(Clone)]
pub(crate) enum NormalSectionAttainment {
    /// The section evaluator used its owned first endpoint.
    Start,
    /// The section evaluator used its owned last endpoint.
    End,
    /// Positive endpoint weights retained before division by the section extent.
    Interior(NormalInteriorWeights),
}

/// Settled distance evidence for a query on a spherical section.
pub(crate) struct SphericalSectionDistance {
    /// Distance at the evaluator's attained section position, in radius units.
    pub(crate) distance: f64,
    /// A lower bound, which can come from the supporting great circle alone.
    pub(crate) lower: f64,
    /// Local parameter and geometric attainment, only for witness queries.
    pub(crate) witness: Option<(f64, NormalSectionAttainment)>,
}

/// Two positive numerical weights locating an interior point on its native carrier.
#[derive(Clone)]
pub(crate) struct NormalInteriorWeights {
    weights: [crate::geometry::ExactDyadic; 2],
}

impl NormalInteriorWeights {
    /// Weights follow the queried section's endpoint order.
    pub(crate) const fn weights(&self) -> &[crate::geometry::ExactDyadic; 2] {
        &self.weights
    }
}

impl NormalSectionAttainment {
    /// Preserve the actual endpoint/interior role, never inferring it from an inverse.
    pub(crate) const fn origin(&self) -> PointEdgeSampleOrigin {
        match self {
            Self::Start => PointEdgeSampleOrigin::Start,
            Self::End => PointEdgeSampleOrigin::End,
            Self::Interior(_) => PointEdgeSampleOrigin::Interior,
        }
    }

    /// Retain sine weights while their positive angular carriers are still available.
    fn from_interior_angles(
        from_start: crate::geometry::ExactDyadic,
        from_end: crate::geometry::ExactDyadic,
    ) -> Result<Self> {
        use crate::geometry::{ExactDyadic, ExactRational};
        let sine = |angle: ExactDyadic| -> Result<ExactDyadic> {
            debug_assert_eq!(angle.sign(), ExactSign::Positive);
            let value = ExactRational::from_dyadic(angle.clone()).round()?;
            let factor = if value.abs() < f64::EPSILON.sqrt() {
                1.0
            } else {
                value.sin() / value
            };
            angle.try_product(&ExactDyadic::from_f64(factor))
        };
        Ok(Self::Interior(NormalInteriorWeights {
            weights: [sine(from_end)?, sine(from_start)?],
        }))
    }
}

/// A locally parameterized section of an original normal curve.
pub(crate) struct NormalDistanceSection<'a> {
    curve: &'a NormalDistanceCurve,
    endpoints: NormalSectionPositions,
    start: [f64; 3],
    tangent: [f64; 3],
    extent: crate::geometry::ExactDyadic,
    unit_geodesic: &'a Geodesic,
}

/// One sampled normal patch with distinct cover and positioning obligations.
pub(crate) struct NormalPatchSample {
    /// Emitted native-frame point used as the physical cover center.
    pub(crate) center: Point,
    /// Complete interval cover radius in metres, including sample displacement.
    pub(crate) radius: f64,
    /// Evaluator and publication displacement in metres, excluding interval width.
    pub(crate) sample_error: f64,
    /// Actual endpoint or interior operation used by this sample evaluation.
    pub(crate) origin: PointEdgeSampleOrigin,
}

/// Geometric positioning is independent of recipient source-parameter metadata.
enum NormalSectionPositions {
    /// Complete original source, without invented selected-node identities.
    Original,
    /// A restriction of the original curve with known or projected endpoint inverses.
    Selected([NormalSectionEndpoint; 2]),
    /// Actual native carrier endpoints; original inverses do not trim this curve.
    Native {
        endpoints: [NormalSectionEndpoint; 2],
        rays: [[f64; 3]; 2],
    },
}

impl<'a> NormalDistanceSection<'a> {
    /// Retain geometric attainment before any original-source inverse can round.
    pub(crate) fn attainment(
        &self,
        origin: PointEdgeSampleOrigin,
        local: f64,
    ) -> Result<NormalSectionAttainment> {
        use crate::geometry::ExactDyadic;
        Ok(match origin {
            PointEdgeSampleOrigin::Start => NormalSectionAttainment::Start,
            PointEdgeSampleOrigin::End => NormalSectionAttainment::End,
            PointEdgeSampleOrigin::Interior => {
                if !(local > 0.0 && local < 1.0) {
                    return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                        "normal interior source coordinate",
                    ));
                }
                let parameter = ExactDyadic::from_f64(local);
                NormalSectionAttainment::from_interior_angles(
                    self.extent.try_product(&parameter)?,
                    self.extent
                        .try_product(&ExactDyadic::one().try_subtract(parameter)?)?,
                )?
            },
        })
    }

    /// Lend a whole original arc, retaining its angle before physical scaling.
    pub(crate) fn original(
        curve: &'a NormalDistanceCurve,
        unit_geodesic: &'a Geodesic,
    ) -> Result<Self> {
        let extent = curve.arc.angle().clone();
        let angle = crate::geometry::ExactRational::from_dyadic(extent.clone()).round()?;
        let (start, tangent) = curve.arc.differential(-0.5 * angle);
        Ok(Self {
            curve,
            endpoints: NormalSectionPositions::Original,
            start,
            tangent,
            extent,
            unit_geodesic,
        })
    }

    /// Source-proven contact/noncontact, independent of sampled distance.
    /// Projected endpoint parameters never qualify interval membership.
    pub(crate) fn original_membership(&self, point: Point) -> Result<Option<bool>> {
        <Self as DistanceCurve>::native_membership(self, point)
    }

    /// Unit physical east/north tangent in an actual sample's longitude gauge.
    ///
    /// `parameter` is admitted in `[0,1]`; `point` is the corresponding numerical
    /// sample in this section's native frame. Its longitude also defines the
    /// east/north reference at a pole. Actual Native carrier geometry remains
    /// authoritative regardless of recipient original-parameter metadata.
    ///
    /// The selected surface's unit-semi-major velocity determines direction
    /// before multiplication by angular extent or physical radius, so a speed
    /// which displays zero does not erase a tangent. Section constructors reject
    /// constant geometry; callers representing a constant source retain absence
    /// before constructing a section.
    pub(crate) fn tangent_at(
        &self,
        metric: &crate::crs::GeodesicMetric,
        parameter: f64,
        point: Point,
    ) -> Result<[f64; 2]> {
        debug_assert!((0.0..=1.0).contains(&parameter));
        let point = self
            .curve
            .frame
            .to_geodesic_point(point)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let (normal, tangent) = self.differential_at(parameter);
        let (_, azimuth) = super::normal_length::normal_direction_unit_velocity(
            normal,
            tangent,
            metric.geodesic.f,
            point.x.to_radians(),
        );
        Ok(azimuth.sin_cos().into())
    }

    /// An original spherical foot inside this known source restriction.
    ///
    /// Intersect `eligibility` with both known endpoints before publishing native
    /// XY or preparing a contributor direction. Actual Native geometry declines.
    ///
    /// Conditioning endpoints keep their original parameter interval. Projected
    /// endpoints and actual Native geometry decline, independently of recipient
    /// Known metadata. A foot outside the interval leaves its endpoint minimum
    /// to the ordinary section path.
    pub(crate) fn original_spherical_foot(
        &self,
        radius: crate::crs::SphereRadius,
        probe: Point,
        eligibility: [f64; 2],
    ) -> Result<Option<(f64, crate::geographic::NormalArcPoint)>> {
        use crate::geometry::ExactRational;
        let (Some(first), Some(last)) =
            (self.original_parameter(0.0)?, self.original_parameter(1.0)?)
        else {
            return Ok(None);
        };
        let Some(projection) =
            self.curve
                .arc
                .spherical_projection(self.curve.frame, self.curve.source, probe)?
        else {
            return Ok(None);
        };
        let [low, high] = eligibility.map(ExactRational::from_f64);
        let first = ExactRational::from_dyadic(first);
        let last = ExactRational::from_dyadic(last);
        let lower = if first.try_cmp(&low)?.is_ge() {
            first
        } else {
            low
        };
        let upper = if last.try_cmp(&high)?.is_le() {
            last
        } else {
            high
        };
        if lower.try_cmp(&upper)?.is_gt() {
            return Ok(None);
        }
        let distance = spherical_projected_distance(radius, projection.distance_components())?;
        let Some(foot) =
            projection.publish_in_interval(self.curve.frame, self.curve.source, [lower, upper])?
        else {
            return Ok(None);
        };
        Ok(Some((distance, foot)))
    }

    /// Whether known original parameters use the source-local native sampler.
    pub(crate) fn source_local_sampling(&self) -> bool {
        self.native_sampling() == NativeSampling::SourceLocal
    }

    /// Uniform evaluator/publication displacement for all section samples.
    pub(crate) fn sample_displacement_bound(&self, geodesic: &Geodesic) -> Result<f64> {
        <Self as DistanceCurve>::sampling_displacement(self, geodesic)
    }

    /// Original parameter of a known-endpoint restriction, before rounding.
    /// Mapping a numerical inverse does not qualify it for ordinate agreement.
    pub(crate) fn original_parameter(
        &self,
        local: f64,
    ) -> Result<Option<crate::geometry::ExactDyadic>> {
        use crate::geometry::ExactDyadic;
        let endpoints = match &self.endpoints {
            NormalSectionPositions::Original => {
                return Ok(Some(ExactDyadic::from_f64(local)));
            },
            NormalSectionPositions::Selected(endpoints) => *endpoints,
            NormalSectionPositions::Native { .. } => return Ok(None),
        };
        let [
            NormalSectionEndpoint::Known {
                parameter: first, ..
            },
            NormalSectionEndpoint::Known {
                parameter: last, ..
            },
        ] = endpoints
        else {
            return Ok(None);
        };
        let first = ExactDyadic::from_f64(first);
        Ok(Some(
            first.clone().try_add(
                ExactDyadic::from_f64(last)
                    .try_subtract(first)?
                    .try_product(&ExactDyadic::from_f64(local))?,
            )?,
        ))
    }

    /// Displacement introduced by evaluating and publishing this sample.
    /// It excludes the source interval's extent.
    pub(crate) fn physical_sample_error(
        &self,
        metric: &crate::crs::GeodesicMetric,
        parameter: f64,
    ) -> Result<f64> {
        if let Some(parameter) = self.original_parameter(parameter)? {
            let sample = self.curve.sample_at_source_parameter(&parameter)?;
            return metric.exact_normal_displacement_upper(&sample.error_angle()?);
        }
        Ok((self.metric_position_allowance(&metric.geodesic)
            + self.sample_displacement_bound(&metric.geodesic)?)
        .next_up())
    }

    /// Original curve defining this selected section.
    pub(crate) const fn original_curve(&self) -> &NormalDistanceCurve {
        self.curve
    }

    /// Selected endpoint metadata, absent for original-only sections.
    pub(crate) const fn source_endpoints(&self) -> Option<[NormalSectionEndpoint; 2]> {
        match &self.endpoints {
            NormalSectionPositions::Original => None,
            NormalSectionPositions::Selected(endpoints)
            | NormalSectionPositions::Native { endpoints, .. } => Some(*endpoints),
        }
    }

    /// Map actual attainment to recipient metadata without inferring a control
    /// from a rounded numerical inverse.
    pub(crate) fn source_position(
        &self,
        origin: PointEdgeSampleOrigin,
    ) -> Option<NormalSourcePosition> {
        let [first, last] = self.source_endpoints()?;
        let endpoint = match origin {
            PointEdgeSampleOrigin::Start => Some(first),
            PointEdgeSampleOrigin::End => Some(last),
            PointEdgeSampleOrigin::Interior => None,
        };
        Some(match endpoint {
            Some(NormalSectionEndpoint::Known { node, .. }) => {
                NormalSourcePosition::RetainedNode(node)
            },
            Some(NormalSectionEndpoint::Projected { node, .. }) => {
                NormalSourcePosition::ProjectedNode(node)
            },
            None => NormalSourcePosition::ProjectedInterior,
        })
    }

    /// A selected original control with its genuine native endpoint image.
    ///
    /// Native geometry, projected nodes and retained conditioning interiors
    /// return `None`. Numerical inverse rounding is not consulted: an Interior
    /// attainment cannot become an original control at parameter zero or one.
    pub(crate) const fn original_control(
        &self,
        origin: PointEdgeSampleOrigin,
    ) -> Option<(u32, Point)> {
        let NormalSectionPositions::Selected(endpoints) = &self.endpoints else {
            return None;
        };
        let endpoint = match origin {
            PointEdgeSampleOrigin::Start => endpoints[0],
            PointEdgeSampleOrigin::End => endpoints[1],
            PointEdgeSampleOrigin::Interior => return None,
        };
        let NormalSectionEndpoint::Known { node, parameter } = endpoint else {
            return None;
        };
        let point = if parameter.abs().to_bits() == 0.0_f64.to_bits() {
            self.curve.source[0]
        } else if parameter.to_bits() == 1.0_f64.to_bits() {
            self.curve.source[1]
        } else {
            return None;
        };
        Some((node, point))
    }

    /// Project a numerical direction onto this selected section.
    ///
    /// The result is an unqualified local parameter, including when it rounds
    /// to an endpoint. It is for source-witness publication, not admission.
    pub(crate) fn local_parameter_unqualified(&self, ray: [f64; 3]) -> f64 {
        let extent = self.angular_extent();
        if extent == 0.0 {
            return 0.0;
        }
        let dot = |basis: [f64; 3]| ray.into_iter().zip(basis).map(|(a, b)| a * b).sum::<f64>();
        (dot(self.tangent).atan2(dot(self.start)) / extent).clamp(0.0, 1.0)
    }

    /// Whether each endpoint has a retained original source parameter.
    pub(crate) fn known_endpoints(&self) -> [bool; 2] {
        self.source_endpoints().map_or([true; 2], |endpoints| {
            endpoints.map(|endpoint| matches!(endpoint, NormalSectionEndpoint::Known { .. }))
        })
    }

    /// Admit a numerical source position separated from projected endpoints.
    ///
    /// Convert the endpoint's angular allowance through the selected surface's
    /// principal-radius ratio. Admission is independent of physical radius and
    /// does not qualify projected endpoint inverses for M.
    pub(crate) fn interior_is_selected(&self, geodesic: &Geodesic, parameter: f64) -> bool {
        if matches!(self.endpoints, NormalSectionPositions::Native { .. }) {
            return true;
        }
        if self
            .known_endpoints()
            .into_iter()
            .all(std::convert::identity)
        {
            return true;
        }
        let axis_ratio = 1.0 - geodesic.f;
        if !(geodesic.f >= 0.0 && axis_ratio > 0.0) {
            return false;
        }
        let minimum_radius_ratio = (axis_ratio * axis_ratio).next_down();
        let allowance = (self.angular_position_allowance() / axis_ratio).next_up();
        if !allowance.is_finite() {
            return false;
        }
        let margin = (allowance / minimum_radius_ratio).next_up();
        let extent = self.angular_extent();
        let from_start = (parameter * extent).next_down();
        let from_end = ((1.0 - parameter) * extent).next_down();
        from_start > margin && from_end > margin
    }

    /// Measure a spherical section when its governing feature is settled.
    ///
    /// The local direction identifies the interior foot or an endpoint. Values
    /// retain their angular scale until radius multiplication. Near a feature
    /// transition, the supporting great circle remains a lower bound and the
    /// ordinary section query handles any material unresolved gap.
    /// `WITNESS` additionally retains a source position before angular division;
    /// distance-only queries do not construct its carrier weights.
    pub(crate) fn spherical_section_distance<const WITNESS: bool>(
        &self,
        radius: crate::crs::SphereRadius,
        probe: Point,
        ray: [f64; 3],
        numerical_floor: f64,
    ) -> Result<Option<SphericalSectionDistance>> {
        if matches!(self.endpoints, NormalSectionPositions::Native { .. }) {
            return Ok(None);
        }
        if !self
            .known_endpoints()
            .into_iter()
            .all(std::convert::identity)
        {
            return Ok(None);
        }
        let dot = |left: [f64; 3], right: [f64; 3]| {
            left.into_iter().zip(right).map(|(a, b)| a * b).sum::<f64>()
        };
        let along = dot(ray, self.start);
        let across = dot(ray, self.tangent);
        let projection = along.hypot(across);
        let full =
            spherical_great_circle_distance(self.curve.frame, radius, self.curve.source, probe)?;
        let angle = across.atan2(along);
        let guard = if projection > 0.0 && projection.is_finite() {
            128.0 * f64::EPSILON / projection
        } else {
            f64::INFINITY
        };
        let extent = self.angular_extent();
        if angle > guard && angle < extent - guard {
            let position = if WITNESS {
                Some((
                    angle / extent,
                    NormalSectionAttainment::from_interior_angles(
                        crate::geometry::ExactDyadic::from_f64(angle),
                        crate::geometry::ExactDyadic::from_f64(extent - angle),
                    )?,
                ))
            } else {
                None
            };
            return Ok(Some(SphericalSectionDistance {
                distance: full,
                lower: full,
                witness: position,
            }));
        }
        let start = spherical_point_distance_wide(
            self.curve.frame,
            radius,
            probe,
            self.source_point(0.0)?,
        )?;
        let end = spherical_point_distance_wide(
            self.curve.frame,
            radius,
            probe,
            self.source_point(1.0)?,
        )?;
        let (distance, parameter, attainment) = if start.cmp(&end).is_le() {
            (start, 0.0, NormalSectionAttainment::Start)
        } else {
            (end, 1.0, NormalSectionAttainment::End)
        };
        let distance = crate::geometry::round_nonnegative_distance(distance)?;
        let position = WITNESS.then_some((parameter, attainment));
        if angle < -guard || angle > extent + guard {
            return Ok(Some(SphericalSectionDistance {
                distance,
                lower: distance,
                witness: position,
            }));
        }
        if distance.is_finite() && distance - full <= numerical_floor {
            return Ok(Some(SphericalSectionDistance {
                distance,
                lower: full,
                witness: position,
            }));
        }
        Ok(None)
    }

    /// Project selected endpoints into the original curve's conditioned basis.
    ///
    /// Endpoint order follows the original source direction. Projected node
    /// positions remain unqualified and do not become original records.
    pub(crate) fn new(
        curve: &'a NormalDistanceCurve,
        endpoints: [NormalSectionEndpoint; 2],
        eligibility: [f64; 2],
        unit_geodesic: &'a Geodesic,
    ) -> Result<Self> {
        if let [
            NormalSectionEndpoint::Known {
                parameter: first, ..
            },
            NormalSectionEndpoint::Known {
                parameter: last, ..
            },
        ] = endpoints
        {
            use crate::geometry::{ExactDyadic, ExactRational};
            let first = ExactDyadic::from_f64(first);
            let last = ExactDyadic::from_f64(last);
            let extent = last
                .try_subtract(first.clone())?
                .try_product(curve.arc.angle())?;
            if extent.is_zero() || extent.sign() != ExactSign::Positive {
                return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                    "distance",
                ));
            }
            let offset = first
                .try_subtract(ExactDyadic::from_f64(0.5))?
                .try_product(curve.arc.angle())?;
            let (start, tangent) = curve
                .arc
                .differential(ExactRational::from_dyadic(offset).round()?);
            return Ok(Self {
                curve,
                endpoints: NormalSectionPositions::Selected(endpoints),
                start,
                tangent,
                extent,
                unit_geodesic,
            });
        }
        let angle =
            crate::geometry::ExactRational::from_dyadic(curve.arc.angle().clone()).round()?;
        let (midpoint, tangent) = curve.arc.differential(0.0);
        let [lower, upper] = eligibility.map(|parameter| (parameter - 0.5) * angle);
        let dot = |left: [f64; 3], right: [f64; 3]| {
            left.into_iter().zip(right).map(|(a, b)| a * b).sum::<f64>()
        };
        let [first, second] = endpoints;
        let (first_node, first_offset) = match first {
            NormalSectionEndpoint::Known { node, parameter } => (node, (parameter - 0.5) * angle),
            NormalSectionEndpoint::Projected { node, ray } => (
                node,
                dot(ray, tangent)
                    .atan2(dot(ray, midpoint))
                    .clamp(lower, upper),
            ),
        };
        let (start, local_tangent) = curve.arc.differential(first_offset);
        let (second_node, extent) = match second {
            NormalSectionEndpoint::Known { node, parameter } => {
                (node, (parameter - 0.5) * angle - first_offset)
            },
            NormalSectionEndpoint::Projected { node, ray } => {
                (node, dot(ray, local_tangent).atan2(dot(ray, start)))
            },
        };
        let extent = extent.min((upper - first_offset).max(0.0));
        if first_node == second_node || !(extent.is_finite() && extent > 0.0) {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "distance",
            ));
        }
        Ok(Self {
            curve,
            endpoints: NormalSectionPositions::Selected(endpoints),
            start,
            tangent: local_tangent,
            extent: crate::geometry::ExactDyadic::from_f64(extent),
            unit_geodesic,
        })
    }

    /// Lend an actual canonical span to the existing point-to-section solver.
    ///
    /// `rays` follow `endpoints` order and belong to that unchanged native span.
    /// No original inverse, including an estimate of zero or one, trims its
    /// geometry. Original endpoint qualification remains separate metadata.
    pub(crate) fn native(
        curve: &'a NormalDistanceCurve,
        endpoints: [NormalSectionEndpoint; 2],
        rays: [[f64; 3]; 2],
        unit_geodesic: &'a Geodesic,
    ) -> Result<Self> {
        let (start, tangent, extent) = crate::geographic::NormalArc::native_basis(rays)?;
        Ok(Self {
            curve,
            endpoints: NormalSectionPositions::Native { endpoints, rays },
            start,
            tangent,
            extent,
            unit_geodesic,
        })
    }

    /// Oriented normal of the prepared numerical basis, for pole nominations.
    /// It is not a certificate for incidence on the original source curve.
    pub(crate) fn basis_normal(&self) -> [f64; 3] {
        let [x, y, z] = self.start;
        let [dx, dy, dz] = self.tangent;
        [y * dz - z * dy, z * dx - x * dz, x * dy - y * dx]
    }

    fn differential_at(&self, parameter: f64) -> ([f64; 3], [f64; 3]) {
        let (mut normal, tangent) = NormalArc::rotate_differential(
            self.start,
            self.tangent,
            parameter * self.angular_extent(),
        );
        if let NormalSectionPositions::Native {
            rays: [first, last],
            ..
        } = &self.endpoints
        {
            // Actual endpoint sampling precedes trigonometric reconstruction.
            // Their node origin is carried separately by the scalar solver.
            match parameter.to_bits() {
                bits if bits == 0.0_f64.to_bits() => normal = *first,
                bits if bits == 1.0_f64.to_bits() => normal = *last,
                _ => {},
            }
        }
        (normal, tangent)
    }

    /// Angular span of this section in radians.
    pub(crate) fn angular_extent(&self) -> f64 {
        crate::geometry::ExactRational::from_dyadic(self.extent.clone())
            .round()
            .expect("an admitted minor section has a finite angular extent")
    }

    /// Angular span before narrowing or selected physical-surface scaling.
    pub(crate) const fn exact_angular_extent(&self) -> &crate::geometry::ExactDyadic {
        &self.extent
    }

    /// Cover an original section interval by a physical ball in native space.
    ///
    /// The radius includes source-node positioning and backend allowances.
    pub(crate) fn physical_patch_cover(
        &self,
        metric: &crate::crs::GeodesicMetric,
        interval: [f64; 2],
    ) -> Result<(Point, f64)> {
        let sample = self.physical_patch_sample(metric, interval)?;
        Ok((sample.center, sample.radius))
    }

    /// Physical tangent and whole-section differential bounds in the same clock.
    ///
    /// Speed is metres per section parameter, azimuth is clockwise from north
    /// in the sampled point's Greenwich frame, and covariant acceleration is
    /// metres per squared parameter. These use the selected measuring surface;
    /// the section remains its original normal curve, not an endpoint geodesic.
    pub(crate) fn differential_with_bounds(
        &self,
        geodesic: &Geodesic,
        parameter: f64,
    ) -> Result<(SourceCurveDifferential, SourceCurveDifferentialBounds)> {
        Ok((
            DistanceCurve::differential(self, parameter, geodesic)?,
            DistanceCurve::bounds(self, geodesic)?,
        ))
    }

    /// Whether the section lies on its original frame's physical equator.
    ///
    /// Projected restrictions remain on the original carrier; an actual native
    /// section has its own geometry and cannot inherit this source property.
    pub(crate) fn is_original_equator(&self) -> bool {
        !matches!(&self.endpoints, NormalSectionPositions::Native { .. })
            && self.curve.source.iter().all(|point| {
                crate::geographic::Latitude::from_admitted(self.curve.frame, point.y)
                    .get()
                    .abs()
                    .to_bits()
                    == 0.0_f64.to_bits()
            })
    }

    /// Sample an interval and retain the point's actual origin and displacement.
    ///
    /// Unlike a numerical inverse, the midpoint is a forward sampler input.
    /// If it rounds to a section endpoint, that endpoint was actually evaluated.
    pub(crate) fn physical_patch_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        interval: [f64; 2],
    ) -> Result<NormalPatchSample> {
        let [low, high] = interval;
        let parameter = f64::midpoint(low, high);
        let half_width = (parameter - low).max(high - parameter).next_up();
        let angle = self
            .exact_angular_extent()
            .try_product(&crate::geometry::ExactDyadic::from_f64(half_width))?;
        let interval_radius = if self.is_original_equator() {
            // The normal equator maps to the physical equator, whose path
            // length is exactly semi-major-axis times longitude angle. The
            // general principal-radius bound is unnecessarily loose here.
            let length =
                angle.try_product(&crate::geometry::ExactDyadic::from_f64(metric.geodesic.a))?;
            if length.is_zero() {
                0.0
            } else {
                crate::geometry::round_nonnegative_distance(length)?.next_up()
            }
        } else {
            metric.exact_normal_displacement_upper(&crate::geometry::ExactRational::from_dyadic(
                angle,
            ))?
        };
        let error = self.physical_sample_error(metric, parameter)?;
        let radius = if interval_radius == 0.0 && error == 0.0 {
            0.0
        } else {
            (interval_radius + error).next_up()
        };
        let origin = match parameter.to_bits() {
            bits if bits == 0.0_f64.to_bits() => PointEdgeSampleOrigin::Start,
            bits if bits == 1.0_f64.to_bits() => PointEdgeSampleOrigin::End,
            _ => PointEdgeSampleOrigin::Interior,
        };
        Ok(NormalPatchSample {
            center: self.source_point(parameter)?,
            radius,
            sample_error: error,
            origin,
        })
    }

    /// Normal-sphere lower bound between two complete selected minor sections.
    ///
    /// This is a pruning comparison, not a physical metric or a source inverse.
    /// Positive minima between disjoint great-circle arcs have an endpoint on
    /// at least one arc. Possible interior intersections return zero.
    pub(crate) fn angular_distance_lower(&self, other: &Self) -> f64 {
        let dot = |a: [f64; 3], b: [f64; 3]| a.into_iter().zip(b).map(|(a, b)| a * b).sum::<f64>();
        let cross = |[a, b, c]: [f64; 3], [d, e, f]: [f64; 3]| {
            [b * f - c * e, c * d - a * f, a * e - b * d]
        };
        let norm = |a: [f64; 3]| dot(a, a).sqrt();
        let unit = |a: [f64; 3]| {
            let length = norm(a);
            a.map(|x| x / length)
        };
        let angle = |a: [f64; 3], b: [f64; 3]| norm(cross(a, b)).atan2(dot(a, b));
        let first = unit(cross(self.start, self.tangent));
        let second = unit(cross(other.start, other.tangent));
        let intersection = cross(first, second);
        let conditioning = norm(intersection);
        if conditioning > 128.0 * f64::EPSILON {
            let padding = 256.0 * f64::EPSILON / conditioning;
            let on = |section: &Self, point| {
                let phase = dot(point, section.tangent).atan2(dot(point, section.start));
                phase >= -padding && phase <= section.angular_extent() + padding
            };
            let intersection = unit(intersection);
            for point in [intersection, intersection.map(|x| -x)] {
                if on(self, point) && on(other, point) {
                    return 0.0;
                }
            }
        }
        // For nearly coincident planes, overlapping projected minor intervals
        // put an endpoint within the plane-angle uncertainty of the other arc.
        // The downward margin below absorbs that case without dividing by a
        // vanishing plane cross product.
        let point_to_arc = |point, section: &Self| {
            let phase = dot(point, section.tangent).atan2(dot(point, section.start));
            if (0.0..=section.angular_extent()).contains(&phase) {
                let normal = unit(cross(section.start, section.tangent));
                dot(point, normal)
                    .abs()
                    .atan2(dot(point, section.start).hypot(dot(point, section.tangent)))
            } else {
                angle(point, unit(section.start))
                    .min(angle(point, unit(section.differential_at(1.0).0)))
            }
        };
        let mut lower = f64::INFINITY;
        for point in [unit(self.start), unit(self.differential_at(1.0).0)] {
            lower = lower.min(point_to_arc(point, other));
        }
        for point in [unit(other.start), unit(other.differential_at(1.0).0)] {
            lower = lower.min(point_to_arc(point, self));
        }
        (lower - 512.0 * f64::EPSILON).max(0.0)
    }

    /// Complete-pair distance lower bound on the semi-major-axis-one surface.
    ///
    /// Both sections use the same selected flattening. This is a pruning
    /// enclosure, not a minimum value or witness. The caller separately subtracts
    /// native-to-original section displacement and backend evaluation allowances.
    ///
    /// A normal great circle lies in `k·n=0`. In physical ellipsoid coordinates
    /// `n` is parallel to `A x`, with `A=diag(1,1,1/b²)`, so the complete source
    /// curve lies in the central plane `(A k)·x=0`. Distance from the other arc
    /// to this plane bounds every source/target chord and hence surface distance.
    /// The Gauss inverse preserves central half-planes, so minor normal arcs
    /// remain minor arcs of those central ellipses.
    /// A linear functional on a central ellipse has no positive interior local
    /// minimum of its absolute value. On a minor arc its minimum is therefore
    /// an endpoint value or zero at a sign crossing. Test both plane directions.
    pub(crate) fn unit_surface_distance_lower(&self, other: &Self) -> f64 {
        let ratio = 1.0 - self.unit_geodesic.f;
        let ratio_squared = ratio * ratio;
        let plane = |section: &Self| {
            let [a, b, c] = section.start;
            let [d, e, f] = section.tangent;
            [b * f - c * e, c * d - a * f, a * e - b * d]
        };
        let to_plane = |normal: [f64; 3], section: &Self| {
            let endpoints = [section.start, section.differential_at(1.0).0];
            let numerators = endpoints.map(|point| {
                normal
                    .into_iter()
                    .zip(point)
                    .map(|(a, b)| a * b)
                    .sum::<f64>()
            });
            let [first, last] = numerators;
            if !((first > 0.0 && last > 0.0) || (first < 0.0 && last < 0.0)) {
                return 0.0;
            }
            let [x, y, z] = normal;
            let z = z / ratio_squared;
            let plane_norm = (x * x + y * y + z * z).sqrt();
            endpoints
                .into_iter()
                .zip(numerators)
                .map(|([x, y, z], numerator)| {
                    numerator.abs() / (plane_norm * (x * x + y * y + ratio_squared * z * z).sqrt())
                })
                .fold(f64::INFINITY, f64::min)
        };
        let chord = to_plane(plane(self), other).max(to_plane(plane(other), self));
        let minimum_radius = ratio_squared.min(ratio.recip());
        (chord - 512.0 * f64::EPSILON * ratio.recip().max(1.0))
            .max(self.angular_distance_lower(other) * minimum_radius)
            .max(0.0)
    }

    /// Normal-sphere allowance for projecting selected endpoint positions.
    ///
    /// Original and actual Native geometry have no recipient-projection error.
    /// This allowance does not qualify projected endpoint source parameters.
    fn angular_position_allowance(&self) -> f64 {
        let NormalSectionPositions::Selected(endpoints) = &self.endpoints else {
            return 0.0;
        };
        if endpoints
            .iter()
            .all(|endpoint| matches!(endpoint, NormalSectionEndpoint::Known { .. }))
        {
            return 0.0;
        }
        let (midpoint, tangent) = self.curve.arc.differential(0.0);
        let dot = |left: [f64; 3], right: [f64; 3]| {
            left.into_iter().zip(right).map(|(a, b)| a * b).sum::<f64>()
        };
        let [mx, my, mz] = midpoint;
        let [tx, ty, tz] = tangent;
        let normal = [my * tz - mz * ty, mz * tx - mx * tz, mx * ty - my * tx];
        let endpoint_allowance = |endpoint| match endpoint {
            NormalSectionEndpoint::Known { .. } => 0.0,
            NormalSectionEndpoint::Projected { ray, .. } => {
                let in_plane = dot(ray, midpoint).hypot(dot(ray, tangent));
                if !(in_plane.is_finite() && in_plane > 0.0) {
                    return f64::INFINITY;
                }
                // Budget native endpoint displacement and its projection,
                // then ray encoding and local basis arithmetic. The single
                // native builder snaps within eight intersection-error radii;
                // bundled S2's intersection error is four binary64 epsilons.
                let intersection_error = 4.0 * f64::EPSILON;
                let snap_radius = 8.0 * intersection_error;
                let native_and_projection =
                    2.0 * (snap_radius + intersection_error) + 64.0 * f64::EPSILON;
                let off_plane = dot(ray, normal).abs().atan2(in_plane);
                (off_plane + native_and_projection / in_plane).next_up()
            },
        };
        let [first, second] = *endpoints;
        endpoint_allowance(first).max(endpoint_allowance(second))
    }

    /// Physical allowance for the section's numerical endpoint positions.
    ///
    /// This does not qualify either endpoint as an original source parameter
    /// and must not be used for source-field agreement.
    pub(crate) fn metric_position_allowance(&self, geodesic: &Geodesic) -> f64 {
        let angular_allowance = self.angular_position_allowance();
        if angular_allowance <= 0.0 {
            return 0.0;
        }
        let axis_ratio = 1.0 - geodesic.f;
        if !(geodesic.f >= 0.0 && axis_ratio.is_finite() && axis_ratio > 0.0) {
            return f64::INFINITY;
        }
        // The maximum principal curvature radius on a sphere or oblate
        // ellipsoid is a / (1-f).
        ((geodesic.a * angular_allowance) / axis_ratio).next_up()
    }

    /// Evaluate this original-source section in its native coordinate frame.
    ///
    /// Projected endpoints retain their unqualified source provenance; this
    /// coordinate is a numerical metric witness, not an inverse certificate.
    #[expect(
        clippy::float_cmp,
        reason = "exact section and original endpoint parameters retain source records"
    )]
    pub(crate) fn source_point(&self, parameter: f64) -> Result<Point> {
        if let Some(original) = self.original_parameter(parameter)? {
            return self.curve.source_point(&original);
        }
        let endpoints = match &self.endpoints {
            NormalSectionPositions::Original => unreachable!("original parameters were sampled"),
            NormalSectionPositions::Selected(endpoints) => endpoints,
            NormalSectionPositions::Native { .. } => {
                return self
                    .curve
                    .frame
                    .point_from_geodesic(<Self as DistanceCurve>::position(self, parameter)?)
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    });
            },
        };
        let endpoint = if parameter == 0.0 {
            Some(endpoints[0])
        } else if parameter == 1.0 {
            Some(endpoints[1])
        } else {
            None
        };
        if let Some(NormalSectionEndpoint::Known {
            parameter: source_parameter,
            ..
        }) = endpoint
        {
            if source_parameter == 0.0 {
                return Ok(self.curve.source[0]);
            }
            if source_parameter == 1.0 {
                return Ok(self.curve.source[1]);
            }
        }
        let position = <Self as DistanceCurve>::position(self, parameter)?;
        self.curve
            .frame
            .point_from_geodesic(position)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
    }

    /// Bound distance from an entire original section interval to a pole.
    ///
    /// Pole distance is monotone in geodetic latitude. Latitude extrema on the
    /// original normal great circle occur at endpoint or vertical-component
    /// stationary directions; no point-to-curve optimizer is involved.
    pub(crate) fn pole_distance_bounds(
        &self,
        geodesic: &Geodesic,
        interval: [f64; 2],
        pole: Point,
    ) -> Result<Option<(f64, f64)>> {
        let pole = self
            .curve
            .frame
            .to_geodesic_point(pole)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        if GeodeticPole::at_degrees(pole.y).is_none() {
            return Ok(None);
        }
        let distance = |parameter| -> Result<f64> {
            let point = DistanceCurve::position(self, parameter)?;
            Ok(inverse_distance_azimuths(geodesic, pole.x, pole.y, point.x, point.y).0)
        };
        let [start, end] = interval;
        let first = distance(start)?;
        let last = distance(end)?;
        if !first.is_finite() || !last.is_finite() {
            return Ok(None);
        }
        let mut lower = first.min(last);
        let mut upper = first.max(last);
        let critical = self.tangent[2].atan2(self.start[2]);
        for offset in [-std::f64::consts::PI, 0.0, std::f64::consts::PI] {
            let parameter = (critical + offset) / self.angular_extent();
            if parameter > start && parameter < end {
                let value = distance(parameter)?;
                if !value.is_finite() {
                    return Ok(None);
                }
                lower = lower.min(value);
                upper = upper.max(value);
            }
        }
        let radius = geodesic.a / (1.0 - geodesic.f);
        let allowance = self.metric_position_allowance(geodesic)
            + 128.0 * f64::EPSILON * radius
            + GeodesicNumericalPolicy::new(geodesic.a).evaluation_allowance(4.0);
        if !lower.is_finite() || !upper.is_finite() || !allowance.is_finite() {
            return Ok(None);
        }
        Ok(Some((
            (lower - allowance).max(0.0).next_down().max(0.0),
            (upper + allowance).next_up(),
        )))
    }
}

impl DistanceCurve for NormalDistanceSection<'_> {
    fn native_sampling(&self) -> NativeSampling {
        match &self.endpoints {
            NormalSectionPositions::Original
            | NormalSectionPositions::Selected(
                [
                    NormalSectionEndpoint::Known { .. },
                    NormalSectionEndpoint::Known { .. },
                ],
            ) => self.curve.native_sampling(),
            NormalSectionPositions::Selected(_) | NormalSectionPositions::Native { .. } => {
                NativeSampling::Numerical
            },
        }
    }

    fn sampling_displacement(&self, geodesic: &Geodesic) -> Result<f64> {
        match &self.endpoints {
            NormalSectionPositions::Original
            | NormalSectionPositions::Selected(
                [
                    NormalSectionEndpoint::Known { .. },
                    NormalSectionEndpoint::Known { .. },
                ],
            ) => self.curve.sampling_displacement(geodesic),
            NormalSectionPositions::Selected(_) | NormalSectionPositions::Native { .. } => {
                normal_sampler_displacement(geodesic, None)
            },
        }
    }

    fn coarse_spherical_lower(&self, point: Point, radius: f64) -> f64 {
        if self.native_sampling() != NativeSampling::Numerical {
            return 0.0;
        }
        spherical_plane_distance(point, radius, self.start, self.tangent)
    }
    fn native_membership(&self, point: Point) -> Result<Option<bool>> {
        let endpoints = match &self.endpoints {
            NormalSectionPositions::Original => {
                return DistanceCurve::native_membership(self.curve, point);
            },
            NormalSectionPositions::Selected(endpoints) => *endpoints,
            NormalSectionPositions::Native { .. } => return Ok(None),
        };
        for endpoint in endpoints {
            let NormalSectionEndpoint::Known { parameter, .. } = endpoint else {
                continue;
            };
            let source = match parameter.to_bits() {
                bits if bits == 0.0_f64.to_bits() => self.curve.source[0],
                bits if bits == 1.0_f64.to_bits() => self.curve.source[1],
                _ => continue,
            };
            let latitude =
                crate::geographic::Latitude::from_admitted(self.curve.frame, source.y).get();
            let coordinates = [source.x, latitude].map(crate::geometry::ExactDyadic::from_f64);
            if matches_native_site(self.curve.frame, point, coordinates)? {
                return Ok(Some(true));
            }
        }
        match crate::geographic::NormalArc::axis_position(
            self.curve.frame,
            self.curve.source,
            point,
        )? {
            crate::geographic::NormalAxisPosition::Outside => Ok(Some(false)),
            crate::geographic::NormalAxisPosition::Parameter(parameter) => {
                let [
                    NormalSectionEndpoint::Known {
                        parameter: first, ..
                    },
                    NormalSectionEndpoint::Known {
                        parameter: last, ..
                    },
                ] = endpoints
                else {
                    return Ok(None);
                };
                Ok(Some(
                    !parameter
                        .try_cmp(&crate::geometry::ExactRational::from_f64(first))?
                        .is_lt()
                        && !parameter
                            .try_cmp(&crate::geometry::ExactRational::from_f64(last))?
                            .is_gt(),
                ))
            },
            crate::geographic::NormalAxisPosition::Unsupported => Ok(None),
        }
    }

    #[expect(
        clippy::float_cmp,
        reason = "known source endpoints retain their original coordinate records"
    )]
    fn position(&self, parameter: f64) -> Result<Point> {
        if let Some(original) = self.original_parameter(parameter)? {
            let point = self.curve.source_point(&original)?;
            return self
                .curve
                .frame
                .to_geodesic_point(point)
                .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()));
        }
        let endpoints = match &self.endpoints {
            NormalSectionPositions::Original => unreachable!("original parameters were sampled"),
            NormalSectionPositions::Selected(endpoints) => endpoints,
            NormalSectionPositions::Native { .. } => {
                let ([x, y, z], _) = self.differential_at(parameter);
                return Ok(Point::new_raw_xy(
                    y.atan2(x).to_degrees(),
                    z.atan2(x.hypot(y)).to_degrees(),
                ));
            },
        };
        let endpoint = if parameter == 0.0 {
            Some(endpoints[0])
        } else if parameter == 1.0 {
            Some(endpoints[1])
        } else {
            None
        };
        if let Some(NormalSectionEndpoint::Known {
            parameter: source_parameter,
            ..
        }) = endpoint
        {
            let source = if source_parameter == 0.0 {
                Some(self.curve.source[0])
            } else if source_parameter == 1.0 {
                Some(self.curve.source[1])
            } else {
                None
            };
            if let Some(source) = source {
                return self.curve.frame.to_geodesic_point(source).map_err(|error| {
                    crate::geometry::GeometryErrorKind::message(error.to_string())
                });
            }
        }
        let ([x, y, z], _) = self.differential_at(parameter);
        Ok(Point::new_raw_xy(
            y.atan2(x).to_degrees(),
            z.atan2(x.hypot(y)).to_degrees(),
        ))
    }

    fn native_position(&self, parameter: f64) -> Result<Option<Point>> {
        self.source_point(parameter).map(Some)
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        let (normal, tangent) = self.differential_at(parameter);
        let point = self.position(parameter)?;
        let (speed, azimuth) = super::normal_length::normal_direction_unit_velocity(
            normal,
            tangent,
            self.unit_geodesic.f,
            point.x.to_radians(),
        );
        let scale = self
            .extent
            .try_product(&crate::geometry::ExactDyadic::from_f64(geodesic.a))?
            .try_product(&crate::geometry::ExactDyadic::from_f64(speed))?;
        Ok(SourceCurveDifferential {
            speed: crate::geometry::round_nonnegative_distance(scale)?,
            azimuth,
        })
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        scaled_normal_curve_bounds(geodesic, &self.extent)
    }

    fn projection(&self, _point: Point) -> Result<Option<f64>> {
        Ok(None)
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        if parameter > 0.0 && parameter < 1.0 {
            crate::geometry::WitnessRole::Interior
        } else {
            crate::geometry::WitnessRole::Point
        }
    }

    fn pole_endpoint_minimum(&self) -> bool {
        false
    }
}

/// Physical positioning allowance, retaining small angles before surface scaling.
///
/// Local samples supply their own bound. Other samples use the ordinary
/// floating basis and native coordinate renderer, with a global angular floor.
fn normal_sampler_displacement(
    geodesic: &Geodesic,
    local: Option<&crate::geometry::ExactRational>,
) -> Result<f64> {
    use crate::geometry::ExactRational;
    let global = ExactRational::from_f64(128.0 * f64::EPSILON);
    let angle = local.unwrap_or(&global);
    let scale = ExactRational::from_f64(geodesic.a)
        .try_quotient(&ExactRational::from_f64(1.0 - geodesic.f))?;
    let value = angle.try_product(&scale)?;
    if value.is_zero() {
        return Ok(0.0);
    }
    if value.try_cmp(&ExactRational::from_f64(f64::MAX))?.is_gt() {
        return Ok(f64::INFINITY);
    }
    Ok(value.round()?.next_up())
}

/// Numerical distance to a normal plane, used only with global error floors.
fn spherical_plane_distance(
    point: Point,
    radius: f64,
    [a, b, c]: [f64; 3],
    [d, e, f]: [f64; 3],
) -> f64 {
    let [nx, ny, nz] = [b * f - c * e, c * d - a * f, a * e - b * d];
    let norm = nx.hypot(ny).hypot(nz);
    if !(norm > 0.0 && norm.is_finite()) {
        return 0.0;
    }
    let (sl, cl) = point.x.to_radians().sin_cos();
    let (sp, cp) = point.y.to_radians().sin_cos();
    let [x, y, z] = [cp * cl, cp * sl, sp];
    let sine = (nx * x + ny * y + nz * z).abs();
    // Retain the complementary component near a plane normal. asin(dot)
    // would amplify an ordinary dot-product error to its square root there.
    let cosine = (ny * z - nz * y)
        .hypot(nz * x - nx * z)
        .hypot(nx * y - ny * x);
    (radius * sine.atan2(cosine)).min(f64::MAX)
}

/// Bounds for a normal-sphere curve whose angular parameter has constant speed.
fn normal_curve_bounds(geodesic: &Geodesic, angle: f64) -> SourceCurveDifferentialBounds {
    normal_curve_bounds_at_scale(geodesic.a, geodesic.f, angle)
}

/// Apply angular powers before narrowing the selected physical scale.
fn scaled_normal_curve_bounds(
    geodesic: &Geodesic,
    angle: &crate::geometry::ExactDyadic,
) -> Result<SourceCurveDifferentialBounds> {
    use crate::geometry::ExactDyadic;
    let coefficients = if geodesic.f == 0.0 {
        SourceCurveDifferentialBounds {
            speed: 1.0,
            covariant_acceleration: 0.0,
        }
    } else {
        normal_curve_bounds_at_scale(1.0, geodesic.f, 1.0)
    };
    let scaled = |coefficient: f64, order: usize| -> Result<f64> {
        if coefficient.is_infinite() {
            return Ok(f64::INFINITY);
        }
        let mut value =
            ExactDyadic::from_f64(coefficient).try_product(&ExactDyadic::from_f64(geodesic.a))?;
        for _ in 0..order {
            value = value.try_product(angle)?;
        }
        if value.is_zero() {
            Ok(0.0)
        } else {
            Ok(crate::geometry::round_nonnegative_distance(value)?.next_up())
        }
    };
    Ok(SourceCurveDifferentialBounds {
        speed: scaled(coefficients.speed, 1)?,
        covariant_acceleration: scaled(coefficients.covariant_acceleration, 2)?,
    })
}

fn normal_curve_bounds_at_scale(
    axis: f64,
    flattening: f64,
    angle: f64,
) -> SourceCurveDifferentialBounds {
    // The inverse normal map has B = diag(1, 1, (1-f)^2). Bounds on its
    // first two derivatives also bound physical speed and acceleration.
    let one = CertifiedInterval::exact(1.0);
    let ratio = one.sub(CertifiedInterval::exact(flattening));
    let squared = ratio.mul(ratio);
    #[expect(
        clippy::manual_clamp,
        reason = "the represented bound retains min/max fallback for a NaN intermediate rather than propagating it"
    )]
    let minimum = squared.lower().min(1.0).max(0.0);
    let maximum = squared.upper().max(1.0);
    let root = CertifiedInterval::exact(minimum).sqrt();
    let conditioning = CertifiedInterval::exact(maximum).div(CertifiedInterval::exact(minimum));
    let scale = CertifiedInterval::exact(axis)
        .mul(CertifiedInterval::exact(maximum))
        .div(root);
    let angular_extent = CertifiedInterval::exact(angle);
    let speed = scale.mul(one.add(conditioning)).mul(angular_extent).upper();
    let curvature_factor = one
        .add(CertifiedInterval::exact(4.0).mul(conditioning))
        .add(
            CertifiedInterval::exact(3.0)
                .mul(conditioning)
                .mul(conditioning),
        );
    let covariant_acceleration = scale
        .mul(curvature_factor)
        .mul(angular_extent)
        .mul(angular_extent)
        .upper();
    SourceCurveDifferentialBounds {
        speed,
        covariant_acceleration,
    }
}

/// One quarter of the complete great circle determined by a retained arc.
///
/// Samples and tangents come directly from the original conditioned basis;
/// no rounded intermediate endpoints replace the reference curve.
struct GreatCircleQuarter {
    midpoint: [f64; 3],
    tangent: [f64; 3],
    center: f64,
}

impl GreatCircleQuarter {
    fn differential_at(&self, parameter: f64) -> ([f64; 3], [f64; 3]) {
        let angle = self.center + (parameter - 0.5) * std::f64::consts::FRAC_PI_2;
        let (sine, cosine) = angle.sin_cos();
        let [mx, my, mz] = self.midpoint;
        let [tx, ty, tz] = self.tangent;
        let normal = [
            mx * cosine + tx * sine,
            my * cosine + ty * sine,
            mz * cosine + tz * sine,
        ];
        let tangent = [
            tx * cosine - mx * sine,
            ty * cosine - my * sine,
            tz * cosine - mz * sine,
        ];
        (normal, tangent)
    }
}

impl DistanceCurve for GreatCircleQuarter {
    fn position(&self, parameter: f64) -> Result<Point> {
        let ([x, y, z], _) = self.differential_at(parameter);
        Ok(Point::new_raw_xy(
            y.atan2(x).to_degrees(),
            z.atan2(x.hypot(y)).to_degrees(),
        ))
    }

    fn differential(&self, parameter: f64, geodesic: &Geodesic) -> Result<SourceCurveDifferential> {
        let (normal, tangent) = self.differential_at(parameter);
        let (speed, azimuth) =
            super::normal_length::normal_direction_velocity(normal, tangent, geodesic);
        Ok(SourceCurveDifferential {
            speed: speed * std::f64::consts::FRAC_PI_2,
            azimuth,
        })
    }

    fn bounds(&self, geodesic: &Geodesic) -> Result<SourceCurveDifferentialBounds> {
        Ok(normal_curve_bounds(
            geodesic,
            std::f64::consts::FRAC_PI_2.next_up(),
        ))
    }

    fn projection(&self, _point: Point) -> Result<Option<f64>> {
        Ok(None)
    }

    fn witness_role(&self, parameter: f64) -> crate::geometry::WitnessRole {
        if parameter > 0.0 && parameter < 1.0 {
            crate::geometry::WitnessRole::Interior
        } else {
            crate::geometry::WitnessRole::Point
        }
    }

    fn pole_endpoint_minimum(&self) -> bool {
        false
    }
}

/// Spherical distance to a great circle from source-conditioned coordinates.
///
/// Keep the perpendicular and in-circle components wide until radius scaling;
/// this retains small source offsets that do not fit in a standalone angle.
fn spherical_great_circle_distance(
    frame: GeographicFrame,
    radius: crate::crs::SphereRadius,
    [start, end]: [Point; 2],
    probe: Point,
) -> Result<f64> {
    use crate::geometry::ExactDyadic;

    let from_start = crate::geographic::stereographic_source_coordinates(frame, start, probe)?;
    let from_end = crate::geographic::stereographic_source_coordinates(frame, end, probe)?;
    let ([start, end], [cx, cy, cw]) = if from_end[2].cmp(&from_start[2]).is_lt() {
        ([end, start], from_end)
    } else {
        ([start, end], from_start)
    };
    let [bx, by, _] = crate::geographic::stereographic_source_coordinates(frame, start, end)?;
    let determinant = bx.try_product(&cy)?.try_subtract(by.try_product(&cx)?)?;
    let twice_w = cw.try_product(&ExactDyadic::from_f64(2.0))?;
    let perpendicular = determinant.try_product(&twice_w)?;
    let perpendicular_squared = perpendicular.try_product(&perpendicular)?;
    let radial = cx
        .try_product(&cx)?
        .try_add(cy.try_product(&cy)?)?
        .try_subtract(cw.try_product(&cw)?)?;
    let tangent = bx
        .try_product(&cx)?
        .try_add(by.try_product(&cy)?)?
        .try_product(&twice_w)?;
    let cross_x = bx.try_product(&radial)?;
    let cross_y = by.try_product(&radial)?;
    let parallel_squared = cross_x
        .try_product(&cross_x)?
        .try_add(cross_y.try_product(&cross_y)?)?
        .try_add(tangent.try_product(&tangent)?)?;
    spherical_projected_distance(radius, &[perpendicular_squared, parallel_squared])
}

/// Intrinsic spherical distance from common-scale perpendicular/parallel squares.
fn spherical_projected_distance(
    radius: crate::crs::SphereRadius,
    [perpendicular_squared, parallel_squared]: &[crate::geometry::ExactDyadic; 2],
) -> Result<f64> {
    use crate::geometry::ExactDyadic;
    let radius = ExactDyadic::from_f64(radius.get());
    if parallel_squared.is_zero() {
        return crate::geometry::round_nonnegative_distance(
            radius.try_product(&ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2))?,
        );
    }
    let small = parallel_squared.try_product(&ExactDyadic::from_f64(1e-16))?;
    if perpendicular_squared.cmp(&small).is_lt() {
        // atan(t) differs from t by less than binary64 relative precision
        // here. Scale before the square root to retain a subnormal angle.
        let scaled = perpendicular_squared
            .try_product(&radius)?
            .try_product(&radius)?;
        return crate::geometry::round_sqrt_ratio(&scaled, parallel_squared);
    }
    let scale = if perpendicular_squared.cmp(parallel_squared).is_ge() {
        perpendicular_squared
    } else {
        parallel_squared
    };
    let perpendicular = crate::geometry::round_sqrt_ratio(perpendicular_squared, scale)?;
    let parallel = crate::geometry::round_sqrt_ratio(parallel_squared, scale)?;
    let angle = perpendicular.atan2(parallel);
    crate::geometry::round_nonnegative_distance(radius.try_product(&ExactDyadic::from_f64(angle))?)
}

/// Spherical distance to a retained minor normal arc.
///
/// Source-conditioned homogeneous directions decide whether the perpendicular
/// great-circle foot lies on the arc. Endpoint distances retain their angular
/// scale until multiplication by the selected sphere radius.
pub(crate) fn spherical_point_arc_distance(
    frame: GeographicFrame,
    radius: crate::crs::SphereRadius,
    probe: Point,
    source: [Point; 2],
) -> Result<f64> {
    let [start, end] = source;
    let Some(arc) = crate::geographic::NormalArc::from_admitted(frame, &source)? else {
        let distance = spherical_point_distance_wide(frame, radius, probe, start)?;
        return crate::geometry::round_nonnegative_distance(distance);
    };
    if let Some(projection) = arc.spherical_projection(frame, source, probe)? {
        spherical_projected_distance(radius, projection.distance_components())
    } else {
        let first = spherical_point_distance_wide(frame, radius, probe, start)?;
        let second = spherical_point_distance_wide(frame, radius, probe, end)?;
        let minimum = if first.cmp(&second).is_le() {
            first
        } else {
            second
        };
        crate::geometry::round_nonnegative_distance(minimum)
    }
}

/// Spherical point distance before binary64 narrowing.
///
/// Ordinary pairs need only a scalar central angle. Source-conditioned arc
/// construction remains the fallback for periodic and polar cases where
/// native-coordinate conditioning is needed.
pub(crate) fn spherical_point_distance_wide(
    frame: GeographicFrame,
    radius: crate::crs::SphereRadius,
    left: Point,
    right: Point,
) -> Result<crate::geometry::ExactDyadic> {
    if (left.y.abs().to_bits() == frame.pole().to_bits()
        || right.y.abs().to_bits() == frame.pole().to_bits())
        && frame.latitude_unit().recognized_period().is_some()
    {
        let latitude_difference = (right.y - left.y).abs();
        if latitude_difference.is_finite() {
            return crate::geometry::ExactDyadic::from_f64(latitude_difference)
                .try_product(&crate::geometry::ExactDyadic::from_f64(
                    frame.latitude_radians_per_unit(),
                ))?
                .try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()));
        }
    }
    if let Some(angle) = ordinary_central_angle(frame, left, right)? {
        return angle.try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()));
    }
    if let Some(angle) = principal_point_angle(frame, left, right) {
        return crate::geometry::ExactDyadic::from_f64(angle)
            .try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()));
    }
    let arc = crate::geographic::NormalArc::from_admitted(frame, &[left, right]);
    spherical_arc_distance_wide(radius, arc)
}

/// Point-only angle on conventional principal axes. Unlike a path this is
/// defined even at antipodes. Half-chord and half-sum norms keep both ends
/// of the angular range conditioned without constructing a carrier plane.
fn principal_point_angle(frame: GeographicFrame, a: Point, b: Point) -> Option<f64> {
    let axis = frame.longitude();
    axis.unit().recognized_period()?;
    frame.latitude_unit().recognized_period()?;
    let half = axis.half_period();
    let pole = frame.pole();
    if a.x.abs().max(b.x.abs()) > half || a.y.abs().max(b.y.abs()) > pole {
        return None;
    }
    let dx = (a.x - b.x).abs();
    // Near the chart seam both residuals are small. Subtracting the
    // rounded full span from a period can instead erase the separation.
    let separation = if dx > half {
        (half - a.x.abs()) + (half - b.x.abs())
    } else {
        dx
    };
    let lon = axis.radians_per_unit() * 0.5;
    let (s, c) = if separation > half * 0.5 {
        let (c, s) = ((half - separation) * lon).sin_cos();
        (s, c)
    } else {
        (separation * lon).sin_cos()
    };
    let lat = frame.latitude_radians_per_unit() * 0.5;
    let latitude_pair = |u: f64, v: f64| {
        // Evaluate the cosine of a near-polar mean from the distances to
        // the pole, not by argument reduction of a rounded right angle.
        if u.is_sign_negative() == v.is_sign_negative() && (u + v).abs() > pole {
            let residual = ((pole - u.abs()) + (pole - v.abs())) * lat;
            let (cosine, sine) = residual.sin_cos();
            (sine.copysign(u), cosine)
        } else {
            ((u + v) * lat).sin_cos()
        }
    };
    let (sd, cd) = latitude_pair(a.y, -b.y);
    let (sm, cm) = latitude_pair(a.y, b.y);
    let chord = (sd * c).hypot(cm * s);
    let sum = (cd * c).hypot(sm * s);
    // Subnormal products may need the existing wide radius-scaled lane.
    (chord > f64::MIN_POSITIVE.sqrt()).then(|| 2.0 * chord.atan2(sum))
}

/// Minor-arc extent for ordinary native pairs, without constructing a path.
/// Polar, periodic and near-antipodal pairs decline so the caller can distinguish
/// a point distance (defined at antipodes) from an arc (undefined there).
fn ordinary_central_angle(
    frame: GeographicFrame,
    left: Point,
    right: Point,
) -> Result<Option<crate::geometry::ExactDyadic>> {
    SphericalPointAngles::new(frame)
        .measure([left.x, right.x], [left.y, right.y])
        .map(|(angle, scale)| {
            let angle = crate::geometry::ExactDyadic::from_f64(angle);
            if scale.to_bits() == 1.0_f64.to_bits() {
                Ok(angle)
            } else {
                angle.try_product(&crate::geometry::ExactDyadic::from_f64(scale))
            }
        })
        .transpose()
}

/// Frame constants for measuring a run of ordinary spherical endpoint pairs.
/// Period interpretation is resolved once, not once per edge of a column.
pub(super) struct SphericalPointAngles {
    half_period: f64,
    ordinary_latitude: f64,
    lon_unit: f64,
    lat_unit: f64,
}

impl SphericalPointAngles {
    pub(super) fn new(frame: GeographicFrame) -> Self {
        let longitude = frame.longitude();
        Self {
            half_period: longitude.half_period(),
            ordinary_latitude: frame.pole() * 0.9,
            lon_unit: longitude.radians_per_unit(),
            lat_unit: frame.latitude_radians_per_unit(),
        }
    }

    // Read only by the AVX2 kernel; the portable path uses the fields directly.
    #[cfg(target_arch = "x86_64")]
    #[inline]
    pub(super) const fn half_period(&self) -> f64 {
        self.half_period
    }

    #[cfg(target_arch = "x86_64")]
    #[inline]
    pub(super) const fn ordinary_latitude(&self) -> f64 {
        self.ordinary_latitude
    }

    #[cfg(target_arch = "x86_64")]
    #[inline]
    pub(super) const fn lon_unit(&self) -> f64 {
        self.lon_unit
    }

    #[cfg(target_arch = "x86_64")]
    #[inline]
    pub(super) const fn lat_unit(&self) -> f64 {
        self.lat_unit
    }

    /// Return the angle and its power-of-two scale; uncertain or nonordinary
    /// pairs stay with the original path or point-distance owner.
    pub(super) fn measure(&self, [x0, x1]: [f64; 2], [y0, y1]: [f64; 2]) -> Option<(f64, f64)> {
        let dx = x1 - x0;
        let dy = y1 - y0;
        if !dx.is_finite()
            || !dy.is_finite()
            || dx.abs() > self.half_period
            || y0.abs().max(y1.abs()) >= self.ordinary_latitude
        {
            return None;
        }
        let Self {
            lon_unit, lat_unit, ..
        } = *self;
        let latitude = y0 * lat_unit;
        let delta_lon = dx * lon_unit;
        let delta_lat = dy * lat_unit;
        if delta_lon.abs().max(delta_lat.abs()) < 1e-8 {
            // Preserve subnormal native differences until the selected radius has
            // been applied. Powers of two change their scale without rounding.
            let tiny = delta_lon.abs().max(delta_lat.abs()) < f64::MIN_POSITIVE.sqrt();
            let expand = if tiny {
                f64::from_bits((1023_u64 + 512) << 52)
            } else {
                1.0
            };
            let scale = if tiny {
                f64::from_bits((1023_u64 - 512) << 52)
            } else {
                1.0
            };
            let east = (dx * expand) * lon_unit * (latitude + delta_lat * 0.5).cos();
            let north = (dy * expand) * lat_unit;
            let angle = east.hypot(north);
            if (angle.is_normal() || (dx.abs().to_bits() == 0 && dy.abs().to_bits() == 0))
                && (dx.abs().to_bits() == 0 || east.abs().to_bits() != 0)
                && (dy.abs().to_bits() == 0 || north.abs().to_bits() != 0)
            {
                return Some((angle, scale));
            }
            return None;
        }
        if delta_lat.abs().max(delta_lon.abs()) <= 0.08 {
            // For local arcs replace cos(lat0)*cos(lat1) by
            // cos(midlat)^2 - sin(delta_lat/2)^2. Only the midpoint needs
            // argument reduction. Here |half_delta| <= 0.04 and h <=
            // 0.0032. Relative truncation in each series is below 2e-17;
            // floating-point evaluation, not truncation, limits accuracy.
            let sin_half = |delta: f64| {
                let x = 0.5 * delta;
                let x2 = x * x;
                x * (1.0 + x2 * (-1.0 / 6.0 + x2 * (1.0 / 120.0 - x2 / 5040.0)))
            };
            let a = sin_half(delta_lat);
            let b = sin_half(delta_lon);
            let c = local_midpoint_cosine(latitude + 0.5 * delta_lat) * b;
            let h = (a * a) * (1.0 - b * b) + c * c;
            let correction = 1.0
                + h * (1.0 / 6.0
                    + h * (3.0 / 40.0
                        + h * (5.0 / 112.0 + h * (35.0 / 1152.0 + h * (63.0 / 2816.0)))));
            let angle = 2.0 * h.sqrt() * correction;
            return Some((angle, 1.0));
        }
        let half_lat = (delta_lat * 0.5).sin();
        let half_lon = (delta_lon * 0.5).sin();
        let haversine =
            half_lat * half_lat + latitude.cos() * (y1 * lat_unit).cos() * half_lon * half_lon;
        if !(0.0..0.99).contains(&haversine) {
            return None;
        }
        Some((2.0 * haversine.sqrt().atan2((1.0 - haversine).sqrt()), 1.0))
    }
}

/// Midlatitude scale for ordinary short arcs. These inputs are already in
/// radians; do not apply this series to general angles or to certified signs.
fn local_midpoint_cosine(latitude: f64) -> f64 {
    let x2 = latitude * latitude;
    if x2 > 1.0 {
        return latitude.cos();
    }
    // Through x^18, the absolute omitted term is at most 1/20! on this
    // interval and cos(x) stays above 0.54. Pair the even-power terms so
    // the compiler need not execute a single long multiply/add chain.
    let x4 = x2 * x2;
    let a = 1.0 / 24.0 - x2 * (1.0 / 720.0);
    let b = 1.0 / 40_320.0 - x2 * (1.0 / 3_628_800.0);
    let c = 1.0 / 479_001_600.0 - x2 * (1.0 / 87_178_291_200.0);
    let d = 1.0 / 20_922_789_888_000.0 - x2 * (1.0 / 6_402_373_705_728_000.0);
    (1.0 - 0.5 * x2) + x4 * ((a + x4 * b) + (x4 * x4) * (c + x4 * d))
}

fn spherical_arc_distance_wide(
    radius: crate::crs::SphereRadius,
    arc: Result<Option<crate::geographic::NormalArc>>,
) -> Result<crate::geometry::ExactDyadic> {
    let angle = match arc {
        Ok(Some(arc)) => arc.angle().clone(),
        Ok(None) => crate::geometry::ExactDyadic::zero(),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
                )
            ) =>
        {
            crate::geometry::ExactDyadic::from_f64(std::f64::consts::PI)
        },
        Err(error) => return Err(error),
    };
    angle.try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()))
}

/// Admit the original endpoints of a unique cross-track reference circle.
pub(crate) fn admit_cross_track_source(
    frame: GeographicFrame,
    source: [Point; 2],
) -> Result<crate::geographic::NormalArc> {
    let [start, end] = source;
    for point in [start, end] {
        frame
            .to_geodesic_point(point)
            .map_err(|_| invalid_lonlat_error(point.x, point.y))?;
    }
    let invalid_reference = || {
        crate::geometry::GeometryErrorKind::message(
            "cross_track_distance requires start and end points that define a unique great circle; coincident and antipodal endpoints are invalid",
        )
    };
    let arc = match crate::geographic::NormalArc::from_admitted(frame, &source) {
        Ok(Some(arc)) => arc,
        Ok(None) => return Err(invalid_reference()),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
                )
            ) =>
        {
            return Err(invalid_reference());
        },
        Err(error) => return Err(error),
    };
    Ok(arc)
}

/// Signed selected-surface distance to the complete directed normal great circle.
///
/// The admitted source records determine the circle independently of the
/// measuring surface. The point-to-curve optimizer searches four consecutive
/// quarter turns of that original conditioned circle.
pub(crate) fn normal_great_circle_distance(
    metric: &crate::crs::GeodesicMetric,
    probe: Point,
    source: [Point; 2],
) -> Result<f64> {
    use crate::geometry::GeodesicMetric as _;

    let [start, end] = source;
    let arc = admit_cross_track_source(metric.frame, source)?;
    metric
        .frame
        .to_geodesic_point(probe)
        .map_err(|_| invalid_lonlat_error(probe.x, probe.y))?;
    let sign = crate::geographic::source_triangle_orientation(metric.frame, [start, end, probe])?;
    if sign == ExactSign::Zero {
        return Ok(0.0);
    }
    if let Some(radius) = metric.spherical_radius() {
        let distance = spherical_great_circle_distance(metric.frame, radius, source, probe)?;
        return Ok(crate::geometry::canonicalize_zero(
            if sign == ExactSign::Negative {
                -distance
            } else {
                distance
            },
        ));
    }
    let mut best = f64::INFINITY;
    let mut scratch = PointEdgeScratch::new();
    let (midpoint, tangent) = arc.differential(0.0);
    for center in [
        -std::f64::consts::PI,
        -std::f64::consts::FRAC_PI_2,
        0.0,
        std::f64::consts::FRAC_PI_2,
    ] {
        let quarter = GreatCircleQuarter {
            midpoint,
            tangent,
            center,
        };
        match point_curve_query(
            &metric.geodesic,
            metric.frame,
            probe,
            &quarter,
            0.0,
            PointEdgeQuery::Minimum { cutoff: best },
            metric.geodesic_numerical_policy(),
            None,
            &mut scratch,
        )? {
            PointEdgeQueryResult::Minimum(minimum) => {
                if minimum.distance.is_nan() {
                    return Err(crate::crs::CrsError::message(
                        "cross_track_distance produced an undefined numerical estimate",
                    ));
                }
                best = best.min(minimum.distance);
            },
            PointEdgeQueryResult::Excluded => {},
            PointEdgeQueryResult::Within { .. }
            | PointEdgeQueryResult::Contact
            | PointEdgeQueryResult::Outside { .. }
            | PointEdgeQueryResult::OutsideZero { .. }
            | PointEdgeQueryResult::Unresolved { .. } => {
                unreachable!("minimum queries return a minimum or exclusion")
            },
        }
    }
    Ok(crate::geometry::canonicalize_zero(
        if sign == ExactSign::Negative {
            -best
        } else {
            best
        },
    ))
}

/// Search the actual normal-sphere source arc under the selected spheroid.
pub(crate) fn point_normal_arc_query(
    geodesic: &Geodesic,
    point: Point,
    curve: &NormalDistanceCurve,
    query: PointEdgeQuery,
    policy: GeodesicNumericalPolicy,
    scratch: &mut PointEdgeScratch,
) -> Result<PointEdgeQueryResult> {
    point_curve_query(
        geodesic,
        curve.frame,
        point,
        curve,
        0.0,
        query,
        policy,
        None,
        scratch,
    )
}

/// Search an original section to a requested physical distance gap.
///
/// The returned minimum retains its lower bound when the work allowance or
/// floating-point parameter resolution prevents reaching the requested gap.
pub(crate) fn point_normal_section_bounds<const WITNESS: bool>(
    geodesic: &Geodesic,
    point: Point,
    section: &NormalDistanceSection<'_>,
    cutoff: f64,
    absolute_error: f64,
    policy: GeodesicNumericalPolicy,
    scratch: &mut PointEdgeScratch,
) -> Result<PointEdgeQueryResult> {
    debug_assert!(absolute_error.is_finite() && absolute_error >= 0.0);
    debug_assert_eq!(geodesic.f.to_bits(), section.unit_geodesic.f.to_bits());
    point_curve_query(
        geodesic,
        section.curve.frame,
        point,
        section,
        0.0,
        if WITNESS {
            PointEdgeQuery::Nearest { cutoff }
        } else {
            PointEdgeQuery::Minimum { cutoff }
        },
        policy,
        Some(absolute_error),
        scratch,
    )
}

/// Search a locally conditioned section of an original normal-sphere arc.
///
/// The returned parameter belongs to the section, not to the original edge.
/// Projected endpoint inverses are numerical estimates and are not source
/// ordinate certificates.
pub(crate) fn point_normal_section_query(
    geodesic: &Geodesic,
    point: Point,
    section: &NormalDistanceSection<'_>,
    query: PointEdgeQuery,
    policy: GeodesicNumericalPolicy,
    scratch: &mut PointEdgeScratch,
) -> Result<PointEdgeQueryResult> {
    debug_assert_eq!(geodesic.f.to_bits(), section.unit_geodesic.f.to_bits());
    point_curve_query(
        geodesic,
        section.curve.frame,
        point,
        section,
        0.0,
        query,
        policy,
        None,
        scratch,
    )
}

fn point_curve_query(
    geodesic: &Geodesic,
    frame: GeographicFrame,
    point: Point,
    edge: &impl DistanceCurve,
    envelope_lower: f64,
    query: PointEdgeQuery,
    policy: GeodesicNumericalPolicy,
    requested_gap: Option<f64>,
    scratch: &mut PointEdgeScratch,
) -> Result<PointEdgeQueryResult> {
    scratch.clear();
    let policy = policy.with_source_displacement(edge.sampling_displacement(geodesic)?);
    let source_point = point;
    let point = frame
        .to_geodesic_point(point)
        .expect("geographic point was admitted before chart-edge distance");

    let (cutoff, threshold, locate) = match query {
        PointEdgeQuery::Minimum { cutoff } | PointEdgeQuery::Nearest { cutoff } => {
            (cutoff, None, false)
        },
        PointEdgeQuery::Locate { cutoff } => (cutoff, None, true),
        PointEdgeQuery::Dwithin { limit } => {
            if limit.is_nan() {
                return Err(crate::crs::CrsError::message(
                    "geodesic dwithin limit is not finite",
                ));
            }
            if limit < 0.0 || limit.is_infinite() && limit.is_sign_negative() {
                return Ok(PointEdgeQueryResult::Outside {
                    lower_bound: 0.0,
                    evaluations: 0,
                });
            }
            if limit.is_infinite() {
                return Ok(PointEdgeQueryResult::Within { evaluations: 0 });
            }
            (f64::INFINITY, Some(limit), false)
        },
    };
    let ranks_witness = matches!(
        query,
        PointEdgeQuery::Nearest { .. } | PointEdgeQuery::Locate { .. }
    );

    if threshold == Some(0.0) {
        match edge.native_membership(source_point)? {
            Some(true) => return Ok(PointEdgeQueryResult::Contact),
            Some(false) => return Ok(PointEdgeQueryResult::OutsideZero { evaluations: 0 }),
            None => {},
        }
    }
    if threshold.is_some()
        && policy.source_displacement() > 0.0
        && edge.native_membership(source_point)? == Some(true)
    {
        return Ok(PointEdgeQueryResult::Contact);
    }
    if envelope_lower >= cutoff {
        return Ok(PointEdgeQueryResult::Excluded);
    }
    if let Some(limit) = threshold
        && envelope_lower > limit
    {
        return Ok(PointEdgeQueryResult::Outside {
            lower_bound: envelope_lower,
            evaluations: 0,
        });
    }
    let native_lower = if geodesic.f == 0.0 && edge.native_sampling() == NativeSampling::ExactAffine
    {
        spherical_chart_native_lower(edge, frame, source_point, geodesic.a, [0.0, 1.0])?
    } else if geodesic.f == 0.0 {
        (edge.coarse_spherical_lower(point, geodesic.a) - policy.backend_floor())
            .next_down()
            .max(0.0)
    } else {
        0.0
    };
    let envelope_lower = envelope_lower.max(native_lower);
    if envelope_lower >= cutoff {
        return Ok(PointEdgeQueryResult::Excluded);
    }
    if let Some(limit) = threshold
        && envelope_lower > limit
    {
        return Ok(PointEdgeQueryResult::Outside {
            lower_bound: envelope_lower,
            evaluations: 0,
        });
    }

    let midpoint_derivative = edge.differential(0.5, geodesic)?;
    if midpoint_derivative.speed == 0.0
        && (edge.is_stationary() || edge.bounds(geodesic)?.speed == 0.0)
    {
        let target = edge.position(0.0)?;
        let distance =
            conditioned_curve_distance(geodesic, frame, source_point, point, target, edge, 0.0)?;
        if !edge.is_stationary() {
            // A nonzero source interval can have an underflowed physical
            // speed. Its endpoint is a witness, but not a lower bound for the
            // whole interval.
            if let Some(limit) = threshold {
                if limit > 0.0 && policy.attained_upper(distance) <= limit {
                    return Ok(PointEdgeQueryResult::Within { evaluations: 1 });
                }
                let speed_bound = edge.bounds(geodesic)?.speed;
                let lower = CertifiedInterval::exact(distance)
                    .sub(CertifiedInterval::exact(policy.backend_floor()))
                    .sub(CertifiedInterval::exact(speed_bound))
                    .lower()
                    .max(0.0);
                if lower > limit {
                    return Ok(PointEdgeQueryResult::Outside {
                        lower_bound: lower,
                        evaluations: 1,
                    });
                }
                return Ok(PointEdgeQueryResult::Unresolved {
                    lower_bound: 0.0,
                    evaluations: 1,
                });
            }
            return Ok(PointEdgeQueryResult::Minimum(PointEdgeMinimum {
                distance,
                parameter: 0.0,
                origin: PointEdgeSampleOrigin::Start,
                lower_bound: 0.0,
                evaluations: 1,
                budget_exhausted: true,
            }));
        }
        if threshold == Some(0.0) && distance == 0.0 {
            return Ok(PointEdgeQueryResult::Unresolved {
                lower_bound: 0.0,
                evaluations: 1,
            });
        }
        if threshold.is_none() && distance == 0.0 {
            return Ok(finalize_query(
                PointEdgeMinimum {
                    distance,
                    parameter: 0.0,
                    origin: PointEdgeSampleOrigin::Start,
                    lower_bound: 0.0,
                    evaluations: 1,
                    budget_exhausted: true,
                },
                cutoff,
                None,
            ));
        }
        return Ok(direct_curve_result(
            distance,
            0.0,
            PointEdgeSampleOrigin::Start,
            1,
            cutoff,
            threshold,
            policy,
            geodesic.f == 0.0 && edge.native_sampling() != NativeSampling::Numerical,
        ));
    }

    if edge.pole_endpoint_minimum() && GeodeticPole::at_degrees(point.y).is_some() {
        let start = edge.position(0.0)?;
        let end = edge.position(1.0)?;
        let use_end = if point.y > 0.0 {
            end.y > start.y
        } else {
            end.y < start.y
        };
        let (target, parameter, origin) = if use_end {
            (end, 1.0, PointEdgeSampleOrigin::End)
        } else {
            (start, 0.0, PointEdgeSampleOrigin::Start)
        };
        let distance = conditioned_curve_distance(
            geodesic,
            frame,
            source_point,
            point,
            target,
            edge,
            parameter,
        )?;
        if distance == 0.0 {
            if threshold == Some(0.0) {
                return Ok(PointEdgeQueryResult::Unresolved {
                    lower_bound: 0.0,
                    evaluations: 1,
                });
            }
            if threshold.is_none() {
                return Ok(finalize_query(
                    PointEdgeMinimum {
                        distance,
                        parameter,
                        origin,
                        lower_bound: 0.0,
                        evaluations: 1,
                        budget_exhausted: true,
                    },
                    cutoff,
                    None,
                ));
            }
        }
        return Ok(direct_curve_result(
            distance,
            parameter,
            origin,
            1,
            cutoff,
            threshold,
            policy,
            geodesic.f == 0.0 && edge.native_sampling() != NativeSampling::Numerical,
        ));
    }

    let (d0, azimuth0) = sample_with_source(geodesic, frame, source_point, point, edge, 0.0)?;
    if let Some(limit) = threshold
        && policy.attained_upper(d0) <= limit
    {
        if limit == 0.0 && d0 == 0.0 {
            return Ok(PointEdgeQueryResult::Unresolved {
                lower_bound: 0.0,
                evaluations: 1,
            });
        }
        return Ok(PointEdgeQueryResult::Within { evaluations: 1 });
    }
    let (d1, azimuth1) = sample_with_source(geodesic, frame, source_point, point, edge, 1.0)?;
    if let Some(limit) = threshold
        && policy.attained_upper(d1) <= limit
    {
        if limit == 0.0 && d1 == 0.0 {
            return Ok(PointEdgeQueryResult::Unresolved {
                lower_bound: 0.0,
                evaluations: 2,
            });
        }
        return Ok(PointEdgeQueryResult::Within { evaluations: 2 });
    }
    let mut best = if d0 <= d1 {
        PointEdgeMinimum {
            distance: d0,
            parameter: 0.0,
            origin: PointEdgeSampleOrigin::Start,
            lower_bound: 0.0,
            evaluations: 2,
            budget_exhausted: false,
        }
    } else {
        PointEdgeMinimum {
            distance: d1,
            parameter: 1.0,
            origin: PointEdgeSampleOrigin::End,
            lower_bound: 0.0,
            evaluations: 2,
            budget_exhausted: false,
        }
    };
    // Witness ties must not change the numerical anchor used by correction.
    let mut witness = (best.parameter, best.origin);
    if best.distance == 0.0 {
        best.lower_bound = 0.0;
        best.budget_exhausted = true;
        return Ok(finalize_sampled_query(best, cutoff, threshold, policy));
    }

    let start_derivative = edge.differential(0.0, geodesic)?;
    let end_derivative = edge.differential(1.0, geodesic)?;
    let derivative_bounds = edge.bounds(geodesic)?;
    // Exact native spherical samples use the wide point kernel. Its numerical
    // scale is the sampled distance and the complete curve travel, rather than
    // the measuring sphere's radius. Keep the ellipsoidal inverse policy for
    // curves which cannot supply those positions.
    let policy = if geodesic.f == 0.0 && edge.native_sampling() != NativeSampling::Numerical {
        let scale = (d0.max(d1) + derivative_bounds.speed).next_up();
        let scale = if scale.is_nan() { f64::INFINITY } else { scale };
        GeodesicNumericalPolicy::local_sphere(scale)
            .with_source_displacement(policy.source_displacement())
    } else {
        policy
    };
    let native_bounds = (policy.uses_local_sphere()
        && edge.native_sampling() == NativeSampling::ExactAffine)
        .then_some((edge, frame, source_point, native_lower));
    let g0 = distance_derivative(start_derivative, d0, azimuth0);
    let g1 = distance_derivative(end_derivative, d1, azimuth1);
    let initial = IntervalEndpoints {
        t0: 0.0,
        d0,
        g0,
        t1: 1.0,
        d1,
        g1,
    };
    if let Some((distance, parameter, lower_bound)) =
        secant_monotone_endpoint_minimum(initial, derivative_bounds, geodesic, policy)
    {
        return Ok(finalize_sampled_query(
            PointEdgeMinimum {
                distance,
                parameter,
                origin: if parameter.to_bits() == 0.0_f64.to_bits() {
                    PointEdgeSampleOrigin::Start
                } else {
                    PointEdgeSampleOrigin::End
                },
                lower_bound,
                evaluations: best.evaluations,
                budget_exhausted: false,
            },
            cutoff,
            threshold,
            policy,
        ));
    }
    if threshold.is_some()
        && let Some((distance, parameter)) =
            monotone_endpoint_minimum(initial, derivative_bounds, geodesic, policy)
    {
        return Ok(direct_result(
            distance,
            parameter,
            PointEdgeSampleOrigin::Interior,
            best.evaluations,
            cutoff,
            threshold,
        ));
    }
    let mut best_correction = 0.0;
    let mut resolved_lower_bound = f64::INFINITY;
    // A source-curve projection can improve locate's frontier before
    // refinement. The objective bound does not qualify the returned source
    // parameter or certify agreement with another source's measure.
    let proposal = if locate {
        if let Some(parameter) = edge.projection(source_point)?
            && parameter > 0.0
            && parameter < 1.0
        {
            let (distance, azimuth) =
                sample_with_source(geodesic, frame, source_point, point, edge, parameter)?;
            best.evaluations = best.evaluations.wrapping_add(1);
            if ranks_witness {
                update_witness_parameter(&best, &mut witness, distance, parameter, edge);
            }
            update_minimum(&mut best, distance, parameter);
            if best.distance == 0.0 {
                best.lower_bound = 0.0;
                best.budget_exhausted = true;
                if ranks_witness {
                    best.parameter = witness.0;
                    best.origin = witness.1;
                }
                return Ok(finalize_sampled_query(best, cutoff, threshold, policy));
            }
            Some(IntervalEndpoints {
                t0: 0.0,
                d0,
                g0,
                t1: parameter,
                d1: distance,
                g1: distance_derivative(edge.differential(parameter, geodesic)?, distance, azimuth),
            })
        } else {
            None
        }
    } else {
        None
    };
    if let Some(left) = proposal {
        let parameter = left.t1;
        let right = IntervalEndpoints {
            t0: parameter,
            d0: left.d1,
            g0: left.g1,
            t1: 1.0,
            d1,
            g1,
        };
        push_interval(
            scratch,
            left,
            derivative_bounds,
            geodesic,
            policy,
            native_bounds,
        )?;
        push_interval(
            scratch,
            right,
            derivative_bounds,
            geodesic,
            policy,
            native_bounds,
        )?;
    } else {
        push_interval(
            scratch,
            initial,
            derivative_bounds,
            geodesic,
            policy,
            native_bounds,
        )?;
    }

    loop {
        let Some(mut interval) = scratch.frontier.pop() else {
            best.lower_bound = resolved_lower_bound.min(best.distance);
            break;
        };
        // The same floor applies to every interval, so this maximum preserves
        // the frontier's lower-bound ordering.
        interval.lower_bound = interval.lower_bound.max(native_lower);
        if let Some(limit) = threshold
            && interval.lower_bound > limit
        {
            best.lower_bound = interval
                .lower_bound
                .min(best.distance)
                .min(resolved_lower_bound);
            return Ok(PointEdgeQueryResult::Outside {
                lower_bound: best.lower_bound,
                evaluations: best.evaluations,
            });
        }
        if let Some((_, _, lower_bound)) = secant_monotone_endpoint_minimum(
            IntervalEndpoints {
                t0: interval.t0,
                d0: interval.d0,
                g0: interval.g0,
                t1: interval.t1,
                d1: interval.d1,
                g1: interval.g1,
            },
            derivative_bounds,
            geodesic,
            policy,
        ) {
            // Both endpoints were already sampled; the certificate closes this
            // interval without turning its lower bound into another witness.
            resolved_lower_bound = resolved_lower_bound.min(lower_bound);
            continue;
        }
        if let Some(limit) = threshold
            && let Some((distance, _parameter)) = monotone_endpoint_minimum(
                IntervalEndpoints {
                    t0: interval.t0,
                    d0: interval.d0,
                    g0: interval.g0,
                    t1: interval.t1,
                    d1: interval.d1,
                    g1: interval.g1,
                },
                derivative_bounds,
                geodesic,
                policy,
            )
        {
            if policy.attained_upper(distance) <= limit {
                if limit == 0.0 && distance == 0.0 {
                    return Ok(PointEdgeQueryResult::Unresolved {
                        lower_bound: 0.0,
                        evaluations: best.evaluations,
                    });
                }
                return Ok(PointEdgeQueryResult::Within {
                    evaluations: best.evaluations,
                });
            }
            resolved_lower_bound = resolved_lower_bound.min(
                (distance - policy.source_displacement())
                    .next_down()
                    .max(0.0),
            );
            continue;
        }
        // Zero requests the highest useful fidelity, not removal of backend
        // or source-position uncertainty. Retain the surviving interval when
        // that numerical floor is reached.
        if threshold.is_none()
            && interval.lower_bound
                >= best.distance
                    - requested_gap
                        .unwrap_or(0.0)
                        .max(policy.at_local_scale(best.distance).minimum_gap())
        {
            best.lower_bound = interval
                .lower_bound
                .min(best.distance)
                .min(resolved_lower_bound);
            break;
        }
        let evaluation_limit =
            if threshold.is_some() || requested_gap.is_some() || policy.uses_local_sphere() {
                evaluation_limit(scratch.frontier.len().saturating_add(1))
            } else {
                MAX_POINT_EDGE_MINIMUM_EVALUATIONS
            };
        if best.evaluations >= evaluation_limit {
            best.lower_bound = interval
                .lower_bound
                .min(best.distance)
                .min(resolved_lower_bound);
            best.budget_exhausted = true;
            if threshold.is_some() {
                return Ok(PointEdgeQueryResult::Unresolved {
                    lower_bound: best.lower_bound,
                    evaluations: best.evaluations,
                });
            }
            break;
        }

        let width = interval.t1 - interval.t0;
        let parameter = if interval.g0.is_finite()
            && interval.g1.is_finite()
            && interval.g0 < 0.0
            && interval.g1 > 0.0
        {
            let scale = interval.g0.abs().max(interval.g1);
            let from_start = -interval.g0 / scale;
            let from_end = interval.g1 / scale;
            interval.t0 + width * (from_start / (from_start + from_end)).clamp(0.1, 0.9)
        } else {
            f64::midpoint(interval.t0, interval.t1)
        };
        if !(parameter > interval.t0 && parameter < interval.t1) {
            best.lower_bound = interval
                .lower_bound
                .min(best.distance)
                .min(resolved_lower_bound);
            if threshold.is_some() {
                return Ok(PointEdgeQueryResult::Unresolved {
                    lower_bound: best.lower_bound,
                    evaluations: best.evaluations,
                });
            }
            best.budget_exhausted = true;
            break;
        }
        let (distance, azimuth) =
            sample_with_source(geodesic, frame, source_point, point, edge, parameter)?;
        best.evaluations = best.evaluations.wrapping_add(1);
        if let Some(limit) = threshold
            && policy.attained_upper(distance) <= limit
        {
            if limit == 0.0 && distance == 0.0 {
                return Ok(PointEdgeQueryResult::Unresolved {
                    lower_bound: 0.0,
                    evaluations: best.evaluations,
                });
            }
            return Ok(PointEdgeQueryResult::Within {
                evaluations: best.evaluations,
            });
        }
        if ranks_witness {
            update_witness_parameter(&best, &mut witness, distance, parameter, edge);
        }
        let improved = update_minimum(&mut best, distance, parameter);
        if best.distance == 0.0 {
            best.lower_bound = 0.0;
            best.budget_exhausted = true;
            break;
        }

        let geometry = edge.differential(parameter, geodesic)?;
        let derivative = distance_derivative(geometry, distance, azimuth);
        #[expect(
            clippy::suspicious_operation_groupings,
            reason = "the distance gradient divided by squared chart speed is the tangent projection correction"
        )]
        if improved {
            best_correction = distance * derivative / (geometry.speed * geometry.speed);
        }
        push_interval(
            scratch,
            IntervalEndpoints {
                t0: interval.t0,
                d0: interval.d0,
                g0: interval.g0,
                t1: parameter,
                d1: distance,
                g1: derivative,
            },
            derivative_bounds,
            geodesic,
            policy,
            native_bounds,
        )?;
        push_interval(
            scratch,
            IntervalEndpoints {
                t0: parameter,
                d0: distance,
                g0: derivative,
                t1: interval.t1,
                d1: interval.d1,
                g1: interval.g1,
            },
            derivative_bounds,
            geodesic,
            policy,
            native_bounds,
        )?;
    }

    if threshold.is_none()
        && best.evaluations < MAX_POINT_EDGE_MINIMUM_EVALUATIONS
        && best.parameter > 0.0
        && best.parameter < 1.0
        && best.distance > 0.0
    {
        let parameter = best.parameter - best_correction;
        if parameter > 0.0
            && parameter < 1.0
            && !crate::geometry::same_topological_coordinate(parameter, best.parameter)
        {
            let (distance, _) =
                sample_with_source(geodesic, frame, source_point, point, edge, parameter)?;
            best.evaluations = best.evaluations.wrapping_add(1);
            if ranks_witness {
                update_witness_parameter(&best, &mut witness, distance, parameter, edge);
            }
            update_minimum(&mut best, distance, parameter);
            best.lower_bound = best.lower_bound.min(best.distance);
        }
    }
    if ranks_witness {
        best.parameter = witness.0;
        best.origin = witness.1;
    }
    Ok(finalize_sampled_query(best, cutoff, threshold, policy))
}

fn finalize_sampled_query(
    best: PointEdgeMinimum,
    cutoff: f64,
    threshold: Option<f64>,
    policy: GeodesicNumericalPolicy,
) -> PointEdgeQueryResult {
    if let Some(limit) = threshold
        && policy.attained_upper(best.distance) > limit
        && best.lower_bound <= limit
    {
        return PointEdgeQueryResult::Unresolved {
            lower_bound: best.lower_bound,
            evaluations: best.evaluations,
        };
    }
    finalize_query(best, cutoff, threshold)
}

#[expect(
    clippy::float_cmp,
    reason = "witness roles apply only to equal backend measurements"
)]
fn update_witness_parameter(
    best: &PointEdgeMinimum,
    witness: &mut (f64, PointEdgeSampleOrigin),
    distance: f64,
    parameter: f64,
    edge: &impl DistanceCurve,
) {
    if distance < best.distance
        || distance == best.distance
            && edge
                .witness_role(parameter)
                .cmp_tie(edge.witness_role(witness.0), || {
                    parameter.total_cmp(&witness.0)
                })
                .is_lt()
    {
        *witness = (parameter, PointEdgeSampleOrigin::Interior);
    }
}

#[expect(
    clippy::float_cmp,
    reason = "exact attained-distance ties retain the earliest parameter on this source edge"
)]
fn update_minimum(best: &mut PointEdgeMinimum, distance: f64, parameter: f64) -> bool {
    if distance < best.distance || (distance == best.distance && parameter < best.parameter) {
        best.distance = distance;
        best.parameter = parameter;
        best.origin = PointEdgeSampleOrigin::Interior;
        true
    } else {
        false
    }
}

fn finalize_query(
    best: PointEdgeMinimum,
    cutoff: f64,
    threshold: Option<f64>,
) -> PointEdgeQueryResult {
    let lower_bound = best.lower_bound.min(best.distance);
    if let Some(limit) = threshold {
        if best.distance <= limit {
            if limit == 0.0 && best.distance == 0.0 {
                return PointEdgeQueryResult::Unresolved {
                    lower_bound: 0.0,
                    evaluations: best.evaluations,
                };
            }
            return PointEdgeQueryResult::Within {
                evaluations: best.evaluations,
            };
        }
        if lower_bound > limit {
            return PointEdgeQueryResult::Outside {
                lower_bound,
                evaluations: best.evaluations,
            };
        }
        return PointEdgeQueryResult::Unresolved {
            lower_bound,
            evaluations: best.evaluations,
        };
    }
    if lower_bound >= cutoff {
        PointEdgeQueryResult::Excluded
    } else {
        PointEdgeQueryResult::Minimum(PointEdgeMinimum {
            lower_bound,
            ..best
        })
    }
}

fn inverse_distance(point: Point, target: Point, geodesic: &Geodesic) -> f64 {
    super::ellipsoid_metric::inverse_distance(geodesic, point.x, point.y, target.x, target.y)
}

/// Detect when the backend's degree-angle rounding can materially affect a
/// spherical inverse at the local distance scale.
fn spherical_inverse_needs_conditioning(
    geodesic: &Geodesic,
    point: Point,
    target: Point,
    distance: f64,
) -> bool {
    if geodesic.f != 0.0
        || (crate::geometry::same_topological_coordinate(point.x, target.x)
            && crate::geometry::same_topological_coordinate(point.y, target.y))
    {
        return false;
    }
    if distance == 0.0 {
        return true;
    }
    // GeographicLib's inverse rounds small degree angles through this binary
    // bin before solving. Compare the actual discarded part with the local
    // distance rather than imposing a surface-wide absolute threshold.
    let discarded = |value: f64| {
        let value = value.abs();
        let bin = 1.0 / 16.0;
        if value < bin {
            (value - (bin - (bin - value))).abs()
        } else {
            0.0
        }
    };
    let raw_longitude = (point.x - target.x).abs();
    let longitude = raw_longitude.min((360.0 - raw_longitude).abs());
    let lost = discarded(point.y) + discarded(target.y) + discarded(longitude);
    let local_angle = distance / geodesic.a;
    (longitude == 0.0
        && !crate::geometry::same_topological_coordinate(point.x, target.x)
        && local_angle < 64.0 * f64::EPSILON)
        || (lost > 0.0
            && (local_angle == 0.0 || lost.to_radians() > 64.0 * f64::EPSILON * local_angle))
}

/// Detect when coordinate rounding may dominate a local spherical inverse.
fn spherical_coordinate_rounding_needs_conditioning(
    geodesic: &Geodesic,
    point: Point,
    target: Point,
    distance: f64,
) -> bool {
    if geodesic.f != 0.0 {
        return false;
    }
    let ulp = |value: f64| {
        (value.next_up() - value)
            .abs()
            .max((value - value.next_down()).abs())
    };
    let coordinate_resolution =
        (ulp(point.x) + ulp(point.y) + ulp(target.x) + ulp(target.y)).to_radians();
    let local_angle = distance / geodesic.a;
    local_angle <= 64.0 * coordinate_resolution
}

/// Recover a source-conditioned spherical distance when degree-angle rounding
/// would materially perturb the local inverse result.
fn conditioned_point_distance(geodesic: &Geodesic, point: Point, target: Point) -> Result<f64> {
    let distance = inverse_distance(point, target, geodesic);
    if spherical_inverse_needs_conditioning(geodesic, point, target, distance) {
        let radius = crate::crs::SphereRadius::new(geodesic.a)
            .expect("the admitted measuring sphere has a positive finite radius");
        return crate::geometry::round_nonnegative_distance(spherical_point_distance_wide(
            GeographicFrame::crs84(),
            radius,
            point,
            target,
        )?);
    }
    Ok(distance)
}

/// Preserve distinct native endpoints if conversion rounded them to the same
/// geographic position before the selected surface scale was applied.
fn conditioned_curve_distance(
    geodesic: &Geodesic,
    frame: GeographicFrame,
    source_point: Point,
    point: Point,
    target: Point,
    edge: &impl DistanceCurve,
    parameter: f64,
) -> Result<f64> {
    let wide_native = geodesic.f == 0.0 && edge.native_sampling() != NativeSampling::Numerical;
    let distance = if wide_native {
        None
    } else {
        Some(conditioned_point_distance(geodesic, point, target)?)
    };
    if geodesic.f == 0.0
        && (wide_native
            || distance.is_some_and(|distance| {
                !distance.is_finite()
                    || distance == 0.0
                    || spherical_coordinate_rounding_needs_conditioning(
                        geodesic, point, target, distance,
                    )
            }))
    {
        let radius = crate::crs::SphereRadius::new(geodesic.a)
            .expect("the admitted measuring sphere has a positive finite radius");
        if let Some(native) = edge.exact_native_position(parameter)? {
            let source = [
                crate::geometry::ExactDyadic::from_f64(source_point.x),
                crate::geometry::ExactDyadic::from_f64(
                    crate::geographic::Latitude::from_admitted(frame, source_point.y).get(),
                ),
            ];
            let arc = crate::geographic::NormalArc::from_admitted_native(frame, &[source, native]);
            return crate::geometry::round_nonnegative_distance(spherical_arc_distance_wide(
                radius, arc,
            )?);
        }
        if let Some(native) = edge.native_position(parameter)? {
            return crate::geometry::round_nonnegative_distance(spherical_point_distance_wide(
                frame,
                radius,
                source_point,
                native,
            )?);
        }
    }
    Ok(distance.expect("the ordinary point path produces a distance"))
}

/// Bound an affine native Chart section using its exact source endpoints.
fn spherical_chart_native_lower(
    edge: &impl DistanceCurve,
    frame: GeographicFrame,
    point: Point,
    radius: f64,
    interval: [f64; 2],
) -> Result<f64> {
    let Some(first) = edge.exact_native_position(interval[0])? else {
        return Ok(0.0);
    };
    let Some(last) = edge.exact_native_position(interval[1])? else {
        return Ok(0.0);
    };
    let endpoints = [first, last];
    Ok(
        spherical_curve_latitude_lower(&endpoints, frame, point, radius)?.max(
            spherical_chart_chord_lower(&endpoints, frame, point, radius)?,
        ),
    )
}

/// Lower-bound spherical distance by native latitude separation.
///
/// A surface path cannot be shorter than its meridional displacement. The
/// curve endpoints enclose every latitude of an affine Chart section, and
/// angular differences retain their scale until after radius multiplication.
fn spherical_curve_latitude_lower(
    endpoints: &[[crate::geometry::ExactDyadic; 2]; 2],
    frame: GeographicFrame,
    point: Point,
    radius: f64,
) -> Result<f64> {
    use crate::geometry::ExactDyadic;

    let first = endpoints[0][1].clone();
    let last = endpoints[1][1].clone();
    let latitude =
        ExactDyadic::from_f64(crate::geographic::Latitude::from_admitted(frame, point.y).get());
    let (lower, upper) = if first.cmp(&last).is_le() {
        (first, last)
    } else {
        (last, first)
    };
    let difference = if latitude.cmp(&lower).is_lt() {
        lower.try_subtract(latitude)?
    } else if latitude.cmp(&upper).is_gt() {
        latitude.try_subtract(upper)?
    } else {
        return Ok(0.0);
    };
    let exact = difference
        .try_product(&ExactDyadic::from_f64(frame.latitude_radians_per_unit()))?
        .try_product(&ExactDyadic::from_f64(radius))?;
    let rounded = crate::geometry::round_nonnegative_distance(exact.clone())?;
    let lower = if rounded.is_infinite() {
        f64::MAX
    } else if ExactDyadic::from_f64(rounded).cmp(&exact).is_gt() {
        rounded.next_down()
    } else {
        rounded
    };
    let allowance = GeodesicNumericalPolicy::local_sphere(lower).backend_floor();
    Ok((lower - allowance).next_down().max(0.0))
}

/// Bound a local affine Chart segment by its spherical chord.
///
/// The haversine chord separates latitude and longitude terms. Lower bounds
/// on their sinc and cosine factors turn the complete segment into a weighted
/// Euclidean projection in original native coordinates. If one continuous
/// longitude branch cannot be established, this optional bound declines.
fn spherical_chart_chord_lower(
    endpoints: &[[crate::geometry::ExactDyadic; 2]; 2],
    frame: GeographicFrame,
    point: Point,
    radius: f64,
) -> Result<f64> {
    use crate::geometry::ExactRational;

    let [[first_x, first_y], [last_x, last_y]] = endpoints;
    let zero = ExactRational::zero();
    let Some([first_offset, last_offset]) =
        local_longitude_offsets(frame, point.x, first_x, last_x)?
    else {
        return Ok(0.0);
    };

    let point_latitude = crate::geographic::Latitude::from_admitted(frame, point.y).get();
    let point_y = ExactRational::from_f64(point_latitude);
    let first_y = ExactRational::from_dyadic((*first_y).clone());
    let last_y = ExactRational::from_dyadic((*last_y).clone());
    let first_latitude_offset = first_y.try_subtract(&point_y)?;
    let last_latitude_offset = last_y.try_subtract(&point_y)?;
    let absolute = |value: &ExactRational| -> Result<ExactRational> {
        if value.sign() == ExactSign::Negative {
            zero.try_subtract(value)
        } else {
            Ok(value.clone())
        }
    };
    let maximum_absolute = |a: &ExactRational, b: &ExactRational| -> Result<ExactRational> {
        let a = absolute(a)?;
        let b = absolute(b)?;
        Ok(if a.try_cmp(&b)?.is_ge() { a } else { b })
    };
    let longitude_unit = ExactRational::from_f64(frame.longitude().radians_per_unit());
    let latitude_unit = ExactRational::from_f64(frame.latitude_radians_per_unit());
    let longitude_extent = maximum_absolute(&first_offset, &last_offset)?
        .try_product(&longitude_unit)?
        .round()?
        .next_up();
    let latitude_extent = maximum_absolute(&first_latitude_offset, &last_latitude_offset)?
        .try_product(&latitude_unit)?
        .round()?
        .next_up();
    // Outside the small-angle regime this lower bound is not tight enough to
    // improve the local numerical gap, so retain the ordinary frontier.
    let local_angle = 2.0 * (6.0 * GeodesicNumericalPolicy::SPHERICAL_LOCAL_RELATIVE).sqrt();
    if longitude_extent.max(latitude_extent) > local_angle {
        return Ok(0.0);
    }
    let target_cosine = spherical_cosine_lower(frame, &maximum_absolute(&first_y, &last_y)?)?;
    let probe_cosine = spherical_cosine_lower(frame, &absolute(&point_y)?)?;
    let cosine_product = target_cosine.try_product(&probe_cosine)?;
    let root = cosine_product.round_sqrt()?;
    // If the square root cannot be represented, the smaller factor remains
    // a nonnegative lower bound and retains its exact scale.
    let cosine = if root > 0.0 {
        let represented = ExactRational::from_f64(root);
        let root = if represented.try_square()?.try_cmp(&cosine_product)?.is_gt() {
            root.next_down()
        } else {
            root
        };
        ExactRational::from_f64(root)
    } else if target_cosine.try_cmp(&probe_cosine)?.is_le() {
        target_cosine
    } else {
        probe_cosine
    };
    let longitude_weight =
        longitude_unit
            .try_product(&cosine)?
            .try_product(&ExactRational::from_f64(spherical_half_sinc_lower(
                longitude_extent,
            )))?;
    let latitude_weight = latitude_unit.try_product(&ExactRational::from_f64(
        spherical_half_sinc_lower(latitude_extent),
    ))?;
    let x0 = first_offset.try_product(&longitude_weight)?;
    let x1 = last_offset.try_product(&longitude_weight)?;
    let y0 = first_latitude_offset.try_product(&latitude_weight)?;
    let y1 = last_latitude_offset.try_product(&latitude_weight)?;
    let squared = exact_origin_segment_squared([x0, y0], [x1, y1])?;
    let radius = ExactRational::from_f64(radius);
    let physical_squared = squared.try_product(&radius)?.try_product(&radius)?;
    let rounded = physical_squared.round_sqrt()?;
    let lower = if rounded.is_infinite() {
        f64::MAX
    } else if ExactRational::from_f64(rounded)
        .try_square()?
        .try_cmp(&physical_squared)?
        .is_gt()
    {
        rounded.next_down()
    } else {
        rounded
    };
    let allowance = GeodesicNumericalPolicy::local_sphere(lower).backend_floor();
    Ok((lower - allowance).next_down().max(0.0))
}

/// Lower-bound cosine using pole-relative native coordinates.
fn spherical_cosine_lower(
    frame: GeographicFrame,
    absolute_latitude: &crate::geometry::ExactRational,
) -> Result<crate::geometry::ExactRational> {
    // This practical allowance scales with the original colatitude, covering
    // ordinary input and sine rounding without erasing near-pole precision.
    const TRIGONOMETRIC_RELATIVE_ALLOWANCE: f64 = 64.0 * f64::EPSILON;

    use crate::geometry::ExactRational;

    let pole = ExactRational::from_f64(frame.pole().abs());
    if absolute_latitude.try_cmp(&pole)?.is_ge() {
        return Ok(ExactRational::zero());
    }
    let colatitude = pole
        .try_subtract(absolute_latitude)?
        .try_product(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?;
    let upper = colatitude.round()?.next_up();
    let local_angle = (6.0 * GeodesicNumericalPolicy::SPHERICAL_LOCAL_RELATIVE).sqrt();
    if upper <= local_angle {
        let squared = (upper * upper).next_up();
        let factor = (1.0 - (squared / 6.0).next_up()).next_down().max(0.0);
        return colatitude.try_product(&ExactRational::from_f64(factor));
    }
    let allowance = (upper * TRIGONOMETRIC_RELATIVE_ALLOWANCE).next_up();
    Ok(ExactRational::from_f64(
        (upper.sin() - allowance).next_down().max(0.0),
    ))
}

/// Lower-bound `sin(angle / 2) / (angle / 2)` on the admitted local range.
fn spherical_half_sinc_lower(angle: f64) -> f64 {
    let half = (angle * 0.5).next_up();
    let squared = (half * half).next_up();
    (1.0 - (squared / 6.0).next_up()).next_down().max(0.0)
}

/// Express a complete longitude interval on one shortest branch from a probe.
fn local_longitude_offsets(
    frame: GeographicFrame,
    probe: f64,
    first: &crate::geometry::ExactDyadic,
    last: &crate::geometry::ExactDyadic,
) -> Result<Option<[crate::geometry::ExactRational; 2]>> {
    use crate::geometry::ExactRational;

    let first = ExactRational::from_dyadic((*first).clone());
    let last = ExactRational::from_dyadic((*last).clone());
    let initial_offset = first.try_subtract(&ExactRational::from_f64(probe))?;
    let (offset, _) = split_rational_native_site_with_work(
        &initial_offset,
        frame.longitude().period(),
        frame.longitude().half_period(),
        &mut crate::work::Unmetered,
    )?;
    let first_offset = offset.into_owned();
    let last_offset = first_offset.try_add(&last.try_subtract(&first)?)?;
    let half = ExactRational::from_f64(frame.longitude().half_period());
    let negative_half = ExactRational::zero().try_subtract(&half)?;
    for offset in [&first_offset, &last_offset] {
        if offset.try_cmp(&negative_half)?.is_lt() || offset.try_cmp(&half)?.is_gt() {
            return Ok(None);
        }
    }
    Ok(Some([first_offset, last_offset]))
}

/// Exact squared distance from the origin to a rational segment.
fn exact_origin_segment_squared(
    [x0, y0]: [crate::geometry::ExactRational; 2],
    [x1, y1]: [crate::geometry::ExactRational; 2],
) -> Result<crate::geometry::ExactRational> {
    let dx = x1.try_subtract(&x0)?;
    let dy = y1.try_subtract(&y0)?;
    let length_squared = dx.try_square()?.try_add(&dy.try_square()?)?;
    let start_squared = x0.try_square()?.try_add(&y0.try_square()?)?;
    if length_squared.is_zero() {
        return Ok(start_squared);
    }
    let dot = x0.try_product(&dx)?.try_add(&y0.try_product(&dy)?)?;
    if dot.sign() != ExactSign::Negative {
        Ok(start_squared)
    } else if dot.try_add(&length_squared)?.sign() != ExactSign::Positive {
        x1.try_square()?.try_add(&y1.try_square()?)
    } else {
        start_squared.try_subtract(&dot.try_square()?.try_quotient(&length_squared)?)
    }
}

fn direct_result(
    distance: f64,
    parameter: f64,
    origin: PointEdgeSampleOrigin,
    evaluations: usize,
    cutoff: f64,
    threshold: Option<f64>,
) -> PointEdgeQueryResult {
    if let Some(limit) = threshold {
        return if distance <= limit {
            if limit == 0.0 && distance == 0.0 {
                PointEdgeQueryResult::Unresolved {
                    lower_bound: 0.0,
                    evaluations,
                }
            } else {
                PointEdgeQueryResult::Within { evaluations }
            }
        } else {
            PointEdgeQueryResult::Outside {
                lower_bound: distance,
                evaluations,
            }
        };
    }
    if distance >= cutoff {
        return PointEdgeQueryResult::Excluded;
    }
    PointEdgeQueryResult::Minimum(PointEdgeMinimum {
        distance,
        parameter,
        origin,
        lower_bound: distance,
        evaluations,
        budget_exhausted: false,
    })
}

/// Preserve the wide spherical point kernel's local numerical interval even
/// when the source curve has an analytic endpoint minimum.
fn direct_curve_result(
    distance: f64,
    parameter: f64,
    origin: PointEdgeSampleOrigin,
    evaluations: usize,
    cutoff: f64,
    threshold: Option<f64>,
    source_policy: GeodesicNumericalPolicy,
    local_sphere: bool,
) -> PointEdgeQueryResult {
    if !local_sphere || !distance.is_finite() {
        return direct_result(distance, parameter, origin, evaluations, cutoff, threshold);
    }
    if let Some(limit) = threshold
        && source_policy.source_displacement() > 0.0
    {
        let error = source_policy.source_displacement();
        return if source_policy.attained_upper(distance) <= limit {
            direct_result(distance, parameter, origin, evaluations, cutoff, threshold)
        } else if (distance - error).max(0.0) > limit {
            PointEdgeQueryResult::Outside {
                lower_bound: (distance - error).next_down().max(0.0),
                evaluations,
            }
        } else {
            PointEdgeQueryResult::Unresolved {
                lower_bound: (distance - error).next_down().max(0.0),
                evaluations,
            }
        };
    }
    if threshold.is_some() {
        // A threshold query retains the point kernel's ordinary numerical
        // comparison; zero-threshold source identity is handled by its caller.
        return direct_result(distance, parameter, origin, evaluations, cutoff, threshold);
    }
    let allowance = GeodesicNumericalPolicy::local_sphere(distance)
        .with_source_displacement(source_policy.source_displacement())
        .backend_floor();
    let lower = (distance - allowance).next_down().max(0.0);
    if lower >= cutoff {
        PointEdgeQueryResult::Excluded
    } else {
        PointEdgeQueryResult::Minimum(PointEdgeMinimum {
            distance,
            parameter,
            origin,
            lower_bound: lower,
            evaluations,
            budget_exhausted: false,
        })
    }
}

#[cfg(test)]
fn sample(
    geodesic: &Geodesic,
    point: Point,
    edge: &impl DistanceCurve,
    parameter: f64,
) -> crate::error::Result<(f64, f64)> {
    sample_with_source(
        geodesic,
        GeographicFrame::crs84(),
        point,
        point,
        edge,
        parameter,
    )
}

fn sample_with_source(
    geodesic: &Geodesic,
    frame: GeographicFrame,
    source_point: Point,
    point: Point,
    edge: &impl DistanceCurve,
    parameter: f64,
) -> crate::error::Result<(f64, f64)> {
    #[cfg(test)]
    if !test_counters::sampled() {
        return Err(crate::crs::CrsError::message(
            "point-edge test work limit exceeded",
        ));
    }
    let target = edge.position(parameter)?;
    let wide_native = geodesic.f == 0.0 && edge.native_sampling() != NativeSampling::Numerical;
    let inverse = if wide_native {
        None
    } else {
        let (distance, _, azimuth2) =
            inverse_distance_azimuths(geodesic, point.x, point.y, target.x, target.y);
        Some((distance, azimuth2))
    };
    if geodesic.f == 0.0
        && (wide_native
            || inverse.is_some_and(|(distance, _)| {
                spherical_inverse_needs_conditioning(geodesic, point, target, distance)
                    || spherical_coordinate_rounding_needs_conditioning(
                        geodesic, point, target, distance,
                    )
                    || !distance.is_finite()
                    || distance == 0.0
            }))
    {
        let arc = if let Some(native) = edge.exact_native_position(parameter)? {
            let source = [
                crate::geometry::ExactDyadic::from_f64(source_point.x),
                crate::geometry::ExactDyadic::from_f64(
                    crate::geographic::Latitude::from_admitted(frame, source_point.y).get(),
                ),
            ];
            crate::geographic::NormalArc::from_admitted_native(frame, &[source, native])
        } else if let Some(native) = edge.native_position(parameter)? {
            crate::geographic::NormalArc::from_admitted(frame, &[source_point, native])
        } else {
            crate::geographic::NormalArc::from_admitted(GeographicFrame::crs84(), &[point, target])
        };
        let arc = match arc {
            Ok(arc) => arc,
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
                    )
                ) =>
            {
                let radius = crate::crs::SphereRadius::new(geodesic.a)
                    .expect("the admitted measuring sphere has a positive finite radius");
                let distance = crate::geometry::round_nonnegative_distance(
                    spherical_arc_distance_wide(radius, Err(error))?,
                )?;
                let azimuth = inverse.map_or_else(
                    || inverse_distance_azimuths(geodesic, point.x, point.y, target.x, target.y).2,
                    |(_, azimuth)| azimuth,
                );
                return Ok((distance, azimuth));
            },
            Err(error) => return Err(error),
        };
        if let Some(arc) = arc {
            let radius = crate::crs::SphereRadius::new(geodesic.a)
                .expect("the admitted measuring sphere has a positive finite radius");
            let distance = crate::geometry::round_nonnegative_distance(
                arc.angle()
                    .try_product(&crate::geometry::ExactDyadic::from_f64(radius.get()))?,
            )?;
            let half_angle =
                crate::geometry::ExactRational::from_dyadic(arc.angle().clone()).round()? * 0.5;
            let (_, tangent) = arc.differential(half_angle);
            let (sin_lon, cos_lon) = target.x.to_radians().sin_cos();
            let (sin_lat, cos_lat) = target.y.to_radians().sin_cos();
            let east = -tangent[0] * sin_lon + tangent[1] * cos_lon;
            let north = -tangent[0] * sin_lat * cos_lon - tangent[1] * sin_lat * sin_lon
                + tangent[2] * cos_lat;
            return Ok((distance, east.atan2(north).to_degrees()));
        }
        return Ok((0.0, inverse.map_or(0.0, |(_, azimuth)| azimuth)));
    }
    Ok(inverse.expect("the ordinary sample path produces an inverse"))
}

fn distance_derivative(derivative: SourceCurveDifferential, distance: f64, azimuth: f64) -> f64 {
    if distance == 0.0 {
        return 0.0;
    }
    derivative.speed * (derivative.azimuth - azimuth.to_radians()).cos()
}

#[derive(Clone, Copy)]
struct IntervalEndpoints {
    t0: f64,
    d0: f64,
    g0: f64,
    t1: f64,
    d1: f64,
    g1: f64,
}

fn push_interval(
    scratch: &mut PointEdgeScratch,
    endpoints: IntervalEndpoints,
    derivative_bounds: SourceCurveDifferentialBounds,
    geodesic: &Geodesic,
    policy: GeodesicNumericalPolicy,
    native_bounds: Option<(&impl DistanceCurve, GeographicFrame, Point, f64)>,
) -> Result<()> {
    let mut lower_bound = interval_lower_bound(endpoints, derivative_bounds, geodesic, policy);
    if let Some((edge, frame, point, whole_lower)) = native_bounds {
        let native_lower = if endpoints.t0.to_bits() == 0.0_f64.to_bits()
            && endpoints.t1.to_bits() == 1.0_f64.to_bits()
        {
            whole_lower
        } else {
            spherical_chart_native_lower(edge, frame, point, geodesic.a, [
                endpoints.t0,
                endpoints.t1,
            ])?
        };
        lower_bound = lower_bound.max(native_lower);
    }
    scratch.sequence = scratch.sequence.wrapping_add(1);
    scratch.frontier.push(EdgeInterval {
        lower_bound,
        sequence: scratch.sequence,
        t0: endpoints.t0,
        d0: endpoints.d0,
        g0: endpoints.g0,
        t1: endpoints.t1,
        d1: endpoints.d1,
        g1: endpoints.g1,
    });
    Ok(())
}

fn interval_lower_bound(
    interval: IntervalEndpoints,
    derivative_bounds: SourceCurveDifferentialBounds,
    geodesic: &Geodesic,
    policy: GeodesicNumericalPolicy,
) -> f64 {
    let width = CertifiedInterval::exact(interval.t1).sub(CertifiedInterval::exact(interval.t0));
    let speed_span = CertifiedInterval::exact(derivative_bounds.speed).mul(width);
    let lipschitz_interval = CertifiedInterval::exact(interval.d0)
        .add(CertifiedInterval::exact(interval.d1))
        .sub(speed_span)
        .div(CertifiedInterval::exact(2.0));
    let lipschitz = lipschitz_interval.lower().max(0.0);
    let sample_policy = policy.at_local_scale(interval.d0.max(interval.d1));
    let endpoint_allowance = sample_policy.backend_floor().next_up();
    let hessian_allowance = sample_policy.evaluation_allowance(4.0).next_up();
    let distance_lower = lipschitz_interval
        .sub(CertifiedInterval::exact(hessian_allowance))
        .lower()
        .max(0.0);
    let distance_upper = CertifiedInterval::exact(interval.d0.max(interval.d1))
        .add(speed_span)
        .add(CertifiedInterval::exact(hessian_allowance))
        .upper();
    let second_derivative = distance_second_derivative_upper(
        derivative_bounds,
        geodesic,
        distance_lower,
        distance_upper,
    );
    let mut lower = lipschitz;
    if second_derivative.is_finite() {
        // A curve with |distance''| <= M differs from its endpoint secant by
        // at most M*width²/8. The secant's minimum is its smaller endpoint.
        // This uses source differential bounds and sampled values only: wide
        // or displaced samples do not qualify inverse-azimuth derivatives.
        let secant = CertifiedInterval::exact(interval.d0.min(interval.d1))
            .sub(
                CertifiedInterval::exact(second_derivative)
                    .mul(width.mul(width))
                    .div(CertifiedInterval::exact(8.0)),
            )
            .lower();
        lower = lower.max(secant);
    }
    if policy.uses_local_sphere() || policy.source_displacement() > 0.0 {
        return CertifiedInterval::exact(lower)
            .sub(CertifiedInterval::exact(endpoint_allowance))
            .lower()
            .max(0.0);
    }
    if second_derivative.is_finite() && interval.g0.is_finite() && interval.g1.is_finite() {
        let relative_slope_allowance = CertifiedInterval::exact(4.0).mul(CertifiedInterval::exact(
            GeodesicNumericalPolicy::BACKEND_RELATIVE,
        ));
        let slope_allowance = CertifiedInterval::exact(derivative_bounds.speed)
            .mul(relative_slope_allowance)
            .upper();
        let g0 =
            CertifiedInterval::exact(interval.g0).sub(CertifiedInterval::exact(slope_allowance));
        let g1 =
            CertifiedInterval::exact(interval.g1).sub(CertifiedInterval::exact(slope_allowance));
        let d0 = CertifiedInterval::exact(interval.d0)
            .sub(CertifiedInterval::exact(endpoint_allowance))
            .lower();
        let d1 = CertifiedInterval::exact(interval.d1)
            .sub(CertifiedInterval::exact(endpoint_allowance))
            .lower();
        let b = CertifiedInterval::exact(second_derivative);
        let zero = CertifiedInterval::exact(0.0);
        let half = CertifiedInterval::exact(2.0);

        let left_start = lower_parabola(d0, g0, b, zero);
        let right_start = lower_parabola(d1, g1, b, width.neg());
        let start = left_start.max(right_start).lower();
        let left_end = lower_parabola(d0, g0, b, width);
        let right_end = lower_parabola(d1, g1, b, zero);
        let end = left_end.max(right_end).lower();
        let mut parabola = start.min(end);

        // Both supporting parabolas share their quadratic term, so their
        // crossing is linear in the offset from the interval start.
        let slope = g0.sub(g1).sub(b.mul(width));
        let intercept = CertifiedInterval::exact(d0)
            .sub(CertifiedInterval::exact(d1))
            .add(g1.mul(width))
            .add(b.mul(width.mul(width)).div(half));
        if !slope.contains_zero() {
            let crossing = intercept.neg().div(slope);
            let domain = CertifiedInterval::from_bounds(0.0, width.upper());
            if crossing.intersects(domain) {
                let crossing = CertifiedInterval::from_bounds(
                    crossing.lower().max(0.0),
                    crossing.upper().min(width.upper()),
                );
                let left_at_crossing = lower_parabola(d0, g0, b, crossing);
                let right_offset = crossing.sub(width);
                let right_at_crossing = lower_parabola(d1, g1, b, right_offset);
                parabola = parabola.min(left_at_crossing.max(right_at_crossing).lower());
            }
        }
        lower = lower.max(parabola);
    }
    CertifiedInterval::exact(lower)
        .sub(CertifiedInterval::exact(policy.backend_floor().next_up()))
        .lower()
        .max(0.0)
}

fn distance_second_derivative_upper(
    derivative_bounds: SourceCurveDifferentialBounds,
    geodesic: &Geodesic,
    distance_lower: f64,
    distance_upper: f64,
) -> f64 {
    let distance_hessian = curvature_hessian_bound(geodesic, distance_lower, distance_upper);
    if distance_hessian.is_finite() {
        CertifiedInterval::exact(derivative_bounds.speed)
            .mul(CertifiedInterval::exact(derivative_bounds.speed))
            .mul(CertifiedInterval::exact(distance_hessian))
            .add(CertifiedInterval::exact(
                derivative_bounds.covariant_acceleration,
            ))
            .upper()
    } else {
        f64::INFINITY
    }
}

fn evaluation_limit(live_branches: usize) -> usize {
    BINARY64_MIDPOINT_DEPTH_SCALE
        .saturating_mul(live_branches.max(1))
        .min(EVALUATION_SAFETY_CEILING)
}

/// Certify an endpoint minimum without relying on sampled inverse azimuths.
///
/// If `|distance''| <= M`, every derivative differs from the interval's
/// secant slope by at most `M * width / 2`. Endpoint distance and source
/// positioning allowances are included before comparing that slope with zero.
/// The returned lower bound remains distinct from the attained endpoint value.
fn secant_monotone_endpoint_minimum(
    interval: IntervalEndpoints,
    derivative_bounds: SourceCurveDifferentialBounds,
    geodesic: &Geodesic,
    policy: GeodesicNumericalPolicy,
) -> Option<(f64, f64, f64)> {
    if !(interval.d0.is_finite()
        && interval.d1.is_finite()
        && derivative_bounds.speed.is_finite()
        && derivative_bounds.covariant_acceleration.is_finite()
        && interval.t1 > interval.t0)
    {
        return None;
    }
    let width = CertifiedInterval::exact(interval.t1).sub(CertifiedInterval::exact(interval.t0));
    let speed_span = CertifiedInterval::exact(derivative_bounds.speed).mul(width);
    let sample_policy = policy.at_local_scale(interval.d0.max(interval.d1));
    let endpoint_error = sample_policy.backend_floor().next_up();
    let hessian_error = sample_policy.evaluation_allowance(4.0).next_up();
    let lower = CertifiedInterval::exact(interval.d0)
        .add(CertifiedInterval::exact(interval.d1))
        .sub(speed_span)
        .div(CertifiedInterval::exact(2.0))
        .sub(CertifiedInterval::exact(hessian_error))
        .lower()
        .max(0.0);
    let upper = CertifiedInterval::exact(interval.d0.max(interval.d1))
        .add(speed_span)
        .add(CertifiedInterval::exact(hessian_error))
        .upper();
    let second = distance_second_derivative_upper(derivative_bounds, geodesic, lower, upper);
    if !second.is_finite() || !endpoint_error.is_finite() {
        return None;
    }
    let margin = CertifiedInterval::exact(second)
        .mul(width.mul(width))
        .div(CertifiedInterval::exact(2.0))
        .add(CertifiedInterval::exact(endpoint_error).mul(CertifiedInterval::exact(2.0)))
        .upper();
    let difference =
        CertifiedInterval::exact(interval.d1).sub(CertifiedInterval::exact(interval.d0));
    let (distance, parameter) = if difference.lower() > margin {
        (interval.d0, interval.t0)
    } else if difference.upper() < -margin {
        (interval.d1, interval.t1)
    } else {
        return None;
    };
    let lower_bound = CertifiedInterval::exact(distance)
        .sub(CertifiedInterval::exact(endpoint_error))
        .lower()
        .max(0.0);
    Some((distance, parameter, lower_bound))
}

fn monotone_endpoint_minimum(
    interval: IntervalEndpoints,
    derivative_bounds: SourceCurveDifferentialBounds,
    geodesic: &Geodesic,
    policy: GeodesicNumericalPolicy,
) -> Option<(f64, f64)> {
    if policy.uses_local_sphere() || policy.source_displacement() > 0.0 {
        return None;
    }
    if !(interval.g0.is_finite()
        && interval.g1.is_finite()
        && interval.d0.is_finite()
        && interval.d1.is_finite()
        && derivative_bounds.speed.is_finite()
        && derivative_bounds.covariant_acceleration.is_finite())
    {
        return None;
    }
    let width = CertifiedInterval::exact(interval.t1).sub(CertifiedInterval::exact(interval.t0));
    let distance_upper = CertifiedInterval::exact(interval.d0.max(interval.d1))
        .add(CertifiedInterval::exact(derivative_bounds.speed).mul(width))
        .add(CertifiedInterval::exact(policy.evaluation_allowance(4.0)))
        .upper();
    if distance_upper >= normal_radius_lower_bound(geodesic)? {
        return None;
    }

    // In this normal ball, Hessian(distance) is nonnegative. The chart curve's
    // covariant acceleration can therefore change its distance derivative by
    // at most acceleration × parameter width, without a 1/distance bound.
    let acceleration_span =
        CertifiedInterval::exact(derivative_bounds.covariant_acceleration).mul(width);
    let slope_allowance = CertifiedInterval::exact(derivative_bounds.speed)
        .mul(CertifiedInterval::exact(
            4.0 * GeodesicNumericalPolicy::BACKEND_RELATIVE,
        ))
        .upper();
    let allowance = CertifiedInterval::exact(slope_allowance);
    let start_slope = CertifiedInterval::exact(interval.g0)
        .sub(acceleration_span)
        .sub(allowance);
    if start_slope.lower() > 0.0 {
        return Some((interval.d0, interval.t0));
    }
    let end_slope = CertifiedInterval::exact(interval.g1)
        .add(acceleration_span)
        .add(allowance);
    if end_slope.upper() < 0.0 {
        return Some((interval.d1, interval.t1));
    }
    None
}

fn lower_parabola(
    distance: f64,
    slope: CertifiedInterval,
    second_derivative: CertifiedInterval,
    offset: CertifiedInterval,
) -> CertifiedInterval {
    CertifiedInterval::exact(distance)
        .add(slope.mul(offset))
        .sub(
            second_derivative
                .mul(offset.mul(offset))
                .div(CertifiedInterval::exact(2.0)),
        )
}

/// Bound the distance Hessian only inside a certified normal ball.
///
/// For an ellipsoid with semiaxes `a` and `b`, its principal curvatures are
/// bounded by `κ = max(a/b², b/a²)`. Rauch comparison places the first
/// conjugate point at least `π/κ` away. Klingenberg's alternative is half the
/// length of a geodesic loop; Fenchel's total-curvature theorem, allowing a
/// `π` corner at the loop base, bounds that loop length below by `π/κ`.
/// Therefore the injectivity radius is at least `π/(2κ)`. Before that radius,
/// Hessian comparison with Euclidean space and the nonnegative Gaussian
/// curvature gives `0 <= Hess(distance) <= 1/r`.
///
/// `distance_lower` and `distance_upper` must already enclose every distance
/// in the interval, including the backend allowance.
pub(super) fn curvature_hessian_bound(
    geodesic: &Geodesic,
    distance_lower: f64,
    distance_upper: f64,
) -> f64 {
    if !(distance_lower.is_finite() && distance_lower > 0.0 && distance_upper.is_finite())
        || normal_radius_lower_bound(geodesic).is_none_or(|radius| distance_upper >= radius)
    {
        return f64::INFINITY;
    }
    CertifiedInterval::exact(1.0)
        .div(CertifiedInterval::exact(distance_lower))
        .upper()
}

/// Conservative radius of a normal ball on the admitted ellipsoid.
///
/// The result has the length units of `geodesic.a` and already includes the
/// `π/2` factor from the maximum principal-curvature bound. It is not a
/// principal radius of curvature to which callers should apply that factor.
///
/// Absence leaves the bound unavailable; it does not mean a larger disk or
/// another construction is unsupported.
pub(crate) fn normal_radius_lower_bound(geodesic: &Geodesic) -> Option<f64> {
    let one = CertifiedInterval::exact(1.0);
    let flattening = CertifiedInterval::exact(geodesic.f);
    let c = one.sub(flattening.mul(CertifiedInterval::exact(2.0).sub(flattening)));
    if c.lower() <= 0.0 {
        return None;
    }
    let semi_major = CertifiedInterval::exact(geodesic.a);
    let d_max = 1.0_f64.max(c.upper());
    let d_max_root = CertifiedInterval::exact(d_max).sqrt();
    let minimum_meridian_radius = semi_major
        .mul(CertifiedInterval::exact(c.lower()))
        .div(CertifiedInterval::exact(d_max).mul(d_max_root))
        .lower();
    let meridian_curvature =
        CertifiedInterval::exact(1.0).div(CertifiedInterval::exact(minimum_meridian_radius));
    let semi_minor = semi_major.mul(c.sqrt());
    let semi_major_squared = semi_major.mul(semi_major);
    let semi_minor_squared = semi_minor.mul(semi_minor);
    let equatorial = semi_major.div(semi_minor_squared);
    let polar = semi_minor.div(semi_major_squared);
    // Mmin supplies the same meridional principal-curvature extremum as one of
    // the semiaxis terms, with its own outward scale enclosure.
    let maximum_principal_curvature = equatorial.max(polar).max(meridian_curvature);
    let injectivity_radius_lower = CertifiedInterval::from_bounds(PI_LOWER, PI_UPPER)
        .div(CertifiedInterval::exact(2.0).mul(maximum_principal_curvature))
        .lower();
    (injectivity_radius_lower.is_finite() && injectivity_radius_lower > 0.0)
        .then_some(injectivity_radius_lower)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use geographiclib_rs::InverseGeodesic as _;

    use super::*;
    use crate::crs::GeodesicMetric as EllipsoidChartMetric;
    use crate::crs::geodesic::AuthalicSeries;
    use crate::geometry::ChartMetric as _;

    mod bounds;
    mod budget;
    mod minima;
    mod support;
    mod threshold;

    use support::*;
}
