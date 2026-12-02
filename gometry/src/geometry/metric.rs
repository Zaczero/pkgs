//! Physical metric primitives, original-curve query outcomes and numerical policy.

use crate::crs::ChartEdge;
use crate::error::Result;
use crate::geographic::{GeodeticPole, GeographicFrame};
use crate::geometry::interval::Interval;
use crate::geometry::{GeographicAreaDensity, Point, Segment, Shape};
use crate::work::Work;

/// Round a nonnegative wide physical distance, publishing true overflow as infinity.
///
/// The caller establishes nonnegativity; other arithmetic errors propagate.
pub(crate) fn round_nonnegative_distance(distance: crate::geometry::ExactDyadic) -> Result<f64> {
    match crate::geometry::ExactRational::from_dyadic(distance).round() {
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::ExactCoordinateOutOfRange
                )
            ) =>
        {
            Ok(f64::INFINITY)
        },
        result => result,
    }
}

/// Numerical quality budgets for geodesic and wide spherical searches.
///
/// Ellipsoidal inverse allowances scale with the semi-major axis. A spherical
/// local policy instead uses the physical scale of the distances being
/// evaluated; callers must obtain samples from the wide native point kernel
/// and bound curve travel separately.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GeodesicNumericalPolicy {
    scale: f64,
    local_sphere: bool,
    source_displacement: f64,
}

impl GeodesicNumericalPolicy {
    pub(crate) const BACKEND_RELATIVE: f64 = 1e-11;
    pub(crate) const MINIMUM_GAP_RELATIVE: f64 = 4e-11;
    /// Practical relative allowance for the wide native spherical point kernel.
    ///
    /// Its small-angle sine and atan paths retain the source scale before
    /// narrowing. The margin allows for ordinary libm and normalization
    /// rounding; source-placement displacement is accounted for separately.
    pub(crate) const SPHERICAL_LOCAL_RELATIVE: f64 = 1e-11;
    /// Default point-curve refinement target relative to the local sphere scale.
    const SPHERICAL_LOCAL_GAP_RELATIVE: f64 = 4e-11;

    pub(crate) const fn new(semi_major: f64) -> Self {
        Self {
            scale: semi_major,
            local_sphere: false,
            source_displacement: 0.0,
        }
    }

    /// Policy for wide native spherical point samples at the given distance scale.
    pub(crate) const fn local_sphere(scale: f64) -> Self {
        Self {
            scale,
            local_sphere: true,
            source_displacement: 0.0,
        }
    }

    /// Local spherical samples do not qualify inverse-azimuth Hessian bounds.
    pub(crate) const fn uses_local_sphere(self) -> bool {
        self.local_sphere
    }

    /// Carry a source sampler's uniform physical displacement separately from
    /// the inverse kernel's numerical error.
    pub(crate) const fn with_source_displacement(mut self, displacement: f64) -> Self {
        self.source_displacement = displacement;
        self
    }

    pub(crate) const fn source_displacement(self) -> f64 {
        self.source_displacement
    }

    /// Distance to an attained source sample under ordinary metric evaluation.
    ///
    /// Positive threshold decisions need the sample's actual positioning error,
    /// not the backend allowance used to bound an unresolved minimum. Preserve
    /// the unmodified metric value when the sample is already on its source;
    /// exact zero contact still requires the caller's source-identity check.
    pub(crate) fn attained_upper(self, distance: f64) -> f64 {
        if self.source_displacement == 0.0 {
            distance
        } else {
            (distance + self.source_displacement).next_up()
        }
    }

    /// Change only the point-distance scale, retaining source positioning error.
    pub(crate) const fn at_local_scale(mut self, scale: f64) -> Self {
        if self.local_sphere {
            self.scale = scale;
        }
        self
    }

    const fn relative_allowance(self) -> f64 {
        if self.uses_local_sphere() {
            Self::SPHERICAL_LOCAL_RELATIVE
        } else {
            Self::BACKEND_RELATIVE
        }
    }

    pub(crate) fn backend_floor(self) -> f64 {
        Interval::exact(self.scale)
            .mul(Interval::exact(self.relative_allowance()))
            .add(Interval::exact(self.source_displacement))
            .upper()
    }

    pub(crate) fn minimum_gap(self) -> f64 {
        let relative = if self.uses_local_sphere() {
            Self::SPHERICAL_LOCAL_GAP_RELATIVE
        } else {
            Self::MINIMUM_GAP_RELATIVE
        };
        self.scale * relative + 2.0 * self.source_displacement
    }

    pub(crate) fn evaluation_allowance(self, evaluations: f64) -> f64 {
        Interval::exact(self.scale)
            .mul(Interval::exact(self.relative_allowance()))
            .mul(Interval::exact(evaluations.max(1.0)))
            .add(Interval::exact(self.source_displacement))
            .upper()
    }
}

/// Ellipsoidal point-to-point distance primitives. Chart-edge operations use
/// [`ChartMetric`] and the same ellipsoid adapter.
pub(crate) trait GeodesicMetric {
    /// Runtime generation used to namespace CRS-dependent prepared state.
    /// Geometry-only test metrics use the default zero generation.
    fn runtime_generation(&self) -> u64 {
        0
    }

    /// Admit a shape in the metric's coordinate frame before any geodesic
    /// working set is built. Geometry-only metrics leave admission to their
    /// caller; CRS-backed metrics validate their native angular axes here.
    fn ensure_shape(&self, _shape: &Shape) -> Result<()> {
        Ok(())
    }

    /// Geodesic length (meters) of segment `a`–`b`.
    fn segment_length(&self, a: Point, b: Point) -> f64;

    /// A cheap lower bound on the geodesic distance between two points.
    /// Preparation failures propagate instead of disabling the bound.
    fn point_distance_lower_bound(&self, a: Point, b: Point) -> Result<f64>;

    /// Shared numerical policy for this ellipsoid.
    fn geodesic_numerical_policy(&self) -> GeodesicNumericalPolicy;
}

/// Metric operations on the straight edges of an admitted coordinate chart.
///
/// The edge representation belongs to the metric provider; geometry code
/// remains independent of the CRS and ellipsoid implementation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChartBox {
    /// Canonical Greenwich degrees. `west > east` denotes a seam-crossing
    /// interval; `[-180, 180]` denotes the full longitude range.
    pub(crate) west: f64,
    pub(crate) south: f64,
    pub(crate) east: f64,
    pub(crate) north: f64,
}

crate::heapless!(ChartBox);

#[derive(Clone, Copy, Debug)]
pub(crate) enum PointEdgeQuery {
    Minimum { cutoff: f64 },
    Nearest { cutoff: f64 },
    Locate { cutoff: f64 },
    Dwithin { limit: f64 },
}

/// Physical point-to-support distance estimate and its retained numerical bounds.
///
/// Values are metres. Unknown lower and upper bounds are zero and infinity;
/// empty support has infinity in all three fields. Bounds retain unresolved
/// contributors rather than treating an optimizer estimate as a proof.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NearestDistanceBounds {
    /// Best attained numerical distance estimate.
    pub(crate) estimate: f64,
    /// Lower bound over every eligible target contributor.
    pub(crate) lower: f64,
    /// Upper bound supplied by an eligible target witness.
    pub(crate) upper: f64,
}

impl NearestDistanceBounds {
    /// Bounds for empty support.
    pub(crate) const EMPTY: Self = Self {
        estimate: f64::INFINITY,
        lower: f64::INFINITY,
        upper: f64::INFINITY,
    };

    /// Bounds for a point already in the target support.
    pub(crate) const ZERO: Self = Self {
        estimate: 0.0,
        lower: 0.0,
        upper: 0.0,
    };

    /// An unresolved contributor with a numerical estimate, if available.
    pub(crate) const fn unknown(estimate: f64) -> Self {
        Self {
            estimate,
            lower: 0.0,
            upper: f64::INFINITY,
        }
    }

    /// Combine alternative target contributors into their union.
    pub(crate) const fn include(&mut self, other: Self) {
        self.estimate = self.estimate.min(other.estimate);
        self.lower = self.lower.min(other.lower);
        self.upper = self.upper.min(other.upper);
    }
}

/// How the point-to-curve optimizer obtained its selected witness.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PointEdgeSampleOrigin {
    /// The original queried interval's first endpoint was explicitly sampled.
    Start,
    /// The original queried interval's last endpoint was explicitly sampled.
    End,
    /// Interior of the original interval, even if its rounded clock is zero or one.
    Interior,
}

#[derive(Clone, Debug)]
pub(crate) struct PointEdgeMinimum {
    /// Original Chart incidence, not the rounded parameter of a numerical trial.
    pub(crate) chart_contact: Option<Box<crate::geometry::ExactRational>>,
    pub(crate) distance: f64,
    pub(crate) parameter: f64,
    /// Origin of the retained witness parameter, independent of its rounded value.
    pub(crate) origin: PointEdgeSampleOrigin,
    pub(crate) lower_bound: f64,
    pub(crate) evaluations: usize,
    /// Refinement stopped at a work, representability, or source-proof limit.
    pub(crate) budget_exhausted: bool,
}

impl PointEdgeMinimum {
    /// Preserve an original Chart incidence; other curves carry a numerical clock.
    pub(crate) fn field_clock(self) -> crate::geometry::ExactRational {
        self.chart_contact.map_or_else(
            || crate::geometry::ExactRational::from_f64(self.parameter),
            |clock| *clock,
        )
    }

    /// Metres from the stored Chart start, without underflowing the source clock first.
    pub(crate) fn chart_length_to(
        self,
        edge: &ChartEdge,
        metric: &impl ChartMetric,
    ) -> Result<f64> {
        if self.parameter < f64::MIN_POSITIVE
            && let Some(clock) = self.chart_contact
            && !clock.is_zero()
        {
            // Scale before rounding a tiny original clock to a metre station.
            let ratio = metric.chart_edge_arclength_ratio_with_work::<false, _>(
                edge,
                0.0,
                &mut crate::work::Unmetered,
            )?;
            return clock
                .try_product(&crate::geometry::ExactRational::from_f64(ratio))?
                .try_product(&crate::geometry::ExactRational::from_f64(
                    metric.chart_edge_length(edge)?,
                ))?
                .round();
        }
        metric.chart_edge_length_to(edge, self.parameter)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DwithinOutcome {
    Within,
    Outside,
    Unresolved,
}

impl DwithinOutcome {
    pub(crate) const fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Within, _) | (_, Self::Within) => Self::Within,
            (Self::Unresolved, _) | (_, Self::Unresolved) => Self::Unresolved,
            (Self::Outside, Self::Outside) => Self::Outside,
        }
    }

    pub(crate) fn into_bool(self) -> Result<bool> {
        match self {
            Self::Within => Ok(true),
            Self::Outside => Ok(false),
            Self::Unresolved => Err(crate::crs::CrsError::message(
                "geodesic dwithin could not certify the threshold within its evaluation work limit",
            )),
        }
    }
}

/// Physical source-curve tangent at an original normalized parameter.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SourceCurveDifferential {
    /// Surface speed in metres per unit source parameter.
    pub(crate) speed: f64,
    /// Tangent azimuth in radians clockwise from geodetic north.
    pub(crate) azimuth: f64,
}

/// Global differential bounds over one original source curve.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SourceCurveDifferentialBounds {
    /// Upper bound on physical speed in metres per source parameter.
    pub(crate) speed: f64,
    /// Upper bound on covariant acceleration per squared source parameter.
    pub(crate) covariant_acceleration: f64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ChartPointDistanceSample {
    pub(crate) distance: f64,
    pub(crate) derivative: f64,
}

#[derive(Clone, Debug)]
pub(crate) enum PointEdgeQueryResult {
    Minimum(PointEdgeMinimum),
    Excluded,
    Within {
        evaluations: usize,
    },
    /// Contact established from original source identity, independent of a
    /// rounded numerical witness or a projected section endpoint.
    Contact,
    /// Exact noncontact at a zero threshold, without asserting a numeric lower
    /// bound for the separating distance.
    OutsideZero {
        evaluations: usize,
    },
    Outside {
        lower_bound: f64,
        evaluations: usize,
    },
    Unresolved {
        lower_bound: f64,
        evaluations: usize,
    },
}

/// Numerical estimate and a practical absolute error allowance.
///
/// The allowance is not a certified enclosure; it includes the evaluator's
/// embedded integration discrepancy and floating-point evaluation budget.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MetricEstimate {
    pub(crate) value: f64,
    pub(crate) absolute_error: f64,
}

pub(crate) trait ChartMetric {
    type PointEdgeScratch: Default;

    fn chart_frame(&self) -> GeographicFrame;
    /// Area of the complete reference surface in square metres.
    fn chart_surface_area(&self) -> f64;
    /// Physical length of a literal affine path in its own source frame.
    ///
    /// The dyadic carrier preserves products of the numerical integral and
    /// original angular scales for occurrence-weighted reduction before final
    /// rounding. It does not certify the mathematical integral.
    fn literal_path_length(
        &self,
        path: crate::geographic::PlanarGeographicPath<'_>,
    ) -> Result<crate::geometry::ExactDyadic>;
    /// Unit east/north tangent at the end of a literal source edge.
    ///
    /// The direction follows the original start-to-end coordinate traversal,
    /// including all longitude turns. A physically constant path has no
    /// tangent. Inputs are already admitted in the path's geographic frame.
    fn literal_path_end_tangent(
        &self,
        path: crate::geographic::PlanarGeographicPath<'_>,
    ) -> Result<Option<[f64; 2]>> {
        self.literal_path_tangent_at(path, &crate::geometry::ExactRational::one())
    }
    /// Unit physical east/north direction at an admitted original fraction.
    ///
    /// The complete literal traversal supplies its rates, including all turns.
    /// `parameter` lies in `[0, 1]`. A physically constant path returns `None`;
    /// angular and metric scale are retained until direction normalization.
    fn literal_path_tangent_at(
        &self,
        path: crate::geographic::PlanarGeographicPath<'_>,
        parameter: &crate::geometry::ExactRational,
    ) -> Result<Option<[f64; 2]>>;
    /// Radius in metres if the measuring surface is spherical. A scalar central
    /// angle then suffices to measure a source arc without building its tangent.
    fn normal_sphere_radius(&self) -> Option<crate::crs::SphereRadius>;
    /// Physical arclength of an already interpreted normal-sphere arc.
    ///
    /// Its source-conditioned angular extent stays in the numerical product
    /// carrier until whole-operation scaling and occurrence reduction.
    fn normal_arc_length(
        &self,
        arc: &crate::geographic::NormalArc,
    ) -> Result<crate::geometry::ExactDyadic>;
    /// Physical tangent of the retained normal arc at its source parameter.
    ///
    /// Azimuth uses the longitude of `NormalArc::differential_at_parameter`'s
    /// global normal, which can differ from a source sample's spelling at a pole.
    fn normal_arc_differential(
        &self,
        arc: &crate::geographic::NormalArc,
        parameter: f64,
    ) -> Result<SourceCurveDifferential>;
    /// Mean physical speed on an endpoint-relative section divided by the
    /// whole arc's mean speed. Multiplying by `parameter` gives its arclength
    /// fraction without depending on the surface's radius.
    ///
    /// `parameter` is admitted in `[0, 1]`; `from_end` reverses the section's
    /// anchor. At zero, return the limiting endpoint speed ratio so callers can
    /// retain an exact parameter smaller than the binary64 range.
    fn normal_arc_arclength_ratio(
        &self,
        arc: &crate::geographic::NormalArc,
        parameter: f64,
        from_end: bool,
    ) -> Result<f64> {
        self.normal_arc_arclength_ratio_with_work(
            arc,
            parameter,
            from_end,
            &mut crate::work::Unmetered,
        )
    }

    /// Evaluate the same center ratio on the caller's work account.
    fn normal_arc_arclength_ratio_with_work<W: Work>(
        &self,
        arc: &crate::geographic::NormalArc,
        parameter: f64,
        from_end: bool,
        work: &mut W,
    ) -> Result<f64>;
    /// Estimate the normalized mean-speed ratio and its numerical allowance.
    fn normal_arc_arclength_ratio_estimate<W: Work>(
        &self,
        arc: &crate::geographic::NormalArc,
        parameter: f64,
        from_end: bool,
        work: &mut W,
    ) -> Result<MetricEstimate>;
    fn chart_edge(&self, start: Point, end: Point) -> Result<ChartEdge>;
    fn chart_edge_length(&self, edge: &ChartEdge) -> Result<f64>;
    fn chart_edge_length_with_work<W: Work>(&self, edge: &ChartEdge, work: &mut W) -> Result<f64>;
    fn chart_edge_length_to(&self, edge: &ChartEdge, parameter: f64) -> Result<f64>;
    #[cfg(test)]
    fn chart_edge_arclength_fraction(
        &self,
        edge: &ChartEdge,
        parameter: f64,
        total_length: Option<f64>,
    ) -> Result<f64>;
    /// Measure a parameter relative to the original start, or original end when
    /// `FROM_END`, without forming a cancellation-prone complementary parameter.
    fn chart_edge_arclength_fraction_with_work<const FROM_END: bool, W: Work>(
        &self,
        edge: &ChartEdge,
        parameter: f64,
        total_length: Option<f64>,
        work: &mut W,
    ) -> Result<f64>;
    /// Mean section speed divided by the whole original chart edge's mean speed.
    ///
    /// `edge` is nonconstant. Radius and angular-rate scale cancel before
    /// integration; this does not require representable metre lengths. Zero
    /// `parameter` returns the limiting ratio at the chosen original endpoint.
    fn chart_edge_arclength_ratio_with_work<const FROM_END: bool, W: Work>(
        &self,
        edge: &ChartEdge,
        parameter: f64,
        work: &mut W,
    ) -> Result<f64>;
    /// Estimate the normalized mean-speed ratio and its numerical allowance.
    fn chart_edge_arclength_ratio_estimate_with_work<const FROM_END: bool, W: Work>(
        &self,
        edge: &ChartEdge,
        parameter: f64,
        work: &mut W,
    ) -> Result<MetricEstimate>;
    fn chart_edge_locate_t(&self, edge: &ChartEdge, distance: f64, length: f64) -> Result<f64>;
    /// Measure a source edge interval without rounding exact chart-cut points.
    fn chart_edge_interval_length(&self, edge: &ChartEdge, start: f64, end: f64) -> Result<f64>;
    fn chart_edge_witness(
        &self,
        start: Point,
        end: Point,
        edge: &ChartEdge,
        parameter: f64,
        length: Option<f64>,
    ) -> Result<Point>;
    fn chart_edge_differential(&self, edge: &ChartEdge, parameter: f64) -> SourceCurveDifferential;
    fn chart_edge_differential_bounds(&self, edge: &ChartEdge) -> SourceCurveDifferentialBounds;
    fn chart_edge_moving_correspondence_upper(
        &self,
        source: &ChartEdge,
        target: &ChartEdge,
        source_interval: [f64; 2],
        target_interval: [f64; 2],
        source_points: &[Point; 2],
        target_points: &[Point; 2],
        endpoint_distances: [f64; 2],
    ) -> Option<f64>;
    fn chart_edge_pole_distance_upper_bound(
        &self,
        edge: &ChartEdge,
        source_interval: [f64; 2],
        target: Point,
    ) -> Option<f64>;
    /// Bound distance variation to a fixed point along a parallel by rotating
    /// the target on the same axisymmetric measuring surface.
    fn chart_parallel_target_variation_upper(
        &self,
        edge: &ChartEdge,
        interval: [f64; 2],
        target: Point,
    ) -> Option<f64>;
    /// Speed and covariant acceleration bounds for the counter-rotated
    /// target, per unit of the original source parameter.
    fn chart_parallel_target_differential_bounds(
        &self,
        edge: &ChartEdge,
        target: Point,
    ) -> Option<SourceCurveDifferentialBounds>;
    fn point_edge_query(
        &self,
        point: Point,
        edge: &ChartEdge,
        envelope_lower: f64,
        query: PointEdgeQuery,
        scratch: &mut Self::PointEdgeScratch,
    ) -> Result<PointEdgeQueryResult>;
    /// Search an original normal arc without assuming a chart-edge enclosure.
    ///
    /// An attained parameter is a rounded numerical witness. The returned
    /// distance bound does not qualify uncertainty in that parameter, so it
    /// cannot establish agreement between independently projected ordinates.
    fn point_normal_arc_query(
        &self,
        point: Point,
        curve: &crate::crs::NormalDistanceCurve,
        query: PointEdgeQuery,
        scratch: &mut Self::PointEdgeScratch,
    ) -> Result<PointEdgeQueryResult>;
    fn chart_point_distance_sample(
        &self,
        source: Point,
        target: Point,
        source_speed: f64,
        source_azimuth: f64,
    ) -> Result<ChartPointDistanceSample>;
    fn geodesic_distance_hessian_upper_bound(
        &self,
        lower_distance: f64,
        upper_distance: f64,
    ) -> f64;
    fn point_envelope_bound(&self, point: Point) -> impl Fn(ChartBox) -> f64;
    fn chart_area_density(
        &self,
        reference_colatitude: f64,
        reference_pole: GeodeticPole,
    ) -> GeographicAreaDensity;
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexedSegment {
    pub segment: Segment,
    pub line: usize,
    pub index: usize,
    pub count: usize,
    pub closed: bool,
}

#[cfg(test)]
mod tests;
