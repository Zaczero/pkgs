//! Normal-sphere metric bases for original angles and retained native spans.
//!
//! Half-sums and half-differences are formed in the original angular frame,
//! before trigonometric rounding can make distinct endpoints antipodal. The
//! resulting intrinsic arc is independent of the surface used to measure it.
//! Native sections instead retain their admitted endpoint directions and form
//! their own local basis, independently of original source-parameter inverses.

use super::retained_exact::sites::split_rational_native_site_with_work;
use super::spherical_angles::{OriginalSphericalAngle, OriginalSphericalSite, SourceAngles};
use super::{GeographicFrame, Latitude, PeriodicAxis, SeamIdentity};
use crate::error::{ResourceError, Result};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{
    ExactDyadic, ExactRational, GeometryErrorKind, Point, round_ratio, round_ratio_with_work,
};
use crate::work::{Unmetered, Work};

mod source_cover;
pub(crate) use source_cover::{
    ORIGINAL_CARRIER_EVALUATION_ANGLE, native_ray_coordinate_cover,
    original_carrier_coordinate_cover,
};

/// A minor great-circle arc in normal directions, interpreted from source angles.
///
/// The midpoint basis comes from the conditioned endpoint sum and difference;
/// endpoint normals are retained before those basis directions are narrowed.
/// The angle carrier preserves numerical angular extents below binary64 range
/// for subsequent surface scaling and occurrence-weighted reduction. Neither
/// these directions nor their samples are canonical geometry-publication sites.
/// Their metric approximations do not establish original ring rank or incidence.
pub(crate) struct NormalArc {
    midpoint: [f64; 3],
    tangent: [f64; 3],
    endpoints: [[f64; 3]; 2],
    angle: ExactDyadic,
}

/// Native-coordinate source proofs without sampled trigonometric incidence.
pub(crate) enum NormalAxisPosition {
    /// Native-coordinate relationships do not settle this source/probe pair.
    Unsupported,
    /// The point is outside the original minor arc.
    Outside,
    /// Original angular parameter; this is not an ordinate-request certificate.
    Parameter(ExactRational),
}

/// A numerical source sample and the angular displacement it can introduce.
///
/// Interval extent is not part of either error. The publication residual is
/// measured after adding a native correction to the original coordinate.
pub(crate) struct NormalArcSample {
    /// Emitted native-frame coordinates.
    pub(crate) point: Point,
    /// Angular Taylor and component-evaluation displacement.
    pub(crate) approximation_angle: ExactRational,
    /// Angular bound on the final native-coordinate rounding residual.
    pub(crate) publication_angle: ExactRational,
}

/// Intended native coordinates with latitude's actual pre-publication angular law.
///
/// A numerical polar inverse and an exact admitted pole are distinct: retaining
/// the angular target keeps their displacement separate from the written ordinate.
struct NativeAngularPosition {
    coordinates: [ExactRational; 2],
    latitude: OriginalSphericalAngle,
}

impl NativeAngularPosition {
    fn native(frame: GeographicFrame, coordinates: [ExactRational; 2]) -> Result<Self> {
        let latitude = OriginalSphericalAngle::latitude_native(frame, &coordinates[1])?;
        Ok(Self {
            coordinates,
            latitude,
        })
    }

    fn angular_latitude(
        frame: GeographicFrame,
        longitude: ExactRational,
        latitude: OriginalSphericalAngle,
    ) -> Result<Self> {
        let native_latitude = latitude.native_coordinate(frame.latitude_unit())?;
        Ok(Self {
            coordinates: [longitude, native_latitude],
            latitude,
        })
    }

    /// Coordinate-only publication follows the same sheet policy as error accounting.
    fn point(&self, frame: GeographicFrame) -> Result<Point> {
        let longitude = if frame.longitude().unit().recognized_period().is_some() {
            let (longitude, _) = split_rational_native_site_with_work(
                &self.coordinates[0],
                frame.longitude().period(),
                frame.longitude().half_period(),
                &mut Unmetered,
            )?;
            longitude.into_owned()
        } else {
            self.coordinates[0].clone()
        };
        let mut x = longitude.round()?;
        if frame.longitude().unit().recognized_period().is_some()
            && x.to_bits() == frame.longitude().half_period().to_bits()
        {
            x = -frame.longitude().half_period();
        }
        Ok(Point::new_raw_xy(x, self.coordinates[1].round()?))
    }
}

/// Geometry and forward unit-angular differential on a local carrier continuation.
///
/// This contains no original source parameter or ordinate eligibility.
pub(crate) struct NormalArcContinuation {
    /// Native XY with separate evaluator and publication displacement.
    pub(crate) sample: NormalArcSample,
    /// Unit global normal at the intended carrier position.
    pub(crate) normal: [f64; 3],
    /// Global tangent in the original source's forward orientation.
    pub(crate) tangent: [f64; 3],
    /// Unit normal's vertical component retained before component underflow.
    pub(crate) normal_z: ExactRational,
    /// Unit carrier-plane normal's vertical component, oriented by forward travel.
    pub(crate) plane_z: ExactRational,
}

/// Numerical location on an original minor arc before source-field publication.
///
/// The source parameter and homogeneous direction precede coordinate publication.
/// Neither the numerical projection nor a zero displayed distance proves contact.
pub(crate) struct NormalArcPoint {
    /// Original angular parameter, including a sub-publication complement.
    pub(crate) parameter: ExactRational,
    /// Homogeneous global direction for contributor-field inverses.
    pub(crate) direction: [ExactDyadic; 3],
    /// Native coordinates with separate evaluator and publication displacement.
    pub(crate) sample: NormalArcSample,
}

/// Original foot after its positioning allowances have been consumed.
///
/// The written native point does not replace the pre-publication angular
/// parameter or direction for source-field inverses. Neither is a contact proof.
pub(crate) struct NormalArcFoot {
    /// Attained native geometry, before filling any original ordinates.
    pub(crate) point: Point,
    /// Original angular parameter on the carrier that issued this foot.
    pub(crate) parameter: ExactRational,
    /// Unrounded homogeneous direction for other selected incident carriers.
    pub(crate) direction: [ExactDyadic; 3],
}

impl NormalArcPoint {
    /// Keep the attained site and inverse evidence, not its working bounds.
    pub(crate) fn into_foot(self) -> NormalArcFoot {
        NormalArcFoot {
            point: self.sample.point,
            parameter: self.parameter,
            direction: self.direction,
        }
    }
}

/// Homogeneous perpendicular projection admitted to one original minor arc.
///
/// Value-only consumers need only its presence. Parameter and coordinate
/// publication are deferred until a witness consumer requests them.
pub(crate) struct NormalArcProjection<'arc> {
    /// Admitted source position, shared with original intersection witnesses.
    position: NormalArcPosition<'arc>,
    /// Squared perpendicular and in-circle magnitudes with one common scale.
    distance_components: [ExactDyadic; 2],
}

/// Source-relative position prepared from a homogeneous endpoint-frame direction.
struct NormalArcPosition<'arc> {
    /// Source arc supplying endpoint-relative angular parameterization.
    arc: &'arc NormalArc,
    /// Use the nearer original endpoint to avoid cancellation of its short phase.
    from_end: bool,
    /// Unnormalized east/north/outward direction at the original start.
    local: [ExactDyadic; 3],
    /// Distinct original projection probe; a source sample uses its own footprint.
    probe: Option<[ExactDyadic; 3]>,
    /// Original end's east/north stereographic coordinates at the start.
    tangent: [ExactDyadic; 2],
    /// End's stereographic denominator and homogeneous outward component.
    end: [ExactDyadic; 2],
    /// Positive oriented numerators of the two endpoint-relative phases.
    endpoint_sines: [ExactDyadic; 2],
}

/// Original inverse prepared before native coordinate and field-direction work.
struct ParameterizedNormalArcPosition<'arc> {
    /// Original arc supplying the numerical placement allowance.
    arc: &'arc NormalArc,
    /// Original endpoint defining the retained local frame.
    from_end: bool,
    /// Homogeneous position in that endpoint frame.
    local: [ExactDyadic; 3],
    /// Projection probe used to retain its evaluation footprint.
    probe: Option<[ExactDyadic; 3]>,
    /// Original unqualified fraction, before coordinate publication.
    parameter: ExactRational,
}

/// One lifted angular chart for complete local original-arc covers.
///
/// Longitude is weighted by the origin's latitude cosine. Every admitted site
/// is within both the small-angle footprint and one sixteenth of that cosine;
/// this transfers each source sampler's L1 displacement into the common chart.
/// This operation-local chart neither publishes geometry nor establishes contact.
pub(crate) struct NormalLocalChart {
    /// Native angular frame shared by all covers.
    frame: GeographicFrame,
    /// Original native origin, before any direction or coordinate publication.
    origin: Point,
    /// Positive longitude weight; exact poles decline this local chart.
    cosine: ExactDyadic,
}

impl NormalLocalChart {
    /// Prepare a common native origin, declining an exact pole.
    pub(crate) fn new(frame: GeographicFrame, origin: Point) -> Result<Option<Self>> {
        let [_, cosine] = latitude_sincos(
            frame,
            &ExactDyadic::from_f64(Latitude::from_admitted(frame, origin.y).get()),
        )?;
        let cosine = cosine.abs();
        Ok((!cosine.is_zero()).then_some(Self {
            frame,
            origin,
            cosine,
        }))
    }

    /// Lift an admitted original site while preserving periodic longitude aliases.
    fn position(&self, point: Point) -> Result<Option<[ExactRational; 2]>> {
        let Some([longitude, latitude]) = local_angular_difference(self.frame, self.origin, point)?
        else {
            return Ok(None);
        };
        let footprint = longitude.clone().abs().try_add(latitude.clone().abs())?;
        if footprint
            .cmp(
                &self
                    .cosine
                    .try_product(&ExactDyadic::from_f64(1.0 / 16.0))?,
            )
            .is_gt()
            || footprint
                .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
                .is_gt()
        {
            return Ok(None);
        }
        Ok(Some([
            ExactRational::from_dyadic(longitude.try_product(&self.cosine)?),
            ExactRational::from_dyadic(latitude),
        ]))
    }

    /// Cover a complete arc using its own matching original endpoint records.
    ///
    /// Known restrictions may use this whole-source over-cover for separation.
    /// Actual Native or projected sections must not substitute recipient metadata.
    /// Unsupported footprints decline rather than supply an incomplete cover.
    pub(crate) fn cover(
        &self,
        arc: &NormalArc,
        source: [Point; 2],
    ) -> Result<Option<NormalLocalCover>> {
        let (Some(first), Some(last)) = (self.position(source[0])?, self.position(source[1])?)
        else {
            return Ok(None);
        };
        let Some(error) = arc.local_chord_error_bound(self.frame, source)? else {
            return Ok(None);
        };
        // Each source cosine is at least 15/16 of the common cosine, so
        // the chart weight is no greater than the sampler's 2c weight.
        // The chord bound includes replacement of the affine endpoint by the
        // original endpoint. It needs no emitted-sample publication allowance.
        Ok(Some(NormalLocalCover {
            points: [first, last],
            error,
        }))
    }

    /// Cover a genuine original point without inventing a carrier or interval.
    pub(crate) fn point_cover(&self, point: Point) -> Result<Option<NormalLocalCover>> {
        Ok(self.position(point)?.map(|point| NormalLocalCover {
            points: [point.clone(), point],
            error: ExactRational::zero(),
        }))
    }

    /// Two coordinate axes and the normals of two representative source chords.
    ///
    /// This fixed family permits a linear union scan; overlapping ranges remain
    /// unresolved, rather than triggering a quadratic all-pairs source census.
    pub(crate) fn directions(
        &self,
        sources: [[Point; 2]; 2],
    ) -> Result<Option<[[ExactRational; 2]; 4]>> {
        let [[first, last], [other_first, other_last]] = sources;
        let (Some(first), Some(last), Some(other_first), Some(other_last)) = (
            self.position(first)?,
            self.position(last)?,
            self.position(other_first)?,
            self.position(other_last)?,
        ) else {
            return Ok(None);
        };
        NormalLocalCover::directions([&[first, last], &[other_first, other_last]]).map(Some)
    }
}

/// A complete original curve's chord and L1 displacement in one local chart.
///
/// Only the chart constructs these covers. Linear projections include the full
/// displacement; they bound support without selecting a nearest witness.
pub(crate) struct NormalLocalCover {
    /// Original endpoints lifted into the common chart.
    points: [[ExactRational; 2]; 2],
    /// Complete curve-to-chord displacement, excluding interval extent.
    error: ExactRational,
}

impl NormalLocalCover {
    /// Complete cover ranges on the common chart's two coordinate axes.
    pub(crate) fn coordinate_ranges(&self) -> Result<[[ExactRational; 2]; 2]> {
        Ok([
            self.range(&[ExactRational::one(), ExactRational::zero()])?,
            self.range(&[ExactRational::zero(), ExactRational::one()])?,
        ])
    }

    /// One fixed separating family, shared by pair and union queries.
    fn directions(
        [first, second]: [&[[ExactRational; 2]; 2]; 2],
    ) -> Result<[[ExactRational; 2]; 4]> {
        Ok([
            [ExactRational::one(), ExactRational::zero()],
            [ExactRational::zero(), ExactRational::one()],
            Self::normal(first)?,
            Self::normal(second)?,
        ])
    }

    /// A chord-normal functional for an original endpoint pair.
    fn normal([first, last]: &[[ExactRational; 2]; 2]) -> Result<[ExactRational; 2]> {
        Ok([
            first[1].try_subtract(&last[1])?,
            last[0].try_subtract(&first[0])?,
        ])
    }

    /// Magnitude of a linear functional on an L1 displacement allowance.
    fn scale([x, y]: &[ExactRational; 2]) -> Result<ExactRational> {
        let absolute = |value: &ExactRational| {
            let (numerator, denominator) = value.components();
            ExactRational::new(numerator.clone().abs(), denominator.clone())
        };
        let (x, y) = (absolute(x)?, absolute(y)?);
        Ok(if x.try_cmp(&y)?.is_ge() { x } else { y })
    }

    /// Evaluate one separating functional on a lifted native site.
    fn project([x, y]: &[ExactRational; 2], point: &[ExactRational; 2]) -> Result<ExactRational> {
        x.try_product(&point[0])?
            .try_add(&y.try_product(&point[1])?)
    }

    /// Project the complete cover onto a linear functional.
    fn range(&self, direction: &[ExactRational; 2]) -> Result<[ExactRational; 2]> {
        let first = Self::project(direction, &self.points[0])?;
        let last = Self::project(direction, &self.points[1])?;
        let [lower, upper] = if first.try_cmp(&last)?.is_le() {
            [first, last]
        } else {
            [last, first]
        };
        let allowance = self.error.try_product(&Self::scale(direction)?)?;
        Ok([lower.try_subtract(&allowance)?, upper.try_add(&allowance)?])
    }

    /// Complete support ranges for a fixed family of separating functionals.
    pub(crate) fn ranges(
        &self,
        directions: &[[ExactRational; 2]; 4],
    ) -> Result<[[ExactRational; 2]; 4]> {
        let mut ranges = std::array::from_fn(|_| [ExactRational::zero(), ExactRational::zero()]);
        for (range, direction) in ranges.iter_mut().zip(directions) {
            *range = self.range(direction)?;
        }
        Ok(ranges)
    }

    /// Refute contact with a support enclosed by the given complete ranges.
    pub(crate) fn separated_from(
        &self,
        directions: &[[ExactRational; 2]; 4],
        bounds: &[[ExactRational; 2]; 4],
    ) -> Result<bool> {
        for (direction, bound) in directions.iter().zip(bounds) {
            let range = self.range(direction)?;
            if range[1].try_cmp(&bound[0])?.is_lt() || bound[1].try_cmp(&range[0])?.is_lt() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Contact decision from complete local original-arc covers.
#[expect(
    clippy::large_enum_variant,
    reason = "retain one unpublished crossing without a new allocation"
)]
pub(crate) enum NormalLocalContact {
    /// A complete-cover gap excludes contact.
    Separated,
    /// Alternating complete strips prove a crossing before coordinate publication.
    Crossing(NormalArcCrossing),
    /// The covers cannot decide contact.
    Unresolved,
}

/// A proven original crossing, retaining its geometry until witnesses are needed.
pub(crate) struct NormalArcCrossing {
    /// Original angular frame used by both sources.
    frame: GeographicFrame,
    /// Actual original endpoint records in operand order.
    sources: [[Point; 2]; 2],
    /// Original parameterizations needed by the two independent inverse samplers.
    arcs: [NormalArc; 2],
    /// Complete per-operand construction displacement, excluding chord endpoints.
    construction: [ExactRational; 2],
}

impl NormalArcCrossing {
    /// Publish both independent inverses and one shared native XY after contact.
    pub(crate) fn publish(self) -> Result<Option<[NormalArcPoint; 2]>> {
        let Self {
            frame,
            sources: [left, right],
            arcs,
            construction,
        } = self;
        let direction = |point| -> Result<[ExactDyadic; 3]> {
            let [x, y, w] = stereographic_source_coordinates(frame, left[0], point)?;
            let twice_w = w.try_product(&ExactDyadic::from_f64(2.0))?;
            Ok([
                x.try_product(&twice_w)?,
                y.try_product(&twice_w)?,
                x.try_product(&x)?
                    .try_add(y.try_product(&y)?)?
                    .try_subtract(w.try_product(&w)?)?,
            ])
        };
        let [bx, by, bw] = stereographic_source_coordinates(frame, left[0], left[1])?;
        let right_normal = ExactDyadic::cross3(&direction(right[0])?, &direction(right[1])?)?;
        let mut intersection = ExactDyadic::cross3(
            &[by.clone().neg(), bx.clone(), ExactDyadic::zero()],
            &right_normal,
        )?;
        if intersection[2].sign() == ExactSign::Negative {
            intersection = intersection.map(ExactDyadic::neg);
        }
        let Some(position) =
            NormalArcPosition::new(&arcs[0], false, intersection, None, [bx, by, bw])?
        else {
            return Ok(None);
        };
        let mut first = position.parameterize()?.publish(frame, left)?;
        let right_local = source_frame_coordinates(frame, right[0], &first.direction)?;
        let Some(position) = NormalArcPosition::new(
            &arcs[1],
            false,
            right_local,
            None,
            stereographic_source_coordinates(frame, right[0], right[1])?,
        )?
        else {
            return Ok(None);
        };
        let mut second = position.parameterize()?.publish(frame, right)?;
        let construction = construction[0].try_add(&construction[1])?;
        first.sample.approximation_angle =
            first.sample.approximation_angle.try_add(&construction)?;
        second.sample.approximation_angle =
            second.sample.approximation_angle.try_add(&construction)?;
        let longitude = native_longitude_residual(
            frame,
            &ExactRational::from_f64(second.sample.point.x),
            first.sample.point.x,
        )?
        .try_product(&ExactRational::from_f64(
            frame.longitude().radians_per_unit(),
        ))?;
        let latitude = ExactRational::from_f64(second.sample.point.y)
            .try_subtract(&ExactRational::from_f64(first.sample.point.y))?;
        let (numerator, denominator) = latitude.components();
        let latitude = ExactRational::new(numerator.clone().abs(), denominator.clone())?
            .try_product(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?;
        second.sample.publication_angle = second
            .sample
            .publication_angle
            .try_add(&longitude)?
            .try_add(&latitude)?;
        second.sample.point = first.sample.point;
        Ok(Some([first, second]))
    }
}

/// Two original arcs and complete endpoint-chord covers in one local chart.
struct LocalArcChords {
    /// Original angular parameterizations, retained only for this pair query.
    arcs: [NormalArc; 2],
    /// Complete per-operand original covers in the same lifted chart.
    covers: [NormalLocalCover; 2],
}

impl LocalArcChords {
    /// Refute contact only across a gap exceeding both complete curve covers.
    fn separated(&self) -> Result<bool> {
        let directions =
            NormalLocalCover::directions([&self.covers[0].points, &self.covers[1].points])?;
        for direction in directions {
            let left = self.covers[0].range(&direction)?;
            let right = self.covers[1].range(&direction)?;
            if left[1].try_cmp(&right[0])?.is_lt() || right[1].try_cmp(&left[0])?.is_lt() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Prove a proper crossing from opposite sides of both complete strips.
    ///
    /// Each continuous arc stays in its own chord strip. If its endpoints lie
    /// beyond opposite sides of the other strip, it traverses their common
    /// parallelogram. The two traversals join alternating sides and must meet.
    fn crosses(&self) -> Result<bool> {
        let [first, second] = &self.covers;
        for (anchor, other) in [(first, second), (second, first)] {
            let direction = NormalLocalCover::normal(&anchor.points)?;
            let allowance = anchor
                .error
                .try_product(&NormalLocalCover::scale(&direction)?)?;
            let [first, last] = &other.points;
            let origin = NormalLocalCover::project(&direction, &anchor.points[0])?;
            let start = NormalLocalCover::project(&direction, first)?.try_subtract(&origin)?;
            let end = NormalLocalCover::project(&direction, last)?.try_subtract(&origin)?;
            let negative = ExactRational::zero().try_subtract(&allowance)?;
            if !(start.try_cmp(&allowance)?.is_gt() && end.try_cmp(&negative)?.is_lt()
                || end.try_cmp(&allowance)?.is_gt() && start.try_cmp(&negative)?.is_lt())
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl NormalArcProjection<'_> {
    /// Squared perpendicular/in-circle components for intrinsic distance evaluation.
    pub(crate) const fn distance_components(&self) -> &[ExactDyadic; 2] {
        &self.distance_components
    }

    /// Admit an original interval before preparing native XY and field direction.
    ///
    /// The interval is a caller-admitted restriction of the same original pair.
    /// An excluded foot publishes no coordinates; its inverse stays unqualified.
    pub(crate) fn publish_in_interval(
        self,
        frame: GeographicFrame,
        source: [Point; 2],
        [lower, upper]: [ExactRational; 2],
    ) -> Result<Option<NormalArcPoint>> {
        let position = self.position.parameterize()?;
        if position.parameter.try_cmp(&lower)?.is_lt()
            || position.parameter.try_cmp(&upper)?.is_gt()
        {
            return Ok(None);
        }
        position.publish(frame, source).map(Some)
    }
}

impl<'arc> NormalArcPosition<'arc> {
    /// Retain endpoint phases only when the numerical direction is on the minor arc.
    fn new(
        arc: &'arc NormalArc,
        from_end: bool,
        local: [ExactDyadic; 3],
        probe: Option<[ExactDyadic; 3]>,
        [bx, by, bw]: [ExactDyadic; 3],
    ) -> Result<Option<Self>> {
        let [qx, qy, qz] = &local;
        let squared = bx.try_product(&bx)?.try_add(by.try_product(&by)?)?;
        let first = bx.try_product(qx)?.try_add(by.try_product(qy)?)?;
        let height = squared.clone().try_subtract(bw.try_product(&bw)?)?;
        let second = bw
            .try_product(&ExactDyadic::from_f64(2.0))?
            .try_product(&squared)?
            .try_product(qz)?
            .try_subtract(height.try_product(&first)?)?;
        if (qx.is_zero() && qy.is_zero() && qz.is_zero())
            || first.sign() == ExactSign::Negative
            || second.sign() == ExactSign::Negative
        {
            return Ok(None);
        }
        Ok(Some(Self {
            arc,
            from_end,
            local,
            probe,
            tangent: [bx, by],
            end: [bw, height],
            endpoint_sines: [first, second],
        }))
    }

    /// Consume endpoint-phase work and retain only its inverse and placement data.
    fn parameterize(self) -> Result<ParameterizedNormalArcPosition<'arc>> {
        let Self {
            arc,
            from_end,
            local,
            probe,
            tangent: [bx, by],
            end: [bw, height],
            endpoint_sines: [first, second],
        } = self;
        let (_, length) = normalize(&[bx, by, ExactDyadic::zero()])?
            .expect("an admitted minor-arc projection has a nonzero source tangent");
        let qz = &local[2];
        let end_cosine = bw
            .try_product(&ExactDyadic::from_f64(2.0))?
            .try_product(&first)?
            .try_add(height.try_product(qz)?)?;
        let parameter = arc.parameter_from_endpoint_phases(
            &unqualified_phase(first, qz.try_product(&length)?)?,
            &unqualified_phase(second, end_cosine.try_product(&length)?)?,
            [0.0, 1.0],
        )?;
        let parameter = if from_end {
            ExactRational::one().try_subtract(&parameter)?
        } else {
            parameter
        };
        Ok(ParameterizedNormalArcPosition {
            arc,
            from_end,
            local,
            probe,
            parameter,
        })
    }
}

/// Select the origin of a directed traversal from its retained endpoint pair.
const fn directed_origin<T: Copy>([first, last]: [T; 2], from_end: bool) -> T {
    if from_end { last } else { first }
}

impl ParameterizedNormalArcPosition<'_> {
    /// Publish the admitted position after its original interval was settled.
    fn publish(self, frame: GeographicFrame, source: [Point; 2]) -> Result<NormalArcPoint> {
        let Self {
            arc,
            from_end,
            local,
            probe,
            parameter,
        } = self;
        let origin = directed_origin(source, from_end);
        let sample = if let Some(sample) = NormalArc::local_direction_sample(
            frame,
            origin,
            &local,
            probe.as_ref().unwrap_or(&local),
        )? {
            sample
        } else {
            arc.publish_nonlocal_sample(
                frame,
                source,
                &original_direction_coordinates(frame, origin, &local)?,
            )?
        };
        let direction = source_global_direction(&source_frame_basis(frame, origin)?, &local)?;
        Ok(NormalArcPoint {
            parameter,
            direction,
            sample,
        })
    }
}

/// Positioning work required by one admitted original source fraction.
enum NormalSampleFrame {
    /// An actual original endpoint, before any numerical positioning.
    Endpoint(Point),
    /// The source-conditioned angular midpoint.
    Midpoint,
    /// A small phase or component requiring source-frame evaluation.
    Conditioned(ExactDyadic),
    /// An ordinary global normal direction, already evaluated.
    Ordinary([f64; 3]),
}

/// A source position before optional evaluator/publication-error accounting.
///
/// Coordinate-only consumers retain the same conditioned coordinates and sheet
/// policy without forming residuals they never use. Error consumers retain the
/// actual local footprint or nonlocal source needed by their existing allowance.
enum NormalSamplePosition {
    /// An original endpoint whose literal coordinate spelling is preserved.
    Endpoint(Point),
    /// A coordinate-defined position with no numerical evaluator displacement.
    Exact(NativeAngularPosition),
    /// A conditioned endpoint chart with its actual Taylor footprint.
    Local {
        /// Intended native coordinates before publication.
        position: NativeAngularPosition,
        /// Whole local footprint or admitted short-tail angular extent.
        angle: ExactDyadic,
        /// Absolute cosine at the original chart's endpoint latitude.
        cosine: ExactDyadic,
    },
    /// A normal-basis position retaining the ordinary source-evaluator allowance.
    Nonlocal(NativeAngularPosition),
}

impl NormalSamplePosition {
    /// Publish XY without computing unused displacement accounting.
    fn point(&self, frame: GeographicFrame) -> Result<Point> {
        match self {
            Self::Endpoint(point) => Ok(point.to_xy()),
            Self::Exact(position) | Self::Local { position, .. } | Self::Nonlocal(position) => {
                position.point(frame)
            },
        }
    }

    /// Publish the same XY and its actual evaluator/native-rounding displacement.
    ///
    /// `arc`, `frame` and `source` are the owners that prepared this position.
    fn publish(
        self,
        arc: &NormalArc,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<NormalArcSample> {
        match self {
            Self::Endpoint(point) => Ok(NormalArcSample {
                point: point.to_xy(),
                approximation_angle: ExactRational::zero(),
                publication_angle: ExactRational::zero(),
            }),
            Self::Exact(position) => publish_native_sample(
                frame,
                &position,
                ExactRational::zero(),
                &ExactRational::one(),
            ),
            Self::Local {
                position,
                angle,
                cosine,
            } => {
                let longitude_scale = local_longitude_scale(&cosine)?;
                let approximation_angle =
                    local_sample_error(&ExactRational::from_dyadic(angle), &cosine)?;
                publish_native_sample(frame, &position, approximation_angle, &longitude_scale)
            },
            Self::Nonlocal(position) => arc.publish_nonlocal_sample(frame, source, &position),
        }
    }
}

impl NormalArcContinuation {
    /// Evaluate a caller-admitted local continuation of an admitted nonconstant original arc.
    ///
    /// `angle` is signed radians in the original forward direction, with
    /// magnitude at most a quarter turn. `from_end` selects the original end
    /// rather than start as origin. No displacement/extent quotient is formed.
    /// The caller owns its local interval and contact/focal admission. Returned
    /// geometry has XY only and supplies no outside-source field parameter.
    pub(crate) fn from_endpoint(
        frame: GeographicFrame,
        source: [Point; 2],
        from_end: bool,
        angle: &ExactDyadic,
    ) -> Result<Self> {
        // A retained phase can exceed the rounded-down binary64 pi/2 while
        // still lying below the mathematical quarter. Admission stays with
        // the composing caller; this is only an outward diagnostic bound.
        let quarter = ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2.next_up());
        debug_assert!(angle.cmp_magnitude(&quarter).is_le());
        let origin = directed_origin(source, from_end);
        // Source-relative EN components retain the small transverse component of a
        // nearly meridional arc (and its exact zero for a true meridian).
        let other = directed_origin(source, !from_end);
        let [east, north, _] = stereographic_source_coordinates(frame, origin, other)?;
        let en = [east, north, ExactDyadic::zero()];
        let (_, scale) = normalize(&en)?.expect("a nonconstant minor arc has an endpoint tangent");
        let [east, north, _] = if from_end {
            en.map(ExactDyadic::neg)
        } else {
            en
        };
        let [sine, cosine] =
            SourceAngles::new()?.sin_cos(&ExactRational::from_dyadic(angle.clone()))?;
        let local = [
            east.try_product(&sine)?,
            north.try_product(&sine)?,
            scale.try_product(&cosine)?,
        ];
        let derivative = [
            east.try_product(&cosine)?,
            north.try_product(&cosine)?,
            scale.try_product(&sine)?.neg(),
        ];
        let basis = source_frame_basis(frame, origin)?;
        let normal_direction = source_global_direction(&basis, &local)?;
        let tangent_direction = source_global_direction(&basis, &derivative)?;
        // In the same right-handed EN/outward basis, the oriented carrier
        // pole is outward × forward, independent of station or longitude gauge.
        let plane = source_global_direction(&basis, &[north.neg(), east, ExactDyadic::zero()])?;
        let (normal, normal_scale) =
            normalize(&normal_direction)?.expect("a carrier continuation has a nonzero normal");
        let (tangent, _) = normalize(&tangent_direction)?
            .expect("a nonconstant carrier has a nonzero angular tangent");
        let (_, plane_scale) =
            normalize(&plane)?.expect("a nonconstant carrier has an oriented normal plane");
        let normal_z = ExactRational::new(normal_direction[2].clone(), normal_scale)?;
        let plane_z = ExactRational::new(plane[2].clone(), plane_scale)?;
        let sample = if angle.is_zero() {
            NormalArcSample {
                point: origin.to_xy(),
                approximation_angle: ExactRational::zero(),
                publication_angle: ExactRational::zero(),
            }
        } else if let Some(sample) =
            NormalArc::local_direction_sample(frame, origin, &local, &local)?
        {
            sample
        } else {
            // A continuation can leave a tiny original polar cap. Its
            // ordinary allowance must not inherit that cap's small scale.
            publish_native_sample(
                frame,
                &original_direction_coordinates(frame, origin, &local)?,
                ExactRational::from_f64(128.0 * f64::EPSILON),
                &ExactRational::one(),
            )?
        };
        Ok(Self {
            sample,
            normal,
            tangent,
            normal_z,
            plane_z,
        })
    }
}

impl NormalArcSample {
    /// Angular displacement of the emitted point from the intended sample.
    pub(crate) fn error_angle(&self) -> Result<ExactRational> {
        self.approximation_angle.try_add(&self.publication_angle)
    }
}

impl NormalArc {
    /// Prepare a local metric basis on an already-admitted native minor span.
    ///
    /// Native endpoint directions, rather than an original global inverse,
    /// determine its extent. Exact products retain short cross directions before
    /// normalization; the returned basis and angle remain numerical metric data.
    /// The caller retains the native primitive as the geometry authority.
    pub(crate) fn native_basis(rays: [[f64; 3]; 2]) -> Result<([f64; 3], [f64; 3], ExactDyadic)> {
        Self::homogeneous_basis(&rays.map(|ray| ray.map(ExactDyadic::from_f64)))
    }

    /// Prepare a metric arc from nominations of an admitted original span.
    /// Its exact endpoints still belong to the caller's topology.
    pub(crate) fn from_homogeneous_span(rays: &[[ExactDyadic; 3]; 2]) -> Result<Self> {
        let (start, forward, angle) = Self::homogeneous_basis(rays)?;
        let (end, _) = normalize(&rays[1])?
            .ok_or_else(|| GeometryErrorKind::unrepresentable_output("native minor section"))?;
        let half = ExactRational::from_dyadic(angle.clone()).round()? * 0.5;
        let (sine, cosine) = half.sin_cos();
        let [sx, sy, sz] = start;
        let [fx, fy, fz] = forward;
        let [[mx, tx], [my, ty], [mz, tz]] = [[sx, fx], [sy, fy], [sz, fz]]
            .map(|[s, f]| [s * cosine + f * sine, f * cosine - s * sine]);
        let midpoint = [mx, my, mz];
        let tangent = [tx, ty, tz];
        Ok(Self {
            midpoint,
            tangent,
            endpoints: [start, end],
            angle,
        })
    }

    fn homogeneous_basis(
        [a, b]: &[[ExactDyadic; 3]; 2],
    ) -> Result<([f64; 3], [f64; 3], ExactDyadic)> {
        let normal = ExactDyadic::cross3(a, b)?;
        let invalid = || GeometryErrorKind::unrepresentable_output("native minor section");
        let (_, sine) = normalize(&normal)?.ok_or_else(invalid)?;
        let (start, _) = normalize(a)?.ok_or_else(invalid)?;
        let (tangent, _) = normalize(&ExactDyadic::cross3(&normal, a)?)?.ok_or_else(invalid)?;
        let cosine = a
            .iter()
            .zip(b)
            .try_fold(ExactDyadic::zero(), |sum, (a, b)| {
                sum.try_add(a.try_product(b)?)
            })?;
        let angle = if cosine.sign() == ExactSign::Positive
            && sine
                .cmp_magnitude(&cosine.try_product(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))?)
                .is_le()
        {
            // Round the reciprocal of a normalized dot product. The scale
            // includes the whole mantissa, which may span many limbs.
            let high = cosine.limbs.last().expect("positive dot product");
            // A machine-sized limb count and the stored i64 exponent fit the wider sum.
            let limbs = (cosine.limbs.len().wrapping_sub(1) as i128).wrapping_mul(64);
            let bits = i128::from(63_u32.wrapping_sub(high.leading_zeros()));
            let lead = i128::from(cosine.exponent)
                .wrapping_add(limbs)
                .wrapping_add(bits);
            let mut scale = ExactDyadic::one();
            scale.exponent = i64::try_from(lead).map_err(|_| ResourceError::SizeOverflow)?;
            let mut normalized_sine = sine;
            normalized_sine.exponent =
                i64::try_from(i128::from(normalized_sine.exponent).wrapping_sub(lead))
                    .map_err(|_| ResourceError::SizeOverflow)?;
            let reciprocal = round_ratio(&scale, &cosine)?;
            normalized_sine.try_product(&ExactDyadic::from_f64(reciprocal))?
        } else {
            // Scaling the two atan2 arguments must preserve their quadrant,
            // including when a negative dot product has the larger magnitude.
            let cosine_magnitude;
            let scale = if sine.cmp_magnitude(&cosine).is_ge() {
                &sine
            } else {
                cosine_magnitude = cosine.clone().abs();
                &cosine_magnitude
            };
            ExactDyadic::from_f64(round_ratio(&sine, scale)?.atan2(round_ratio(&cosine, scale)?))
        };
        Ok((start, tangent, angle))
    }
    /// Project onto the original great circle and retain a foot inside its minor arc.
    ///
    /// `None` means an endpoint governs, or the perpendicular foot is nonunique.
    /// Source-conditioned homogeneous coordinates preserve close-site scale and
    /// decide the governing feature before the angular parameter is narrowed.
    /// `frame` and `source` must be the pair that constructed this arc.
    pub(crate) fn spherical_projection(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        probe: Point,
    ) -> Result<Option<NormalArcProjection<'_>>> {
        if coordinate_axis_flat_projection(frame, source, probe)? {
            return Ok(None);
        }
        let from_start = stereographic_source_coordinates(frame, source[0], probe)?;
        let from_end = stereographic_source_coordinates(frame, source[1], probe)?;
        let reversed = from_end[2].cmp(&from_start[2]).is_lt();
        let ([start, end], [cx, cy, cw]) = if reversed {
            ([source[1], source[0]], from_end)
        } else {
            (source, from_start)
        };
        let [bx, by, bw] = stereographic_source_coordinates(frame, start, end)?;
        let two = ExactDyadic::from_f64(2.0);
        let px = cx.try_product(&cw)?.try_product(&two)?;
        let py = cy.try_product(&cw)?.try_product(&two)?;
        let pz = cx
            .try_product(&cx)?
            .try_add(cy.try_product(&cy)?)?
            .try_subtract(cw.try_product(&cw)?)?;
        let squared = bx.try_product(&bx)?.try_add(by.try_product(&by)?)?;
        let dot = bx.try_product(&py)?.try_subtract(by.try_product(&px)?)?;
        let in_plane = bx.try_product(&px)?.try_add(by.try_product(&py)?)?;
        let qx = px.try_product(&squared)?.try_add(by.try_product(&dot)?)?;
        let qy = py
            .try_product(&squared)?
            .try_subtract(bx.try_product(&dot)?)?;
        let qz = pz.try_product(&squared)?;
        let Some(position) =
            NormalArcPosition::new(self, reversed, [qx, qy, qz], Some([px, py, pz.clone()]), [
                bx, by, bw,
            ])?
        else {
            return Ok(None);
        };
        // Unlike general arc incidence, projection only supplies an interior
        // foot; a zero endpoint phase belongs to the endpoint candidate.
        if position.endpoint_sines.iter().any(ExactDyadic::is_zero) {
            return Ok(None);
        }
        let distance_components = [
            dot.try_product(&dot)?,
            in_plane
                .try_product(&in_plane)?
                .try_add(squared.try_product(&pz.try_product(&pz)?)?)?,
        ];
        Ok(Some(NormalArcProjection {
            position,
            distance_components,
        }))
    }

    /// Settle coordinate-defined contact between admitted original minor arcs.
    ///
    /// `Some` is contact or disjointness, not a scalar distance bound. Shared
    /// controls, coordinate great circles and matching nonpolar longitude
    /// intervals can be settled without sampled trigonometric equality. Other
    /// pairs return `None`.
    pub(crate) fn coordinate_contact(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<Option<bool>> {
        if Self::control_contact(frame, left, right)?.is_some() {
            return Ok(Some(true));
        }
        let left_axis = NativeAxisArc::new(frame, left)?;
        let right_axis = NativeAxisArc::new(frame, right)?;
        if let (Some(left), Some(right)) = (&left_axis, &right_axis) {
            return coordinate_axis_contact(frame, left, right).map(Some);
        }
        for (equator, source) in [(&left_axis, right), (&right_axis, left)] {
            if let Some(equator) = equator
                && matches!(equator.axis, NativeNormalAxis::Equator)
                && let Some(longitude) = equatorial_midpoint(frame, source)?
            {
                let native_unit = OriginalSphericalAngle::native_exact(
                    frame.longitude().unit(),
                    &ExactRational::one(),
                )?;
                let Some(longitude) = longitude.rational_ratio(&native_unit)? else {
                    return Ok(None);
                };
                return Ok(Some(equator.parameter(frame, &longitude)?.is_some()));
            }
        }
        matching_longitude_contact(frame, left, right)
    }

    /// Classify a locally separated pair or a proper crossing of complete strips.
    ///
    /// An unresolved result is neither contact nor noncontact. Only strict
    /// complete-cover inequalities decide the result; sampled trigonometric
    /// equality supplies no contact authority.
    #[cfg(test)]
    fn local_pair_contact(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<Option<bool>> {
        Ok(match Self::prepare_local_contact(frame, left, right)? {
            NormalLocalContact::Separated => Some(false),
            NormalLocalContact::Crossing(_) => Some(true),
            NormalLocalContact::Unresolved => None,
        })
    }

    /// Decide complete local contact without publishing either source inverse.
    pub(crate) fn prepare_local_contact(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<NormalLocalContact> {
        let Some(chords) = Self::local_pair_chords(frame, left, right)? else {
            return Ok(NormalLocalContact::Unresolved);
        };
        Ok(if chords.separated()? {
            NormalLocalContact::Separated
        } else if chords.crosses()? {
            NormalLocalContact::Crossing(NormalArcCrossing {
                frame,
                sources: [left, right],
                arcs: chords.arcs,
                construction: chords.covers.map(|cover| cover.error),
            })
        } else {
            NormalLocalContact::Unresolved
        })
    }

    /// Publish a proper original crossing with each operand's retained inverse.
    ///
    /// Complete local strips first establish contact. Homogeneous source planes
    /// then propose the numerical position; they do not establish incidence by
    /// a sampled zero. Both operands share the emitted XY, while their original
    /// field parameters and the complete construction displacement stay separate.
    #[cfg(test)]
    fn local_pair_crossing(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<Option<[NormalArcPoint; 2]>> {
        match Self::prepare_local_contact(frame, left, right)? {
            NormalLocalContact::Crossing(crossing) => crossing.publish(),
            NormalLocalContact::Separated | NormalLocalContact::Unresolved => Ok(None),
        }
    }

    /// Prepare both original arcs and their complete covers in one local chart.
    fn local_pair_chords(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<Option<LocalArcChords>> {
        let (Some(left_arc), Some(right_arc)) = (
            Self::from_admitted(frame, &left)?,
            Self::from_admitted(frame, &right)?,
        ) else {
            return Ok(None);
        };
        let Some(chart) = NormalLocalChart::new(frame, left[0])? else {
            return Ok(None);
        };
        let (Some(left_cover), Some(right_cover)) = (
            chart.cover(&left_arc, left)?,
            chart.cover(&right_arc, right)?,
        ) else {
            return Ok(None);
        };
        Ok(Some(LocalArcChords {
            arcs: [left_arc, right_arc],
            covers: [left_cover, right_cover],
        }))
    }

    /// An actual original endpoint whose membership in both arcs is established.
    ///
    /// The returned record supplies a geometric contact probe, not the other
    /// source's attributes or a native location. Interior crossings return None.
    pub(crate) fn control_contact(
        frame: GeographicFrame,
        left: [Point; 2],
        right: [Point; 2],
    ) -> Result<Option<Point>> {
        for point in left {
            for other in right {
                if frame.same_spherical_site(point, other)? {
                    return Ok(Some(point));
                }
            }
            if matches!(
                Self::axis_position(frame, right, point)?,
                NormalAxisPosition::Parameter(_)
            ) {
                return Ok(Some(point));
            }
        }
        for point in right {
            if matches!(
                Self::axis_position(frame, left, point)?,
                NormalAxisPosition::Parameter(_)
            ) {
                return Ok(Some(point));
            }
        }
        Ok(None)
    }

    /// Compare an admitted point with a coordinate-defined original normal arc.
    ///
    /// Equatorial longitude and meridional latitude, unfolded at a crossed
    /// pole, are affine in angular arclength. Their native quotients settle
    /// contact without trigonometry, encoded rays, or distance rounding.
    /// Latitude-reflected endpoints also settle their unique equator crossing.
    /// Longitude monotonicity and strict latitude curvature can exclude a point
    /// on the outer side of a same-hemisphere coordinate chord. Other pairs
    /// deliberately return `Unsupported`.
    pub(crate) fn axis_position(
        frame: GeographicFrame,
        source: [Point; 2],
        probe: Point,
    ) -> Result<NormalAxisPosition> {
        if frame.longitude().unit().recognized_period().is_none()
            && source
                .iter()
                .all(|p| Latitude::from_admitted(frame, p.y).get() == 0.0)
        {
            if Latitude::from_admitted(frame, probe.y).get() != 0.0 {
                return Ok(NormalAxisPosition::Outside);
            }
            let context = SourceAngles::new()?;
            let argument = |x: f64| {
                OriginalSphericalAngle::native_exact(
                    frame.longitude().unit(),
                    &ExactRational::from_f64(x)
                        .try_subtract(&ExactRational::from_f64(source[0].x))?,
                )
            };
            let (Some(delta), Some(probe)) = (
                argument(source[1].x)?.minor_lift(&context)?,
                argument(probe.x)?.minor_lift(&context)?,
            ) else {
                return Ok(NormalAxisPosition::Unsupported);
            };
            return angular_interval_position(&context, &delta, &probe);
        }
        let Some(arc) = NativeAxisArc::new(frame, source)? else {
            if chord_side_excludes(frame, source, probe)? {
                return Ok(NormalAxisPosition::Outside);
            }
            if Latitude::from_admitted(frame, probe.y).get().to_bits() == 0.0_f64.to_bits()
                && let Some(longitude) = equatorial_midpoint(frame, source)?
            {
                return Ok(if same_angular_longitude(frame, &longitude, probe.x)? {
                    NormalAxisPosition::Parameter(ExactRational::from_f64(0.5))
                } else {
                    NormalAxisPosition::Outside
                });
            }
            return Ok(NormalAxisPosition::Unsupported);
        };
        let Some(coordinate) = arc.axis.coordinate(frame, probe)? else {
            return Ok(NormalAxisPosition::Outside);
        };
        arc.position(frame, &coordinate)
    }

    /// Prepare a source position on an equatorial or meridional original arc.
    ///
    /// This compares the ideal source position before native-coordinate rounding.
    /// Its coordinate admits different endpoint pairs, partial overlaps, reversed
    /// directions and periodic aliases. `parameter` is admitted in `[0, 1]`.
    /// Transferring a numerical inverse does not qualify its field agreement.
    /// Other original great circles return `None`.
    pub(crate) fn axis_sample(
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactRational,
    ) -> Result<Option<NormalAxisSample>> {
        let Some(arc) = NativeAxisArc::new(frame, source)? else {
            return Ok(None);
        };
        let coordinate = arc.start.try_add(&arc.delta.try_product(parameter)?)?;
        Ok(Some(NormalAxisSample {
            frame,
            axis: arc.axis,
            coordinate,
        }))
    }

    /// Transfer a sample between an original arc and its coordinate-proven half.
    ///
    /// A shared endpoint and a latitude-reflected equatorial midpoint establish
    /// the same minor carrier without a sampled trigonometric equality. Both
    /// orientations are supported; a position outside the recipient is absent.
    /// `parameter` is an admitted original fraction. The transfer establishes
    /// incidence, not inverse qualification or selected-fragment membership.
    pub(crate) fn midpoint_subarc_parameter(
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactRational,
        recipient: [Point; 2],
    ) -> Result<Option<ExactRational>> {
        let half = ExactRational::from_f64(0.5);
        let landmark = |arc: [Point; 2], point: Point| -> Result<Option<ExactRational>> {
            if frame.same_spherical_site(arc[0], point)? {
                return Ok(Some(ExactRational::zero()));
            }
            if frame.same_spherical_site(arc[1], point)? {
                return Ok(Some(ExactRational::one()));
            }
            if Latitude::from_admitted(frame, point.y).get().to_bits() == 0.0_f64.to_bits()
                && let Some(longitude) = equatorial_midpoint(frame, arc)?
                && same_angular_longitude(frame, &longitude, point.x)?
            {
                return Ok(Some(half.clone()));
            }
            Ok(None)
        };
        let interval = |arc, endpoints: [Point; 2]| -> Result<Option<[ExactRational; 2]>> {
            let (Some(first), Some(last)) =
                (landmark(arc, endpoints[0])?, landmark(arc, endpoints[1])?)
            else {
                return Ok(None);
            };
            if first.try_cmp(&last)?.is_eq()
                || !first.try_cmp(&half)?.is_eq() && !last.try_cmp(&half)?.is_eq()
            {
                return Ok(None);
            }
            Ok(Some([first, last]))
        };
        let mapped = if let Some([first, last]) = interval(recipient, source)? {
            first.try_add(&last.try_subtract(&first)?.try_product(parameter)?)?
        } else if let Some([first, last]) = interval(source, recipient)? {
            parameter
                .try_subtract(&first)?
                .try_quotient(&last.try_subtract(&first)?)?
        } else {
            return Ok(None);
        };
        if mapped.try_cmp(&ExactRational::zero())?.is_lt()
            || mapped.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
        Ok(Some(mapped))
    }

    /// Publish a latitude-reflected source midpoint with its actual rounding error.
    ///
    /// The equatorial position follows from original-coordinate symmetry,
    /// independently of numerical trigonometry or an encoded ray.
    pub(crate) fn native_midpoint(
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<Option<NormalArcSample>> {
        Self::native_midpoint_position(frame, source)?
            .map(|position| {
                publish_native_sample(
                    frame,
                    &position,
                    ExactRational::zero(),
                    &ExactRational::one(),
                )
            })
            .transpose()
    }

    /// Retain a latitude-reflected midpoint before optional residual accounting.
    fn native_midpoint_position(
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<Option<NativeAngularPosition>> {
        let Some(longitude) = equatorial_midpoint(frame, source)? else {
            return Ok(None);
        };
        NativeAngularPosition::angular_latitude(
            frame,
            longitude.native_coordinate(frame.longitude().unit())?,
            OriginalSphericalAngle::from_quarters(ExactRational::zero()),
        )
        .map(Some)
    }

    /// Publish the angular midpoint with evaluator and actual native rounding error.
    ///
    /// Coordinate-defined circles retain their exact native midpoint. Other
    /// midpoints reuse conditioned source half-sums before normalization, choosing
    /// latitude near the equator and colatitude near a pole. Short polar caps'
    /// horizontal evaluation error scales with the cap, not the sphere.
    /// `frame` and `source` are the original frame and pair used for this arc.
    pub(crate) fn midpoint_sample(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<NormalArcSample> {
        self.midpoint_position(frame, source)?
            .publish(self, frame, source)
    }

    /// Evaluate the source-conditioned midpoint without preparing its error.
    fn midpoint_position(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<NormalSamplePosition> {
        let half = ExactDyadic::from_f64(0.5);
        if let Some(axis) = Self::axis_sample(frame, source, &ExactRational::from_f64(0.5))? {
            return axis.position().map(NormalSamplePosition::Exact);
        }
        if let Some(sample) = self.local_sample_position(frame, source, &half)? {
            return Ok(sample);
        }
        let coordinates = source.map(|point| {
            [
                ExactDyadic::from_f64(point.x),
                ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get()),
            ]
        });
        let ConditionedHalfDirections {
            longitude_midpoint,
            sum,
            ..
        } = ConditionedHalfDirections::new(frame, &coordinates)?;
        native_direction_coordinates(frame, &ExactRational::from_dyadic(longitude_midpoint), sum)
            .map(NormalSamplePosition::Nonlocal)
    }

    /// Attach the nonlocal evaluator allowance and actual native publication error.
    ///
    /// Short footprints reaching this path are polar caps; their homogeneous
    /// horizontal arithmetic scales with the original cap, including cancellation
    /// when the sample approaches its pole. Other footprints keep the ordinary
    /// whole-sphere numerical allowance.
    fn publish_nonlocal_sample(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        coordinates: &NativeAngularPosition,
    ) -> Result<NormalArcSample> {
        let (evaluation_error, longitude_scale) = self.nonlocal_source_error(frame, source)?;
        publish_native_sample(frame, coordinates, evaluation_error, &longitude_scale)
    }

    /// Interpret admitted finite source coordinates as a minor normal-sphere arc.
    ///
    /// Coincident positions return `None`, denoting a constant path rather than
    /// empty geometry. Exact antipodes cannot define a unique arc and are rejected.
    pub(crate) fn from_admitted(
        frame: GeographicFrame,
        records: &[Point; 2],
    ) -> Result<Option<Self>> {
        Self::from_admitted_with_work(frame, records, &mut Unmetered)
    }

    /// Interpret source endpoints and charge preparation before retaining the arc.
    pub(crate) fn from_admitted_with_work(
        frame: GeographicFrame,
        records: &[Point; 2],
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        work.charge_into_error(2)?;
        let coordinates = records.map(|point| {
            [
                ExactDyadic::from_f64(point.x),
                ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get()),
            ]
        });
        Self::from_admitted_native_with_work(frame, &coordinates, work)
    }

    /// Build the same arc before narrowing admitted native coordinates.
    ///
    /// Latitude must already lie between the frame's poles. Conventional
    /// longitude units retain their exact quotient; held-factor dyadics are
    /// interpreted as written, before either coordinate or radian narrowing.
    pub(crate) fn from_admitted_native(
        frame: GeographicFrame,
        records: &[[ExactDyadic; 2]; 2],
    ) -> Result<Option<Self>> {
        Self::from_admitted_native_with_work(frame, records, &mut Unmetered)
    }

    fn from_admitted_native_with_work(
        frame: GeographicFrame,
        records: &[[ExactDyadic; 2]; 2],
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let ConditionedHalfDirections {
            longitude_midpoint,
            sum,
            difference,
            longitude_half,
        } = ConditionedHalfDirections::new_with_work(frame, records, work)?;
        let Some((tangent, sine_half)) = normalize_with_work(&difference, work)? else {
            return Ok(None);
        };
        let Some((midpoint, cosine_half)) = normalize_with_work(&sum, work)? else {
            return Err(GeometryErrorKind::AntipodalSphericalEdge.into());
        };

        let angle = if sine_half
            .cmp_magnitude_with_work(
                &cosine_half
                    .try_product_with_work(&ExactDyadic::from_f64(f64::EPSILON.sqrt()), work)?,
                work,
            )?
            .is_le()
        {
            // atan(x) differs from x by at most epsilon/3 relatively here.
            // Keep the small sine factor until final physical scaling.
            let cosine = ExactRational::from_dyadic(cosine_half).round_with_work(work)?;
            sine_half.try_product_with_work(&ExactDyadic::from_f64(2.0 / cosine), work)?
        } else {
            let scale = if sine_half
                .cmp_magnitude_with_work(&cosine_half, work)?
                .is_ge()
            {
                &sine_half
            } else {
                &cosine_half
            };
            let sine = round_ratio_with_work(&sine_half, scale, work)?;
            let cosine = round_ratio_with_work(&cosine_half, scale, work)?;
            work.charge_into_error(1)?;
            ExactDyadic::from_f64(2.0 * sine.atan2(cosine))
        };
        let [sine_longitude, cosine_longitude] =
            longitude_sincos_with_work(frame, &longitude_midpoint, work)?;
        let sine_longitude = ExactRational::from_dyadic(sine_longitude).round_with_work(work)?;
        let cosine_longitude =
            ExactRational::from_dyadic(cosine_longitude).round_with_work(work)?;
        work.charge_into_error(1)?;
        let (sine_prime, cosine_prime) = frame.prime_meridian_radians().sin_cos();
        let sine = sine_longitude * cosine_prime + cosine_longitude * sine_prime;
        let cosine = cosine_longitude * cosine_prime - sine_longitude * sine_prime;
        let rotate = |[x, y, z]: [f64; 3]| [x * cosine - y * sine, x * sine + y * cosine, z];
        // A sum/difference of independently evaluated half angles can lose a
        // small endpoint latitude or pole gap. Use its own latitude and the
        // already reduced half-longitude in the same midpoint chart instead.
        let [sl, cl] = longitude_half;
        let sl = ExactRational::from_dyadic(sl).round_with_work(work)?;
        let cl = ExactRational::from_dyadic(cl).round_with_work(work)?;
        let mut endpoint = |latitude: &ExactDyadic, half_sine: f64| -> Result<[f64; 3]> {
            let [sp, cp] = latitude_sincos_with_work(frame, latitude, work)?;
            let sp = ExactRational::from_dyadic(sp).round_with_work(work)?;
            let cp = ExactRational::from_dyadic(cp).round_with_work(work)?;
            Ok(rotate([
                cp * cl,
                cp * half_sine,
                sp * frame.latitude_orientation_sign(),
            ]))
        };
        let start = endpoint(&records[0][1], -sl)?;
        let end = endpoint(&records[1][1], sl)?;
        Ok(Some(Self {
            midpoint: rotate(midpoint),
            tangent: rotate(tangent),
            endpoints: [start, end],
            angle,
        }))
    }

    /// Numerical angular extent in radians, retained before physical scaling.
    pub(crate) const fn angle(&self) -> &ExactDyadic {
        &self.angle
    }

    /// Global normal and unit angular tangent in the differential's own frame.
    ///
    /// A source-native sample can retain another longitude at a pole. Consumers
    /// lifting a normal-map azimuth into a global vector must use this normal's
    /// longitude, or request the differential in their sample's longitude frame.
    pub(crate) fn differential_at_parameter(&self, parameter: f64) -> Result<([f64; 3], [f64; 3])> {
        let angle = ExactRational::from_dyadic(self.angle.clone()).round()?;
        let from_end = parameter.to_bits() == 1.0_f64.to_bits();
        if parameter == 0.0 || from_end {
            Ok(self.endpoint_differential(from_end, angle))
        } else {
            Ok(self.differential((parameter - 0.5) * angle))
        }
    }

    /// Source-conditioned endpoint normal and forward angular tangent.
    ///
    /// The endpoint normal is formed from the admitted source before narrowing
    /// the midpoint basis. An endpoint-relative rotation retains small normal
    /// components when measuring a highly eccentric surface.
    pub(crate) const fn endpoint_normal(&self, from_end: bool) -> [f64; 3] {
        directed_origin(self.endpoints, from_end)
    }

    /// Evaluate a forward endpoint tangent using the caller's already narrowed extent.
    pub(crate) fn endpoint_differential(&self, from_end: bool, angle: f64) -> ([f64; 3], [f64; 3]) {
        let offset = if from_end { angle * 0.5 } else { -angle * 0.5 };
        (self.endpoint_normal(from_end), self.differential(offset).1)
    }

    /// Estimate an original parameter from native coordinates before ray rounding.
    ///
    /// Endpoint-relative phases retain tiny fractions and complements until the
    /// request owner evaluates source fields. The result remains an unqualified
    /// numerical inverse, including exact-looking zero and one. `source` is the
    /// original pair that constructed this arc; `probe` is admitted in its frame.
    pub(crate) fn project_native_unqualified(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        probe: Point,
        interval: [f64; 2],
    ) -> Result<ExactRational> {
        let phase = |from_end: bool| -> Result<ExactRational> {
            let start = directed_origin(source, from_end);
            let direction = self.endpoint_tangent(frame, source, from_end)?;
            let [east, north, denominator] = stereographic_source_coordinates(frame, start, probe)?;
            let sine = east
                .try_product(&ExactDyadic::from_f64(direction[0]))?
                .try_add(north.try_product(&ExactDyadic::from_f64(direction[1]))?)?;
            let cosine = ExactDyadic::one().try_subtract(denominator)?;
            unqualified_phase(sine, cosine)
        };
        self.parameter_from_endpoint_phases(&phase(false)?, &phase(true)?, interval)
    }

    /// Estimate an original field inverse from a retained homogeneous direction.
    ///
    /// Positive native-carrier weights reach this boundary before either their
    /// coordinate or emitted XY is narrowed. The original pair and frame are
    /// those used for this arc. The result remains Unqualified at every value,
    /// including zero and one; it cannot establish source incidence.
    pub(crate) fn project_direction_unqualified(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        direction: &[ExactDyadic; 3],
        interval: [f64; 2],
    ) -> Result<ExactRational> {
        self.project_direction_unqualified_with_work(
            frame,
            source,
            direction,
            interval,
            &mut Unmetered,
        )
    }

    pub(crate) fn project_direction_unqualified_with_work(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        direction: &[ExactDyadic; 3],
        interval: [f64; 2],
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let phase = |from_end: bool, work: &mut _| -> Result<ExactRational> {
            Work::charge_into_error(work, 1)?;
            let tangent = self.endpoint_tangent_with_work(frame, source, from_end, work)?;
            let [east, north, cosine] = source_frame_coordinates_with_work(
                frame,
                directed_origin(source, from_end),
                direction,
                work,
            )?;
            let sine = east
                .try_product_with_work(&ExactDyadic::from_f64(tangent[0]), work)?
                .try_add_with_work(
                    north.try_product_with_work(&ExactDyadic::from_f64(tangent[1]), work)?,
                    work,
                )?;
            unqualified_phase_with_work(sine, cosine, work)
        };
        self.parameter_from_endpoint_phases_with_work(
            &phase(false, work)?,
            &phase(true, work)?,
            interval,
            work,
        )
    }

    /// Unit east/north direction towards the other original endpoint.
    fn endpoint_tangent(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        from_end: bool,
    ) -> Result<[f64; 2]> {
        self.endpoint_tangent_with_work(frame, source, from_end, &mut Unmetered)
    }

    fn endpoint_tangent_with_work(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        from_end: bool,
        work: &mut impl Work,
    ) -> Result<[f64; 2]> {
        let [start, end] = if from_end {
            [source[1], source[0]]
        } else {
            source
        };
        if self
            .angle
            .cmp_with_work(&ExactDyadic::from_f64(f64::EPSILON.sqrt()), work)?
            .is_le()
        {
            let [east, north, _] =
                stereographic_source_coordinates_with_work(frame, start, end, work)?;
            let [east, north, _] = normalize_with_work(&[east, north, ExactDyadic::zero()], work)?
                .expect("a nonconstant local arc has a forward tangent")
                .0;
            return Ok([east, north]);
        }
        // The conditioned whole-arc basis owns nearly antipodal directions.
        // A sin(D) endpoint difference is ill-conditioned there.
        let angle = ExactRational::from_dyadic(self.angle.try_clone_with_work(work)?)
            .round_with_work(work)?;
        work.charge_into_error(1)?;
        let (_, tangent) = self.endpoint_differential(from_end, angle);
        let tangent = if from_end {
            tangent.map(|value| -value)
        } else {
            tangent
        };
        // CRS84 uses bounded scalar native-quarter and zero-meridian reduction.
        work.charge_into_error(1)?;
        let [[sl, cl], [sp, cp]] = super::spherical_angles::basis(frame, start)?;
        let [x, y, z] = tangent;
        Ok([-x * sl + y * cl, -x * sp * cl - y * sp * sl + z * cp])
    }

    /// Use the nearer endpoint phase and clamp without narrowing its complement.
    fn parameter_from_endpoint_phases(
        &self,
        start: &ExactRational,
        end: &ExactRational,
        interval: [f64; 2],
    ) -> Result<ExactRational> {
        self.parameter_from_endpoint_phases_with_work(start, end, interval, &mut Unmetered)
    }

    fn parameter_from_endpoint_phases_with_work(
        &self,
        start: &ExactRational,
        end: &ExactRational,
        interval: [f64; 2],
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let magnitude = |value: &ExactRational, work: &mut _| -> Result<ExactRational> {
            let (numerator, denominator) = value.components();
            ExactRational::new_with_work(
                numerator.try_clone_with_work(work)?.abs(),
                denominator.try_clone_with_work(work)?,
                work,
            )
        };
        let extent = ExactRational::from_dyadic(self.angle.try_clone_with_work(work)?);
        let parameter = if magnitude(start, work)?
            .try_cmp_with_work(&magnitude(end, work)?, work)?
            .is_le()
        {
            start.try_quotient_with_work(&extent, work)?
        } else {
            ExactRational::one()
                .try_subtract_with_work(&end.try_quotient_with_work(&extent, work)?, work)?
        };
        let [lower, upper] = interval.map(ExactRational::from_f64);
        if parameter.try_cmp_with_work(&lower, work)?.is_lt() {
            Ok(lower)
        } else if parameter.try_cmp_with_work(&upper, work)?.is_gt() {
            Ok(upper)
        } else {
            Ok(parameter)
        }
    }

    /// Publish the position at an admitted `[0, 1]` angular source parameter.
    ///
    /// `source` and `frame` are the pair that constructed this arc. The ordinary
    /// coordinate-only path avoids unused evaluator/publication-error accounting,
    /// including source-conditioned midpoint and short-tail positions.
    /// Endpoints retain their original XY; ordinate owners retain their records.
    pub(crate) fn point_at_parameter(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: f64,
    ) -> Result<Point> {
        let parameter = ExactDyadic::from_f64(parameter);
        self.point_at_source_parameter(frame, source, &parameter)
    }

    /// Publish XY at an exact admitted original angular source fraction.
    ///
    /// This uses the same placement and sheet as [`Self::source_sample`]
    /// without computing its evaluator and publication displacement.
    pub(crate) fn point_at_source_parameter(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
    ) -> Result<Point> {
        let placement = self.sample_frame(frame, source, parameter)?;
        self.position_in_frame(frame, source, parameter, placement)?
            .point(frame)
    }

    /// Evaluate an original angular fraction before phase or coordinate narrowing.
    ///
    /// `source` and `frame` are the pair that constructed this arc; `parameter`
    /// is admitted in `[0, 1]`. Coordinate great circles, midpoints and short
    /// endpoint tails use their native samplers. Ordinary samples retain the
    /// normal-basis path. Small phases and underflowing direction components
    /// reuse conditioned source half-directions before native angular division,
    /// without retaining another basis or a source graph.
    pub(crate) fn source_sample(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
    ) -> Result<NormalArcSample> {
        self.position_in_frame(
            frame,
            source,
            parameter,
            self.sample_frame(frame, source, parameter)?,
        )?
        .publish(self, frame, source)
    }

    /// Retain only the phase/direction needed by coordinate and error consumers.
    fn sample_frame(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
    ) -> Result<NormalSampleFrame> {
        if parameter.is_zero() {
            return Ok(NormalSampleFrame::Endpoint(source[0]));
        }
        if parameter.cmp(&ExactDyadic::one()).is_eq() {
            return Ok(NormalSampleFrame::Endpoint(source[1]));
        }
        let half = ExactDyadic::from_f64(0.5);
        if parameter.cmp(&half).is_eq() {
            return Ok(NormalSampleFrame::Midpoint);
        }
        let phase = parameter
            .clone()
            .try_subtract(half)?
            .try_product(&self.angle)?;
        let (normal, _) = self.differential(ExactRational::from_dyadic(phase.clone()).round()?);
        let relative = if phase.sign() == ExactSign::Negative {
            parameter.clone()
        } else {
            ExactDyadic::one().try_subtract(parameter.clone())?
        };
        let tail = self.angle.try_product(&relative)?;
        let small = ExactDyadic::from_f64(f64::EPSILON.sqrt());
        let conditioned = phase.cmp_magnitude(&small).is_le()
            || tail.cmp(&small).is_le()
            || source.iter().all(|point| {
                // A prime-meridian rotation can hide a small native longitude
                // even when every global direction component is ordinary.
                (point.x * frame.longitude().radians_per_unit()).abs() <= f64::EPSILON.sqrt()
            })
            || normal
                .iter()
                .any(|component| component.abs() < f64::MIN_POSITIVE);
        Ok(if conditioned {
            NormalSampleFrame::Conditioned(phase)
        } else {
            NormalSampleFrame::Ordinary(normal)
        })
    }

    /// Evaluate a prepared placement before optional native publication accounting.
    fn position_in_frame(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
        placement: NormalSampleFrame,
    ) -> Result<NormalSamplePosition> {
        let coordinates = match placement {
            NormalSampleFrame::Endpoint(point) => {
                return Ok(NormalSamplePosition::Endpoint(point));
            },
            NormalSampleFrame::Midpoint => return self.midpoint_position(frame, source),
            NormalSampleFrame::Conditioned(phase) => {
                if let Some(axis) = Self::axis_sample(
                    frame,
                    source,
                    &ExactRational::from_dyadic(parameter.clone()),
                )? {
                    return axis.position().map(NormalSamplePosition::Exact);
                }
                if let Some(sample) = self.local_sample_position(frame, source, parameter)? {
                    return Ok(sample);
                }
                let records = source.map(|point| {
                    [
                        ExactDyadic::from_f64(point.x),
                        ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get()),
                    ]
                });
                let ConditionedHalfDirections {
                    longitude_midpoint,
                    sum,
                    difference,
                    ..
                } = ConditionedHalfDirections::new(frame, &records)?;
                let (_, sum_norm) = normalize(&sum)?
                    .expect("an admitted non-antipodal source has a nonzero midpoint");
                let (_, difference_norm) =
                    normalize(&difference)?.expect("a nonconstant source has a nonzero tangent");
                let [sine, cosine] =
                    SourceAngles::new()?.sin_cos(&ExactRational::from_dyadic(phase))?;
                let common_cosine = difference_norm.try_product(&cosine)?;
                let common_sine = sum_norm.try_product(&sine)?;
                let mut direction = [
                    ExactDyadic::zero(),
                    ExactDyadic::zero(),
                    ExactDyadic::zero(),
                ];
                for ((component, midpoint), tangent) in
                    direction.iter_mut().zip(sum).zip(difference)
                {
                    *component = midpoint
                        .try_product(&common_cosine)?
                        .try_add(tangent.try_product(&common_sine)?)?;
                }
                native_direction_coordinates(
                    frame,
                    &ExactRational::from_dyadic(longitude_midpoint),
                    direction,
                )?
            },
            NormalSampleFrame::Ordinary(normal) => {
                global_direction_coordinates(frame, normal.map(ExactDyadic::from_f64))?
            },
        };
        Ok(NormalSamplePosition::Nonlocal(coordinates))
    }

    /// Publish a local direction using its full evaluation footprint.
    ///
    /// Projection supplies both its foot and probe; forward continuation uses
    /// its own direction for both. The source extent is not part of this bound.
    fn local_direction_sample(
        frame: GeographicFrame,
        origin: Point,
        local: &[ExactDyadic; 3],
        probe: &[ExactDyadic; 3],
    ) -> Result<Option<NormalArcSample>> {
        let slope = |[x, y, z]: &[ExactDyadic; 3]| -> Result<Option<ExactRational>> {
            if z.sign() != ExactSign::Positive {
                return Ok(None);
            }
            ExactRational::new(x.clone().abs().try_add(y.clone().abs())?, z.clone()).map(Some)
        };
        let (Some(footprint), Some(probe_footprint)) = (slope(local)?, slope(probe)?) else {
            return Ok(None);
        };
        let footprint = if footprint.try_cmp(&probe_footprint)?.is_lt() {
            probe_footprint
        } else {
            footprint
        };
        if footprint
            .try_cmp(&ExactRational::from_f64(f64::EPSILON.sqrt()))?
            .is_gt()
        {
            return Ok(None);
        }
        let latitude = Latitude::from_admitted(frame, origin.y).get();
        let [_, cosine] = latitude_sincos(frame, &ExactDyadic::from_f64(latitude))?;
        let cosine = cosine.abs();
        if cosine.is_zero()
            || footprint
                .try_cmp(
                    &ExactRational::from_dyadic(cosine.clone())
                        .try_product(&ExactRational::from_f64(1.0 / 16.0))?,
                )?
                .is_gt()
        {
            return Ok(None);
        }
        let [east, north, outward] = local;
        let correction = |value: &ExactDyadic, unit: f64, sign: f64| {
            ExactRational::new(
                value.try_product(&ExactDyadic::from_f64(sign))?,
                outward.clone(),
            )?
            .try_quotient(&ExactRational::from_f64(unit))
        };
        let longitude =
            ExactRational::from_dyadic(native_origin(frame, ExactDyadic::from_f64(origin.x))?)
                .try_add(
                    &correction(
                        east,
                        frame.longitude().radians_per_unit(),
                        frame.longitude_orientation_sign(),
                    )?
                    .try_quotient(&ExactRational::from_dyadic(cosine.clone()))?,
                )?;
        let latitude = ExactRational::from_f64(latitude).try_add(&correction(
            north,
            frame.latitude_radians_per_unit(),
            frame.latitude_orientation_sign(),
        )?)?;
        publish_native_sample(
            frame,
            &NativeAngularPosition::native(frame, [longitude, latitude])?,
            local_sample_error(&footprint, &cosine)?,
            &local_longitude_scale(&cosine)?,
        )
        .map(Some)
    }

    /// Sample a short original footprint before narrowing its local displacement.
    ///
    /// This first-order east/north chart uses an original endpoint as its origin,
    /// not a rounded global unit ray. A short whole arc uses its conditioned
    /// endpoint displacement; a longer arc uses its endpoint tangent over a short
    /// tail. The local angular footprint must be at most one sixteenth of the
    /// endpoint latitude cosine and at most sqrt(epsilon). Elsewhere the ordinary
    /// normal-basis sampler owns positioning. A returned sample retains both
    /// Taylor/evaluation error and the final binary64 coordinate residual;
    /// neither is interval half-width.
    /// A coordinate-defined equatorial midpoint can be returned outside this
    /// footprint; it carries its own exact native publication residual.
    /// `source` is the original pair used to construct this arc; `parameter` is
    /// an admitted original angular fraction in `[0, 1]`.
    pub(crate) fn local_sample(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
    ) -> Result<Option<NormalArcSample>> {
        self.local_sample_position(frame, source, parameter)?
            .map(|position| position.publish(self, frame, source))
            .transpose()
    }

    /// Retain the existing local chart and footprint before residual accounting.
    fn local_sample_position(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: &ExactDyadic,
    ) -> Result<Option<NormalSamplePosition>> {
        if parameter.cmp(&ExactDyadic::from_f64(0.5)).is_eq()
            && let Some(position) = Self::native_midpoint_position(frame, source)?
        {
            return Ok(Some(NormalSamplePosition::Exact(position)));
        }
        let whole_local = self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_le();
        let from_end = !whole_local && parameter.cmp(&ExactDyadic::from_f64(0.5)).is_gt();
        let angle = if whole_local {
            self.angle.clone()
        } else {
            let relative = if from_end {
                ExactDyadic::one().try_subtract(parameter.clone())?
            } else {
                parameter.clone()
            };
            self.angle.try_product(&relative)?
        };
        if angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_gt()
        {
            return Ok(None);
        }
        let [start, end] = if from_end {
            [source[1], source[0]]
        } else {
            source
        };
        let latitude = Latitude::from_admitted(frame, start.y).get();
        let [_, cosine] = latitude_sincos(frame, &ExactDyadic::from_f64(latitude))?;
        let cosine = cosine.abs();
        if cosine.is_zero()
            || angle
                .cmp(&cosine.try_product(&ExactDyadic::from_f64(1.0 / 16.0))?)
                .is_gt()
        {
            return Ok(None);
        }
        let [east, north] = if whole_local {
            let [east, north, _] = stereographic_source_coordinates(frame, start, end)?;
            [east.try_product(parameter)?, north.try_product(parameter)?]
        } else {
            let [east, north] = self.endpoint_tangent(frame, source, from_end)?;
            [
                angle.try_product(&ExactDyadic::from_f64(east))?,
                angle.try_product(&ExactDyadic::from_f64(north))?,
            ]
        };
        let native_delta = |component: ExactDyadic, unit: f64, sign: f64| {
            ExactRational::new(
                component.try_product(&ExactDyadic::from_f64(sign))?,
                ExactDyadic::from_f64(unit),
            )
        };
        let longitude_delta = native_delta(
            east,
            frame.longitude().radians_per_unit(),
            frame.longitude_orientation_sign(),
        )?
        .try_quotient(&ExactRational::from_dyadic(cosine.clone()))?;
        let latitude_delta = native_delta(
            north,
            frame.latitude_radians_per_unit(),
            frame.latitude_orientation_sign(),
        )?;
        let longitude =
            ExactRational::from_dyadic(native_origin(frame, ExactDyadic::from_f64(start.x))?)
                .try_add(&longitude_delta)?;
        let latitude = ExactRational::from_f64(latitude).try_add(&latitude_delta)?;
        // Along the minor arc, the horizontal norm stays above 15c/16.
        // Latitude's second derivative is at most D²/(15c/16);
        // longitude's is at most 2D²/(15c/16)². A connecting parallel has
        // cosine at most 2c, so their L1 angular displacement is below
        // 8D²/c, including the sin(D) tangent approximation. Conditioned
        // east/north evaluation contributes a practical 128 epsilon D;
        // its longitude inverse-cosine factor cancels in that parallel.
        Ok(Some(NormalSamplePosition::Local {
            position: NativeAngularPosition::native(frame, [longitude, latitude])?,
            angle,
            cosine,
        }))
    }

    /// Complete original-curve displacement from its endpoint chord in a local chart.
    ///
    /// The first-order local chart bounds the curve and its endpoint by the
    /// same Taylor/evaluation allowance. Replacing the affine endpoint therefore
    /// doubles that allowance. No interior coordinate is published, so witness
    /// rounding contributes nothing to this geometric cover.
    pub(crate) fn local_chord_error_bound(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<Option<ExactRational>> {
        if self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_gt()
        {
            return Ok(None);
        }
        let [_, cosine] = latitude_sincos(
            frame,
            &ExactDyadic::from_f64(Latitude::from_admitted(frame, source[0].y).get()),
        )?;
        let cosine = cosine.abs();
        if cosine.is_zero()
            || self
                .angle
                .cmp(&cosine.try_product(&ExactDyadic::from_f64(1.0 / 16.0))?)
                .is_gt()
        {
            return Ok(None);
        }
        Ok(Some(
            local_sample_error(&ExactRational::from_dyadic(self.angle.clone()), &cosine)?
                .try_product(&ExactRational::from_f64(2.0))?,
        ))
    }

    /// Uniform evaluator/publication displacement for the local sampler.
    ///
    /// Nearest rounding is bounded both by half an output spacing and by the
    /// distance to a representable spelling of the original start. Taking the
    /// smaller bound keeps a tiny correction useful at a large coordinate origin.
    /// `source` is the same original pair used to construct this arc.
    pub(crate) fn local_error_bound(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<Option<ExactRational>> {
        // A short tail does not supply a uniform allowance for a longer arc.
        if self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_gt()
        {
            return Ok(None);
        }
        let Some(end) = self.local_sample(frame, source, &ExactDyadic::one())? else {
            return Ok(None);
        };
        let start_longitude =
            ExactRational::from_dyadic(native_origin(frame, ExactDyadic::from_f64(source[0].x))?);
        let start = Point::new_raw_xy(
            start_longitude.round()?,
            Latitude::from_admitted(frame, source[0].y).get(),
        );
        let [_, cosine] = latitude_sincos(frame, &ExactDyadic::from_f64(start.y))?;
        let longitude_scale = local_longitude_scale(&cosine.abs())?;
        let origin_error = native_longitude_residual(frame, &start_longitude, start.x)?
            .try_product(&ExactRational::from_f64(
                frame.longitude().radians_per_unit(),
            ))?
            .try_product(&longitude_scale)?;
        let mut publication = ExactRational::zero();
        for (first, last, unit, weight, longitude) in [
            (
                start.x,
                end.point.x,
                frame.longitude().radians_per_unit(),
                longitude_scale,
                true,
            ),
            (
                start.y,
                end.point.y,
                frame.latitude_radians_per_unit(),
                ExactRational::one(),
                false,
            ),
        ] {
            let mut magnitude = first.abs().max(last.abs());
            if longitude {
                let difference =
                    ExactRational::from_f64(last).try_subtract(&ExactRational::from_f64(first))?;
                let (_, lift) = split_rational_native_site_with_work(
                    &difference,
                    frame.longitude().period(),
                    frame.longitude().half_period(),
                    &mut Unmetered,
                )?;
                if !lift.is_zero() {
                    magnitude = magnitude.max(frame.longitude().half_period());
                }
            }
            let magnitude = magnitude.next_up();
            let upper = magnitude.next_up();
            if !upper.is_finite() {
                return Ok(None);
            }
            let half_spacing = ExactRational::from_f64(upper)
                .try_subtract(&ExactRational::from_f64(magnitude))?
                .try_product(&ExactRational::from_f64(0.5))?
                .try_product(&ExactRational::from_f64(unit))?
                .try_product(&weight)?;
            let delta = if longitude {
                native_longitude_residual(frame, &ExactRational::from_f64(last), first)?
            } else {
                let delta =
                    ExactRational::from_f64(last).try_subtract(&ExactRational::from_f64(first))?;
                let (numerator, denominator) = delta.components();
                ExactRational::new(numerator.clone().abs(), denominator.clone())?
            };
            let mut displacement = delta
                .try_product(&ExactRational::from_f64(unit))?
                .try_product(&weight)?
                .try_add(&end.publication_angle)?;
            if longitude {
                displacement = displacement.try_add(&origin_error)?;
            }
            publication =
                publication.try_add(&if half_spacing.try_cmp(&displacement)?.is_le() {
                    half_spacing
                } else {
                    displacement
                })?;
        }
        Ok(Some(end.approximation_angle.try_add(&publication)?))
    }

    /// Normal direction and its derivative per radian from the arc midpoint.
    ///
    /// The offset lies in the arc's symmetric angular interval. Surface
    /// evaluation must allow the ordinary rounding in the direction's norm.
    pub(crate) fn differential(&self, midpoint_angle: f64) -> ([f64; 3], [f64; 3]) {
        Self::rotate_differential(self.midpoint, self.tangent, midpoint_angle)
    }

    /// Rotate an admitted normal and forward unit tangent by a signed angle
    /// in radians. The caller owns the choice of anchor and any literal
    /// endpoint substitution; this only evaluates the numerical basis.
    pub(crate) fn rotate_differential(
        [mx, my, mz]: [f64; 3],
        [tx, ty, tz]: [f64; 3],
        angle: f64,
    ) -> ([f64; 3], [f64; 3]) {
        let (sine, cosine) = angle.sin_cos();
        (
            [
                mx * cosine + tx * sine,
                my * cosine + ty * sine,
                mz * cosine + tz * sine,
            ],
            [
                tx * cosine - mx * sine,
                ty * cosine - my * sine,
                tz * cosine - mz * sine,
            ],
        )
    }

    /// Difference of two normal directions, with both offsets measured from the
    /// midpoint. Half-angle differences retain short travel without subtracting
    /// independently rounded unit rays.
    pub(crate) fn displacement(&self, from: f64, to: f64) -> [f64; 3] {
        let half_difference = ((to - from) * 0.5).sin();
        let (sine_midpoint, cosine_midpoint) = from.midpoint(to).sin_cos();
        let cosine_difference = -2.0 * sine_midpoint * half_difference;
        let sine_difference = 2.0 * cosine_midpoint * half_difference;
        let [mx, my, mz] = self.midpoint;
        let [tx, ty, tz] = self.tangent;
        [[mx, tx], [my, ty], [mz, tz]]
            .map(|[midpoint, tangent]| midpoint * cosine_difference + tangent * sine_difference)
    }
}

/// Contact on two coordinate great circles, using their exact circle coordinates.
fn coordinate_axis_contact(
    frame: GeographicFrame,
    left: &NativeAxisArc,
    right: &NativeAxisArc,
) -> Result<bool> {
    match (left.axis, right.axis) {
        // Closed minor arcs in one circle overlap only if an endpoint belongs
        // to the other arc; those original-coordinate tests already ran.
        (NativeNormalAxis::Equator, NativeNormalAxis::Equator) => Ok(false),
        (NativeNormalAxis::Meridian { .. }, NativeNormalAxis::Meridian { .. }) => {
            // Different meridional planes meet only at the poles. In a shared
            // plane, circular interval overlap has an endpoint in the other arc.
            for latitude in [frame.pole().abs(), -frame.pole().abs()] {
                let coordinate = ExactRational::from_f64(latitude);
                if left.parameter(frame, &coordinate)?.is_some()
                    && right.parameter(frame, &coordinate)?.is_some()
                {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        (NativeNormalAxis::Equator, NativeNormalAxis::Meridian { longitude }) => {
            equator_meridian_contact(frame, left, right, longitude)
        },
        (NativeNormalAxis::Meridian { longitude }, NativeNormalAxis::Equator) => {
            equator_meridian_contact(frame, right, left, longitude)
        },
    }
}

/// Test the two equatorial crossings of one meridional plane without publication.
fn equator_meridian_contact(
    frame: GeographicFrame,
    equator: &NativeAxisArc,
    meridian: &NativeAxisArc,
    longitude: f64,
) -> Result<bool> {
    for opposite in [false, true] {
        if opposite && (!equator.axis.conventional(frame) || !meridian.axis.conventional(frame)) {
            // Such a rational-rate meridian has no opposite-sheet interior;
            // exact pole endpoints were considered independently.
            continue;
        }
        let longitude =
            ExactRational::from_f64(longitude).try_add(&ExactRational::from_f64(if opposite {
                frame.longitude().half_period()
            } else {
                0.0
            }))?;
        let latitude = if opposite {
            meridian.axis.half_turn(frame)?
        } else {
            ExactRational::zero()
        };
        if equator.parameter(frame, &longitude)?.is_some()
            && meridian.parameter(frame, &latitude)?.is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Compare great-circle latitude graphs over one shared short longitude interval.
///
/// Away from poles, tan(latitude) = A cos(longitude) + B sin(longitude).
/// Its endpoint interpolation has positive sine weights on an interval shorter
/// than a half turn. Strict equal ordering at both ends proves disjointness;
/// opposite ordering forces a crossing by continuity.
fn matching_longitude_contact(
    frame: GeographicFrame,
    left: [Point; 2],
    mut right: [Point; 2],
) -> Result<Option<bool>> {
    if left
        .into_iter()
        .chain(right)
        .any(|point| Latitude::from_admitted(frame, point.y).identity(frame) == SeamIdentity::Pole)
    {
        return Ok(None);
    }
    let delta = native_origin(
        frame,
        ExactDyadic::from_f64(left[1].x).try_subtract(ExactDyadic::from_f64(left[0].x))?,
    )?
    .abs();
    if frame.longitude().unit().recognized_period().is_none() {
        let context = SourceAngles::new()?;
        let angle = OriginalSphericalAngle::native_exact(
            frame.longitude().unit(),
            &ExactRational::from_dyadic(delta.clone()),
        )?;
        if context.sign(&angle.try_subtract(&OriginalSphericalAngle::from_quarters(
            ExactRational::from_f64(2.0),
        ))?)?
            != ExactSign::Negative
        {
            return Ok(None);
        }
    }
    if delta.is_zero()
        || (frame.longitude().unit().recognized_period().is_some()
            && !delta
                .cmp(&ExactDyadic::from_f64(frame.longitude().half_period()))
                .is_lt())
    {
        return Ok(None);
    }
    let same_longitude = |left: Point, right: Point| {
        frame.same_spherical_site(
            left.with_xy_raw(left.x, 0.0),
            right.with_xy_raw(right.x, 0.0),
        )
    };
    if same_longitude(left[0], right[1])? && same_longitude(left[1], right[0])? {
        right.reverse();
    } else if !same_longitude(left[0], right[0])? || !same_longitude(left[1], right[1])? {
        return Ok(None);
    }
    let order = |left: Point, right: Point| {
        Latitude::from_admitted(frame, left.y)
            .get()
            .total_cmp(&Latitude::from_admitted(frame, right.y).get())
    };
    let first = order(left[0], right[0]);
    let last = order(left[1], right[1]);
    Ok(Some(first.is_eq() || last.is_eq() || first != last))
}

/// Exclude the outer side of an original same-hemisphere coordinate chord.
///
/// With neither endpoint a pole and `0 < |Δλ| < π`, longitude is strictly
/// monotone on the minor arc. In latitude/longitude coordinates a great circle
/// satisfies φ″ = −tan(φ) (2φ′² + cos²φ), so its latitude graph is strictly
/// concave north of the equator and strictly convex south of it. The affine
/// native chord is therefore strictly outside the arc in its interior. Native
/// unit and axis-orientation factors preserve this signed curvature relation.
/// This is only an exclusion proof; equality of approximate normals never
/// establishes contact.
fn chord_side_excludes(
    frame: GeographicFrame,
    [first, last]: [Point; 2],
    probe: Point,
) -> Result<bool> {
    let first_latitude = Latitude::from_admitted(frame, first.y);
    let last_latitude = Latitude::from_admitted(frame, last.y);
    if first_latitude.identity(frame) == SeamIdentity::Pole
        || last_latitude.identity(frame) == SeamIdentity::Pole
    {
        return Ok(false);
    }
    let delta = native_origin(
        frame,
        ExactDyadic::from_f64(last.x).try_subtract(ExactDyadic::from_f64(first.x))?,
    )?;
    if frame.longitude().unit().recognized_period().is_none() {
        let context = SourceAngles::new()?;
        let angle = OriginalSphericalAngle::native_exact(
            frame.longitude().unit(),
            &ExactRational::from_dyadic(delta.clone().abs()),
        )?;
        if context.sign(&angle.try_subtract(&OriginalSphericalAngle::from_quarters(
            ExactRational::from_f64(2.0),
        ))?)?
            != ExactSign::Negative
        {
            return Ok(false);
        }
    }
    if delta.is_zero()
        || (frame.longitude().unit().recognized_period().is_some()
            && !delta
                .clone()
                .abs()
                .cmp(&ExactDyadic::from_f64(frame.longitude().half_period()))
                .is_lt())
    {
        return Ok(false);
    }
    let displacement = native_origin(
        frame,
        ExactDyadic::from_f64(probe.x).try_subtract(ExactDyadic::from_f64(first.x))?,
    )?;
    let parameter = ExactRational::new(displacement, delta)?;
    if parameter.try_cmp(&ExactRational::zero())?.is_lt()
        || parameter.try_cmp(&ExactRational::one())?.is_gt()
    {
        if frame.longitude().unit().recognized_period().is_some() {
            return Ok(true);
        }
        // A probe on another held-factor spelling may project to this window,
        // but its rational raw coordinate is not a source parameter.
        return Ok(false);
    }
    let first = first_latitude.get();
    let last = last_latitude.get();
    let latitude = ExactRational::from_f64(Latitude::from_admitted(frame, probe.y).get());
    if parameter.is_zero() {
        return Ok(latitude.try_cmp(&ExactRational::from_f64(first))?.is_ne());
    }
    if parameter.try_cmp(&ExactRational::one())?.is_eq() {
        return Ok(latitude.try_cmp(&ExactRational::from_f64(last))?.is_ne());
    }
    let chord = ExactRational::from_f64(first).try_add(
        &ExactRational::from_f64(last)
            .try_subtract(&ExactRational::from_f64(first))?
            .try_product(&parameter)?,
    )?;
    let comparison = latitude.try_cmp(&chord)?;
    Ok(
        if first >= 0.0 && last >= 0.0 && (first > 0.0 || last > 0.0) {
            comparison.is_le()
        } else {
            first <= 0.0 && last <= 0.0 && (first < 0.0 || last < 0.0) && comparison.is_ge()
        },
    )
}

/// Native coordinates of a homogeneous direction in an east-oriented local frame.
///
/// `longitude_reference` is that frame's native angular origin. A global
/// direction supplies minus the prime meridian; conditioned half-directions
/// supply their original midpoint longitude. Divide small phases before
/// narrowing and use the nearer latitude axis to avoid equatorial cancellation.
fn native_direction_coordinates(
    frame: GeographicFrame,
    longitude_reference: &ExactRational,
    [x, y, z]: [ExactDyadic; 3],
) -> Result<NativeAngularPosition> {
    let longitude_delta = unqualified_phase(y.clone(), x.clone())?.try_quotient(
        &ExactRational::from_f64(frame.longitude().radians_per_unit()),
    )?;
    let longitude = if longitude_reference.is_zero() {
        longitude_delta
    } else {
        longitude_reference.try_add(&longitude_delta)?
    };
    let orientation = frame.orientation();
    let longitude = if orientation.longitude_east() {
        longitude
    } else {
        longitude.try_product(&ExactRational::from_f64(-1.0))?
    };
    let horizontal =
        normalize(&[x, y, ExactDyadic::zero()])?.map_or_else(ExactDyadic::zero, |(_, norm)| norm);
    let (latitude, preserve_sign) = if z.cmp_magnitude(&horizontal).is_le() {
        (
            OriginalSphericalAngle::from_radians(unqualified_phase(z, horizontal)?),
            orientation.latitude_north(),
        )
    } else {
        let preserve_sign = (z.sign() != ExactSign::Negative) == orientation.latitude_north();
        let colatitude = unqualified_phase(horizontal, z.abs())?;
        (
            OriginalSphericalAngle::from_quarters(ExactRational::one())
                .try_subtract(&OriginalSphericalAngle::from_radians(colatitude))?,
            preserve_sign,
        )
    };
    // An unchanged latitude sign requires no transformation. Multiplying a retained
    // rational phase by one would only normalize its already reduced ratio again.
    let latitude = if preserve_sign {
        latitude
    } else {
        latitude.try_scale(&ExactRational::from_f64(-1.0))?
    };
    NativeAngularPosition::angular_latitude(frame, longitude, latitude)
}

/// Rotate a global homogeneous direction into the held prime-meridian frame.
fn global_direction_coordinates(
    frame: GeographicFrame,
    [x, y, z]: [ExactDyadic; 3],
) -> Result<NativeAngularPosition> {
    let context = SourceAngles::new()?;
    let [sine, cosine, norm] =
        context.homogeneous(&ExactRational::from_f64(frame.prime_meridian_radians()))?;
    native_direction_coordinates(frame, &ExactRational::zero(), [
        x.try_product(&cosine)?.try_add(y.try_product(&sine)?)?,
        y.try_product(&cosine)?
            .try_subtract(x.try_product(&sine)?)?,
        z.try_product(&norm)?,
    ])
}

/// Publish native coordinates and measure their actual spherical angular residual.
fn publish_native_sample(
    frame: GeographicFrame,
    position: &NativeAngularPosition,
    approximation_angle: ExactRational,
    longitude_scale: &ExactRational,
) -> Result<NormalArcSample> {
    let point = position.point(frame)?;
    let emitted = OriginalSphericalAngle::latitude_native(
        frame,
        &ExactRational::from_f64(Latitude::from_admitted(frame, point.y).get()),
    )?;
    let latitude_residual = angular_magnitude_bound(&position.latitude.try_subtract(&emitted)?)?;
    let publication_angle = native_longitude_residual(frame, &position.coordinates[0], point.x)?
        .try_product(&ExactRational::from_f64(
            frame.longitude().radians_per_unit(),
        ))?
        .try_product(longitude_scale)?
        .try_add(&latitude_residual)?;
    Ok(NormalArcSample {
        point,
        approximation_angle,
        publication_angle,
    })
}

/// Equatorial midpoint of an admitted latitude-reflected original source pair.
///
/// Opposite latitudes have equal horizontal scale and cancelling vertical
/// components. Their minor-arc midpoint has the exact native longitude mean.
/// Antipodal endpoints do not choose a route.
fn equatorial_midpoint(
    frame: GeographicFrame,
    [start, end]: [Point; 2],
) -> Result<Option<OriginalSphericalAngle>> {
    let first = Latitude::from_admitted(frame, start.y);
    let last = Latitude::from_admitted(frame, end.y);
    if first.identity(frame) == SeamIdentity::Pole
        || !ExactDyadic::from_f64(first.get())
            .try_add(ExactDyadic::from_f64(last.get()))?
            .is_zero()
    {
        return Ok(None);
    }
    let context = SourceAngles::new()?;
    let first = OriginalSphericalAngle::native_exact(
        frame.longitude().unit(),
        &ExactRational::from_f64(start.x),
    )?;
    let last = OriginalSphericalAngle::native_exact(
        frame.longitude().unit(),
        &ExactRational::from_f64(end.x),
    )?;
    let Some(delta) = last.try_subtract(&first)?.minor_lift(&context)? else {
        return Ok(None);
    };
    if delta.components().1.is_zero()
        && delta
            .components()
            .0
            .try_product(delta.components().0)?
            .try_cmp(&ExactRational::from_f64(4.0))?
            .is_eq()
    {
        return Ok(None);
    }
    first
        .try_add(&delta.try_scale(&ExactRational::from_f64(0.5))?)
        .map(Some)
}

/// Numerical signed phase without narrowing a tiny sine before division.
fn unqualified_phase(sine: ExactDyadic, cosine: ExactDyadic) -> Result<ExactRational> {
    unqualified_phase_with_work(sine, cosine, &mut Unmetered)
}

fn unqualified_phase_with_work(
    sine: ExactDyadic,
    cosine: ExactDyadic,
    work: &mut impl Work,
) -> Result<ExactRational> {
    if cosine.sign() == ExactSign::Positive
        && sine
            .cmp_magnitude_with_work(
                &cosine.try_product_with_work(&ExactDyadic::from_f64(f64::EPSILON.sqrt()), work)?,
                work,
            )?
            .is_le()
    {
        return ExactRational::new_with_work(sine, cosine, work);
    }
    let scale = if sine.cmp_magnitude_with_work(&cosine, work)?.is_ge() {
        sine.try_clone_with_work(work)?.abs()
    } else {
        cosine.try_clone_with_work(work)?.abs()
    };
    if scale.is_zero() {
        return Ok(ExactRational::zero());
    }
    work.charge_into_error(1)?;
    Ok(ExactRational::from_f64(
        round_ratio_with_work(&sine, &scale, work)?
            .atan2(round_ratio_with_work(&cosine, &scale, work)?),
    ))
}

/// Coordinate-defined great circles, with a chosen meridian as the unfolding origin.
#[derive(Clone, Copy)]
enum NativeNormalAxis {
    /// Longitude is the native angular coordinate on the equator.
    Equator,
    /// Latitude unfolds continuously onto the opposite meridian through a pole.
    Meridian {
        /// Original native longitude defining this meridional plane.
        longitude: f64,
    },
}

/// Recognize exact normal directions of coordinate-defined great circles.
///
/// These identities are established in the native angular axes, before
/// independently rounded trigonometric descriptors can create a false foot.
fn coordinate_axis_flat_projection(
    frame: GeographicFrame,
    source: [Point; 2],
    probe: Point,
) -> Result<bool> {
    let latitude = Latitude::from_admitted(frame, probe.y);
    if latitude.identity(frame) == SeamIdentity::Pole {
        return Ok(source
            .iter()
            .all(|point| Latitude::from_admitted(frame, point.y).get() == 0.0));
    }
    if latitude.get() != 0.0 || frame.longitude().unit().recognized_period().is_none() {
        return Ok(false);
    }
    let Some(NativeAxisArc {
        axis: NativeNormalAxis::Meridian { longitude },
        ..
    }) = NativeAxisArc::new(frame, source)?
    else {
        return Ok(false);
    };
    let difference =
        ExactRational::from_f64(probe.x).try_subtract(&ExactRational::from_f64(longitude))?;
    let (residual, _) = split_rational_native_site_with_work(
        &difference,
        frame.longitude().period(),
        frame.longitude().half_period(),
        &mut Unmetered,
    )?;
    let quarter = ExactRational::from_f64(frame.longitude().half_period())
        .try_quotient(&ExactRational::from_f64(2.0))?;
    Ok(residual.try_cmp(&quarter)?.is_eq()
        || residual
            .try_cmp(&ExactRational::zero().try_subtract(&quarter)?)?
            .is_eq())
}

impl NativeNormalAxis {
    /// Native half-turn in this circle's angular coordinate.
    fn half_turn(self, frame: GeographicFrame) -> Result<ExactRational> {
        match self {
            Self::Equator => Ok(ExactRational::from_f64(frame.longitude().half_period())),
            Self::Meridian { .. } => ExactRational::from_f64(frame.pole().abs())
                .try_product(&ExactRational::from_f64(2.0)),
        }
    }

    /// Unfold one admitted point onto this circle, declining other great circles.
    fn coordinate(self, frame: GeographicFrame, point: Point) -> Result<Option<ExactRational>> {
        let latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get());
        match self {
            Self::Equator => {
                if !latitude.is_zero() {
                    return Ok(None);
                }
                Ok(Some(ExactRational::from_dyadic(native_origin(
                    frame,
                    ExactDyadic::from_f64(point.x),
                )?)))
            },
            Self::Meridian { longitude } => {
                let latitude = ExactRational::from_dyadic(latitude);
                if Latitude::from_admitted(frame, point.y).identity(frame) == SeamIdentity::Pole {
                    return Ok(frame
                        .latitude_unit()
                        .recognized_period()
                        .is_some()
                        .then_some(latitude));
                }
                if frame.spherical_longitude_relation(longitude, point.x, false)? {
                    Ok(Some(latitude))
                } else if frame.latitude_unit().recognized_period().is_some()
                    && frame.spherical_longitude_relation(longitude, point.x, true)?
                {
                    Ok(Some(self.half_turn(frame)?.try_subtract(&latitude)?))
                } else {
                    Ok(None)
                }
            },
        }
    }

    /// Choose the minor signed displacement between owned circle coordinates.
    ///
    /// Meridional endpoints lie in `[-pole, 3*pole]`; a minor-arc sample lies
    /// in `[-3*pole, 5*pole]`. Its difference from an endpoint is in
    /// `[-6*pole, 6*pole]`, so a single full-turn shift reaches the half-turn
    /// interval. All arithmetic precedes narrowing even for large native units.
    fn displacement(self, frame: GeographicFrame, delta: ExactRational) -> Result<ExactRational> {
        if !self.conventional(frame) {
            return Ok(delta);
        }
        match self {
            Self::Equator => {
                let (value, _) = split_rational_native_site_with_work(
                    &delta,
                    frame.longitude().period(),
                    frame.longitude().half_period(),
                    &mut Unmetered,
                )?;
                Ok(value.into_owned())
            },
            Self::Meridian { .. } => {
                let half = self.half_turn(frame)?;
                let period = half.try_product(&ExactRational::from_f64(2.0))?;
                if delta.try_cmp(&half)?.is_gt() {
                    delta.try_subtract(&period)
                } else if delta
                    .try_cmp(&ExactRational::zero().try_subtract(&half)?)?
                    .is_lt()
                {
                    delta.try_add(&period)
                } else {
                    Ok(delta)
                }
            },
        }
    }

    fn conventional(self, frame: GeographicFrame) -> bool {
        match self {
            Self::Equator => frame.longitude().unit().recognized_period().is_some(),
            Self::Meridian { .. } => frame.latitude_unit().recognized_period().is_some(),
        }
    }

    const fn unit(self, frame: GeographicFrame) -> super::AngularFactor {
        match self {
            Self::Equator => frame.longitude().unit(),
            Self::Meridian { .. } => frame.latitude_unit(),
        }
    }
}

/// One prepared original-axis position, before native-coordinate publication.
///
/// Its coordinate comes from an original source parameter. It never qualifies
/// that parameter's inverse accuracy or an emitted point's source incidence.
pub(crate) struct NormalAxisSample {
    /// Original angular axes and periodic interpretation.
    frame: GeographicFrame,
    /// Coordinate-defined source carrier.
    axis: NativeNormalAxis,
    /// Intended coordinate on that carrier, before binary64 rounding.
    coordinate: ExactRational,
}

impl NormalAxisSample {
    /// Publish the exact axis coordinate, retaining its actual rounding residual.
    pub(crate) fn publish(&self) -> Result<NormalArcSample> {
        publish_native_sample(
            self.frame,
            &self.position()?,
            ExactRational::zero(),
            &ExactRational::one(),
        )
    }

    /// Evaluate the same native pole fold before optional publication accounting.
    fn position(&self) -> Result<NativeAngularPosition> {
        let native = match self.axis {
            NativeNormalAxis::Equator => [self.coordinate.clone(), ExactRational::zero()],
            NativeNormalAxis::Meridian { longitude } => {
                let pole = ExactRational::from_f64(self.frame.pole().abs());
                let negative_pole = ExactRational::zero().try_subtract(&pole)?;
                let half = pole.try_product(&ExactRational::from_f64(2.0))?;
                let coordinate = self
                    .axis
                    .displacement(self.frame, self.coordinate.clone())?;
                let (latitude, opposite) = if coordinate.try_cmp(&pole)?.is_gt() {
                    (half.try_subtract(&coordinate)?, true)
                } else if coordinate.try_cmp(&negative_pole)?.is_lt() {
                    (
                        ExactRational::zero()
                            .try_subtract(&half)?
                            .try_subtract(&coordinate)?,
                        true,
                    )
                } else {
                    (coordinate, false)
                };
                let longitude = ExactRational::from_f64(longitude);
                let longitude = if opposite {
                    longitude.try_add(&ExactRational::from_f64(
                        self.frame.longitude().half_period(),
                    ))?
                } else {
                    longitude
                };
                [longitude, latitude]
            },
        };
        NativeAngularPosition::native(self.frame, native)
    }

    /// Native coordinates before publication in one ordinary coordinate-circle chart.
    ///
    /// The original angular coordinate remains rational in its native unit.
    /// Other carriers, seam spellings and pole folds remain unavailable; this
    /// supplies coordinates, not native-ray parameters or endpoint records.
    pub(crate) fn native_ordinary_coordinates(&self) -> Result<Option<[ExactRational; 2]>> {
        let NativeNormalAxis::Meridian { longitude } = self.axis else {
            let longitude = self.coordinate.round()?;
            return Ok(self
                .frame
                .longitude_bounds_certify_no_seam(longitude, longitude)
                .then(|| [self.coordinate.clone(), ExactRational::zero()]));
        };
        let pole = ExactRational::from_f64(self.frame.pole());
        if !self
            .frame
            .longitude_bounds_certify_no_seam(longitude, longitude)
            || self
                .coordinate
                .try_cmp(&ExactRational::from_f64(-self.frame.pole()))?
                .is_le()
            || self.coordinate.try_cmp(&pole)?.is_ge()
        {
            return Ok(None);
        }
        Ok(Some([
            ExactRational::from_f64(longitude),
            self.coordinate.clone(),
        ]))
    }

    /// Transfer to a coincident minor arc without reconstructing a rounded point.
    ///
    /// Recipient coordinates are admitted in the original frame.
    /// `None` means no relationship was established, not proven nonincidence.
    /// Constant recipients return zero; their caller still owns original-vertex
    /// record eligibility and must not infer it from this parameter.
    pub(crate) fn parameter_on(&self, recipient: [Point; 2]) -> Result<Option<ExactRational>> {
        let Some(first) = self.axis.coordinate(self.frame, recipient[0])? else {
            return Ok(None);
        };
        let Some(last) = self.axis.coordinate(self.frame, recipient[1])? else {
            return Ok(None);
        };
        let Some(recipient) = NativeAxisArc::on_axis(self.frame, self.axis, first, &last)? else {
            return Ok(None);
        };
        recipient.parameter(self.frame, &self.coordinate)
    }
}

/// An original minor arc with exact native coordinate rates on a known great circle.
struct NativeAxisArc {
    /// Coordinate-defined carrier and its native unit.
    axis: NativeNormalAxis,
    /// Original first endpoint in the carrier's unfolded native coordinate.
    start: ExactRational,
    /// Signed minor displacement from the first endpoint to the last.
    delta: ExactRational,
}

impl NativeAxisArc {
    /// Establish an original coordinate-defined carrier from its admitted endpoints.
    fn new(frame: GeographicFrame, [start, end]: [Point; 2]) -> Result<Option<Self>> {
        let first = Latitude::from_admitted(frame, start.y);
        let last = Latitude::from_admitted(frame, end.y);
        let first_pole = first.identity(frame) == SeamIdentity::Pole;
        let last_pole = last.identity(frame) == SeamIdentity::Pole;
        let axis = if first.get() == 0.0 && last.get() == 0.0 {
            NativeNormalAxis::Equator
        } else {
            if first_pole && last_pole {
                return Ok(None);
            }
            NativeNormalAxis::Meridian {
                longitude: if first_pole { end.x } else { start.x },
            }
        };
        let Some(first) = axis.coordinate(frame, start)? else {
            return Ok(None);
        };
        let Some(last) = axis.coordinate(frame, end)? else {
            return Ok(None);
        };
        Self::on_axis(frame, axis, first, &last)
    }

    /// Retain the minor signed coordinate span, declining an ambiguous antipode.
    fn on_axis(
        frame: GeographicFrame,
        axis: NativeNormalAxis,
        start: ExactRational,
        end: &ExactRational,
    ) -> Result<Option<Self>> {
        let delta = axis.displacement(frame, end.try_subtract(&start)?)?;
        if !axis.conventional(frame) {
            let context = SourceAngles::new()?;
            let angle = OriginalSphericalAngle::native_exact(axis.unit(frame), &delta)?;
            let Some(reduced) = angle.minor_lift(&context)? else {
                return Ok(None);
            };
            // A genuinely wrapped held-factor interval has an irrational native
            // rate. Its ordinary angular sampler owns it; this rational-rate
            // capability must not fabricate a source parameter.
            if !reduced.try_subtract(&angle)?.is_zero() {
                return Ok(None);
            }
            return Ok(Some(Self { axis, start, delta }));
        }
        let (numerator, denominator) = delta.components();
        let magnitude = ExactRational::new(numerator.clone().abs(), denominator.clone())?;
        if magnitude.try_cmp(&axis.half_turn(frame)?)?.is_eq() {
            return Ok(None);
        }
        Ok(Some(Self { axis, start, delta }))
    }

    /// Return the parameter only inside this closed minor interval.
    fn parameter(
        &self,
        frame: GeographicFrame,
        coordinate: &ExactRational,
    ) -> Result<Option<ExactRational>> {
        let delta = self
            .axis
            .displacement(frame, coordinate.try_subtract(&self.start)?)?;
        if self.delta.is_zero() {
            return Ok(delta.is_zero().then(ExactRational::zero));
        }
        let parameter = delta.try_quotient(&self.delta)?;
        if parameter.try_cmp(&ExactRational::zero())?.is_lt()
            || parameter.try_cmp(&ExactRational::one())?.is_gt()
        {
            Ok(None)
        } else {
            Ok(Some(parameter))
        }
    }

    /// Preserve unknown rational inverses separately from proven nonmembership.
    fn position(
        &self,
        frame: GeographicFrame,
        coordinate: &ExactRational,
    ) -> Result<NormalAxisPosition> {
        if let Some(parameter) = self.parameter(frame, coordinate)? {
            return Ok(NormalAxisPosition::Parameter(parameter));
        }
        if self.axis.conventional(frame) {
            return Ok(NormalAxisPosition::Outside);
        }
        let context = SourceAngles::new()?;
        let angle = OriginalSphericalAngle::native_exact(
            self.axis.unit(frame),
            &coordinate.try_subtract(&self.start)?,
        )?;
        let Some(angle) = angle.minor_lift(&context)? else {
            return Ok(NormalAxisPosition::Unsupported);
        };
        let delta = OriginalSphericalAngle::native_exact(self.axis.unit(frame), &self.delta)?;
        let first = context.sign(&angle)?;
        let last = context.sign(&angle.try_subtract(&delta)?)?;
        let forward = self.delta.sign() != ExactSign::Negative;
        let outside = if forward {
            first == ExactSign::Negative || last == ExactSign::Positive
        } else {
            first == ExactSign::Positive || last == ExactSign::Negative
        };
        Ok(if outside {
            NormalAxisPosition::Outside
        } else {
            NormalAxisPosition::Unsupported
        })
    }
}

/// Absolute native-longitude residual on the physical periodic quotient.
fn native_longitude_residual(
    frame: GeographicFrame,
    intended: &ExactRational,
    emitted: f64,
) -> Result<ExactRational> {
    if frame.longitude().unit().recognized_period().is_none() {
        let context = SourceAngles::new()?;
        let angle = OriginalSphericalAngle::native_exact(
            frame.longitude().unit(),
            &intended.try_subtract(&ExactRational::from_f64(emitted))?,
        )?;
        let angle = angle.minor_lift(&context)?.unwrap_or(angle);
        return angular_magnitude_bound(&angle)?.try_quotient(&ExactRational::from_f64(
            frame.longitude().radians_per_unit(),
        ));
    }
    let delta = intended.try_subtract(&ExactRational::from_f64(emitted))?;
    let (residual, _) = split_rational_native_site_with_work(
        &delta,
        frame.longitude().period(),
        frame.longitude().half_period(),
        &mut Unmetered,
    )?;
    let (numerator, denominator) = residual.components();
    ExactRational::new(numerator.clone().abs(), denominator.clone())
}

/// Parallel-length factor throughout an admitted local sampler footprint.
///
/// The exact native latitude correction has magnitude at most D. Nearest
/// publication moves no farther than its representable original start, so the
/// emitted latitude is within 2D of that start. With D <= c/16, its cosine is
/// below 2c; the same bound covers a connecting parallel.
fn local_longitude_scale(cosine: &ExactDyadic) -> Result<ExactRational> {
    let scale =
        ExactRational::from_dyadic(cosine.clone()).try_product(&ExactRational::from_f64(2.0))?;
    Ok(if scale.try_cmp(&ExactRational::one())?.is_gt() {
        ExactRational::one()
    } else {
        scale
    })
}

/// Practical angular error for an endpoint-local east/north approximation.
///
/// The angular footprint D is at most sqrt(epsilon) and c/16, where c is the
/// origin latitude cosine. Coordinate curvature and sin/tan linearization are
/// bounded by 8D²/c; conditioned component evaluation contributes 128epsilonD.
/// A projected sample includes both its probe and foot in D.
fn local_sample_error(angle: &ExactRational, cosine: &ExactDyadic) -> Result<ExactRational> {
    angle.try_product(
        &angle
            .try_product(&ExactRational::from_f64(8.0))?
            .try_quotient(&ExactRational::from_dyadic(cosine.clone()))?
            .try_add(&ExactRational::from_f64(128.0 * f64::EPSILON))?,
    )
}

/// Express a homogeneous native direction in an original site's east/north frame.
///
/// Basis products and cancellation precede narrowing, so a small carrier weight
/// is not lost when the emitted native coordinate equals that site's spelling.
/// These are numerical field coordinates, not a source-incidence certificate.
fn source_frame_coordinates(
    frame: GeographicFrame,
    origin: Point,
    direction: &[ExactDyadic; 3],
) -> Result<[ExactDyadic; 3]> {
    source_frame_coordinates_with_work(frame, origin, direction, &mut Unmetered)
}

fn source_frame_coordinates_with_work(
    frame: GeographicFrame,
    origin: Point,
    direction: &[ExactDyadic; 3],
    work: &mut impl Work,
) -> Result<[ExactDyadic; 3]> {
    work.charge_into_error(1)?;
    let basis = source_frame_basis_with_work(frame, origin, work)?;
    let mut local = [
        ExactDyadic::zero(),
        ExactDyadic::zero(),
        ExactDyadic::zero(),
    ];
    for (component, basis) in local.iter_mut().zip(basis) {
        for (value, basis) in direction.iter().zip(basis) {
            *component = ExactDyadic::try_add_refs_with_work(
                component,
                &value.try_product_with_work(&basis, work)?,
                work,
            )?;
        }
    }
    Ok(local)
}

/// Original site's orthogonal homogeneous east, north and outward basis.
///
/// All rows have one positive common norm. Algebraic orthogonality prevents a
/// round-trip field direction from acquiring a false endpoint displacement;
/// transcendental component evaluation remains numerical.
fn source_frame_basis(frame: GeographicFrame, origin: Point) -> Result<[[ExactDyadic; 3]; 3]> {
    source_frame_basis_with_work(frame, origin, &mut Unmetered)
}

fn source_frame_basis_with_work(
    frame: GeographicFrame,
    origin: Point,
    work: &mut impl Work,
) -> Result<[[ExactDyadic; 3]; 3]> {
    let axis = frame.longitude();
    let quarter = ExactDyadic::from_f64(axis.half_period())
        .try_product_with_work(&ExactDyadic::from_f64(0.5), work)?;
    let written = ExactDyadic::from_f64(origin.x);
    let longitude = if axis.unit().recognized_period().is_some() {
        remainder_with_work(written, axis, work)?
    } else {
        written
    };
    let longitude = longitude.try_product_with_work(
        &ExactDyadic::from_f64(frame.longitude_orientation_sign()),
        work,
    )?;
    let [sine, cosine, longitude_norm] = if axis.unit().recognized_period().is_some() {
        homogeneous_sincos_with_work(&longitude, &quarter, axis.radians_per_unit(), work)?
    } else {
        SourceAngles::new()?.homogeneous_original(&OriginalSphericalAngle::native_exact(
            axis.unit(),
            &ExactRational::from_dyadic(longitude),
        )?)?
    };
    work.charge_into_error(1)?;
    let prime = ExactRational::from_f64(frame.prime_meridian_radians());
    let [prime_sine, prime_cosine, prime_norm] = if prime.is_zero() {
        [ExactDyadic::zero(), ExactDyadic::one(), ExactDyadic::one()]
    } else {
        SourceAngles::new()?.homogeneous(&prime)?
    };
    let longitude_norm = longitude_norm.try_product_with_work(&prime_norm, work)?;
    let sl = sine
        .try_product_with_work(&prime_cosine, work)?
        .try_add_with_work(cosine.try_product_with_work(&prime_sine, work)?, work)?;
    let cl = cosine
        .try_product_with_work(&prime_cosine, work)?
        .try_subtract_with_work(sine.try_product_with_work(&prime_sine, work)?, work)?;
    let latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, origin.y).get())
        .try_product_with_work(
            &ExactDyadic::from_f64(frame.latitude_orientation_sign()),
            work,
        )?;
    let [sp, cp, latitude_norm] = if frame.latitude_unit().recognized_period().is_some() {
        homogeneous_sincos_with_work(
            &latitude,
            &ExactDyadic::from_f64(frame.pole().abs()),
            frame.latitude_radians_per_unit(),
            work,
        )?
    } else {
        SourceAngles::new()?.homogeneous_original(&OriginalSphericalAngle::latitude_native(
            frame,
            &ExactRational::from_dyadic(latitude),
        )?)?
    };
    Ok([
        [
            sl.try_product_with_work(&latitude_norm, work)?.neg(),
            cl.try_product_with_work(&latitude_norm, work)?,
            ExactDyadic::zero(),
        ],
        [
            sp.try_product_with_work(&cl, work)?.neg(),
            sp.try_product_with_work(&sl, work)?.neg(),
            cp.try_product_with_work(&longitude_norm, work)?,
        ],
        [
            cp.try_product_with_work(&cl, work)?,
            cp.try_product_with_work(&sl, work)?,
            sp.try_product_with_work(&longitude_norm, work)?,
        ],
    ])
}

/// Publish an original-site local direction without subtracting a rounded origin.
///
/// The native longitude origin and local latitude rotation stay wide.
fn original_direction_coordinates(
    frame: GeographicFrame,
    origin: Point,
    local: &[ExactDyadic; 3],
) -> Result<NativeAngularPosition> {
    let latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, origin.y).get())
        .try_product(&ExactDyadic::from_f64(frame.latitude_orientation_sign()))?;
    let [sine, cosine] = latitude_sincos(frame, &latitude)?;
    let [east, north, outward] = local;
    let direction = [
        outward
            .try_product(&cosine)?
            .try_subtract(north.try_product(&sine)?)?,
        east.clone(),
        outward
            .try_product(&sine)?
            .try_add(north.try_product(&cosine)?)?,
    ];
    let longitude = native_origin(frame, ExactDyadic::from_f64(origin.x))?
        .try_product(&ExactDyadic::from_f64(frame.longitude_orientation_sign()))?;
    native_direction_coordinates(frame, &ExactRational::from_dyadic(longitude), direction)
}

/// Rotate an original-site local direction for actual contributor-field inverses.
fn source_global_direction(
    basis: &[[ExactDyadic; 3]; 3],
    local: &[ExactDyadic; 3],
) -> Result<[ExactDyadic; 3]> {
    let mut global = [
        ExactDyadic::zero(),
        ExactDyadic::zero(),
        ExactDyadic::zero(),
    ];
    for (component, basis) in local.iter().zip(basis) {
        for (value, basis) in global.iter_mut().zip(basis) {
            *value = ExactDyadic::try_add_refs(value, &component.try_product(basis)?)?;
        }
    }
    Ok(global)
}

/// Homogeneous stereographic coordinates with an original site at infinity.
///
/// The local axes are east/north at `pole`. Source angular differences are
/// formed before trigonometric evaluation; in particular the denominator uses
/// squared half-angle sines rather than `1 - dot(pole, point)`. Its dyadic
/// carrier preserves distinct close sites and very large projected quotients.
/// Latitude sum/difference factors retain the north component near antipodes.
/// Only a geographic alias of `pole` has a zero denominator.
pub(crate) fn stereographic_source_coordinates(
    frame: GeographicFrame,
    pole: Point,
    point: Point,
) -> Result<[ExactDyadic; 3]> {
    stereographic_source_coordinates_with_work(frame, pole, point, &mut Unmetered)
}

fn stereographic_source_coordinates_with_work(
    frame: GeographicFrame,
    pole: Point,
    point: Point,
    work: &mut impl Work,
) -> Result<[ExactDyadic; 3]> {
    if !frame.spherical_axes_are_conventional() {
        // Held-factor angular reduction is not yet used by the routed grid.
        work.charge_into_error(1)?;
        let context = SourceAngles::new()?;
        let [a, b] = [
            OriginalSphericalSite::from_admitted(frame, pole)?,
            OriginalSphericalSite::from_admitted(frame, point)?,
        ];
        let half = ExactRational::from_f64(0.5);
        let [sl, cl] = context.sin_cos_original(
            &b.longitude()
                .try_subtract(a.longitude())?
                .try_scale(&half)?,
        )?;
        let [sd, cd] = context
            .sin_cos_original(&b.latitude().try_subtract(a.latitude())?.try_scale(&half)?)?;
        let [_, cos_latitude] = context.sin_cos_original(b.latitude())?;
        let [sin_pole, cos_pole] = context.sin_cos_original(a.latitude())?;
        return stereographic_factors(
            [sl, cl],
            [sd, cd],
            &cos_latitude,
            [sin_pole, cos_pole],
            work,
            |_| {
                let [sine, _] = context.sin_cos_original(&a.latitude().try_add(b.latitude())?)?;
                Ok(sine)
            },
        );
    }
    let half = ExactDyadic::from_f64(0.5);
    let axis = frame.longitude();
    let longitude_half = remainder_with_work(
        ExactDyadic::from_f64(point.x)
            .try_subtract_with_work(ExactDyadic::from_f64(pole.x), work)?,
        axis,
        work,
    )?
    .try_product_with_work(&half, work)?
    .try_product_with_work(
        &ExactDyadic::from_f64(frame.longitude_orientation_sign()),
        work,
    )?;
    let latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get())
        .try_product_with_work(
            &ExactDyadic::from_f64(frame.latitude_orientation_sign()),
            work,
        )?;
    let pole_latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, pole.y).get())
        .try_product_with_work(
            &ExactDyadic::from_f64(frame.latitude_orientation_sign()),
            work,
        )?;
    let latitude_half = latitude
        .try_subtract_ref_with_work(&pole_latitude, work)?
        .try_product_with_work(&half, work)?;
    let longitude_quarter =
        ExactDyadic::from_f64(axis.half_period()).try_product_with_work(&half, work)?;
    let latitude_quarter = ExactDyadic::from_f64(frame.pole().abs());
    let [sl, cl] = sincos_with_residual_and_work::<true>(
        &longitude_half,
        &longitude_quarter,
        axis.radians_per_unit(),
        work,
    )?;
    let [sd, cd] = sincos_with_residual_and_work::<true>(
        &latitude_half,
        &latitude_quarter,
        frame.latitude_radians_per_unit(),
        work,
    )?;
    let [_, cos_latitude] = sincos_with_residual_and_work::<true>(
        &latitude,
        &latitude_quarter,
        frame.latitude_radians_per_unit(),
        work,
    )?;
    let [sin_pole, cos_pole] = sincos_with_residual_and_work::<true>(
        &pole_latitude,
        &latitude_quarter,
        frame.latitude_radians_per_unit(),
        work,
    )?;
    stereographic_factors(
        [sl, cl],
        [sd, cd],
        &cos_latitude,
        [sin_pole, cos_pole],
        work,
        |work| {
            let latitude_sum = latitude.try_add_with_work(pole_latitude, work)?;
            let [sine, _] = sincos_with_residual_and_work::<true>(
                &latitude_sum,
                &latitude_quarter,
                frame.latitude_radians_per_unit(),
                work,
            )?;
            Ok(sine)
        },
    )
}

/// Shared conditioned factors, including the current near-antipodal north law.
fn stereographic_factors<W: Work>(
    [sl, cl]: [ExactDyadic; 2],
    [sd, cd]: [ExactDyadic; 2],
    cos_latitude: &ExactDyadic,
    [sin_pole, cos_pole]: [ExactDyadic; 2],
    work: &mut W,
    sin_sum: impl FnOnce(&mut W) -> Result<ExactDyadic>,
) -> Result<[ExactDyadic; 3]> {
    let two = ExactDyadic::from_i64(2);
    let longitude_sine_squared = sl.try_product_with_work(&sl, work)?;
    let longitude_sag = longitude_sine_squared.try_product_with_work(&two, work)?;
    let x = product3_with_work(cos_latitude, &sl, &cl, work)?.try_product_with_work(&two, work)?;
    let w = sd
        .try_product_with_work(&sd, work)?
        .try_product_with_work(&two, work)?
        .try_add_with_work(
            product3_with_work(cos_latitude, &cos_pole, &longitude_sag, work)?,
            work,
        )?;
    // On the pole site's parallel, y and w share the longitude sag factor:
    // y/w = sin(pole latitude)/cos(pole latitude) on both sides of the switch.
    let y = if sd.sign() == ExactSign::Zero || w.cmp_with_work(&ExactDyadic::one(), work)?.is_le() {
        sd.try_product_with_work(&cd, work)?
            .try_product_with_work(&two, work)?
            .try_add_with_work(
                product3_with_work(cos_latitude, &sin_pole, &longitude_sag, work)?,
                work,
            )?
    } else {
        // Near the antipode the native sum avoids cancellation of latitude terms.
        product3_with_work(&sd, &cd, &cl.try_product_with_work(&cl, work)?, work)?
            .try_product_with_work(&two, work)?
            .try_add_with_work(
                sin_sum(work)?.try_product_with_work(&longitude_sine_squared, work)?,
                work,
            )?
    };
    Ok([x, y, w])
}

/// Oriented normal-sphere triple from source-conditioned angular differences.
///
/// Positive selects the minor left triangle. Exact source antipodes and aliases
/// have zero areal rank; no navigation branch is invented to orient them.
pub(crate) fn source_triangle_orientation(
    frame: GeographicFrame,
    [a, b, c]: [Point; 3],
) -> Result<ExactSign> {
    match NormalArc::from_admitted(frame, &[b, c]) {
        Ok(Some(_)) => {},
        Ok(None) => return Ok(ExactSign::Zero),
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            return Ok(ExactSign::Zero);
        },
        Err(error) => return Err(error),
    }
    let [bx, by, bw] = stereographic_source_coordinates(frame, a, b)?;
    let [cx, cy, cw] = stereographic_source_coordinates(frame, a, c)?;
    if bw.sign() != ExactSign::Positive || cw.sign() != ExactSign::Positive {
        return Ok(ExactSign::Zero);
    }
    Ok(bx
        .try_product(&cy)?
        .try_subtract(by.try_product(&cx)?)?
        .sign())
}

/// Small-cap circumcenter proposal from source-conditioned angular differences.
///
/// The homogeneous construction avoids subtracting almost equal rounded 3D
/// endpoints. Consumers measuring an ellipsoid correct and qualify this normal-
/// sphere proposal under their selected metric.
pub(crate) fn source_circumcenter(
    frame: GeographicFrame,
    [a, b, c]: [Point; 3],
) -> Result<Option<Point>> {
    let [bx, by, bw] = stereographic_source_coordinates(frame, a, b)?;
    let [cx, cy, cw] = stereographic_source_coordinates(frame, a, c)?;
    let mut normal = [
        bw.try_product(&cy)?.try_subtract(by.try_product(&cw)?)?,
        bx.try_product(&cw)?.try_subtract(bw.try_product(&cx)?)?,
        bx.try_product(&cy)?.try_subtract(by.try_product(&cx)?)?,
    ];
    if normal[2].sign() == ExactSign::Negative {
        normal = normal.map(ExactDyadic::neg);
    }
    let scale = normal
        .iter()
        .max_by(|a, b| a.cmp_magnitude(b))
        .expect("three circumcenter components")
        .clone()
        .abs();
    if scale.is_zero() {
        return Ok(None);
    }
    let [east, north, outward] = [
        round_ratio(&normal[0], &scale)?,
        round_ratio(&normal[1], &scale)?,
        round_ratio(&normal[2], &scale)?,
    ];
    let [[slon, clon], [slat, clat]] = super::spherical_angles::basis(frame, a)?;
    let [x, y, z] = [
        -east * slon - north * slat * clon + outward * clat * clon,
        east * clon - north * slat * slon + outward * clat * slon,
        north * clat + outward * slat,
    ];
    Ok(Some(frame.point_from_spherical_direction([x, y, z])?))
}

/// Endpoint half-sum and half-difference before normalization or ray publication.
///
/// Components use the midpoint-longitude frame, preserving small latitude and
/// near-antipodal factors. The longitude is east-oriented native angular units,
/// before the prime-meridian rotation used by global direction vectors.
struct ConditionedHalfDirections {
    /// East-oriented midpoint of the original native longitude quotient.
    longitude_midpoint: ExactDyadic,
    /// Homogeneous angular midpoint, `(n₀ + n₁) / 2`.
    sum: [ExactDyadic; 3],
    /// Homogeneous forward tangent, `(n₁ - n₀) / 2`.
    difference: [ExactDyadic; 3],
    /// Sine and cosine of eastward half-longitude for the endpoint normals.
    longitude_half: [ExactDyadic; 2],
}

impl ConditionedHalfDirections {
    /// Prepare admitted native angles without narrowing their small factors.
    fn new(frame: GeographicFrame, records: &[[ExactDyadic; 2]; 2]) -> Result<Self> {
        Self::new_with_work(frame, records, &mut Unmetered)
    }

    fn new_with_work(
        frame: GeographicFrame,
        records: &[[ExactDyadic; 2]; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        if !frame.spherical_axes_are_conventional() {
            work.charge_into_error(1)?;
            let context = SourceAngles::new()?;
            let [[start_x, start_y], [end_x, end_y]] = records;
            let axis = frame.longitude();
            let dyadic_half = ExactDyadic::from_f64(0.5);
            let orientation = ExactDyadic::from_f64(frame.longitude_orientation_sign());
            let delta = end_x.clone().try_subtract(start_x.clone())?;
            // A conventional axis retains its own quotient even when the other
            // axis uses held factors. Remove whole turns before any pi evaluation.
            let (longitude_midpoint, [sl, cl]) = if axis.unit().recognized_period().is_some() {
                let longitude_half = remainder(delta, axis)?.try_product(&dyadic_half)?;
                let midpoint = remainder(start_x.clone(), axis)?
                    .try_add(longitude_half.clone())?
                    .try_product(&orientation)?;
                let factors = sincos(
                    &longitude_half.try_product(&orientation)?,
                    &ExactDyadic::from_f64(axis.half_period() * 0.5),
                    axis.radians_per_unit(),
                )?;
                (midpoint, factors)
            } else {
                let longitude_half = delta.try_product(&dyadic_half)?.try_product(&orientation)?;
                let midpoint = start_x
                    .clone()
                    .try_add(end_x.clone())?
                    .try_product(&dyadic_half)?
                    .try_product(&orientation)?;
                let factors = context.sin_cos_original(&OriginalSphericalAngle::native_exact(
                    axis.unit(),
                    &ExactRational::from_dyadic(longitude_half),
                )?)?;
                (midpoint, factors)
            };
            let latitude = |value: &ExactDyadic| {
                OriginalSphericalAngle::latitude_native(
                    frame,
                    &ExactRational::from_dyadic(value.clone()),
                )?
                .try_scale(&ExactRational::from_f64(frame.latitude_orientation_sign()))
            };
            let [start, end] = [latitude(start_y)?, latitude(end_y)?];
            let half = ExactRational::from_f64(0.5);
            let [sm, cm] = context.sin_cos_original(&start.try_add(&end)?.try_scale(&half)?)?;
            let [sd, cd] =
                context.sin_cos_original(&end.try_subtract(&start)?.try_scale(&half)?)?;
            return Ok(Self {
                longitude_midpoint,
                sum: [
                    product3(&cm, &cd, &cl)?,
                    product3(&sm, &sd, &sl)?.neg(),
                    sm.try_product(&cd)?,
                ],
                difference: [
                    product3(&sm, &sd, &cl)?.neg(),
                    product3(&cm, &cd, &sl)?,
                    cm.try_product(&sd)?,
                ],
                longitude_half: [sl, cl],
            });
        }
        let [[start_x, start_y], [end_x, end_y]] = records;
        let half = ExactDyadic::from_f64(0.5);
        let axis = frame.longitude();
        let longitude_delta =
            remainder_with_work(end_x.try_subtract_ref_with_work(start_x, work)?, axis, work)?;
        let longitude_half = longitude_delta.try_product_with_work(&half, work)?;
        let longitude_midpoint =
            remainder_with_work(start_x.try_clone_with_work(work)?, axis, work)?
                .try_add_with_work(longitude_half.try_clone_with_work(work)?, work)?;
        let longitude_orientation = ExactDyadic::from_f64(frame.longitude_orientation_sign());
        let longitude_half = longitude_half.try_product_with_work(&longitude_orientation, work)?;
        let longitude_midpoint =
            longitude_midpoint.try_product_with_work(&longitude_orientation, work)?;
        let latitude_orientation = ExactDyadic::from_f64(frame.latitude_orientation_sign());
        let latitude_midpoint = ExactDyadic::try_add_refs_with_work(start_y, end_y, work)?
            .try_product_with_work(&half, work)?
            .try_product_with_work(&latitude_orientation, work)?;
        let latitude_half = end_y
            .try_subtract_ref_with_work(start_y, work)?
            .try_product_with_work(&half, work)?
            .try_product_with_work(&latitude_orientation, work)?;
        let longitude_quarter =
            ExactDyadic::from_f64(axis.half_period()).try_product_with_work(&half, work)?;
        let latitude_quarter = ExactDyadic::from_f64(frame.pole().abs());
        let [sl, cl] = sincos_with_residual_and_work::<false>(
            &longitude_half,
            &longitude_quarter,
            axis.radians_per_unit(),
            work,
        )?;
        let [sm, cm] = sincos_with_residual_and_work::<false>(
            &latitude_midpoint,
            &latitude_quarter,
            frame.latitude_radians_per_unit(),
            work,
        )?;
        let [sd, cd] = sincos_with_residual_and_work::<false>(
            &latitude_half,
            &latitude_quarter,
            frame.latitude_radians_per_unit(),
            work,
        )?;
        Ok(Self {
            longitude_midpoint,
            sum: [
                product3_with_work(&cm, &cd, &cl, work)?,
                product3_with_work(&sm, &sd, &sl, work)?.neg(),
                sm.try_product_with_work(&cd, work)?,
            ],
            difference: [
                product3_with_work(&sm, &sd, &cl, work)?.neg(),
                product3_with_work(&cm, &cd, &sl, work)?,
                cm.try_product_with_work(&sd, work)?,
            ],
            longitude_half: [sl, cl],
        })
    }
}

/// Spherical longitude argument; unknown units do not acquire chart-period identities.
fn longitude_sincos_with_work(
    frame: GeographicFrame,
    value: &ExactDyadic,
    work: &mut impl Work,
) -> Result<[ExactDyadic; 2]> {
    if frame.longitude().unit().recognized_period().is_some() {
        sincos_with_residual_and_work::<false>(
            &remainder_with_work(value.try_clone_with_work(work)?, frame.longitude(), work)?,
            &ExactDyadic::from_f64(frame.longitude().half_period() * 0.5),
            frame.longitude().radians_per_unit(),
            work,
        )
    } else {
        work.charge_into_error(1)?;
        let context = SourceAngles::new()?;
        context.sin_cos_original(&OriginalSphericalAngle::native_exact(
            frame.longitude().unit(),
            &ExactRational::from_dyadic(value.clone()),
        )?)
    }
}

/// Spherical latitude argument with exact admitted native pole anchors.
fn latitude_sincos(frame: GeographicFrame, value: &ExactDyadic) -> Result<[ExactDyadic; 2]> {
    latitude_sincos_with_work(frame, value, &mut Unmetered)
}

fn latitude_sincos_with_work(
    frame: GeographicFrame,
    value: &ExactDyadic,
    work: &mut impl Work,
) -> Result<[ExactDyadic; 2]> {
    if frame.latitude_unit().recognized_period().is_some() {
        sincos_with_residual_and_work::<false>(
            value,
            &ExactDyadic::from_f64(frame.pole().abs()),
            frame.latitude_radians_per_unit(),
            work,
        )
    } else {
        work.charge_into_error(1)?;
        let context = SourceAngles::new()?;
        context.sin_cos_original(&OriginalSphericalAngle::latitude_native(
            frame,
            &ExactRational::from_dyadic(value.try_clone_with_work(work)?),
        )?)
    }
}

/// A true conventional quotient, or the unchanged held-factor source spelling.
fn native_origin(frame: GeographicFrame, value: ExactDyadic) -> Result<ExactDyadic> {
    if frame.longitude().unit().recognized_period().is_some() {
        remainder(value, frame.longitude())
    } else {
        Ok(value)
    }
}

/// Upper magnitude from the source's mathematical-pi enclosure.
fn angular_magnitude_bound(angle: &OriginalSphericalAngle) -> Result<ExactRational> {
    let bounds = SourceAngles::new()?.bounds(angle)?;
    let magnitude = |value: &ExactRational| {
        let (n, d) = value.components();
        ExactRational::new(n.clone().abs(), d.clone())
    };
    let [a, b] = [magnitude(&bounds[0])?, magnitude(&bounds[1])?];
    Ok(if a.try_cmp(&b)?.is_ge() { a } else { b })
}

/// Exact endpoint/midpoint longitude identity, never inferred from working pi.
fn same_angular_longitude(
    frame: GeographicFrame,
    intended: &OriginalSphericalAngle,
    emitted: f64,
) -> Result<bool> {
    let emitted = OriginalSphericalAngle::native_exact(
        frame.longitude().unit(),
        &ExactRational::from_f64(emitted),
    )?;
    let delta = intended.try_subtract(&emitted)?;
    Ok(delta.components().1.is_zero()
        && delta
            .components()
            .0
            .try_quotient(&ExactRational::from_f64(4.0))?
            .is_integer())
}

/// Keep a non-rational angular inverse unknown, even after membership is bounded.
fn angular_interval_position(
    context: &SourceAngles,
    delta: &OriginalSphericalAngle,
    probe: &OriginalSphericalAngle,
) -> Result<NormalAxisPosition> {
    if delta.is_zero() {
        return Ok(if probe.is_zero() {
            NormalAxisPosition::Parameter(ExactRational::zero())
        } else {
            NormalAxisPosition::Outside
        });
    }
    if let Some(parameter) = probe.rational_ratio(delta)? {
        return Ok(
            if parameter.try_cmp(&ExactRational::zero())?.is_lt()
                || parameter.try_cmp(&ExactRational::one())?.is_gt()
            {
                NormalAxisPosition::Outside
            } else {
                NormalAxisPosition::Parameter(parameter)
            },
        );
    }
    let (direction, first, last) = (
        context.sign(delta)?,
        context.sign(probe)?,
        context.sign(&probe.try_subtract(delta)?)?,
    );
    let outside = if direction == ExactSign::Positive {
        first == ExactSign::Negative || last == ExactSign::Positive
    } else {
        first == ExactSign::Positive || last == ExactSign::Negative
    };
    Ok(if outside {
        NormalAxisPosition::Outside
    } else {
        NormalAxisPosition::Unsupported
    })
}

/// Source-relative local angles, with unit/pole correlations preceding narrowing.
fn local_angular_difference(
    frame: GeographicFrame,
    origin: Point,
    point: Point,
) -> Result<Option<[ExactDyadic; 2]>> {
    let context = SourceAngles::new()?;
    let longitude = OriginalSphericalAngle::native_exact(
        frame.longitude().unit(),
        &ExactRational::from_f64(point.x).try_subtract(&ExactRational::from_f64(origin.x))?,
    )?;
    let Some(longitude) = longitude.minor_lift(&context)? else {
        return Ok(None);
    };
    let latitude = |p: Point| {
        OriginalSphericalAngle::latitude_native(
            frame,
            &ExactRational::from_f64(Latitude::from_admitted(frame, p.y).get()),
        )
    };
    let latitude = latitude(point)?.try_subtract(&latitude(origin)?)?;
    let argument = |angle: &OriginalSphericalAngle| -> Result<Option<ExactDyadic>> {
        let value = context.evaluate(angle)?;
        let bounds = context.bounds(angle)?;
        let width = bounds[1].try_subtract(&bounds[0])?;
        let (n, d) = value.components();
        let magnitude = ExactRational::new(n.clone().abs(), d.clone())?;
        if width
            .try_cmp(&magnitude.try_product(&ExactRational::from_f64(f64::EPSILON))?)?
            .is_gt()
        {
            return Ok(None);
        }
        super::spherical_angles::compact(&value).map(Some)
    };
    let (Some(longitude), Some(latitude)) = (argument(&longitude)?, argument(&latitude)?) else {
        return Ok(None);
    };
    Ok(Some([longitude, latitude]))
}

fn remainder(value: ExactDyadic, axis: PeriodicAxis) -> Result<ExactDyadic> {
    remainder_with_work(value, axis, &mut Unmetered)
}

fn remainder_with_work(
    value: ExactDyadic,
    axis: PeriodicAxis,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    let (_, turns) = split_rational_native_site_with_work(
        &ExactRational::from_dyadic(value.try_clone_with_work(work)?),
        axis.period(),
        axis.half_period(),
        work,
    )?;
    value.try_subtract_with_work(
        turns.try_product_with_work(&ExactDyadic::from_f64(axis.period()), work)?,
        work,
    )
}

fn product3(a: &ExactDyadic, b: &ExactDyadic, c: &ExactDyadic) -> Result<ExactDyadic> {
    a.try_product(b)?.try_product(c)
}

fn product3_with_work(
    a: &ExactDyadic,
    b: &ExactDyadic,
    c: &ExactDyadic,
    work: &mut impl Work,
) -> Result<ExactDyadic> {
    a.try_product_with_work(b, work)?
        .try_product_with_work(c, work)
}

/// Native angle reduced to its nearest coordinate axis.
struct ReducedNativeAngle {
    /// Nonnegative residual no greater than half a native quarter-turn.
    residual: ExactDyadic,
    /// Exchange sine and cosine after evaluating the residual.
    mirror: bool,
    /// Sign of sine after restoring the original native quadrant.
    sine_negative: bool,
    /// Sign of cosine after restoring the original native quadrant.
    cosine_negative: bool,
}

impl ReducedNativeAngle {
    /// Preserve native quadrant and pole anchors before radian conversion.
    fn new_with_work(
        angle: &ExactDyadic,
        quarter: &ExactDyadic,
        work: &mut impl Work,
    ) -> Result<Self> {
        let magnitude = angle.try_clone_with_work(work)?.abs();
        let half_turn = quarter.try_product_with_work(&ExactDyadic::from_f64(2.0), work)?;
        let (reduced, sine_negative, cosine_negative) =
            if magnitude.cmp_with_work(quarter, work)?.is_le() {
                (magnitude, false, false)
            } else if magnitude.cmp_with_work(&half_turn, work)?.is_le() {
                (
                    half_turn.try_subtract_with_work(magnitude, work)?,
                    false,
                    true,
                )
            } else {
                (
                    magnitude.try_subtract_with_work(half_turn, work)?,
                    true,
                    true,
                )
            };
        let mirror = reduced
            .cmp_with_work(
                &quarter.try_product_with_work(&ExactDyadic::from_f64(0.5), work)?,
                work,
            )?
            .is_gt();
        Ok(Self {
            residual: if mirror {
                quarter.try_subtract_ref_with_work(&reduced, work)?
            } else {
                reduced
            },
            mirror,
            sine_negative: sine_negative != (angle.sign() == ExactSign::Negative),
            cosine_negative,
        })
    }

    /// Restore the quadrant without altering the common homogeneous scale.
    fn restore(self, [mut sine, mut cosine]: [ExactDyadic; 2]) -> [ExactDyadic; 2] {
        if self.mirror {
            std::mem::swap(&mut sine, &mut cosine);
        }
        if self.sine_negative {
            sine = sine.neg();
        }
        if self.cosine_negative {
            cosine = cosine.neg();
        }
        [sine, cosine]
    }
}

/// Sine/cosine over at most three native quarter-turns, with exact pole anchors.
fn sincos(
    angle: &ExactDyadic,
    quarter: &ExactDyadic,
    radians_per_unit: f64,
) -> Result<[ExactDyadic; 2]> {
    sincos_with_residual::<false>(angle, quarter, radians_per_unit)
}

/// Projection predicates retain the source-to-radian rounding residual so that
/// two adjacent source angles need not acquire one rounded trigonometric ray.
/// Measurement's ordinary sine/cosine body keeps its existing cheap policy.
fn sincos_with_residual<const RETAIN_RESIDUAL: bool>(
    angle: &ExactDyadic,
    quarter: &ExactDyadic,
    radians_per_unit: f64,
) -> Result<[ExactDyadic; 2]> {
    sincos_with_residual_and_work::<RETAIN_RESIDUAL>(
        angle,
        quarter,
        radians_per_unit,
        &mut Unmetered,
    )
}

fn sincos_with_residual_and_work<const RETAIN_RESIDUAL: bool>(
    angle: &ExactDyadic,
    quarter: &ExactDyadic,
    radians_per_unit: f64,
    work: &mut impl Work,
) -> Result<[ExactDyadic; 2]> {
    let reduced = ReducedNativeAngle::new_with_work(angle, quarter, work)?;
    let radians = reduced
        .residual
        .try_product_with_work(&ExactDyadic::from_f64(radians_per_unit), work)?;
    let pair = if radians
        .cmp_with_work(&ExactDyadic::from_f64(f64::EPSILON.sqrt()), work)?
        .is_le()
    {
        // Relative sine error <= epsilon/6; absolute cosine error <= epsilon/2.
        [radians, ExactDyadic::one()]
    } else if RETAIN_RESIDUAL {
        let rounded =
            ExactRational::from_dyadic(radians.try_clone_with_work(work)?).round_with_work(work)?;
        let residual = radians.try_subtract_with_work(ExactDyadic::from_f64(rounded), work)?;
        work.charge_into_error(1)?;
        // Source-local forward and inverse maps can reconstruct this frame
        // independently. The same reduced angle must yield the same dyadics:
        // even one ULP of frame rotation can swamp a tiny local displacement.
        // Reduction above confines the residual to half a quarter turn.
        let [sine, cosine] = super::angular_eval::reduced_sin_cos(rounded);
        let sine = ExactDyadic::from_f64(sine);
        let cosine = ExactDyadic::from_f64(cosine);
        [
            sine.try_clone_with_work(work)?
                .try_add_with_work(cosine.try_product_with_work(&residual, work)?, work)?,
            cosine.try_subtract_with_work(sine.try_product_with_work(&residual, work)?, work)?,
        ]
    } else {
        let radians = ExactRational::from_dyadic(radians).round_with_work(work)?;
        work.charge_into_error(1)?;
        let (sine, cosine) = radians.sin_cos();
        [ExactDyadic::from_f64(sine), ExactDyadic::from_f64(cosine)]
    };
    Ok(reduced.restore(pair))
}

/// Homogeneous sine/cosine with an algebraically consistent squared norm.
///
/// The half-angle parameterization makes S²+C²=N² an exact dyadic identity,
/// without claiming exact transcendental values. Reducing to the nearest native
/// axis first preserves poles and very small pole gaps.
fn homogeneous_sincos_with_work(
    angle: &ExactDyadic,
    quarter: &ExactDyadic,
    radians_per_unit: f64,
    work: &mut impl Work,
) -> Result<[ExactDyadic; 3]> {
    let reduced = ReducedNativeAngle::new_with_work(angle, quarter, work)?;
    let half = reduced
        .residual
        .try_product_with_work(&ExactDyadic::from_f64(0.5), work)?;
    let [sine, cosine] =
        sincos_with_residual_and_work::<true>(&half, quarter, radians_per_unit, work)?;
    let sine_squared = sine.try_product_with_work(&sine, work)?;
    let cosine_squared = cosine.try_product_with_work(&cosine, work)?;
    let norm = ExactDyadic::try_add_refs_with_work(&sine_squared, &cosine_squared, work)?;
    let [sine, cosine] = reduced.restore([
        sine.try_product_with_work(&cosine, work)?
            .try_product_with_work(&ExactDyadic::from_f64(2.0), work)?,
        cosine_squared.try_subtract_with_work(sine_squared, work)?,
    ]);
    Ok([sine, cosine, norm])
}

/// Normalize without underflowing a nonzero source-conditioned direction.
fn normalize(components: &[ExactDyadic; 3]) -> Result<Option<([f64; 3], ExactDyadic)>> {
    normalize_with_work(components, &mut Unmetered)
}

fn normalize_with_work(
    components: &[ExactDyadic; 3],
    work: &mut impl Work,
) -> Result<Option<([f64; 3], ExactDyadic)>> {
    // As Iterator::max_by: equal magnitudes prefer the last component.
    let mut scale = &components[0];
    for candidate in &components[1..] {
        if candidate.cmp_magnitude_with_work(scale, work)?.is_ge() {
            scale = candidate;
        }
    }
    if scale.is_zero() {
        return Ok(None);
    }
    let scale = scale.try_clone_with_work(work)?.abs();
    let [x, y, z] = components;
    let [x, y, z] = [
        round_ratio_with_work(x, &scale, work)?,
        round_ratio_with_work(y, &scale, work)?,
        round_ratio_with_work(z, &scale, work)?,
    ];
    work.charge_into_error(1)?;
    let norm = x.hypot(y).hypot(z);
    Ok(Some((
        [x / norm, y / norm, z / norm],
        scale.try_product_with_work(&ExactDyadic::from_f64(norm), work)?,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::interval::Interval;

    #[test]
    fn native_basis_keeps_the_obtuse_minor_arc_in_both_directions() {
        let a = [1.0, 0.0, 0.0];
        let b = [-0.8, 0.6, 0.0];
        let expected = std::f64::consts::PI - 0.6_f64.asin();
        for [start, end] in [[a, b], [b, a]] {
            let (origin, tangent, extent) = NormalArc::native_basis([start, end]).unwrap();
            let angle = ExactRational::from_dyadic(extent).round().unwrap();
            assert!((angle - expected).abs() < 1e-14);
            let (sine, cosine) = angle.sin_cos();
            for (axis, target) in end.into_iter().enumerate() {
                assert!((origin[axis] * cosine + tangent[axis] * sine - target).abs() < 1e-14);
            }
        }
    }

    #[test]
    fn original_span_keeps_short_extent_at_unequal_homogeneous_scales() {
        use crate::geographic::spherical_angles::predicates::{Direction, Predicates};

        let tiny = 2.0_f64.powi(-900);
        let start = [1.0, 1.0, tiny];
        let end = [0.5, 0.5, tiny];
        let predicates = Predicates::new().unwrap();
        for pair in [[start, end], [end, start]] {
            let nominated = predicates
                .minor_span_nomination(pair.map(Direction::Native))
                .unwrap();
            let arc = NormalArc::from_homogeneous_span(&nominated).unwrap();
            let angle = ExactRational::from_dyadic(arc.angle).round().unwrap();
            // The projected slope in the (1,1,0)/√2 plane changes by tiny/√2.
            assert!((angle / (tiny / 2.0_f64.sqrt()) - 1.0).abs() < 4.0 * f64::EPSILON);
        }
    }

    #[test]
    fn endpoint_differentials_retain_equatorial_anchors() {
        let frame = GeographicFrame::crs84();
        for records in [
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 0.9)],
            [Point::new_raw_xy(15.0, 0.0), Point::new_raw_xy(20.0, 0.9)],
        ] {
            for source in [records, [records[1], records[0]]] {
                let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
                for (index, point) in source.into_iter().enumerate() {
                    let angle = ExactRational::from_dyadic(arc.angle().clone())
                        .round()
                        .unwrap();
                    let (normal, tangent) = arc.endpoint_differential(index == 1, angle);
                    if point.y == 0.0 {
                        assert_eq!(normal[2], 0.0);
                    }
                    let orthogonality =
                        normal[0] * tangent[0] + normal[1] * tangent[1] + normal[2] * tangent[2];
                    assert!(orthogonality.abs() < 1e-14);
                }
            }
        }
    }

    #[test]
    fn endpoint_normal_preserves_a_small_latitude_against_a_distant_endpoint() {
        let frame = GeographicFrame::crs84();
        let other = Point::new_raw_xy(20.0, 40.0);
        for latitude in [-1e-250, 1e-250] {
            let near = Point::new_raw_xy(15.0, latitude);
            for (source, from_end) in [([near, other], false), ([other, near], true)] {
                let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
                // sin(phi) differs from phi by less than half an ULP here.
                let parameter = if from_end { 1.0 } else { 0.0 };
                let (normal, _) = arc.differential_at_parameter(parameter).unwrap();
                assert_eq!(normal[2], latitude.to_radians());
            }
        }
        for latitude in [-90.0, 90.0] {
            let pole = Point::new_raw_xy(15.0, latitude);
            for (source, from_end) in [([pole, other], false), ([other, pole], true)] {
                let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
                assert_eq!(arc.endpoint_normal(from_end), [0.0, 0.0, latitude.signum()]);
            }
        }
    }

    #[test]
    fn held_radian_point_and_exact_native_entries_share_the_same_seam_arc() {
        let unit = super::super::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let source = [
            Point::new_raw_xy(-std::f64::consts::PI, 0.0),
            Point::new_raw_xy(std::f64::consts::PI, 0.0),
        ];
        let native = source.map(|p| [ExactDyadic::from_f64(p.x), ExactDyadic::from_f64(p.y)]);
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let wide = NormalArc::from_admitted_native(frame, &native)
            .unwrap()
            .unwrap();
        // A written ±binary64 π falls short of a full turn by this angle.
        // Both metric bases must retain it; their separately normalized
        // numeric extents are not exact source identities.
        let expected = 2.449_293_598_294_706_4e-16;
        let extent = |arc: &NormalArc| {
            ExactRational::from_dyadic(arc.angle().clone())
                .round()
                .unwrap()
        };
        let angle = extent(&arc);
        for measured in [angle, extent(&wide)] {
            assert!((measured - expected).abs() <= expected * 32.0 * f64::EPSILON);
        }
        let sample = arc.midpoint_sample(frame, source).unwrap();
        assert!(
            sample
                .publication_angle
                .try_cmp(&ExactRational::zero())
                .unwrap()
                .is_gt()
        );
        assert!(sample.error_angle().unwrap().round().unwrap() <= angle);
        let boxes = arc
            .source_coordinate_cover(frame, source, Interval::from_bounds(0.0, 1.0))
            .unwrap()
            .unwrap();
        for parameter in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let point = arc
                .source_sample(frame, source, &ExactDyadic::from_f64(parameter))
                .unwrap()
                .point;
            assert!(boxes.iter().any(|b| point.x >= b.minx()
                && point.x <= b.maxx()
                && point.y >= b.miny()
                && point.y <= b.maxy()));
        }
        assert!(!frame.same_spherical_site(source[0], source[1]).unwrap());
    }

    #[test]
    fn exact_native_radian_entries_keep_sub_binary64_motion_and_pole_correction() {
        let unit = super::super::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let tiny = ExactDyadic::from_f64(f64::from_bits(1))
            .try_product(&ExactDyadic::from_f64(0.5))
            .unwrap();
        let records = [[ExactDyadic::zero(), ExactDyadic::zero()], [
            tiny.clone(),
            ExactDyadic::zero(),
        ]];
        let arc = NormalArc::from_admitted_native(frame, &records)
            .unwrap()
            .unwrap();
        // The metric extent is numerical; compare at its retained scale,
        // not after rounding this half-subnormal radian to zero.
        let ratio = ExactRational::new(arc.angle().clone(), tiny.clone()).unwrap();
        assert!((ratio.round().unwrap() - 1.0).abs() <= 8.0 * f64::EPSILON);
        let pole = ExactDyadic::from_f64(frame.pole());
        let arc = NormalArc::from_admitted_native(frame, &[[ExactDyadic::zero(), pole.clone()], [
            ExactDyadic::zero(),
            pole.try_subtract(tiny).unwrap(),
        ]])
        .unwrap()
        .unwrap();
        // The exact native pole is mathematical pi/2. The interior dyadic
        // neighbour still multiplies the held factor, even when it rounds back.
        let expected = 6.123_233_995_736_766e-17;
        let actual = ExactRational::from_dyadic(arc.angle().clone())
            .round()
            .unwrap();
        assert!((actual - expected).abs() <= expected * 32.0 * f64::EPSILON);
    }

    #[test]
    fn exact_native_held_angles_beyond_scalar_range_retain_their_short_motion() {
        let unit = super::super::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let mut longitude = ExactDyadic::one();
        longitude.exponent = 4096;
        let tiny = ExactDyadic::from_f64(f64::from_bits(1))
            .try_product(&ExactDyadic::from_f64(0.5))
            .unwrap();
        let records = [[longitude.clone(), ExactDyadic::zero()], [
            longitude,
            tiny.clone(),
        ]];
        let arc = NormalArc::from_admitted_native(frame, &records)
            .unwrap()
            .unwrap();
        // The metric extent is numerical; compare at its retained scale,
        // not after rounding this half-subnormal radian to zero.
        let ratio = ExactRational::new(arc.angle().clone(), tiny).unwrap();
        assert!((ratio.round().unwrap() - 1.0).abs() <= 8.0 * f64::EPSILON);
        let (normal, _) = arc.differential(0.0);
        assert!(normal.into_iter().all(f64::is_finite));
        assert!((normal[0].hypot(normal[1]) - 1.0).abs() <= 32.0 * f64::EPSILON);
    }

    #[test]
    fn mixed_units_reduce_a_huge_conventional_midpoint_before_rotation() {
        let degree =
            super::super::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0).unwrap();
        let custom = super::super::AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(degree, custom, 0.0).unwrap();
        for exponent in [1000, 4096] {
            let mut longitude = ExactDyadic::from_i64(360);
            longitude.exponent = longitude.exponent.wrapping_add(exponent);
            let arc = NormalArc::from_admitted_native(frame, &[
                [ExactDyadic::zero(), ExactDyadic::zero()],
                [longitude.clone(), ExactDyadic::one()],
            ])
            .unwrap()
            .unwrap();
            let actual = arc.differential(0.0).0;
            let expected = frame
                .spherical_direction(Point::new_raw_xy(0.0, 0.5))
                .unwrap();
            for (actual, expected) in actual.into_iter().zip(expected) {
                assert!((actual - expected).abs() <= 32.0 * f64::EPSILON);
            }
            assert!(
                NormalArc::from_admitted_native(frame, &[
                    [ExactDyadic::zero(), ExactDyadic::one()],
                    [longitude, ExactDyadic::one()],
                ])
                .unwrap()
                .is_none(),
                "whole conventional turns remain constant at exponent {exponent}"
            );
        }
    }

    #[test]
    fn retained_continuation_phase_can_exceed_rounded_pi_over_two_without_reversing() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
        let correction = 2.0_f64.powi(-55);
        let phase = ExactDyadic::from_f64(std::f64::consts::FRAC_PI_2)
            .try_add(ExactDyadic::from_f64(correction))
            .unwrap();
        let continued = NormalArcContinuation::from_endpoint(frame, source, false, &phase).unwrap();
        let expected = 6.123_233_995_736_766e-17 - correction;
        assert!(continued.normal[0] > 0.0);
        assert!((continued.normal[0] - expected).abs() <= expected * 32.0 * f64::EPSILON);
        assert!(continued.normal[1] > 0.99);
    }

    #[test]
    fn custom_unit_nonlocal_polar_sample_accounts_for_actual_latitude_publication() {
        let unit = super::super::AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let source = [
            Point::new_raw_xy(-0.3, frame.pole().next_down()),
            Point::new_raw_xy(0.3, frame.pole().next_down()),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        assert!(
            arc.local_sample(frame, source, &ExactDyadic::from_f64(0.5))
                .unwrap()
                .is_none(),
            "the control reaches the conditioned nonlocal polar path"
        );
        let sample = arc.midpoint_sample(frame, source).unwrap();
        assert_eq!(sample.point.y, source[0].y);
        let point = arc.point_at_parameter(frame, source, 0.5).unwrap();
        assert_eq!([point.x, point.y], [sample.point.x, source[0].y]);
        // The bulge is below c*(delta_lambda/2)^2, twice its leading Taylor
        // term. Its actual publication is not a whole native-pole anchor error.
        let c = 1.598_867_764_622_721_6e-16;
        let bound = c * 0.033_f64.powi(2);
        let error = sample.error_angle().unwrap().round().unwrap();
        assert!(error > 0.0);
        assert!(error < bound);
    }

    #[test]
    fn held_factor_axis_proofs_keep_irrational_inverse_unknown_and_refute_false_aliases() {
        let unit = super::super::AngularFactor::try_new("radian", 1.0).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let probe = Point::new_raw_xy(std::f64::consts::TAU, 0.0);
        assert!(matches!(
            NormalArc::axis_position(
                frame,
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.1, 0.0)],
                probe
            )
            .unwrap(),
            NormalAxisPosition::Outside
        ));
        assert!(matches!(
            NormalArc::axis_position(
                frame,
                [Point::new_raw_xy(-0.1, 0.0), Point::new_raw_xy(0.1, 0.0)],
                probe
            )
            .unwrap(),
            NormalAxisPosition::Unsupported
        ));
        assert!(
            NormalArc::control_contact(
                frame,
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.1, 0.0)],
                [probe, Point::new_raw_xy(std::f64::consts::TAU, 0.1)]
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn held_factor_homogeneous_source_frame_keeps_one_round_trip_gauge() {
        let unit = super::super::AngularFactor::try_new("custom", 0.11).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 13.25).unwrap();
        let origin = Point::new_raw_xy(std::f64::consts::PI, frame.pole().next_down());
        let local = [
            ExactDyadic::from_f64(f64::from_bits(1)),
            ExactDyadic::zero(),
            ExactDyadic::one(),
        ];
        let global =
            source_global_direction(&source_frame_basis(frame, origin).unwrap(), &local).unwrap();
        let actual = source_frame_coordinates(frame, origin, &global).unwrap();
        assert!(actual[1].is_zero());
        assert_eq!(
            ExactRational::new(actual[0].clone(), actual[2].clone()).unwrap(),
            ExactRational::from_f64(f64::from_bits(1))
        );
    }

    #[rstest::rstest]
    #[case::equatorial_gap([[0.0, 0.0], [1e-322, 0.0]], [[2e-322, 0.0], [3e-322, 0.0]], Some(false))]
    #[case::meridional_gap([[0.0, 0.0], [0.0, 1e-322]], [[0.0, 2e-322], [0.0, 3e-322]], Some(false))]
    #[case::axis_crossing([[-1e-322, 0.0], [1e-322, 0.0]], [[0.0, -1e-322], [0.0, 1e-322]], Some(true))]
    #[case::axis_miss([[0.0, 0.0], [1e-322, 0.0]], [[2e-322, -1e-322], [2e-322, 1e-322]], Some(false))]
    #[case::meridional_pole([[0.0, 80.0], [180.0, 80.0]], [[90.0, 80.0], [270.0, 80.0]], Some(true))]
    #[case::different_meridians([[0.0, 10.0], [0.0, 20.0]], [[90.0, 10.0], [90.0, 20.0]], Some(false))]
    #[case::reflected_crossing([[-1.0, 0.0], [1.0, 0.0]], [[-0.5, -0.5], [0.5, 0.5]], Some(true))]
    #[case::reflected_miss([[2.0, 0.0], [3.0, 0.0]], [[-0.5, -0.5], [0.5, 0.5]], Some(false))]
    #[case::ordered_tiny_arcs([[0.0, 0.0], [1e-322, 1e-322]], [[0.0, 1e-322], [1e-322, 2e-322]], Some(false))]
    #[case::ordered_reversed([[0.0, 0.0], [1e-322, 1e-322]], [[1e-322, 2e-322], [0.0, 1e-322]], Some(false))]
    #[case::opposite_order([[0.0, 0.0], [1e-322, 1e-322]], [[0.0, 1e-322], [1e-322, 0.0]], Some(true))]
    #[case::longitude_aliases([[0.0, 10.0], [20.0, 20.0]], [[360.0, 11.0], [380.0, 21.0]], Some(false))]
    #[case::unrelated_intervals([[0.0, 1.0], [2.0, 2.0]], [[0.5, 3.0], [3.0, 4.0]], None)]
    fn coordinate_arc_contact_precedes_rounded_normal_directions(
        #[case] left: [[f64; 2]; 2],
        #[case] right: [[f64; 2]; 2],
        #[case] expected: Option<bool>,
    ) {
        assert_eq!(
            NormalArc::coordinate_contact(
                GeographicFrame::crs84(),
                left.map(|[x, y]| Point::new_raw_xy(x, y)),
                right.map(|[x, y]| Point::new_raw_xy(x, y)),
            )
            .unwrap(),
            expected
        );
    }

    #[rstest::rstest]
    #[case::equator_inside([[170.0, 0.0], [-170.0, 0.0]], [180.0, 0.0], Some(true))]
    #[case::equator_reverse([[-170.0, 0.0], [170.0, 0.0]], [180.0, 0.0], Some(true))]
    #[case::equator_outside([[170.0, 0.0], [-170.0, 0.0]], [0.0, 0.0], Some(false))]
    #[case::equator_underflow([[0.0, 0.0], [1.0, 0.0]], [0.0, f64::from_bits(1)], Some(false))]
    #[case::meridian_inside([[10.0, -20.0], [10.0, 30.0]], [370.0, 0.0], Some(true))]
    #[case::meridian_outside([[10.0, -20.0], [10.0, 30.0]], [10.0, 40.0], Some(false))]
    #[case::pole_alias([[10.0, 0.0], [10.0, 90.0]], [-70.0, 90.0], Some(true))]
    #[case::north_pole_cross_start([[0.0, 80.0], [180.0, 70.0]], [0.0, 85.0], Some(true))]
    #[case::north_pole_cross_end([[0.0, 80.0], [180.0, 70.0]], [180.0, 75.0], Some(true))]
    #[case::north_pole_cross_alias([[0.0, 80.0], [180.0, 70.0]], [90.0, 90.0], Some(true))]
    #[case::north_pole_cross_outside([[0.0, 80.0], [180.0, 70.0]], [0.0, 70.0], Some(false))]
    #[case::south_pole_cross([[0.0, -80.0], [180.0, -70.0]], [180.0, -75.0], Some(true))]
    #[case::pole_start_spelling([[25.0, 90.0], [10.0, 0.0]], [10.0, 45.0], Some(true))]
    #[case::pole_start_other_meridian([[25.0, 90.0], [10.0, 0.0]], [25.0, 45.0], Some(false))]
    #[case::reflected_nonaxis([[-1e-7, -1e-7], [1e-7, 1e-7]], [0.0, 0.0], Some(true))]
    #[case::reflected_alias([[350.0, -10.0], [10.0, 10.0]], [360.0, 0.0], Some(true))]
    #[case::reflected_other_crossing([[350.0, -10.0], [10.0, 10.0]], [180.0, 0.0], Some(false))]
    #[case::reflected_unrepresentable_midpoint([[0.0, -f64::from_bits(1)], [f64::from_bits(1), f64::from_bits(1)]], [0.0, 0.0], Some(false))]
    #[case::northern_chord([[0.0, 0.0], [1e-7, 1e-7]], [5e-8, 5e-8], Some(false))]
    #[case::southern_chord([[0.0, 0.0], [1e-7, -1e-7]], [5e-8, -5e-8], Some(false))]
    #[case::reversed_chord([[1e-7, 1e-7], [0.0, 0.0]], [5e-8, 5e-8], Some(false))]
    #[case::tiny_diagonal([[0.0, 0.0], [1e-322, 1e-322]], [5e-323, 5e-323], Some(false))]
    #[case::parallel_chord([[0.0, 10.0], [1e-7, 10.0]], [5e-8, 10.0], Some(false))]
    #[case::longitude_outside([[0.0, 0.0], [10.0, 10.0]], [-1.0, 1.0], Some(false))]
    #[case::unsupported_inner_side([[0.0, 0.0], [10.0, 10.0]], [5.0, 5.1], None)]
    fn native_axis_membership_does_not_use_sampled_trigonometry(
        #[case] source: [[f64; 2]; 2],
        #[case] probe: [f64; 2],
        #[case] expected: Option<bool>,
    ) {
        let position = NormalArc::axis_position(
            GeographicFrame::crs84(),
            source.map(|[x, y]| Point::new_raw_xy(x, y)),
            Point::new_raw_xy(probe[0], probe[1]),
        )
        .unwrap();
        let actual = match position {
            NormalAxisPosition::Parameter(_) => Some(true),
            NormalAxisPosition::Outside => Some(false),
            NormalAxisPosition::Unsupported => None,
        };
        assert_eq!(actual, expected);
    }

    #[rstest::rstest]
    #[case::partial_overlap([[-2.0,0.0],[2.0,0.0]],0.75,[[0.0,0.0],[4.0,0.0]],Some(0.25))]
    #[case::reversed([[-2.0,0.0],[2.0,0.0]],0.75,[[4.0,0.0],[0.0,0.0]],Some(0.75))]
    #[case::outside([[-2.0,0.0],[2.0,0.0]],0.25,[[0.0,0.0],[4.0,0.0]],None)]
    #[case::seam([[170.0,0.0],[-170.0,0.0]],0.5,[[175.0,0.0],[-175.0,0.0]],Some(0.5))]
    #[case::opposite_branch([[170.0,0.0],[-170.0,0.0]],0.5,[[0.0,0.0],[20.0,0.0]],None)]
    #[case::meridian([[10.0,-20.0],[10.0,20.0]],0.75,[[370.0,0.0],[370.0,20.0]],Some(0.5))]
    #[case::north_pole_cross([[0.0,80.0],[180.0,70.0]],0.5,[[180.0,80.0],[180.0,90.0]],Some(0.5))]
    #[case::south_pole_cross([[0.0,-80.0],[180.0,-70.0]],0.5,[[180.0,-80.0],[180.0,-90.0]],Some(0.5))]
    #[case::pole_alias([[25.0,90.0],[10.0,0.0]],0.5,[[370.0,0.0],[-350.0,90.0]],Some(0.5))]
    #[case::different_carrier([[-2.0,0.0],[2.0,0.0]],0.5,[[0.0,-2.0],[0.0,2.0]],None)]
    #[case::general_arc([[0.0,0.0],[1.0,1.0]],0.5,[[0.0,0.0],[1.0,1.0]],None)]
    fn native_axis_parameters_follow_original_overlaps(
        #[case] source: [[f64; 2]; 2],
        #[case] parameter: f64,
        #[case] recipient: [[f64; 2]; 2],
        #[case] expected: Option<f64>,
    ) {
        let points = |pair: [[f64; 2]; 2]| pair.map(|[x, y]| Point::new_raw_xy(x, y));
        let sample = NormalArc::axis_sample(
            GeographicFrame::crs84(),
            points(source),
            &ExactRational::from_f64(parameter),
        )
        .unwrap();
        let actual = sample.and_then(|sample| sample.parameter_on(points(recipient)).unwrap());
        if let Some(expected) = expected {
            assert!(
                actual
                    .unwrap()
                    .try_cmp(&ExactRational::from_f64(expected))
                    .unwrap()
                    .is_eq()
            );
        } else {
            assert!(actual.is_none());
        }
    }

    #[rstest::rstest]
    #[case::near_start(false, 0.0)]
    #[case::near_end(true, 1.0)]
    fn native_field_inverse_retains_a_sub_binary64_fraction(
        #[case] reverse: bool,
        #[case] narrowed: f64,
    ) {
        let frame = GeographicFrame::crs84();
        let mut source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(4.0, 4.0)];
        if reverse {
            source.reverse();
        }
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let tiny = f64::from_bits(1);
        let parameter = arc
            .project_native_unqualified(frame, source, Point::new_raw_xy(tiny, tiny), [0.0, 1.0])
            .unwrap();
        assert!(parameter.try_cmp(&ExactRational::zero()).unwrap().is_gt());
        assert!(parameter.try_cmp(&ExactRational::one()).unwrap().is_lt());
        assert_eq!(parameter.round().unwrap(), narrowed);
    }

    #[rstest::rstest]
    #[case::near_start(false, 0.0)]
    #[case::near_end(true, 1.0)]
    fn carrier_field_inverse_keeps_a_weight_below_coordinate_publication(
        #[case] reverse: bool,
        #[case] narrowed: f64,
    ) {
        let frame = GeographicFrame::crs84();
        let mut source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
        if reverse {
            source.reverse();
        }
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let tiny = ExactDyadic::from_f64(f64::from_bits(1))
            .try_product(&ExactDyadic::from_f64(1e-50))
            .unwrap();
        let direction = [ExactDyadic::one(), tiny, ExactDyadic::zero()];
        let parameter = arc
            .project_direction_unqualified(frame, source, &direction, [0.0, 1.0])
            .unwrap();
        assert!(parameter.try_cmp(&ExactRational::zero()).unwrap().is_gt());
        assert!(parameter.try_cmp(&ExactRational::one()).unwrap().is_lt());
        assert_eq!(parameter.round().unwrap(), narrowed);
        let relative = if reverse {
            ExactRational::one().try_subtract(&parameter).unwrap()
        } else {
            parameter
        };
        let scaled = relative
            .try_product(&ExactRational::from_f64(1e308))
            .unwrap()
            .round()
            .unwrap();
        let expected = (f64::from_bits(1) * 1e308) * 1e-50 / std::f64::consts::FRAC_PI_2;
        assert!((scaled / expected - 1.0).abs() < 1e-12);
    }

    #[test]
    fn axis_midpoint_publishes_pole_folds_and_actual_coordinate_residuals() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 80.0), Point::new_raw_xy(180.0, 70.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc.midpoint_sample(frame, source).unwrap();
        assert_eq!([sample.point.x, sample.point.y], [-180.0, 85.0]);
        assert!(sample.error_angle().unwrap().is_zero());

        let near_pole = 90.0_f64.next_down();
        let source = [
            Point::new_raw_xy(0.0, 90.0),
            Point::new_raw_xy(10.0, near_pole),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc.midpoint_sample(frame, source).unwrap();
        assert_eq!(sample.point.y, f64::midpoint(90.0, near_pole));
        assert!(sample.approximation_angle.is_zero());
        let gap = (90.0 - near_pole).to_radians();
        let error = sample.error_angle().unwrap().round().unwrap();
        assert!(error >= gap * 0.49 && error <= gap * 0.51);
    }

    #[test]
    fn homogeneous_source_frame_round_trip_preserves_small_displacements() {
        let unit = crate::geographic::AngularFactor::try_new("angle", std::f64::consts::PI / 180.0)
            .unwrap();
        let frames = [
            GeographicFrame::crs84(),
            GeographicFrame::try_new(unit, unit, 20.0_f64.to_radians()).unwrap(),
        ];
        let tiny = ExactDyadic::from_f64(1e-300)
            .try_product(&ExactDyadic::from_f64(1e-50))
            .unwrap();
        let local = [
            tiny.clone(),
            tiny.try_product(&ExactDyadic::from_f64(2.0)).unwrap(),
            ExactDyadic::one(),
        ];
        for frame in frames {
            for origin in [
                Point::new_raw_xy(10.0, 20.0),
                Point::new_raw_xy(-170.0, 90.0_f64.next_down()),
                Point::new_raw_xy(40.0, 90.0),
            ] {
                let global =
                    source_global_direction(&source_frame_basis(frame, origin).unwrap(), &local)
                        .unwrap();
                let [east, north, outward] =
                    source_frame_coordinates(frame, origin, &global).unwrap();
                for (restored, expected) in [east, north].iter().zip(&local[..2]) {
                    let actual = ExactRational::new(restored.clone(), outward.clone()).unwrap();
                    assert!(
                        actual
                            .try_cmp(&ExactRational::from_dyadic(expected.clone()))
                            .unwrap()
                            .is_eq()
                    );
                }
            }
        }
    }

    #[test]
    fn original_nonzero_origin_projection_keeps_its_inverse_before_publication() {
        let frame = GeographicFrame::crs84();
        for reverse in [false, true] {
            let mut source = [Point::new_raw_xy(10.0, 20.0), Point::new_raw_xy(14.0, 24.0)];
            if reverse {
                source.reverse();
            }
            let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
            let point = arc
                .spherical_projection(frame, source, Point::new_raw_xy(10.0, 20.0_f64.next_up()))
                .unwrap()
                .unwrap()
                .publish_in_interval(frame, source, [ExactRational::zero(), ExactRational::one()])
                .unwrap()
                .unwrap();
            let mapped = arc
                .project_direction_unqualified(frame, source, &point.direction, [0.0, 1.0])
                .unwrap();
            let (original, mapped) = if reverse {
                (
                    ExactRational::one().try_subtract(&point.parameter).unwrap(),
                    ExactRational::one().try_subtract(&mapped).unwrap(),
                )
            } else {
                (point.parameter, mapped)
            };
            assert!(original.try_cmp(&ExactRational::zero()).unwrap().is_gt());
            approx::assert_relative_eq!(
                mapped.try_quotient(&original).unwrap().round().unwrap(),
                1.0,
                max_relative = 1e-10
            );
        }
    }

    #[test]
    fn local_original_crossing_retains_both_source_parameters_and_one_native_site() {
        let frame = GeographicFrame::crs84();
        let width = f64::from_bits(32);
        let left = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, width)];
        let right = [
            Point::new_raw_xy(width * 0.5, width),
            Point::new_raw_xy(width * 0.75, width * 0.25),
        ];
        assert_eq!(
            NormalArc::local_pair_contact(frame, left, right).unwrap(),
            Some(true)
        );
        let [first, second] = NormalArc::local_pair_crossing(frame, left, right)
            .unwrap()
            .unwrap();
        assert_eq!([first.sample.point.x, first.sample.point.y], [
            width * 0.625,
            width * 0.625
        ]);
        assert_eq!([second.sample.point.x, second.sample.point.y], [
            first.sample.point.x,
            first.sample.point.y
        ]);
        approx::assert_abs_diff_eq!(first.parameter.round().unwrap(), 0.625, epsilon = 1e-12);
        approx::assert_abs_diff_eq!(second.parameter.round().unwrap(), 0.5, epsilon = 1e-12);
    }

    #[test]
    fn local_original_arc_separation_covers_unequal_longitude_windows() {
        let frame = GeographicFrame::crs84();
        let width = f64::from_bits(32);
        let first = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, width)];
        let second = [
            Point::new_raw_xy(width * 0.5, width),
            Point::new_raw_xy(width * 2.0, width * 2.5),
        ];
        for reverse in [false, true] {
            let (mut first, mut second) = (first, second);
            if reverse {
                first.reverse();
                second.reverse();
            }
            assert_eq!(
                NormalArc::local_pair_contact(frame, first, second).unwrap(),
                Some(false)
            );
            assert_eq!(
                NormalArc::local_pair_contact(frame, second, first).unwrap(),
                Some(false)
            );
        }
        let crossing = [
            Point::new_raw_xy(width * 0.5, width),
            Point::new_raw_xy(width * 0.75, width * 0.25),
        ];
        assert_eq!(
            NormalArc::local_pair_contact(frame, first, crossing).unwrap(),
            Some(true)
        );
        let touching = [first[1], Point::new_raw_xy(width * 2.0, width * 2.0)];
        assert_eq!(
            NormalArc::local_pair_contact(frame, first, touching).unwrap(),
            None
        );
    }

    #[test]
    fn local_original_arc_separation_keeps_uncertainty_and_periodic_aliases() {
        let frame = GeographicFrame::crs84();
        let width = 1e-9_f64;
        let delta = width.next_up() - width;
        let first = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, width)];
        let unresolved = [
            Point::new_raw_xy(0.0, delta),
            Point::new_raw_xy(width, width.next_up()),
        ];
        assert_eq!(
            NormalArc::local_pair_contact(frame, first, unresolved).unwrap(),
            None
        );
        let alias = [
            Point::new_raw_xy(360.0, 0.0),
            Point::new_raw_xy(360.0 + width, width),
        ];
        assert_eq!(
            NormalArc::local_pair_contact(frame, first, alias).unwrap(),
            None
        );
        let separated = [
            Point::new_raw_xy(width * 0.5, width),
            Point::new_raw_xy(width * 2.0, width * 2.5),
        ];
        assert_eq!(
            NormalArc::local_pair_contact(frame, alias, separated).unwrap(),
            Some(false)
        );
    }

    #[test]
    fn midpoint_subarcs_transfer_original_fractions_before_narrowing() {
        let frame = GeographicFrame::crs84();
        for width in [16.0, f64::from_bits(16)] {
            let short = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(width, width)];
            let full = [
                Point::new_raw_xy(-width, -width),
                Point::new_raw_xy(width, width),
            ];
            for source_reversed in [false, true] {
                for recipient_reversed in [false, true] {
                    let mut source = short;
                    let mut recipient = full;
                    if source_reversed {
                        source.reverse();
                    }
                    if recipient_reversed {
                        recipient.reverse();
                    }
                    let expected = if source_reversed { 0.875 } else { 0.625 };
                    let expected = if recipient_reversed {
                        1.0 - expected
                    } else {
                        expected
                    };
                    let mapped = NormalArc::midpoint_subarc_parameter(
                        frame,
                        source,
                        &ExactRational::from_f64(0.25),
                        recipient,
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(mapped.round().unwrap(), expected);

                    let mut source = full;
                    let mut recipient = short;
                    if source_reversed {
                        source.reverse();
                    }
                    if recipient_reversed {
                        recipient.reverse();
                    }
                    let inside = if source_reversed { 0.25 } else { 0.75 };
                    let mapped = NormalArc::midpoint_subarc_parameter(
                        frame,
                        source,
                        &ExactRational::from_f64(inside),
                        recipient,
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!(mapped.round().unwrap(), 0.5);
                    assert!(
                        NormalArc::midpoint_subarc_parameter(
                            frame,
                            source,
                            &ExactRational::from_f64(1.0 - inside),
                            recipient,
                        )
                        .unwrap()
                        .is_none()
                    );
                }
            }
        }
        assert!(
            NormalArc::midpoint_subarc_parameter(
                frame,
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(40.0, 20.0)],
                &ExactRational::from_f64(0.25),
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(20.0, 10.0)],
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn original_spherical_projection_keeps_both_endpoint_relative_phases() {
        let frame = GeographicFrame::crs84();
        let tiny = f64::from_bits(1);
        for reverse in [false, true] {
            let mut source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(4.0, 4.0)];
            if reverse {
                source.reverse();
            }
            let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
            let foot = arc
                .spherical_projection(frame, source, Point::new_raw_xy(tiny, tiny))
                .unwrap()
                .unwrap()
                .publish_in_interval(frame, source, [ExactRational::zero(), ExactRational::one()])
                .unwrap()
                .unwrap();
            assert!(
                foot.parameter
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_gt()
            );
            assert!(
                foot.parameter
                    .try_cmp(&ExactRational::one())
                    .unwrap()
                    .is_lt()
            );
            assert_eq!(
                foot.parameter.round().unwrap(),
                if reverse { 1.0 } else { 0.0 }
            );
            assert_eq!([foot.sample.point.x, foot.sample.point.y], [tiny, tiny]);
            let evaluator = &foot.sample.approximation_angle;
            assert!(!evaluator.is_zero());
            assert!(
                evaluator
                    .try_quotient(&ExactRational::from_f64(tiny))
                    .unwrap()
                    .round()
                    .unwrap()
                    < 1e-12,
            );
            // Native rounding can still dominate this evaluator allowance;
            // publication displacement remains a separate positive obligation.
            assert!(!foot.sample.publication_angle.is_zero());
        }
    }

    #[test]
    fn original_spherical_projection_distinguishes_interior_endpoint_and_flat_cases() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let foot = arc
            .spherical_projection(frame, source, Point::new_raw_xy(45.0, 20.0))
            .unwrap()
            .unwrap()
            .publish_in_interval(frame, source, [ExactRational::zero(), ExactRational::one()])
            .unwrap()
            .unwrap();
        approx::assert_abs_diff_eq!(foot.parameter.round().unwrap(), 0.5, epsilon = 1e-14);
        approx::assert_abs_diff_eq!(foot.sample.point.x, 45.0, epsilon = 1e-12);
        assert_eq!(foot.sample.point.y, 0.0);
        assert!(
            arc.spherical_projection(frame, source, Point::new_raw_xy(-10.0, 20.0))
                .unwrap()
                .is_none()
        );
        for longitude in [0.0, 90.0] {
            assert!(
                arc.spherical_projection(frame, source, Point::new_raw_xy(longitude, 20.0))
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            arc.spherical_projection(frame, source, Point::new_raw_xy(0.0, 90.0))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn coordinate_axis_flat_projection_preserves_nearby_unique_feet() {
        let degree =
            crate::geographic::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0)
                .unwrap();
        for (east, north) in [(true, true), (false, true), (true, false), (false, false)] {
            let frame = GeographicFrame::try_new_with_orientation(
                degree,
                degree,
                0.0,
                crate::geographic::GeographicAxisOrientation::from_axis_directions(east, north),
            )
            .unwrap();
            for source in [
                [
                    Point::new_raw_xy(10.0, -30.0),
                    Point::new_raw_xy(10.0, 40.0),
                ],
                [
                    Point::new_raw_xy(10.0, 40.0),
                    Point::new_raw_xy(10.0, -30.0),
                ],
            ] {
                let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
                for longitude in [100.0, -80.0, 460.0] {
                    assert!(
                        arc.spherical_projection(frame, source, Point::new_raw_xy(longitude, 0.0))
                            .unwrap()
                            .is_none()
                    );
                }
                assert!(
                    arc.spherical_projection(frame, source, Point::new_raw_xy(99.9, 0.0))
                        .unwrap()
                        .is_some()
                );
                assert!(
                    arc.spherical_projection(frame, source, Point::new_raw_xy(100.1, 0.0))
                        .unwrap()
                        .is_none()
                );
            }
            let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
            let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
            assert!(
                arc.spherical_projection(frame, source, Point::new_raw_xy(45.0, 89.999))
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn native_inverse_retains_both_axis_orientations_and_latitude_charts() {
        let degree =
            crate::geographic::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0)
                .unwrap();
        for (east, north) in [(true, true), (false, true), (true, false), (false, false)] {
            let frame = GeographicFrame::try_new_with_orientation(
                degree,
                degree,
                0.0,
                crate::geographic::GeographicAxisOrientation::from_axis_directions(east, north),
            )
            .unwrap();
            for z in [-4.0_f64, -1.0, 1.0, 4.0] {
                let point = native_direction_coordinates(
                    frame,
                    &ExactRational::zero(),
                    [1.0, 1.0, z].map(ExactDyadic::from_f64),
                )
                .unwrap()
                .point(frame)
                .unwrap();
                let longitude = if east { 45.0 } else { -45.0 };
                let latitude = (z / std::f64::consts::SQRT_2).atan().to_degrees()
                    * if north { 1.0 } else { -1.0 };
                // The homogeneous inverse's ordinary evaluation allowance is
                // 128 epsilon radians, expressed here in the native degree axes.
                let allowance = (128.0 * f64::EPSILON).to_degrees();
                approx::assert_abs_diff_eq!(point.x, longitude, epsilon = allowance);
                approx::assert_abs_diff_eq!(point.y, latitude, epsilon = allowance);
            }
        }
    }

    #[test]
    fn shifted_prime_meridian_does_not_erase_a_small_native_meridian() {
        let unit = crate::geographic::AngularFactor::try_new("angle", std::f64::consts::PI / 180.0)
            .unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 20.0_f64.to_radians()).unwrap();
        for longitude in [f64::from_bits(1), 1e-300] {
            let source = [
                Point::new_raw_xy(longitude, 0.0),
                Point::new_raw_xy(longitude, 1.0),
            ];
            let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
            let point = arc.point_at_parameter(frame, source, 0.25).unwrap();
            assert_eq!([point.x, point.y], [longitude, 0.25]);
        }
    }

    #[test]
    fn positional_meridian_samples_keep_huge_endpoint_spelling_and_native_interiors() {
        let frame = GeographicFrame::crs84();
        let longitude = f64::from_bits((1023 + 1000) << 52);
        let source = [
            Point::new_raw_xy(longitude, -10.0),
            Point::new_raw_xy(longitude, 10.0),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        // 2^1000 is 16 modulo 360. Original endpoints keep their records;
        // the coordinate-defined midpoint uses the canonical native sheet.
        for (parameter, expected) in [
            (0.0, [longitude, -10.0]),
            (0.5, [16.0, 0.0]),
            (1.0, [longitude, 10.0]),
        ] {
            let point = arc.point_at_parameter(frame, source, parameter).unwrap();
            assert_eq!([point.x, point.y], expected, "parameter={parameter}");
        }
    }

    #[test]
    fn original_interior_sample_retains_latitude_below_global_component_range() {
        let frame = GeographicFrame::crs84();
        let latitude = 1e-322;
        let source = [
            Point::new_raw_xy(0.0, latitude),
            Point::new_raw_xy(1.0, latitude),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let point = arc.point_at_parameter(frame, source, 0.25).unwrap();
        approx::assert_abs_diff_eq!(point.x, 0.25, epsilon = 1e-13);
        // Spherical latitude bows north, but by much less than one native
        // subnormal spacing on this one-degree footprint.
        assert_eq!(point.y, latitude);
    }

    #[test]
    fn original_interior_phase_survives_parameter_narrowing_at_the_midpoint() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(-1.0, 10.0), Point::new_raw_xy(1.0, 10.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let delta = 1e-300;
        let parameter = ExactDyadic::from_f64(0.5)
            .try_add(ExactDyadic::from_f64(delta))
            .unwrap();
        assert_eq!(
            ExactRational::from_dyadic(parameter.clone())
                .round()
                .unwrap(),
            0.5
        );
        let sample = arc.source_sample(frame, source, &parameter).unwrap();
        let latitude = 10.0_f64.to_radians();
        let half_width = 1.0_f64.to_radians();
        let angle = 2.0 * (latitude.cos() * half_width.sin()).asin();
        let middle_latitude = (latitude.tan() / half_width.cos()).atan();
        // At the symmetric midpoint, the tangent is due east.
        let expected = (angle / middle_latitude.cos()).to_degrees() * delta;
        let point = arc
            .point_at_source_parameter(frame, source, &parameter)
            .unwrap();
        for point in [sample.point, point] {
            approx::assert_relative_eq!(point.x, expected, epsilon = 0.0, max_relative = 1e-12);
        }
    }

    #[test]
    fn long_source_short_tail_keeps_its_original_endpoint_frame() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 45.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let parameter = ExactDyadic::from_f64(1e-300);
        let sample = arc
            .local_sample(frame, source, &parameter)
            .unwrap()
            .unwrap();
        // The source spans pi/2 radians with an initial 45-degree azimuth.
        // Its infinitesimal longitude and latitude displacements agree.
        let expected = 90.0 * 1e-300 / std::f64::consts::SQRT_2;
        for point in [
            sample.point,
            arc.point_at_parameter(frame, source, 1e-300).unwrap(),
        ] {
            approx::assert_relative_eq!(point.x, expected, epsilon = 0.0, max_relative = 1e-12,);
            approx::assert_relative_eq!(point.y, expected, epsilon = 0.0, max_relative = 1e-12,);
        }
        let scale = ExactRational::from_dyadic(arc.angle().try_product(&parameter).unwrap());
        assert!(
            sample
                .error_angle()
                .unwrap()
                .try_quotient(&scale)
                .unwrap()
                .round()
                .unwrap()
                < 1e-12
        );
        assert!(arc.local_error_bound(frame, source).unwrap().is_none());
        assert!(
            arc.local_sample(frame, source, &ExactDyadic::from_f64(0.25))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn unpublishable_endpoint_tail_keeps_its_physical_publication_residual() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 45.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let delta = ExactDyadic::from_f64(1e-300)
            .try_product(&ExactDyadic::from_f64(1e-50))
            .unwrap();
        let intended = (std::f64::consts::FRAC_PI_2 * 1e8) * 1e-50;
        for from_end in [false, true] {
            let parameter = if from_end {
                ExactDyadic::one().try_subtract(delta.clone()).unwrap()
            } else {
                delta.clone()
            };
            let sample = arc
                .local_sample(frame, source, &parameter)
                .unwrap()
                .unwrap();
            let endpoint = directed_origin(source, from_end);
            assert_eq!([sample.point.x, sample.point.y], [endpoint.x, endpoint.y]);
            assert!(!sample.publication_angle.is_zero());
            let physical = sample
                .error_angle()
                .unwrap()
                .try_product(&ExactRational::from_f64(1e308))
                .unwrap()
                .round()
                .unwrap();
            assert!(physical >= intended && physical <= 2.0 * intended);
        }
    }

    #[test]
    fn nonpolar_midpoint_keeps_small_native_latitude_before_normalization() {
        let frame = GeographicFrame::crs84();
        for (latitude, half_width) in [(1e-300, 30.0_f64), (1e-322, 0.5_f64)] {
            let source = [
                Point::new_raw_xy(0.0, latitude),
                Point::new_raw_xy(2.0 * half_width, latitude),
            ];
            let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
            let sample = arc.midpoint_sample(frame, source).unwrap();
            // tan(phi_mid) = tan(phi) / cos(half_width). The cubic small-latitude
            // correction is far below binary64 rounding for these inputs.
            let expected = latitude / half_width.to_radians().cos();
            for point in [
                sample.point,
                arc.point_at_parameter(frame, source, 0.5).unwrap(),
            ] {
                assert_eq!(point.x, half_width);
                approx::assert_relative_eq!(point.y, expected, epsilon = 0.0, max_relative = 1e-13,);
            }
        }
    }

    #[test]
    fn short_polar_midpoint_retains_colatitude_before_native_publication() {
        let frame = GeographicFrame::crs84();
        let near_pole = 90.0_f64.next_down();
        let source = [
            Point::new_raw_xy(-45.0, near_pole),
            Point::new_raw_xy(45.0, near_pole),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc.midpoint_sample(frame, source).unwrap();
        assert_eq!(sample.point.x, 0.0);
        assert_eq!(sample.point.y, near_pole);
        let point = arc.point_at_parameter(frame, source, 0.5).unwrap();
        assert_eq!([point.x, point.y], [0.0, near_pole]);
        // The ideal colatitude is the endpoint gap / sqrt(2), to first order.
        // Its actual native rounding residual is about 0.293 endpoint gaps.
        let gap = (90.0 - near_pole).to_radians();
        let error = sample.error_angle().unwrap().round().unwrap();
        assert!(error >= gap * 0.28 && error <= gap * 0.31);
        assert!(
            sample.approximation_angle.round().unwrap() < gap * 1e-10,
            "conditioned horizontal evaluation scales with the cap"
        );
    }

    #[test]
    fn reflected_midpoint_keeps_geometric_identity_separate_from_publication() {
        let frame = GeographicFrame::crs84();
        let source = [
            Point::new_raw_xy(-1e-7, -1e-7),
            Point::new_raw_xy(1e-7, 1e-7),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let middle = arc
            .local_sample(frame, source, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!([middle.point.x, middle.point.y], [0.0, 0.0]);
        assert!(middle.error_angle().unwrap().is_zero());

        let tiny = f64::from_bits(1);
        let source = [Point::new_raw_xy(0.0, -tiny), Point::new_raw_xy(tiny, tiny)];
        let middle = NormalArc::native_midpoint(frame, source).unwrap().unwrap();
        assert_eq!([middle.point.x, middle.point.y], [0.0, 0.0]);
        assert!(middle.approximation_angle.is_zero());
        assert!(!middle.publication_angle.is_zero());
        assert!(matches!(
            NormalArc::axis_position(frame, source, middle.point).unwrap(),
            NormalAxisPosition::Outside,
        ));
    }

    #[rstest::rstest]
    #[case::thirty(30.0_f64)]
    #[case::sixty(60.0_f64)]
    #[case::eighty(80.0_f64)]
    fn near_antipodal_meridian_retains_its_source_selected_midpoint(#[case] latitude: f64) {
        let records = [
            Point::new_raw_xy(0.0, latitude),
            Point::new_raw_xy(180.0, (-latitude).next_up()),
        ];
        let arc = NormalArc::from_admitted(GeographicFrame::crs84(), &records)
            .unwrap()
            .expect("the original endpoints are not antipodal");
        let (normal, _) = arc.differential(0.0);
        // This meridian passes through the north pole. Its midpoint latitude
        // is 90° - the start latitude, plus half the endpoint perturbation.
        let (sine, cosine) = latitude.to_radians().sin_cos();
        approx::assert_abs_diff_eq!(normal[0], -sine, epsilon = 16.0 * f64::EPSILON);
        approx::assert_abs_diff_eq!(normal[1], 0.0, epsilon = 16.0 * f64::EPSILON);
        approx::assert_abs_diff_eq!(normal[2], cosine, epsilon = 16.0 * f64::EPSILON);
    }

    #[rstest::rstest]
    #[case::ordinary(10.0_f64)]
    #[case::fractional(37.25_f64)]
    #[case::polar(80.0_f64)]
    fn original_plane_retains_its_tiny_signed_latitude_sum(#[case] latitude: f64) {
        let frame = GeographicFrame::crs84();
        let start = Point::new_raw_xy(0.0, latitude);
        for last in [(-latitude).next_down(), (-latitude).next_up()] {
            let [east, north, _] =
                stereographic_source_coordinates(frame, start, Point::new_raw_xy(180.0, last))
                    .unwrap();
            assert!(east.is_zero());
            // On the opposite meridian, the north component is sin(phi+phi0).
            // Its tiny native sum precedes the radian conversion; sin(s)=s
            // to far better than binary64 precision at this footprint.
            let sum = ExactDyadic::from_f64(latitude)
                .try_add(ExactDyadic::from_f64(last))
                .unwrap()
                .try_product(&ExactDyadic::from_f64(frame.latitude_radians_per_unit()))
                .unwrap();
            let ratio = ExactRational::new(north, sum).unwrap().round().unwrap();
            approx::assert_abs_diff_eq!(ratio, 1.0, epsilon = 1e-12);
        }
    }

    #[test]
    fn subnormal_latitude_perturbation_is_not_reclassified_as_an_antipode() {
        let records = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(180.0, f64::from_bits(1)),
        ];
        let arc = NormalArc::from_admitted(GeographicFrame::crs84(), &records)
            .unwrap()
            .expect("the original source selects a unique northward arc");
        let (normal, _) = arc.differential(0.0);
        approx::assert_abs_diff_eq!(normal[2], 1.0, epsilon = 8.0 * f64::EPSILON);
    }

    #[test]
    fn continuation_bearing_resolves_subnormal_antipodal_residuals() {
        let frame = GeographicFrame::crs84();
        let tiny = f64::from_bits(1);
        for (start_lon, north) in [(0.0, 1.0), (tiny, std::f64::consts::FRAC_1_SQRT_2)] {
            let start = Point::new_raw_xy(start_lon, 0.0);
            let end = Point::new_raw_xy(180.0, tiny);
            // The native gap from the antipode is north only, or equal parts
            // east and north. Each component underflows in binary64 radians.
            // Departing from either endpoint heads north. Departure from 0°
            // is eastward and departure from 180° westward: both global +Y.
            let east_y = if start_lon == 0.0 { 0.0 } else { north };
            for source in [[start, end], [end, start]] {
                let continued = NormalArcContinuation::from_endpoint(
                    frame,
                    source,
                    false,
                    &ExactDyadic::zero(),
                )
                .unwrap();
                approx::assert_abs_diff_eq!(
                    continued.tangent[1],
                    east_y,
                    epsilon = 16.0 * f64::EPSILON
                );
                approx::assert_abs_diff_eq!(
                    continued.tangent[2],
                    north,
                    epsilon = 16.0 * f64::EPSILON
                );
            }
        }
    }

    #[test]
    fn exact_antipodes_remain_an_undefined_arc() {
        let records = [
            Point::new_raw_xy(0.0, 30.0),
            Point::new_raw_xy(180.0, -30.0),
        ];
        let Err(error) = NormalArc::from_admitted(GeographicFrame::crs84(), &records) else {
            panic!("exact antipodes require a waypoint");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
        ));
    }

    #[rstest::rstest]
    #[case::longitude_alias([0.0, 30.0], [720.0, 30.0])]
    #[case::same_pole([10.0, 90.0], [-70.0, 90.0])]
    fn coincident_positions_define_a_constant_path(#[case] start: [f64; 2], #[case] end: [f64; 2]) {
        let records = [
            Point::new_raw_xy(start[0], start[1]),
            Point::new_raw_xy(end[0], end[1]),
        ];
        assert!(
            NormalArc::from_admitted(GeographicFrame::crs84(), &records)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn local_sample_retains_native_subnormal_displacement_and_publication_residual() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-322, 0.0)];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc
            .local_sample(frame, source, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(sample.point.x, 1e-322 * 0.5);
        assert_eq!(sample.point.y, 0.0);
        let uniform = arc.local_error_bound(frame, source).unwrap().unwrap();
        for parameter in [0.125, 0.5, 0.875] {
            let sample = arc
                .local_sample(frame, source, &ExactDyadic::from_f64(parameter))
                .unwrap()
                .unwrap();
            assert!(
                sample
                    .error_angle()
                    .unwrap()
                    .try_cmp(&uniform)
                    .unwrap()
                    .is_le()
            );
        }
        let physical_error = sample
            .error_angle()
            .unwrap()
            .try_product(&ExactRational::from_f64(1e308))
            .unwrap()
            .round()
            .unwrap();
        let physical_extent = (1e-322_f64 * 1e308).to_radians();
        assert!(physical_error.is_finite() && physical_error < physical_extent * 1e-10);

        let unrepresentable = [source[0], Point::new_raw_xy(f64::from_bits(1), 0.0)];
        let arc = NormalArc::from_admitted(frame, &unrepresentable)
            .unwrap()
            .unwrap();
        let sample = arc
            .local_sample(frame, unrepresentable, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert!(!sample.publication_angle.is_zero());
        assert_eq!(sample.point.x, 0.0);
    }

    #[test]
    fn local_sample_declines_a_footprint_reaching_its_latitude_pole() {
        let frame = GeographicFrame::crs84();
        let source = [
            Point::new_raw_xy(0.0, 89.999_999),
            Point::new_raw_xy(0.0, 90.0),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        assert!(
            arc.local_sample(frame, source, &ExactDyadic::from_f64(0.5))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn local_sample_error_keeps_the_near_pole_longitude_scale() {
        let frame = GeographicFrame::crs84();
        let latitude = 90.0_f64.next_down();
        let source = [
            Point::new_raw_xy(0.0, latitude),
            Point::new_raw_xy(1e-322, latitude),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc
            .local_sample(frame, source, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(sample.point.x, 1e-322 * 0.5);
        assert_eq!(sample.point.y, latitude);
        let physical = |angle: ExactRational| {
            angle
                .try_product(&ExactRational::from_f64(1e308))
                .unwrap()
                .round()
                .unwrap()
        };
        // sin(colatitude) differs from colatitude only below binary64 precision.
        let extent = (1e-322_f64 * 1e308).to_radians() * (90.0 - latitude).to_radians();
        let error = physical(sample.error_angle().unwrap());
        let uniform = physical(arc.local_error_bound(frame, source).unwrap().unwrap());
        assert!(error > 0.0 && error < extent * 1e-10);
        assert!(uniform > 0.0 && uniform < extent * 0.1);
    }

    #[test]
    fn local_samples_publish_canonical_longitudes_without_losing_local_scale() {
        let frame = GeographicFrame::crs84();
        let source = [
            Point::new_raw_xy(360.0, 0.0),
            Point::new_raw_xy(360.0 + 1e-7, 0.0),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc
            .local_sample(frame, source, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(sample.point.x, (source[1].x - source[0].x) * 0.5);
        assert_eq!(sample.point.y, 0.0);

        let source = [
            Point::new_raw_xy(179.999_999_99, 0.0),
            Point::new_raw_xy(-179.999_999_99, 0.0),
        ];
        let arc = NormalArc::from_admitted(frame, &source).unwrap().unwrap();
        let sample = arc
            .local_sample(frame, source, &ExactDyadic::from_f64(0.5))
            .unwrap()
            .unwrap();
        assert_eq!(sample.point.x, -180.0);
        assert!(sample.publication_angle.is_zero());
        assert!(
            sample
                .error_angle()
                .unwrap()
                .try_cmp(&arc.local_error_bound(frame, source).unwrap().unwrap(),)
                .unwrap()
                .is_le()
        );
    }
}
