//! Local ellipsoidal contacts continued from the Euclidean inside join.
//!
//! Original continuation samples own source speed and signed curvature. The
//! selected unit-surface normal direct supplies transverse Jacobi data; only
//! their coupled local root chooses trim phases and a shared geometric junction.

use super::super::metric_disk::{DiskRadius, GeographicTravel};
use super::joins::half_turn;
use super::source::{Edge, same_position};
use crate::crs::{LiteralContinuationCurve, LiteralContinuationSample, NormalDistanceCurve};
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::{
    ExactDyadic, ExactRational, GeodesicMetric as _, GeometryErrorKind, Point,
    mapped_coordinate_floor,
};

/// Same-station numerical source data consumed by local normal contacts.
///
/// These values grant neither field correspondence nor a focal/domain certificate.
pub(super) struct SourceSample {
    /// Actual native XY and its published pole/longitude gauge.
    pub(super) point: Point,
    /// Original-forward physical unit east/north in that gauge.
    pub(super) tangent: [f64; 2],
    /// Physical source speed per issued phase divided by selected semi-major axis.
    pub(super) speed_per_axis: ExactRational,
    /// Signed source geodesic curvature times that same selected axis.
    pub(super) curvature_times_axis: ExactRational,
}

/// Geometry-only original-forward continuation in the issuing carrier's phase.
///
/// `None` declines a local trial station, rather than proving contact absence.
/// Implementations retain source/axis scales until the contact owner composes
/// the source velocity with its selected-surface normal Jacobi differential.
pub(super) trait ContinuationSource {
    fn source_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        from_end: bool,
        phase: &ExactDyadic,
    ) -> Result<Option<SourceSample>>;
}

impl ContinuationSource for NormalDistanceCurve {
    fn source_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        from_end: bool,
        phase: &ExactDyadic,
    ) -> Result<Option<SourceSample>> {
        let sample = self.sample_continuation(metric, from_end, phase)?;
        if !sample.speed_per_axis.is_finite() || sample.speed_per_axis <= 0.0 {
            return Err(unresolved());
        }
        Ok(Some(SourceSample {
            point: sample.sample.point,
            tangent: sample.tangent,
            speed_per_axis: ExactRational::from_f64(sample.speed_per_axis),
            curvature_times_axis: sample.curvature_times_axis,
        }))
    }
}

impl ContinuationSource for LiteralContinuationCurve {
    fn source_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        from_end: bool,
        phase: &ExactDyadic,
    ) -> Result<Option<SourceSample>> {
        Ok(self.sample_continuation(metric, from_end, phase)?.map(
            |LiteralContinuationSample {
                 point,
                 tangent,
                 speed_per_axis,
                 curvature_times_axis,
             }| SourceSample {
                point,
                tangent,
                speed_per_axis,
                curvature_times_axis,
            },
        ))
    }
}

/// Operation-owned continuation capability for one issuing geometric carrier.
///
/// Original spherical providers are borrowed; affine providers are prepared only
/// when a local contact or trimmed image needs them, not on every buffer edge.
#[expect(
    clippy::large_enum_variant,
    reason = "each corner binds at most two operation-local continuations; keep transient affine evaluators allocation-free"
)]
pub(super) enum ContinuedCurve<'source> {
    Normal(&'source NormalDistanceCurve),
    Literal(LiteralContinuationCurve),
}

impl<'source> ContinuedCurve<'source> {
    /// Bind an actual issuing provider without creating an original source record.
    pub(super) fn for_source(source: &'source Edge<'_>) -> Result<Option<Self>> {
        if let Some(normal) = source.normal_curve() {
            return Ok(Some(Self::Normal(normal)));
        }
        Ok(source.literal_continuation()?.map(Self::Literal))
    }

    /// Positive original extent in this provider's own physical angular phase.
    pub(super) const fn phase_extent(&self) -> &ExactDyadic {
        match self {
            Self::Normal(curve) => curve.arc().angle(),
            Self::Literal(curve) => curve.phase_extent(),
        }
    }
}

impl ContinuationSource for ContinuedCurve<'_> {
    fn source_sample(
        &self,
        metric: &crate::crs::GeodesicMetric,
        from_end: bool,
        phase: &ExactDyadic,
    ) -> Result<Option<SourceSample>> {
        match self {
            Self::Normal(curve) => {
                ContinuationSource::source_sample(*curve, metric, from_end, phase)
            },
            Self::Literal(curve) => {
                ContinuationSource::source_sample(curve, metric, from_end, phase)
            },
        }
    }
}

/// One local geometric junction and its original-forward endpoint-relative feet.
pub(super) struct InsideContact {
    pub(super) trims: [DiskRadius; 2],
    pub(super) point: Point,
}

/// A contact and its local Jacobian orientation during radius continuation.
struct ContinuedRoot {
    contact: InsideContact,
    orientation: bool,
}

/// One actual normal image and its original-angular-phase differential.
pub(super) struct NormalSample {
    /// Actual native XY after selected-surface normal travel.
    pub(super) point: Point,
    /// Original-forward unit physical EN, parallel-transported along the normal.
    pub(super) tangent: [f64; 2],
    /// Signed image speed per original radian, in selected-semimajor-axis units.
    pub(super) rate: ExactRational,
    /// Source speed before normal-map scaling, for the local working-error scale.
    pub(super) speed: ExactRational,
}

/// Actual original carriers and selected normal travel for one directed corner.
struct Family<'source, 'travel, 'metric, Source> {
    sources: [&'source Source; 2],
    travel: &'travel GeographicTravel<'metric>,
    side: f64,
}

impl<Source: ContinuationSource> Family<'_, '_, '_, Source> {
    fn sample(
        &self,
        incoming: bool,
        phase: DiskRadius,
        radius: DiskRadius,
    ) -> Result<Option<NormalSample>> {
        let [first, last] = self.sources;
        normal_sample(
            if incoming { first } else { last },
            self.travel,
            incoming,
            self.side,
            phase,
            radius,
        )
    }

    fn samples(
        &self,
        phases: [DiskRadius; 2],
        radius: DiskRadius,
    ) -> Result<Option<[NormalSample; 2]>> {
        let [first, last] = phases;
        match (
            self.sample(true, first, radius)?,
            self.sample(false, last, radius)?,
        ) {
            (Some(first), Some(last)) => Ok(Some([first, last])),
            (None, _) | (_, None) => Ok(None),
        }
    }

    fn correct(
        &self,
        radius: DiskRadius,
        mut phases: [DiskRadius; 2],
        tolerance: f64,
    ) -> Result<Option<ContinuedRoot>> {
        let quarter = DiskRadius::from_parts(std::f64::consts::FRAC_PI_2, 0)?;
        if phases.iter().any(|&phase| phase.compare(quarter).is_gt()) {
            return Ok(None);
        }
        let Some(mut samples) = self.samples(phases, radius)? else {
            return Ok(None);
        };
        loop {
            if samples.iter().any(|sample| sample.rate.is_zero()) {
                return Ok(None);
            }
            let (distance, start, end) = self
                .travel
                .inverse_unit(samples[0].point, samples[1].point)?;
            let rotation = if distance == 0.0 {
                let frame = self.travel.metric().frame;
                let first = frame
                    .to_geodesic_point(samples[0].point)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                let last = frame
                    .to_geodesic_point(samples[1].point)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                if GeodeticPole::at_degrees(first.y).is_some() {
                    first.y.signum() * (first.x - last.x)
                } else {
                    0.0
                }
            } else {
                start - end
            };
            let (sine, cosine) = crate::crs::sincos_degrees(rotation, 0.0);
            let outgoing = samples[1].tangent;
            let columns = [samples[0].tangent.map(|value| -value), [
                -outgoing[0] * cosine - outgoing[1] * sine,
                -outgoing[1] * cosine + outgoing[0] * sine,
            ]];
            let determinant = cross(columns[0], columns[1])?;
            let condition = ExactRational::from_dyadic(determinant.clone())
                .round()?
                .abs();
            // This is a working-precision rank test on computed unit tangents,
            // not collinearity or a geometric snap of the original source turn.
            if condition <= 32.0 * f64::EPSILON {
                return Ok(None);
            }
            let orientation = determinant.cmp(&ExactDyadic::zero()).is_lt()
                ^ samples[0]
                    .rate
                    .components()
                    .0
                    .cmp(&ExactDyadic::zero())
                    .is_lt()
                ^ samples[1]
                    .rate
                    .components()
                    .0
                    .cmp(&ExactDyadic::zero())
                    .is_lt();
            let (east, north) = crate::crs::sincos_degrees(start, 0.0);
            let distance_value = ExactDyadic::from_f64(distance);
            let rhs = [
                distance_value.try_product(&ExactDyadic::from_f64(east))?,
                distance_value.try_product(&ExactDyadic::from_f64(north))?,
            ];
            let corrections = [
                ExactRational::new(cross_retained(&rhs, columns[1])?, determinant.clone())?
                    .try_quotient(&samples[0].rate)?,
                ExactRational::new(cross_retained(&rhs, columns[0])?.neg(), determinant)?
                    .try_quotient(&samples[1].rate)?,
            ];
            let reach = source_reach(radius, phases, &samples)?;
            let numerical = reach.product(64.0 * f64::EPSILON / condition)?;
            let floor =
                mapped_coordinate_floor(samples.iter().map(|sample| sample.point), |a, b| {
                    self.travel.metric().segment_length(a, b)
                });
            let mut working = reach.product(128.0 * f64::EPSILON)?;
            if floor.is_finite() && floor > 0.0 {
                let native = DiskRadius::from_parts(floor, 0)?.product(8.0)?;
                if native.compare(working).is_gt() {
                    working = native;
                }
            }
            let requested = DiskRadius::from_parts(tolerance, 0)?;
            let target = if requested.compare(working).is_gt() {
                requested
            } else {
                working
            };
            if numerical.compare(target).is_gt() {
                return Ok(None);
            }
            let mut small = true;
            for (correction, phase) in corrections.iter().zip(phases) {
                small &= DiskRadius::from_rational_magnitude(correction)?
                    .compare(phase.product(64.0 * f64::EPSILON)?)
                    .is_le();
            }
            if small {
                if distance == 0.0
                    && !same_position(
                        self.travel.metric().frame,
                        samples[0].point,
                        samples[1].point,
                    )
                {
                    // An inverse rounded to zero does not prove a contact of
                    // distinct native points, nor qualify an original endpoint.
                    return Ok(None);
                }
                if DiskRadius::from_parts(distance, 0)?
                    .compare(working)
                    .is_le()
                {
                    return Ok(Some(ContinuedRoot {
                        contact: InsideContact {
                            trims: phases,
                            point: samples[0].point,
                        },
                        orientation,
                    }));
                }
            }
            let mut fraction = 1.0;
            loop {
                let trial = [
                    advance(phases[0], &corrections[0], fraction)?,
                    advance(phases[1], &corrections[1], fraction)?,
                ];
                if let [Some(first), Some(last)] = trial {
                    let trial = [first, last];
                    if trial == phases {
                        return Ok(None);
                    }
                    if let Some(proposed) = self.samples(trial, radius)? {
                        let (proposed_distance, ..) = self
                            .travel
                            .inverse_unit(proposed[0].point, proposed[1].point)?;
                        if proposed_distance < distance
                            && proposed_distance <= distance * (1.0 - fraction * 0.25)
                        {
                            phases = trial;
                            samples = proposed;
                            break;
                        }
                    }
                }
                let next = fraction * 0.5;
                if next == 0.0 {
                    return Ok(None);
                }
                fraction = next;
            }
        }
    }
}

/// Actual selected-surface normal image with its ORIGINAL-forward phase rate.
///
/// `phase` moves backwards from an original end and forwards from an original
/// start. The returned tangent/rate still use the original forward direction;
/// contact equations apply their own endpoint-relative derivative sign.
pub(super) fn normal_sample(
    source: &impl ContinuationSource,
    travel: &GeographicTravel<'_>,
    from_end: bool,
    side: f64,
    phase: DiskRadius,
    radius: DiskRadius,
) -> Result<Option<NormalSample>> {
    let angle = phase.temporary_dyadic();
    let Some(original) = source.source_sample(
        travel.metric(),
        from_end,
        &if from_end { angle.neg() } else { angle },
    )?
    else {
        return Ok(None);
    };
    if !original
        .speed_per_axis
        .try_cmp(&ExactRational::zero())?
        .is_gt()
    {
        return Err(unresolved());
    }
    let normal = travel.normal_sample(original.point, radius, original.tangent, side)?;
    // Both curvature and reduced length use the selected UNIT axis. Keep
    // their product wide, including severe flattening and tiny travel.
    let rate = ExactRational::from_f64(normal.scale)
        .try_subtract(
            &original
                .curvature_times_axis
                .try_product(&ExactRational::from_dyadic(normal.reduced_length))?
                .try_product(&ExactRational::from_f64(side))?,
        )?
        .try_product(&original.speed_per_axis)?;
    Ok(Some(NormalSample {
        point: normal.point,
        tangent: normal.tangent,
        rate,
        speed: original.speed_per_axis,
    }))
}

/// Follow the same local root from a small Euclidean initial neighborhood.
///
/// Radius bisection and damped corrections stop on representational plateaus,
/// not a public iteration cap or a substituted carried crosspoint.
pub(super) fn inside(
    sources: [&impl ContinuationSource; 2],
    travel: &GeographicTravel<'_>,
    radius: DiskRadius,
    side: f64,
    tangents: [[f64; 2]; 2],
    tolerance: f64,
) -> Result<InsideContact> {
    let family = Family {
        sources,
        travel,
        side,
    };
    let [sine, cosine] = half_turn(tangents[0], tangents[1])?;
    let ratio = sine.quotient_radius(cosine)?;
    let zero = ExactDyadic::zero();
    let [Some(first), Some(last)] = [
        family.sources[0].source_sample(travel.metric(), true, &zero)?,
        family.sources[1].source_sample(travel.metric(), false, &zero)?,
    ] else {
        return Err(unresolved());
    };
    let original = [first, last];
    let seed = |radius: DiskRadius| -> Result<[DiskRadius; 2]> {
        let distance = radius.product_radius(ratio)?;
        Ok([
            DiskRadius::from_rational_magnitude(
                &ExactRational::from_dyadic(distance.temporary_dyadic())
                    .try_quotient(&original[0].speed_per_axis)?,
            )?,
            DiskRadius::from_rational_magnitude(
                &ExactRational::from_dyadic(distance.temporary_dyadic())
                    .try_quotient(&original[1].speed_per_axis)?,
            )?,
        ])
    };
    let euclidean_neighborhood = DiskRadius::from_parts(1.0 / 16.0, 0)?;
    // A small turn can give a small foot phase at a large normal distance.
    // The initial germ also needs small travel relative to surface curvature.
    let euclidean_travel = DiskRadius::from_parts(
        crate::crs::normal_radius_lower_bound(&travel.metric().geodesic).ok_or_else(unresolved)?,
        0,
    )?
    .product(1.0 / 16.0)?;
    let mut current = radius;
    let mut initial = seed(current)?;
    loop {
        let mut curvature_small = true;
        for source in &original {
            let value = source
                .curvature_times_axis
                .try_product(&ExactRational::from_dyadic(current.temporary_dyadic()))?;
            curvature_small &= DiskRadius::from_rational_magnitude(&value)?
                .compare(euclidean_neighborhood)
                .is_lt();
        }
        if current.compare(euclidean_travel).is_lt()
            && initial
                .iter()
                .all(|&phase| phase.compare(euclidean_neighborhood).is_lt())
            && curvature_small
        {
            if let Some(mut root) = family.correct(current, initial, tolerance)? {
                while current.compare(radius).is_lt() {
                    let doubled = current.product(2.0)?;
                    let mut next = if doubled.compare(radius).is_gt() {
                        radius
                    } else {
                        doubled
                    };
                    loop {
                        let factor = next.ratio(current);
                        let predicted = [
                            root.contact.trims[0].product(factor)?,
                            root.contact.trims[1].product(factor)?,
                        ];
                        if let Some(corrected) = family.correct(next, predicted, tolerance)?
                            && corrected.orientation == root.orientation
                            && near_prediction(
                                corrected.contact.trims,
                                predicted,
                                root.contact.trims,
                            )?
                        {
                            root = corrected;
                            current = next;
                            break;
                        }
                        let middle = midpoint(current, next)?;
                        if middle == current || middle == next {
                            return Err(unresolved());
                        }
                        next = middle;
                    }
                }
                return Ok(root.contact);
            }
            return Err(unresolved());
        }
        let next = current.product(0.5)?;
        if next == current {
            return Err(unresolved());
        }
        current = next;
        initial = seed(current)?;
    }
}

fn cross(first: [f64; 2], last: [f64; 2]) -> Result<ExactDyadic> {
    cross_retained(&first.map(ExactDyadic::from_f64), last)
}

fn cross_retained(first: &[ExactDyadic; 2], last: [f64; 2]) -> Result<ExactDyadic> {
    first[0]
        .try_product(&ExactDyadic::from_f64(last[1]))?
        .try_subtract(first[1].try_product(&ExactDyadic::from_f64(last[0]))?)
}

/// Apply a damped correction within the admitted original angular continuation.
pub(super) fn advance(
    phase: DiskRadius,
    correction: &ExactRational,
    fraction: f64,
) -> Result<Option<DiskRadius>> {
    let value = ExactRational::from_dyadic(phase.temporary_dyadic())
        .try_add(&correction.try_product(&ExactRational::from_f64(fraction))?)?;
    if value.try_cmp(&ExactRational::zero())?.is_lt()
        || value
            .try_cmp(&ExactRational::from_f64(std::f64::consts::FRAC_PI_2))?
            .is_gt()
    {
        return Ok(None);
    }
    DiskRadius::from_rational_magnitude(&value).map(Some)
}

fn source_reach(
    radius: DiskRadius,
    phases: [DiskRadius; 2],
    samples: &[NormalSample; 2],
) -> Result<DiskRadius> {
    let mut reach = radius;
    for (phase, sample) in phases.into_iter().zip(samples) {
        let length = DiskRadius::from_rational_magnitude(
            &sample
                .speed
                .try_product(&ExactRational::from_dyadic(phase.temporary_dyadic()))?,
        )?;
        if length.compare(reach).is_gt() {
            reach = length;
        }
    }
    Ok(reach)
}

/// Round a radial-continuation midpoint without narrowing its retained exponent.
pub(super) fn midpoint(first: DiskRadius, last: DiskRadius) -> Result<DiskRadius> {
    DiskRadius::from_dyadic_magnitude(
        first
            .temporary_dyadic()
            .try_add(last.temporary_dyadic())?
            .try_product(&ExactDyadic::from_f64(0.5))?,
    )
}

fn near_prediction(
    phases: [DiskRadius; 2],
    predicted: [DiskRadius; 2],
    previous: [DiskRadius; 2],
) -> Result<bool> {
    for ((phase, predicted), previous) in phases.into_iter().zip(predicted).zip(previous) {
        let change = phase
            .temporary_dyadic()
            .try_subtract(predicted.temporary_dyadic())?
            .abs();
        if change.cmp(&previous.temporary_dyadic()).is_gt() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn unresolved() -> crate::error::Error {
    GeometryErrorKind::message(
        "offset_curve: local normal inside contact is unresolved at working precision",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space::GeometryModel;

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn actual_normal_phase_derivative_includes_signed_source_curvature() {
        let model = crate::crs::metric_model(Some("+proj=longlat +a=1 +rf=50 +type=crs")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model)
            .unwrap()
            .unit_surface();
        let source = NormalDistanceCurve::new(metric.frame, [
            Point::new_raw_xy(-30.0, 20.0),
            Point::new_raw_xy(30.0, 50.0),
        ])
        .unwrap()
        .unwrap();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let family = Family {
            sources: [&source, &source],
            travel: &travel,
            side: 1.0,
        };
        let radius = DiskRadius::from_parts(0.1, 0).unwrap();
        let phase = 0.1;
        let step = 2.0_f64.powi(-20);
        let sample = family
            .sample(true, DiskRadius::from_parts(phase, 0).unwrap(), radius)
            .unwrap()
            .unwrap();
        let before = family
            .sample(
                true,
                DiskRadius::from_parts(phase - step, 0).unwrap(),
                radius,
            )
            .unwrap()
            .unwrap();
        let after = family
            .sample(
                true,
                DiskRadius::from_parts(phase + step, 0).unwrap(),
                radius,
            )
            .unwrap()
            .unwrap();
        let (distance, ..) = travel.inverse_unit(before.point, after.point).unwrap();
        let measured = distance / (2.0 * step);
        let rate = sample.rate.round().unwrap();
        assert!((measured - rate.abs()).abs() < measured * 1e-7);
        let original = source
            .sample_continuation(&metric, true, &ExactDyadic::from_f64(-phase))
            .unwrap();
        let direct = travel
            .normal_sample(original.sample.point, radius, original.tangent, 1.0)
            .unwrap();
        assert!((rate - original.speed_per_axis * direct.scale).abs() > 1e-5);
        let (_, heading, _) = travel.inverse_unit(sample.point, after.point).unwrap();
        let (east, north) = crate::crs::sincos_degrees(heading, 0.0);
        // Increasing incoming trim moves opposite the original forward tangent.
        assert!(sample.tangent[0] * east + sample.tangent[1] * north < -1.0 + 1e-7);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn chart_continuation_keeps_the_issuing_retained_branch() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let edge = Edge::new(
            [
                Point::new_raw_xy(170.0, 10.0),
                Point::new_raw_xy(-170.0, 20.0),
            ],
            crate::geometry::TopologyDomain::Chart(frame),
            frame,
        )
        .unwrap();
        let provider = ContinuedCurve::for_source(&edge).unwrap().unwrap();
        let phase = provider
            .phase_extent()
            .try_product(&ExactDyadic::from_f64(0.25))
            .unwrap();
        let sample = provider
            .source_sample(&metric, true, &phase)
            .unwrap()
            .unwrap();
        assert!((sample.point.x + 165.0).abs() < 1e-12);
        assert!((sample.point.y - 22.5).abs() < 1e-12);
        assert!(sample.tangent[0] > 0.8 && sample.tangent[1] > 0.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_inside_contact_uses_actual_normal_curves() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let before = [Point::new_raw_xy(-10.0, 0.0), Point::new_raw_xy(0.0, 0.0)];
        let after = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 10.0)];
        let curves = [&before, &after].map(|source| {
            LiteralContinuationCurve::new(crate::geographic::PlanarGeographicPath::from_admitted(
                frame, source,
            ))
            .unwrap()
            .unwrap()
        });
        let travel = GeographicTravel::new(&metric, GeometryModel::Planar, "offset_curve");
        let radius = 0.1_f64;
        let contact = inside(
            [&curves[0], &curves[1]],
            &travel,
            DiskRadius::from_parts(radius, 0).unwrap(),
            1.0,
            [[1.0, 0.0], [0.0, 1.0]],
            0.0,
        )
        .unwrap();
        // Intersect the actual unit-sphere normal loci: phi=r and
        // cos(phi)*sin(lambda)=-sin(r), rather than a carried template corner.
        assert!((contact.point.y - radius.to_degrees()).abs() < 1e-11);
        assert!((contact.point.x + radius.tan().asin().to_degrees()).abs() < 1e-11);
    }

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn literal_normal_jacobi_composition_keeps_sub_binary64_source_speed() {
        let frame = crate::geographic::GeographicFrame::try_new(
            crate::geographic::AngularFactor::try_new("longitude", 1e16).unwrap(),
            crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 180.0)
                .unwrap(),
            0.0,
        )
        .unwrap();
        let source = [
            Point::new_raw_xy(-1e308, frame.pole().next_down()),
            Point::new_raw_xy(1.0, frame.pole()),
        ];
        let curve = LiteralContinuationCurve::new(
            crate::geographic::PlanarGeographicPath::from_admitted(frame, &source),
        )
        .unwrap()
        .unwrap();
        let metric =
            crate::crs::GeodesicMetric::from_retained("OGC:CRS84", frame, 1e308, 0.0, None)
                .unwrap()
                .unit_surface();
        let travel = GeographicTravel::new(&metric, GeometryModel::Spherical, "offset_curve");
        let radius = 0.01_f64;
        let sample = normal_sample(
            &curve,
            &travel,
            true,
            1.0,
            DiskRadius::from_parts(0.5, 0).unwrap(),
            DiskRadius::from_parts(radius, 0).unwrap(),
        )
        .unwrap()
        .unwrap();
        assert!(!sample.speed.is_zero());
        assert_eq!(sample.speed.round().unwrap(), 0.0);
        // At half a phase before the pole E/N=1/2. On the unit sphere,
        // kg*speed=(2+1/4)/(1+1/4)=1.8; the vanishing speed term cancels
        // before narrowing, leaving -1.8*sin(r) in the normal phase rate.
        assert!((sample.rate.round().unwrap() + 1.8 * radius.sin()).abs() < 1e-12);
    }
}
