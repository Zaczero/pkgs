//! Complete source-coordinate covers on the retained original angular sampler.
//!
//! Interval extent, evaluator displacement and coordinate publication remain
//! separate. The same local/nonlocal models serve sampling and whole intervals;
//! a midpoint's individual error never stands in for an interval-wide bound.

use super::{
    GeographicFrame, Latitude, NormalArc, OriginalSphericalAngle, SourceAngles, latitude_sincos,
    local_sample_error, remainder,
};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{Bounds, ExactDyadic, ExactRational, Point};

/// Native-working allowance shared by nonlocal normal-direction publications.
///
/// It covers angular evaluation before final native-coordinate rounding. Source
/// basis/conditioning displacement and native affine arithmetic are separate.
pub(crate) const NONLOCAL_EVALUATION_ANGLE: f64 = 128.0 * f64::EPSILON;

/// Angular evaluation and homogeneous nomination allowance on the original
/// carrier sampler, before the actual native angular units are rounded.
pub(crate) const ORIGINAL_CARRIER_EVALUATION_ANGLE: f64 =
    NONLOCAL_EVALUATION_ANGLE + 8.0 * f64::EPSILON;

impl NormalArc {
    /// Cover every emitted source sample in an outward native parameter interval.
    ///
    /// `frame` and `source` are the unchanged pair which constructed this arc.
    /// The cap covers the whole represented basis, all conditioning branches and
    /// literal endpoint spellings. It supplies no target/domain or field proof.
    pub(crate) fn source_coordinate_cover(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: Interval,
    ) -> Result<Option<Vec<Bounds>>> {
        let center = parameter.lower().midpoint(parameter.upper());
        let width = Interval::exact(center)
            .sub(Interval::exact(parameter.lower()))
            .max(Interval::exact(parameter.upper()).sub(Interval::exact(center)));
        let Some(speed) = self.source_direction_speed()? else {
            return Ok(None);
        };
        let sample = self.source_sample(frame, source, &ExactDyadic::from_f64(center))?;
        let extent = ExactRational::from_dyadic(self.angle.clone())
            .try_product(&ExactRational::from_f64(width.upper()))?
            .try_product(&ExactRational::from_f64(speed))?;
        let radius = extent
            .try_add(&sample.error_angle()?)?
            .try_add(&self.uniform_source_error(frame, source, parameter)?)?;
        let covers = if frame.longitude().unit().recognized_period().is_none() {
            let refs = [
                ExactRational::from_f64(source[0].x),
                ExactRational::from_f64(source[1].x),
                ExactRational::from_f64(source[0].x)
                    .try_midpoint(&ExactRational::from_f64(source[1].x))?,
                ExactRational::zero(),
            ];
            held_factor_cap_cover(frame, sample.point, &radius, &refs)?
        } else {
            native_cap_cover(frame, sample.point, &radius)?
        };
        let Some(mut bounds) = covers else {
            return Ok(None);
        };
        for (end, point) in source.into_iter().enumerate() {
            if if end == 0 {
                parameter.lower() == 0.0
            } else {
                matches!(parameter.upper(), 1.0)
            } {
                bounds.push(Bounds::new_raw(point.x, point.y, point.x, point.y));
            }
        }
        Ok(Some(bounds))
    }

    /// Normalized direction speed per retained basis radian.
    ///
    /// The Gram bounds include represented nonorthogonality: every rotation's
    /// squared norm is at least min(M²,T²)-|M·T|, and the unnormalized derivative
    /// has squared norm at most max(M²,T²)+|M·T|.
    pub(super) fn source_direction_speed(&self) -> Result<Option<f64>> {
        let dot = |a: [f64; 3], b: [f64; 3]| {
            a.into_iter()
                .zip(b)
                .try_fold(ExactRational::zero(), |sum, (a, b)| {
                    sum.try_add(
                        &ExactRational::from_f64(a).try_product(&ExactRational::from_f64(b))?,
                    )
                })
        };
        let first = dot(self.midpoint, self.midpoint)?;
        let second = dot(self.tangent, self.tangent)?;
        let cross = dot(self.midpoint, self.tangent)?;
        let (numerator, denominator) = cross.components();
        let cross = ExactRational::new(numerator.clone().abs(), denominator.clone())?;
        let (lower, upper) = if first.try_cmp(&second)?.is_le() {
            (first, second)
        } else {
            (second, first)
        };
        let lower = lower.try_subtract(&cross)?;
        if !lower.try_cmp(&ExactRational::zero())?.is_gt() {
            return Ok(None);
        }
        let ratio = upper
            .try_add(&cross)?
            .try_quotient(&lower)?
            .outward_bounds()?;
        let speed = Interval::from_bounds(ratio.0, ratio.1).sqrt().upper();
        Ok(speed.is_finite().then_some(speed))
    }

    /// Shared nonlocal evaluation allowance and longitude-publication weight.
    ///
    /// Short nonlocal footprints are polar caps. Their homogeneous horizontal
    /// arithmetic scales with the cap, including cancellation near the pole.
    /// This is the existing native-working model, not an ideal libm certificate.
    pub(super) fn nonlocal_source_error(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
    ) -> Result<(ExactRational, ExactRational)> {
        let (evaluation, longitude) = if self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_le()
        {
            let mut horizontal = ExactDyadic::zero();
            for point in source {
                let latitude = ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get());
                let [_, cosine] = latitude_sincos(frame, &latitude)?;
                if cosine.cmp_magnitude(&horizontal).is_gt() {
                    horizontal = cosine.abs();
                }
            }
            let scale = ExactRational::from_dyadic(horizontal);
            let weight = scale.try_product(&ExactRational::from_f64(4.0))?;
            let weight = if weight.try_cmp(&ExactRational::one())?.is_lt() {
                weight
            } else {
                ExactRational::one()
            };
            (scale, weight)
        } else {
            (ExactRational::one(), ExactRational::one())
        };
        Ok((
            evaluation.try_product(&ExactRational::from_f64(NONLOCAL_EVALUATION_ANGLE))?,
            longitude,
        ))
    }

    /// Uniform source evaluator/publication displacement over all admitted branches.
    fn uniform_source_error(
        &self,
        frame: GeographicFrame,
        source: [Point; 2],
        parameter: Interval,
    ) -> Result<ExactRational> {
        if let Some(local) = self.local_error_bound(frame, source)? {
            return Ok(local);
        }
        let (mut evaluation, longitude_weight) = self.nonlocal_source_error(frame, source)?;
        let angle = ExactRational::from_dyadic(self.angle.clone());
        let small = ExactRational::from_f64(f64::EPSILON.sqrt());
        // A long arc can still enter either endpoint's local-tail evaluator.
        // Intersect the COMPLETE tail interval with its actual footprint limits,
        // then maximize that same model there; sampling the interval center
        // would miss this transition.
        if self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_gt()
        {
            for (from_end, point) in source.into_iter().enumerate() {
                let relative = if from_end == 0 {
                    Interval::from_bounds(parameter.lower(), parameter.upper().min(0.5))
                } else {
                    Interval::exact(1.0).sub(Interval::from_bounds(
                        parameter.lower().max(0.5),
                        parameter.upper(),
                    ))
                };
                if relative.lower() > relative.upper() {
                    continue;
                }
                let [_, cosine] = latitude_sincos(
                    frame,
                    &ExactDyadic::from_f64(Latitude::from_admitted(frame, point.y).get()),
                )?;
                let cosine = cosine.abs();
                if cosine.is_zero() {
                    continue;
                }
                let cap = ExactRational::from_dyadic(cosine.clone())
                    .try_product(&ExactRational::from_f64(1.0 / 16.0))?;
                let cap = if cap.try_cmp(&small)?.is_lt() {
                    cap
                } else {
                    small.clone()
                };
                let first =
                    angle.try_product(&ExactRational::from_f64(relative.lower().max(0.0)))?;
                if first.try_cmp(&cap)?.is_gt() {
                    continue;
                }
                let last =
                    angle.try_product(&ExactRational::from_f64(relative.upper().min(1.0)))?;
                let last = if last.try_cmp(&cap)?.is_lt() {
                    last
                } else {
                    cap
                };
                let error = local_sample_error(&last, &cosine)?;
                let error = if frame.longitude().unit().recognized_period().is_none() {
                    let native_delta = last
                        .try_quotient(&ExactRational::from_dyadic(cosine.clone()))?
                        .try_quotient(&ExactRational::from_f64(
                            frame.longitude().radians_per_unit(),
                        ))?;
                    let magnitude =
                        (point.x.abs() + native_delta.outward_bounds()?.1).min(f64::MAX);
                    let longitude = half_spacing(magnitude)?
                        .try_product(&ExactRational::from_f64(
                            frame.longitude().radians_per_unit(),
                        ))?
                        .try_product(&super::local_longitude_scale(&cosine)?)?;
                    let native_delta = last.try_quotient(&ExactRational::from_f64(
                        frame.latitude_radians_per_unit(),
                    ))?;
                    let magnitude =
                        (point.y.abs() + native_delta.outward_bounds()?.1).min(f64::MAX);
                    let latitude = half_spacing(magnitude)?
                        .try_product(&ExactRational::from_f64(frame.latitude_radians_per_unit()))?;
                    let spacing = longitude.try_add(&latitude)?;
                    let displacement = last.try_product(&ExactRational::from_f64(2.0))?;
                    error.try_add(&if spacing.try_cmp(&displacement)?.is_le() {
                        spacing
                    } else {
                        displacement
                    })?
                } else {
                    error
                };
                if error.try_cmp(&evaluation)?.is_gt() {
                    evaluation = error;
                }
            }
        }
        // Every interior publication is canonical in these native angular
        // ranges. Half the largest spacing bounds nearest coordinate rounding;
        // the evaluator allowance above owns its prior arithmetic. Literal
        // endpoint aliases are included separately by source_coordinate_cover.
        let longitude_magnitude = if frame.longitude().unit().recognized_period().is_some() {
            frame.longitude().half_period()
        } else {
            let middle = source[0].x.midpoint(source[1].x).abs();
            (middle + frame.longitude().half_period()).min(f64::MAX)
        };
        let polar_cap = if self
            .angle
            .cmp(&ExactDyadic::from_f64(f64::EPSILON.sqrt()))
            .is_le()
        {
            longitude_weight.clone()
        } else {
            ExactRational::from_f64(4.0)
        };
        for (axis, magnitude, unit, weight) in [
            (
                0,
                longitude_magnitude,
                frame.longitude().radians_per_unit(),
                longitude_weight,
            ),
            (
                1,
                frame.pole().abs(),
                frame.latitude_radians_per_unit(),
                ExactRational::one(),
            ),
        ] {
            let mut spacing = half_spacing(magnitude)?
                .try_product(&ExactRational::from_f64(unit))?
                .try_product(&weight)?;
            if axis == 1 && frame.latitude_unit().recognized_period().is_none() {
                let raw_pole = OriginalSphericalAngle::native_exact(
                    frame.latitude_unit(),
                    &ExactRational::from_f64(frame.pole()),
                )?;
                spacing =
                    spacing.try_add(&super::angular_magnitude_bound(&raw_pole.try_subtract(
                        &OriginalSphericalAngle::from_quarters(ExactRational::one()),
                    )?)?)?;
                if spacing.try_cmp(&polar_cap)?.is_gt() {
                    spacing = polar_cap.clone();
                }
            }
            evaluation = evaluation.try_add(&spacing)?;
        }
        Ok(evaluation)
    }
}

/// Complete shrinking cover of one admitted native affine-ray interval.
///
/// `center` is the SAME native sampler's published midpoint; `rays` are its
/// immutable represented endpoint directions. Exact affine component extrema
/// and the actual convex-interpolation arithmetic bound every intermediate
/// direction. Angular publication uses the common nonlocal working convention,
/// independently of original angular/ordinate parameterization.
pub(crate) fn native_ray_coordinate_cover(
    frame: GeographicFrame,
    rays: [[f64; 3]; 2],
    parameter: Interval,
    center: Point,
) -> Result<Option<Vec<Bounds>>> {
    let middle = parameter.lower().midpoint(parameter.upper());
    let mut components = [Interval::exact(0.0); 3];
    let mut central = [0.0; 3];
    let [first_ray, last_ray] = rays;
    for ((a, b), (component, midpoint)) in first_ray
        .into_iter()
        .zip(last_ray)
        .zip(components.iter_mut().zip(&mut central))
    {
        *midpoint = crate::geometry::interpolate_f64(a, b, middle);
        if crate::geometry::same_topological_coordinate(a, b) {
            *component = Interval::exact(a);
            continue;
        }
        let start = ExactRational::from_f64(a);
        let delta = ExactRational::from_f64(b).try_subtract(&start)?;
        let at =
            |parameter| start.try_add(&delta.try_product(&ExactRational::from_f64(parameter))?);
        let first = at(parameter.lower())?;
        let last = at(parameter.upper())?;
        let (lower, upper) = if first.try_cmp(&last)?.is_le() {
            (first, last)
        } else {
            (last, first)
        };
        // The native convex form performs one complement, two products and one
        // sum. Their absolute rounding allowances follow the actual lane ranges,
        // including subnormals; no relative error is assigned to a cancellation.
        let error = half_spacing(1.0)?
            .try_product(&ExactRational::from_f64(a.abs()))?
            .try_add(&half_spacing(a.abs())?)?
            .try_add(&half_spacing(b.abs())?)?
            .try_add(&half_spacing((a.abs() + b.abs()).next_up())?)?;
        let lower = lower.try_subtract(&error)?.outward_bounds()?.0;
        let upper = upper.try_add(&error)?.outward_bounds()?.1;
        *component = Interval::from_bounds(lower, upper);
    }
    component_box_cover(frame, components, central, center, 0.0)
}

fn component_box_cover(
    frame: GeographicFrame,
    components: [Interval; 3],
    central: [f64; 3],
    center: Point,
    nomination_angle: f64,
) -> Result<Option<Vec<Bounds>>> {
    let norm = components
        .iter()
        .map(|component| {
            if component.contains_zero() {
                0.0
            } else {
                component.lower().abs().min(component.upper().abs())
            }
        })
        .fold(0.0_f64, f64::max);
    if norm <= 0.0 {
        if !frame.spherical_axes_are_conventional() {
            return native_cap_cover(frame, center, &ExactRational::from_f64(4.0));
        }
        return Ok(Some(vec![Bounds::new_raw(
            -frame.longitude().half_period(),
            -frame.pole().abs(),
            frame.longitude().half_period(),
            frame.pole().abs(),
        )]));
    }
    let mut displacement = Interval::exact(0.0);
    for (component, central) in components.into_iter().zip(central) {
        displacement = displacement.add(Interval::exact(
            component.sub(Interval::exact(central)).abs_upper(),
        ));
    }
    // Along a straight path within this component box the norm stays >=norm.
    // Integrating normalized direction speed therefore bounds the entire cap,
    // including interpolation roundoff. Each angular publication has its own
    // allowance: the actual center and every covered evaluation.
    let extent = displacement.div(Interval::exact(norm)).upper();
    if !extent.is_finite() {
        return Ok(None);
    }
    let mut radius = ExactRational::from_f64(extent);
    let mut publication = ExactRational::from_f64(NONLOCAL_EVALUATION_ANGLE);
    for (magnitude, unit) in [
        (
            frame.longitude().half_period(),
            frame.longitude().radians_per_unit(),
        ),
        (frame.pole().abs(), frame.latitude_radians_per_unit()),
    ] {
        publication = publication
            .try_add(&half_spacing(magnitude)?.try_product(&ExactRational::from_f64(unit))?)?;
    }
    radius = radius
        .try_add(&publication.try_product(&ExactRational::from_f64(2.0))?)?
        .try_add(&ExactRational::from_f64(nomination_angle))?;
    native_cap_cover(frame, center, &radius)
}

/// Enclose an original carrier with interval-valued homogeneous endpoints.
/// The endpoints use a single common scale. The actual sample uses the
/// original fixed-grid nomination, then the shared angular decoder.
pub(crate) fn original_carrier_coordinate_cover(
    frame: GeographicFrame,
    endpoints: [[Interval; 3]; 2],
    parameter: Interval,
) -> Result<Option<Vec<Bounds>>> {
    let [start, end] = endpoints;
    let blend = |t: f64| {
        let t = Interval::exact(t);
        let s = Interval::exact(1.0).sub(t);
        let mut components = start;
        for (first, last) in components.iter_mut().zip(end) {
            *first = first.mul(s).add(last.mul(t));
        }
        components
    };
    // The affine carrier between the parameter endpoints lies in their
    // positive cone. Normalize each enclosed endpoint independently before
    // taking its component hull: their homogeneous scales can differ greatly
    // even when their directions are close. This changes neither the cone nor
    // the sampler's projective clock.
    let normalize = |components: [Interval; 3]| {
        let scale = components
            .iter()
            .map(|component| component.abs_upper())
            .fold(0.0_f64, f64::max);
        (scale > 0.0 && scale.is_finite())
            .then(|| components.map(|component| component.div(Interval::exact(scale))))
    };
    let [Some(first), Some(last)] = [parameter.lower(), parameter.upper()]
        .map(blend)
        .map(normalize)
    else {
        return Ok(None);
    };
    let mut components = first;
    for (first, last) in components.iter_mut().zip(last) {
        *first = Interval::from_bounds(
            first.lower().min(last.lower()),
            first.upper().max(last.upper()),
        );
    }
    let central = components.map(|range| range.lower().midpoint(range.upper()));
    if central.into_iter().all(|component| component == 0.0) {
        return Ok(None);
    }
    let center = frame.point_from_spherical_direction(central)?;
    // The fixed-grid nominee's component errors are at most 2^-60 of
    // its largest midpoint component. The following largest-component
    // rescaling then rounds to binary64. Allow both changes in the
    // decoded direction, in radians, on the max-normalized cube.
    component_box_cover(frame, components, central, center, 8.0 * f64::EPSILON)
}

/// Largest nearest-rounding residual below a finite nonnegative magnitude.
fn half_spacing(magnitude: f64) -> Result<ExactRational> {
    let gap = if magnitude.next_up().is_finite() {
        ExactRational::from_f64(magnitude.next_up())
            .try_subtract(&ExactRational::from_f64(magnitude))?
    } else {
        ExactRational::from_f64(magnitude)
            .try_subtract(&ExactRational::from_f64(magnitude.next_down()))?
    };
    gap.try_product(&ExactRational::from_f64(0.5))
}

/// Cover a complete normal-sphere cap in the actual native angular frame.
///
/// Away from a pole, longitude's derivative is at most the reciprocal horizontal
/// norm. The lower bound sin(d)>=d-d³/6 is used only on d in [0,1]. A cap reaching
/// a pole retains the whole longitude range. Seam lifts remain separate boxes.
/// The center uses the original sampler's exact periodic reduction and admitted
/// latitude; callers retain literal endpoint spellings as separate boxes.
pub(crate) fn native_cap_cover(
    frame: GeographicFrame,
    center: Point,
    radius: &ExactRational,
) -> Result<Option<Vec<Bounds>>> {
    if !frame.spherical_axes_are_conventional() {
        return held_factor_cap_cover(frame, center, radius, &[
            ExactRational::zero(),
            ExactRational::from_f64(center.x),
        ]);
    }
    let radians = radius.outward_bounds()?.1;
    if !radians.is_finite() {
        return Ok(None);
    }
    let radius = Interval::exact(radians);
    let latitude_delta = radius.div(Interval::exact(frame.latitude_radians_per_unit()));
    let latitude = Interval::exact(Latitude::from_admitted(frame, center.y).get()).add(
        Interval::from_bounds(-latitude_delta.upper(), latitude_delta.upper()),
    );
    let pole = frame.pole().abs();
    let latitude = Interval::from_bounds(latitude.lower().max(-pole), latitude.upper().min(pole));
    let remaining = Interval::exact(pole).sub(Interval::exact(latitude.abs_upper()));
    let half = frame.longitude().half_period();
    let longitudes = if remaining.lower() <= 0.0 {
        vec![[-half, half]]
    } else {
        let d = remaining.mul(Interval::exact(frame.latitude_radians_per_unit()));
        let d = Interval::exact(d.lower().clamp(0.0, 1.0));
        let horizontal = d.mul(Interval::exact(1.0).sub(d.mul(d).div(Interval::exact(6.0))));
        let delta = radius
            .div(horizontal)
            .div(Interval::exact(frame.longitude().radians_per_unit()))
            .upper();
        if !delta.is_finite() || delta >= half {
            vec![[-half, half]]
        } else {
            // A midpoint can be a literal endpoint (including after scalar
            // underflow). Reduce before seam splitting, retaining outward
            // bounds of the exact remainder rather than rounding its center.
            let canonical = ExactRational::from_dyadic(remainder(
                ExactDyadic::from_f64(center.x),
                frame.longitude(),
            )?)
            .outward_bounds()?;
            let longitude = Interval::from_bounds(canonical.0, canonical.1)
                .add(Interval::from_bounds(-delta, delta));
            let period = Interval::exact(frame.longitude().period());
            if longitude.lower() < -half {
                vec![[-half, longitude.upper().min(half)], [
                    Interval::exact(longitude.lower())
                        .add(period)
                        .lower()
                        .max(-half),
                    half,
                ]]
            } else if longitude.upper() > half {
                vec![[longitude.lower().max(-half), half], [
                    -half,
                    Interval::exact(longitude.upper())
                        .sub(period)
                        .upper()
                        .min(half),
                ]]
            } else {
                vec![[longitude.lower(), longitude.upper()]]
            }
        }
    };
    Ok(Some(
        longitudes
            .into_iter()
            .map(|[lower, upper]| Bounds::new_raw(lower, latitude.lower(), upper, latitude.upper()))
            .collect(),
    ))
}

/// Complete cap boxes in the actual sampler's finitely many native longitude sheets.
///
/// No rounded native period identifies two directions here. Each sheet is a
/// genuine sampler reference plus/minus a mathematical half turn. Pole labels
/// are included independently of the linear held-factor latitude inverse.
fn held_factor_cap_cover(
    frame: GeographicFrame,
    center: Point,
    radius: &ExactRational,
    references: &[ExactRational],
) -> Result<Option<Vec<Bounds>>> {
    let context = SourceAngles::new()?;
    let q = OriginalSphericalAngle::from_quarters(ExactRational::one());
    let [pole_lower, pole_upper] = context.bounds(&q)?;
    let raw_lat = Latitude::from_admitted(frame, center.y).get();
    let latitude =
        OriginalSphericalAngle::latitude_native(frame, &ExactRational::from_f64(raw_lat))?;
    let [lo, hi] = context.bounds(&latitude)?;
    let lo = lo.try_subtract(radius)?;
    let hi = hi.try_add(radius)?;
    let negative_pole = ExactRational::zero().try_subtract(&pole_upper)?;
    let low = if lo.try_cmp(&negative_pole)?.is_lt() {
        negative_pole
    } else {
        lo
    };
    let high = if hi.try_cmp(&pole_upper)?.is_gt() {
        pole_upper
    } else {
        hi
    };
    let unit = ExactRational::from_f64(frame.latitude_radians_per_unit());
    let mut lat = [
        emitted_coordinate_bound(&low.try_quotient(&unit)?)?,
        emitted_coordinate_bound(&high.try_quotient(&unit)?)?,
    ];
    let reaches_south = low
        .try_cmp(&ExactRational::zero().try_subtract(&pole_lower)?)?
        .is_le();
    let reaches_north = high.try_cmp(&pole_lower)?.is_ge();
    if reaches_south {
        lat[0] = lat[0].min(-frame.pole().next_up());
    }
    if reaches_north {
        lat[1] = lat[1].max(frame.pole().next_up());
    }
    // Conventional axes retain their exact quarter offset rather than divide
    // a mathematical quarter by a rounded radians-per-unit factor.
    if frame.latitude_unit().recognized_period().is_some() {
        let delta = radius.try_quotient(&unit)?;
        lat = [
            emitted_coordinate_bound(&ExactRational::from_f64(raw_lat).try_subtract(&delta)?)?
                .max(-frame.pole().next_up()),
            emitted_coordinate_bound(&ExactRational::from_f64(raw_lat).try_add(&delta)?)?
                .min(frame.pole().next_up()),
        ];
    }
    let absolute = |v: &ExactRational| {
        let (n, d) = v.components();
        ExactRational::new(n.clone().abs(), d.clone())
    };
    let (a, b) = (absolute(&low)?, absolute(&high)?);
    let magnitude = if a.try_cmp(&b)?.is_ge() { a } else { b };
    let remaining = pole_lower.try_subtract(&magnitude)?;
    let longitude_unit = ExactRational::from_f64(frame.longitude().radians_per_unit());
    let half_angle = OriginalSphericalAngle::from_quarters(ExactRational::from_f64(2.0));
    let half = if let Some(period) = frame.longitude().unit().recognized_period() {
        ExactRational::from_f64(period * 0.5)
    } else {
        context.bounds(&half_angle)?[1].try_quotient(&longitude_unit)?
    };
    let delta = if remaining.sign() == ExactSign::Positive {
        let d = if remaining.try_cmp(&ExactRational::one())?.is_gt() {
            ExactRational::one()
        } else {
            remaining
        };
        let horizontal = d.try_product(
            &ExactRational::one().try_subtract(
                &d.try_product(&d)?
                    .try_quotient(&ExactRational::from_f64(6.0))?,
            )?,
        )?;
        let delta = radius
            .try_quotient(&horizontal)?
            .try_quotient(&longitude_unit)?;
        (delta.try_cmp(&half)?.is_lt()).then_some(delta)
    } else {
        None
    };
    let mut boxes = Vec::with_capacity(references.len().wrapping_mul(3));
    for reference in references {
        let band = [reference.try_subtract(&half)?, reference.try_add(&half)?];
        if let Some(delta) = &delta {
            let relative = OriginalSphericalAngle::native_exact(
                frame.longitude().unit(),
                &ExactRational::from_f64(center.x).try_subtract(reference)?,
            )?;
            let Some(relative) = relative.minor_lift(&context)? else {
                return Ok(None);
            };
            for shift in [-4.0, 0.0, 4.0] {
                let angle = relative.try_add(&OriginalSphericalAngle::from_quarters(
                    ExactRational::from_f64(shift),
                ))?;
                let native = if let Some(period) = frame.longitude().unit().recognized_period() {
                    let value = angle
                        .components()
                        .0
                        .try_product(&ExactRational::from_f64(period * 0.25))?;
                    [value.clone(), value]
                } else {
                    let bounds = context.bounds(&angle)?;
                    [
                        bounds[0].try_quotient(&longitude_unit)?,
                        bounds[1].try_quotient(&longitude_unit)?,
                    ]
                };
                let low = reference.try_add(&native[0])?.try_subtract(delta)?;
                let high = reference.try_add(&native[1])?.try_add(delta)?;
                let low = if low.try_cmp(&band[0])?.is_lt() {
                    band[0].clone()
                } else {
                    low
                };
                let high = if high.try_cmp(&band[1])?.is_gt() {
                    band[1].clone()
                } else {
                    high
                };
                if low.try_cmp(&high)?.is_le() {
                    boxes.push(Bounds::new_raw(
                        emitted_coordinate_bound(&low)?,
                        lat[0],
                        emitted_coordinate_bound(&high)?,
                        lat[1],
                    ));
                }
            }
        } else {
            boxes.push(Bounds::new_raw(
                emitted_coordinate_bound(&band[0])?,
                lat[0],
                emitted_coordinate_bound(&band[1])?,
                lat[1],
            ));
        }
    }
    Ok(Some(boxes))
}

/// Bound emitted binary64 coordinates without adding an unnecessary output ulp.
///
/// Every covered observation is finite binary64. Monotone nearest rounding of
/// either exact real endpoint still encloses every such observation in between;
/// only representational extrema are clipped, never a geometric work budget.
fn emitted_coordinate_bound(value: &ExactRational) -> Result<f64> {
    if value.try_cmp(&ExactRational::from_f64(-f64::MAX))?.is_lt() {
        Ok(-f64::MAX)
    } else if value.try_cmp(&ExactRational::from_f64(f64::MAX))?.is_gt() {
        Ok(f64::MAX)
    } else {
        value.round()
    }
}

#[cfg(test)]
mod carrier_tests {
    use super::*;

    #[test]
    fn unequal_homogeneous_scales_keep_a_local_cover_and_all_stations() {
        let frame = GeographicFrame::crs84();
        let tiny = 2.0_f64.powi(-12);
        let rays = [[tiny, -tiny / 10.0, 0.0], [1.0, 0.1, 0.1]];
        for rays in [rays, [rays[1], rays[0]]] {
            for [lo, hi] in [[0.0, 1.0], [0.0, 0.25], [0.125, 0.875]] {
                let covers = original_carrier_coordinate_cover(
                    frame,
                    rays.map(|ray| ray.map(Interval::exact)),
                    Interval::from_bounds(lo, hi),
                )
                .unwrap()
                .unwrap();
                assert!(covers.iter().all(|b| b.minx() > -90.0 && b.maxx() < 90.0));
                for fraction in [0.0, 0.001, 0.25, 0.5, 0.75, 1.0] {
                    let t = lo + (hi - lo) * fraction;
                    let direction =
                        std::array::from_fn(|axis| (1.0 - t) * rays[0][axis] + t * rays[1][axis]);
                    let point = frame.point_from_spherical_direction(direction).unwrap();
                    assert!(covers.iter().any(|b| b.minx() <= point.x
                        && point.x <= b.maxx()
                        && b.miny() <= point.y
                        && point.y <= b.maxy()));
                }
            }
        }
    }

    #[test]
    fn carrier_cover_still_retains_a_pole() {
        let rays = [[0.1, 0.0, 1.0], [-0.1, 0.0, 1.0]];
        let covers = original_carrier_coordinate_cover(
            GeographicFrame::crs84(),
            rays.map(|ray| ray.map(Interval::exact)),
            Interval::from_bounds(0.0, 1.0),
        )
        .unwrap()
        .unwrap();
        assert!(
            covers
                .iter()
                .any(|b| matches!((b.minx(), b.maxx(), b.maxy()), (-180.0, 180.0, 90.0)))
        );
    }
}
