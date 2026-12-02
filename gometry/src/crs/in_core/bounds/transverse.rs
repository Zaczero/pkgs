//! Directional enclosures of the captured Poder/Engsager finite series.
//!
//! Constructor coefficients come from the shared family owner. Whole intervals
//! pass through Gaussian latitude, spherical transverse Mercator and the complex
//! correction; no endpoint execution or substitute PJ supplies domain admission.

use super::{ProjectionImage, sin_cos_bounds};
use crate::crs::in_core::TmercDirectionalTerms;
use crate::geometry::interval::Interval;

/// Native's absolute normalized-easting domain, before the constructor scale.
const EASTING_LIMIT: f64 = 2.623_395_162_778;
const WORKING_MARGIN: f64 = 2048.0 * f64::EPSILON;

fn widen(value: Interval) -> Interval {
    let margin = WORKING_MARGIN * (1.0 + value.abs_upper());
    Interval::from_bounds(
        (value.lower() - margin).next_down(),
        (value.upper() + margin).next_up(),
    )
}

fn monotone(value: Interval, function: impl Fn(f64) -> f64) -> Interval {
    widen(Interval::from_bounds(
        function(value.lower()),
        function(value.upper()),
    ))
}

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

fn cosh(value: Interval) -> Interval {
    let minimum = if value.lower() <= 0.0 && value.upper() >= 0.0 {
        0.0
    } else {
        value.lower().abs().min(value.upper().abs())
    };
    monotone(Interval::from_bounds(minimum, value.abs_upper()), f64::cosh)
}

/// atan2 on a rectangle with strictly positive second coordinate.
fn angle(y: Interval, x: Interval) -> Option<Interval> {
    if x.lower() <= 0.0 || !finite(x) || !finite(y) {
        return None;
    }
    let values = [
        y.lower().atan2(x.lower()),
        y.lower().atan2(x.upper()),
        y.upper().atan2(x.lower()),
        y.upper().atan2(x.upper()),
    ];
    Some(widen(Interval::from_bounds(
        values.into_iter().fold(f64::INFINITY, f64::min),
        values.into_iter().fold(f64::NEG_INFINITY, f64::max),
    )))
}

fn gaussian(latitude: Interval, coefficients: &[f64; 6]) -> Option<Interval> {
    let mut value = latitude;
    for (harmonic, &coefficient) in (1_u32..).zip(coefficients) {
        let frequency = Interval::exact(2.0 * f64::from(harmonic));
        value = value
            .add(sin_cos_bounds(latitude.mul(frequency))?[0].mul(Interval::exact(coefficient)));
    }
    Some(widen(value))
}

fn complex(
    longitude: Interval,
    latitude: Interval,
    coefficients: &[f64; 6],
) -> Option<[Interval; 2]> {
    let mut result = [longitude, latitude];
    for (harmonic, &coefficient) in (1_u32..).zip(coefficients) {
        let frequency = Interval::exact(2.0 * f64::from(harmonic));
        let [sin, cos] = sin_cos_bounds(latitude.mul(frequency))?;
        let eta = longitude.mul(frequency);
        let sinh = monotone(eta, f64::sinh);
        let cosh = cosh(eta);
        result[0] = result[0].add(cos.mul(sinh).mul(Interval::exact(coefficient)));
        result[1] = result[1].add(sin.mul(cosh).mul(Interval::exact(coefficient)));
    }
    Some(result.map(widen))
}

/// A finite complex correction is injective if its derivative differs from one
/// by less than one on the whole convex strip. Gaussian latitude has the
/// analogous one-dimensional derivative bound.
fn regular(coefficients: &[f64; 6], gaussian: &[f64; 6], easting: f64) -> bool {
    let mut complex_loss = 0.0;
    let mut latitude_loss = 0.0;
    for ((harmonic, &complex), &latitude) in (1_u32..).zip(coefficients).zip(gaussian) {
        let frequency = 2.0 * f64::from(harmonic);
        complex_loss += frequency * complex.abs() * (frequency * easting).cosh();
        latitude_loss += frequency * latitude.abs();
    }
    complex_loss.is_finite()
        && complex_loss + WORKING_MARGIN < 1.0
        && latitude_loss + WORKING_MARGIN < 1.0
}

/// Complete ordinary kernel image in the supplied constructor's output scale.
/// Geographic inputs/outputs are radians; projected values use `forward.qn`.
pub(in crate::crs) fn image(
    direction: i32,
    terms: TmercDirectionalTerms,
    input: [Interval; 4],
) -> Option<ProjectionImage> {
    directional_image(direction, terms, input)
}

fn directional_image(
    direction: i32,
    terms: TmercDirectionalTerms,
    input: [Interval; 4],
) -> Option<ProjectionImage> {
    if !input[..2].iter().all(|axis| finite(*axis)) {
        return None;
    }
    if !terms.third_flattening.is_finite() || terms.third_flattening.abs() > 1.0 / 299.0 {
        return None;
    }
    let qn = Interval::exact(terms.forward.qn);
    if qn.lower() <= 0.0 || !finite(qn) {
        return None;
    }
    let xy = if direction > 0 {
        let pole = std::f64::consts::FRAC_PI_2;
        if input[0].abs_upper() >= pole || input[1].abs_upper() >= pole {
            return None;
        }
        let gaussian = gaussian(input[1], &terms.forward.cbg)?;
        let [sin_phi, cos_phi] = sin_cos_bounds(gaussian)?;
        let [sin_lam, cos_lam] = sin_cos_bounds(input[0])?;
        let northing = angle(sin_phi, cos_phi.mul(cos_lam))?;
        // atanh(cos(phi')*sin(lambda)) is the same spherical easting as
        // native's asinh(tan(Ce)); the interval encloses the whole rectangle.
        let transverse = cos_phi.mul(sin_lam);
        if transverse.abs_upper() >= 1.0 {
            return None;
        }
        let easting = monotone(transverse, f64::atanh);
        let [easting, northing] = complex(easting, northing, &terms.forward.gtu)?;
        if easting.abs_upper() > EASTING_LIMIT
            || !regular(&terms.forward.gtu, &terms.forward.cbg, easting.abs_upper())
        {
            return None;
        }
        [
            easting.mul(qn),
            northing.sub(Interval::exact(terms.origin)).mul(qn),
        ]
    } else {
        let easting = input[0].div(qn);
        let northing = input[1].div(qn).add(Interval::exact(terms.origin));
        if easting.abs_upper() > EASTING_LIMIT
            || !regular(&terms.utg, &terms.cgb, easting.abs_upper())
        {
            return None;
        }
        let [easting, northing] = complex(easting, northing, &terms.utg)?;
        let [sin, cos] = sin_cos_bounds(northing)?;
        let sinh = monotone(easting, f64::sinh);
        let longitude = angle(sinh, cos)?;
        let cosh = cosh(easting);
        let sine_latitude = sin.div(cosh);
        if sine_latitude.abs_upper() >= 1.0 {
            return None;
        }
        let latitude = gaussian(monotone(sine_latitude, f64::asin), &terms.cgb)?;
        if latitude.abs_upper() >= std::f64::consts::FRAC_PI_2 {
            return None;
        }
        [longitude, latitude]
    };
    xy.iter()
        .all(|axis| finite(*axis))
        .then_some(ProjectionImage {
            xy,
            reversed: Some(false),
            domain_admitted: true,
        })
}

/// Opposite finite series supplies an ordinary source enclosure. Its truncation
/// allowance is kept separate from evaluation noise; broad or near-cut cases
/// retain their supplied source box rather than inventing an empty preimage.
pub(in crate::crs) fn source_cover(
    direction: i32,
    terms: TmercDirectionalTerms,
    input: [Interval; 4],
    target: [Interval; 2],
) -> Option<[Interval; 2]> {
    // The paired sixth-order series have a useful inverse relation on the
    // ordinary near-central bank. The conservative seventh-order remainder
    // grows with the same hyperbolic harmonics as the finite series.
    let n = terms.third_flattening;
    let input_image = image(direction, terms, input)?;
    let eta = if direction > 0 {
        input_image.xy[0].abs_upper() / terms.forward.qn
    } else {
        input[0].abs_upper() / terms.forward.qn
    };
    let remainder = (4096.0 * n.abs().powi(7) * (14.0 * eta).cosh() + WORKING_MARGIN).next_up();
    // The opposite relation is a kernel-only bounding operation. Its frame
    // origin and qn are unchanged; no preparation or native call runs here.
    let mut opposite_input = input;
    opposite_input[..2].copy_from_slice(&target);
    let opposite = directional_image(direction.checked_neg()?, terms, opposite_input);
    Some(opposite.map_or([input[0], input[1]], |image| {
        image.xy.map(|axis| {
            let margin = remainder * (1.0 + axis.abs_upper());
            axis.add(Interval::from_bounds(-margin, margin))
        })
    }))
}
