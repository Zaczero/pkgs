//! Directional enclosures of the captured Poder/Engsager finite series.
//!
//! Constructor coefficients come from the shared family owner. Whole intervals
//! pass through Gaussian latitude, spherical transverse Mercator and the complex
//! correction; no endpoint execution or substitute PJ supplies domain admission.

use super::{ProjectionImage, conic, sin_cos_bounds};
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
fn derivative_losses(
    coefficients: &[f64; 6],
    gaussian: &[f64; 6],
    easting: f64,
) -> Option<[f64; 2]> {
    let mut complex_loss = 0.0;
    let mut latitude_loss = 0.0;
    for ((harmonic, &complex), &latitude) in (1_u32..).zip(coefficients).zip(gaussian) {
        let frequency = 2.0 * f64::from(harmonic);
        complex_loss += frequency * complex.abs() * (frequency * easting).cosh();
        latitude_loss += frequency * latitude.abs();
    }
    let losses = [complex_loss, latitude_loss].map(|loss| (loss + WORKING_MARGIN).next_up());
    losses.into_iter().all(|loss| loss < 1.0).then_some(losses)
}

/// Both sine series fix ±π/2 (for every easting). Their derivative along
/// northing is at least 1 - loss, so a gap to either pole shrinks by at
/// most that loss fraction. Independent harmonic intervals can otherwise
/// combine a near-pole endpoint with corrections from kilometres away.
fn preserve_pole_gap(input: Interval, image: Interval, loss: f64) -> Interval {
    let pole = std::f64::consts::FRAC_PI_2;
    if input.abs_upper() >= pole {
        return image;
    }
    let gap = (pole - input.abs_upper()).next_down();
    let distance = (gap * (1.0 - loss).next_down()).next_down();
    let limit = widen(Interval::exact((pole.next_up() - distance).next_up())).upper();
    Interval::from_bounds(image.lower().max(-limit), image.upper().min(limit))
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
        let spherical = monotone(transverse, f64::atanh);
        let [easting, northing] = complex(spherical, northing, &terms.forward.gtu)?;
        if easting.abs_upper() > EASTING_LIMIT {
            return None;
        }
        // The derivative bound must include the strip entering the series,
        // even where its correction contracts easting.
        derivative_losses(
            &terms.forward.gtu,
            &terms.forward.cbg,
            spherical.abs_upper().max(easting.abs_upper()),
        )?;
        [
            easting.mul(qn),
            northing.sub(Interval::exact(terms.origin)).mul(qn),
        ]
    } else {
        let easting = input[0].div(qn);
        let northing = input[1].div(qn).add(Interval::exact(terms.origin));
        if easting.abs_upper() > EASTING_LIMIT {
            return None;
        }
        let [complex_loss, latitude_loss] =
            derivative_losses(&terms.utg, &terms.cgb, easting.abs_upper())?;
        let [easting, corrected] = complex(easting, northing, &terms.utg)?;
        let northing = preserve_pole_gap(northing, corrected, complex_loss);
        let [sin, cos] = sin_cos_bounds(northing)?;
        let sinh = monotone(easting, f64::sinh);
        let longitude = angle(sinh, cos)?;
        // Match native atan2: asin(sin / cosh) loses the pole gap quadratically.
        let spherical = angle(sin, conic::radius(sinh, cos))?;
        let latitude =
            preserve_pole_gap(spherical, gaussian(spherical, &terms.cgb)?, latitude_loss);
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

/// Enclose the numerator of d(atan2(sinh E, cos N))/dt, preserving its
/// sign without dividing by the squared radius near a pole. The complex
/// derivative is [[a,-b],[b,a]] in easting/northing order. Gaussian latitude
/// correction never contributes to longitude.
fn longitude_rate(
    [easting, northing]: [Interval; 2],
    [de, dn]: [Interval; 2],
    terms: &TmercDirectionalTerms,
) -> Option<(Interval, f64)> {
    let mut a = Interval::exact(1.0);
    let mut b = Interval::exact(0.0);
    for (harmonic, &coefficient) in (1_u32..).zip(&terms.utg) {
        let frequency = Interval::exact(2.0 * f64::from(harmonic));
        let weight = frequency.mul(Interval::exact(coefficient));
        let [sin, cos] = sin_cos_bounds(northing.mul(frequency))?;
        let eta = easting.mul(frequency);
        a = a.add(weight.mul(cos).mul(cosh(eta)));
        b = b.add(weight.mul(sin).mul(monotone(eta, f64::sinh)));
    }
    let [e, n] = complex(easting, northing, &terms.utg)?;
    let [sin, cos] = sin_cos_bounds(n)?;
    let sinh = monotone(e, f64::sinh);
    let dx = a.mul(de).sub(b.mul(dn));
    let dy = b.mul(de).add(a.mul(dn));
    let numerator = cos.mul(cosh(e)).mul(dx).add(sinh.mul(sin).mul(dy));
    Some((numerator, conic::radius(sinh, cos).lower().max(0.0)))
}

/// Nominate extrema on a straight source segment before locating a wrapped
/// target meridian. A meridian can be curved in this plane and intersect the
/// same segment twice. Isolate possible changes of direction, not crossings
/// of a sampled target chord. Only actual execution can nominate a bank.
pub(in crate::crs) fn longitude_turns(
    terms: &TmercDirectionalTerms,
    endpoints: [[Interval; 2]; 2],
) -> Vec<f64> {
    let scale = Interval::exact(terms.forward.qn);
    let [[x, y], [u, v]] = endpoints.map(|[x, y]| {
        [
            x.div(scale),
            y.div(scale).add(Interval::exact(terms.origin)),
        ]
    });
    let delta = [u.sub(x), v.sub(y)];
    let mut pending = vec![(0.0_f64, 1.0_f64)];
    let mut turns = Vec::new();
    // Merge adjacent unresolved intervals into a single extremum probe.
    let mut previous = None;
    while let Some((lo, hi)) = pending.pop() {
        let t = Interval::from_bounds(lo, hi);
        let window = [x.add(t.mul(delta[0])), y.add(t.mul(delta[1]))];
        let Some((rate, radius)) = longitude_rate(window, delta, terms) else {
            continue;
        };
        if !rate.contains_zero() {
            previous = None;
            continue;
        }
        let mid = lo.midpoint(hi);
        // Resolve angular travel to projected-coordinate precision. One
        // power of radius cancels: dλ = rate / r², but a meridian
        // displacement on the sphere is cos(latitude) dλ ≈ r dλ.
        if mid > lo
            && mid < hi
            && (hi - lo) * rate.abs_upper() > 8.0 * f64::EPSILON * radius.max(WORKING_MARGIN)
        {
            pending.push((mid, hi));
            pending.push((lo, mid));
        } else {
            let start = *previous.get_or_insert(lo);
            if start < lo {
                turns.pop();
            }
            turns.push(start.midpoint(hi));
        }
    }
    turns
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::in_core::{UtmZone, tmerc};

    #[test]
    fn inverse_utm_preserves_an_open_pole_gap_but_not_a_crossing() {
        let setup = tmerc::wgs84_utm_projected(UtmZone::from_crs("EPSG:32601").unwrap()).setup;
        let inverse = |top| {
            let mut input = [Interval::exact(0.0); 4];
            input[0] = Interval::from_bounds(-100_000.0, 100_000.0);
            input[1] = Interval::from_bounds(9_990_000.0, top);
            image(-1, setup.directional_terms(), input)
        };
        // The projected pole lies at 9_997_964.943... m. The closest
        // approach is inside the upper edge, not at either corner.
        let range = inverse(9_997_964.0).unwrap();
        assert!(range.domain_admitted && range.reversed == Some(false));
        assert!(range.xy[1].upper() < std::f64::consts::FRAC_PI_2);
        for (x, y) in [
            (0.0, 9_997_964.0),
            (-100_000.0, 9_990_000.0),
            (100_000.0, 9_997_964.0),
        ] {
            let (lon, lat) = tmerc::tmerc_to_geographic_unframed(x, y, &setup).unwrap();
            assert!(range.xy[0].intersects(Interval::exact(lon)));
            assert!(range.xy[1].intersects(Interval::exact(lat)));
        }
        assert!(inverse(9_997_965.0).is_none());
    }
}
