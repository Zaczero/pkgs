//! Native inverse-Gnomonic domain, image and bounded prepared-source covers.
//!
//! Planar radii map to the first positive-scale geodesic branch. Its own inverse
//! differential and rho=m/M relation provide bounds; no forward PJ is executed
//! and no forward-only law is reused by swapping direction flags.

use super::{
    GNOMONIC_EVALUATION_ALLOWANCE, GnomonicMetric, GnomonicMode, ProjectionImage, Stage,
    angular_footprint, euclidean_radius, ordinary_input, parallel_lower,
};
use crate::geometry::interval::{HALF_PI_UPPER, Interval, PI_UPPER};

/// The actual constructor's origin, including spherical pole/equator modes.
fn origin(stage: &Stage) -> Option<f64> {
    if stage.frame.flattening == 0.0 {
        Some(GnomonicMode::from_native_origin(stage.frame.latitude_origin)?.latitude())
    } else {
        stage
            .frame
            .latitude_origin
            .is_finite()
            .then_some(stage.frame.latitude_origin)
    }
}

/// Geographic coordinate cap for a normal angular distance about one latitude.
fn cap(latitude: f64, angular: f64) -> [Interval; 2] {
    let pole = std::f64::consts::FRAC_PI_2;
    let latitude = Interval::exact(latitude).add(Interval::from_bounds(-angular, angular));
    let latitude = Interval::from_bounds(latitude.lower().max(-pole), latitude.upper().min(pole));
    let parallel = parallel_lower(latitude);
    let longitude = if parallel > 0.0 {
        Interval::exact(angular)
            .div(Interval::exact(parallel))
            .upper()
            // A normal cap that excludes both poles cannot reach a meridian
            // ninety degrees from its center, irrespective of this looser
            // parallel-path bound.
            .min(HALF_PI_UPPER)
    } else {
        PI_UPPER
    };
    [Interval::from_bounds(-longitude, longitude), latitude]
}

/// First inverse-branch image, independently of native iteration success.
///
/// The ellipsoidal native ten-iteration solve retains ordinary failure semantics.
/// Raw longitude/latitude regularity additionally needs a nonpolar cap and
/// a single output sheet; finite point observations alone cannot establish it.
pub(super) fn image(
    stage: &Stage,
    input: [Interval; 4],
    observed_input: Option<[f64; 2]>,
    observed_output: Option<[f64; 2]>,
) -> Option<ProjectionImage> {
    if stage.key.direction != -1
        || input[..2]
            .iter()
            .any(|axis| !axis.lower().is_finite() || !axis.upper().is_finite())
    {
        return None;
    }
    let metric = GnomonicMetric::new(stage.frame.flattening)?;
    let origin = origin(stage)?;
    let radius =
        euclidean_radius([input[0], input[1]]).add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE));
    // ds/drho=M²<=1 and tangential inverse scale M<=1. Convert to normal
    // angular distance without reconstructing a geodesic endpoint.
    let angular = metric.inverse_angle_upper(radius);
    // The pinned spherical inverse uses scaled normal rotation and atan2/hypot
    // (patches/proj/apply.rs). Its vector norm stays bounded below even near the
    // horizon, keeping the family margin separate from longitude conditioning.
    let margin = GNOMONIC_EVALUATION_ALLOWANCE;
    let mut xy = cap(
        origin,
        Interval::exact(angular)
            .add(Interval::exact(margin))
            .upper(),
    );
    if let (Some(seed), Some(center)) = (observed_input, observed_output)
        && seed.into_iter().chain(center).all(f64::is_finite)
    {
        let distance = Interval::exact(input[0].sub(Interval::exact(seed[0])).abs_upper())
            .add(Interval::exact(
                input[1].sub(Interval::exact(seed[1])).abs_upper(),
            ))
            .add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE))
            .div(Interval::exact(metric.minimum))
            .add(Interval::exact(2.0).mul(Interval::exact(margin)))
            .upper();
        let local = cap(center[1], distance);
        let longitude = local[0].add(Interval::exact(center[0]));
        if longitude.lower() > -std::f64::consts::PI && longitude.upper() < std::f64::consts::PI {
            xy = [longitude, local[1]];
        }
    }
    if stage.frame.flattening == 0.0 {
        // Every finite native atan2 result is in this represented codomain,
        // including its two opposite spellings at the raw longitude cut.
        xy[0] = Interval::from_bounds(
            xy[0].lower().max(-std::f64::consts::PI),
            xy[0].upper().min(std::f64::consts::PI),
        );
    }
    let regular = ordinary_input([xy[0], xy[1], input[2], input[3]]);
    Some(ProjectionImage {
        xy,
        reversed: regular.then_some(false),
        domain_admitted: true,
    })
}

/// Prepared planar inputs of a finite requested geographic kernel image.
///
/// Before the first zero of M, rho=m/M and m<=s. A requested footprint with
/// positive M_lower therefore bounds rho by s/M_lower. If it reaches the
/// horizon, the complete supplied input remains a truthful outer cover.
pub(super) fn source_cover(
    stage: &Stage,
    input: [Interval; 4],
    mut target: [Interval; 2],
) -> Option<[Interval; 2]> {
    if stage.key.direction != -1 {
        return None;
    }
    let metric = GnomonicMetric::new(stage.frame.flattening)?;
    let origin = origin(stage)?;
    let margin = GNOMONIC_EVALUATION_ALLOWANCE;
    target[1] = target[1].add(Interval::from_bounds(-margin, margin));
    let parallel = parallel_lower(target[1]);
    if parallel <= 0.0 {
        return Some([input[0], input[1]]);
    }
    let longitude_margin = Interval::exact(margin)
        .div(Interval::exact(parallel))
        .upper();
    target[0] = target[0].add(Interval::from_bounds(-longitude_margin, longitude_margin));
    let requested = [target[0], target[1], input[2], input[3]];
    let angular = angular_footprint([0.0, origin], requested);
    let scale = metric.scale_lower(angular);
    if scale <= 0.0 {
        return Some([input[0], input[1]]);
    }
    let radius = angular
        .mul(Interval::exact(metric.maximum))
        .add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE))
        .div(Interval::exact(scale))
        .upper();
    Some([Interval::from_bounds(-radius, radius); 2])
}
