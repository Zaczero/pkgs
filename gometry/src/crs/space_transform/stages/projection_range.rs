//! Directional support and box images of resolved nonlinear projection kernels.
//!
//! These adapters bound the actual captured family inside the ordered stage
//! walk. They execute no replacement operation and retain native preparation,
//! finalization, selection and ordinary numerical failures at their owners.

use super::Stage;
use crate::crs::StageKernel;
use crate::crs::in_core::bounds::sterea;
use crate::crs::in_core::{NativeMercatorMath, TmercDirectionalTerms};
use crate::geometry::interval;
use crate::geometry::interval::Interval;

#[cfg(test)]
mod constructor_tests;
#[cfg(test)]
mod equal_area_cone_tests;
mod inverse_gnomonic;
mod mercator;
#[cfg(test)]
mod meridional_cone_tests;
mod mollweide;
#[cfg(test)]
mod orthographic_tests;
#[cfg(test)]
mod pseudocylindrical_tests;
#[cfg(test)]
mod simple_conic_tests;
#[cfg(test)]
mod sinusoidal_tests;
#[cfg(test)]
mod trig_pseudocylindrical_tests;
use crate::crs::in_core::bounds::azimuthal::Azimuthal;
use crate::crs::in_core::bounds::cylindrical::Cylindrical;
use crate::crs::in_core::bounds::equal_area_cone::EqualAreaCone;
use crate::crs::in_core::bounds::meridional_cone::MeridionalCone;
use crate::crs::in_core::bounds::orthographic::Orthographic;
use crate::crs::in_core::bounds::pseudocylindrical::Pseudocylindrical;
use crate::crs::in_core::bounds::sinusoidal::Sinusoidal;
use crate::crs::in_core::bounds::trig_pseudocylindrical::TrigPseudocylindrical;
pub(super) use crate::crs::in_core::bounds::{ProjectionImage, sin_cos_bounds};
use crate::crs::in_core::bounds::{conic, polar, transverse};

/// Immutable constructor mathematics shared by the held operation's queries.
///
/// Direction, native framing and authentic observations remain with each stage
/// walk. Mutable selector caches, reader visits and epoch-resolved datum state
/// are not projection preparation.
pub(super) enum Projection {
    /// Actual spherical/geodesic gnomonic law; preserved flattening stays in StageFrame.
    Gnomonic,
    /// Spherical or ellipsoidal Mercator with the stage's resolved native k0.
    Mercator(NativeMercatorMath),
    /// Ordinary transverse-Mercator constructor with its captured finite series.
    Tmerc(TmercDirectionalTerms),
    /// Native Lambert conformal-conic constructor's resolved signed radial law.
    Radial([f64; 3]),
    /// Polar stereographic mode, including its represented physical pole.
    Polar([f64; 3]),
    /// Mollweide coefficients and the native finite forward iteration controls.
    Mollweide(mollweide::Mollweide),
    /// Radial spherical/authalic map with native aspect and visibility guard.
    Azimuthal(Azimuthal),
    /// Positive longitude scale and monotone auxiliary-latitude series.
    Cylindrical(Cylindrical),
    /// Constructor-backed equal-area cone with its actual pole handling.
    EqualAreaCone(EqualAreaCone),
    /// Signed latitude-radius cone and constructor-specific scalar evaluation.
    MeridionalCone(MeridionalCone),
    /// Linear latitude with latitude-dependent native longitudinal width.
    Pseudocylindrical(Pseudocylindrical),
    /// Orthographic aspect, native visibility and inverse execution profile.
    Orthographic(Orthographic),
    /// Scaled trigonometric latitude and its coupled native X width.
    TrigPseudocylindrical(TrigPseudocylindrical),
    /// Native implicit-latitude or meridional sinusoidal map.
    Sinusoidal(Sinusoidal),
    /// Captured Gauss-sphere latitude and ordinary double stereographic bank.
    Sterea(sterea::Sterea),
}

impl Projection {
    /// Decode a constructor once, retaining its actual numerical profile.
    pub(super) fn capture(kernel: &StageKernel<'_>) -> Option<Self> {
        match *kernel {
            StageKernel::Mercator(parameters) => {
                NativeMercatorMath::capture(parameters).map(Self::Mercator)
            },
            StageKernel::Radial(parameters) => Some(Self::Radial(parameters)),
            StageKernel::Polar(parameters) => Some(Self::Polar(parameters)),
            StageKernel::Mollweide(parameters) => {
                mollweide::Mollweide::new(parameters).map(Self::Mollweide)
            },
            StageKernel::Azimuthal(parameters) => {
                Azimuthal::capture(parameters).map(Self::Azimuthal)
            },
            StageKernel::Cylindrical(parameters) => {
                Cylindrical::capture(parameters).map(Self::Cylindrical)
            },
            StageKernel::EqualAreaCone(parameters) => {
                EqualAreaCone::capture(parameters).map(Self::EqualAreaCone)
            },
            StageKernel::MeridionalCone(parameters) => {
                MeridionalCone::capture(parameters).map(Self::MeridionalCone)
            },
            StageKernel::Pseudocylindrical(parameters) => {
                Pseudocylindrical::capture(parameters).map(Self::Pseudocylindrical)
            },
            StageKernel::Orthographic(parameters) => {
                Orthographic::capture(parameters).map(Self::Orthographic)
            },
            StageKernel::TrigPseudocylindrical(parameters) => {
                TrigPseudocylindrical::capture(parameters).map(Self::TrigPseudocylindrical)
            },
            StageKernel::Sinusoidal(parameters) => {
                Sinusoidal::capture(parameters).map(Self::Sinusoidal)
            },
            StageKernel::Sterea(parameters) => {
                sterea::Sterea::capture(parameters).map(Self::Sterea)
            },
            StageKernel::CommonParameters
            | StageKernel::Affine(_)
            | StageKernel::Axis(_)
            | StageKernel::Units(_)
            | StageKernel::CoordinateSet(_)
            | StageKernel::Helmert(_) => None,
        }
    }
}

/// The actual directional family, with optional SAME-execution range centers.
pub(super) fn image(
    stage: &Stage,
    input: [Interval; 4],
    observed_input: Option<[f64; 2]>,
    observed_output: Option<[f64; 2]>,
) -> Option<ProjectionImage> {
    stage
        .kernel
        .projection()?
        .image(stage, input, observed_input, observed_output)
}

impl Projection {
    fn image(
        &self,
        stage: &Stage,
        input: [Interval; 4],
        observed_input: Option<[f64; 2]>,
        observed_output: Option<[f64; 2]>,
    ) -> Option<ProjectionImage> {
        match self {
            Self::Mercator(_) => mercator::mercator_image(stage, input),
            Self::Tmerc(terms) => transverse::image(stage.key.direction, *terms, input),
            Self::Radial(parameters) => conic::image(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
            ),
            Self::Polar(parameters) => polar::image(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
                polar::PolarExecution::Native,
            ),
            Self::Mollweide(profile) => profile.image(stage.key.direction, input),
            Self::Azimuthal(profile) => profile.image(stage.key.direction, input),
            Self::Cylindrical(profile) => profile.image(stage.key.direction, input),
            Self::EqualAreaCone(profile) => profile.image(stage.key.direction, input),
            Self::MeridionalCone(profile) => profile.image(stage.key.direction, input),
            Self::Pseudocylindrical(profile) => profile.image(stage.key.direction, input),
            Self::Orthographic(profile) => profile.image(stage.key.direction, input),
            Self::TrigPseudocylindrical(profile) => profile.image(stage.key.direction, input),
            Self::Sinusoidal(profile) => profile.image(stage.key.direction, input),
            Self::Sterea(profile) => profile.image(stage.key.direction, input),
            Self::Gnomonic if stage.key.direction < 0 => {
                inverse_gnomonic::image(stage, input, observed_input, observed_output)
            },
            Self::Gnomonic => {
                let Some((input, shift)) = gnomonic_bank(input) else {
                    return Some(unknown_image());
                };
                if stage.frame.flattening == 0.0
                    || shift == Interval::exact(0.0)
                        && observed_input.is_some()
                        && observed_output.is_some()
                {
                    gnomonic(stage, input, observed_input, observed_output)
                } else {
                    Some(gnomonic_model_image(stage, input))
                }
            },
        }
    }
}

/// Complete prepared source cover, not execution of an opposite-direction PJ.
pub(super) fn source_cover(
    stage: &Stage,
    input: [Interval; 4],
    target: [Interval; 2],
) -> Option<[Interval; 2]> {
    stage
        .kernel
        .projection()?
        .source_cover(stage, input, target)
}

impl Projection {
    fn source_cover(
        &self,
        stage: &Stage,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        match self {
            Self::Mercator(_) => mercator::mercator_source_cover(stage, input, target),
            Self::Tmerc(terms) => {
                transverse::source_cover(stage.key.direction, *terms, input, target)
            },
            Self::Radial(parameters) => conic::source_cover(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
                target,
            ),
            Self::Polar(parameters) => polar::source_cover(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
                target,
                polar::PolarExecution::Native,
            ),
            Self::Mollweide(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::Azimuthal(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::Cylindrical(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::EqualAreaCone(profile) => {
                profile.source_cover(stage.key.direction, input, target)
            },
            Self::MeridionalCone(profile) => {
                profile.source_cover(stage.key.direction, input, target)
            },
            Self::Pseudocylindrical(profile) => {
                profile.source_cover(stage.key.direction, input, target)
            },
            Self::Orthographic(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::TrigPseudocylindrical(profile) => {
                profile.source_cover(stage.key.direction, input, target)
            },
            Self::Sinusoidal(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::Sterea(profile) => profile.source_cover(stage.key.direction, input, target),
            Self::Gnomonic if stage.key.direction < 0 => {
                inverse_gnomonic::source_cover(stage, input, target)
            },
            Self::Gnomonic => {
                let mut cover = gnomonic_source_cover(stage, target)?;
                cover[0] = if let Some((_, shift)) = gnomonic_bank(input) {
                    cover[0].add(shift)
                } else {
                    // A bounded native adjlon result can slightly overshoot π at
                    // the cut. A family cover strictly away from either seam has
                    // no other alias in that one normalized bank.
                    let slack = super::affine::longitude::NATIVE_LONGITUDE_SLACK;
                    let limit = (std::f64::consts::PI + slack).next_up();
                    if input[0].lower() >= -limit
                        && input[0].upper() <= limit
                        && cover[0].lower() > -std::f64::consts::PI + slack
                        && cover[0].upper() < std::f64::consts::PI - slack
                    {
                        cover[0]
                    } else {
                        // Keep every possible periodic contribution when a seam
                        // alias cannot be excluded.
                        input[0]
                    }
                };
                Some(cover)
            },
        }
    }
}

/// Genuine unbounded finite-success codomain, not a zero affine initializer.
const fn unknown_image() -> ProjectionImage {
    ProjectionImage {
        xy: [Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY); 2],
        reversed: None,
        domain_admitted: false,
    }
}

/// Compatibility of already-regular pieces on this SAME captured family.
///
/// Per-piece positive-scale/domain facts are prerequisites, not inferred from
/// this envelope. A Gnomonic hemisphere is globally injective on normals, while
/// its raw source spelling must not contain different periodic copies.
pub(super) fn common_bank(stage: &Stage, input: [Interval; 4]) -> bool {
    stage
        .kernel
        .projection()
        .is_some_and(|projection| projection.common_bank(stage, input))
}

impl Projection {
    fn common_bank(&self, stage: &Stage, input: [Interval; 4]) -> bool {
        match self {
            Self::Gnomonic if stage.key.direction > 0 => ordinary_input(input),
            Self::Gnomonic if stage.key.direction < 0 => true,
            // Both directional Mercator relations are globally monotone on their
            // admitted unwrapped longitude / open-latitude coordinate bank.
            Self::Mercator(_) => matches!(stage.key.direction, -1 | 1),
            Self::Tmerc(terms) => transverse::image(stage.key.direction, *terms, input).is_some(),
            Self::Radial(parameters) => conic::image(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
            )
            .is_some_and(|image| image.domain_admitted && image.reversed.is_some()),
            Self::Polar(parameters) => polar::image(
                stage.key.direction,
                stage.frame.eccentricity_squared,
                *parameters,
                input,
                polar::PolarExecution::Native,
            )
            .is_some_and(|image| image.domain_admitted && image.reversed.is_some()),
            Self::Mollweide(_) => mollweide::common_bank(stage.key.direction, input),
            Self::Azimuthal(profile) => {
                profile.common_bank(stage.key.direction, input)
                    && (stage.key.direction < 0 || input[0].abs_upper() < std::f64::consts::PI)
            },
            Self::Cylindrical(profile) => profile.common_bank(stage.key.direction, input),
            Self::Pseudocylindrical(_) | Self::Orthographic(_) | Self::TrigPseudocylindrical(_) => {
                true
            },
            Self::Sinusoidal(profile) => profile.common_bank(stage.key.direction, input),
            Self::Sterea(profile) => profile
                .image(stage.key.direction, input)
                .is_some_and(|image| image.domain_admitted && image.reversed.is_some()),
            Self::EqualAreaCone(profile) => {
                stage.key.direction < 0
                    || input[0].abs_upper() < std::f64::consts::PI
                        && input[0]
                            .mul(Interval::exact(profile.parameters[0]))
                            .abs_upper()
                            < std::f64::consts::PI
            },
            Self::MeridionalCone(profile) => profile.common_bank(stage.key.direction, input),
            Self::Gnomonic => false,
        }
    }
}

/// A single longitude copy, retaining its original-input translation.
///
/// The true-period interval preserves uncertainty in argument reduction rather
/// than assigning exact identity to a rounded multiple of two pi.
fn gnomonic_bank(mut input: [Interval; 4]) -> Option<([Interval; 4], Interval)> {
    let longitude = input[0];
    if !longitude.lower().is_finite() || !longitude.upper().is_finite() {
        return None;
    }
    let turns = (longitude.lower().midpoint(longitude.upper()) / std::f64::consts::TAU).round();
    let shift = if turns == 0.0 {
        Interval::exact(0.0)
    } else {
        Interval::from_bounds(2.0 * interval::PI_LOWER, 2.0 * interval::PI_UPPER)
            .mul(Interval::exact(turns))
    };
    let reduced = longitude.sub(shift);
    if reduced.lower() < -std::f64::consts::PI || reduced.upper() > std::f64::consts::PI {
        return None;
    }
    input[0] = reduced;
    Some((input, shift))
}

/// Curvature and metric bounds of the actual unit-semimajor geodesic kernel.
///
/// Gnomonic's native ellipsoidal kernel initializes its geodesic at radius one.
/// The smallest/largest principal radii also bound the geodetic metric against
/// the unit sphere and bound Gaussian curvature by the inverse squared radii.
struct GnomonicMetric {
    minimum: f64,
    maximum: f64,
}

impl GnomonicMetric {
    fn new(flattening: f64) -> Option<Self> {
        // This is the ordinary high-accuracy geodesic series domain. Outside it,
        // this optional range is unavailable; actual execution is unaffected.
        if !flattening.is_finite() || flattening.abs() > 1.0 / 150.0 {
            return None;
        }
        let polar = Interval::exact(1.0).sub(Interval::exact(flattening));
        let equatorial_meridian = polar.mul(polar);
        let polar_radius = Interval::exact(1.0).div(polar);
        Some(Self {
            minimum: equatorial_meridian.lower().min(polar_radius.lower()),
            maximum: equatorial_meridian.upper().max(polar_radius.upper()),
        })
    }

    /// Lower geodesic scale throughout one origin-centered source footprint.
    ///
    /// The Jacobi equation gives M'' = -K M, M(0)=1, M'(0)=0.
    /// With K<=1/Rmin², comparison gives M>=cos(s/Rmin) before that
    /// comparison solution's first zero. A positive lower bound establishes
    /// that this complete footprint has not reached its first scale zero.
    fn scale_lower(&self, angular: Interval) -> f64 {
        let distance = angular.mul(Interval::exact(self.maximum));
        let normalized = distance.div(Interval::exact(self.minimum));
        if normalized.upper() >= interval::HALF_PI_LOWER {
            return 0.0;
        }
        Interval::exact(normalized.upper().cos().next_down())
            .sub(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE))
            .lower()
    }

    /// Normal angular distance on the first positive-scale inverse branch.
    ///
    /// K>=1/Rmax² gives M<=cos(s/Rmax), so integrating d(rho)/ds=1/M²
    /// yields rho>=Rmax*tan(s/Rmax). This bound belongs to both directional
    /// families; it is not an invocation of a projection inverse.
    fn inverse_angle_upper(&self, radius: Interval) -> f64 {
        let normalized = radius.div(Interval::exact(self.maximum));
        Interval::exact(normalized.upper().atan().next_up())
            .mul(Interval::exact(self.maximum))
            .add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE))
            .div(Interval::exact(self.minimum))
            .upper()
    }
}

/// Numerical allowance in the unit kernel, separate from raw output spacing.
const GNOMONIC_EVALUATION_ALLOWANCE: f64 = 512.0 * f64::EPSILON;

/// Complete Euclidean radius without overflowing finite intermediate squares.
fn euclidean_radius(xy: [Interval; 2]) -> Interval {
    let [x, y] = xy.map(Interval::abs_upper);
    let scale = x.max(y);
    if scale == 0.0 {
        return Interval::exact(0.0);
    }
    if !scale.is_finite() {
        return Interval::from_bounds(0.0, f64::INFINITY);
    }
    let scale = Interval::exact(scale);
    let x = Interval::exact(x).div(scale);
    let y = Interval::exact(y).div(scale);
    x.mul(x).add(y.mul(y)).sqrt().mul(scale)
}

/// Complete normal angular distance from the supplied origin to every input.
///
/// Local meridian/parallel bounds retain small differences; a dot-product cap
/// handles distant pieces without requiring a rectangular detour.
fn angular_footprint(origin: [f64; 2], input: [Interval; 4]) -> Interval {
    let latitude = Interval::from_bounds(
        input[1].lower().min(origin[1]),
        input[1].upper().max(origin[1]),
    );
    let nearest_equator = if latitude.contains_zero() {
        0.0
    } else {
        latitude.lower().abs().min(latitude.upper().abs())
    };
    let parallel = Interval::exact(interval::HALF_PI_UPPER)
        .sub(Interval::exact(nearest_equator))
        .upper()
        .clamp(0.0, 1.0);
    let path = Interval::exact(input[1].sub(Interval::exact(origin[1])).abs_upper()).add(
        Interval::exact(input[0].sub(Interval::exact(origin[0])).abs_upper())
            .mul(Interval::exact(parallel)),
    );
    let Some([sin_phi, cos_phi]) = sin_cos_bounds(input[1]) else {
        return path;
    };
    let Some([sin_origin, cos_origin]) = sin_cos_bounds(Interval::exact(origin[1])) else {
        return path;
    };
    let Some([_, cos_longitude]) = sin_cos_bounds(input[0].sub(Interval::exact(origin[0]))) else {
        return path;
    };
    let dot = sin_origin
        .mul(sin_phi)
        .add(cos_origin.mul(cos_phi).mul(cos_longitude));
    let angle = (dot.lower() - GNOMONIC_EVALUATION_ALLOWANCE)
        .clamp(-1.0, 1.0)
        .acos()
        .next_up();
    Interval::from_bounds(0.0, path.upper().min(angle))
}

/// Bound the actual gnomonic kernel, retaining its native model and observation.
///
/// Ellipsoidal centers come from this SAME execution's raw-kernel observation;
/// a spherical formula cannot substitute for the geodesic kernel. The bounded
/// differential follows d(m/M)/ds=1/M² and tangential scale 1/M.
// Native zero flattening selects gnomonic's spherical constructor.
pub(super) fn gnomonic(
    stage: &Stage,
    input: [Interval; 4],
    observed_input: Option<[f64; 2]>,
    observed_output: Option<[f64; 2]>,
) -> Option<ProjectionImage> {
    if stage.frame.flattening == 0.0 {
        return spherical_gnomonic(stage, input);
    }
    let seed = observed_input?;
    let center = observed_output?;
    if !seed.into_iter().chain(center).all(f64::is_finite) {
        return None;
    }
    let (metric, input_scale) = ellipsoidal_domain(stage, input)?;
    let seed_input = [
        Interval::exact(seed[0]),
        Interval::exact(seed[1]),
        input[2],
        input[3],
    ];
    let (_, seed_scale) = ellipsoidal_domain(stage, seed_input)?;
    // Each footprint is an origin-centered normal cap of radius below pi/2.
    // Their common larger cap contains the connecting normal great circles.
    // A raw longitude/latitude rectangle would add unrelated horizon points.
    let scale = input_scale.min(seed_scale);
    let distance = angular_footprint(seed, input).mul(Interval::exact(metric.maximum));
    let allowance = Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE)
        .mul(Interval::exact(1.0 + center[0].abs().max(center[1].abs())).add(distance));
    let radius = distance
        .add(allowance)
        .div(Interval::exact(scale).mul(Interval::exact(scale)))
        .upper();
    let xy = center.map(|value| Interval::exact(value).add(Interval::from_bounds(-radius, radius)));
    xy.iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
        .then_some(ProjectionImage {
            xy,
            reversed: ordinary_input(input).then_some(false),
            domain_admitted: true,
        })
}

/// Pure forward range on the first positive-scale geodesic footprint.
///
/// m<=s and rho=m/M<=s/M_lower bound the complete image without a manufactured
/// native geodesic endpoint. Actual observations supply tighter local centers.
fn gnomonic_model_image(stage: &Stage, input: [Interval; 4]) -> ProjectionImage {
    let Some((metric, scale)) = ellipsoidal_domain(stage, input) else {
        return unknown_image();
    };
    let distance = angular_footprint([0.0, stage.frame.latitude_origin], input)
        .mul(Interval::exact(metric.maximum));
    let radius = distance
        .add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE))
        .div(Interval::exact(scale))
        .upper();
    ProjectionImage {
        xy: [Interval::from_bounds(-radius, radius); 2],
        reversed: ordinary_input(input).then_some(false),
        domain_admitted: true,
    }
}

fn ellipsoidal_domain(stage: &Stage, input: [Interval; 4]) -> Option<(GnomonicMetric, f64)> {
    if stage.key.direction < 0 || !stage.frame.latitude_origin.is_finite() {
        return None;
    }
    let metric = GnomonicMetric::new(stage.frame.flattening)?;
    let scale = metric.scale_lower(angular_footprint([0.0, stage.frame.latitude_origin], input));
    (scale > 0.0).then_some((metric, scale))
}

fn ordinary_input(input: [Interval; 4]) -> bool {
    input[1].lower() > -std::f64::consts::FRAC_PI_2
        && input[1].upper() < std::f64::consts::FRAC_PI_2
        && input[0].upper() - input[0].lower() < std::f64::consts::TAU
}

/// Complete possible source positions for a bounded successful raw-kernel image.
///
/// These are prepared gnomonic radians, not caller/source-CRS coordinates. The
/// ordered owner must pull the box back through its complete actual affine
/// prefix and retain any native input-sheet restrictions separately.
///
/// On the successful geodesic branch, rho=m/M>=s because M decreases from one
/// to its first zero and d(rho)/ds=1/M². Ordinary flattening bounds place every
/// shortest geodesic before a possible second positive-scale branch.
// Native zero flattening selects the spherical constructor's origin mode.
pub(super) fn gnomonic_source_cover(stage: &Stage, target: [Interval; 2]) -> Option<[Interval; 2]> {
    if stage.key.direction < 0
        || !stage.frame.latitude_origin.is_finite()
        || target
            .iter()
            .any(|axis| !axis.lower().is_finite() || !axis.upper().is_finite())
    {
        return None;
    }
    let metric = GnomonicMetric::new(stage.frame.flattening)?;
    let rho = euclidean_radius(target).add(Interval::exact(GNOMONIC_EVALUATION_ALLOWANCE));
    let angular = metric.inverse_angle_upper(rho);
    let pole = std::f64::consts::FRAC_PI_2;
    let origin = if stage.frame.flattening == 0.0 {
        GnomonicMode::from_native_origin(stage.frame.latitude_origin)?.latitude()
    } else {
        stage.frame.latitude_origin
    };
    let latitude = Interval::exact(origin).add(Interval::from_bounds(-angular, angular));
    let latitude = Interval::from_bounds(latitude.lower().max(-pole), latitude.upper().min(pole));
    let parallel = parallel_lower(latitude);
    let longitude = if parallel > 0.0 {
        Interval::exact(angular)
            .div(Interval::exact(parallel))
            .upper()
            .min(interval::HALF_PI_UPPER)
    } else {
        interval::PI_UPPER
    };
    Some([Interval::from_bounds(-longitude, longitude), latitude])
}

/// Positive cosine lower bound throughout every strictly nonpolar latitude cap.
///
/// sin(delta)>=2*delta/pi on [0,pi/2]. Unlike 1-phi²/2, this remains useful
/// arbitrarily close to a pole without assigning a nonsingular chart to it.
fn parallel_lower(latitude: Interval) -> f64 {
    let gap = Interval::exact(interval::HALF_PI_LOWER).sub(Interval::exact(latitude.abs_upper()));
    if gap.lower() <= 0.0 {
        return 0.0;
    }
    Interval::exact(2.0)
        .mul(gap)
        .div(Interval::exact(interval::PI_UPPER))
        .lower()
}

/// Resolved spherical gnomonic formula with exact equator/pole specializations.
enum GnomonicMode {
    North,
    South,
    Equatorial,
    Oblique(f64),
}

impl GnomonicMode {
    /// Match the bundled constructor without replacing a nearby declared origin.
    fn from_native_origin(phi0: f64) -> Option<Self> {
        if !phi0.is_finite() {
            return None;
        }
        Some(if matches!(phi0.abs(), std::f64::consts::FRAC_PI_2) {
            if phi0.is_sign_negative() {
                Self::South
            } else {
                Self::North
            }
        } else if phi0 == 0.0 {
            Self::Equatorial
        } else {
            Self::Oblique(phi0)
        })
    }

    fn latitude(&self) -> f64 {
        match *self {
            Self::North => std::f64::consts::FRAC_PI_2,
            Self::South => -std::f64::consts::FRAC_PI_2,
            Self::Equatorial => 0.0,
            Self::Oblique(latitude) => latitude,
        }
    }
}

/// Native spherical gnomonic forward range in prepared radians.
///
/// The captured native flattening selects this spherical kernel; current native
/// eccentricity is insufficient because ellipsoidal gnomonic clears it too.
/// The native EPS10 denominator threshold bounds every successful raw result.
/// Complete trigonometric ranges establish the actual positive-scale hemisphere;
/// a meridian/parallel path is not required to remain inside a source rectangle.
pub(super) fn spherical_gnomonic(stage: &Stage, input: [Interval; 4]) -> Option<ProjectionImage> {
    // These are the actual gnom.cpp mode and denominator thresholds.
    const NATIVE_THRESHOLD: f64 = 1e-10;

    if stage.key.direction < 0 {
        return None;
    }
    let mode = GnomonicMode::from_native_origin(stage.frame.latitude_origin)?;
    let [longitude, latitude] = [input[0], input[1]];
    let [sin_lambda, cos_lambda] = sin_cos_bounds(longitude)?;
    let [sin_phi, cos_phi] = sin_cos_bounds(latitude)?;
    let (denominator, north) = match mode {
        GnomonicMode::North => (sin_phi, cos_phi.mul(cos_lambda).neg()),
        GnomonicMode::South => (sin_phi.neg(), cos_phi.mul(cos_lambda)),
        GnomonicMode::Equatorial => (cos_phi.mul(cos_lambda), sin_phi),
        GnomonicMode::Oblique(origin) => {
            let [sin_origin, cos_origin] = sin_cos_bounds(Interval::exact(origin))?;
            (
                sin_origin
                    .mul(sin_phi)
                    .add(cos_origin.mul(cos_phi).mul(cos_lambda)),
                cos_origin
                    .mul(sin_phi)
                    .sub(sin_origin.mul(cos_phi).mul(cos_lambda)),
            )
        },
    };
    let allowance = Interval::from_bounds(
        -GNOMONIC_EVALUATION_ALLOWANCE,
        GNOMONIC_EVALUATION_ALLOWANCE,
    );
    let denominator = denominator.add(allowance);
    if denominator.lower() <= NATIVE_THRESHOLD {
        // A failed coarse qualification is not an empty or unsupported source.
        // Native's successful branch has d > EPS10, |east numerator| <= 1
        // and |north numerator| <= 2 in every mode.
        let radius = (2.0 / NATIVE_THRESHOLD).next_up();
        return Some(ProjectionImage {
            xy: [Interval::from_bounds(-radius, radius); 2],
            reversed: None,
            domain_admitted: false,
        });
    }

    let xy = [
        cos_phi.mul(sin_lambda).add(allowance).div(denominator),
        north.add(allowance).div(denominator),
    ];
    if !xy
        .iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
    {
        return None;
    }
    Some(ProjectionImage {
        xy,
        reversed: ordinary_input(input).then_some(false),
        domain_admitted: true,
    })
}

#[cfg(test)]
mod tests {
    use super::super::{Backend, StageProgram};
    use super::{Projection, gnomonic_source_cover};
    use crate::crs::frame::Frame;
    use crate::crs::space_transform::SpaceCoordinateTransform;
    use crate::crs::{CoordinateBoxDomain, TransformOptions};
    use crate::geometry::interval::Interval;
    use crate::geometry::space::{DirectedRegionAdmission, GeometryModel, Space};
    use crate::geometry::{Bounds, Point};

    fn operation(ellipsoid: &str) -> SpaceCoordinateTransform {
        let source = Space::planar(Frame::Crs(
            format!("+proj=longlat {ellipsoid} +type=crs").into(),
        ));
        let target = Space::planar(Frame::Crs(
            format!("+proj=gnom {ellipsoid} +lat_0=0 +lon_0=0 +type=crs").into(),
        ));
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn native_spherical_gnomonic_boxes_separate_finite_images_from_domain() {
        operation("+R=1")
            .with_request(|held| {
                let seed = Point::new_raw_xy(45.0, 0.0);
                let image = held
                    .coordinate_box_image(Bounds::new_raw(44.0, -0.5, 46.0, 0.5), seed)?
                    .expect("the actual spherical gnomonic family");
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, Some(false));
                assert!(image.image[0].lower() <= 1.0 && image.image[0].upper() >= 1.0);
                for point in [
                    Point::new_raw_xy(44.0, -0.5),
                    Point::new_raw_xy(46.0, 0.5),
                    Point::new_raw_xy(45.0, 0.25),
                ] {
                    let actual = held.map_sample_xy(point)?;
                    for (range, ordinate) in image.image.iter().zip([actual.x, actual.y]) {
                        assert!(range.lower() <= ordinate && ordinate <= range.upper());
                    }
                }
                let coarse = held
                    .coordinate_box_image(Bounds::new_raw(10.0, -0.5, 100.0, 0.5), seed)?
                    .expect("the native successful-branch threshold still bounds finite images");
                assert_eq!(coarse.domain, CoordinateBoxDomain::Unresolved);
                assert_eq!(coarse.geometric_reversed, None);
                held.map_sample_xy(Point::new_raw_xy(100.0, 0.0))
                    .unwrap_err();
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn ellipsoidal_gnomonic_is_not_mistaken_for_its_cleared_eccentricity() {
        operation("+ellps=WGS84")
            .with_request(|held| {
                let source = Point::new_raw_xy(45.0, 0.0);
                let actual = held.map_sample_xy(source)?;
                let image = held
                    .coordinate_box_image(
                        Bounds::new_raw(source.x, source.y, source.x, source.y),
                        source,
                    )?
                    .expect("the actual ellipsoidal raw observation supplies the center");
                // A spherical center at this singleton would miss the actual
                // ellipsoidal geodesic result despite a tiny numerical radius.
                for (range, ordinate) in image.image.iter().zip([actual.x, actual.y]) {
                    assert!(range.lower() <= ordinate && ordinate <= range.upper());
                }
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn ellipsoidal_gnomonic_preimage_cover_uses_the_preserved_native_model() {
        use crate::crs::NativePhaseKind;

        operation("+ellps=WGS84")
            .with_request(|held| {
                let program = StageProgram::capture(held)?;
                let Backend::Native { table } = &program.backend else {
                    panic!("this gnomonic operation uses its native kernel");
                };
                let stage = table
                    .stages()
                    .iter()
                    .find(|stage| matches!(stage.kernel.projection(), Some(Projection::Gnomonic)))
                    .expect("the actual selected gnomonic stage");
                assert!(
                    stage.frame.flattening > 0.0,
                    "cleared eccentricity must not erase native ellipsoidal flattening",
                );
                let target = [Interval::from_bounds(-0.02, 0.02); 2];
                let cover = gnomonic_source_cover(stage, target)
                    .expect("a finite raw request supplies a bounded source neighborhood");
                assert!(cover[0].upper() < 0.1);
                assert!(cover[1].upper() < 0.1);
                for [longitude, latitude] in [[1.0, 0.0], [-1.0, 0.0], [0.0, 1.0], [0.8, 0.8]] {
                    let observation =
                        held.observe_sample(Point::new_raw_xy(longitude, latitude))?;
                    let input = observation
                        .phases(NativePhaseKind::PreparedInput)
                        .into_iter()
                        .find(|phase| phase.mapping.identity() == stage.key.identity)
                        .expect("the actual prepared kernel input");
                    let output = observation
                        .phases(NativePhaseKind::KernelOutput)
                        .into_iter()
                        .find(|phase| phase.mapping.identity() == stage.key.identity)
                        .expect("the actual raw kernel output");
                    for (range, ordinate) in target.iter().zip([output.point.x, output.point.y]) {
                        assert!(range.lower() <= ordinate && ordinate <= range.upper());
                    }
                    for (range, ordinate) in cover.iter().zip([input.point.x, input.point.y]) {
                        assert!(range.lower() <= ordinate && ordinate <= range.upper());
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn geographic_parcel_uses_its_actual_gnomonic_image(#[case] model: GeometryModel) {
        use crate::geometry::{SpaceShapeTransform, cartesian_point_covers};

        let source = Space::new(Frame::Crs("+proj=longlat +R=1 +type=crs".into()), model).unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let transform =
            SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
                .unwrap();
        let parcel =
            crate::io::parse_wkt("POLYGON((44 -0.5,46 -0.5,46 0.5,44 0.5,44 -0.5))").unwrap();
        let parcel = DirectedRegionAdmission::default()
            .admit(&parcel)
            .expect("the counterclockwise parcel selects its directed interior");
        let output = transform.transform(&parcel).unwrap();
        assert!(cartesian_point_covers(&output, Point::new_raw_xy(1.0, 0.0)));
        for point in [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 1.0)] {
            assert!(!cartesian_point_covers(&output, point));
        }
    }
}
#[test]
fn spherical_gnomonic_ranges_keep_nearby_declared_origins() {
    let pole = std::f64::consts::FRAC_PI_2;
    for latitude in [1e-12, -1e-12, pole.next_down(), -pole.next_down()] {
        assert_eq!(
            GnomonicMode::from_native_origin(latitude)
                .unwrap()
                .latitude(),
            latitude,
            "only the exact equator and poles use the native specializations",
        );
    }
    for latitude in [0.0, pole, -pole] {
        assert_eq!(
            GnomonicMode::from_native_origin(latitude)
                .unwrap()
                .latitude(),
            latitude,
        );
    }
}
