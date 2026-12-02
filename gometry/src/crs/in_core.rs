//! Fixed in-core projection kernels selected from admitted CRS operations.
//!
//! Kernel parameters and framed execution remain here. Adaptive operation and
//! grid selection stay with the PROJ execution owner.

mod admission;
mod aea;
pub(in crate::crs) mod bounds;
mod domains;
mod kernel;
mod laea;
mod lcc;
mod ordinates;
mod params;
mod stere;
mod sterea;
mod tmerc;
mod webmerc;

pub(crate) use admission::try_in_core_transform_with_state;
pub(in crate::crs) use admission::{CachedInCoreDescriptor, DatumKey, datum_key};
pub(in crate::crs) use bounds::raw_mercator::source_window as raw_web_mercator_source_bounds;
pub(crate) use domains::{FixedPlaneDomain, FixedPlaneMap};
pub(crate) use ordinates::FixedMercatorOrdinates;
pub(in crate::crs) use ordinates::{
    MercatorScalarStep, MercatorScalarUnit, MercatorScalarWrapper, NativeMercatorMath,
};
use params::Projected;
pub(in crate::crs) use params::{ParamUnit, parse_param_value};
use webmerc::WGS84_WEB_MERCATOR;
pub(in crate::crs) use webmerc::raw_forward_longitude_cell as raw_web_mercator_longitude_cell;

use crate::crs::in_core::kernel::{DEG_TO_RAD, Ellipsoid, ProjectionKernel, RAD_TO_DEG};
use crate::crs::local::UtmZone as LocalUtmZone;
use crate::crs::{TransformFailure, parse_epsg};
use crate::error::Result;
use crate::geographic::GeodeticPole;

#[derive(Clone, Copy, Debug)]
pub(crate) struct TmercCertificateTerms {
    pub(crate) cbg: [f64; 6],
    pub(crate) gtu: [f64; 6],
    pub(crate) qn: f64,
}

/// Both finite Poder/Engsager series and their resolved rectifying origin.
///
/// These are constructor facts for directional bounds, not another coordinate
/// executor. `forward.qn` scales the complex series into the actual kernel's
/// output units; `origin` remains a rectifying angle. Captured-native adapters
/// use unit-semimajor coordinates, while fixed kernels use their stored metre
/// scale. The actual native stage separately establishes its algorithm.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TmercDirectionalTerms {
    /// Geodetic/Gaussian and complex forward series with the kernel output scale.
    pub(crate) forward: TmercCertificateTerms,
    /// Gaussian-to-geodetic latitude correction.
    pub(crate) cgb: [f64; 6],
    /// Projected-to-spherical transverse-Mercator complex correction.
    pub(crate) utg: [f64; 6],
    /// Rectifying latitude of the configured origin, in radians.
    pub(crate) origin: f64,
    /// Constructor n=f/(2-f), used by the paired-series remainder allowance.
    pub(crate) third_flattening: f64,
}

/// Constructor coefficients in unit-semimajor coordinates and radian latitude.
pub(crate) fn tmerc_directional_terms(
    a: f64,
    f: f64,
    k0: f64,
    latitude_origin: f64,
) -> TmercDirectionalTerms {
    tmerc::directional_terms(Ellipsoid::from_a_f(a, f), k0, latitude_origin)
}

#[derive(Clone, Copy, Debug)]
pub(super) enum ProjSetup {
    WebMercator(Projected<webmerc::WebMerc>),
    Tmerc(Projected<tmerc::Tmerc>),
    Lcc(Projected<lcc::Lcc>),
    Laea(Projected<laea::Laea>),
    Aea(Projected<aea::Aea>),
    PolarStereo(Projected<stere::PolarStereo>),
    Sterea(Projected<sterea::Sterea>),
}

#[expect(
    clippy::large_enum_variant,
    reason = "in-core transforms stay Copy; boxing would add indirection to hot paths"
)]
#[derive(Clone, Copy, Debug)]
pub(super) enum InCoreTransform {
    RawWebMercatorForward,
    RawWebMercatorInverse,
    One(InCoreStep),
    Two {
        inverse: ProjSetup,
        forward: ProjSetup,
    },
}

#[derive(Clone, Copy, Debug)]
pub(super) enum InCoreStep {
    Forward(ProjSetup),
    Inverse(ProjSetup),
}

impl InCoreStep {
    const fn reversed(self) -> Self {
        match self {
            Self::Forward(setup) => Self::Inverse(setup),
            Self::Inverse(setup) => Self::Forward(setup),
        }
    }
}

impl InCoreTransform {
    /// Whole-box image of the actual raw Mercator family.
    ///
    /// These kernels are separable and monotone on the admitted rectangle:
    /// forward latitude is strictly between the excluded poles; inverse latitude
    /// is defined throughout the finite plane. Endpoint execution supplies the
    /// same kernel's rounded range, expanded for publication arithmetic.
    pub(super) fn raw_mercator_box(
        &self,
        source: crate::geometry::Bounds,
    ) -> Option<crate::geometry::Bounds> {
        let mut x = [source.minx(), source.maxx()];
        let mut y = [source.miny(), source.maxy()];
        if !x.iter().chain(&y).all(|value| value.is_finite()) {
            return None;
        }
        match self {
            Self::RawWebMercatorForward if y[0] > -90.0 && y[1] < 90.0 => {
                webmerc::raw_forward_batch_indexed(&mut x, &mut y).ok()?;
            },
            Self::RawWebMercatorInverse => {
                webmerc::raw_inverse_batch_indexed(&mut x, &mut y).ok()?;
            },
            Self::RawWebMercatorForward | Self::One(_) | Self::Two { .. } => return None,
        }
        Some(crate::geometry::Bounds::new_raw(
            x[0].next_down(),
            y[0].next_down(),
            x[1].next_up(),
            y[1].next_up(),
        ))
    }

    /// Actual fixed WGS84 degree/Greenwich-to-Web-Mercator executor.
    pub(super) const fn is_raw_web_mercator_forward(&self) -> bool {
        matches!(self, Self::RawWebMercatorForward)
    }

    /// Singular source pole of an actually selected cut-free polar map.
    ///
    /// This describes the fixed forward kernel, not a newly selected
    /// geographic middle. Its positive scale and normalized axes preserve
    /// physical orientation on the sphere with this one point removed.
    pub(super) const fn planar_map_excluded_pole(&self) -> Option<GeodeticPole> {
        match self {
            Self::One(InCoreStep::Forward(ProjSetup::PolarStereo(projected))) => {
                Some(match projected.setup.pole {
                    GeodeticPole::North => GeodeticPole::South,
                    GeodeticPole::South => GeodeticPole::North,
                })
            },
            Self::RawWebMercatorForward
            | Self::RawWebMercatorInverse
            | Self::One(_)
            | Self::Two { .. } => None,
        }
    }

    /// Excluded geodetic point of the actually selected one-puncture LAEA map.
    ///
    /// This reads the fixed forward setup. Composed and adaptive operations do
    /// not inherit this domain merely from their endpoint CRS descriptions.
    pub(super) fn planar_map_excluded_point(&self) -> Option<(f64, f64)> {
        match self {
            Self::One(InCoreStep::Forward(ProjSetup::Laea(projected))) => {
                let latitude = projected.setup.excluded_latitude_degrees()?;
                let mut longitude = projected.frame.lon_0_deg % 360.0 + 180.0;
                if longitude >= 180.0 {
                    longitude -= 360.0;
                }
                Some((longitude, latitude))
            },
            Self::RawWebMercatorForward
            | Self::RawWebMercatorInverse
            | Self::One(_)
            | Self::Two { .. } => None,
        }
    }

    /// Missing target pole and finite source origin of a selected polar inverse.
    ///
    /// The fixed map is regular from the finite plane onto the sphere with the
    /// opposite pole removed. The origin maps to the other, represented pole.
    pub(super) fn polar_inverse_reference(&self) -> Option<(GeodeticPole, [f64; 2])> {
        match self {
            Self::One(InCoreStep::Inverse(ProjSetup::PolarStereo(projected))) => {
                let origin = [
                    projected.frame.x_0 * projected.frame.axis_scale.inverse(),
                    projected.frame.y_0 * projected.frame.axis_scale.inverse(),
                ];
                origin.into_iter().all(f64::is_finite).then_some((
                    match projected.setup.pole {
                        GeodeticPole::North => GeodeticPole::South,
                        GeodeticPole::South => GeodeticPole::North,
                    },
                    origin,
                ))
            },
            Self::RawWebMercatorForward
            | Self::RawWebMercatorInverse
            | Self::One(_)
            | Self::Two { .. } => None,
        }
    }

    /// Native source-X travel for a quarter turn of an actual Mercator inverse.
    ///
    /// This conditions literal Cartesian travel without selecting another
    /// operation or inferring a map from endpoint CRS labels.
    pub(super) fn mercator_inverse_longitude_step(self) -> Option<f64> {
        let projected = match self {
            Self::One(InCoreStep::Inverse(ProjSetup::WebMercator(projected))) => projected,
            Self::RawWebMercatorInverse => WGS84_WEB_MERCATOR,
            Self::RawWebMercatorForward | Self::One(_) | Self::Two { .. } => return None,
        };
        let step = projected.setup.longitude_quarter_turn() * projected.frame.axis_scale.inverse();
        (step.is_finite() && step > 0.0).then_some(step)
    }

    pub(super) const fn lon_lat_to_web_mercator() -> Self {
        Self::RawWebMercatorForward
    }

    pub(super) const fn web_mercator_to_lon_lat() -> Self {
        Self::One(InCoreStep::Inverse(ProjSetup::WebMercator(
            WGS84_WEB_MERCATOR,
        )))
    }

    pub(super) const fn reversed(self) -> Self {
        match self {
            Self::RawWebMercatorForward => Self::RawWebMercatorInverse,
            Self::RawWebMercatorInverse => Self::RawWebMercatorForward,
            Self::One(step) => Self::One(step.reversed()),
            Self::Two { inverse, forward } => Self::Two {
                inverse: forward,
                forward: inverse,
            },
        }
    }

    pub(super) fn lon_lat_to_utm(zone: UtmZone) -> Self {
        Self::One(InCoreStep::Forward(ProjSetup::Tmerc(
            tmerc::wgs84_utm_projected(zone),
        )))
    }

    pub(super) fn utm_to_lon_lat(zone: UtmZone) -> Self {
        Self::One(InCoreStep::Inverse(ProjSetup::Tmerc(
            tmerc::wgs84_utm_projected(zone),
        )))
    }

    pub(super) fn web_mercator_to_utm(zone: UtmZone) -> Self {
        Self::Two {
            inverse: ProjSetup::WebMercator(WGS84_WEB_MERCATOR),
            forward: ProjSetup::Tmerc(tmerc::wgs84_utm_projected(zone)),
        }
    }

    pub(super) fn utm_to_web_mercator(zone: UtmZone) -> Self {
        Self::Two {
            inverse: ProjSetup::Tmerc(tmerc::wgs84_utm_projected(zone)),
            forward: ProjSetup::WebMercator(WGS84_WEB_MERCATOR),
        }
    }
}

fn forward_setup(setup: &ProjSetup, x: f64, y: f64) -> Result<(f64, f64)> {
    match setup {
        ProjSetup::WebMercator(p) => p.forward_xy(x, y),
        ProjSetup::Tmerc(p) => p.forward_xy(x, y),
        ProjSetup::Lcc(p) => p.forward_xy(x, y),
        ProjSetup::Laea(p) => p.forward_xy(x, y),
        ProjSetup::Aea(p) => p.forward_xy(x, y),
        ProjSetup::PolarStereo(p) => p.forward_xy(x, y),
        ProjSetup::Sterea(p) => p.forward_xy(x, y),
    }
}

fn inverse_setup(setup: &ProjSetup, x: f64, y: f64) -> Result<(f64, f64)> {
    match setup {
        ProjSetup::WebMercator(p) => p.inverse_xy(x, y),
        ProjSetup::Tmerc(p) => p.inverse_xy(x, y),
        ProjSetup::Lcc(p) => p.inverse_xy(x, y),
        ProjSetup::Laea(p) => p.inverse_xy(x, y),
        ProjSetup::Aea(p) => p.inverse_xy(x, y),
        ProjSetup::PolarStereo(p) => p.inverse_xy(x, y),
        ProjSetup::Sterea(p) => p.inverse_xy(x, y),
    }
}

/// Batch XY transform — resolves the `One`/`Two` + `Forward`/`Inverse` +
/// `ProjSetup` matches once per lane instead of per coordinate.
pub(super) fn transform_in_core_xy_batch(
    operation: &InCoreTransform,
    x: &mut [f64],
    y: &mut [f64],
) -> Result<()> {
    transform_in_core_xy_batch_indexed(operation, x, y).map_err(|failure| failure.error)
}

pub(super) fn transform_in_core_xy_batch_indexed(
    operation: &InCoreTransform,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    match operation {
        InCoreTransform::RawWebMercatorForward => webmerc::raw_forward_batch_indexed(x, y),
        InCoreTransform::RawWebMercatorInverse => webmerc::raw_inverse_batch_indexed(x, y),
        InCoreTransform::One(InCoreStep::Forward(setup)) => one_batch_indexed::<true>(setup, x, y),
        InCoreTransform::One(InCoreStep::Inverse(setup)) => one_batch_indexed::<false>(setup, x, y),
        InCoreTransform::Two {
            inverse: ProjSetup::WebMercator(webmerc),
            forward: ProjSetup::Tmerc(tmerc),
        } => webmerc_to_utm_batch_indexed(webmerc, tmerc, x, y),
        InCoreTransform::Two {
            inverse: ProjSetup::Tmerc(tmerc),
            forward: ProjSetup::WebMercator(webmerc),
        } => utm_to_webmerc_batch_indexed(tmerc, webmerc, x, y),
        InCoreTransform::Two { inverse, forward } => {
            two_generic_batch_indexed(inverse, forward, x, y)
        },
    }
}

fn one_batch_indexed<const FORWARD: bool>(
    setup: &ProjSetup,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    match setup {
        ProjSetup::WebMercator(projected) => {
            projected_batch_indexed::<webmerc::WebMerc, FORWARD>(projected, x, y)
        },
        ProjSetup::Tmerc(projected) => {
            projected_batch_indexed::<tmerc::Tmerc, FORWARD>(projected, x, y)
        },
        ProjSetup::Lcc(projected) => projected_batch_indexed::<lcc::Lcc, FORWARD>(projected, x, y),
        ProjSetup::Laea(projected) => {
            projected_batch_indexed::<laea::Laea, FORWARD>(projected, x, y)
        },
        ProjSetup::Aea(projected) => projected_batch_indexed::<aea::Aea, FORWARD>(projected, x, y),
        ProjSetup::PolarStereo(projected) => {
            projected_batch_indexed::<stere::PolarStereo, FORWARD>(projected, x, y)
        },
        ProjSetup::Sterea(projected) => {
            projected_batch_indexed::<sterea::Sterea, FORWARD>(projected, x, y)
        },
    }
}

fn projected_batch_indexed<K: ProjectionKernel, const FORWARD: bool>(
    projected: &Projected<K>,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    let lon_0_rad = projected.frame.longitude_origin_radians();
    for (index, (x, y)) in std::iter::zip(x, y).enumerate() {
        (*x, *y) = if FORWARD {
            validate_geographic_coordinate(*x, *y)
                .map_err(|error| TransformFailure::at(error, index))?;
            let lam_rel = projected
                .frame
                .relative_longitude_radians(*x, K::PERIODIC_LONGITUDE);
            let (out_x, out_y) = K::forward_unframed(&projected.setup, lam_rel, *y * DEG_TO_RAD)
                .map_err(|error| TransformFailure::at(error, index))?;
            (
                params::apply_false_origin(out_x, projected.frame.x_0)
                    * projected.frame.axis_scale.inverse(),
                params::apply_false_origin(out_y, projected.frame.y_0)
                    * projected.frame.axis_scale.inverse(),
            )
        } else {
            let (lam_rel, lat_rad) = K::inverse_unframed(
                &projected.setup,
                projected.frame.axis_scale.unframe(*x, projected.frame.x_0),
                projected.frame.axis_scale.unframe(*y, projected.frame.y_0),
            )
            .map_err(|error| TransformFailure::at(error, index))?;
            (
                adjlon(lon_0_rad + lam_rel) * RAD_TO_DEG,
                lat_rad * RAD_TO_DEG,
            )
        };
    }
    Ok(())
}

fn validate_geographic_coordinate(lon_deg: f64, lat_deg: f64) -> Result<()> {
    if !lon_deg.is_finite() || !lat_deg.is_finite() {
        return Err(crate::geometry::GeometryErrorKind::NonFiniteCoordinate.into());
    }
    // The poles are valid geographic coordinates. Longitude is deliberately
    // unbounded: PROJ normalizes every finite longitude around the central
    // meridian, while latitude has a closed physical domain.
    if lat_deg.abs() > 90.0 {
        return Err(crate::geometry::GeometryErrorKind::projection_domain(
            format!(
                "latitude {lat_deg:e} is outside the geographic coordinate domain required by Web Mercator and other projections"
            ),
        ));
    }
    Ok(())
}

fn webmerc_to_utm_batch_indexed(
    webmerc: &Projected<webmerc::WebMerc>,
    tmerc: &Projected<tmerc::Tmerc>,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    for (index, (x, y)) in std::iter::zip(x, y).enumerate() {
        let (lon, lat) = webmerc
            .inverse_xy(*x, *y)
            .map_err(|error| TransformFailure::at(error, index))?;
        let lat = snap_webmerc_to_utm_latitude(lat);
        (*x, *y) = tmerc
            .forward_xy(lon, lat)
            .map_err(|error| TransformFailure::at(error, index))?;
    }
    Ok(())
}

fn utm_to_webmerc_batch_indexed(
    tmerc: &Projected<tmerc::Tmerc>,
    webmerc: &Projected<webmerc::WebMerc>,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    for (index, (x, y)) in std::iter::zip(x, y).enumerate() {
        let (lon, lat) = tmerc
            .inverse_xy(*x, *y)
            .map_err(|error| TransformFailure::at(error, index))?;
        (*x, *y) = webmerc
            .forward_xy(lon, lat)
            .map_err(|error| TransformFailure::at(error, index))?;
    }
    Ok(())
}

fn two_generic_batch_indexed(
    inverse: &ProjSetup,
    forward: &ProjSetup,
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    for (index, (x, y)) in std::iter::zip(x, y).enumerate() {
        let (out_x, out_y) =
            inverse_setup(inverse, *x, *y).map_err(|error| TransformFailure::at(error, index))?;
        (*x, *y) = forward_setup(forward, out_x, out_y)
            .map_err(|error| TransformFailure::at(error, index))?;
    }
    Ok(())
}

/// Snap composition-boundary latitudes onto the UTM domain edge after a Web
/// Mercator inverse (the inverse carries ~1-ulp roundoff at ±84/±80).
fn snap_webmerc_to_utm_latitude(lat: f64) -> f64 {
    if (lat - 84.0).abs() <= 1e-9 {
        84.0
    } else if (lat + 80.0).abs() <= 1e-9 {
        -80.0
    } else {
        lat
    }
}

#[expect(
    clippy::decimal_literal_representation,
    reason = "EPSG authority codes are decimal identifiers"
)]
pub(super) fn utm_crs(crs: &str) -> Option<(LocalUtmZone, GeodeticPole)> {
    let code = parse_epsg(crs)?;
    match code {
        32601..=32660 => Some((
            LocalUtmZone::try_new(code.wrapping_sub(32600)).expect("matched UTM zone is 1..=60"),
            GeodeticPole::North,
        )),
        32701..=32760 => Some((
            LocalUtmZone::try_new(code.wrapping_sub(32700)).expect("matched UTM zone is 1..=60"),
            GeodeticPole::South,
        )),
        _ => None,
    }
}

fn utm_central_meridian(zone: LocalUtmZone) -> f64 {
    f64::from(zone.get()) * 6.0 - 183.0
}

/// Radian bank overshoot retained by the fixed inverse's longitude reduction.
const LONGITUDE_OVERSHOOT: f64 = 1e-12;

/// `PROJ`'s `adjlon` (`adjlon.cpp` verbatim): normalize a longitude
/// (radians) into `±π`, passthrough — with `PROJ`'s slight overshoot
/// tolerance against spurious sign switching at the date line — for
/// in-range values. `PROJ` applies this to the central-meridian delta on
/// every projection forward and to every inverse output — without it, an
/// in-domain longitude on the far side of the antimeridian from the zone's
/// central meridian (Δλ ≈ ±357°) reads as a far-out-of-domain input instead
/// of the true ±3° offset.
pub(super) fn adjlon(mut lon: f64) -> f64 {
    if lon.abs() < std::f64::consts::PI + LONGITUDE_OVERSHOOT {
        return lon;
    }
    lon += std::f64::consts::PI;
    lon -= std::f64::consts::TAU * (lon / std::f64::consts::TAU).floor();
    lon - std::f64::consts::PI
}

/// Parsed UTM zone metadata — stored once at transform construction so the
/// per-coordinate kernels never re-parse EPSG or decode zone/north.
#[derive(Clone, Copy, Debug)]
pub(super) struct UtmZone {
    pub(crate) pole: GeodeticPole,
    pub(crate) central_meridian: f64,
}

impl UtmZone {
    pub(crate) fn from_crs(crs: &str) -> Option<Self> {
        let (zone, pole) = utm_crs(crs)?;
        Some(Self {
            pole,
            central_meridian: utm_central_meridian(zone),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::params::{OperationSpec, ProjectionFrame};
    use super::*;
    use crate::numeric::AxisScale;

    #[derive(Clone, Copy)]
    struct IdentityKernel;

    impl ProjectionKernel for IdentityKernel {
        type Setup = ();
        type MethodParams = ();

        const SPECS: &'static [OperationSpec<Self::MethodParams>] = &[];
        const PERIODIC_LONGITUDE: bool = false;

        fn setup(_ellipsoid: Ellipsoid, _params: ()) -> Result<()> {
            Ok(())
        }

        fn forward_unframed(_setup: &(), lon: f64, lat: f64) -> Result<(f64, f64)> {
            Ok((lon, lat))
        }

        fn inverse_unframed(_setup: &(), x: f64, y: f64) -> Result<(f64, f64)> {
            Ok((x, y))
        }
    }

    #[test]
    fn projected_batch_preserves_negative_zero_through_zero_false_origin() {
        let projected = identity_projected();
        let mut x = [-0.0];
        let mut y = [-0.0];
        projected_batch_indexed::<IdentityKernel, true>(&projected, &mut x, &mut y).unwrap();
        assert_eq!(x[0].to_bits(), (-0.0_f64).to_bits());
        assert_eq!(y[0].to_bits(), (-0.0_f64).to_bits());
    }

    fn identity_projected() -> Projected<IdentityKernel> {
        Projected::<IdentityKernel> {
            frame: ProjectionFrame::ZERO,
            setup: (),
        }
        .with_axis_scale(AxisScale::from_unit_to_metre(0.304_800_609_601_219_24).unwrap())
    }

    #[test]
    fn scalar_forward_rejects_latitude_outside_closed_domain() {
        let error = identity_projected().forward_xy(0.0, 100.0).unwrap_err();
        assert!(error.to_string().contains("latitude"));
    }

    #[test]
    fn batch_forward_rejects_latitude_outside_closed_domain() {
        let mut x = [0.0];
        let mut y = [100.0];
        let error =
            projected_batch_indexed::<IdentityKernel, true>(&identity_projected(), &mut x, &mut y)
                .unwrap_err()
                .error;
        assert!(error.to_string().contains("latitude"));
    }

    #[test]
    fn reversed_raw_one_and_two_step_operations_restore_coordinates() {
        let mut raw_x = [12.0];
        let mut raw_y = [45.0];
        let raw = InCoreTransform::lon_lat_to_web_mercator();
        transform_in_core_xy_batch(&raw, &mut raw_x, &mut raw_y).unwrap();
        transform_in_core_xy_batch(&raw.reversed(), &mut raw_x, &mut raw_y).unwrap();
        assert!((raw_x[0] - 12.0).abs() < 1e-12);
        assert!((raw_y[0] - 45.0).abs() < 1e-12);

        let zone = UtmZone {
            pole: GeodeticPole::North,
            central_meridian: 15.0,
        };
        let one = InCoreTransform::lon_lat_to_utm(zone);
        let mut one_x = [12.0];
        let mut one_y = [45.0];
        transform_in_core_xy_batch(&one, &mut one_x, &mut one_y).unwrap();
        transform_in_core_xy_batch(&one.reversed(), &mut one_x, &mut one_y).unwrap();
        assert!((one_x[0] - 12.0).abs() < 1e-12);
        assert!((one_y[0] - 45.0).abs() < 1e-12);

        let two = InCoreTransform::web_mercator_to_utm(zone);
        let mut two_x = [12.0];
        let mut two_y = [45.0];
        let (web_x, web_y) = WGS84_WEB_MERCATOR.forward_xy(two_x[0], two_y[0]).unwrap();
        two_x[0] = web_x;
        two_y[0] = web_y;
        transform_in_core_xy_batch(&two, &mut two_x, &mut two_y).unwrap();
        transform_in_core_xy_batch(&two.reversed(), &mut two_x, &mut two_y).unwrap();
        // Two projection pairs accumulate transcendental rounding in metre units.
        approx::assert_relative_eq!(two_x[0], web_x, max_relative = 64.0 * f64::EPSILON);
        approx::assert_relative_eq!(two_y[0], web_y, max_relative = 64.0 * f64::EPSILON);
    }
}
