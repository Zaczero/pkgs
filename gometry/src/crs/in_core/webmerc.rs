//! WGS84 Web Mercator (EPSG:3857) — spherical closed-form formulas.

use crate::crs::in_core::kernel::{DEG_TO_RAD, Ellipsoid, ProjectionKernel, RAD_TO_DEG};
use crate::crs::in_core::params::{
    FrameSpec, MethodSpec, OperationSpec, Projected, ProjectionFrame, Requirement,
    admit_projection, epsg, param_assume_degrees, param_assume_unity,
};
use crate::crs::{TransformFailure, WEB_MERCATOR_RADIUS};
use crate::error::Result;
use crate::geometry::{ExactRational, GeometryErrorKind, same_topological_coordinate};

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::crs) struct WebMercParams;

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::crs) struct WebMerc;

#[derive(Clone, Copy, Debug)]
pub(in crate::crs) struct Setup {
    radius: f64,
    inv_radius: f64,
}

impl Setup {
    /// Resolved linear scale of this actual fixed kernel.
    pub(super) const fn radius(self) -> f64 {
        self.radius
    }

    /// Projected metre travel corresponding to ninety degrees of longitude.
    pub(super) fn longitude_quarter_turn(self) -> f64 {
        self.radius * std::f64::consts::FRAC_PI_2
    }
}

pub(in crate::crs) const WGS84_WEB_MERCATOR: Projected<WebMerc> = Projected {
    frame: ProjectionFrame::ZERO,
    setup: Setup {
        radius: WEB_MERCATOR_RADIUS,
        inv_radius: 1.0 / WEB_MERCATOR_RADIUS,
    },
};

pub(super) fn raw_forward_batch_indexed(
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    for (index, (lon, lat)) in std::iter::zip(x, y).enumerate() {
        let (out_x, out_y) = forward_unframed_setup(
            WGS84_WEB_MERCATOR.setup,
            *lon * DEG_TO_RAD,
            *lat * DEG_TO_RAD,
        )
        .map_err(|error| TransformFailure::at(error, index))?;
        if !out_x.is_finite() || !out_y.is_finite() {
            return Err(TransformFailure::at(
                GeometryErrorKind::NonFiniteCoordinate.into(),
                index,
            ));
        }
        (*lon, *lat) = (out_x, out_y);
    }
    Ok(())
}

/// Two rounding stages of the actual raw-forward longitude, in plane units.
///
/// The input is the already prepared binary64 longitude, not a source-locus
/// interval. The returned segment has no latitude or source-rounding freedom.
pub(in crate::crs) fn raw_forward_longitude_cell(
    longitude: f64,
    observed: f64,
) -> Result<Option<[ExactRational; 2]>> {
    use crate::crs::space_transform::binary64_cell;

    let radians = longitude * DEG_TO_RAD;
    let radius = WGS84_WEB_MERCATOR.setup.radius;
    if !radians.is_finite()
        || !same_topological_coordinate(observed, radius * radians)
        || !observed.is_finite()
    {
        return Ok(None);
    }
    let exact_radians = ExactRational::from_f64(radians);
    let exact_radius = ExactRational::from_f64(radius);
    let input_cell = binary64_cell(radians)?;
    let output_cell = binary64_cell(observed)?;
    let bound = |input: &ExactRational, output: &ExactRational| {
        output.try_add(
            &input
                .try_subtract(&exact_radians)?
                .try_product(&exact_radius)?,
        )
    };
    Ok(Some([
        bound(&input_cell[0], &output_cell[0])?,
        bound(&input_cell[1], &output_cell[1])?,
    ]))
}

pub(super) fn raw_inverse_batch_indexed(
    x: &mut [f64],
    y: &mut [f64],
) -> std::result::Result<(), TransformFailure> {
    for (index, (lon, lat)) in std::iter::zip(x, y).enumerate() {
        let (out_lon_rad, lat_rad) = inverse_unframed_setup(WGS84_WEB_MERCATOR.setup, *lon, *lat);
        let out_lon = out_lon_rad * RAD_TO_DEG;
        let out_lat = lat_rad * RAD_TO_DEG;
        if !out_lon.is_finite() || !out_lat.is_finite() {
            return Err(TransformFailure::at(
                GeometryErrorKind::NonFiniteCoordinate.into(),
                index,
            ));
        }
        (*lon, *lat) = (out_lon, out_lat);
    }
    Ok(())
}

/// Numerical source window of the actual fixed raw executor.
///
/// This reuses its inverse and expands the rounded degree endpoints outward.
/// The consumer intersects longitude with its declared source sheets. These
/// coordinates neither qualify original-field inverses nor select another CRS
/// operation.
pub(in crate::crs) fn raw_source_bounds(
    bounds: crate::geometry::Bounds,
) -> Result<crate::geometry::Bounds> {
    let mut x = [bounds.minx(), bounds.maxx()];
    let mut y = [bounds.miny(), bounds.maxy()];
    raw_inverse_batch_indexed(&mut x, &mut y).map_err(|failure| failure.error)?;
    Ok(crate::geometry::Bounds::new_raw(
        x[0].next_down(),
        y[0].next_down().max(-90.0),
        x[1].next_up(),
        y[1].next_up().min(90.0),
    ))
}

fn forward_unframed_setup(setup: Setup, lam_rad: f64, lat_rad: f64) -> Result<(f64, f64)> {
    let y = forward_latitude_radians(setup, lat_rad)?;
    let x = setup.radius * lam_rad;
    if !x.is_finite() {
        return Err(GeometryErrorKind::NonFiniteCoordinate.into());
    }
    Ok((x, y))
}

/// The scalar latitude body shared by actual raw and framed forward execution.
pub(super) fn forward_latitude_degrees(setup: Setup, latitude: f64) -> Result<f64> {
    forward_latitude_radians(setup, latitude * DEG_TO_RAD)
}

fn forward_latitude_radians(setup: Setup, lat_rad: f64) -> Result<f64> {
    if !lat_rad.is_finite() {
        return Err(GeometryErrorKind::NonFiniteCoordinate.into());
    }
    if lat_rad.abs() >= std::f64::consts::FRAC_PI_2 {
        let latitude_deg = lat_rad * RAD_TO_DEG;
        return Err(GeometryErrorKind::projection_domain(format!(
            "latitude {latitude_deg:e} is outside the finite Web Mercator projection domain"
        )));
    }
    let y = if lat_rad == 0.0 {
        lat_rad
    } else {
        setup.radius * lat_rad.tan().asinh()
    };
    if !y.is_finite() {
        return Err(GeometryErrorKind::NonFiniteCoordinate.into());
    }
    Ok(y)
}

fn inverse_unframed_setup(setup: Setup, x: f64, y: f64) -> (f64, f64) {
    let lam_rad = x / setup.radius;
    (lam_rad, inverse_y_radians(setup, y))
}

/// The scalar inverse body, including its native finite pole saturation.
pub(super) fn inverse_y_degrees(setup: Setup, y: f64) -> f64 {
    inverse_y_radians(setup, y) * RAD_TO_DEG
}

fn inverse_y_radians(setup: Setup, y: f64) -> f64 {
    if y == 0.0 {
        y
    } else {
        (y * setup.inv_radius).sinh().atan()
    }
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "OperationSpec::finalize returns Option for admission failure"
)]
const fn finalize_web_merc(params: WebMercParams) -> Option<WebMercParams> {
    Some(params)
}

impl ProjectionKernel for WebMerc {
    const PERIODIC_LONGITUDE: bool = false;
    type Setup = Setup;
    type MethodParams = WebMercParams;

    const SPECS: &'static [OperationSpec<WebMercParams>] = &[OperationSpec {
        method: MethodSpec { code: "1024" },
        frame: FrameSpec {
            lon_0: epsg("8802"),
            x_0: epsg("8806"),
            y_0: epsg("8807"),
        },
        defaults: WebMercParams,
        params: &[
            param_assume_degrees(
                epsg("8801"),
                0.0,
                super::params::EPS10,
                Requirement::Optional,
            ),
            param_assume_unity(epsg("8805"), 1.0, 1e-12, Requirement::Optional),
        ],
        finalize: finalize_web_merc,
    }];

    fn setup(ellipsoid: Ellipsoid, _params: WebMercParams) -> Result<Self::Setup> {
        if (ellipsoid.a - WEB_MERCATOR_RADIUS).abs() > 1e-3 {
            return Err(GeometryErrorKind::projection(
                "ellipsoid semi-major axis must match WGS84 for pseudo-Mercator",
            ));
        }
        Ok(Setup {
            radius: ellipsoid.a,
            inv_radius: 1.0 / ellipsoid.a,
        })
    }

    fn forward_unframed(setup: &Self::Setup, lam_rad: f64, lat_rad: f64) -> Result<(f64, f64)> {
        forward_unframed_setup(*setup, lam_rad, lat_rad)
    }

    fn inverse_unframed(setup: &Self::Setup, x: f64, y: f64) -> Result<(f64, f64)> {
        Ok(inverse_unframed_setup(*setup, x, y))
    }
}

pub(super) fn admit(
    operation: &super::super::CrsCoordinateOperationInfo,
    ellipsoid: Ellipsoid,
) -> Option<Projected<WebMerc>> {
    admit_projection::<WebMerc>(operation, ellipsoid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::space_transform::binary64_cell;
    use crate::error::ErrorKind;

    #[test]
    fn raw_longitude_cell_accounts_for_degree_conversion_before_projection() {
        let longitude = 1.0 / 3.0;
        let pin = ExactRational::from_f64(111_319.490_793_273_57)
            .try_product(&ExactRational::from_f64(longitude))
            .unwrap();
        let project = |longitude: f64| {
            let (mut x, mut y) = ([longitude], [30.0]);
            raw_forward_batch_indexed(&mut x, &mut y).unwrap();
            x[0]
        };
        let center = project(longitude);
        let contains = |[lo, hi]: [ExactRational; 2]| {
            pin.try_cmp(&lo).unwrap().is_ge() && pin.try_cmp(&hi).unwrap().is_le()
        };
        assert!(!contains(binary64_cell(center).unwrap()));
        assert!(contains(
            raw_forward_longitude_cell(longitude, center)
                .unwrap()
                .unwrap()
        ));
        let next = longitude.next_up();
        assert!(!contains(
            raw_forward_longitude_cell(next, project(next))
                .unwrap()
                .unwrap()
        ));
        assert!(raw_forward_longitude_cell(next, center).unwrap().is_none());
    }

    #[rstest::rstest]
    #[case::std_f64_consts_frac_pi_2(std::f64::consts::FRAC_PI_2)]
    #[case::negative_std_f64_consts_frac_pi_2(-std::f64::consts::FRAC_PI_2)]
    fn projection_poles_are_typed_domain_errors(#[case] latitude: f64) {
        let error = WGS84_WEB_MERCATOR
            .forward_xy(0.0, latitude * RAD_TO_DEG)
            .expect_err("projection poles must not produce finite coordinates");
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
        ));
    }
}
