//! Directional calculations on resolved ellipsoids and their shape metadata.

use geographiclib_rs::Geodesic;

use crate::crs::geodesic::{
    CrsError, DirectGeodesic as _, Result, ensure_geographic_lonlat, with_geodesic_at,
};
use crate::crs::local::bearing_from_azimuth;
use crate::geometry::Point;

#[derive(Clone, Copy)]
pub(crate) enum GeodesicCalculation {
    Bearing,
    Destination,
    Distance,
    Interpolate,
}

impl GeodesicCalculation {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Bearing => "geodesic bearing",
            Self::Destination => "geodesic destination",
            Self::Distance => "geodesic distance",
            Self::Interpolate => "geodesic interpolate",
        }
    }
}

/// Initial geodesic bearing (degrees clockwise from north, `0..360`) on a
/// resolved ellipsoid — azimuth-only inverse grade.
pub(crate) fn geodesic_bearing(
    geodesic: &Geodesic,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
) -> Result<f64> {
    let azimuth = super::route::checked_geodesic_route(
        geodesic,
        Point::new_raw_xy(lon1, lat1),
        Point::new_raw_xy(lon2, lat2),
    )?
    .azimuth;
    finite(azimuth, GeodesicCalculation::Bearing).map(bearing_from_azimuth)
}

/// Destination lon/lat from a point along `azimuth` for `meters` (direct
/// problem). Lat/lon-only direct grade — final azimuth is not exposed.
pub(crate) fn geodesic_destination(
    geodesic: &Geodesic,
    lon: f64,
    lat: f64,
    azimuth: f64,
    meters: f64,
) -> Result<(f64, f64)> {
    ensure_geographic_lonlat(lon, lat)?;
    if crate::geometry::same_topological_coordinate(meters, 0.0) {
        return Ok((lon, lat));
    }
    let (lat2, lon2): (f64, f64) = geodesic.direct(lat, lon, azimuth, meters);
    finite(lon2, GeodesicCalculation::Destination)?;
    finite(lat2, GeodesicCalculation::Destination)?;
    Ok((lon2, lat2))
}

/// Point-between kernel: one inverse (distance+azimuth) + optional direct.
///
/// Returns `(lon, lat, ratio)` where `ratio` is the clamped fraction used
/// for the step (and for Z/M lerp at the call site). Endpoint short-circuits
/// return the input coordinates with ratio 0 or 1 — callers that need the
/// original `Point` (Z/M) should prefer those endpoints over the bare lon/lat.
pub(crate) fn geodesic_point_between(
    geodesic: &Geodesic,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    distance: f64,
    normalized: bool,
) -> Result<(f64, f64, f64)> {
    if geodesic.f.abs().to_bits() == 0.0_f64.to_bits() {
        return spherical_point_between(geodesic, lon1, lat1, lon2, lat2, distance, normalized);
    }
    // One inverse yields both the total length (absolute-distance ratio) and
    // the forward azimuth for the direct step — never a separate distance-only
    // inverse first.
    let route = super::route::checked_geodesic_route(
        geodesic,
        Point::new_raw_xy(lon1, lat1),
        Point::new_raw_xy(lon2, lat2),
    )?;
    let total = finite(route.length, GeodesicCalculation::Distance)?;
    let ratio = if normalized {
        distance
    } else if total == 0.0 {
        0.0
    } else {
        distance / total
    }
    .clamp(0.0, 1.0);
    if crate::geometry::same_topological_coordinate(ratio, 0.0) {
        return Ok((lon1, lat1, ratio));
    }
    if crate::geometry::same_topological_coordinate(ratio, 1.0) {
        return Ok((lon2, lat2, ratio));
    }
    let (lat, lon): (f64, f64) = geodesic.direct(lat1, lon1, route.azimuth, total * ratio);
    finite(lon, GeodesicCalculation::Interpolate)?;
    finite(lat, GeodesicCalculation::Interpolate)?;
    Ok((lon, lat, ratio))
}

/// Interpolate a spherical route while retaining its physical scale until division.
fn spherical_point_between(
    geodesic: &Geodesic,
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    distance: f64,
    normalized: bool,
) -> Result<(f64, f64, f64)> {
    enum SphericalRoute {
        Arc(crate::geographic::NormalArc),
        Unit(super::route::GeodesicRoute),
    }

    use std::cmp::Ordering;

    use crate::geometry::{ExactDyadic, ExactRational};

    ensure_geographic_lonlat(lon1, lat1)?;
    ensure_geographic_lonlat(lon2, lat2)?;
    let frame = crate::geographic::GeographicFrame::crs84();
    let source = [Point::new_raw_xy(lon1, lat1), Point::new_raw_xy(lon2, lat2)];
    let arc = match crate::geographic::NormalArc::from_admitted(frame, &source) {
        Ok(arc) => arc,
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
                )
            ) =>
        {
            None
        },
        Err(error) => return Err(error),
    };
    let route = if let Some(arc) = arc {
        SphericalRoute::Arc(arc)
    } else {
        let unit = Geodesic::new(1.0, 0.0);
        let [start, end] = source;
        let route = super::route::checked_geodesic_route(&unit, start, end)?;
        SphericalRoute::Unit(route)
    };
    let angle = match &route {
        SphericalRoute::Arc(arc) => arc.angle().clone(),
        SphericalRoute::Unit(route) => ExactDyadic::from_f64(route.length),
    };
    let total = angle.try_product(&ExactDyadic::from_f64(geodesic.a))?;
    let ratio = if normalized {
        distance.clamp(0.0, 1.0)
    } else if distance <= 0.0 || total.is_zero() {
        0.0
    } else {
        let distance = ExactDyadic::from_f64(distance);
        if distance.cmp(&total) == Ordering::Less {
            ExactRational::from_dyadic(distance)
                .try_quotient(&ExactRational::from_dyadic(total))?
                .round()?
        } else {
            1.0
        }
    };
    if crate::geometry::same_topological_coordinate(ratio, 0.0) {
        return Ok((lon1, lat1, ratio));
    }
    if crate::geometry::same_topological_coordinate(ratio, 1.0) {
        return Ok((lon2, lat2, ratio));
    }
    match route {
        SphericalRoute::Arc(arc) => {
            let point = arc.point_at_parameter(frame, source, ratio)?;
            Ok((point.x, point.y, ratio))
        },
        SphericalRoute::Unit(route) => {
            let unit = Geodesic::new(1.0, 0.0);
            let (lat, lon): (f64, f64) =
                unit.direct(lat1, lon1, route.azimuth, route.length * ratio);
            Ok((
                finite(lon, GeodesicCalculation::Interpolate)?,
                finite(lat, GeodesicCalculation::Interpolate)?,
                ratio,
            ))
        },
    }
}

pub(crate) fn finite(value: f64, operation: GeodesicCalculation) -> Result<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(CrsError::invalid(format!(
            "{} calculation failed",
            operation.name()
        )))
    }
}

/// Validated ellipsoid semi-major axis (meters) and flattening.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EllipsoidShape {
    pub semi_major: crate::Positive,
    pub flattening: f64,
}

impl EllipsoidShape {
    pub(crate) fn new(major: f64, flattening: f64) -> Result<Self> {
        let semi_major = crate::Positive::try_new("semi_major", major)?;
        if flattening.is_finite() && (0.0..1.0).contains(&flattening) {
            Ok(Self {
                semi_major,
                flattening,
            })
        } else {
            Err(CrsError::invalid(format!(
                "flattening must be in [0, 1), got {flattening}"
            )))
        }
    }
}

pub(crate) fn ellipsoid_shape_at(
    crs: &str,
    state: &crate::crs::RuntimeState,
) -> Result<EllipsoidShape> {
    // Production callers enter through the cached geodesic, whose single
    // validation owner admits the supported series domain before this adapter.
    with_geodesic_at(crs, state, |geodesic| {
        EllipsoidShape::new(geodesic.a, geodesic.f)
    })
}
