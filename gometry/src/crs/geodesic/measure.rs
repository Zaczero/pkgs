use geographiclib_rs::Geodesic;

use crate::crs::RuntimeState;
use crate::crs::geodesic::{
    CrsError, DirectGeodesic as _, EllipsoidMetric, GeodesicDirectInfo,
    with_geographic_metric_erased_at,
};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{
    ChartMetric, Coordinates, ExactDyadic, Point, Shape, canonicalize_zero,
    same_topological_coordinate,
};

/// Consecutive original XY endpoint pairs from aligned coordinate columns.
pub(super) fn source_edges<'a>(
    xs: &'a [f64],
    ys: &'a [f64],
) -> impl Iterator<Item = [Point; 2]> + 'a {
    debug_assert_eq!(xs.len(), ys.len());
    xs.array_windows::<2>()
        .zip(ys.array_windows::<2>())
        .map(|(&[x, nx], &[y, ny])| [Point::new_raw_xy(x, y), Point::new_raw_xy(nx, ny)])
}

/// Sum source-edge measurement products without prematurely rounding tiny terms.
///
/// The coordinate owner has admitted aligned finite columns. The callback binds
/// each original endpoint pair to its own curve model and source frame.
pub(super) fn source_line_length_columns(
    xs: &[f64],
    ys: &[f64],
    mut measure: impl FnMut(&[Point; 2]) -> Result<ExactDyadic>,
) -> Result<ExactDyadic> {
    let mut total = ExactDyadic::zero();
    for records in source_edges(xs, ys) {
        total = total.try_add(measure(&records)?)?;
    }
    Ok(total)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DistanceMode {
    Absolute,
    Normalized,
}

impl DistanceMode {
    pub(crate) const fn of(normalized: bool) -> Self {
        if normalized {
            Self::Normalized
        } else {
            Self::Absolute
        }
    }

    pub(crate) fn is_normalized(self) -> bool {
        self == Self::Normalized
    }
}

impl From<bool> for DistanceMode {
    fn from(normalized: bool) -> Self {
        Self::of(normalized)
    }
}

/// Run `f` against the ellipsoid metric for `crs`.
///
/// Centralizes the geographic-CRS check, the lon/lat domain validation of every
/// input `shape`, the thread-cache refresh, CRS normalization, and the cached
/// [`Geodesic`] lookup — the single entry point the geodesic metric ops
/// (`geodesic_hausdorff`/`_nearest`/…) share, so none re-implements the
/// validation and caching boilerplate.
#[cfg(test)]
pub(crate) fn with_ellipsoid_metric<T>(
    crs: &str,
    shapes: &[&Shape],
    f: impl FnOnce(&EllipsoidMetric<'_>) -> Result<T>,
) -> Result<T> {
    let state = crate::crs::runtime_state_snapshot()?;
    with_ellipsoid_metric_at(crs, shapes, &state, f)
}

pub(crate) fn with_ellipsoid_metric_at<T>(
    crs: &str,
    shapes: &[&Shape],
    state: &RuntimeState,
    f: impl FnOnce(&EllipsoidMetric<'_>) -> Result<T>,
) -> Result<T> {
    with_resolved_ellipsoid_metric_at(crs, shapes, state, |_, metric| f(metric))
}

/// Run `f` against the normalized CRS string and resolved ellipsoid metric.
///
/// This is the broadcast-friendly sibling of [`with_ellipsoid_metric`]: the
/// CRS kind/unit checks, input lon/lat validation, PROJ cache refresh,
/// normalization, and geodesic lookup happen once outside the row loop.
pub(crate) fn with_resolved_ellipsoid_metric_at<T>(
    crs: &str,
    shapes: &[&Shape],
    state: &RuntimeState,
    f: impl FnOnce(&str, &EllipsoidMetric<'_>) -> Result<T>,
) -> Result<T> {
    with_geographic_metric_erased_at(crs, shapes, state, |error| error, f)
}

pub(crate) fn chart_shape_area(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<f64> {
    geographic_shape_area(
        metric,
        shape,
        frame,
        crate::geometry::GeographicAreaCurve::Chart,
    )
}

/// Measure literal planar source rings on a geographic measuring surface.
pub(crate) fn planar_geographic_shape_area(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<f64> {
    geographic_shape_area(
        metric,
        shape,
        frame,
        crate::geometry::GeographicAreaCurve::Planar,
    )
}

fn geographic_shape_area(
    metric: &impl ChartMetric,
    shape: &Shape,
    frame: GeographicFrame,
    curve: crate::geometry::GeographicAreaCurve,
) -> Result<f64> {
    let area = match shape {
        Shape::Polygon(polygon) => {
            crate::geometry::geographic_polygon_area(metric, polygon, frame, curve)?
        },
        Shape::MultiPolygon(polygons) => compensated_sum(polygons.iter().map(|polygon| {
            crate::geometry::geographic_polygon_area(metric, polygon, frame, curve)
        }))?,
        Shape::GeometryCollection(geometries) => compensated_sum(
            geometries
                .iter()
                .map(|geometry| geographic_shape_area(metric, geometry, frame, curve)),
        )?,
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..) => 0.0,
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    };
    Ok(canonicalize_zero(area))
}

pub(crate) fn chart_shape_length(
    metric: &impl ChartMetric,
    shape: &Shape,
    cached_bounds: Option<crate::geometry::Bounds>,
) -> Result<f64> {
    chart_length_with_memo(
        metric,
        shape,
        cached_bounds,
        &mut crate::collections::FastHashMap::default(),
    )
}

fn chart_length_with_memo(
    metric: &impl ChartMetric,
    shape: &Shape,
    cached_bounds: Option<crate::geometry::Bounds>,
    completed: &mut crate::collections::FastHashMap<crate::geometry::ShapeOwnerKey, f64>,
) -> Result<f64> {
    let length = match shape {
        Shape::Point(_) | Shape::MultiPoint(_) | Shape::Empty(..) => 0.0,
        Shape::LineString(points) => chart_line_length(metric, points)?,
        Shape::MultiLineString(lines) => {
            compensated_sum(lines.iter().map(|line| chart_line_length(metric, line)))?
        },
        Shape::Polygon(_) | Shape::MultiPolygon(_) => {
            crate::geometry::geographic_polygonal_perimeter(
                metric,
                shape,
                metric.chart_frame(),
                cached_bounds,
            )?
        },
        Shape::GeometryCollection(geometries) => {
            let key = geometries
                .members_are_shared()
                .then(|| crate::geometry::ShapeOwnerKey::new(geometries.as_slice()));
            if let Some(length) = key.and_then(|key| completed.get(&key)) {
                return Ok(*length);
            }
            let length = compensated_sum(
                geometries
                    .iter()
                    .map(|geometry| chart_length_with_memo(metric, geometry, None, completed)),
            )?;
            if let Some(key) = key {
                completed.insert(key, length);
            }
            length
        },
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    };
    Ok(canonicalize_zero(length))
}

fn chart_line_length<C: Coordinates + ?Sized>(
    metric: &impl ChartMetric,
    points: &C,
) -> Result<f64> {
    if let Some((xs, ys)) = points.xy_columns() {
        return chart_line_length_columns(metric, xs, ys);
    }
    compensated_sum(points.segment_pairs().map(|[start, end]| {
        let edge = metric.chart_edge(start, end)?;
        metric.chart_edge_length(&edge)
    }))
}

pub(crate) fn chart_line_length_columns(
    metric: &impl ChartMetric,
    xs: &[f64],
    ys: &[f64],
) -> Result<f64> {
    debug_assert_eq!(xs.len(), ys.len());
    compensated_sum(xs.array_windows::<2>().zip(ys.array_windows::<2>()).map(
        |([x0, x1], [y0, y1])| {
            let edge =
                metric.chart_edge(Point::new_raw_xy(*x0, *y0), Point::new_raw_xy(*x1, *y1))?;
            metric.chart_edge_length(&edge)
        },
    ))
}

fn add_compensated(sum: &mut f64, correction: &mut f64, value: f64) {
    let adjusted = value - *correction;
    let next = *sum + adjusted;
    *correction = (next - *sum) - adjusted;
    *sum = next;
}

fn compensated_sum(values: impl IntoIterator<Item = Result<f64>>) -> Result<f64> {
    let mut sum = 0.0;
    let mut correction = 0.0;
    for value in values {
        add_compensated(&mut sum, &mut correction, value?);
    }
    Ok(sum)
}

pub(crate) fn geodesic_direct_on_ellipsoid(
    geodesic: &Geodesic,
    longitude: f64,
    latitude: f64,
    azimuth: f64,
    distance: f64,
) -> Result<GeodesicDirectInfo> {
    let (end_latitude, end_longitude, final_azimuth) =
        geodesic.direct(latitude, longitude, azimuth, distance);
    let mut info = GeodesicDirectInfo {
        longitude: end_longitude,
        latitude: end_latitude,
        final_azimuth,
    };
    if same_topological_coordinate(distance, 0.0) {
        info.longitude = longitude;
        info.latitude = latitude;
    }
    if !info.longitude.is_finite() || !info.latitude.is_finite() || !info.final_azimuth.is_finite()
    {
        return Err(CrsError::invalid(
            "geodesic direct calculation failed".to_owned(),
        ));
    }
    Ok(info)
}

/// The point `fraction` of the way along a solved geodesic line, clamped to
/// its endpoints.
pub(crate) fn geodesic_interpolate_on_line(
    geodesic: &Geodesic,
    (longitude, latitude, forward_azimuth, total): (f64, f64, f64, f64),
    fraction: f64,
) -> Result<GeodesicDirectInfo> {
    let target = (fraction * total).clamp(0.0, total);
    geodesic_direct_on_ellipsoid(geodesic, longitude, latitude, forward_azimuth, target)
}

#[cfg(test)]
#[path = "measure/tests.rs"]
mod chart_measure_tests;

#[cfg(test)]
mod chart_length_tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn shared_chart_subtotals_preserve_parent_multiplicity() {
        let line = crate::io::parse_wkt("LINESTRING (0 0, 0.125 1)").unwrap();
        with_ellipsoid_metric("EPSG:4326", &[], |metric| {
            let mut shared = line.clone();
            let mut expanded = vec![line.clone()];
            for _ in 0..5 {
                shared = Shape::geometry_collection(vec![shared.clone(), shared])?;
                expanded.extend_from_within(..);
            }
            assert_eq!(
                chart_shape_length(metric, &shared, None)?,
                chart_shape_length(metric, &Shape::geometry_collection(expanded)?, None)?
            );
            for _ in 5..60 {
                shared = Shape::geometry_collection(vec![shared.clone(), shared])?;
            }
            let mut memo = crate::collections::FastHashMap::default();
            assert_eq!(
                chart_length_with_memo(metric, &shared, None, &mut memo)?,
                chart_shape_length(metric, &line, None)? * 2_f64.powi(60)
            );
            assert_eq!(memo.len(), 59);
            Ok(())
        })
        .unwrap();
    }
}
