//! Selected-surface VW scores for literal Planar and periodic Chart traces.
//!
//! The ordinary source-curve integrator measures a temporary closed trace,
//! independently of the input polygon's selected side and topology admission.
//! A homothetic measuring surface puts area in squared-tolerance units.

use super::{AreaSelection, GeographicAreaCurve, polygon_area_with_selection};
use crate::crs::{GeodesicMetric, SphereRadius};
use crate::error::Result;
use crate::geographic::ChartConnection;
use crate::geometry::{ChartMetric as _, CoordSeq, Point, Polygon, Ring, XY, same_point};

/// Authenticate the same longitude curve traversed in the opposite direction.
fn reverses(forward: ChartConnection, backward: ChartConnection) -> bool {
    forward.start == backward.end
        && forward.end == backward.start
        && i16::from(forward.source_lift) == i16::from(backward.source_lift).wrapping_neg()
}

/// Operation-local measuring surface for VW's `tolerance² / 2` threshold.
///
/// Coordinates and source fields are never transformed. An unrepresentable
/// normalized surface or unresolved multiple filling retains the candidate.
pub(crate) struct GeographicDeviationArea(Option<Box<GeodesicMetric>>);

impl GeographicDeviationArea {
    /// Prepare after nonnegative finite tolerance admission. Zero retains every
    /// vertex, without constructing an infinite normalized surface.
    pub(crate) fn new(metric: &GeodesicMetric, tolerance: f64) -> Self {
        let axis = metric.geodesic.a / tolerance;
        if axis.is_finite() && axis > 0.0 && axis * (1.0 - metric.geodesic.f) > 0.0 {
            // Authalic coefficients depend only on the unchanged flattening.
            Self(Some(Box::new(GeodesicMetric {
                crs: std::sync::Arc::clone(&metric.crs),
                geodesic: Box::new(geographiclib_rs::Geodesic::new(axis, metric.geodesic.f)),
                authalic_series: metric.authalic_series,
                frame: metric.frame,
                state: std::sync::Arc::clone(&metric.state),
                sphere: metric.sphere.and_then(|_| SphereRadius::new(axis)),
            })))
        } else {
            Self(None)
        }
    }

    /// Score the two current incident source edges and the reversed shortcut.
    ///
    /// Chart integration keeps each connection's actual symbolic lift, including
    /// half-period banks and polar closure. No polygon side classification or
    /// topology graph is needed. Reversal exchanges the complementary fillings;
    /// their smaller area is invariant. A retrace has zero area.
    pub(crate) fn candidate(
        &self,
        points: [XY; 3],
        curve: GeographicAreaCurve,
    ) -> Result<Option<f64>> {
        let Some(metric) = self.0.as_deref() else {
            return Ok(None);
        };
        let [a, b, c] = points;
        if curve == GeographicAreaCurve::Chart {
            let axis = metric.frame.longitude();
            let shortcut = axis
                .chart_connection(a.x, c.x)
                .expect("candidate longitudes are admitted");
            let closing = axis
                .chart_connection(c.x, a.x)
                .expect("candidate longitudes are admitted");
            if !reverses(shortcut, closing) {
                // A directed half-period tie need not select the reverse bank.
                // Retain rather than integrate a different closing curve.
                return Ok(None);
            }
            if same_point(a, c)
                && reverses(
                    axis.chart_connection(a.x, b.x)
                        .expect("candidate longitudes are admitted"),
                    axis.chart_connection(b.x, c.x)
                        .expect("candidate longitudes are admitted"),
                )
            {
                return Ok(Some(0.0));
            }
        } else if same_point(a, c) {
            return Ok(Some(0.0));
        }
        if same_point(a, b) || same_point(b, c) {
            return Ok(Some(0.0));
        }
        let points = [a, b, c, a].map(|point| Point::new_raw_xy(point.x, point.y));
        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?;
        let area = polygon_area_with_selection(
            metric,
            &Polygon::new(ring, Vec::new()),
            metric.frame,
            curve,
            AreaSelection::Deviation,
        )?;
        let surface = metric.chart_surface_area();
        // Do not fold an unresolved multiple winding into an invented filling.
        // Infinite surfaces cannot resolve the complementary-filling choice.
        if !area.is_finite() || !surface.is_finite() || area < 0.0 || area > surface {
            return Ok(None);
        }
        let smaller = area.min(surface - area);
        Ok((smaller < 0.5).then_some(smaller))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere};

    fn unit_sphere() -> GeodesicMetric {
        let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("the measuring CRS is geographic")
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        GeodesicMetric::from_model(&model).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "native PROJ metric resolution")]
    fn chart_unit_triangle_and_reversal_use_the_source_curve_area() {
        let metric = unit_sphere();
        let points = [XY::new(0.0, 0.0), XY::new(90.0, 0.0), XY::new(0.0, 90.0)];
        for points in [points, [points[2], points[1], points[0]]] {
            for curve in [GeographicAreaCurve::Planar, GeographicAreaCurve::Chart] {
                // The source-chart integral is 1, not the normal octant's π/2
                // or the degree-to-radian proxy π²/8. Bracket area 1 directly.
                assert!(
                    GeographicDeviationArea::new(&metric, 1.4)
                        .candidate(points, curve)
                        .unwrap()
                        .is_none()
                );
                assert!(
                    GeographicDeviationArea::new(&metric, 1.5)
                        .candidate(points, curve)
                        .unwrap()
                        .is_some()
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native PROJ metric resolution")]
    fn chart_hemisphere_has_one_numeric_score_in_both_directions() {
        let metric = unit_sphere();
        let points = [XY::new(-120.0, 0.0), XY::new(0.0, 0.0), XY::new(120.0, 0.0)];
        for points in [points, [points[2], points[1], points[0]]] {
            // 3.5²/2 < 2π < 3.6²/2. A full equatorial turn fills a hemisphere.
            assert!(
                GeographicDeviationArea::new(&metric, 3.5)
                    .candidate(points, GeographicAreaCurve::Chart)
                    .unwrap()
                    .is_none()
            );
            assert!(
                GeographicDeviationArea::new(&metric, 3.6)
                    .candidate(points, GeographicAreaCurve::Chart)
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native PROJ metric resolution")]
    fn backtracking_deviation_is_zero_without_a_membership_construction() {
        let measurement = GeographicDeviationArea::new(&unit_sphere(), 1e-6);
        let points = [XY::new(0.0, 10.0), XY::new(45.0, 20.0), XY::new(0.0, 10.0)];
        for curve in [GeographicAreaCurve::Planar, GeographicAreaCurve::Chart] {
            assert_eq!(measurement.candidate(points, curve).unwrap(), Some(0.0));
        }
    }
}
