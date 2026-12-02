//! Selected-unit scoring for retained affine boundary windows.
//!
//! Cartesian distance to a finite segment is convex along each original edge.
//! Scaling its complete original endpoint cover therefore bounds the continuum.
//! Geographic affine edges use the measuring surface's global displacement
//! bound; their effective area is integrated on that surface independently.

use crate::crs::ResolvedMetric;
use crate::error::Result;
use crate::geometry::constructive::scaled_vw_score;
use crate::geometry::geographic_area::{GeographicAreaCurve, GeographicDeviationArea};
use crate::geometry::{Segment, SimplifyMethod, XY, point_segment_exact_distance_key};

/// Measurement only: this does not admit topology or alter a curve's Space.
pub(super) enum AffineMeasurement {
    /// Selected distance units per coordinate unit bound every original edge.
    Distance { tolerance: f64, scale: f64 },
    /// Twice the scaled triangle area is compared with squared tolerance.
    CartesianArea { tolerance: f64, scale: f64 },
    /// A homothetic surface measuring area in squared tolerance units.
    /// Normalizing before the reduction avoids squaring the public tolerance.
    GeographicArea(GeographicDeviationArea),
}

impl AffineMeasurement {
    /// Prepare one method after finite nonnegative tolerance admission and the
    /// zero-tolerance identity path. Coordinates use the resolved metric's frame.
    pub(super) fn new(metric: &ResolvedMetric, tolerance: f64, method: SimplifyMethod) -> Self {
        match (metric, method) {
            (metric, SimplifyMethod::Dp) => {
                let scale = match metric {
                    ResolvedMetric::Planar { to_metre } => to_metre.get(),
                    ResolvedMetric::Geodesic(metric) => {
                        let frame = metric.frame;
                        metric.normal_displacement_upper(
                            frame
                                .longitude()
                                .radians_per_unit()
                                .max(frame.latitude_radians_per_unit()),
                        )
                    },
                };
                Self::Distance { tolerance, scale }
            },
            (ResolvedMetric::Planar { to_metre }, SimplifyMethod::Vw) => Self::CartesianArea {
                tolerance,
                scale: to_metre.get(),
            },
            (ResolvedMetric::Geodesic(metric), SimplifyMethod::Vw) => {
                Self::GeographicArea(GeographicDeviationArea::new(metric, tolerance))
            },
        }
    }

    /// Queue order is independent of the complete-original-window admission.
    pub(super) fn candidate(
        &self,
        before: usize,
        after: usize,
        points: [XY; 3],
    ) -> Result<Option<f64>> {
        let [a, b, c] = points;
        match self {
            Self::Distance { .. } => Ok(Some(super::original_window_priority(before, after))),
            Self::CartesianArea { tolerance, scale } => {
                scaled_vw_score(a, b, c, *tolerance, *scale)
            },
            Self::GeographicArea(metric) => {
                // Integrate literal source edges, then choose the temporary
                // smaller filling. Chart callers establish a native bank first.
                metric.candidate(points, GeographicAreaCurve::Planar)
            },
        }
    }

    /// Bound every original affine span, including previously removed nodes.
    /// Area-based selection has no distance-displacement condition.
    pub(super) fn admits(
        &self,
        original: impl Iterator<Item = XY>,
        target: Segment,
    ) -> Result<bool> {
        let Self::Distance { tolerance, scale } = self else {
            return Ok(true);
        };
        if !scale.is_finite() {
            return Ok(false);
        }
        for point in original {
            if !point_segment_exact_distance_key(point, target)
                .within_scaled_distance(*tolerance, *scale)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};

    fn sphere(radius: f64) -> ResolvedMetric {
        let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("the selected measuring CRS is geographic")
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(radius).unwrap()));
        ResolvedMetric::from_model(&model).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "native PROJ metric resolution")]
    fn affine_distance_uses_the_selected_sphere_without_changing_the_source() {
        let small = sphere(1.0);
        let large = sphere(2.0);
        let target = Segment {
            start: XY::new(0.0, 0.0),
            end: XY::new(2.0, 0.0),
        };
        let source = [XY::new(0.0, 0.0), XY::new(1.0, 1.0), XY::new(2.0, 0.0)];
        assert!(
            AffineMeasurement::new(&small, 0.02, SimplifyMethod::Dp)
                .admits(source.into_iter(), target)
                .unwrap()
        );
        assert!(
            !AffineMeasurement::new(&large, 0.02, SimplifyMethod::Dp)
                .admits(source.into_iter(), target)
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "native PROJ metric resolution")]
    fn affine_effective_area_is_measured_on_the_selected_surface() {
        let small = sphere(1.0);
        let large = sphere(2.0);
        let source = [XY::new(0.0, 0.0), XY::new(1.0, 1.0), XY::new(2.0, 0.0)];
        assert!(
            AffineMeasurement::new(&small, 0.03, SimplifyMethod::Vw)
                .candidate(0, 2, source)
                .unwrap()
                .is_some()
        );
        assert!(
            AffineMeasurement::new(&large, 0.03, SimplifyMethod::Vw)
                .candidate(0, 2, source)
                .unwrap()
                .is_none()
        );
    }
}
