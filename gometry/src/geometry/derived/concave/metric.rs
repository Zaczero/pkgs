//! Selected-model lengths and point-to-complete-edge scores for hull peeling.

use super::mesh::HullMetric;
use crate::crs::{GeodesicMetric, MetricModel, NormalDistanceCurve, PointEdgeScratch};
use crate::error::Result;
use crate::geographic::{NormalArc, PlanarGeographicPath};
use crate::geometry::distance::original_literal_nearest;
use crate::geometry::{
    ChartMetric as _, ExactRational, GeodesicMetric as _, GeometryErrorKind, Point, PointEdgeQuery,
    PointEdgeQueryResult, Segment, TopologyDomain, point_pair_distance_key,
    point_segment_selection,
};

/// Coordinate-plane distance adapter for Shape-owned Planar hull calls.
pub(super) struct PlanarCoordinateMetric {
    /// Metres per coordinate unit, used to compare native edge lengths with a
    /// threshold expressed in metres.
    scale: f64,
    /// Common positive normalization applied to all source coordinates.
    coordinate_scale: f64,
}

impl PlanarCoordinateMetric {
    pub(super) const fn new(scale: f64) -> Self {
        Self {
            scale,
            coordinate_scale: 1.0,
        }
    }
}

impl HullMetric for PlanarCoordinateMetric {
    fn prepare_sites(&mut self, sites: &[Point]) {
        self.coordinate_scale = coordinate_scale(sites);
    }

    fn threshold_reached(&self, length: f64, threshold: f64) -> Result<bool> {
        let normalized = threshold / (self.scale / self.coordinate_scale);
        if threshold == 0.0 || normalized.is_normal() {
            return Ok(length <= normalized);
        }
        exact_scaled_threshold(length, self.scale, self.coordinate_scale, threshold)
    }

    fn edge_length(&mut self, start: Point, end: Point) -> Result<f64> {
        point_pair_distance_key(start.xy(), end.xy()).scaled_distance(self.coordinate_scale)
    }

    fn permits_concavity(
        &mut self,
        start: Point,
        end: Point,
        opposite: Point,
        length: f64,
        concavity: f64,
    ) -> Result<bool> {
        coordinate_concavity_guard(
            start,
            end,
            opposite,
            length,
            concavity,
            self.coordinate_scale,
        )
    }
}

/// One operation's measuring surface, kept separate from the source edge model.
///
/// Planar geographic sources use literal chart edges measured by the selected
/// geodesic surface; Spherical sources use their retained normal arcs.
pub(super) struct SelectedHullMetric<'a> {
    model: &'a MetricModel,
    domain: TopologyDomain,
    /// Selected surface normalized to semi-major radius one for comparison.
    unit_geodesic: Option<&'a GeodesicMetric>,
    /// Metres per geodesic unit, or metres per native Planar coordinate unit.
    scale: f64,
    /// Common positive coordinate factor used only by Cartesian measurement.
    coordinate_scale: f64,
    scratch: PointEdgeScratch,
}

impl<'a> SelectedHullMetric<'a> {
    pub(super) fn new(
        model: &'a MetricModel,
        domain: TopologyDomain,
        geodesic: Option<&'a GeodesicMetric>,
        unit_geodesic: Option<&'a GeodesicMetric>,
    ) -> Result<Self> {
        if matches!(model, MetricModel::Planar { .. })
            && !matches!(domain, TopologyDomain::Cartesian)
        {
            return Err(crate::crs::CrsError::invalid(
                "Cartesian concave-hull metrics require Planar source geometry",
            ));
        }
        let (unit_geodesic, scale) = match model {
            MetricModel::Planar { to_metre } => (None, to_metre.get()),
            MetricModel::Geodesic { .. } => {
                let metric = geodesic.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "concave_hull is missing its selected geographic metric",
                    )
                })?;
                let unit_metric = unit_geodesic.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "concave_hull is missing its normalized measuring metric",
                    )
                })?;
                (Some(unit_metric), metric.geodesic.a)
            },
        };
        Ok(Self {
            model,
            domain,
            unit_geodesic,
            scale,
            coordinate_scale: 1.0,
            scratch: PointEdgeScratch::default(),
        })
    }

    const fn unit_geodesic(&self) -> &GeodesicMetric {
        self.unit_geodesic
            .as_ref()
            .expect("geodesic model admission retained its metric")
    }

    fn normal_arc(&self, start: Point, end: Point) -> Result<Option<NormalArc>> {
        let TopologyDomain::Spherical(frame) = self.domain else {
            return Err(crate::crs::CrsError::invalid(
                "normal-arc hull scoring requires spherical source edges",
            ));
        };
        NormalArc::from_admitted(frame, &[start, end])
    }

    fn point_to_literal_edge(&mut self, point: Point, start: Point, end: Point) -> Result<f64> {
        let geodesic = self
            .unit_geodesic
            .as_ref()
            .expect("geodesic model admission retained its metric");
        let (nearest, _) =
            original_literal_nearest(geodesic, [start, end], point, &mut self.scratch)?;
        Ok(nearest.estimate)
    }

    fn point_to_normal_arc(&mut self, point: Point, curve: &NormalDistanceCurve) -> Result<f64> {
        let geodesic = self
            .unit_geodesic
            .as_ref()
            .expect("geodesic model admission retained its metric");
        let result = geodesic.point_normal_arc_query(
            point,
            curve,
            PointEdgeQuery::Locate {
                cutoff: f64::INFINITY,
            },
            &mut self.scratch,
        )?;
        match result {
            PointEdgeQueryResult::Minimum(minimum) => Ok(minimum.distance),
            PointEdgeQueryResult::Excluded => Err(GeometryErrorKind::message(
                "concave_hull could not evaluate a retained spherical edge",
            )),
            PointEdgeQueryResult::Within { .. }
            | PointEdgeQueryResult::Contact
            | PointEdgeQueryResult::OutsideZero { .. }
            | PointEdgeQueryResult::Outside { .. }
            | PointEdgeQueryResult::Unresolved { .. } => Err(GeometryErrorKind::message(
                "concave_hull could not resolve distance to a retained spherical edge",
            )),
        }
    }
}

impl HullMetric for SelectedHullMetric<'_> {
    fn prepare_sites(&mut self, sites: &[Point]) {
        if matches!(self.model, MetricModel::Planar { .. }) {
            self.coordinate_scale = coordinate_scale(sites);
        }
    }

    fn threshold_reached(&self, length: f64, threshold: f64) -> Result<bool> {
        let coordinate_scale = if matches!(self.model, MetricModel::Planar { .. }) {
            self.coordinate_scale
        } else {
            1.0
        };
        let normalized = threshold / (self.scale / coordinate_scale);
        if threshold == 0.0 || normalized.is_normal() {
            return Ok(length <= normalized);
        }
        exact_scaled_threshold(length, self.scale, coordinate_scale, threshold)
    }

    fn edge_length(&mut self, start: Point, end: Point) -> Result<f64> {
        match self.model {
            MetricModel::Planar { .. } => {
                point_pair_distance_key(start.xy(), end.xy()).scaled_distance(self.coordinate_scale)
            },
            MetricModel::Geodesic { .. } => match self.domain {
                TopologyDomain::Cartesian => {
                    let metric = self.unit_geodesic();
                    ExactRational::from_dyadic(metric.literal_path_length(
                        PlanarGeographicPath::from_admitted(metric.frame, &[start, end]),
                    )?)
                    .round()
                },
                TopologyDomain::Spherical(_) => {
                    let Some(arc) = self.normal_arc(start, end)? else {
                        return Ok(0.0);
                    };
                    ExactRational::from_dyadic(self.unit_geodesic().normal_arc_length(&arc)?)
                        .round()
                },
                TopologyDomain::Chart(_) => unreachable!("Chart hulls are rejected at admission"),
            },
        }
    }

    fn permits_concavity(
        &mut self,
        start: Point,
        end: Point,
        opposite: Point,
        length: f64,
        concavity: f64,
    ) -> Result<bool> {
        if concavity == 0.0 {
            return Ok(true);
        }
        if matches!(self.model, MetricModel::Planar { .. }) {
            return coordinate_concavity_guard(
                start,
                end,
                opposite,
                length,
                concavity,
                self.coordinate_scale,
            );
        }
        let maximum = length / concavity;
        let edge_distance = match self.domain {
            TopologyDomain::Cartesian => self.point_to_literal_edge(opposite, start, end)?,
            TopologyDomain::Spherical(frame) => {
                let Some(curve) = NormalDistanceCurve::new(frame, [start, end])? else {
                    return Ok(
                        self.unit_geodesic().segment_length(opposite, start) <= maximum
                            && self
                                .unit_geodesic()
                                .segment_length(start, opposite)
                                .min(self.unit_geodesic().segment_length(opposite, end))
                                < maximum,
                    );
                };
                self.point_to_normal_arc(opposite, &curve)?
            },
            TopologyDomain::Chart(_) => unreachable!("Chart hulls are rejected at admission"),
        };
        let endpoint_distance = self
            .unit_geodesic()
            .segment_length(start, opposite)
            .min(self.unit_geodesic().segment_length(opposite, end));
        Ok(edge_distance <= maximum && endpoint_distance < maximum)
    }
}

/// Compare coordinate-plane guards without overflowing on finite source coordinates.
fn coordinate_concavity_guard(
    start: Point,
    end: Point,
    opposite: Point,
    length: f64,
    concavity: f64,
    coordinate_scale: f64,
) -> Result<bool> {
    if concavity == 0.0 {
        return Ok(true);
    }
    let maximum = length / concavity;
    let segment = Segment {
        start: start.xy(),
        end: end.xy(),
    };
    let edge_distance = point_segment_selection(opposite.xy(), segment)?
        .distance_key(opposite.xy(), segment)
        .scaled_distance(coordinate_scale)?;
    let endpoint_distance = point_pair_distance_key(start.xy(), opposite.xy())
        .scaled_distance(coordinate_scale)?
        .min(point_pair_distance_key(opposite.xy(), end.xy()).scaled_distance(coordinate_scale)?);
    Ok(edge_distance <= maximum && endpoint_distance < maximum)
}

/// Keep coordinate distances below a safe binary64 magnitude with one common
/// positive scale; topology and source coordinates remain unchanged.
fn coordinate_scale(sites: &[Point]) -> f64 {
    let maximum = sites.iter().fold(0.0_f64, |maximum, point| {
        maximum.max(point.x.abs()).max(point.y.abs())
    });
    let coordinate_limit = f64::MAX.sqrt() * 0.25;
    if maximum > coordinate_limit {
        coordinate_limit / maximum
    } else {
        1.0
    }
}

/// Compare `length * metric_scale / coordinate_scale <= threshold` without
/// overflowing the scale ratio on extreme but admitted units.
fn exact_scaled_threshold(
    length: f64,
    metric_scale: f64,
    coordinate_scale: f64,
    threshold: f64,
) -> Result<bool> {
    let measured =
        ExactRational::from_f64(length).try_product(&ExactRational::from_f64(metric_scale))?;
    let allowed = ExactRational::from_f64(threshold)
        .try_product(&ExactRational::from_f64(coordinate_scale))?;
    measured.try_cmp(&allowed).map(std::cmp::Ordering::is_le)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{SelectedSphere, SphereRadius};

    #[test]
    fn planar_geographic_physical_hull_measures_the_complete_literal_turn() {
        // The hull is already operating on an admitted unit measuring sphere.
        // Its literal source edge must take a full turn rather than normalize
        // equal physical endpoints to a zero-length edge.
        let radius = SphereRadius::new(1.0).unwrap();
        let geodesic = GeodesicMetric::from_retained(
            "OGC:CRS84",
            crate::geographic::GeographicFrame::crs84(),
            radius.get(),
            0.0,
            Some(radius),
        )
        .unwrap();
        let model = MetricModel::Geodesic {
            crs: std::sync::Arc::clone(&geodesic.crs),
            frame: geodesic.frame,
            state: std::sync::Arc::clone(&geodesic.state),
            sphere: Some(SelectedSphere::Radius(radius)),
        };
        let unit_geodesic = geodesic.unit_surface();
        let mut metric = SelectedHullMetric::new(
            &model,
            TopologyDomain::Cartesian,
            Some(&geodesic),
            Some(&unit_geodesic),
        )
        .unwrap();
        let start = Point::new_raw_xy(0.0, 0.0);
        let end = Point::new_raw_xy(360.0, 0.0);

        let length = metric.edge_length(start, end).unwrap();
        let distance = metric
            .point_to_literal_edge(Point::new_raw_xy(180.0, 0.0), start, end)
            .unwrap();

        assert!((length - std::f64::consts::TAU).abs() < 1e-14);
        assert_eq!(distance, 0.0);
    }
}
