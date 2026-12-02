//! Original-feature measurement and model-preserving connector realization.
//!
//! Canonical metric adapters own feature selection and witnesses. Numerical
//! clearance never depends on realizing its connector; construction uses the
//! identical shortest-line admission, refinement and endpoint-field policy.

use super::{Shape, crs};
use crate::geometry::{SourceArcContext, TopologyDomain};

/// Realize the original-feature minimum in the input Space's curve model.
pub(crate) fn metric_minimum_clearance_line(
    metric: &crs::ResolvedMetric,
    domain: TopologyDomain,
    shape: &Shape,
    context: &SourceArcContext<'_, '_>,
) -> crate::error::Result<Shape> {
    match metric {
        crs::ResolvedMetric::Planar { .. } => {
            if !matches!(domain, TopologyDomain::Cartesian) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Cartesian minimum clearance requires a planar Space",
                ));
            }
            shape.minimum_clearance_line()
        },
        crs::ResolvedMetric::Geodesic(metric) => {
            let result = crate::geometry::physical_feature_clearance::<true>(
                shape, domain, metric, context,
            )?;
            super::distance::physical_shortest_connector(
                metric,
                result.pair.as_ref(),
                shape.axes(),
                domain,
            )
        },
    }
}

/// Original-feature separation, independent of connector representation.
pub(crate) fn metric_minimum_clearance(
    metric: &crs::ResolvedMetric,
    domain: TopologyDomain,
    shape: &Shape,
) -> crate::error::Result<f64> {
    match metric {
        crs::ResolvedMetric::Planar { to_metre } => {
            if !matches!(domain, TopologyDomain::Cartesian) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Cartesian minimum clearance requires a planar Space",
                ));
            }
            shape.minimum_clearance_scaled(to_metre.get())
        },
        crs::ResolvedMetric::Geodesic(metric) => {
            Ok(crate::geometry::physical_feature_clearance::<false>(
                shape,
                domain,
                metric,
                &SourceArcContext::cartesian(),
            )?
            .distance)
        },
    }
}

#[cfg(test)]
mod minimum_clearance_computed_edge_tests {
    use geographiclib_rs::InverseGeodesic as _;

    fn metric_minimum_clearance_line(
        model: &crate::crs::MetricModel,
        _crs: Option<&str>,
        shape: &Shape,
    ) -> crate::error::Result<Shape> {
        let metric = crate::crs::GeodesicMetric::from_model(model)?;
        let source = || Ok(&metric);
        let domain = crate::geometry::TopologyDomain::Chart(metric.frame);
        super::metric_minimum_clearance_line(
            &crate::crs::ResolvedMetric::from_model(model)?,
            domain,
            shape,
            &crate::geometry::SourceArcContext::new(domain, Some(&source)),
        )
    }
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordSeq, LineSeq, MultiPoint, Point, Shape};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn minimum_clearance_line_across_the_seam_uses_a_short_connector() {
        let points = [
            Point::new_raw_xy(179.8, 0.0),
            Point::new_raw_xy(-179.8, 0.0),
        ];
        let shape = Shape::MultiPoint(
            MultiPoint::from_coordseq(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
        );
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let output = metric_minimum_clearance_line(&model, Some("EPSG:4326"), &shape).unwrap();
        let Shape::LineString(line) = output else {
            panic!("minimum clearance publishes a line");
        };
        let coordinates = line.as_coords().iter().collect::<Vec<_>>();
        assert!(coordinates.len() >= 2);
        assert!(
            coordinates
                .iter()
                .any(|point| point.x.to_bits() == 179.8_f64.to_bits())
        );
        assert!(
            coordinates
                .iter()
                .any(|point| point.x.to_bits() == (-179.8_f64).to_bits())
        );
        let axis = GeographicFrame::crs84().longitude();
        let step = axis
            .chart_step(coordinates[0].x, coordinates[1].x)
            .unwrap()
            .delta(axis);
        assert!(step.abs() < 1.0, "seam connector step is {step}");
    }
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn minimum_clearance_line_refined_support_uses_original_root_ordinates() {
        fn chart_length(
            geodesic: &geographiclib_rs::Geodesic,
            start: Point,
            end: Point,
            stop: f64,
        ) -> f64 {
            let pieces = 4096_u32;
            let mut length = 0.0;
            let mut previous = start;
            for step in 1..=pieces {
                let parameter = stop * f64::from(step) / f64::from(pieces);
                let next = Point::new_raw_xy(
                    start.x + parameter * (end.x - start.x),
                    start.y + parameter * (end.y - start.y),
                );
                let segment_length: f64 = geodesic.inverse(previous.y, previous.x, next.y, next.x);
                length += segment_length;
                previous = next;
            }
            length
        }

        let root_start = Point::new_raw_axes(
            0.0,
            0.0,
            crate::geometry::ZOrdinate(Some(10.0)),
            crate::geometry::MOrdinate(Some(100.0)),
        );
        let root_end = Point::new_raw_axes(
            1.0,
            1.0,
            crate::geometry::ZOrdinate(Some(210.0)),
            crate::geometry::MOrdinate(Some(500.0)),
        );
        let near_start = Point::new_raw_axes(
            0.5,
            0.5001,
            crate::geometry::ZOrdinate(Some(110.0)),
            crate::geometry::MOrdinate(Some(300.0)),
        );
        let near_end = Point::new_raw_axes(
            0.5002,
            0.5003,
            crate::geometry::ZOrdinate(Some(111.0)),
            crate::geometry::MOrdinate(Some(301.0)),
        );
        let line = |points: [Point; 2]| {
            Shape::LineString(
                LineSeq::try_new(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
            )
        };
        let shape = Shape::geometry_collection(vec![
            line([root_start, root_end]),
            line([near_start, near_end]),
        ])
        .unwrap();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let output = metric_minimum_clearance_line(&model, Some("OGC:CRS84"), &shape).unwrap();
        let Shape::LineString(witness) = output else {
            panic!("minimum clearance publishes a line");
        };
        let coordinates = witness.as_coords().iter().collect::<Vec<_>>();
        let foot = *coordinates
            .last()
            .expect("connector has its target endpoint");
        let parameter = (foot.x - root_start.x) / (root_end.x - root_start.x);
        let geodesic = geographiclib_rs::Geodesic::wgs84();
        let fraction = chart_length(&geodesic, root_start, root_end, parameter)
            / chart_length(&geodesic, root_start, root_end, 1.0);

        assert!((foot.z().unwrap() - (10.0 + 200.0 * fraction)).abs() < 1.0e-8);
        assert!((foot.m().unwrap() - (100.0 + 400.0 * fraction)).abs() < 1.0e-8);
    }
}
