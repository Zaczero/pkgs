use crate::Finite;
use crate::crs::RuntimeState;
use crate::crs::geodesic::{
    DistanceMode, EllipsoidMetric, Result, ensure_geographic_lonlat_in_frame,
    with_geographic_metric_erased_at,
};
use crate::geometry::{ChartLineIndex, CoordSeq, MeasureRange, Point, Shape};
#[cfg(test)]
use crate::test_support::linear_reference_counters;

pub(crate) fn with_geographic_coordseq_metric_at<T>(
    crs: &str,
    state: &RuntimeState,
    f: impl FnOnce(&EllipsoidMetric<'_>) -> Result<T>,
) -> Result<T> {
    #[cfg(test)]
    linear_reference_counters::geographic_metric_scope();
    with_geographic_metric_erased_at(crs, &[], state, |error| error, |_, metric| f(metric))
}

pub(crate) fn chart_line_interpolate_coordseq_admitted(
    line: &CoordSeq,
    distance: f64,
    distance_mode: impl Into<DistanceMode>,
    metric: &EllipsoidMetric<'_>,
) -> Result<Point> {
    let distance_mode = distance_mode.into();
    let distance = Finite::try_new("distance", distance)?.get();
    #[cfg(test)]
    linear_reference_counters::coordseq_chart_index_build();
    let index = ChartLineIndex::build_chart_coordseq(line, metric)?;
    index.interpolate_route_position(distance, distance_mode.is_normalized(), metric)
}

pub(crate) fn chart_line_substring_coordseq_admitted(
    line: &CoordSeq,
    range: MeasureRange,
    distance_mode: impl Into<DistanceMode>,
    metric: &EllipsoidMetric<'_>,
) -> Result<Shape> {
    let distance_mode = distance_mode.into();
    #[cfg(test)]
    linear_reference_counters::coordseq_chart_index_build();
    let index = ChartLineIndex::build_chart_coordseq(line, metric)?;
    index.substring(range, distance_mode.is_normalized(), metric)
}

pub(crate) fn chart_line_locate_coordseq_admitted(
    line: &CoordSeq,
    query: Point,
    distance_mode: impl Into<DistanceMode>,
    metric: &EllipsoidMetric<'_>,
) -> Result<f64> {
    let distance_mode = distance_mode.into();
    if !query.x.is_nan() {
        ensure_geographic_lonlat_in_frame(metric.frame(), query.x, query.y)?;
    }
    #[cfg(test)]
    linear_reference_counters::coordseq_chart_index_build();
    let index = ChartLineIndex::build_chart_coordseq(line, metric)?;
    index.locate_chart_point(query, distance_mode.is_normalized(), metric)
}

/// Assign measures by the selected metric on the retained source edges.
/// The original X/Y/Z records are preserved.
pub(crate) fn metric_interpolate_m(
    model: &crate::crs::MetricModel,
    domain: crate::geometry::TopologyDomain,
    shape: &Shape,
    range: crate::geometry::MeasureRange,
    overwrite: bool,
) -> Result<Shape> {
    match model {
        // The M fraction (traveled / total) is scale-invariant, so planar
        // stationing uses raw 2D distance regardless of `to_metre`.
        crate::crs::MetricModel::Planar { .. } => shape.interpolate_m(range, overwrite, |a, b| {
            Ok(crate::geometry::point_distance(a, b))
        }),
        crate::crs::MetricModel::Geodesic { .. } => {
            use crate::geometry::ChartMetric as _;
            let metric = crate::crs::GeodesicMetric::from_selected_model(model)?;
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, shape)?;
            match domain {
                crate::geometry::TopologyDomain::Cartesian => {
                    shape.interpolate_m(range, overwrite, |a, b| {
                        let source = [a, b];
                        let path = crate::geographic::PlanarGeographicPath::from_admitted(
                            metric.frame,
                            &source,
                        );
                        crate::geometry::ExactRational::from_dyadic(
                            metric.literal_path_length(path)?,
                        )
                        .round()
                    })
                },
                crate::geometry::TopologyDomain::Chart(_) => {
                    shape.interpolate_m(range, overwrite, |a, b| {
                        let edge = metric.chart_edge(a, b)?;
                        metric.chart_edge_length(&edge)
                    })
                },
                crate::geometry::TopologyDomain::Spherical(frame) => {
                    shape.interpolate_m(range, overwrite, |a, b| {
                        let Some(arc) =
                            crate::geographic::NormalArc::from_admitted(frame, &[a, b])?
                        else {
                            return Ok(0.0);
                        };
                        crate::geometry::ExactRational::from_dyadic(metric.normal_arc_length(&arc)?)
                            .round()
                    })
                },
            }
        },
    }
}
