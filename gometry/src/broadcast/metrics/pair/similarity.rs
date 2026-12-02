use super::{GeometryArrayStorage, Shape, ShapeCountQuery, TopologyDomain, crs};
use crate::geometry::space::ReinterpretationAdmission;

/// Element-wise zero metric for array-vs-self when both operands share one
/// `Arc<GeometryArrayStorage>`.
pub(crate) fn same_storage_similarity_metric_zeros(storage: &GeometryArrayStorage) -> Vec<f64> {
    storage
        .iter_rows()
        .map(|row| if row.is_empty() { f64::INFINITY } else { 0.0 })
        .collect()
}

/// CRS-aware continuous Hausdorff distance: native linear units on projected
/// frames, raw coordinate units for CRS-free frames, or geodesic meters on a
/// geographic CRS.
pub(crate) fn metric_hausdorff(
    model: &crs::MetricModel,
    domain: TopologyDomain,
    a: &Shape,
    b: &Shape,
    max_error: Option<f64>,
) -> crate::error::Result<f64> {
    // Domain validation BEFORE the identity exit: equal operands with
    // out-of-domain latitude must still raise on a geographic model.
    if let crs::MetricModel::Geodesic { frame, .. } = model {
        crs::ensure_geographic_domain_in_frame(*frame, a)?;
        crs::ensure_geographic_domain_in_frame(*frame, b)?;
    }
    if let TopologyDomain::Spherical(frame) = domain {
        let admission = ReinterpretationAdmission::Spherical(frame);
        admission.row(a.into())?;
        admission.row(b.into())?;
    }
    // Like `distance`, a supremum of infima over an empty operand is infinite.
    if a.is_empty() || b.is_empty() {
        return Ok(f64::INFINITY);
    }
    match model {
        crs::MetricModel::Planar { to_metre } => {
            crate::geometry::hausdorff_distance(a, b, max_error, to_metre.get())
        },
        crs::MetricModel::Geodesic { .. } => {
            let metric = crs::GeodesicMetric::from_model(model)?;
            metric.ensure_measuring_surface()?;
            crate::geometry::geographic_hausdorff_distance(&metric, domain, a, b, max_error)
        },
    }
}

pub(crate) fn metric_frechet_with_scratch(
    model: &crs::MetricModel,
    domain: crate::geometry::TopologyDomain,
    a: &Shape,
    b: &Shape,
    scratch: &mut crate::geometry::FrechetDpScratch,
) -> crate::error::Result<f64> {
    // Domain validation BEFORE the identity exit (same contract as Hausdorff).
    if let crate::geometry::TopologyDomain::Spherical(frame) = domain {
        let admission = ReinterpretationAdmission::Spherical(frame);
        admission.row(a.into())?;
        admission.row(b.into())?;
    } else if let crs::MetricModel::Geodesic { frame, .. } = model {
        crs::ensure_geographic_domain_in_frame(*frame, a)?;
        crs::ensure_geographic_domain_in_frame(*frame, b)?;
    }
    // Emptiness is TOTAL and is decided here, once, for every lane below —
    // planar, geodesic and identity alike. Deciding it per kernel is what let
    // the geodesic arm keep raising after the planar one was fixed, and let an
    // identical pair of empties raise (via `single_linework`'s `EmptyLinework`,
    // a DATA condition) while every non-identical empty pair returned the
    // sentinel. Domain validation stays above it: that is a real error, and an
    // empty shape has no coordinates to validate anyway.
    if a.is_empty() || b.is_empty() {
        return Ok(f64::INFINITY);
    }
    a.single_linework()?;
    b.single_linework()?;
    if a == b {
        if matches!(model, crs::MetricModel::Geodesic { .. }) {
            crs::GeodesicMetric::from_selected_model(model)?;
        }
        return Ok(0.0);
    }
    match model {
        crs::MetricModel::Planar { to_metre } => {
            a.frechet_distance_with_scratch(b, scratch, to_metre.get())
        },
        crs::MetricModel::Geodesic { .. } => {
            let metric = crs::GeodesicMetric::from_selected_model(model)?;
            crs::selected_geodesic_frechet_with_scratch(&metric, a, b, scratch)
        },
    }
}

/// The discrete Fréchet DP is `n · m` cells, so `densify` amplifies
/// quadratically: on a pair of two-vertex lines, `1e-5` is 10¹⁰ cells and
/// `1e-6` is 10¹². Charge only the cells added beyond the original input
/// product, so input-sized work remains uncharged.
fn charge_frechet_dp(original: [&Shape; 2], expanded: [&Shape; 2]) -> crate::error::Result<()> {
    let mut counts = ShapeCountQuery::default();
    let [original_left, original_right] = original;
    let [expanded_left, expanded_right] = expanded;
    crate::geometry::ExpansionBudget::pairwise_growth(
        "frechet_distance",
        "densify",
        [
            counts.coordinates(original_left)?,
            counts.coordinates(original_right)?,
        ],
        [
            counts.coordinates(expanded_left)?,
            counts.coordinates(expanded_right)?,
        ],
    )
}

pub(crate) fn metric_frechet_densified_with_scratch(
    model: &crs::MetricModel,
    domain: crate::geometry::TopologyDomain,
    a: &Shape,
    b: &Shape,
    densify: Option<f64>,
    scratch: &mut crate::geometry::FrechetDpScratch,
) -> crate::error::Result<f64> {
    if a.is_empty() || b.is_empty() || a == b {
        return metric_frechet_with_scratch(model, domain, a, b, scratch);
    }
    match densify {
        None => metric_frechet_with_scratch(model, domain, a, b, scratch),
        Some(fraction) => {
            let original = [a, b];
            let mut budget = crate::geometry::ExpansionBudget::new("frechet_distance", "densify");
            let densified = match model {
                crs::MetricModel::Planar { .. } => {
                    let left = a.single_linework()?;
                    let right = b.single_linework()?;
                    if crate::geometry::same_xy_coordinates(left, right) {
                        return metric_frechet_with_scratch(model, domain, a, b, scratch);
                    }
                    let a = a.force_2d()?;
                    let b = b.force_2d()?;
                    [
                        a.densified_budgeted(fraction, &mut budget)?,
                        b.densified_budgeted(fraction, &mut budget)?,
                    ]
                },
                crs::MetricModel::Geodesic { frame, .. } => {
                    crs::ensure_geographic_domain_in_frame(*frame, a)?;
                    crs::ensure_geographic_domain_in_frame(*frame, b)?;
                    if let crate::geometry::TopologyDomain::Spherical(frame) = domain {
                        let admission = ReinterpretationAdmission::Spherical(frame);
                        admission.row(a.into())?;
                        admission.row(b.into())?;
                    }
                    let left = a.single_linework()?;
                    let right = b.single_linework()?;
                    if crate::geometry::same_xy_coordinates(left, right) {
                        return metric_frechet_with_scratch(model, domain, a, b, scratch);
                    }
                    // Fréchet returns only a number. Densify shared XY source
                    // curves without evaluating or carrying unused Z/M fields.
                    let a = a.force_2d()?;
                    let b = b.force_2d()?;
                    // Equal physical fractions use the selected surface on the
                    // retained curve. Its radius cancels in the station fractions.
                    let metric = crs::GeodesicMetric::from_selected_model(model)?.unit_surface();
                    let geodesic = metric.geodesic.as_ref();
                    let placement = match domain {
                        crate::geometry::TopologyDomain::Cartesian => {
                            crate::geometry::SegmentPlacement::Literal(geodesic, *frame)
                        },
                        crate::geometry::TopologyDomain::Chart(_) => {
                            crate::geometry::SegmentPlacement::Chart(geodesic, *frame, None)
                        },
                        crate::geometry::TopologyDomain::Spherical(_) => {
                            crate::geometry::SegmentPlacement::Spherical(geodesic, *frame, None)
                        },
                    };
                    [
                        a.densified_budgeted_with_placement(fraction, &placement, &mut budget)?,
                        b.densified_budgeted_with_placement(fraction, &placement, &mut budget)?,
                    ]
                },
            };
            charge_frechet_dp(original, densified.each_ref())?;
            let [a, b] = &densified;
            metric_frechet_with_scratch(model, domain, a, b, scratch)
        },
    }
}

#[cfg(test)]
mod same_storage_metric_tests {
    use super::*;
    use crate::geometry::Point;

    #[test]
    fn same_storage_hausdorff_returns_one_zero_per_row() {
        let storage = GeometryArrayStorage::Mixed(vec![
            Shape::Point(Point::new_raw_xy(0.0, 0.0)),
            Shape::Point(Point::new_raw_xy(1.0, 0.0)),
        ]);
        assert_eq!(same_storage_similarity_metric_zeros(&storage), [0.0, 0.0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn same_storage_full_packed_polygon_is_not_empty() {
        use crate::crs::frame::Frame;
        use crate::geometry::space::{GeometryModel, Space};

        let frame = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let values = crate::PyGeometryArray::from_shapes(
            vec![Shape::Polygon(crate::geometry::Polygon::full())],
            frame,
        )
        .unwrap();
        assert!(matches!(values.storage(), GeometryArrayStorage::Packed(_)));
        assert_eq!(same_storage_similarity_metric_zeros(values.storage()), [
            0.0
        ]);
    }
}
