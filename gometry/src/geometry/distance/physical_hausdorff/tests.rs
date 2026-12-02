//! Closed-support controls through the actual source-domain metric entry point.

use std::f64::consts::{FRAC_PI_2, FRAC_PI_4, PI, SQRT_2};

use crate::broadcast::SimilarityOp;
use crate::crs::{MetricModel, SelectedSphere, SphereRadius, point_edge_test_counters};
use crate::geographic::GeographicFrame;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{FrechetDpScratch, Polygon, Shape, TopologyDomain};

#[test]
fn physical_site_proof_distinguishes_underflow_from_a_period_alias() {
    let frame = GeographicFrame::crs84();
    let origin = crate::geometry::Point::new_raw_xy(0.0, 0.0);
    let tiny = crate::geometry::Point::new_raw_xy(0.0, 1e-322);
    let alias = crate::geometry::Point::new_raw_xy(360.0, 0.0);
    let north = crate::geometry::Point::new_raw_xy(0.0, 90.0);
    let north_alias = crate::geometry::Point::new_raw_xy(180.0, 90.0);
    let near_north = crate::geometry::Point::new_raw_xy(180.0, 90.0_f64.next_down());
    assert!(!frame.same_physical_site(origin, tiny).unwrap());
    assert!(frame.same_physical_site(origin, alias).unwrap());
    assert!(frame.same_physical_site(north, north_alias).unwrap());
    assert!(!frame.same_physical_site(north, near_north).unwrap());
}

fn shape(wkt: &str) -> Shape {
    crate::io::parse_wkt(wkt).expect("valid geometry control")
}

fn surface(wkt: &str, side: SurfaceSide) -> Shape {
    let Shape::Polygon(polygon) = shape(wkt) else {
        panic!("the control is polygonal")
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), side),
        polygon
            .holes()
            .map(|ring| SurfaceRing::new(ring.clone(), side))
            .collect(),
    ))
}

fn sphere(radius: f64) -> MetricModel {
    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("geographic CRS")
    };
    *sphere = Some(SelectedSphere::Radius(SphereRadius::new(radius).unwrap()));
    model
}

fn distance(
    model: &MetricModel,
    domain: TopologyDomain,
    left: &Shape,
    right: &Shape,
    error: Option<f64>,
) -> f64 {
    SimilarityOp::Hausdorff { max_error: error }
        .eval_shapes_at(
            model,
            domain,
            left,
            right,
            0,
            &mut FrechetDpScratch::default(),
        )
        .expect("physical Hausdorff")
}

#[rstest::rstest]
#[case::sphere(true)]
#[case::ellipsoid(false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn long_literal_area_uses_its_selected_latitude_band_for_inscribed_search(
    #[case] spherical_metric: bool,
) {
    use crate::geometry::GeodesicMetric as _;

    let model = if spherical_metric {
        sphere(1_000_000.0)
    } else {
        crate::crs::metric_model(Some("EPSG:4326")).unwrap()
    };
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let source = shape(
        "POLYGON((-0.4631473367146315 39,6.4631473367146315 39,\
         6.4631473367146315 39.2,-0.4631473367146315 39.2,\
         -0.4631473367146315 39))",
    );
    let upper = 0.5
        * metric.segment_length(
            crate::geometry::Point::new_raw_xy(0.0, 39.0),
            crate::geometry::Point::new_raw_xy(0.0, 39.2),
        );
    super::counters::reset();
    super::counters::set_source_evaluation_limit(64);
    let result = crate::geometry::physical_inscribed_circle(
        &metric,
        TopologyDomain::Cartesian,
        &source,
        Some(1.0),
    );
    let probes = super::counters::source_evaluations();
    super::counters::reset();
    let Some(crate::geometry::PhysicalInscribedCircle::Finite {
        center,
        radius,
        axis,
    }) = result.expect("the finite selected area has an inscribed circle")
    else {
        panic!("expected a finite inscribed circle")
    };
    let radius = radius * (metric.geodesic.a / axis);
    assert!(source.contains_point(center));
    assert!(radius <= upper + 0.01, "{radius} exceeds {upper}");
    assert!(radius >= upper - 1.0, "{radius} is below {upper}");
    assert!((1..=64).contains(&probes));
}

#[rstest::rstest]
#[case::small(1e-6)]
#[case::ordinary(7.0)]
#[case::large(1e9)]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn automatic_accuracy_finds_filled_interior_at_each_metric_scale(#[case] radius: f64) {
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    let filled = shape("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))");
    let boundary = shape("LINESTRING(-10 -10,10 -10,10 10,-10 10,-10 -10)");
    // The center has clearance R*10°. Everywhere else one of the horizontal
    // parallels is closer, so this is both an upper bound and an attained value.
    let expected = radius * 10.0_f64.to_radians();
    let actual = distance(&sphere(radius), domain, &filled, &boundary, None);
    assert!(
        (actual - expected).abs() <= expected * 1e-6,
        "{actual} vs {expected}"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn spherical_filled_octant_reaches_its_interior_clearance() {
    let filled = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Left);
    let boundary = shape("LINESTRING(0 0,90 0,0 90,0 0)");
    let model = sphere(7.0);
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let error = 1e-4;
    // In the positive octant the clearance is asin(min(x,y,z)) for a unit
    // direction. Its maximum is attained at (1,1,1)/sqrt(3); the boundary
    // itself has zero clearance and is contained in the filled target.
    let expected = 7.0 * (1.0 / 3.0_f64.sqrt()).asin();
    for (left, right) in [(&filled, &boundary), (&boundary, &filled)] {
        let actual = distance(&model, domain, left, right, Some(error));
        assert!((actual - expected).abs() <= error, "{actual} vs {expected}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn filled_target_membership_and_source_interior_both_affect_symmetric_result() {
    let radius = 7.0;
    let alpha = 10.0_f64.to_radians();
    let model = sphere(radius);
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    let filled = shape("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))");
    let sparse =
        shape("GEOMETRYCOLLECTION(LINESTRING(-10 -10,10 -10,10 10,-10 10,-10 -10),POINT(0 0))");
    let error = 1e-5;
    let actual = distance(&model, domain, &sparse, &filled, Some(error));
    // The planar square-plus-center cover has radius alpha*(2-sqrt(2)).
    // The spherical chart metric is no longer than the corresponding planar
    // route. This independently bounds every point, not just sampled vertices.
    let upper = radius * alpha * (2.0 - SQRT_2);
    let t = SQRT_2 - 1.0;
    let latitude = t * alpha;
    let vertical = (latitude.cos() * ((1.0 - t) * alpha).sin()).asin();
    let horizontal = (1.0 - t) * alpha;
    let center = (latitude.cos() * latitude.cos()).acos();
    let attained_lower = radius * vertical.min(horizontal).min(center);
    assert!(
        actual >= attained_lower - error,
        "{actual} below {attained_lower}"
    );
    assert!(actual <= upper + error, "{actual} above {upper}");
    // Treating the filled target as boundary gives the center clearance
    // radius*alpha, strictly above the independent whole-source upper bound.
    assert!(upper < radius * alpha * 0.8);
}

#[rstest::rstest]
#[case::chart(false)]
#[case::spherical(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn full_keeps_coordinate_free_nonempty_support(#[case] spherical: bool) {
    let frame = GeographicFrame::crs84();
    let domain = if spherical {
        TopologyDomain::Spherical(frame)
    } else {
        TopologyDomain::Chart(frame)
    };
    let model = sphere(7.0);
    let full = Shape::Polygon(Polygon::full());
    let point = shape("POINT(12 23)");
    let pair = shape("MULTIPOINT((0 90),(0 -90))");
    let collection = Shape::geometry_collection(vec![full.clone(), point.clone()]).unwrap();
    assert_eq!(distance(&model, domain, &full, &full, Some(0.0)), 0.0);
    assert_eq!(distance(&model, domain, &full, &collection, Some(0.0)), 0.0);
    assert!((distance(&model, domain, &full, &point, Some(0.0)) - 7.0 * PI).abs() < 1e-8);
    assert!((distance(&model, domain, &full, &pair, Some(0.0)) - 7.0 * FRAC_PI_2).abs() < 1e-8);
}

#[rstest::rstest]
#[case::octant(SurfaceSide::Left, (-1.0 / 3.0_f64.sqrt()).acos())]
#[case::complement(SurfaceSide::Right, (1.0 / 3.0_f64.sqrt()).asin())]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn full_sphere_searches_the_complete_selected_target(
    #[case] side: SurfaceSide,
    #[case] expected_angle: f64,
) {
    let target = surface("POLYGON((0 0,90 0,0 90,0 0))", side);
    let full = Shape::Polygon(Polygon::full());
    let model = sphere(7.0);
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let error = 1e-5;
    let actual = distance(&model, domain, &full, &target, Some(error));
    assert!(
        (actual - 7.0 * expected_angle).abs() <= error,
        "{actual} vs {expected_angle}"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn full_polar_pair_keeps_a_finite_half_meridian_when_the_diameter_overflows() {
    let radius = 1e308;
    let model = sphere(radius);
    let frame = GeographicFrame::crs84();
    let full = Shape::Polygon(Polygon::full());
    let poles = shape("MULTIPOINT((0 90),(0 -90))");
    for domain in [
        TopologyDomain::Chart(frame),
        TopologyDomain::Spherical(frame),
    ] {
        let actual = distance(&model, domain, &full, &poles, Some(0.0));
        assert!(actual.is_finite());
        // Divide first so the comparison itself cannot overflow.
        assert!((actual / radius - FRAC_PI_2).abs() < 1e-12);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn full_oblate_polar_pair_uses_meridian_not_spherical_antipodal_reduction() {
    let model = crate::crs::metric_model(Some("+proj=longlat +a=7 +b=6.9 +type=crs")).unwrap();
    let frame = GeographicFrame::crs84();
    let full = Shape::Polygon(Polygon::full());
    let poles = shape("MULTIPOINT((0 90),(0 -90))");
    // Independent Simpson integration of the meridian curvature radius.
    let eccentricity_squared = 1.0 - (6.9_f64 / 7.0).powi(2);
    let step = FRAC_PI_2 / 256.0;
    let mut sum = 0.0;
    for index in 0..=256_u32 {
        let latitude = f64::from(index) * step;
        let weight = if index == 0 || index == 256 {
            1.0
        } else if index % 2 == 0 {
            2.0
        } else {
            4.0
        };
        sum += weight * 7.0 * (1.0 - eccentricity_squared)
            / (1.0 - eccentricity_squared * latitude.sin().powi(2)).powf(1.5);
    }
    let equator_to_pole = step * sum / 3.0;
    for domain in [
        TopologyDomain::Chart(frame),
        TopologyDomain::Spherical(frame),
    ] {
        let actual = distance(&model, domain, &full, &poles, Some(0.0));
        assert!((actual - equator_to_pole).abs() < 1e-7);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn physical_measurement_preserves_literal_longitude_travel() {
    let model = sphere(7.0);
    let frame = GeographicFrame::crs84();
    let source = shape("LINESTRING(170 0,-170 0)");
    let target = shape("POINT(0 0)");
    let literal = distance(
        &model,
        TopologyDomain::Cartesian,
        &source,
        &target,
        Some(1e-5),
    );
    let chart = distance(
        &model,
        TopologyDomain::Chart(frame),
        &source,
        &target,
        Some(1e-5),
    );
    let spherical = distance(
        &model,
        TopologyDomain::Spherical(frame),
        &source,
        &target,
        Some(1e-5),
    );
    assert!((literal - 7.0 * 170.0_f64.to_radians()).abs() < 1e-5);
    assert!((chart - 7.0 * PI).abs() < 1e-5);
    assert!((spherical - 7.0 * PI).abs() < 1e-5);
}

#[rstest::rstest]
#[case::literal(false)]
#[case::chart(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn parallel_copy_correspondence_closes_without_a_source_interval_lattice(#[case] chart: bool) {
    use crate::geometry::GeodesicMetric as _;

    let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let source = shape("LINESTRING(10 60,12.5 60)");
    let expected = metric.segment_length(
        crate::geometry::Point::new_raw_xy(10.0, 60.0),
        crate::geometry::Point::new_raw_xy(10.0, 60.01),
    );
    let domain = if chart {
        TopologyDomain::Chart(metric.frame)
    } else {
        TopologyDomain::Cartesian
    };
    for offset in [0.0, 1e-9, 1e-6] {
        let target = shape(&format!(
            "LINESTRING({} 60.01,{} 60.01)",
            10.0 + offset,
            12.5 + offset,
        ));
        super::counters::reset();
        super::counters::set_source_evaluation_limit(64);
        point_edge_test_counters::reset();
        point_edge_test_counters::set_sample_limit(4096);
        let result = SimilarityOp::Hausdorff { max_error: None }.eval_shapes_at(
            &model,
            domain,
            &source,
            &target,
            0,
            &mut FrechetDpScratch::default(),
        );
        let sources = super::counters::source_evaluations();
        let samples = point_edge_test_counters::samples();
        super::counters::reset();
        point_edge_test_counters::reset();
        let actual = result.expect("a bounded parallel correspondence closes");
        assert!((actual - expected).abs() <= 0.010_000_001);
        assert!(sources <= 64);
        assert!(samples <= 4096);
    }
}

#[rstest::rstest]
#[case::degrees(false)]
#[case::grads(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn complete_parallel_turns_close_with_a_retained_target_traversal(#[case] grad: bool) {
    use crate::geometry::GeodesicMetric as _;

    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    if grad {
        let factor = crate::geographic::AngularFactor::try_new("grad", PI / 200.0).unwrap();
        let MetricModel::Geodesic { frame, .. } = &mut model else {
            panic!("the geographic metric has a native frame");
        };
        *frame = GeographicFrame::try_new(factor, factor, 0.0).unwrap();
    }
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let frame = metric.frame;
    let start = frame
        .point_from_geodesic(crate::geometry::Point::new_raw_xy(10.0, 60.0))
        .unwrap();
    let target_start = frame
        .point_from_geodesic(crate::geometry::Point::new_raw_xy(10.0, 60.01))
        .unwrap();
    let end = start.x + frame.longitude().period();
    let target_end = target_start.x + frame.longitude().period();
    let source = shape(&format!(
        "LINESTRING({} {},{end} {})",
        start.x, start.y, start.y
    ));
    let expected = metric.segment_length(start, target_start);
    for reverse in [false, true] {
        let (first, last) = if reverse {
            (target_end, target_start.x)
        } else {
            (target_start.x, target_end)
        };
        let target = shape(&format!(
            "LINESTRING({first} {},{last} {})",
            target_start.y, target_start.y
        ));
        super::counters::reset();
        super::counters::set_source_evaluation_limit(64);
        point_edge_test_counters::reset();
        point_edge_test_counters::set_sample_limit(4096);
        let result = SimilarityOp::Hausdorff { max_error: None }.eval_shapes_at(
            &model,
            TopologyDomain::Cartesian,
            &source,
            &target,
            0,
            &mut FrechetDpScratch::default(),
        );
        let sources = super::counters::source_evaluations();
        let samples = point_edge_test_counters::samples();
        super::counters::reset();
        point_edge_test_counters::reset();
        let actual = result.expect("the complete full-turn correspondence closes");
        assert!((actual - expected).abs() <= 0.010_000_001);
        assert!(sources <= 64);
        assert!(samples <= 4096);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn normal_minor_arc_is_not_a_retained_parallel() {
    let model = sphere(7.0);
    let frame = GeographicFrame::crs84();
    let source = shape("LINESTRING(-45 45,45 45)");
    let target = shape("MULTIPOINT((-45 45),(45 45),(0 90))");
    let chart = distance(
        &model,
        TopologyDomain::Chart(frame),
        &source,
        &target,
        Some(1e-5),
    );
    let spherical = distance(
        &model,
        TopologyDomain::Spherical(frame),
        &source,
        &target,
        Some(1e-5),
    );
    assert!((chart - 7.0 * FRAC_PI_4).abs() < 1e-5);
    assert!((spherical - 7.0 * (1.0 / 3.0_f64.sqrt()).asin()).abs() < 1e-5);
    assert!(spherical < chart);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn selected_empty_area_does_not_take_an_identity_zero_shortcut() {
    let source = shape("POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))");
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    assert!(distance(&sphere(7.0), domain, &source, &source, Some(0.0)).is_infinite());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn reversed_line_identity_does_not_hide_a_distinct_intermediate_vertex() {
    let source = shape("LINESTRING(-10 30,0 35,15 40)");
    let reverse = shape("LINESTRING(15 40,0 35,-10 30)");
    let different = shape("LINESTRING(15 40,0 36,-10 30)");
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    let metric = sphere(7.0);
    assert_eq!(
        distance(&metric, domain, &source, &reverse, Some(1e-5)),
        0.0
    );
    assert!(distance(&metric, domain, &source, &different, Some(1e-5)) > 0.0);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native topology and PROJ")]
fn antipodal_source_admission_precedes_identity_shortcuts() {
    let source = shape("LINESTRING(0 0,180 0)");
    let error = SimilarityOp::Hausdorff {
        max_error: Some(0.0),
    }
    .eval_shapes_at(
        &sphere(7.0),
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        &source,
        &source,
        0,
        &mut FrechetDpScratch::default(),
    )
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
        )
    ));
}
