//! Source covers must retain the producer's branch, including complete turns.

use std::f64::consts::{FRAC_PI_4, PI};

use super::*;
use crate::geometry::distance::CirclePointTarget;
use crate::geometry::{XY, same_point};

#[test]
fn selected_chart_source_sites_exclude_constructed_intersections() {
    let shape = crate::io::parse_wkt("MULTILINESTRING ((0 0,2 2),(0 2,2 0))").unwrap();
    let support = LinearSupport::chart(&shape, GeographicFrame::crs84()).unwrap();
    for (x, y) in [(0.0, 0.0), (2.0, 2.0), (0.0, 2.0), (2.0, 0.0)] {
        assert!(
            support
                .chart_sites
                .iter()
                .any(|point| same_point(*point, XY::new(x, y)))
        );
    }
    assert!(
        !support
            .chart_sites
            .iter()
            .any(|point| same_point(*point, XY::new(1.0, 1.0)))
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn selected_chart_span_supplies_a_numerical_witness_not_a_covered_center() {
    use crate::geometry::clearance::ClearanceSource;

    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1.0).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let shape = crate::io::parse_wkt("MULTILINESTRING ((0 0,3 1),(1 -1,1 1))").unwrap();
    let support = LinearSupport::chart(&shape, metric.frame).unwrap();
    let query = |_: Point, _: bool| Ok(false);
    let patch = super::super::LinearSourcePatch::Section {
        section: 0,
        interval: [0.0, 1.0],
    };
    let mut source = super::super::LinearSource::<_, false> {
        support: &support,
        metric: &metric,
        area_query: &query,
        only_section: None,
        covered_center: false,
    };
    let numeric = <super::super::LinearSource<'_, _, false> as ClearanceSource<
        CirclePointTarget<'_>,
    >>::probe(&mut source, &patch)
    .unwrap()
    .unwrap();
    assert!(numeric.selected.is_some());
    assert!(numeric.radius.is_finite());
    assert!(numeric.witness_error <= numeric.radius);

    source.covered_center = true;
    let covered = <super::super::LinearSource<'_, _, false> as ClearanceSource<
        CirclePointTarget<'_>,
    >>::probe(&mut source, &patch)
    .unwrap()
    .unwrap();
    assert!(covered.selected.is_none());
}

#[test]
fn native_probe_error_distinguishes_a_rounded_rational_site() {
    let frame = GeographicFrame::crs84();
    let third = ExactRational::from_f64(1.0)
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let error = native_position_angular_error(
        frame,
        [ExactRational::zero(), third],
        Point::new_raw_xy(0.0, 1.0 / 3.0),
    )
    .unwrap();
    assert!(!error.is_zero());
    let third = ExactRational::from_f64(1.0)
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let exact_port_error = native_positions_angular_error(frame, [ExactRational::zero(), third], [
        ExactRational::zero(),
        ExactRational::from_f64(1.0 / 3.0),
    ])
    .unwrap();
    assert!(!exact_port_error.is_zero());
    let exact = native_position_angular_error(
        frame,
        [ExactRational::zero(), ExactRational::from_f64(0.5)],
        Point::new_raw_xy(0.0, 0.5),
    )
    .unwrap();
    assert!(exact.is_zero());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn threshold_attainment_retains_position_error_but_not_backend_padding() {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.5, 0.0)];
    let point = Point::new_raw_xy(0.0, 2.0_f64.powi(-30));
    let mut section = LinearSection {
        curve: LinearCurve::Literal(source),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::one()],
        construction_angle: None,
    };
    let mut scratch = PointEdgeScratch::new();
    let (attained, _) = section
        .nearest::<false, true, true>(&metric, point, None, &mut scratch)
        .unwrap();
    let endpoint_distance = metric.segment_length(point, source[0]);
    assert_eq!(attained.estimate, endpoint_distance);
    assert_eq!(attained.upper, endpoint_distance);

    let (bounded, _) = section
        .nearest::<false, true, false>(&metric, point, None, &mut scratch)
        .unwrap();
    assert_eq!(bounded.estimate, endpoint_distance);
    assert!(bounded.upper > attained.upper);
    assert_eq!(bounded.lower, attained.lower);

    // Positioning uncertainty is a geometric obligation, independent of the
    // ordinary inverse evaluation used by a positive threshold decision.
    section.construction_angle = Some(Box::new(ExactRational::from_f64(1e-8)));
    let displacement = section.construction_allowance(&metric).unwrap();
    let (displaced, _) = section
        .nearest::<false, true, true>(&metric, point, None, &mut scratch)
        .unwrap();
    assert!(displaced.upper >= endpoint_distance + displacement);
    assert!(displaced.upper > attained.upper);
}

#[test]
fn chart_cover_retains_nonrepresentable_pole_relative_latitudes() {
    let frame = GeographicFrame::crs84();
    let step = 90.0 - 90.0_f64.next_down();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 90.0 - step),
        Point::new_raw_xy(179.0, 90.0),
        frame,
    )
    .unwrap();
    let section = LinearSection {
        curve: LinearCurve::Chart(edge),
        chart_identity: None,
        parameters: [
            ExactRational::from_f64(0.75),
            ExactRational::from_f64(0.875),
        ],
        construction_angle: None,
    };
    let angle = section
        .exact_angular_radius(frame, [0.0, 1.0])
        .unwrap()
        .round()
        .unwrap();
    let latitude_only = (step / 16.0).to_radians();
    assert!(angle > 1.1 * latitude_only);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn selected_chart_nearest_covers_source_parameter_rounding() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let edge = ChartEdge::new(
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(3.0, 1.0),
        metric.frame,
    )
    .unwrap();
    let third = ExactRational::from_f64(1.0)
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let section = LinearSection {
        curve: LinearCurve::Chart(edge),
        chart_identity: None,
        parameters: [third.clone(), ExactRational::one()],
        construction_angle: None,
    };
    let probe = Point::new_raw_xy(1.0, 1.0 / 3.0);
    let angle =
        native_position_angular_error(metric.frame, [ExactRational::from_f64(1.0), third], probe)
            .unwrap();
    let expected_upper = metric.exact_normal_displacement_upper(&angle).unwrap();
    let (bounds, _) = section
        .nearest::<false, false, false>(&metric, probe, None, &mut PointEdgeScratch::new())
        .unwrap();
    assert!(bounds.lower <= expected_upper);
    assert!(bounds.upper >= expected_upper);
    let (threshold, _) = section
        .nearest::<false, false, true>(&metric, probe, None, &mut PointEdgeScratch::new())
        .unwrap();
    assert!(threshold.upper >= expected_upper);
    let view = section.chart_view(&metric, [0.0, 1.0]).unwrap().unwrap();
    assert!(view.displacement >= expected_upper);
}

#[rstest::rstest]
#[case::whole([0.0, 1.0], [10.0, 12.5])]
#[case::selected([0.25, 0.75], [10.625, 11.875])]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn correspondence_view_retains_both_ends_of_a_bounded_original_target(
    #[case] parameters: [f64; 2],
    #[case] longitudes: [f64; 2],
) {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let source = [
        Point::new_raw_xy(10.0, 60.01),
        Point::new_raw_xy(12.5, 60.01),
    ];
    let section = LinearSection {
        curve: LinearCurve::Literal(source),
        chart_identity: None,
        parameters: parameters.map(ExactRational::from_f64),
        construction_angle: None,
    };
    let query = Point::new_raw_xy(11.25, 60.0);
    let point_window = PlanarGeographicPath::from_admitted(metric.frame, &source)
        .nearest_window_between(query, &section.parameters, &mut Unmetered)
        .unwrap();
    assert_eq!(point_window.source_parameters()[1].round().unwrap(), 0.5);
    let view = section.correspondence_view(&metric, query).unwrap();
    assert_eq!(
        view.edge.chart_position(view.parameters[0]).unwrap().x,
        longitudes[0]
    );
    assert_eq!(
        view.edge.chart_position(view.parameters[1]).unwrap().x,
        longitudes[1]
    );
    assert_eq!(view.displacement, 0.0);
}

#[rstest::rstest]
#[case::forward_contact(false, 0.0)]
#[case::reverse_contact(true, 0.0)]
#[case::forward_separation(false, 1.0)]
#[case::reverse_separation(true, 1.0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn huge_literal_nearest_attains_its_metric_value_with_independent_fields(
    #[case] reverse: bool,
    #[case] latitude: f64,
) {
    use crate::geometry::CoordinateAxes;

    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let line = crate::io::parse_wkt(if reverse {
        "LINESTRING ZM (0 0 0 0, 1e18 0 1e18 2e18)"
    } else {
        "LINESTRING ZM (1e18 0 1e18 2e18, 0 0 0 0)"
    })
    .unwrap();
    let query = Point::new_raw_axes(
        48.0,
        latitude,
        crate::geometry::ZOrdinate(Some(99.0)),
        crate::geometry::MOrdinate(Some(999.0)),
    );
    let point = Shape::Point(query);
    let check = |source: Point| {
        assert!((0.0..=1e18).contains(&source.x));
        assert_eq!(source.y, 0.0);
        assert!(
            metric
                .frame
                .same_physical_site(source, Point::new_raw_xy(48.0, 0.0))
                .unwrap()
        );
        // The original coordinate fractions, not a rounded-to-endpoint
        // parameter or the query's independent records, own these fields.
        assert_eq!(source.z(), Some(source.x));
        assert_eq!(source.m(), Some(2.0 * source.x));
        let expected = metric.segment_length(query, Point::new_raw_xy(48.0, 0.0));
        assert_eq!(metric.segment_length(query, source), expected);
    };
    for swapped in [false, true] {
        let (left, right) = if swapped {
            (&point, &line)
        } else {
            (&line, &point)
        };
        let pair = super::super::LiteralPairSearch::<true>::new(left, right, &metric)
            .unwrap()
            .nearest(CoordinateAxes::XYZM)
            .unwrap()
            .unwrap();
        let (source, actual_query) = if swapped { (pair.1, pair.0) } else { pair };
        check(source);
        assert_eq!(actual_query, query);
    }
    let source = super::super::LiteralPointSearch::<true>::new(&line, &metric)
        .unwrap()
        .nearest_point(query, CoordinateAxes::XYZM)
        .unwrap()
        .unwrap();
    check(source);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn literal_nearest_does_not_substitute_a_model_disjoint_query_spelling() {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let line = crate::io::parse_wkt("LINESTRING (360 0,720 0)").unwrap();
    let source = super::super::LiteralPointSearch::<true>::new(&line, &metric)
        .unwrap()
        .nearest_point(
            Point::new_raw_xy(48.0, 0.0),
            crate::geometry::CoordinateAxes::XY,
        )
        .unwrap()
        .unwrap();
    assert!((360.0..=720.0).contains(&source.x));
    assert_eq!(source.y, 0.0);
    assert!(
        metric
            .frame
            .same_physical_site(source, Point::new_raw_xy(48.0, 0.0))
            .unwrap()
    );
}

#[rstest::rstest]
#[case::direct([0.5, 1.0], [0.0, 5e17])]
#[case::shifted([0.25, 0.75], [2.5e17, 7.5e17])]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn selected_huge_literal_witness_keeps_its_original_parameter_window(
    #[case] parameters: [f64; 2],
    #[case] longitudes: [f64; 2],
) {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let line = crate::io::parse_wkt("LINESTRING ZM (1e18 0 1e18 2e18,0 0 0 0)").unwrap();
    let mut support =
        LinearSupport::literal_with_sources::<true>(&line, metric.frame, true).unwrap();
    let section = support.sections.first_mut().expect("the line has support");
    section.parameters = parameters.map(ExactRational::from_f64);
    let parameter = section
        .literal_preimage(Point::new_raw_xy(48.0, 0.0), metric.frame)
        .unwrap()
        .unwrap();
    assert!(parameter.try_cmp(&section.parameters[0]).unwrap().is_ge());
    assert!(parameter.try_cmp(&section.parameters[1]).unwrap().is_le());
    let source = support
        .resolve_literal_section(
            0,
            &parameter,
            crate::geometry::CoordinateAxes::XYZM,
            &metric,
            true,
        )
        .unwrap();
    assert!((longitudes[0]..=longitudes[1]).contains(&source.x));
    assert_eq!(source.z(), Some(source.x));
    assert_eq!(source.m(), Some(2.0 * source.x));
    assert!(
        metric
            .frame
            .same_physical_site(source, Point::new_raw_xy(48.0, 0.0))
            .unwrap()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn source_witness_publication_keeps_practical_rounding_but_rejects_a_lost_phase() {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let ordinary = crate::io::parse_wkt("LINESTRING (360 0,720 0)").unwrap();
    let query = Point::new_raw_xy(48.3, 0.0);
    let source = super::super::LiteralPointSearch::<true>::new(&ordinary, &metric)
        .unwrap()
        .nearest_point(query, crate::geometry::CoordinateAxes::XY)
        .unwrap()
        .unwrap();
    assert!((360.0..=720.0).contains(&source.x));
    assert!(
        metric.segment_length(source, query) <= metric.geodesic_numerical_policy().minimum_gap()
    );

    let narrow = crate::io::parse_wkt("LINESTRING (1e18 0,999999999999999488 0)").unwrap();
    let query = Point::new_raw_xy(48.0, 0.0);
    let measured = super::super::LiteralPointSearch::<false>::new(&narrow, &metric)
        .unwrap()
        .search(query, Some(0.0))
        .unwrap();
    assert_eq!(measured.0, Some(0.0));
    assert_eq!(measured.1, crate::geometry::DwithinOutcome::Within);
    let error = super::super::LiteralPointSearch::<true>::new(&narrow, &metric)
        .unwrap()
        .nearest_point(query, crate::geometry::CoordinateAxes::XY)
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn selected_pole_witness_stays_in_its_literal_interval_with_original_fields() {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let line = crate::io::parse_wkt("LINESTRING ZM (1e18 90 1e18 2e18,0 90 0 0)").unwrap();
    let mut support =
        LinearSupport::literal_with_sources::<true>(&line, metric.frame, true).unwrap();
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let section = support.sections.first_mut().expect("the line has support");
    section.parameters = [
        third.clone(),
        third.try_product(&ExactRational::from_f64(2.0)).unwrap(),
    ];
    let query = Point::new_raw_xy(48.0, 90.0);
    let parameter = section
        .literal_preimage(query, metric.frame)
        .unwrap()
        .unwrap();
    let source = support
        .resolve_literal_section(
            0,
            &parameter,
            crate::geometry::CoordinateAxes::XYZM,
            &metric,
            true,
        )
        .unwrap();
    let lower = ExactRational::from_f64(1e18).try_product(&third).unwrap();
    let upper = lower.try_product(&ExactRational::from_f64(2.0)).unwrap();
    let longitude = ExactRational::from_f64(source.x);
    assert!(longitude.try_cmp(&lower).unwrap().is_ge());
    assert!(longitude.try_cmp(&upper).unwrap().is_le());
    assert!(metric.frame.same_physical_site(source, query).unwrap());
    assert_eq!(source.z(), Some(source.x));
    assert_eq!(source.m(), Some(2.0 * source.x));
}

#[test]
fn literal_source_probe_keeps_the_original_longitude_sheet() {
    let line = crate::io::parse_wkt("LINESTRING (360 0, 361 0)").unwrap();
    let frame = GeographicFrame::crs84();
    let support = LinearSupport::literal(&line, frame).unwrap();
    let section = support.sections.first().expect("line has selected support");
    let (midpoint, selected) = section.source_probe(frame, 0.5, true).unwrap();
    assert!(selected.is_some());
    assert_eq!(midpoint.x, 360.5);
    assert_eq!(midpoint.y, 0.0);
}

#[test]
fn covered_literal_probe_uses_the_published_points_actual_parameter() {
    let third = ExactRational::from_f64(1.0)
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 1.0)]),
        chart_identity: None,
        parameters: [ExactRational::zero(), third.clone()],
        construction_angle: None,
    };
    let (point, covered) = section
        .source_probe(GeographicFrame::crs84(), 1.0, true)
        .unwrap();
    let parameter = covered.expect("the rounded XY remains on the diagonal");
    assert_eq!(point.x, point.y);
    assert!(parameter.try_cmp(&third).unwrap().is_ne());
    assert_eq!(parameter.round().unwrap(), point.x);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn spherical_pair_seed_uses_selected_literal_boundary_sites() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let polygon =
        crate::io::parse_wkt("POLYGON ((0 0, 1e-322 0, 1e-322 1e-322, 0 1e-322, 0 0))").unwrap();
    let support = LinearSupport::literal(&polygon, metric.frame).unwrap();
    let [left, right] = support
        .enclosing_seed_pair(&metric)
        .unwrap()
        .expect("the selected boundary has distinct sites");
    assert_ne!(left.x, right.x);
    assert_ne!(left.y, right.y);
}

#[rstest::rstest]
#[case::complete_turn([0.0, 1.0], PI)]
#[case::quarter_turn([0.0, 0.25], FRAC_PI_4)]
fn angular_cover_uses_retained_displacement_not_endpoint_aliases(
    #[case] interval: [f64; 2],
    #[case] expected: f64,
) {
    let frame = GeographicFrame::crs84();
    let point = Point::new_raw_xy(0.0, 0.0);
    let longitude = frame
        .longitude()
        .retained_native_endpoints(0.0, 0.0, 1)
        .unwrap();
    let section = LinearSection {
        curve: LinearCurve::Chart(
            ChartEdge::from_retained(point, point, frame, longitude).unwrap(),
        ),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let actual = section.angular_radius(frame, interval).unwrap();
    // At the equator the half-interval angle is attained at both ends. Endpoint
    // aliases alone would report zero for this nonstationary retained curve.
    assert!(actual >= expected, "{actual} below {expected}");
    assert!(
        actual <= expected + 16.0 * f64::EPSILON,
        "{actual} above {expected}"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn physical_cover_scales_a_sub_binary64_angular_extent_before_rounding() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-322, 0.0)]),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let cover = section.physical_patch_cover(&metric, [0.0, 1.0]).unwrap();
    let expected = ((1e-322 * 1e308) * std::f64::consts::PI / 180.0) / 2.0;
    assert!(cover >= expected * (1.0 - 1e-14));
    assert!(cover <= expected * 1.001);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn spherical_parallel_section_attains_a_scaled_meridian_lower_bound() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(f64::from_bits(80), 0.0),
        ]),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let point = Point::new_raw_xy(f64::from_bits(40), f64::from_bits(40));
    let (bounds, _) = section
        .nearest::<false, true, false>(&metric, point, Some(0.0), &mut PointEdgeScratch::default())
        .unwrap();
    let expected = ((f64::from_bits(40) * 1e308) * std::f64::consts::PI) / 180.0;
    assert!(bounds.lower > 0.0);
    assert!(bounds.lower <= expected * (1.0 + 1e-14));
    assert!(bounds.upper >= expected * (1.0 - 1e-14));
    assert!((bounds.estimate / expected - 1.0).abs() < 1e-14);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn spherical_small_meridian_section_bounds_the_original_curve_minimum() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(0.0, f64::from_bits(80)),
        ]),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let point = Point::new_raw_xy(f64::from_bits(40), f64::from_bits(40));
    let (bounds, _) = section
        .nearest::<false, true, false>(&metric, point, Some(0.0), &mut PointEdgeScratch::default())
        .unwrap();
    let expected = ((f64::from_bits(40) * 1e308) * std::f64::consts::PI) / 180.0;
    assert!(bounds.lower > 0.0);
    assert!(bounds.lower <= expected * (1.0 + 1e-14));
    assert!(bounds.upper >= expected * (1.0 - 1e-14));
    assert!((bounds.estimate / expected - 1.0).abs() < 1e-14);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn literal_nearest_window_retains_its_original_periodic_visit() {
    use crate::geometry::distance::original_literal_nearest_between;

    let metric =
        GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap()).unwrap();
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(720.0, 0.0)];
    let query = Point::new_raw_xy(30.0, 0.0);
    for (parameters, numerator) in [
        ([ExactRational::zero(), ExactRational::from_f64(0.5)], 1.0),
        ([ExactRational::one(), ExactRational::from_f64(0.5)], 13.0),
    ] {
        let (distance, witness) = original_literal_nearest_between(
            &metric,
            source,
            &parameters,
            query,
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        let (parameter, exact) = witness.expect("the window contains a physical preimage");
        let expected = ExactRational::from_f64(numerator)
            .try_quotient(&ExactRational::from_f64(24.0))
            .unwrap();
        assert!(parameter.try_cmp(&expected).unwrap().is_eq());
        assert!(exact);
        assert_eq!(distance.estimate, 0.0);
        assert_eq!(distance.upper, 0.0);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn chart_nearest_window_keeps_its_issued_half_turn_and_original_limits() {
    use crate::geometry::distance::original_chart_nearest_between;

    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1.0).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let start = Point::new_raw_xy(90.0, 0.0);
    let issued = ChartEdge::new(start, Point::new_raw_xy(270.0, 0.0), metric.frame).unwrap();
    // Reclassifying these canonical endpoints would choose the opposite half
    // turn. The issued edge instead passes east through longitude 180.
    let source = ChartEdge::from_retained(
        start,
        Point::new_raw_xy(-90.0, 0.0),
        metric.frame,
        issued.retained_displacement(),
    )
    .unwrap();
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    for (parameters, expected_parameter, expected_distance) in [
        ([ExactRational::zero(), ExactRational::one()], 0.5, 0.0),
        (
            [ExactRational::from_f64(0.25), ExactRational::zero()],
            0.25,
            FRAC_PI_4,
        ),
        (
            [ExactRational::one(), ExactRational::from_f64(0.75)],
            0.75,
            FRAC_PI_4,
        ),
        ([third.clone(), third.clone()], 1.0 / 3.0, PI / 6.0),
    ] {
        let (bounds, witness) = original_chart_nearest_between(
            &metric,
            source,
            &parameters,
            Point::new_raw_xy(180.0, 0.0),
            &mut PointEdgeScratch::default(),
        )
        .unwrap();
        let (parameter, _) = witness.expect("a nonempty original window has a nearest witness");
        // These unit-sphere equatorial arcs have analytic angular distances.
        // Allow binary64 metric evaluation, not a different retained branch.
        assert!((bounds.estimate - expected_distance).abs() < 1e-12);
        assert!((parameter.round().unwrap() - expected_parameter).abs() < 1e-12);
        assert!(bounds.lower <= expected_distance && bounds.upper >= expected_distance);
        if parameters[0].try_cmp(&parameters[1]).unwrap().is_eq() {
            assert!(parameter.try_cmp(&third).unwrap().is_eq());
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn source_probe_distinguishes_exact_and_rounded_positions() {
    let metric =
        GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap()).unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(3.0, 1.0)]),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let midpoint = section.point(metric.frame, 0.5).unwrap();
    assert_eq!(
        section
            .probe_position_error(&metric, 0.5, midpoint)
            .unwrap(),
        0.0
    );
    let fraction = 1.0 / 3.0;
    let rounded = section.point(metric.frame, fraction).unwrap();
    assert!(
        section
            .probe_position_error(&metric, fraction, rounded)
            .unwrap()
            > 0.0
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn section_cover_reaches_both_ends_when_midpoint_rounds_to_one_end() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1.0).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let section = LinearSection {
        curve: LinearCurve::Literal([Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1.0, 0.0)]),
        chart_identity: None,
        parameters: [ExactRational::zero(), ExactRational::from_f64(1.0)],
        construction_angle: None,
    };
    let low = 0.5_f64;
    let high = low.next_up();
    let midpoint = f64::midpoint(low, high);
    let reach = (midpoint - low).max(high - midpoint);
    let expected = reach * std::f64::consts::PI / 180.0;
    let cover = section.physical_patch_cover(&metric, [low, high]).unwrap();
    assert!(cover >= expected * (1.0 - 1e-14));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn native_area_cover_and_split_preserve_a_sub_binary64_angle() {
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1e308).unwrap(),
    ));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let bounds = NativeAreaBounds {
        x: [0.0, 1e-322],
        y: [0.0, 0.0],
    };
    let cover = bounds.physical_radius(&metric).unwrap();
    let expected = ((1e-322 * 1e308) * std::f64::consts::PI / 180.0) / 2.0;
    assert!(cover >= expected * (1.0 - 1e-14));
    assert!(cover <= expected * 1.001);
    let [left, right] = bounds.split(metric.frame).unwrap().unwrap();
    assert!(left.x[1] > bounds.x[0] && left.x[1] < bounds.x[1]);
    assert_eq!(left.x[1], right.x[0]);
}

#[test]
fn area_physical_preimage_keeps_its_original_longitude_sheet() {
    let frame = GeographicFrame::crs84();
    let polygon =
        crate::io::parse_wkt("POLYGON ((-3 -3,3 -3,3 3,-3 3,-3 -3),(-1 -1,1 -1,1 1,-1 1,-1 -1))")
            .unwrap();
    let support = LinearSupport::literal(&polygon, frame).unwrap();
    let [x, y] = support
        .literal_area_preimage(
            [ExactRational::from_f64(362.0), ExactRational::zero()],
            frame,
        )
        .unwrap()
        .expect("the physical point has an occupied source preimage");
    assert_eq!(x.round().unwrap(), 2.0);
    assert_eq!(y.round().unwrap(), 0.0);
    let [x, _] = support
        .literal_area_preimage(
            [
                ExactRational::from_f64(360.0 * f64::from_bits((1023 + 40) << 52) + 2.0),
                ExactRational::zero(),
            ],
            frame,
        )
        .unwrap()
        .expect("a distant longitude alias retains its exact source preimage");
    assert_eq!(x.round().unwrap(), 2.0);
    assert!(
        support
            .literal_area_preimage(
                [ExactRational::from_f64(360.0), ExactRational::zero()],
                frame,
            )
            .unwrap()
            .is_none(),
        "the hole excludes every longitude alias"
    );
}

#[test]
fn area_pole_preimage_is_on_the_selected_source_boundary() {
    let frame = GeographicFrame::crs84();
    let polygon = crate::io::parse_wkt("POLYGON ((0 80,10 90,20 80,0 80))").unwrap();
    let support = LinearSupport::literal(&polygon, frame).unwrap();
    let [x, y] = support
        .literal_area_preimage(
            [
                ExactRational::from_f64(-70.0),
                ExactRational::from_f64(90.0),
            ],
            frame,
        )
        .unwrap()
        .expect("the pole has a selected source preimage");
    assert_eq!(x.round().unwrap(), 10.0);
    assert_eq!(y.round().unwrap(), 90.0);
}

#[test]
fn area_preimage_checks_other_sheets_when_bounds_span_multiple_turns() {
    let frame = GeographicFrame::crs84();
    let polygon = crate::io::parse_wkt(
        "POLYGON ((-10 -3,730 -3,730 3,-10 3,-10 -3),(359 -1,361 -1,361 1,359 1,359 -1))",
    )
    .unwrap();
    let support = LinearSupport::literal(&polygon, frame).unwrap();
    let [x, y] = support
        .literal_area_preimage(
            [ExactRational::from_f64(360.0), ExactRational::zero()],
            frame,
        )
        .unwrap()
        .expect("another sheet remains in the selected area");
    assert!([0.0, 720.0].contains(&x.round().unwrap()));
    assert_eq!(y.round().unwrap(), 0.0);
}
