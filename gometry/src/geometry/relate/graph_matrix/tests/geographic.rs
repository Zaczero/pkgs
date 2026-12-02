#[test]
fn prepared_geographic_point_membership_reuses_seam_topology() {
    let shape = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(175.0, 60.0),
                Point::new_raw_xy(-175.0, 62.0),
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    let plan = PreparedPlan::new(shape);
    let cache = crate::geometry::FrameDependentCaches::default();
    let prepared = GeographicPrepared::try_new(&plan, &cache, GeographicFrame::crs84()).unwrap();
    assert!(
        !prepared
            .point_covers(Point::new_raw_xy(180.0, 30.0))
            .unwrap()
    );
    assert_eq!(plan.geographic_exact_topology_builds(), 0);
    let queries = prepared
        .prepare_point_membership(7, PointMembership::BoundaryInclusive)
        .unwrap();
    for longitude in [180.0, -180.0, 540.0] {
        assert!(queries.query(Point::new_raw_xy(longitude, 61.0)).unwrap());
        assert!(!queries.query(Point::new_raw_xy(longitude, 61.25)).unwrap());
        assert!(
            prepared
                .point_covers(Point::new_raw_xy(longitude, 61.0))
                .unwrap()
        );
        assert!(
            !prepared
                .point_covers(Point::new_raw_xy(longitude, 61.25))
                .unwrap()
        );
    }
    assert_eq!(plan.geographic_exact_topology_builds(), 1);
}
#[test]
fn prepared_geographic_point_membership_uses_the_open_chart() {
    let plan = PreparedPlan::new(Shape::Polygon(donut()));
    let cache = crate::geometry::FrameDependentCaches::default();
    let prepared = GeographicPrepared::try_new(&plan, &cache, GeographicFrame::crs84()).unwrap();
    let queries = prepared
        .prepare_point_membership(7, PointMembership::BoundaryInclusive)
        .unwrap();
    for (point, covered) in [
        (Point::new_raw_xy(1.0, 1.0), true),
        (Point::new_raw_xy(361.0, 1.0), true),
        (Point::new_raw_xy(5.0, 5.0), false),
        (Point::new_raw_xy(3.0, 5.0), true),
        (Point::new_raw_xy(20.0, 20.0), false),
    ] {
        assert_eq!(prepared.point_covers(point).unwrap(), covered);
        assert_eq!(queries.query(point).unwrap(), covered);
    }
    assert_eq!(plan.geographic_exact_topology_builds(), 0);
}

#[rstest::rstest]
#[case::spur("POLYGON ((0 0,4 0,4 4,2 4,2 7,2 4,0 4,0 0))", "LINESTRING (1 6,3 6)")]
#[case::erased(
    "POLYGON ((0 0,4 0,4 4,0 4,0 0),(0 0,4 0,4 4,0 4,0 0))",
    "POLYGON ((-1 -1,5 -1,5 5,-1 5,-1 -1))"
)]
#[case::external_hole(
    "POLYGON ((0 0,4 0,4 4,0 4,0 0),(8 8,9 8,9 9,8 9,8 8))",
    "POLYGON ((7 7,10 7,10 10,7 10,7 7))"
)]
#[case::bow_tie("POLYGON ((0 0,4 4,0 4,4 0,0 0))", "POLYGON ((1 1,3 1,3 3,1 3,1 1))")]
#[case::twice_wound(
    "POLYGON ((0 0,4 0,4 4,0 4,0 0,4 0,4 4,0 4,0 0))",
    "POLYGON ((1 1,2 1,2 2,1 2,1 1))"
)]
#[case::collapsed("MULTIPOLYGON (EMPTY,((0 0,2 2,4 4,0 0)))", "LINESTRING (0 2,2 0)")]
#[case::hole(
    "POLYGON ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))",
    "POLYGON ((4 4,6 4,6 6,4 6,4 4))"
)]
#[case::touching_hole(
    "POLYGON ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))",
    "POLYGON ((3 4,6 4,6 6,3 6,3 4))"
)]
#[case::empty("POLYGON EMPTY", "LINESTRING (0 0,1 1)")]
#[case::crossing("LINESTRING (0 0,3 1)", "LINESTRING (1 -1,1 1)")]
fn ordinary_chart_queries_match_exact_partition(
    #[case] left: &str,
    #[case] right: &str,
    #[values(false, true)] reverse: bool,
) {
    use crate::predicates::engine::{
        FixedPredicate, Predicate, PreparedTopologyPair, predicate_matrix_value,
        topology_scalar_pair, topology_scalar_pattern,
    };
    let (left, right) = if reverse {
        (right, left)
    } else {
        (left, right)
    };
    let left = PreparedPlan::new(crate::io::parse_wkt(left).unwrap());
    let right = PreparedPlan::new(crate::io::parse_wkt(right).unwrap());
    let oracle = partition_relate_data(&left, &right).unwrap();
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    let frame = GeographicFrame::crs84();
    let left_geo = GeographicPrepared::try_new(&left, &left_cache, frame).unwrap();
    let right_geo = GeographicPrepared::try_new(&right, &right_cache, frame).unwrap();
    let pair = PreparedTopologyPair::from_geographic(left_geo, right_geo);
    assert_eq!(pair.relate().unwrap(), oracle);
    assert_eq!(
        graph_intersects_data_geographic(&left_geo, &right_geo).unwrap(),
        oracle.is_intersects()
    );
    for predicate in Predicate::ALL {
        let spec = predicate.spec();
        let expected = predicate_matrix_value(&spec, oracle);
        assert_eq!(
            topology_scalar_pair(&spec, &pair).unwrap(),
            expected,
            "{predicate:?}"
        );
        let fixed = FixedPredicate::new(&spec, &left, true);
        assert_eq!(
            fixed.geographic(left_geo, right_geo, 1).unwrap(),
            expected,
            "{predicate:?}: fixed geographic"
        );
        assert_eq!(
            fixed
                .cartesian(
                    storage::ShapeRow::Shape(right.shape()),
                    right.bounds(),
                    1,
                    || Ok(&right)
                )
                .unwrap(),
            expected,
            "{predicate:?}: fixed Cartesian"
        );
    }
    for pattern in ["T********", "FF*FF****", "T*F**F***", "*********"] {
        let pattern = crate::geometry::CompiledPattern::new(pattern).unwrap();
        assert_eq!(
            topology_scalar_pattern(pattern, &pair).unwrap(),
            oracle.matches(pattern)
        );
    }
}

#[rstest::rstest]
#[case::point_1_2("POINT (1 2)", Point::new_raw_xy(361.0, 2.0), true)]
#[case::point_1_2_606c3c65("POINT (1 2)", Point::new_raw_xy(1.0, 2.5), false)]
#[case::linestring_0_0_2_2("LINESTRING (0 0,2 2)", Point::new_raw_xy(1.0, 1.0), true)]
#[case::linestring_0_0_2_2_21e1d96f("LINESTRING (0 0,2 2)", Point::new_raw_xy(1.0, 1.5), false)]
#[case::polygon_0_0_2_2_4_4_0_0("POLYGON ((0 0,2 2,4 4,0 0))", Point::new_raw_xy(1.0, 1.0), true)]
#[case::polygon_0_0_2_2_4_4_0_0_2d201abc(
    "POLYGON ((0 0,2 2,4 4,0 0))",
    Point::new_raw_xy(1.0, 1.5),
    false
)]
#[case::linestring_10_80_10_90("LINESTRING (10 80,10 90)", Point::new_raw_xy(-100.0, 90.0), true)]
#[case::linestring_10_80_10_90_373cfb13("LINESTRING (10 80,10 90)", Point::new_raw_xy(-100.0, 89.0), false)]
fn retained_geographic_queries_match_closed_point_and_line_support(
    #[case] wkt: &'static str,
    #[case] point: Point,
    #[case] covered: bool,
) {
    let plan = PreparedPlan::new(crate::io::parse_wkt(wkt).unwrap());
    let cache = crate::geometry::FrameDependentCaches::default();
    let prepared = GeographicPrepared::try_new(&plan, &cache, GeographicFrame::crs84()).unwrap();
    let queries = prepared
        .prepare_point_membership(7, PointMembership::BoundaryInclusive)
        .unwrap();
    assert_eq!(queries.query(point).unwrap(), covered, "{wkt}");
    assert_eq!(
        prepared
            .exact_topology()
            .unwrap()
            .locate_point(point)
            .unwrap()
            .geometry
            != Loc::Exterior,
        covered,
        "{wkt}: quotient authority"
    );
}
#[rstest::rstest]
#[case::maxx_0_49(0.49, b"212101212")]
#[case::maxx_0_5(0.5, b"212101212")]
#[case::maxx_0_500_000_000_000_000_1(0.500_000_000_000_000_1, b"212101212")]
#[case::maxx_0_51(0.51, b"212101212")]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_near_vertical_box_keeps_planar_boundary_dimension(
    #[case] maxx: f64,
    #[case] expected: &'static [u8],
) {
    let hexagon = Shape::Polygon(polygon(&[
        [1.0, 0.0],
        [0.500_000_000_000_000_1, 0.866_025_403_784_438_6],
        [-0.499_999_999_999_999_8, 0.866_025_403_784_438_7],
        [-1.0, 0.000_000_000_000_000_122_464_679_914_735_32],
        [-0.500_000_000_000_000_4, -0.866_025_403_784_438_4],
        [0.500_000_000_000_000_1, -0.866_025_403_784_438_6],
        [1.0, 0.0],
    ]));

    let rectangle = crate::geometry::geographic_bounds_to_shape(
        Bounds::new(-10.0, -10.0, maxx, 10.0).expect("ordered bounds"),
        crate::crs::info("EPSG:4326")
            .expect("known geographic CRS")
            .geographic_frame()
            .expect("geographic CRS"),
    )
    .expect("geographic rectangle");
    let geographic = graph_relate_shapes_geographic(&hexagon, &rectangle);
    assert_eq!(geographic.0, *expected, "maxx={maxx}");
    assert_eq!(
        graph_relate_shapes_geographic(&rectangle, &hexagon).0,
        geographic.transpose().0,
        "maxx={maxx}: transpose"
    );
    assert_eq!(
        graph_relate_shapes(&hexagon, &rectangle).unwrap().0,
        *expected,
        "maxx={maxx}: planar"
    );
}
#[rstest::rstest]
#[case::disjoint("disjoint", Shape::Polygon(rectangle(-20.0, 0.0, -18.0, 2.0)), Shape::Polygon(rectangle(-16.0, 0.0, -14.0, 2.0)), "FF2FF1212")]
#[case::nested("nested", Shape::Polygon(rectangle(-20.0, 0.0, -10.0, 10.0)), Shape::Polygon(rectangle(-18.0, 2.0, -16.0, 4.0)), "212FF1FF2")]
#[case::overlapping("overlapping", Shape::Polygon(rectangle(-20.0, 0.0, -16.0, 4.0)), Shape::Polygon(rectangle(-18.0, 2.0, -14.0, 6.0)), "212101212")]
#[case::shared_edge("shared edge", Shape::Polygon(rectangle(-20.0, 0.0, -18.0, 2.0)), Shape::Polygon(rectangle(-18.0, 0.0, -16.0, 2.0)), "FF2F11212")]
#[case::shared_corner("shared corner", Shape::Polygon(rectangle(-20.0, 0.0, -18.0, 2.0)), Shape::Polygon(rectangle(-18.0, 2.0, -16.0, 4.0)), "FF2F01212")]
#[case::hole(
    "hole",
    Shape::Polygon(donut()),
    Shape::Polygon(rectangle(2.0, 2.0, 5.0, 5.0)),
    "212101212"
)]
#[case::multipolygon(
    "multipolygon",
    Shape::MultiPolygon(
        vec![
            rectangle(-10.0, -10.0, -6.0, -6.0),
            rectangle(-4.0, -10.0, 0.0, -6.0),
        ]
        .into(),
    ),
    Shape::Polygon(rectangle(-8.0, -8.0, -2.0, -4.0)),
    "212101212"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_relation_matches_known_matrices(
    #[case] name: &str,
    #[case] left: Shape,
    #[case] right: Shape,
    #[case] expected: &str,
) {
    let frame = crate::crs::info("EPSG:4326")
        .unwrap()
        .geographic_frame()
        .unwrap();
    let left_plan = PreparedPlan::transient(&left);
    let right_plan = PreparedPlan::transient(&right);
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    let left_prepared =
        GeographicPrepared::try_new(&left_plan, &left_cache, frame).expect("fixture admits");
    let right_prepared =
        GeographicPrepared::try_new(&right_plan, &right_cache, frame).expect("fixture admits");
    assert_eq!(
        left_prepared.chart_route(),
        GeographicTopologyRoute::Cartesian,
        "{name}: left chart route"
    );
    assert_eq!(
        right_prepared.chart_route(),
        GeographicTopologyRoute::Cartesian,
        "{name}: right chart route"
    );
    let q = graph_relate_data_geographic_q(&left_prepared, &right_prepared).unwrap();
    let routed = graph_relate_data_geographic(left_prepared, right_prepared).unwrap();
    assert_eq!(q.text(), expected, "{name}: exact Q matrix");
    assert_eq!(routed.text(), expected, "{name}: routed matrix");
    assert_eq!(
        graph_relate_shapes_geographic(&left, &right).text(),
        expected,
        "{name}: shape dispatch",
    );
}
#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_country_charts_match_q_relation() {
    const COUNTRIES: &str = include_str!("../../../../../fixtures/osm_countries_0_1.geojson");

    let frame = crate::crs::info("EPSG:4326")
        .unwrap()
        .geographic_frame()
        .unwrap();
    let countries: serde_json::Value = serde_json::from_str(COUNTRIES).unwrap();
    let features = countries["features"].as_array().unwrap();
    let mut compared = 0;

    for feature in features {
        let country = feature["properties"]["tags"]["ISO3166-1:alpha2"]
            .as_str()
            .unwrap();
        let shape = crate::io::parse_geojson(&feature["geometry"]).unwrap();
        let plan = PreparedPlan::transient(&shape);
        let cache = crate::geometry::FrameDependentCaches::default();
        let prepared =
            GeographicPrepared::try_new(&plan, &cache, frame).expect("country fixture admits");
        if prepared.chart_route() == GeographicTopologyRoute::Quotient {
            continue;
        }

        let mut probe = None;
        prepared.view().for_each_coordinate(|coordinate| {
            if probe.is_none() {
                let point = coordinate.native_xy();
                probe = Some(Shape::Point(Point::new_raw_xy(point.x, point.y)));
            }
        });
        let probe = probe.unwrap_or_else(|| panic!("{country}: ordinary country has no vertex"));
        let probe_plan = PreparedPlan::transient(&probe);
        let probe_cache = crate::geometry::FrameDependentCaches::default();
        let prepared_probe = GeographicPrepared::try_new(&probe_plan, &probe_cache, frame).unwrap();
        assert_eq!(
            prepared_probe.chart_route(),
            GeographicTopologyRoute::Cartesian,
            "{country}: source vertex chart route"
        );

        let q = graph_relate_data_geographic_q(&prepared, &prepared_probe).unwrap();
        let routed = graph_relate_data_geographic(prepared, prepared_probe).unwrap();
        assert_eq!(routed, q, "{country}: Cartesian route versus Q");
        compared += 1;
    }

    assert!(
        compared > 0,
        "country fixture has no ordinary-chart geometries"
    );
}
#[rstest::rstest]
#[case::seam(
    "seam",
    Shape::Polygon(polygon(&[
        [170.0, 0.0],
        [-170.0, 0.0],
        [-170.0, 10.0],
        [170.0, 10.0],
        [170.0, 0.0],
    ])),
    "FF2FF1212"
)]
#[case::pole("pole", Shape::Polygon(rectangle(10.0, 80.0, 12.0, 90.0)), "FF2FF1212")]
#[case::longitude_360(
    "longitude 360",
    Shape::Polygon(rectangle(350.0, 0.0, 360.0, 2.0)),
    "FF2FF1212"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_pair_q_matches_known_matrices_at_quotient_aliases(
    #[case] name: &str,
    #[case] left: Shape,
    #[case] expected: &str,
) {
    let frame = crate::crs::info("EPSG:4326")
        .unwrap()
        .geographic_frame()
        .unwrap();
    let ordinary = Shape::Polygon(rectangle(10.0, 0.0, 12.0, 2.0));
    let left_plan = PreparedPlan::transient(&left);
    let right_plan = PreparedPlan::transient(&ordinary);
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    let left_prepared =
        GeographicPrepared::try_new(&left_plan, &left_cache, frame).expect("fixture admits");
    let right_prepared =
        GeographicPrepared::try_new(&right_plan, &right_cache, frame).expect("fixture admits");
    assert_eq!(
        left_prepared.chart_route(),
        GeographicTopologyRoute::Quotient,
        "{name}: quotient route",
    );
    assert_eq!(
        right_prepared.chart_route(),
        GeographicTopologyRoute::Cartesian,
        "{name}: ordinary route",
    );
    assert_eq!(
        graph_relate_data_geographic(left_prepared, right_prepared,)
            .unwrap()
            .text(),
        expected,
        "{name}: exact quotient relation",
    );
    assert_eq!(
        graph_relate_shapes_geographic(&ordinary, &left).text(),
        expected,
        "{name}: reverse relation",
    );
}
#[test]
fn geographic_cap_point_matrices_are_stable() {
    let polygon = Shape::Polygon(Polygon::new(
        Ring::from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(170.0, 80.0),
                Point::new_raw_xy(-170.0, 80.0),
                Point::new_raw_xy(-170.0, 90.0),
                Point::new_raw_xy(170.0, 90.0),
                Point::new_raw_xy(170.0, 80.0),
            ])
            .unwrap(),
        )
        .unwrap(),
        Vec::new(),
    ));
    for point in [
        Point::new_raw_xy(180.0, 85.0),
        Point::new_raw_xy(-180.0, 85.0),
        Point::new_raw_xy(179.999, 85.0),
        Point::new_raw_xy(-179.999, 85.0),
    ] {
        assert_eq!(
            graph_relate_shapes_geographic(&polygon, &Shape::Point(point)).text(),
            "0F2FF1FF2"
        );
    }
    for point in [
        Point::new_raw_xy(0.0, 90.0),
        Point::new_raw_xy(90.0, 90.0),
        Point::new_raw_xy(-90.0, 90.0),
    ] {
        assert_eq!(
            graph_relate_shapes_geographic(&polygon, &Shape::Point(point)).text(),
            "FF20F1FF2"
        );
    }
}
#[test]
fn geographic_pole_line_intersects_cap_in_both_orders() {
    let line = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(160.0, 90.0),
                Point::new_raw_xy(180.0, 90.0),
            ])
            .unwrap(),
        )
        .expect("line coordinate sequence must contain at least two vertices"),
    );
    let cap = Shape::Polygon(polygon(&[
        [-10.0, 80.0],
        [10.0, 80.0],
        [10.0, 90.0],
        [-10.0, 90.0],
        [-10.0, 80.0],
    ]));
    assert!(graph_relate_shapes_geographic(&line, &cap).is_intersects());
    assert!(graph_relate_shapes_geographic(&cap, &line).is_intersects());
}
#[test]
fn geographic_pole_cap_vertex_is_boundary() {
    let cap = Shape::Polygon(polygon(&[
        [-10.0, 80.0],
        [10.0, 80.0],
        [10.0, 90.0],
        [-10.0, 90.0],
        [-10.0, 80.0],
    ]));
    let pole = Shape::Point(Point::new_raw_xy(0.0, 90.0));
    assert_eq!(
        graph_relate_shapes_geographic(&cap, &pole).text(),
        "FF20F1FF2"
    );
}
#[test]
fn geographic_split_crossing_keeps_boundary_point_relation() {
    let raw = Shape::Polygon(polygon(&[
        [170.0, 40.0],
        [-170.0, 40.0],
        [-170.0, 50.0],
        [170.0, 50.0],
        [170.0, 40.0],
    ]));
    let split = raw.split_antimeridian().expect("crossing polygon splits");
    let point = Shape::Point(Point::new_raw_xy(170.0, 40.0));
    let raw_point_relation = graph_relate_shapes_geographic(&raw, &point).text();
    let split_point_relation = graph_relate_shapes_geographic(&split, &point).text();
    assert_eq!(raw_point_relation, "FF20F1FF2");
    assert_eq!(split_point_relation, raw_point_relation);
    let probe = Shape::Polygon(rectangle(172.0, 42.0, 178.0, 48.0));
    let raw_probe_relation = graph_relate_shapes_geographic(&raw, &probe).text();
    let split_probe_relation = graph_relate_shapes_geographic(&split, &probe).text();
    assert_eq!(raw_probe_relation, "212FF1FF2");
    assert_eq!(split_probe_relation, raw_probe_relation);
}
#[rstest::rstest]
#[case::adjacent_interior(
    {
        let left = Shape::Polygon(rectangle(0.0, 0.0, 1.0, 1.0));
        let right = Shape::Polygon(rectangle(1.0, 0.0, 2.0, 1.0));
        Shape::geometry_collection(vec![left, right]).expect("valid collection")
    },
    Point::new_raw_xy(1.0, 0.5),
    "0F2FF1FF2"
)]
#[case::adjacent_boundary(
    {
        let left = Shape::Polygon(rectangle(0.0, 0.0, 1.0, 1.0));
        let right = Shape::Polygon(rectangle(1.0, 0.0, 2.0, 1.0));
        Shape::geometry_collection(vec![left, right]).expect("valid collection")
    },
    Point::new_raw_xy(1.0, 0.0),
    "FF20F1FF2"
)]
#[case::duplicates(
    {
        let left = Shape::Polygon(rectangle(0.0, 0.0, 1.0, 1.0));
        let right = Shape::Polygon(rectangle(1.0, 0.0, 2.0, 1.0));
        Shape::geometry_collection(vec![left.clone(), left.clone(), left, right])
            .expect("test collection is valid")
    },
    Point::new_raw_xy(1.0, 0.5),
    "0F2FF1FF2"
)]
#[case::pinch(
    Shape::geometry_collection(vec![
        Shape::Polygon(Polygon::new(
            Ring::from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(-2.0, -1.0),
                    Point::new_raw_xy(-2.0, 1.0),
                    Point::new_raw_xy(0.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
            Vec::new(),
        )),
        Shape::Polygon(Polygon::new(
            Ring::from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(2.0, 1.0),
                    Point::new_raw_xy(2.0, -1.0),
                    Point::new_raw_xy(0.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
            Vec::new(),
        )),
    ])
    .expect("test collection is valid"),
    Point::new_raw_xy(0.0, 0.0),
    "FF20F1FF2"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_aggregate_contacts_use_quotient_face_locations(
    #[case] geometry: Shape,
    #[case] point: Point,
    #[case] expected: &str,
) {
    let frame = crate::crs::info("EPSG:4326")
        .unwrap()
        .geographic_frame()
        .unwrap();
    let geometry = &geometry;
    let point = Shape::Point(point);
    assert_eq!(
        graph_relate_shapes_geographic(geometry, &point).text(),
        expected
    );
    let left = PreparedPlan::new(geometry.clone());
    let right = PreparedPlan::new(point);
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    assert_eq!(
        graph_relate_data_geographic(
            GeographicPrepared::try_new(&left, &left_cache, frame).expect("fixture admits"),
            GeographicPrepared::try_new(&right, &right_cache, frame).expect("fixture admits"),
        )
        .unwrap()
        .text(),
        expected
    );
}
#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_grad_pole_aliases_match_after_native_latitude_admission() {
    let frame = crate::crs::info("EPSG:4807")
        .unwrap()
        .geographic_frame()
        .unwrap();
    let pole = 100.0;
    assert_eq!(frame.pole(), pole);
    for (latitude, exterior, rejected) in [
        (pole, pole.next_up(), pole.next_up().next_up()),
        (-pole, (-pole).next_down(), (-pole).next_down().next_down()),
    ] {
        let left = PreparedPlan::new(Shape::Point(Point::new_raw_xy(0.0, exterior)));
        let right = PreparedPlan::new(Shape::Point(Point::new_raw_xy(200.0, latitude)));
        let left_cache = crate::geometry::FrameDependentCaches::default();
        let right_cache = crate::geometry::FrameDependentCaches::default();
        assert!(
            graph_relate_data_geographic(
                GeographicPrepared::try_new(&left, &left_cache, frame)
                    .expect("one exterior native ULP admits"),
                GeographicPrepared::try_new(&right, &right_cache, frame)
                    .expect("native pole admits"),
            )
            .unwrap()
            .is_intersects()
        );
        let Err(crate::geographic::GeographicError::LatitudeOutOfRange { .. }) =
            crate::geographic::Latitude::try_new(frame, rejected)
        else {
            panic!("the second exterior native ULP must be rejected");
        };
    }
}
#[rstest::rstest]
#[case::ordinary(
    Shape::geometry_collection(vec![
        Shape::Polygon(rectangle(0.0, 0.0, 2.0, 2.0)),
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(-1.0, 1.0),
                    Point::new_raw_xy(1.0, 1.0),
                    Point::new_raw_xy(3.0, 1.0),
                ])
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        ),
        Shape::Point(Point::new_raw_xy(1.0, 1.0)),
    ])
    .expect("test collection is valid"),
    Shape::geometry_collection(vec![
        Shape::Polygon(rectangle(1.0, -1.0, 3.0, 1.0)),
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(1.0, 1.0),
                    Point::new_raw_xy(1.0, 3.0),
                ])
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        ),
    ])
    .expect("test collection is valid"),
    "212101212"
)]
#[case::seam(
    Shape::geometry_collection(vec![
        Shape::Polygon(polygon(&[
            [170.0, 0.0],
            [-170.0, 0.0],
            [-170.0, 10.0],
            [170.0, 10.0],
            [170.0, 0.0],
        ])),
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(175.0, 5.0),
                    Point::new_raw_xy(180.0, 5.0),
                    Point::new_raw_xy(-175.0, 5.0),
                ])
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        ),
        Shape::Point(Point::new_raw_xy(180.0, 5.0)),
    ])
    .expect("test collection is valid"),
    Shape::geometry_collection(vec![
        Shape::Polygon(rectangle(175.0, -5.0, 179.0, 5.0)),
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(180.0, 5.0),
                    Point::new_raw_xy(180.0, 15.0),
                ])
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        ),
    ])
    .expect("test collection is valid"),
    "212101212"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn mixed_geographic_relation_keeps_known_area_and_curve_cells(
    #[case] left: Shape,
    #[case] right: Shape,
    #[case] expected: &str,
) {
    let frame = crate::crs::info("EPSG:4326")
        .expect("EPSG:4326 must be available")
        .geographic_frame()
        .expect("EPSG:4326 must have a geographic frame");
    let left = &left;
    let right = &right;
    let direct = graph_relate_shapes_geographic(left, right);
    assert_eq!(direct.text(), expected);
    assert_eq!(
        graph_relate_shapes_geographic(right, left).text(),
        direct.transpose().text(),
    );

    let left_plan = PreparedPlan::transient(left);
    let right_plan = PreparedPlan::transient(right);
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    let left_prepared =
        GeographicPrepared::try_new(&left_plan, &left_cache, frame).expect("fixture admits");
    let right_prepared =
        GeographicPrepared::try_new(&right_plan, &right_cache, frame).expect("fixture admits");
    assert_eq!(
        graph_relate_data_geographic_q(&left_prepared, &right_prepared)
            .unwrap()
            .text(),
        expected,
    );
    assert_eq!(
        graph_relate_data_geographic(left_prepared, right_prepared)
            .unwrap()
            .text(),
        expected,
    );
}
#[rstest::rstest]
#[case::ordinary("ordinary", [[0.0, 0.0], [10.0, 0.0]], 5.0)]
#[case::seam_crossing("seam-crossing", [[170.0, 0.0], [-170.0, 0.0]], 175.0)]
fn geographic_point_on_line_interior_is_an_exact_curve_contact(
    #[case] name: &'static str,
    #[case] coordinates: [[f64; 2]; 2],
    #[case] x: f64,
) {
    let line = line(&coordinates);
    let point = Shape::Point(Point::new_raw_xy(x, 0.0));
    assert_eq!(
        graph_relate_shapes_geographic(&line, &point).text(),
        "0F1FF0FF2",
        "{name} line interior contact"
    );
}
#[test]
fn geographic_shared_multiline_endpoint_is_not_a_boundary() {
    let lines = Shape::geometry_collection(vec![
        line(&[[0.0, 0.0], [1.0, 0.0]]),
        line(&[[1.0, 0.0], [2.0, 0.0]]),
    ])
    .unwrap();
    let junction = Shape::Point(Point::new_raw_xy(1.0, 0.0));
    assert_eq!(
        graph_relate_shapes_geographic(&lines, &junction).text(),
        "0F1FF0FF2"
    );
}
#[test]
fn whole_surface_relations_and_point_queries() {
    let full = Shape::Polygon(Polygon::full());
    let point = Shape::Point(Point::new_raw_xy(1.0, 1.0));
    let line = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[Point::new_raw_xy(1.0, 1.0), Point::new_raw_xy(2.0, 1.0)])
                .unwrap(),
        )
        .unwrap(),
    );
    for (other, expected) in [
        (&point, "0F2FFFFFF"),
        (&line, "102FFFFFF"),
        (&full, "2FFFFFFFF"),
    ] {
        assert_eq!(
            graph_relate_shapes_geographic(&full, other).text(),
            expected
        );
    }
    let plan = PreparedPlan::new(full);
    let cache = crate::geometry::FrameDependentCaches::default();
    let prepared = GeographicPrepared::try_new(&plan, &cache, GeographicFrame::crs84()).unwrap();
    assert!(prepared.point_covers(Point::new_raw_xy(1.0, 1.0)).unwrap());
    assert!(
        prepared
            .prepare_point_membership(2, PointMembership::Strict)
            .unwrap()
            .query(Point::new_raw_xy(1.0, 1.0))
            .unwrap()
    );
}
