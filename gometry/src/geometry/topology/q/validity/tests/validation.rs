use super::support::{
    box_ring, frame, line, multi_line, multi_polygon, pole_hop, pole_line, polygon, ring, shape,
    signature, signature_from_issue,
};
use crate::geometry::space::DirectedRegionAdmission;
use crate::geometry::topology::q::ExactGeographicTopology;
use crate::geometry::{
    CoordSeq, CoordinateAxes, MOrdinate, MultiMember, MultiPolygon, Point, Polygon, Ring, Shape,
    TopologyDomain, ZOrdinate,
};

#[test]
fn tv_ar_uy_symmetric_difference_order_012_output_is_valid() {
    let wkt =
        include_str!("../../../../../../fixtures/tv-ar-uy-symmetric-difference-order-012.wkt");
    let geometry = crate::io::parse_wkt(wkt).unwrap();
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&geometry, TopologyDomain::Chart(frame()))
            .unwrap(),
        None,
        "the TV/AR/UY symmetric-difference output in operand order [0, 1, 2]"
    );
}

#[rstest::rstest]
#[case::band(false, None, None)]
#[case::complementary_caps(true, None, Some("interior_disconnected"))]
#[case::two_connected_polygon_members(false, Some((20.0, 30.0)), None)]
#[case::one_disconnected_member(true, Some((-5.0, 5.0)), Some("interior_disconnected"))]
fn closed_lift_validity_checks_each_selected_polygon_interior(
    #[case] complement: bool,
    #[case] extra_square: Option<(f64, f64)>,
    #[case] expected: Option<&str>,
) {
    let mut points = vec![
        (0.0, -10.0),
        (120.0, -10.0),
        (240.0, -10.0),
        (360.0, -10.0),
        (360.0, 10.0),
        (240.0, 10.0),
        (120.0, 10.0),
        (0.0, 10.0),
        (0.0, -10.0),
    ];
    if complement {
        points.reverse();
    }
    let band = Polygon::new(ring(&points), Vec::new()).into_directed_surface();
    let source = if let Some((south, north)) = extra_square {
        let square = Polygon::new(ring(&box_ring(40.0, 50.0, south, north)), Vec::new())
            .into_directed_surface();
        Shape::MultiPolygon(
            MultiPolygon::try_new(CoordinateAxes::XY, vec![
                MultiMember::Value(band),
                MultiMember::Value(square),
            ])
            .unwrap(),
        )
    } else {
        Shape::Polygon(band)
    };
    for geometry in [source.clone(), source.reverse().unwrap()] {
        let issue =
            crate::geometry::validate_shape_in_frame(&geometry, TopologyDomain::Chart(frame()))
                .unwrap();
        assert_eq!(issue.map(|issue| issue.code), expected);
    }
}

#[rstest::rstest]
#[case::outside_hole(
    "POLYGON((170 0,190 0,190 2,170 2,170 0),(172 3,178 3,178 4,172 4,172 3))",
    "hole_outside_shell"
)]
#[case::nested_holes(
    "POLYGON((170 0,190 0,190 10,170 10,170 0),(172 2,178 2,178 8,172 8,172 2),(174 4,176 4,176 6,174 6,174 4))",
    "hole_overlap"
)]
fn individual_row_issues_survive_other_invalid_rows_on_the_same_faces(
    #[case] wkt: &str,
    #[case] code: &str,
    #[values(false, true)] sparse: bool,
) {
    let invalid = crate::io::parse_wkt(wkt).unwrap();
    let Shape::Polygon(invalid) = invalid else {
        unreachable!()
    };
    let invalid = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XY, vec![
            if sparse {
                MultiMember::Empty
            } else {
                MultiMember::Value(polygon(&[box_ring(20.0, 21.0, 0.0, 1.0)]))
            },
            MultiMember::Value(invalid),
        ])
        .unwrap(),
    );
    let ordinary = signature(&invalid);
    assert_eq!(ordinary.code, Some(code));
    assert_eq!(ordinary.path.as_deref(), Some("$[1]"));
    let rows = [Shape::Polygon(Polygon::full()), invalid.clone(), invalid];
    let views = rows
        .iter()
        .map(|row| crate::geographic::ScalarGeographicView::try_new(frame(), row).unwrap());
    let topology = ExactGeographicTopology::from_views(frame(), views).unwrap();
    let issues = topology.row_validity_issues(&rows).unwrap();
    assert!(issues[0].is_none());
    for issue in issues.into_iter().skip(1) {
        assert_eq!(signature_from_issue(issue), ordinary);
    }
}

#[test]
fn polygon_connectivity_is_not_hidden_by_other_rows_or_their_overlap() {
    // The right side of this closed-lift equatorial band is two separate caps.
    let mut boundary = vec![
        (0.0, -10.0),
        (120.0, -10.0),
        (240.0, -10.0),
        (360.0, -10.0),
        (360.0, 10.0),
        (240.0, 10.0),
        (120.0, 10.0),
        (0.0, 10.0),
        (0.0, -10.0),
    ];
    boundary.reverse();
    let disconnected =
        Shape::Polygon(Polygon::new(ring(&boundary), Vec::new()).into_directed_surface());
    let ordinary = signature(&disconnected);
    assert_eq!(ordinary.code, Some("interior_disconnected"));
    let overlapping = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XY, vec![
            MultiMember::Value(Polygon::full()),
            MultiMember::Value(Polygon::full()),
        ])
        .unwrap(),
    );
    let rows = [
        Shape::Polygon(Polygon::full()),
        disconnected,
        overlapping.clone(),
        overlapping,
    ];
    let topology = ExactGeographicTopology::from_views(
        frame(),
        rows.iter()
            .map(|row| crate::geographic::ScalarGeographicView::try_new(frame(), row).unwrap()),
    )
    .unwrap();
    let issues = topology.row_validity_issues(&rows).unwrap();
    assert!(issues[0].is_none());
    assert_eq!(signature_from_issue(issues[1].clone()), ordinary);
    for overlap in issues.iter().skip(2).map(|issue| issue.as_ref().unwrap()) {
        assert_eq!(overlap.code, "polygon_overlap");
        assert_eq!(overlap.detail, "polygons at indices 0 and 1 overlap");
        assert_eq!(overlap.path.as_deref(), Some("$"));
    }
}

#[test]
fn connected_complements_join_sparse_phases_across_other_rows_boundaries() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    let rows = (0..8)
        .map(|index| {
            let west = -120.0 + 10.0 * f64::from(index);
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(
                    ring(&box_ring(west, west + 1.0, 0.0, 1.0)),
                    SurfaceSide::Right,
                ),
                Vec::new(),
            ))
        })
        .collect::<Vec<_>>();
    // Each row is the connected world minus one small, disjoint rectangle.
    // Other rows subdivide its interior but cannot disconnect it.
    let topology = ExactGeographicTopology::from_views(
        frame(),
        rows.iter()
            .map(|row| crate::geographic::ScalarGeographicView::try_new(frame(), row).unwrap()),
    )
    .unwrap();
    assert!(
        topology
            .row_validity_issues(&rows)
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
}

#[test]
fn all_rejected_source_rows_keep_their_original_issue() {
    let rejected = Shape::Polygon(
        polygon(&[vec![
            (-180.0, 40.0),
            (-180.0, 90.0),
            (180.0, 90.0),
            (180.0, 40.0),
            (-160.0, 40.0),
            (-160.0, 20.0),
            (-180.0, 20.0),
            (-180.0, 40.0),
        ]])
        .into_directed_surface(),
    );
    let ordinary = signature(&rejected);
    assert_eq!(ordinary.code, Some("self_intersection"));
    let rows = [Shape::Polygon(Polygon::full()), rejected.clone(), rejected];
    let topology = ExactGeographicTopology::from_views(
        frame(),
        rows.iter()
            .map(|row| crate::geographic::ScalarGeographicView::try_new(frame(), row).unwrap()),
    )
    .unwrap();
    assert!(
        topology.q.support().is_err(),
        "selected area still rejects unavailable source regions"
    );
    let issues = topology.row_validity_issues(&rows).unwrap();
    assert!(issues[0].is_none());
    for issue in issues.into_iter().skip(1) {
        assert_eq!(signature_from_issue(issue), ordinary);
    }
}

#[test]
fn known_shell_in_rejected_row_does_not_enter_otherwise_admitted_face_phases() {
    use crate::geometry::topology::q::{AreaState, GlobalFaceId, SourceRowId};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    let rejected = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring(&box_ring(6., 8., 6., 8.)), SurfaceSide::Right),
        vec![SurfaceRing::new(
            ring(&[(0., 0.), (2., 2.), (0., 2.), (2., 0.), (0., 0.)]),
            SurfaceSide::Left,
        )],
    ));
    let neighbor =
        Shape::Polygon(polygon(&[box_ring(179., 181., -4., 4.)]).into_directed_surface());
    let rows = [rejected, neighbor];
    let topology = ExactGeographicTopology::from_views(
        frame(),
        rows.iter()
            .map(|row| crate::geographic::ScalarGeographicView::try_new(frame(), row).unwrap()),
    )
    .unwrap();
    let AreaState::Rejected {
        rejected, known, ..
    } = &topology.q.support
    else {
        panic!("the bowtie hole must reject its row");
    };
    assert!(matches!(&*rejected.ring_rules, [Some(_), None, ..]));
    let mut neighbor_phases = [false; 2];
    for face in 0..topology.q.global_face_count {
        let rows = known
            .face_rows
            .rows_for(GlobalFaceId(u32::try_from(face).unwrap()));
        assert!(!rows.contains(&SourceRowId(0)));
        neighbor_phases[usize::from(rows.contains(&SourceRowId(1)))] = true;
    }
    assert_eq!(neighbor_phases, [true, true]);
}

#[test]
fn raw_trace_rejection_keeps_precedence_over_an_earlier_nonunit_cover() {
    // A simple closed lift spans two turns, hence has nonunit periodic cover.
    let mut band = (0..=6)
        .map(|step| (120.0 * f64::from(step), -10.0))
        .collect::<Vec<_>>();
    band.extend((0..=6).rev().map(|step| (120.0 * f64::from(step), 10.0)));
    band.push((0.0, -10.0));
    let band = polygon(&[band]).into_directed_surface();
    // This later source fails raw trace admission, before cover calibration.
    let retrace = polygon(&[vec![
        (-180.0, 40.0),
        (-180.0, 90.0),
        (180.0, 90.0),
        (180.0, 40.0),
        (-160.0, 40.0),
        (-160.0, 20.0),
        (-180.0, 20.0),
        (-180.0, 40.0),
    ]])
    .into_directed_surface();
    let source = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XY, vec![
            MultiMember::Value(band),
            MultiMember::Value(retrace),
        ])
        .unwrap(),
    );
    let issue = signature(&source);
    assert_eq!(issue.code, Some("self_intersection"));
    assert_eq!(issue.path.as_deref(), Some("$[1]"));
}

#[rstest::rstest]
#[case::triangle(false)]
#[case::complement(true)]
fn raw_collinear_vertices_can_bound_a_native_chart_triangle(#[case] complement: bool) {
    let mut coordinates = vec![
        (-200.0, -60.0),
        (110.0, 33.0),
        (100.0, 30.0),
        (-200.0, -60.0),
    ];
    if complement {
        coordinates.reverse();
    }
    let shell = ring(&coordinates);
    assert_eq!(
        crate::geometry::ring_kind_columns(shell.coords().xs(), shell.coords().ys()),
        crate::geometry::RingKind::Collapsed,
    );
    let source = Shape::Polygon(Polygon::new(shell, Vec::new()).into_directed_surface());
    for geometry in [source.clone(), source.reverse().unwrap()] {
        let frame = frame();
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &geometry).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert!(topology.validity_issue(&geometry).unwrap().is_none());
        for (point, triangle_interior) in [
            (Point::new_raw_xy(124.0, 0.0), true),
            (Point::new_raw_xy(0.0, 0.0), false),
        ] {
            assert_eq!(
                topology.locate_point(point).unwrap().area,
                if triangle_interior == complement {
                    crate::geometry::Loc::Exterior
                } else {
                    crate::geometry::Loc::Interior
                },
            );
        }
        assert_eq!(
            topology
                .locate_point(Point::new_raw_xy(100.0, 30.0))
                .unwrap()
                .area,
            crate::geometry::Loc::Boundary,
        );
    }
}

#[test]
fn a_hole_crossing_a_cancelled_chart_cut_is_not_a_ring_crossing() {
    let source = Shape::Polygon(
        Polygon::new(
            ring(&[
                (0.0, -10.0),
                (120.0, -10.0),
                (240.0, -10.0),
                (360.0, -10.0),
                (360.0, 10.0),
                (240.0, 10.0),
                (120.0, 10.0),
                (0.0, 10.0),
                (0.0, -10.0),
            ]),
            vec![ring(&[
                (-5.0, -5.0),
                (-5.0, 5.0),
                (5.0, 5.0),
                (5.0, -5.0),
                (-5.0, -5.0),
            ])],
        )
        .into_directed_surface(),
    );
    for geometry in [source.clone(), source.reverse().unwrap()] {
        let frame = frame();
        let view = crate::geographic::ScalarGeographicView::try_new(frame, &geometry).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert!(topology.validity_issue(&geometry).unwrap().is_none());
        for ((x, y), expected) in [
            ((0.0, 0.0), crate::geometry::Loc::Exterior),
            ((10.0, 0.0), crate::geometry::Loc::Interior),
            ((0.0, 5.0), crate::geometry::Loc::Boundary),
            ((0.0, 8.0), crate::geometry::Loc::Interior),
        ] {
            assert_eq!(
                topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area,
                expected
            );
        }
    }
}

#[test]
fn public_validation_accepts_both_opposite_side_seam_spellings() {
    let east = multi_polygon(&[vec![box_ring(170.0, 180.0, 0.0, 10.0)], vec![box_ring(
        180.0, 190.0, 0.0, 10.0,
    )]]);
    let west = multi_polygon(&[vec![box_ring(-190.0, -180.0, 0.0, 10.0)], vec![box_ring(
        -180.0, -170.0, 0.0, 10.0,
    )]]);
    for geometry in [east, west] {
        assert_eq!(
            crate::geometry::validate_shape_in_frame(&geometry, TopologyDomain::Chart(frame()))
                .unwrap(),
            None
        );
        let intersections =
            crate::geometry::self_intersections_in_frame(&geometry, TopologyDomain::Chart(frame()))
                .unwrap();
        assert!(intersections.is_empty(), "{intersections:?}");
    }

    let same_side = multi_polygon(&[vec![box_ring(180.0, 190.0, 0.0, 10.0)], vec![box_ring(
        -180.0, -170.0, 0.0, 10.0,
    )]]);
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&same_side, TopologyDomain::Chart(frame()))
            .unwrap()
            .map(|issue| issue.code),
        Some("shared_linework")
    );
    assert_eq!(
        crate::geometry::self_intersections_in_frame(&same_side, TopologyDomain::Chart(frame()))
            .unwrap()
            .len(),
        4
    );

    let zigzag = shape(
        &[vec![
            (0.0, 0.0),
            (120.0, 0.0),
            (240.0, 0.0),
            (360.0, 0.0),
            (370.0, 10.0),
            (360.0, 20.0),
            (240.0, 20.0),
            (120.0, 20.0),
            (0.0, 20.0),
            (10.0, 10.0),
            (0.0, 0.0),
        ]],
        false,
    );
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&zigzag, TopologyDomain::Chart(frame())).unwrap(),
        None
    );
}

#[test]
fn quotient_validity_keeps_geometry_collection_members_independent() {
    let collection = Shape::geometry_collection(vec![
        Shape::Polygon(polygon(&[box_ring(170.0, 190.0, 0.0, 10.0)])),
        Shape::Polygon(polygon(&[box_ring(175.0, 185.0, 0.0, 10.0)])),
        Shape::Polygon(polygon(&[box_ring(-20.0, -10.0, 0.0, 10.0)])),
    ])
    .unwrap();
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&collection, TopologyDomain::Chart(frame()))
            .unwrap(),
        None
    );
}

#[test]
fn quotient_polygon_self_intersections_report_canonical_q_nodes() {
    let points = [
        (170.0, -10.0),
        (190.0, 10.0),
        (170.0, 10.0),
        (190.0, -10.0),
        (170.0, -10.0),
    ];
    let make_shape = |shift: f64| {
        Shape::Polygon(Polygon::new(
            ring(&points.map(|(x, y)| (x + shift, y))),
            Vec::new(),
        ))
    };
    let expected = [((-180.0_f64).to_bits(), 0.0_f64.to_bits())];
    let domain = TopologyDomain::Chart(frame());
    for geometry in [make_shape(0.0), make_shape(360.0)] {
        let points = crate::geometry::self_intersections_in_frame(&geometry, domain).unwrap();
        assert_eq!(
            points
                .iter()
                .map(|point| (point.x.to_bits(), point.y.to_bits()))
                .collect::<Vec<_>>(),
            expected
        );
        let prepared = crate::geometry::PreparedPlan::transient(&geometry);
        assert!(!crate::geometry::is_simple_data_in_frame(&prepared, domain).unwrap());
    }

    let native = |source: Shape| {
        DirectedRegionAdmission::default()
            .admit(&source)
            .expect("the stored polygon acquires its native directed side")
    };
    let pole_pair = native(shape(&[pole_line(-180.0, 80.0, 90.0)], false));
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&pole_pair, domain).unwrap(),
        None
    );
    assert!(
        crate::geometry::self_intersections_in_frame(&pole_pair, domain)
            .unwrap()
            .is_empty()
    );
    let pole_hop = native(shape(&[pole_hop(-180.0, 80.0, 90.0)], false));
    assert_eq!(
        crate::geometry::validate_shape_in_frame(&pole_hop, domain)
            .unwrap()
            .unwrap()
            .code,
        "self_intersection",
    );
    assert!(
        !crate::geometry::self_intersections_in_frame(&pole_hop, domain)
            .unwrap()
            .is_empty(),
        "a collapsed pole alias cannot erase the nonzero meridian retrace",
    );
}

#[test]
fn quotient_line_self_intersections_and_multiline_boundaries_use_q_nodes() {
    let domain = TopologyDomain::Chart(frame());
    let crossing = line(&[(170.0, -10.0), (190.0, 10.0), (170.0, 10.0), (190.0, -10.0)]);
    assert_eq!(
        crate::geometry::self_intersections_in_frame(&crossing, domain).unwrap(),
        [Point::new_raw_xy(-180.0, 0.0)]
    );
    let crossing_alias = line(&[(530.0, -10.0), (550.0, 10.0), (530.0, 10.0), (550.0, -10.0)]);
    assert_eq!(
        crate::geometry::self_intersections_in_frame(&crossing_alias, domain).unwrap(),
        [Point::new_raw_xy(-180.0, 0.0)]
    );
    let prepared = crate::geometry::PreparedPlan::transient(&crossing);
    assert!(!crate::geometry::is_simple_data_in_frame(&prepared, domain).unwrap());

    let stutter = line(&[(170.0, 0.0), (170.0, 0.0), (190.0, 10.0)]);
    assert!(
        crate::geometry::self_intersections_in_frame(&stutter, domain)
            .unwrap()
            .is_empty()
    );
    let prepared = crate::geometry::PreparedPlan::transient(&stutter);
    assert!(crate::geometry::is_simple_data_in_frame(&prepared, domain).unwrap());

    let endpoint_touch = multi_line(&[&[(170.0, 0.0), (180.0, 0.0)], &[
        (180.0, 0.0),
        (180.0, 10.0),
    ]]);
    assert!(
        crate::geometry::self_intersections_in_frame(&endpoint_touch, domain)
            .unwrap()
            .is_empty()
    );
    let prepared = crate::geometry::PreparedPlan::transient(&endpoint_touch);
    assert!(crate::geometry::is_simple_data_in_frame(&prepared, domain).unwrap());

    let interior_crossing = multi_line(&[&[(170.0, -10.0), (190.0, 10.0)], &[
        (170.0, 10.0),
        (190.0, -10.0),
    ]]);
    assert_eq!(
        crate::geometry::self_intersections_in_frame(&interior_crossing, domain).unwrap(),
        [Point::new_raw_xy(-180.0, 0.0)]
    );
    let prepared = crate::geometry::PreparedPlan::transient(&interior_crossing);
    assert!(!crate::geometry::is_simple_data_in_frame(&prepared, domain).unwrap());

    let quotient_ring = line(&[
        (170.0, -10.0),
        (190.0, -10.0),
        (190.0, 10.0),
        (170.0, 10.0),
        (150.0, 0.0),
        (-190.0, -10.0),
    ]);
    let prepared = crate::geometry::PreparedPlan::transient(&quotient_ring);
    assert!(crate::geometry::is_ring_data_in_frame(&prepared, domain).unwrap());

    let closed_multiline =
        multi_line(&[&[(170.0, 0.0), (190.0, 0.0), (180.0, 10.0), (170.0, 0.0)]]);
    let prepared = crate::geometry::PreparedPlan::transient(&closed_multiline);
    assert!(!crate::geometry::is_ring_data_in_frame(&prepared, domain).unwrap());
}

#[test]
fn canonical_precedence_orders_members_then_issue_class() {
    let shell = box_ring(0.0, 20.0, 0.0, 20.0);
    let outside_hole = box_ring(25.0, 30.0, 5.0, 10.0);
    let outer_hole = box_ring(2.0, 12.0, 2.0, 12.0);
    let inner_hole = box_ring(4.0, 8.0, 4.0, 8.0);
    let polygon_with_two_defects =
        Shape::Polygon(polygon(&[shell, outside_hole, outer_hole, inner_hole]));
    let issue = signature(&polygon_with_two_defects);
    assert_eq!(issue.code, Some("hole_outside_shell"));
    assert_eq!(issue.path.as_deref(), Some("$"));

    let bowtie = vec![
        (0.0, 0.0),
        (10.0, 10.0),
        (10.0, 0.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ];
    let members = multi_polygon(&[vec![bowtie], vec![box_ring(40.0, 50.0, 0.0, 10.0)], vec![
        box_ring(45.0, 55.0, 5.0, 15.0),
    ]]);
    let issue = signature(&members);
    assert_eq!(issue.code, Some("self_intersection"));
    assert_eq!(issue.path.as_deref(), Some("$[0]"));
}

#[test]
fn geographic_q_validity_uses_xy_without_losing_zm_storage() {
    let points = [
        (170.0, -10.0),
        (190.0, 10.0),
        (170.0, 10.0),
        (190.0, -10.0),
        (170.0, -10.0),
    ];
    let xy = Shape::Polygon(Polygon::new(ring(&points), Vec::new()));
    let zm_points = points
        .iter()
        .enumerate()
        .map(|(index, &(x, y))| {
            Point::new_raw_axes(
                x,
                y,
                ZOrdinate(Some(index as f64)),
                MOrdinate(Some((index as f64) * 10.0)),
            )
        })
        .collect::<Vec<_>>();
    let zm_ring = Ring::from_closed(CoordSeq::try_from_points(&zm_points).unwrap()).unwrap();
    let zm = Shape::Polygon(Polygon::new(zm_ring, Vec::new()));
    assert_eq!(signature(&xy), signature(&zm));
}

#[rstest::rstest]
#[case::simple_shell(Shape::Polygon(polygon(&[box_ring(0.0, 10.0, 0.0, 10.0)])))]
#[case::crossed_shell(Shape::Polygon(Polygon::new(
    ring(&[
        (0.0, 0.0),
        (10.0, 10.0),
        (10.0, 0.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ]),
    Vec::new(),
)))]
#[case::external_hole(Shape::Polygon(polygon(&[
    box_ring(0.0, 20.0, 0.0, 20.0),
    box_ring(25.0, 30.0, 5.0, 10.0),
])))]
fn exact_partition_route_matches_planar_validity_codes_paths_and_witnesses(#[case] shape: Shape) {
    let frame = frame();
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &shape).unwrap();
    assert_eq!(
        crate::geometry::classify_geographic_chart(view),
        crate::geometry::GeographicTopologyRoute::Cartesian
    );
    let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(
        signature_from_issue(topology.validity_issue(&shape).unwrap()),
        signature_from_issue(shape.validate().unwrap()),
        "{shape:?}"
    );
}
