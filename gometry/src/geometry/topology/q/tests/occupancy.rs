#[test]
fn ordinary_source_ring_has_two_exact_quotient_faces() {
    let shell = ring(&[
        (0.0, 0.0),
        (10.0, 0.0),
        (10.0, 10.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    assert_eq!(q_graph(&shape).1.global_face_count, 2);
}

#[test]
fn seam_crossing_source_ring_has_two_exact_quotient_faces() {
    let shell = ring(&[
        (170.0, -10.0),
        (-170.0, -10.0),
        (-170.0, 10.0),
        (170.0, 10.0),
        (170.0, -10.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (inside, outside) = source_shell_faces(&q, &sources, 0);
    assert_eq!(q.global_face_count, 2);
    assert_eq!(q.support().unwrap().face_rows.rows_for(inside), &[
        SourceRowId(0)
    ]);
    assert!(q.support().unwrap().face_rows.rows_for(outside).is_empty());
    assert_global_cut_event_wedges(&q);
    assert_source_transition_cycles(&q);
}

#[rstest::rstest]
#[case::unsplit_pole_incident_edges(false)]
#[case::midpoint_subdivision(true)]
fn directed_pole_lens_retains_area_under_midpoint_subdivision(#[case] subdivided: bool) {
    let points: &[(f64, f64)] = if subdivided {
        &[
            (0.0, 90.0),
            (90.0, 45.0),
            (180.0, 0.0),
            (135.0, 45.0),
            (90.0, 90.0),
            (0.0, 90.0),
        ]
    } else {
        &[(0.0, 90.0), (180.0, 0.0), (90.0, 90.0), (0.0, 90.0)]
    };
    let source = Shape::Polygon(Polygon::new(ring(points), Vec::new()).into_directed_surface());
    for shape in [source.clone(), source.reverse().unwrap()] {
        let frame = degrees();
        let view = ScalarGeographicView::try_new(frame, &shape).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        let issue = topology.validity_issue(&shape).unwrap();
        assert!(
            issue.is_none(),
            "the two-curve pole lens is valid: {issue:?}"
        );
        for ((x, y), expected) in [
            ((112.5, 45.0), Loc::Interior),
            ((157.5, 45.0), Loc::Exterior),
            ((90.0, 45.0), Loc::Boundary),
            ((135.0, 45.0), Loc::Boundary),
            ((180.0, 0.0), Loc::Boundary),
            ((-180.0, 0.0), Loc::Boundary),
            ((0.0, 90.0), Loc::Boundary),
            ((270.0, 90.0), Loc::Boundary),
        ] {
            let location = topology.locate_point(Point::new_raw_xy(x, y)).unwrap();
            assert_eq!(location.area, expected, "area at ({x}, {y})");
            assert_eq!(location.geometry, expected, "support at ({x}, {y})");
        }
    }
}

#[test]
fn pole_to_pole_meridians_have_support_between_their_stored_vertices() {
    let unsplit = [
        (0.0, -90.0),
        (90.0, -90.0),
        (90.0, 90.0),
        (0.0, 90.0),
        (0.0, -90.0),
    ];
    let subdivided = [
        (0.0, -90.0),
        (90.0, -90.0),
        (90.0, 0.0),
        (90.0, 90.0),
        (0.0, 90.0),
        (0.0, 0.0),
        (0.0, -90.0),
    ];
    for points in [&unsplit[..], &subdivided[..]] {
        let source = Shape::Polygon(Polygon::new(ring(points), Vec::new()).into_directed_surface());
        for shape in [source.clone(), source.reverse().unwrap()] {
            let frame = degrees();
            let view = ScalarGeographicView::try_new(frame, &shape).unwrap();
            let topology =
                ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
            assert_eq!(topology.q.global_face_count, 2);
            assert_eq!(
                source_ring_domains(
                    &topology.sources,
                    &topology.q.ports,
                    &topology.q.nodes,
                    &topology.q.spans,
                )
                .unwrap(),
                [RingSourceDomain::PhysicalJordan],
            );
            for ((x, y), expected) in [
                ((45.0, 0.0), Loc::Interior),
                ((-45.0, 0.0), Loc::Exterior),
                ((0.0, 0.0), Loc::Boundary),
                ((90.0, 0.0), Loc::Boundary),
                ((270.0, 90.0), Loc::Boundary),
                ((-120.0, -90.0), Loc::Boundary),
            ] {
                let location = topology.locate_point(Point::new_raw_xy(x, y)).unwrap();
                assert_eq!(location.area, expected, "area at ({x}, {y})");
                assert_eq!(location.geometry, expected, "support at ({x}, {y})");
            }
        }
    }
}

#[rstest::rstest]
#[case::once_traversed(
    &[(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)],
    Some(RingSourceDomain::PhysicalJordan)
)]
#[case::twice_traversed(
    &[
        (0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0),
        (0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)
    ],
    None
)]
#[case::nonzero_retraced_spur(
    &[
        (0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0),
        (0.0, 0.0), (-5.0, 0.0), (0.0, 0.0)
    ],
    None
)]
#[case::crossing_with_zero_signed_area(
    &[(0.0, 0.0), (10.0, 10.0), (0.0, 10.0), (10.0, 0.0), (0.0, 0.0)],
    None
)]
#[case::redundant_south_pole_lap(
    &[
        (0.0, -90.0), (180.0, -90.0), (360.0, -90.0),
        (90.0, -90.0), (90.0, 90.0), (0.0, 90.0), (0.0, -90.0)
    ],
    Some(RingSourceDomain::PhysicalJordan)
)]
#[case::redundant_north_pole_lap(
    &[
        (0.0, -90.0), (90.0, -90.0), (90.0, 90.0),
        (270.0, 90.0), (450.0, 90.0), (0.0, 90.0), (0.0, -90.0)
    ],
    Some(RingSourceDomain::PhysicalJordan)
)]
#[case::collinear(
    &[(0.0, 0.0), (0.0, 10.0), (0.0, 20.0), (0.0, 0.0)],
    Some(RingSourceDomain::Collapsed)
)]
#[case::nonpolar_period_aliases(
    &[(0.0, -30.0), (360.0, -30.0), (360.0, 30.0), (0.0, 30.0), (0.0, -30.0)],
    Some(RingSourceDomain::Collapsed)
)]
#[case::pole_only(
    &[(0.0, 90.0), (180.0, 90.0), (360.0, 90.0), (0.0, 90.0)],
    Some(RingSourceDomain::Collapsed)
)]
fn source_trace_admission_retains_occurrences_and_lifted_closure(
    #[case] points: &[(f64, f64)],
    #[case] expected: Option<RingSourceDomain>,
) {
    let shape = Shape::Polygon(Polygon::new(ring(points), Vec::new()).into_directed_surface());
    let (sources, q) = q_graph(&shape);
    let domains = source_ring_domains(&sources, &q.ports, &q.nodes, &q.spans).unwrap();
    let [actual] = domains.as_slice() else {
        panic!("the fixture has one source ring");
    };
    if let Some(expected) = expected {
        assert_eq!(*actual, expected);
    } else {
        assert!(matches!(actual, RingSourceDomain::Invalid(_)));
    }
}

#[test]
fn closed_lift_band_keeps_its_source_domain_despite_physical_cut_retraces() {
    let shape = Shape::Polygon(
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
            Vec::new(),
        )
        .into_directed_surface(),
    );
    let (sources, q) = q_graph(&shape);
    let domains = source_ring_domains(&sources, &q.ports, &q.nodes, &q.spans).unwrap();
    assert!(matches!(domains.as_slice(), [
        RingSourceDomain::ClosedLift(_)
    ]));
}

#[rstest::rstest]
#[case::north(0.0, 1.0)]
#[case::south(40.0, -1.0)]
#[case::east_seam(180.0, 1.0)]
#[case::west_seam(-180.0, -1.0)]
fn native_pole_cut_admission_requires_the_original_closed_lift(
    #[case] longitude: f64,
    #[case] sign: f64,
) {
    let parallel = [
        (longitude, sign * 80.0),
        (longitude + 90.0, sign * 80.0),
        (longitude + 180.0, sign * 80.0),
        (longitude + 270.0, sign * 80.0),
        (longitude + 360.0, sign * 80.0),
    ];
    let hop = parallel
        .into_iter()
        .chain([
            (longitude + 360.0, sign * 90.0),
            (longitude, sign * 90.0),
            (longitude, sign * 80.0),
        ])
        .collect::<Vec<_>>();
    let closed = parallel
        .into_iter()
        .chain([
            (longitude + 360.0, sign * 90.0),
            (longitude + 270.0, sign * 90.0),
            (longitude + 180.0, sign * 90.0),
            (longitude + 90.0, sign * 90.0),
            (longitude, sign * 90.0),
            (longitude, sign * 80.0),
        ])
        .collect::<Vec<_>>();
    for reverse in [false, true] {
        let make = |points: &[(f64, f64)]| {
            let points = if reverse {
                points.iter().rev().copied().collect::<Vec<_>>()
            } else {
                points.to_vec()
            };
            Shape::Polygon(Polygon::new(ring(&points), Vec::new()).into_directed_surface())
        };
        let hop = make(&hop);
        let closed = make(&closed);
        let frame = degrees();
        let capture = |shape| {
            ExactGeographicTopology::from_views(
                frame,
                std::iter::once(ScalarGeographicView::try_new(frame, shape).unwrap()),
            )
            .unwrap()
        };
        let hop_topology = capture(&hop);
        let closed_topology = capture(&closed);
        let physical_occurrences = |topology: &ExactGeographicTopology| {
            topology
                .sources
                .edges
                .iter()
                .filter_map(|edge| {
                    let ends = topology.sources.source_edge_points(edge.id);
                    let is_pole_hop = ends.iter().all(|point| {
                        crate::geometry::same_topological_coordinate(point.y, sign * 90.0)
                    });
                    (!is_pole_hop).then_some((ends, edge.retained_longitude()))
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            physical_occurrences(&hop_topology),
            physical_occurrences(&closed_topology),
            "the contrast must retain identical ordered nonconstant source curves",
        );
        let domains = |topology: &ExactGeographicTopology| {
            source_ring_domains(
                &topology.sources,
                &topology.q.ports,
                &topology.q.nodes,
                &topology.q.spans,
            )
            .unwrap()
        };
        // Neither trace is Jordan: both contain the two opposite meridians.
        // Only the explicit pole lap closes a noncollinear planar source domain.
        assert!(matches!(domains(&hop_topology).as_slice(), [
            RingSourceDomain::Invalid(_)
        ]));
        assert!(matches!(domains(&closed_topology).as_slice(), [
            RingSourceDomain::ClosedLift(_)
        ]));
        hop_topology.q.support().unwrap_err();
        assert_eq!(
            hop_topology.validity_issue(&hop).unwrap().unwrap().code,
            "self_intersection",
        );
        assert!(closed_topology.validity_issue(&closed).unwrap().is_none());
        for (latitude, near_pole) in [(sign * 85.0, true), (0.0, false)] {
            let occupied = ((sign > 0.0) ^ reverse) == near_pole;
            assert_eq!(
                closed_topology
                    .locate_point(Point::new_raw_xy(longitude + 45.0, latitude))
                    .unwrap()
                    .area,
                if occupied {
                    Loc::Interior
                } else {
                    Loc::Exterior
                },
            );
        }
    }
}

#[test]
fn horizontal_full_turn_ring_has_two_exact_quotient_faces() {
    let shell = ring(&[
        (0.0, 80.0),
        (90.0, 80.0),
        (180.0, 80.0),
        (-90.0, 80.0),
        (0.0, 80.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (north_cap, south_side) = source_shell_faces(&q, &sources, 0);
    assert_eq!(q.global_face_count, 2);
    assert_eq!(q.support().unwrap().face_rows.rows_for(north_cap), &[
        SourceRowId(0)
    ]);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(south_side)
            .is_empty()
    );
}

#[rstest::rstest]
#[case::bounded_square(
    &[(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)],
    &[(5.0, 5.0, true), (20.0, 5.0, false), (0.0, 80.0, false)]
)]
#[case::north_cap(
    &[(0.0, 80.0), (90.0, 80.0), (180.0, 80.0), (270.0, 80.0), (0.0, 80.0)],
    &[(45.0, 85.0, true), (45.0, 70.0, false), (45.0, -85.0, false)]
)]
#[case::large_northern_region(
    &[(0.0, -80.0), (90.0, -80.0), (180.0, -80.0), (270.0, -80.0), (0.0, -80.0)],
    &[(45.0, 85.0, true), (45.0, 0.0, true), (45.0, -85.0, false)]
)]
#[case::equator_crossing_wrap(
    &[(0.0, 10.0), (90.0, -10.0), (180.0, 10.0), (270.0, -10.0), (0.0, 10.0)],
    &[(0.0, 20.0, true), (0.0, 0.0, false), (180.0, 20.0, true)]
)]
#[case::closed_lift_band(
    &[
        (0.0, -10.0), (120.0, -10.0), (240.0, -10.0), (360.0, -10.0),
        (360.0, 10.0), (240.0, 10.0), (120.0, 10.0), (0.0, 10.0), (0.0, -10.0)
    ],
    &[(45.0, 0.0, true), (45.0, 30.0, false), (45.0, -30.0, false)]
)]
#[case::closed_lift_world(
    &[
        (0.0, -90.0), (120.0, -90.0), (240.0, -90.0), (360.0, -90.0),
        (360.0, 90.0), (240.0, 90.0), (120.0, 90.0), (0.0, 90.0), (0.0, -90.0)
    ],
    &[(45.0, 0.0, true), (0.0, 80.0, true), (-90.0, -50.0, true)]
)]
#[case::redundant_south_pole_lap(
    &[
        (0.0, -90.0), (180.0, -90.0), (360.0, -90.0),
        (90.0, -90.0), (90.0, 90.0), (0.0, 90.0), (0.0, -90.0)
    ],
    &[(45.0, 0.0, true), (135.0, 0.0, false)]
)]
#[case::redundant_north_pole_lap(
    &[
        (0.0, -90.0), (90.0, -90.0), (90.0, 90.0),
        (270.0, 90.0), (450.0, 90.0), (0.0, 90.0), (0.0, -90.0)
    ],
    &[(45.0, 0.0, true), (135.0, 0.0, false)]
)]
fn directed_source_regions_distinguish_raw_reversal_from_value_reversal(
    #[case] points: &[(f64, f64)],
    #[case] queries: &[(f64, f64, bool)],
) {
    let reversed = points.iter().rev().copied().collect::<Vec<_>>();
    for (points, complement) in [(points, false), (reversed.as_slice(), true)] {
        let source = Shape::Polygon(Polygon::new(ring(points), Vec::new()).into_directed_surface());
        for shape in [source.clone(), source.reverse().unwrap()] {
            let frame = degrees();
            let view = ScalarGeographicView::try_new(frame, &shape).unwrap();
            let topology =
                ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
            for &(x, y, inside) in queries {
                let expected = if inside ^ complement {
                    Loc::Interior
                } else {
                    Loc::Exterior
                };
                let location = topology.locate_point(Point::new_raw_xy(x, y)).unwrap();
                assert_eq!(
                    location.area, expected,
                    "area at ({x}, {y}), complement={complement}"
                );
                assert_eq!(
                    location.geometry, expected,
                    "support at ({x}, {y}), complement={complement}"
                );
            }
        }
    }
}

#[test]
fn directed_hole_excludes_the_opposite_side_of_its_stored_traversal() {
    let source = Shape::Polygon(
        Polygon::new(
            ring(&[
                (0.0, 0.0),
                (10.0, 0.0),
                (10.0, 10.0),
                (0.0, 10.0),
                (0.0, 0.0),
            ]),
            vec![ring(&[
                (2.0, 2.0),
                (2.0, 8.0),
                (8.0, 8.0),
                (8.0, 2.0),
                (2.0, 2.0),
            ])],
        )
        .into_directed_surface(),
    );
    for shape in [source.clone(), source.reverse().unwrap()] {
        let frame = degrees();
        let view = ScalarGeographicView::try_new(frame, &shape).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        for ((x, y), expected) in [
            ((1.0, 1.0), Loc::Interior),
            ((5.0, 5.0), Loc::Exterior),
            ((20.0, 5.0), Loc::Exterior),
            ((2.0, 5.0), Loc::Boundary),
        ] {
            assert_eq!(
                topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area,
                expected
            );
        }
    }
}

#[rstest::rstest]
#[case::west_positive(false, true)]
#[case::south_positive(true, false)]
#[case::west_and_south_positive(false, false)]
fn directed_region_left_uses_physical_axis_orientation(
    #[case] longitude_east: bool,
    #[case] latitude_north: bool,
) {
    let unit = AngularFactor::try_new("degrees", std::f64::consts::PI / 180.0).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        unit,
        unit,
        0.0,
        crate::geographic::GeographicAxisOrientation::from_axis_directions(
            longitude_east,
            latitude_north,
        ),
    )
    .unwrap();
    let x_sign = if longitude_east { 1.0 } else { -1.0 };
    let y_sign = if latitude_north { 1.0 } else { -1.0 };
    let points = [
        (0.0, 0.0),
        (10.0, 0.0),
        (10.0, 10.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ]
    .map(|(x, y)| (x * x_sign, y * y_sign));
    let source = Shape::Polygon(Polygon::new(ring(&points), Vec::new()).into_directed_surface());
    let view = ScalarGeographicView::try_new(frame, &source).unwrap();
    let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    for ((x, y), expected) in [((5.0, 5.0), Loc::Interior), ((20.0, 5.0), Loc::Exterior)] {
        assert_eq!(
            topology
                .locate_point(Point::new_raw_xy(x * x_sign, y * y_sign))
                .unwrap()
                .area,
            expected
        );
    }
}

#[rstest::rstest]
#[case::twice_covered_band(-10.0, 10.0)]
#[case::twice_covered_world(-90.0, 90.0)]
fn a_simple_closed_lift_with_multiple_sheets_retains_diagnostics_without_support(
    #[case] south: f64,
    #[case] north: f64,
) {
    let points = [
        (0.0, south),
        (120.0, south),
        (240.0, south),
        (360.0, south),
        (480.0, south),
        (600.0, south),
        (720.0, south),
        (720.0, north),
        (600.0, north),
        (480.0, north),
        (360.0, north),
        (240.0, north),
        (120.0, north),
        (0.0, north),
        (0.0, south),
    ];
    for points in [points.to_vec(), points.into_iter().rev().collect()] {
        let shape = Shape::Polygon(Polygon::new(ring(&points), Vec::new()).into_directed_surface());
        let frame = degrees();
        let view = ScalarGeographicView::try_new(frame, &shape).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        let domains = source_ring_domains(
            &topology.sources,
            &topology.q.ports,
            &topology.q.nodes,
            &topology.q.spans,
        )
        .unwrap();
        assert!(matches!(domains.as_slice(), [
            RingSourceDomain::ClosedLift(_)
        ]));
        topology.q.support().unwrap_err();
        assert_eq!(
            topology.validity_issue(&shape).unwrap().unwrap().code,
            "self_intersection"
        );
        topology
            .locate_point(Point::new_raw_xy(45.0, 0.0))
            .unwrap_err();
        assert!(
            !topology.q.spans.is_empty(),
            "the source trace remains inspectable"
        );
    }
}

#[test]
fn south_horizontal_full_turn_ring_keeps_its_summary_selected_cap() {
    let shell = ring(&[
        (0.0, -80.0),
        (90.0, -80.0),
        (180.0, -80.0),
        (-90.0, -80.0),
        (0.0, -80.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (north_side, south_cap) = source_shell_faces(&q, &sources, 0);
    assert_eq!(q.global_face_count, 2);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(north_side)
            .is_empty()
    );
    assert_eq!(q.support().unwrap().face_rows.rows_for(south_cap), &[
        SourceRowId(0)
    ]);
}

#[test]
fn varying_latitude_full_turn_ring_changes_occupancy_at_source_edges() {
    let shell = ring(&[
        (0.0, 70.0),
        (90.0, 75.0),
        (180.0, 80.0),
        (-90.0, 75.0),
        (0.0, 70.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (north_side, south_side) = source_shell_faces(&q, &sources, 0);
    assert_eq!(q.global_face_count, 2);
    assert_eq!(q.support().unwrap().face_rows.rows_for(north_side), &[
        SourceRowId(0)
    ]);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(south_side)
            .is_empty()
    );
    assert_global_cut_event_wedges(&q);
    assert_source_transition_cycles(&q);
}

#[test]
fn reversed_varying_latitude_full_turn_preserves_signed_winding_fill() {
    let shell = ring(&[
        (0.0, 70.0),
        (-90.0, 75.0),
        (180.0, 80.0),
        (90.0, 75.0),
        (0.0, 70.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (outside, inside) = source_shell_faces(&q, &sources, 0);
    assert_eq!(sources.rings.first().unwrap().summary.chart_turn, -1);
    assert_eq!(q.support().unwrap().face_rows.rows_for(inside), &[
        SourceRowId(0)
    ]);
    assert!(q.support().unwrap().face_rows.rows_for(outside).is_empty());
    assert_source_transition_cycles(&q);
}

#[test]
fn varying_full_turn_crossing_the_equator_is_rejected_at_admission() {
    let shell = ring(&[
        (0.0, -10.0),
        (90.0, 10.0),
        (180.0, 20.0),
        (-90.0, 10.0),
        (0.0, -10.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    assert_ambiguous_ring_admission(&shape, &[]);
}

#[test]
fn reversed_ambiguous_ring_in_a_collection_is_rejected_at_admission() {
    let polygon = Shape::Polygon(Polygon::new(
        ring(&[
            (0.0, -10.0),
            (-90.0, 10.0),
            (180.0, 20.0),
            (90.0, 10.0),
            (0.0, -10.0),
        ]),
        vec![],
    ));
    let collection = Shape::geometry_collection(vec![
        polygon,
        Shape::Point(crate::geometry::Point::new_raw_xy(37.0, 90.0)),
    ])
    .unwrap();
    assert_ambiguous_ring_admission(&collection, &[0]);
}

#[test]
fn multi_turn_ring_keeps_its_signed_source_transition_multiplicity() {
    let shell = ring(&[
        (0.0, 10.0),
        (120.0, 10.0),
        (240.0, 10.0),
        (360.0, 10.0),
        (480.0, 10.0),
        (600.0, 10.0),
        (720.0, 10.0),
        (0.0, 10.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (north_cap, south_side) = source_shell_faces(&q, &sources, 0);
    assert_eq!(sources.rings.first().unwrap().summary.chart_turn, 2);
    assert!(q.spans.iter().any(|span| {
        let transitions = span
            .owners
            .iter()
            .filter_map(|owner| owner.ring_transition)
            .filter(|transition| transition.ring == SourceRingId(0))
            .collect::<Vec<_>>();
        transitions.len() >= 2 && transitions.iter().all(|transition| transition.delta == -1)
    }));
    assert_eq!(q.support().unwrap().face_rows.rows_for(north_cap), &[
        SourceRowId(0)
    ]);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(south_side)
            .is_empty()
    );
    assert_source_transition_cycles(&q);
}

#[test]
fn negative_multi_turn_horizontal_ring_keeps_its_summary_selected_cap() {
    let shell = ring(&[
        (0.0, 10.0),
        (-120.0, 10.0),
        (-240.0, 10.0),
        (-360.0, 10.0),
        (-480.0, 10.0),
        (-600.0, 10.0),
        (-720.0, 10.0),
        (0.0, 10.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (south_side, north_cap) = source_shell_faces(&q, &sources, 0);
    assert_eq!(sources.rings.first().unwrap().summary.chart_turn, -2);
    assert!(q.spans.iter().any(|span| {
        let transitions = span
            .owners
            .iter()
            .filter_map(|owner| owner.ring_transition)
            .filter(|transition| transition.ring == SourceRingId(0))
            .collect::<Vec<_>>();
        transitions.len() >= 2 && transitions.iter().all(|transition| transition.delta == 1)
    }));
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(south_side)
            .is_empty()
    );
    assert_eq!(q.support().unwrap().face_rows.rows_for(north_cap), &[
        SourceRowId(0)
    ]);
    assert_source_transition_cycles(&q);
}

#[test]
fn exact_full_longitude_axis_band_occupies_only_its_source_band() {
    let shell = ring(&[
        (-180.0, -10.0),
        (-90.0, -10.0),
        (0.0, -10.0),
        (90.0, -10.0),
        (180.0, -10.0),
        (180.0, 10.0),
        (90.0, 10.0),
        (0.0, 10.0),
        (-90.0, 10.0),
        (-180.0, 10.0),
        (-180.0, -10.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (band_side, exterior_side) = source_shell_faces(&q, &sources, 0);
    assert!(sources.rings.first().unwrap().summary.exact_axis_band);
    assert_eq!(q.global_face_count, 3);
    assert_eq!(q.support().unwrap().face_rows.rows_for(band_side), &[
        SourceRowId(0)
    ]);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(exterior_side)
            .is_empty()
    );
    assert_global_cut_event_wedges(&q);
    assert_source_transition_cycles(&q);

    let topology = exact_topology(&shape);
    for longitude in [0.0, 179.0, 180.0] {
        assert_eq!(
            topology
                .locate_point(Point::new_raw_xy(longitude, 0.0))
                .unwrap(),
            ExactGeographicPointLocation {
                geometry: Loc::Interior,
                area: Loc::Interior,
            },
        );
    }
    assert_eq!(
        topology.locate_point(Point::new_raw_xy(0.0, 10.0)).unwrap(),
        ExactGeographicPointLocation {
            geometry: Loc::Boundary,
            area: Loc::Boundary,
        },
    );
}

#[test]
fn pole_to_pole_full_longitude_axis_band_occupies_the_sphere() {
    let world = Shape::Polygon(Polygon::new(
        ring(&[
            (-180.0, -90.0),
            (-90.0, -90.0),
            (0.0, -90.0),
            (90.0, -90.0),
            (180.0, -90.0),
            (180.0, 90.0),
            (90.0, 90.0),
            (0.0, 90.0),
            (-90.0, 90.0),
            (-180.0, 90.0),
            (-180.0, -90.0),
        ]),
        vec![],
    ));
    let topology = exact_topology(&world);
    assert!(topology.sources.rings[0].summary.exact_axis_band);
    for point in [
        crate::geometry::Point::new_raw_xy(0.0, 0.0),
        crate::geometry::Point::new_raw_xy(179.0, 0.0),
        crate::geometry::Point::new_raw_xy(-179.0, 0.0),
    ] {
        assert_eq!(
            topology.locate_point(point).unwrap(),
            ExactGeographicPointLocation {
                geometry: Loc::Interior,
                area: Loc::Interior,
            }
        );
    }
}

#[test]
fn north_pole_ring_vertex_keeps_its_exact_cut_fan_wedge() {
    let shell = ring(&[
        (-120.0, 80.0),
        (0.0, 80.0),
        (120.0, 80.0),
        (0.0, 90.0),
        (-120.0, 80.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (inside, outside) = source_shell_faces(&q, &sources, 0);
    assert!(pole_fan_degree(&q, ChartPole::North) >= 2);
    assert_eq!(q.global_face_count, 2);
    assert_eq!(q.support().unwrap().face_rows.rows_for(inside), &[
        SourceRowId(0)
    ]);
    assert!(q.support().unwrap().face_rows.rows_for(outside).is_empty());
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(*q.cut_interval_faces.last().unwrap())
            .is_empty()
    );
    assert_global_cut_event_wedges(&q);
    assert_source_transition_cycles(&q);
}

#[test]
fn admitted_exterior_pole_ulp_is_normalized_before_chart_noding() {
    let pole = 90.0_f64;
    let exterior_ulp = pole.next_up();
    let cap = Shape::Polygon(Polygon::new(
        ring(&[
            (-10.0, 80.0),
            (10.0, 80.0),
            (10.0, pole),
            (-10.0, pole),
            (-10.0, 80.0),
        ]),
        vec![],
    ));
    let admitted_cap = Shape::Polygon(Polygon::new(
        ring(&[
            (-10.0, 80.0),
            (10.0, 80.0),
            (10.0, exterior_ulp),
            (-10.0, exterior_ulp),
            (-10.0, 80.0),
        ]),
        vec![],
    ));
    let (sources, q) = q_graph_for_shapes(&[cap, admitted_cap]);

    assert!(sources.edges.iter().any(|edge| {
        sources
            .source_edge_points(edge.id)
            .iter()
            .any(|point| point.y.to_bits() == exterior_ulp.to_bits())
    }));
    assert!(q.ports.iter().all(|port| {
        port.point
            .y
            .try_cmp(&ExactRational::from_f64(pole))
            .unwrap()
            .is_le()
    }));
}

#[test]
fn south_pole_ring_vertex_keeps_its_exact_cut_fan_wedge() {
    let shell = ring(&[
        (-120.0, -80.0),
        (0.0, -80.0),
        (120.0, -80.0),
        (0.0, -90.0),
        (-120.0, -80.0),
    ]);
    let shape = Shape::Polygon(Polygon::new(shell, vec![]));
    let (sources, q) = q_graph(&shape);
    let (left, right) = source_shell_faces(&q, &sources, 0);
    assert!(pole_fan_degree(&q, ChartPole::South) >= 2);
    assert!(q.support().unwrap().face_rows.rows_for(left).is_empty());
    assert_eq!(q.support().unwrap().face_rows.rows_for(right), &[
        SourceRowId(0)
    ]);
    assert!(
        q.support()
            .unwrap()
            .face_rows
            .rows_for(*q.cut_interval_faces.first().unwrap())
            .is_empty()
    );
    assert_global_cut_event_wedges(&q);
    assert_source_transition_cycles(&q);
}

#[rstest::rstest]
#[case::copies_2(2)]
#[case::copies_3(3)]
fn duplicate_polygon_members_aggregate_area_by_union(#[case] copies: usize) {
    let square = Shape::Polygon(Polygon::new(
        ring(&[(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]),
        vec![],
    ));

    let source = Shape::geometry_collection(vec![square; copies]).unwrap();
    let topology = exact_topology(&source);
    assert_eq!(
        topology.locate_point(Point::new_raw_xy(2.0, 2.0)).unwrap(),
        ExactGeographicPointLocation {
            geometry: Loc::Interior,
            area: Loc::Interior,
        },
    );
    assert_eq!(
        topology.locate_point(Point::new_raw_xy(2.0, 0.0)).unwrap(),
        ExactGeographicPointLocation {
            geometry: Loc::Boundary,
            area: Loc::Boundary,
        },
    );
}

#[test]
fn polar_hole_excludes_its_cap_and_the_pole() {
    let source = Shape::Polygon(Polygon::new(
        ring(&[
            (0.0, 70.0),
            (60.0, 70.0),
            (120.0, 70.0),
            (180.0, 70.0),
            (-120.0, 70.0),
            (-60.0, 70.0),
            (0.0, 70.0),
        ]),
        vec![ring(&[
            (0.0, 80.0),
            (60.0, 80.0),
            (120.0, 80.0),
            (180.0, 80.0),
            (-120.0, 80.0),
            (-60.0, 80.0),
            (0.0, 80.0),
        ])],
    ));
    let topology = exact_topology(&source);
    assert_eq!(
        topology
            .locate_point(Point::new_raw_xy(0.0, 75.0))
            .unwrap()
            .geometry,
        Loc::Interior,
    );
    for point in [Point::new_raw_xy(0.0, 85.0), Point::new_raw_xy(0.0, 90.0)] {
        assert_eq!(
            topology.locate_point(point).unwrap(),
            ExactGeographicPointLocation {
                geometry: Loc::Exterior,
                area: Loc::Exterior,
            },
        );
    }
}

#[test]
fn native_grad_full_turn_ring_uses_its_admitted_pole() {
    let unit = AngularFactor::try_new("test grads", std::f64::consts::TAU / 400.0).unwrap();
    let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
    let source = Shape::Polygon(Polygon::new(
        ring(&[
            (-200.0, 80.0),
            (-100.0, 80.0),
            (0.0, 80.0),
            (100.0, 80.0),
            (200.0, 80.0),
            (-200.0, 80.0),
        ]),
        vec![],
    ));
    let view = ScalarGeographicView::try_new(frame, &source).expect("native grad cap admits");
    let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
    assert_eq!(frame.pole(), 100.0);
    assert_eq!(
        topology
            .locate_point(Point::new_raw_xy(0.0, frame.pole()))
            .unwrap()
            .geometry,
        Loc::Interior,
    );
    assert_eq!(
        topology
            .locate_point(Point::new_raw_xy(0.0, 70.0))
            .unwrap()
            .geometry,
        Loc::Exterior,
    );
}

#[test]
fn separate_nearby_components_do_not_fill_the_gap_between_them() {
    let left = Shape::Polygon(Polygon::new(
        ring(&[
            (-1.01e-7, -1e-9),
            (-9.9e-8, -1e-9),
            (-9.9e-8, 1e-9),
            (-1.01e-7, 1e-9),
            (-1.01e-7, -1e-9),
        ]),
        vec![],
    ));
    let right = Shape::Polygon(Polygon::new(
        ring(&[
            (9.9e-8, -1e-9),
            (1.01e-7, -1e-9),
            (1.01e-7, 1e-9),
            (9.9e-8, 1e-9),
            (9.9e-8, -1e-9),
        ]),
        vec![],
    ));
    let source = Shape::geometry_collection(vec![left, right]).unwrap();
    let topology = exact_topology(&source);
    assert_eq!(
        topology.locate_point(Point::new_raw_xy(0.0, 0.0)).unwrap(),
        ExactGeographicPointLocation {
            geometry: Loc::Exterior,
            area: Loc::Exterior,
        },
    );
    for x in [-1.0e-7, 1.0e-7] {
        assert_eq!(
            topology
                .locate_point(Point::new_raw_xy(x, 0.0))
                .unwrap()
                .geometry,
            Loc::Interior,
            "component interior at x={x}",
        );
    }
}

#[test]
fn polar_hole_intersection_with_its_pole_cap_is_empty() {
    let polar_hole = Shape::Polygon(Polygon::new(
        ring(&[
            (0.0, 70.0),
            (60.0, 70.0),
            (120.0, 70.0),
            (180.0, 70.0),
            (-120.0, 70.0),
            (-60.0, 70.0),
            (0.0, 70.0),
        ]),
        vec![ring(&[
            (0.0, 80.0),
            (60.0, 80.0),
            (120.0, 80.0),
            (180.0, 80.0),
            (-120.0, 80.0),
            (-60.0, 80.0),
            (0.0, 80.0),
        ])],
    ));
    let pole_cap = Shape::Polygon(Polygon::new(
        ring(&[(120.0, 90.0), (110.0, 85.0), (130.0, 85.0), (120.0, 90.0)]),
        Vec::new(),
    ));

    let intersection = crate::geometry::overlay_all(
        &[&polar_hole, &pole_cap],
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        crate::geometry::OverlayOp::Intersection,
        crate::geometry::Strictness::Strict,
    )
    .unwrap();

    assert!(intersection.is_empty(), "{intersection:?}");
}
