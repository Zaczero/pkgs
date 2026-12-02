use crate::collections::csr::{CsrBuilder, CsrRows};

#[test]
fn retained_quotient_composes_full_rows_and_directed_complements() {
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    let frame = degrees();
    let shell = ring(&[
        (0.0, 0.0),
        (10.0, 0.0),
        (10.0, 10.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ]);
    let shapes = [
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(shell.clone(), SurfaceSide::Left),
            Vec::new(),
        )),
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(shell, SurfaceSide::Right),
            Vec::new(),
        )),
        Shape::Polygon(Polygon::full()),
    ];
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let area = drawing
        .area_rows(&topology, &mut crate::work::Unmetered)
        .unwrap();
    let north = *drawing.faces.cut_interval_faces.last().unwrap();
    assert!(!area.contains(north, SourceRowId(0)));
    assert!(area.contains(north, SourceRowId(1)));
    let mut selected = [0_usize; 2];
    for face in 0..drawing.face_count() {
        let face = GlobalFaceId(u32::try_from(face).unwrap());
        let inside = area.contains(face, SourceRowId(0));
        let complement = area.contains(face, SourceRowId(1));
        assert_ne!(inside, complement);
        assert!(area.contains(face, SourceRowId(2)));
        selected[0] += usize::from(inside);
        selected[1] += usize::from(complement);
    }
    assert!(selected.into_iter().all(|count| count != 0));
}

#[test]
fn retained_quotient_endpoint_aliases_have_zero_extent() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    for (from, to) in [(0.0, 360.0), (-180.0, 180.0), (-10.0, 350.0)] {
        let shape = line(&[(from, 10.0), (to, 10.0)]);
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter())
                .unwrap();
        let topology =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        let drawing = super::retained::RetainedQDrawing::build(
            &topology,
            "test",
            &mut crate::work::Unmetered,
        )
        .unwrap();
        let support = drawing
            .row_support(&topology, &mut crate::work::Unmetered)
            .unwrap();
        assert_eq!(drawing.face_count(), 1, "{from} -> {to} is not a lap");
        assert!((0..drawing.span_count()).all(|span| support.span(0, span) == Loc::Exterior));
        assert_eq!(
            (0..drawing.node_count())
                .filter(|&node| support.node(0, node) != Loc::Exterior)
                .count(),
            1,
        );
        assert!((0..drawing.node_count()).all(|node| support.node(0, node) != Loc::Boundary));
    }
}

#[test]
fn retained_quotient_keeps_an_explicit_waypoint_lap_as_a_closed_curve() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    let shape = line(&[(0.0, 10.0), (120.0, 10.0), (240.0, 10.0), (360.0, 10.0)]);
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    assert_eq!(
        drawing.face_count(),
        2,
        "the complete latitude circle separates the globe"
    );
    let support = drawing
        .row_support(&topology, &mut crate::work::Unmetered)
        .unwrap();
    assert!((0..drawing.span_count()).any(|span| support.span(0, span) == Loc::Interior));
    assert!((0..drawing.node_count()).all(|node| support.node(0, node) != Loc::Boundary));
}

#[test]
fn retained_quotient_conditions_an_authentic_half_turn_before_encoding() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    let source = line(&[(-10.0, 10.0), (170.0, 10.0)]);
    let unrelated = crate::io::parse_wkt("MULTIPOINT((0 -20),(90 -20))").unwrap();
    let inputs = crate::geographic::GeographicInputs::try_from_shapes(
        frame,
        [&source, &unrelated].into_iter(),
    )
    .unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    assert!(topology.q.spans.iter().any(|span| {
        let [a, b] = span.ports.map(|port| &topology.q.port(port).point.x);
        same_topological_coordinate(a.try_subtract(b).unwrap().round().unwrap().abs(), 180.0)
    }));
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    for atom in &drawing.graph.atoms {
        let [a, b] = atom.ends.map(|site| {
            let [x, _] = drawing.graph.exact_site(site).unwrap();
            ExactRational::from_dyadic(x)
        });
        assert!(a.try_subtract(&b).unwrap().round().unwrap().abs() <= 90.0);
    }
    assert_eq!(drawing.face_count(), 1);
    let support = drawing
        .row_support(&topology, &mut crate::work::Unmetered)
        .unwrap();
    assert_eq!(
        (0..drawing.node_count())
            .filter(|&node| support.node(0, node) == Loc::Boundary)
            .count(),
        2,
    );
}

#[test]
fn retained_quotient_bindings_preserve_original_conditioned_intervals() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    let source = line(&[(-10.0, 10.0), (170.0, 10.0)]);
    let unrelated = crate::io::parse_wkt("MULTIPOINT((0 -20),(90 -20))").unwrap();
    let inputs = crate::geographic::GeographicInputs::try_from_shapes(
        frame,
        [&source, &unrelated].into_iter(),
    )
    .unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let mut intervals = Vec::new();
    for span in 0..drawing.span_count() {
        let dart = u32::try_from(span).unwrap().wrapping_mul(2);
        for (forward, backward) in drawing
            .span_bindings(&topology, dart)
            .zip(drawing.span_bindings(&topology, dart ^ 1))
        {
            assert_eq!(forward.owner().source_edge, SourceEdgeId(0));
            assert_ne!(forward.forward(), backward.forward());
            assert_eq!(forward.input_images(), backward.input_images());
            let interval = forward
                .source_interval(&mut crate::work::Unmetered)
                .unwrap();
            assert_eq!(
                interval,
                backward
                    .source_interval(&mut crate::work::Unmetered)
                    .unwrap(),
            );
            assert!(
                interval
                    .start
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_ge()
            );
            assert!(interval.end.try_cmp(&ExactRational::one()).unwrap().is_le());
            assert!(
                interval
                    .end
                    .try_subtract(&interval.start)
                    .unwrap()
                    .try_cmp(&ExactRational::from_f64(0.5))
                    .unwrap()
                    .is_le(),
                "a quarter-period carrier uses at most half the authentic original half-turn",
            );
            intervals.push(interval);
        }
    }
    assert!(!intervals.is_empty());
    super::try_sort_by(&mut intervals, |a, b| a.start.try_cmp(&b.start)).unwrap();
    let mut covered = ExactRational::zero();
    for interval in intervals {
        assert!(interval.start.try_cmp(&covered).unwrap().is_le());
        if interval.end.try_cmp(&covered).unwrap().is_gt() {
            covered = interval.end;
        }
    }
    assert_eq!(covered, ExactRational::one());
}

#[test]
fn retained_quotient_unifies_pole_ports_without_fabricating_pole_linework() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    for (shapes, expected_degree) in [
        (
            vec![
                line(&[(0.0, 80.0), (0.0, 90.0)]),
                line(&[(90.0, 80.0), (90.0, 90.0)]),
            ],
            2,
        ),
        (vec![line(&[(0.0, 90.0), (90.0, 90.0)])], 0),
    ] {
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
        let topology =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        let drawing = super::retained::RetainedQDrawing::build(
            &topology,
            "test",
            &mut crate::work::Unmetered,
        )
        .unwrap();
        let support = drawing
            .row_support(&topology, &mut crate::work::Unmetered)
            .unwrap();
        let poles = drawing
            .cells
            .nodes
            .iter()
            .filter(|node| node.pole == Some(ChartPole::North))
            .collect::<Vec<_>>();
        assert_eq!(poles.len(), 1);
        let degree = drawing
            .incident_darts(poles[0].id.0)
            .filter(|&dart| support.any_span((dart / 2) as usize))
            .count();
        assert_eq!(degree, expected_degree);
        assert_eq!(drawing.face_count(), 1);
    }
}

#[test]
fn retained_pole_lens_keeps_curves_with_the_same_physical_endpoints() {
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = degrees();
    let source = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            ring(&[(10.0, 80.0), (20.0, 90.0), (0.0, 90.0), (10.0, 80.0)]),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ));
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&source].into_iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let mut work = crate::work::Unmetered;
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "pole lens port lending", &mut work)
            .unwrap();
    let support = drawing.row_support(&topology, &mut work).unwrap();
    assert!(
        (0..drawing.face_count()).any(|face| { support.face(0, u32::try_from(face).unwrap()) })
    );
    let boundary = (0..drawing.span_count())
        .filter(|&span| {
            let dart = u32::try_from(span).unwrap().wrapping_mul(2);
            support.face(0, drawing.left_face(dart)) != support.face(0, drawing.left_face(dart ^ 1))
        })
        .collect::<Vec<_>>();
    assert_eq!(boundary.len(), 2);
    let ends = |span| {
        let mut nodes = drawing.span_nodes(span);
        nodes.sort_unstable();
        nodes
    };
    assert_eq!(ends(boundary[0]), ends(boundary[1]));
    let pole_port = |span: usize| {
        let dart = &drawing.cells.darts[span.wrapping_mul(2)];
        [dart.from_port, dart.to_port]
            .into_iter()
            .find(|&port| {
                let node = drawing.cells.port(port).node;
                drawing.cells.physical_node(node).pole == Some(ChartPole::North)
            })
            .unwrap()
    };
    let [a, b] = [boundary[0], boundary[1]].map(pole_port);
    assert_ne!(a, b);
    assert_ne!(drawing.cells.port(a).point.x, drawing.cells.port(b).point.x,);
}

#[test]
fn native_q_overlay_preserves_a_thin_original_face_and_exact_contact() {
    let m = 4_503_599_627_370_496.0;
    let unit = crate::geographic::AngularFactor::try_new(
        "large native angular unit",
        std::f64::consts::PI / (180.0 * m),
    )
    .unwrap();
    let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
    let a = Shape::Polygon(Polygon::new(
        ring(&[(m, 0.0), (m + 1.0, 3.0), (m + 1.0, 4.0), (m, 0.0)]),
        Vec::new(),
    ));
    let b = Shape::Polygon(Polygon::new(
        ring(&[
            (m - 1.0, 0.0),
            (m + 1.0, 0.0),
            (m + 1.0, 1.0),
            (m - 1.0, 1.0),
            (m - 1.0, 0.0),
        ]),
        Vec::new(),
    ));
    let tangent = Shape::Polygon(Polygon::new(
        ring(&[
            (m - 1.0, -1.0),
            (m + 1.0, -1.0),
            (m + 1.0, 0.0),
            (m - 1.0, 0.0),
            (m - 1.0, -1.0),
        ]),
        Vec::new(),
    ));
    let intersect = |shapes: [&Shape; 2]| {
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.into_iter())
                .unwrap();
        let topology =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        super::super::overlay::exact_geographic_overlay::<crate::crs::GeodesicMetric>(
            &topology,
            crate::geometry::OverlayOp::Intersection,
            crate::geometry::CoordinateAxes::XY,
            false,
            None,
        )
        .unwrap()
    };
    for shapes in [[&a, &b], [&b, &a]] {
        // At y=1 the exact triangle has distinct X offsets 1/4 and 1/3,
        // both rounded to m. Reselecting rounded inputs erased the face.
        let output = intersect(shapes);
        let Shape::Polygon(output) = output else {
            panic!("the exact intersection selects a positive face: {output:?}");
        };
        let mut sites = output
            .shell()
            .unwrap()
            .coords()
            .iter()
            .map(crate::geometry::PointKey::new)
            .collect::<Vec<_>>();
        sites.sort_unstable();
        sites.dedup();
        assert_eq!(sites.len(), 3);
        for xy in [(m, 0.0), (m, 1.0), (m + 1.0, 1.0)] {
            assert!(
                sites.contains(&crate::geometry::PointKey::new(Point::new_raw_xy(
                    xy.0, xy.1
                )))
            );
        }
    }
    for shapes in [[&a, &tangent], [&tangent, &a]] {
        let output = intersect(shapes);
        let Shape::Point(point) = output else {
            panic!("the exact tangent intersection selects one site: {output:?}");
        };
        assert_eq!(
            crate::geometry::PointKey::new(point),
            crate::geometry::PointKey::new(Point::new_raw_xy(m, 0.0))
        );
    }
}

#[rstest::rstest]
#[case::unchanged_crossing("MULTILINESTRING((0 0,2 2),(0 2,2 0))", 3, 0)]
#[case::native_conditioning("LINESTRING(-80 0,80 0)", 0, 2)]
#[case::native_contact(
    "GEOMETRYCOLLECTION(LINESTRING(0 0,3 1),LINESTRING(1 -1,1 1),POINT(0.5 0.16666666666666666))",
    3,
    1
)]
fn native_q_growth_continues_exact_charges_once(
    #[case] wkt: &str,
    #[case] exact_growth: usize,
    #[case] native_growth: usize,
) {
    use crate::geometry::ExpansionBudget;
    use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;
    use crate::work::Unmetered;

    let shape = crate::io::parse_wkt(wkt).unwrap();
    let frame = GeographicFrame::crs84();
    let view = crate::geographic::ScalarGeographicView::try_new(frame, &shape).unwrap();
    let mut account = ExpansionBudget::new("Q growth", "generated items");
    let after_exact = GENERATED_ITEM_LIMIT.checked_sub(native_growth).unwrap();
    let initial = after_exact.checked_sub(exact_growth).unwrap();
    account.add(initial).unwrap();
    let topology = ExactGeographicTopology::from_views_with_work_and_expansion_budget(
        frame,
        std::iter::once(view),
        &mut account,
        &mut Unmetered,
    )
    .unwrap();
    assert_eq!(account.used(), after_exact);
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "Q growth", &mut Unmetered).unwrap();
    let mut continuation = topology.expansion_budget("Q growth", "generated items");
    drawing
        .charge_growth(&topology, &mut account, &mut Unmetered)
        .unwrap();
    drawing
        .charge_growth(&topology, &mut continuation, &mut Unmetered)
        .unwrap();
    assert_eq!(account.used(), GENERATED_ITEM_LIMIT);
    assert_eq!(continuation.used(), GENERATED_ITEM_LIMIT);
    assert!(matches!(
        continuation.add(1).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge {
            operation: "Q growth", produced, limit, ..
        }) if *produced == GENERATED_ITEM_LIMIT + 1 && *limit == GENERATED_ITEM_LIMIT
    ));
}

#[test]
fn native_q_publication_preserves_physical_interior_under_axis_reversal() {
    for (longitude_east, latitude_north) in
        [(true, true), (false, true), (true, false), (false, false)]
    {
        let unit =
            crate::geographic::AngularFactor::try_new("degrees", std::f64::consts::PI / 180.0)
                .unwrap();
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
        let sx = if longitude_east { 1.0 } else { -1.0 };
        let sy = if latitude_north { 1.0 } else { -1.0 };
        let points = [
            (0.0, 0.0),
            (10.0, 0.0),
            (10.0, 10.0),
            (0.0, 10.0),
            (0.0, 0.0),
        ]
        .map(|(x, y)| (sx * x, sy * y));
        let source =
            Shape::Polygon(Polygon::new(ring(&points), Vec::new()).into_directed_surface());
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, [&source].into_iter())
                .unwrap();
        let topology =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        let output = super::super::overlay::exact_geographic_overlay::<crate::crs::GeodesicMetric>(
            &topology,
            crate::geometry::OverlayOp::Union,
            crate::geometry::CoordinateAxes::XY,
            false,
            None,
        )
        .unwrap();
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, [&output].into_iter())
                .unwrap();
        let readback =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        for ((x, y), expected) in [
            ((5.0, 5.0), crate::geometry::Loc::Interior),
            ((20.0, 5.0), crate::geometry::Loc::Exterior),
        ] {
            assert_eq!(
                readback
                    .locate_point(Point::new_raw_xy(sx * x, sy * y))
                    .unwrap()
                    .area,
                expected,
                "longitude_east={longitude_east}, latitude_north={latitude_north}",
            );
        }
    }
}

#[test]
fn retained_quotient_uses_native_longitudes_when_lifted_doubles_coincide() {
    let frame = degrees();
    let shapes = [
        line(&[(0.0, 10.0), (120.0, 10.0), (240.0, 10.0), (360.0, 10.0)]),
        Shape::Point(Point::new_raw_xy(-10.0, 30.0)),
        Shape::Point(Point::new_raw_xy(1.0, 20.0)),
        Shape::Point(Point::new_raw_xy(1.0_f64.next_up(), 20.0)),
    ];
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let points = drawing
        .graph
        .sites
        .iter()
        .enumerate()
        .filter(|(_, point)| same_topological_coordinate(point.y, 20.0))
        .map(|(site, point)| (site, point.x))
        .collect::<Vec<_>>();
    assert_eq!(points.len(), 2);
    assert_eq!(points.iter().map(|(_, x)| *x).collect::<Vec<_>>(), [
        1.0,
        1.0_f64.next_up()
    ]);
    assert_ne!(
        drawing.cells.ports[points[0].0].node,
        drawing.cells.ports[points[1].0].node,
    );
    assert_eq!(
        drawing
            .graph
            .longitude_turn(u32::try_from(points[0].0).unwrap()),
        1,
        "the fixture must exercise the lossy lifted-double spelling",
    );
}
fn fixture_port_rows(members: [&[u32]; 3]) -> CsrRows<QPortId> {
    let mut rows = CsrBuilder::<_, usize>::with_capacity(5, members.len());
    for row in members {
        rows.push_row(row.iter().copied().map(QPortId)).unwrap();
    }
    rows.finish_rows().unwrap()
}

#[test]
fn encoded_cut_meridian_uses_the_west_face_on_both_vertical_germs() {
    let frame = degrees();
    let positions = [
        (0.0, 0.0),
        (0.0, 10.0),
        (10.0, 5.0),
        (360.0, 0.0),
        (360.0, 10.0),
    ];
    let owners = [0, 1, 2, 0, 1];
    let ports = positions
        .into_iter()
        .enumerate()
        .map(|(port, (x, y))| QPort {
            id: QPortId(u32::try_from(port).unwrap()),
            point: ExactChartPoint::from_rationals(
                ExactRational::from_f64(x),
                ExactRational::from_f64(y),
            ),
            node: QNodeId(owners[port]),
            cut: x == 0.0 || same_topological_coordinate(x, 360.0),
        })
        .collect::<Vec<_>>();
    let nodes = vec![
        QNode {
            id: QNodeId(0),
            pole: None,
        },
        QNode {
            id: QNodeId(1),
            pole: None,
        },
        QNode {
            id: QNodeId(2),
            pole: None,
        },
    ];
    let spans = [[0, 1], [1, 2], [2, 0]]
        .into_iter()
        .enumerate()
        .map(|(span, ends)| ChartSpan {
            id: ChartSpanId(u32::try_from(span).unwrap()),
            ports: ends.map(QPortId),
            nodes: ends.map(|port| ports[port as usize].node),
            owners: Box::new([]),
        })
        .collect();
    let chart = QuotientFaces::build(frame, CutChart {
        cut: ExactRational::zero(),
        cut_east: ExactRational::from_f64(360.0),
        ports,
        nodes,
        node_ports: fixture_port_rows([&[0, 3], &[1, 4], &[2]]),
        spans,
        source_edge_ports: Vec::new(),
        source_point_ports: Vec::new(),
    })
    .unwrap();
    let faces = global_face_structure(frame, &chart).unwrap();
    assert_eq!(faces.count, 2);
    let [west, east] = faces.span_global_faces[0].unwrap();
    assert_ne!(west, east);
    assert!(faces.cut_interval_faces.iter().all(|&face| face == west));
}

#[test]
fn encoded_pole_meridian_uses_a_one_sided_cut_sector() {
    let frame = degrees();
    let positions = [
        (0.0, 0.0),
        (0.0, 90.0),
        (90.0, 0.0),
        (90.0, 90.0),
        (360.0, 0.0),
    ];
    let owners = [0, 1, 2, 1, 0];
    let ports = positions
        .into_iter()
        .enumerate()
        .map(|(port, (x, y))| QPort {
            id: QPortId(u32::try_from(port).unwrap()),
            point: ExactChartPoint::from_rationals(
                ExactRational::from_f64(x),
                ExactRational::from_f64(y),
            ),
            node: QNodeId(owners[port]),
            cut: x == 0.0 || same_topological_coordinate(x, 360.0),
        })
        .collect::<Vec<_>>();
    let nodes = vec![
        QNode {
            id: QNodeId(0),
            pole: None,
        },
        QNode {
            id: QNodeId(1),
            pole: Some(ChartPole::North),
        },
        QNode {
            id: QNodeId(2),
            pole: None,
        },
    ];
    let spans = [[0, 2], [2, 3], [1, 0]]
        .into_iter()
        .enumerate()
        .map(|(span, ends)| ChartSpan {
            id: ChartSpanId(u32::try_from(span).unwrap()),
            ports: ends.map(QPortId),
            nodes: ends.map(|port| ports[port as usize].node),
            owners: Box::new([]),
        })
        .collect();
    let chart = QuotientFaces::build(frame, CutChart {
        cut: ExactRational::zero(),
        cut_east: ExactRational::from_f64(360.0),
        ports,
        nodes,
        node_ports: fixture_port_rows([&[0, 4], &[1, 3], &[2]]),
        spans,
        source_edge_ports: Vec::new(),
        source_point_ports: Vec::new(),
    })
    .unwrap();
    let faces = global_face_structure(frame, &chart).unwrap();
    assert_eq!(faces.count, 2);
    let [east, west] = faces.span_global_faces[2].unwrap();
    assert_ne!(east, west);
    assert!(faces.cut_interval_faces.iter().all(|&face| face == west));
}

#[test]
fn retained_cut_contacts_keep_a_subnormal_gap_and_a_cut_aligned_pole_edge() {
    use crate::geometry::graph::{ArealLayout, CellSelection, CellTopology as _, selected_layout};
    let frame = degrees();
    let gap = f64::from_bits(1);
    let shapes = [
        line(&[(gap, 0.0), (120.0, 0.0), (-120.0, 0.0), (0.0, 0.0)]),
        line(&[(0.0, 0.0), (0.0, 90.0)]),
    ];
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    assert_eq!(topology.q.cut.sign(), ExactSign::Positive);
    assert_eq!(topology.q.cut.round().unwrap(), 0.0);
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let support = drawing
        .row_support(&topology, &mut crate::work::Unmetered)
        .unwrap();
    let endpoints = [
        drawing.source_edge_nodes(SourceEdgeId(0))[0],
        drawing.source_edge_nodes(SourceEdgeId(2))[1],
    ];
    assert_ne!(endpoints[0], endpoints[1]);
    assert_eq!(
        drawing.node_point(endpoints[0].0).x.to_bits(),
        gap.to_bits()
    );
    assert_eq!(drawing.node_point(endpoints[1].0).x, 0.0);
    assert!(
        endpoints
            .iter()
            .all(|node| support.node(0, node.0 as usize) == Loc::Boundary)
    );
    // Structural chart walls can divide faces without closing source support.
    // The actual equatorial row must still be one open, nonareal path.
    let layout = selected_layout(&drawing, &CellSelection::row(&support, 0));
    assert!(matches!(layout.areal, ArealLayout::Empty));
    assert!(layout.points.is_empty());
    assert_eq!(layout.lines.len(), 1);
    let walk = &layout.lines[0];
    let mut nodes = walk.nodes(&drawing);
    let first = nodes.next().unwrap();
    let last = nodes.last().unwrap_or(first);
    let mut actual_ends = [first, last];
    let mut original_ends = endpoints.map(|node| node.0);
    actual_ends.sort_unstable();
    original_ends.sort_unstable();
    assert_eq!(actual_ends, original_ends, "the subnormal gap stays open");
    let mut original_edges = std::collections::BTreeSet::new();
    for &dart in walk.darts() {
        let bindings = drawing.span_bindings(&topology, dart).collect::<Vec<_>>();
        assert!(
            !bindings.is_empty(),
            "structural walls are not source linework"
        );
        for binding in bindings {
            original_edges.insert(binding.owner().source_edge.0);
        }
        let curve = drawing.dart(dart);
        assert!(
            [curve.from_port, curve.to_port]
                .iter()
                .all(|port| drawing.graph.sites[port.0 as usize].y == 0.0)
        );
    }
    assert_eq!(original_edges.into_iter().collect::<Vec<_>>(), [0, 1, 2]);
    let pole = drawing
        .cells
        .nodes
        .iter()
        .find(|node| node.pole == Some(ChartPole::North))
        .unwrap();
    let degree = drawing
        .incident_darts(pole.id.0)
        .filter(|&dart| support.any_span((dart / 2) as usize))
        .count();
    assert_eq!(degree, 1);
}

#[test]
fn retained_quotient_composes_collapsed_shells_and_closed_holes() {
    use crate::geometry::graph::CellTopology as _;
    let frame = degrees();
    for (wkt, center, empty) in [
        ("POLYGON((0 0,2 0,4 0,0 0))", Loc::Interior, false),
        (
            "POLYGON((0 0,2 0,4 0,0 0),(1 -1,3 -1,3 1,1 1,1 -1))",
            Loc::Exterior,
            false,
        ),
        (
            "POLYGON((0 0,2 0,4 0,0 0),(0 0,2 0,4 0,0 0))",
            Loc::Exterior,
            true,
        ),
    ] {
        let shape = crate::io::parse_wkt(wkt).unwrap();
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter())
                .unwrap();
        let topology =
            ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
        let drawing = super::retained::RetainedQDrawing::build(
            &topology,
            "test",
            &mut crate::work::Unmetered,
        )
        .unwrap();
        let support = drawing
            .row_support(&topology, &mut crate::work::Unmetered)
            .unwrap();
        let node_at = |x, y| {
            let site = drawing
                .graph
                .sites
                .iter()
                .position(|&site| site == XY::new(x, y))
                .unwrap();
            drawing.cells.ports[site].node.0 as usize
        };
        assert_eq!(support.node(0, node_at(2.0, 0.0)), center, "{wkt}");
        assert!(
            (0..drawing.face_count()).all(|face| !support.face(0, u32::try_from(face).unwrap()))
        );
        if empty {
            assert!((0..drawing.span_count()).all(|span| support.span(0, span) == Loc::Exterior));
            assert!((0..drawing.node_count()).all(|node| support.node(0, node) == Loc::Exterior));
        } else {
            assert_eq!(support.node(0, node_at(0.0, 0.0)), Loc::Boundary);
            assert_eq!(support.node(0, node_at(4.0, 0.0)), Loc::Boundary);
        }
    }
}

#[test]
fn retained_quotient_composes_line_endpoint_parity_across_the_seam() {
    let frame = degrees();
    let shape = crate::io::parse_wkt("MULTILINESTRING((170 0,180 0),(-180 0,-170 0))").unwrap();
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let support = drawing
        .row_support(&topology, &mut crate::work::Unmetered)
        .unwrap();
    for (longitude, expected) in [
        (-180.0, Loc::Interior),
        (170.0, Loc::Boundary),
        (-170.0, Loc::Boundary),
    ] {
        let site = drawing
            .graph
            .sites
            .iter()
            .position(|&site| site == XY::new(longitude, 0.0))
            .unwrap();
        assert_eq!(
            support.node(0, drawing.cells.ports[site].node.0 as usize),
            expected
        );
    }
}

#[test]
fn retained_pole_lens_keeps_its_two_source_area_cycle() {
    use crate::geometry::graph::{ArealLayout, CellSelection, selected_layout};
    let frame = degrees();
    let shape = Shape::Polygon(
        Polygon::new(
            ring(&[(0.0, 90.0), (180.0, 0.0), (90.0, 90.0), (0.0, 90.0)]),
            Vec::new(),
        )
        .into_directed_surface(),
    );
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let drawing =
        super::retained::RetainedQDrawing::build(&topology, "test", &mut crate::work::Unmetered)
            .unwrap();
    let support = drawing
        .row_support(&topology, &mut crate::work::Unmetered)
        .unwrap();
    let layout = selected_layout(
        &drawing,
        &CellSelection::overlay(&support, OverlayOp::Union),
    );
    assert!(layout.lines.is_empty());
    assert!(layout.points.is_empty());
    let ArealLayout::Boundaries(walks) = layout.areal else {
        panic!("two distinct pole-to-site curves enclose the lens");
    };
    assert_eq!(walks.len(), 1);
    let walk = &walks[0].1;
    let nodes = walk.nodes(&drawing).collect::<Vec<_>>();
    assert_eq!(nodes.first(), nodes.last());
    let mut ranges = [Vec::new(), Vec::new()];
    let mut pole_gauges = Vec::new();
    for &dart in walk.darts() {
        let bindings = drawing.span_bindings(&topology, dart).collect::<Vec<_>>();
        assert!(
            !bindings.is_empty(),
            "no structural pole bridge supplies lens area"
        );
        for binding in bindings {
            let edge = binding.owner().source_edge.0 as usize;
            assert!(
                edge < 2,
                "only the two nonconstant source edges bound the lens"
            );
            assert!(
                binding.forward(),
                "the selected lens stays left of its sources"
            );
            ranges[edge].push(
                binding
                    .source_interval(&mut crate::work::Unmetered)
                    .unwrap(),
            );
        }
        let curve = drawing.dart(dart);
        let ends =
            [curve.from_port, curve.to_port].map(|port| drawing.graph.sites[port.0 as usize]);
        assert!(
            !ends
                .iter()
                .all(|point| same_topological_coordinate(point.y, 90.0))
        );
        pole_gauges.extend(
            ends.iter()
                .filter(|point| same_topological_coordinate(point.y, 90.0))
                .map(|point| point.x),
        );
    }
    pole_gauges.sort_unstable_by(f64::total_cmp);
    assert_eq!(pole_gauges, [0.0, 90.0]);
    // Conditioning may split either native branch. It must still retain every
    // original interval, with no invented gap or parameter outside the source.
    for source_ranges in &mut ranges {
        source_ranges.sort_unstable_by(|a, b| a.start.try_cmp(&b.start).unwrap());
        let mut covered = ExactRational::zero();
        for range in source_ranges {
            assert!(!range.start.try_cmp(&ExactRational::zero()).unwrap().is_lt());
            assert!(!range.end.try_cmp(&ExactRational::one()).unwrap().is_gt());
            assert!(!range.start.try_cmp(&range.end).unwrap().is_gt());
            assert!(!range.start.try_cmp(&covered).unwrap().is_gt());
            if range.end.try_cmp(&covered).unwrap().is_gt() {
                covered = range.end.clone();
            }
        }
        assert_eq!(covered, ExactRational::one());
    }
    let query =
        super::native_region::NativeChartQuery::borrow(&topology, &drawing, &support).unwrap();
    for ((x, y), expected) in [
        ((120.0, 45.0), Loc::Interior),
        ((90.0, 45.0), Loc::Boundary),
        ((0.0, 90.0), Loc::Boundary),
        ((120.0, 15.0), Loc::Exterior),
        ((120.0, 75.0), Loc::Exterior),
        ((-120.0, 45.0), Loc::Exterior),
        ((0.0, -90.0), Loc::Exterior),
    ] {
        assert_eq!(
            query.area_location(Point::new_raw_xy(x, y)).unwrap(),
            expected
        );
    }
}
