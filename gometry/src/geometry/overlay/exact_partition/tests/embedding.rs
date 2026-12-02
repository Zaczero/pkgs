use crate::geometry::graph::CellTopology as _;

#[test]
fn encoded_operand_contact_survives_erasure_of_the_raw_intersection_face() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::overlay::overlay_all;

    let triangle = crate::io::parse_wkt(
        "POLYGON((4503599627370496 0,4503599627370497 3,4503599627370497 4,4503599627370496 0))",
    )
    .unwrap();
    let rectangle = crate::io::parse_wkt(
        "POLYGON((4503599627370495 0,4503599627370497 0,4503599627370497 1,4503599627370495 1,4503599627370495 0))",
    )
    .unwrap();
    // At 2^52, both raw crossings on y=1 encode to (2^52,1). The
    // triangle's lower spur cancels, but its surviving upper area has that
    // point in its closure and the rectangle meets it there.
    for operands in [[&triangle, &rectangle], [&rectangle, &triangle]] {
        let result = overlay_all(
            &operands,
            TopologyDomain::Cartesian,
            crate::geometry::OverlayOp::Intersection,
            Strictness::Lenient,
        )
        .unwrap();
        let Shape::Point(point) = result else {
            panic!("encoded operand closures intersect in one point, got {result:?}");
        };
        assert_eq!(point.x, 4_503_599_627_370_496.0);
        assert_eq!(point.y, 1.0);
    }
}

#[test]
fn rounded_chord_contact_becomes_a_shared_encoded_site() {
    let point = XY::new(0.5, 1.0 / 6.0);
    let case = run(&[
        seg(0.0, 0.0, 3.0, 1.0),
        seg(1.0, -1.0, 1.0, 1.0),
        seg(point.x, point.y, point.x, point.y),
    ]);
    let partition = case.partition();
    let start = partition.stored_node(XY::new(0.0, 0.0)).unwrap();
    let crossing = partition.crossings()[0];
    let isolated = partition.point_nodes[0];
    let (topology, edges) = partition.local_topology().unwrap();
    let faces = partition.global_faces(&topology, &edges).unwrap();
    let mut cells = ArealCells {
        faces: vec![false; faces.count as usize],
        spans: vec![false; partition.spans.len()],
        nodes: vec![false; partition.node_count()],
    };
    for (index, span) in partition.spans.iter().enumerate() {
        cells.spans[index] = (span.start == start && span.end == crossing)
            || (span.end == start && span.start == crossing);
    }
    cells.nodes[isolated.0 as usize] = true;
    let plan = cells
        .emission_plan(&partition, &topology, &edges, &faces)
        .unwrap();
    let emission = plan.emission(&topology, &edges);
    let mut budget = ExpansionBudget::new("test", "retained drawing");
    let embedding = partition.embed(&[&emission], "test", &mut budget).unwrap();
    assert!(embedding.retained.is_some());
    assert_eq!(embedding.xy(crossing), partition.nearest_xy(crossing));
    let parts = embedding
        .node_parts(&partition, &plan, &topology, &edges, &emission)
        .unwrap();
    assert!(
        parts.points.is_empty(),
        "the encoded point is absorbed by the routed line"
    );
    assert!(parts.polygons.is_empty());
    assert_eq!(parts.lines.len(), 1);
    let coordinates = parts.lines[0]
        .iter()
        .map(|&node| embedding.xy(node))
        .collect::<Vec<_>>();
    assert!(coordinates.contains(&point));
    assert_eq!(coordinates.len(), 3);
    assert!(coordinates.contains(&partition.nearest_xy(start)));
    assert!(coordinates.contains(&partition.nearest_xy(crossing)));
}

#[test]
fn retained_polygon_roles_follow_actual_inserted_sites() {
    let point = XY::new(0.5, 1.0 / 6.0);
    let shapes = [
        crate::io::parse_wkt("POLYGON ((0 0,3 1,0 3,0 0))").unwrap(),
        crate::io::parse_wkt("LINESTRING (1 -1,1 1)").unwrap(),
        Shape::Point(Point::new_raw_xy(point.x, point.y)),
    ];
    let inventory = ExactSourceInventory::from_shapes(&shapes).unwrap();
    let mut budget = ExpansionBudget::new("union", "retained drawing");
    let partition = inventory.partition(&mut budget).unwrap();
    let (topology, edges) = partition.local_topology().unwrap();
    let global = partition.global_faces(&topology, &edges).unwrap();
    let selected = inventory
        .select_cells(
            &partition,
            &topology,
            &edges,
            &global,
            crate::geometry::OverlayOp::Union,
            false,
        )
        .unwrap();
    let plan = selected
        .emission_plan(&partition, &topology, &edges, &global)
        .unwrap();
    let emission = plan.emission(&topology, &edges);
    let embedding = partition.embed(&[&emission], "union", &mut budget).unwrap();
    assert!(embedding.retained.is_some());
    let parts = embedding
        .node_parts(&partition, &plan, &topology, &edges, &emission)
        .unwrap();
    assert_eq!(parts.polygons.len(), 1);
    let ring = &parts.polygons[0][0];
    assert!(ring.iter().any(|&node| embedding.xy(node) == point));
    let preserved = (0..partition.spans.len())
        .map(|span| {
            partition
                .owners(span)
                .iter()
                .any(|&(source, _)| inventory.source_operand(source as usize) == 0)
        })
        .collect::<Vec<_>>();
    let roles = plan
        .polygon_edge_roles(
            &partition, &embedding, &parts, &topology, &edges, &preserved,
        )
        .unwrap();
    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0].len(), 1);
    assert_eq!(roles[0][0].len(), ring.len() - 1);
    assert!(roles[0][0].iter().all(|&generated| !generated));
}

#[test]
fn retained_span_growth_uses_the_existing_operation_budget() {
    let point = XY::new(0.5, 1.0 / 6.0);
    let case = run(&[
        seg(0.0, 0.0, 3.0, 1.0),
        seg(1.0, -1.0, 1.0, 1.0),
        seg(point.x, point.y, point.x, point.y),
    ]);
    let partition = case.partition();
    let mut budget = ExpansionBudget::new("test", "retained drawing");
    budget.add(11).unwrap();
    let drawing = retained::RetainedDrawing::build(&partition, "test", &mut budget).unwrap();
    assert_eq!(drawing.cells.span_count(), partition.spans.len() + 1);
    assert_eq!(budget.used(), 12);
}

#[test]
fn overlap_coalescing_credits_retained_span_growth() {
    let point = XY::new(0.5, 1.0 / 6.0);
    let case = run(&[
        seg(0.0, 0.0, 3.0, 1.0),
        seg(0.0, 0.0, 6.0, 2.0),
        seg(0.0, 0.0, 9.0, 3.0),
        seg(3.0, 1.0, 6.0, 2.0),
        seg(3.0, 1.0, 9.0, 3.0),
        seg(6.0, 2.0, 9.0, 3.0),
        seg(1.0, -1.0, 1.0, 1.0),
        seg(point.x, point.y, point.x, point.y),
    ]);
    let partition = case.partition();
    assert!(partition.spans.len() < partition.source_span_baseline);
    let mut budget = ExpansionBudget::new("test", "retained drawing");
    budget.add(11).unwrap();
    let drawing = retained::RetainedDrawing::build(&partition, "test", &mut budget).unwrap();
    assert!(drawing.cells.span_count() > partition.spans.len());
    assert!(drawing.cells.span_count() <= partition.source_span_baseline);
    assert_eq!(budget.used(), 11);
}

#[test]
fn certificate_ignores_unemitted_segment_suffix() {
    let case = run(&[seg(0.0, 0.0, 1.0, 0.0), seg(10.0, 0.0, 11.0, 0.0)]);
    let partition = case.partition();
    let emission = partition.span_emission(0..u32::try_from(partition.spans.len()).unwrap());
    let embedding = embedding::Embedding::nearest(&partition);
    let mut segments = emission
        .items
        .iter()
        .map(|&item| embedding::Embedding::segment_at(embedding.coordinates(), item))
        .collect::<Vec<_>>();
    segments.push(segments[0]);
    let mut witnesses = WitnessLog::default();
    assert!(
        embedding::certify(
            &partition,
            &embedding,
            &[&emission],
            &[&segments],
            &mut witnesses,
        )
        .unwrap()
        .is_continue()
    );
    assert!(witnesses.0.is_empty());
}

#[test]
fn emitted_chords_allow_only_prescribed_endpoint_contacts() {
    let a = (NodeId(0), XY::new(0.0, 0.0));
    let b = (NodeId(1), XY::new(2.0, 0.0));
    let c = (NodeId(2), XY::new(2.0, 2.0));
    let d = (NodeId(3), XY::new(4.0, 0.0));
    let middle = (NodeId(4), XY::new(1.0, 0.0));
    for right in [[b, c], [b, d], [b, b], [c, c]] {
        assert!(emitted_pair_preserves_incidence([a, b], right));
        assert!(emitted_pair_preserves_incidence(right, [a, b]));
    }
    for right in [[middle, c], [middle, d], [middle, middle], [b, a]] {
        assert!(!emitted_pair_preserves_incidence([a, b], right));
        assert!(!emitted_pair_preserves_incidence(right, [a, b]));
    }
    let crossing = [
        (NodeId(5), XY::new(1.0, -1.0)),
        (NodeId(6), XY::new(1.0, 1.0)),
    ];
    assert!(!emitted_pair_preserves_incidence([a, b], crossing));
    assert!(!emitted_pair_preserves_incidence(crossing, [a, b]));
}

#[test]
fn live_node_injectivity_distinguishes_repetition_from_rounding_collision() {
    use crate::geometry::numerics::product::exact_power_of_two;
    let case = run(&[seg(0.0, 0.0, 2.0, 0.0)]);
    let mut partition = case.partition();
    let mut push = |x: ExactDyadic| {
        let rounded = round_ratio(&x, &dyadic(1.0)).unwrap();
        let exact = std::cell::OnceCell::from(Box::new([x, dyadic(0.0), dyadic(1.0)]));
        NodeId(
            partition
                .points
                .push(
                    NodeRecipe::Crossing {
                        segments: [0, 0],
                        exact,
                    },
                    XY::new(rounded, 0.0),
                )
                .unwrap(),
        )
    };
    let first = push(ExactDyadic::from_f64(1.0));
    let second = push(
        ExactDyadic::from_f64(1.0)
            .try_add(ExactDyadic::from_f64(exact_power_of_two(-54)))
            .unwrap(),
    );
    assert_eq!(
        partition.compare_nodes(first, second).unwrap(),
        Ordering::Less
    );
    let nodes = [first, second];
    let coordinates = partition.round_nodes(&nodes);
    assert_eq!(coordinates, [XY::new(1.0, 0.0); 2]);
    assert!(embedding::check_node_injectivity(&nodes, &coordinates).is_err());
    embedding::check_node_injectivity(&[first, first], &coordinates).unwrap();
    let endpoint = partition.stored_node(XY::new(2.0, 0.0)).unwrap();
    let nodes = [first, endpoint];
    embedding::check_node_injectivity(&nodes, &partition.round_nodes(&nodes)).unwrap();
    embedding::check_node_injectivity(&[], &[]).unwrap();
}

#[test]
fn selected_nodes_round_in_requested_order() {
    let case = run(&[seg(0.0, 0.0, 3.0, 1.0), seg(1.0, -1.0, 1.0, 1.0)]);
    let partition = case.partition();
    let crossing = partition.crossings()[0];
    let endpoint = partition.stored_node(XY::new(3.0, 1.0)).unwrap();
    let rounded = partition.round_nodes(&[endpoint, crossing, endpoint]);
    assert_eq!(rounded[0], XY::new(3.0, 1.0));
    assert_eq!(rounded[1].x, 1.0);
    assert_eq!(rounded[1].y.to_bits(), 0x3FD5_5555_5555_5555);
    assert_eq!(rounded[2], XY::new(3.0, 1.0));
    assert!(partition.round_nodes(&[]).is_empty());
}

fn lattice_crossing_group(origin: f64, ulp: f64) -> [Segment; 3] {
    [
        seg(origin - ulp, origin - ulp, origin + ulp, origin + ulp),
        seg(origin, origin + ulp, origin + ulp, origin - ulp),
        seg(origin, origin, origin + 2.0 * ulp, origin + ulp),
    ]
}

#[test]
fn nearest_certificate_records_a_reversed_degree_two_face() {
    let case = run(&[
        seg(
            0.999_999_999_999_670_5,
            1.000_000_000_000_199_2,
            1.000_000_000_000_295_5,
            0.999_999_999_999_821_7,
        ),
        seg(
            0.999_999_999_999_786_4,
            1.000_000_000_000_594_4,
            1.000_000_000_000_156,
            0.999_999_999_999_566_3,
        ),
        seg(
            1.000_000_000_000_566_9,
            0.999_999_999_999_632_3,
            0.999_999_999_999_542_1,
            1.000_000_000_000_297_3,
        ),
    ]);
    let partition = case.partition();
    let (topology, edges) = partition.local_topology().unwrap();
    let global = partition.global_faces(&topology, &edges).unwrap();
    let emission = emission::polygonize_emission(&partition, &topology, &edges, &global).unwrap();
    let nearest = embedding::Embedding::nearest(&partition);
    let segments = emission
        .items
        .iter()
        .map(|&item| embedding::Embedding::segment_at(nearest.coordinates(), item))
        .collect::<Vec<_>>();
    embedding::check_emitted_fans(
        &partition,
        &nearest,
        &emission.items[..emission.chords],
        &emission.fan_spans,
        &segments[..emission.chords],
        emission.areal_chords,
    )
    .unwrap();
    let mut witnesses = WitnessLog::default();
    assert!(
        embedding::certify(
            &partition,
            &nearest,
            &[&emission],
            &[&segments],
            &mut witnesses,
        )
        .unwrap()
        .is_continue()
    );
    assert!(matches!(witnesses.0.as_slice(), [
        embedding::Witness::Face { .. }
    ]));
}

#[test]
fn ar_uy_source_arcs_symmetric_difference_uses_a_valid_retained_drawing() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::overlay::{Strictness, overlay_all};

    let [argentina, uruguay] = argentina_uruguay_source_arc_polygons();
    let mut expected_wkb = None;
    for (left, right) in [(&argentina, &uruguay), (&uruguay, &argentina)] {
        let mut operands = [left, right];
        operands.sort_unstable_by(|left, right| crate::geometry::compare_shapes(left, right));
        let inventory = ExactSourceInventory::from_shapes(&operands).unwrap();
        let mut budget = ExpansionBudget::new("symmetric_difference", "AR/UY retained drawing");
        let partition = inventory.partition(&mut budget).unwrap();
        let (topology, edges) = partition.local_topology().unwrap();
        let global = partition.global_faces(&topology, &edges).unwrap();
        let cells = inventory
            .select_cells(
                &partition,
                &topology,
                &edges,
                &global,
                crate::geometry::OverlayOp::SymmetricDifference,
                false,
            )
            .unwrap();
        let plan = cells
            .emission_plan(&partition, &topology, &edges, &global)
            .unwrap();
        let emission = plan.emission(&topology, &edges);
        let nearest = embedding::Embedding::nearest(&partition);
        let segments = emission
            .items
            .iter()
            .map(|&item| embedding::Embedding::segment_at(nearest.coordinates(), item))
            .collect::<Vec<_>>();
        let mut failure = embedding::FirstFailure::default();
        assert!(
            embedding::certify(
                &partition,
                &nearest,
                &[&emission],
                &[&segments],
                &mut failure,
            )
            .unwrap()
            .is_break()
        );
        assert!(
            partition
                .embed(&[&emission], "symmetric_difference", &mut budget)
                .unwrap()
                .retained
                .is_some()
        );

        let result = overlay_all(
            &[left, right],
            TopologyDomain::Cartesian,
            crate::geometry::OverlayOp::SymmetricDifference,
            Strictness::Lenient,
        )
        .unwrap();
        assert!(result.area() > 0.0);
        assert!(result.validate().unwrap().is_none());
        let wkb = crate::io::to_wkb(&result, None, false).unwrap();
        if let Some(expected) = &expected_wkb {
            assert_eq!(&wkb, expected, "public WKB changed by operand order");
        } else {
            expected_wkb = Some(wkb);
        }
    }
}
