fn boundary_of_polygonal_support(wkt: &str) -> String {
    let shape = crate::io::parse_wkt(wkt).expect("valid boundary fixture");
    let inventory = ExactSourceInventory::from_polygonal_union(&[&shape])
        .expect("polygonal union sources stage")
        .expect("fixture is polygonal");
    let mut budget = ExpansionBudget::new("boundary", "exact partition");
    let partition = inventory
        .partition(&mut budget)
        .expect("exact partition builds");
    let boundary = inventory
        .occupied_boundary_shape::<crate::crs::GeodesicMetric>(
            &partition,
            shape.axes(),
            &crate::geometry::SourceArcContext::cartesian(),
            &mut budget,
        )
        .expect("boundary cells emit");
    crate::io::to_wkt(&boundary).expect("boundary WKT writes")
}

fn original_ordinates_at(sources: &[Shape], xy: XY) -> (Option<f64>, Option<f64>) {
    let inventory = ExactSourceInventory::from_shapes(sources).unwrap();
    let mut budget = ExpansionBudget::new("source records", "exact partition");
    let partition = inventory.partition(&mut budget).unwrap();
    let node = (0..partition.node_count())
        .map(|node| NodeId(u32::try_from(node).unwrap()))
        .find(|&node| partition.nearest_xy(node) == xy)
        .expect("fixture has its selected original location");
    let axes = sources
        .iter()
        .fold(CoordinateAxes::XY, |axes, source| axes.union(source.axes()));
    let mut records = super::ordinates::SourceRecordScratch::new(&inventory, &partition, axes);
    let (z, m) = inventory
        .resolve_node_ordinates(
            &partition,
            &embedding::Embedding::nearest(&partition),
            node,
            axes,
            &SourceArcContext::<crate::crs::GeodesicMetric>::cartesian(),
            None,
            &mut records,
        )
        .unwrap();
    (z.0, m.0)
}

#[test]
fn routed_site_samples_incident_sources_with_recipient_scope() {
    let xy = XY::new(0.5, 1.0 / 6.0);
    let sources = [
        crate::io::parse_wkt("LINESTRING ZM (0 0 0 0, 3 1 180 180)").unwrap(),
        crate::io::parse_wkt("LINESTRING (1 -1, 1 1)").unwrap(),
        Shape::Point(Point::new_raw_axes(
            xy.x,
            xy.y,
            ZOrdinate(Some(90.0)),
            MOrdinate(Some(100.0)),
        )),
    ];
    let inventory = ExactSourceInventory::from_shapes(&sources).unwrap();
    let mut budget = ExpansionBudget::new("source records", "retained drawing");
    let partition = inventory.partition(&mut budget).unwrap();
    let isolated = partition.point_nodes[0];
    let (topology, edges) = partition.local_topology().unwrap();
    let faces = partition.global_faces(&topology, &edges).unwrap();
    let mut cells = ArealCells {
        faces: vec![false; faces.count as usize],
        spans: vec![true; partition.spans.len()],
        nodes: vec![false; partition.node_count()],
    };
    cells.nodes[isolated.0 as usize] = true;
    let plan = cells
        .emission_plan(&partition, &topology, &edges, &faces)
        .unwrap();
    let emission = plan.emission(&topology, &edges);
    let embedding = partition
        .embed(&[&emission], "source records", &mut budget)
        .unwrap();
    assert!(embedding.retained.is_some());
    let parts = embedding
        .node_parts(&partition, &plan, &topology, &edges, &emission)
        .unwrap();
    assert!(
        parts.points.is_empty(),
        "the actual drawing absorbs the point into linework"
    );
    assert!(
        parts
            .lines
            .iter()
            .flatten()
            .any(|&node| embedding.xy(node) == xy)
    );
    let axes = sources[0].axes();
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::cartesian();
    let mut scratch = super::ordinates::SourceRecordScratch::new(&inventory, &partition, axes);
    for (scope, expected) in [
        (Some(0), (Some(30.0), Some(30.0))),
        (Some(2), (Some(90.0), Some(100.0))),
        (None, (Some(60.0), None)),
    ] {
        let (z, m) = inventory
            .resolve_node_ordinates(
                &partition,
                &embedding,
                isolated,
                axes,
                &context,
                scope,
                &mut scratch,
            )
            .unwrap();
        assert_eq!((z.0, m.0), expected, "source scope {scope:?}");
    }
    // The original isolated point is not on the exact sloping source edge.
    // Routing adds that edge as a working-site contributor only.
    let (z, m) = inventory
        .resolve_source_arrangement_ordinates(
            &partition,
            isolated,
            axes,
            &context,
            None,
            &mut scratch,
        )
        .unwrap();
    assert_eq!((z.0, m.0), (Some(90.0), Some(100.0)));
}

#[test]
fn original_vertex_votes_once_across_adjacent_edges_but_distinct_paths_vote_separately() {
    let line = crate::io::parse_wkt("LINESTRING Z (0 0 0, 1 0 30, 2 0 60)").unwrap();
    let point = crate::io::parse_wkt("POINT Z (1 0 90)").unwrap();
    assert_eq!(
        original_ordinates_at(&[line.clone(), point.clone()], XY::new(1.0, 0.0)).0,
        Some(60.0),
    );
    let separately_stored = Shape::geometry_collection(vec![line.clone(), line, point]).unwrap();
    assert_eq!(
        original_ordinates_at(&[separately_stored], XY::new(1.0, 0.0)).0,
        Some(50.0),
    );
}

#[test]
fn closed_line_endpoints_remain_separate_original_records() {
    let line = crate::io::parse_wkt("LINESTRING Z (0 0 0, 1 0 50, 0 0 100)").unwrap();
    let point = crate::io::parse_wkt("POINT Z (0 0 50)").unwrap();
    assert_eq!(
        original_ordinates_at(&[line, point], XY::new(0.0, 0.0)).0,
        Some(50.0),
    );
}

#[test]
fn ring_closing_storage_keeps_the_first_original_vertex_spelling() {
    let polygon = crate::io::parse_wkt("POLYGON ZM ((0 0 -0 -0,2 0 1 1,0 2 2 2,0 0 0 0))").unwrap();
    let (z, m) = original_ordinates_at(&[polygon], XY::new(0.0, 0.0));
    assert_eq!(z.unwrap().to_bits(), (-0.0_f64).to_bits());
    assert_eq!(m.unwrap().to_bits(), (-0.0_f64).to_bits());
}

#[test]
fn collapsed_line_does_not_duplicate_original_vertices_as_isolated_votes() {
    let line = crate::io::parse_wkt("LINESTRING Z (0 0 0, 0 0 30, 0 0 90)").unwrap();
    assert_eq!(
        original_ordinates_at(&[line], XY::new(0.0, 0.0)).0,
        Some(40.0),
    );
}

#[test]
fn shared_collection_source_weights_exceed_machine_integers_without_expansion() {
    let mut zero = crate::io::parse_wkt("POINT Z (0 0 0)").unwrap();
    let mut ninety = crate::io::parse_wkt("POINT Z (0 0 90)").unwrap();
    for _ in 0..65 {
        zero = Shape::geometry_collection(vec![zero.clone(), zero]).unwrap();
    }
    for _ in 0..64 {
        ninety = Shape::geometry_collection(vec![ninety.clone(), ninety]).unwrap();
    }
    let sources = Shape::geometry_collection(vec![zero, ninety]).unwrap();
    assert_eq!(
        original_ordinates_at(&[sources], XY::new(0.0, 0.0)).0,
        Some(30.0),
    );
}

#[test]
fn compact_source_weights_preserve_first_occurrence_geometry_order() {
    let first = crate::io::parse_wkt("LINESTRING Z (10 0 30, 11 0 40)").unwrap();
    let second = crate::io::parse_wkt("LINESTRING Z (20 0 50, 21 0 60)").unwrap();
    let shared_child = Shape::geometry_collection(vec![first.clone()]).unwrap();
    let shared = Shape::geometry_collection(vec![
        shared_child.clone(),
        Shape::geometry_collection(vec![second.clone()]).unwrap(),
        shared_child,
    ])
    .unwrap();
    let expanded = Shape::geometry_collection(vec![
        Shape::geometry_collection(vec![first.clone()]).unwrap(),
        Shape::geometry_collection(vec![second]).unwrap(),
        Shape::geometry_collection(vec![first]).unwrap(),
    ])
    .unwrap();
    for shape in [shared, expanded] {
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let starts: Vec<_> = inventory
            .unique
            .iter()
            .map(|segment| segment.start.x)
            .collect();
        assert_eq!(starts, [10.0, 20.0]);
    }
}

#[test]
fn compact_zero_mean_matches_expansion_but_a_sole_record_keeps_its_spelling() {
    let point = crate::io::parse_wkt("POINT Z (0 0 -0)").unwrap();
    assert_eq!(
        original_ordinates_at(std::slice::from_ref(&point), XY::new(0.0, 0.0))
            .0
            .map(f64::to_bits),
        Some((-0.0_f64).to_bits()),
    );
    let child = Shape::geometry_collection(vec![point]).unwrap();
    let shared = Shape::geometry_collection(vec![child.clone(), child]).unwrap();
    let expanded = crate::io::parse_wkt("MULTIPOINT Z ((0 0 -0), (0 0 -0))").unwrap();
    for source in [shared, expanded] {
        assert_eq!(
            original_ordinates_at(&[source], XY::new(0.0, 0.0))
                .0
                .map(f64::to_bits),
            Some(0.0_f64.to_bits()),
        );
    }
}

#[test]
fn xy_support_staging_keeps_curve_owners_without_attribute_weights() {
    let line = crate::io::parse_wkt("LINESTRING ZM (0 0 30 100, 1 0 40 200)").unwrap();
    let point = crate::io::parse_wkt("POINT ZM (2 0 90 300)").unwrap();
    let child = Shape::geometry_collection(vec![line, point]).unwrap();
    let shared = Shape::geometry_collection(vec![child.clone(), child]).unwrap();
    let inventory = ExactSourceInventory::from_shapes_xy(&[shared]).unwrap();
    assert!(inventory.source_metric_states.is_none());
    assert!(
        inventory
            .source_catalog
            .paths
            .iter()
            .all(|path| path.weight.is_none())
    );
    assert_eq!(inventory.unique.len(), 1);
    assert_eq!(inventory.isolated.len(), 1);
}

#[test]
fn original_measures_require_one_common_resolution_neighborhood() {
    let first = 20.0_f64;
    let adjacent = first.next_up();
    let touching = adjacent.next_up();
    let separated = touching.next_up();
    let point = |m| {
        Shape::Point(Point::new_raw_axes(
            0.0,
            0.0,
            ZOrdinate(None),
            MOrdinate(Some(m)),
        ))
    };
    for measures in [[first, adjacent, touching], [touching, adjacent, first], [
        adjacent, first, touching,
    ]] {
        let sources = measures.map(point);
        assert_eq!(
            original_ordinates_at(&sources, XY::new(0.0, 0.0)).1,
            Some(first)
        );
    }
    // Every consecutive pair agrees, but the complete set has no common value.
    let sources = [first, adjacent, touching, separated].map(point);
    assert_eq!(original_ordinates_at(&sources, XY::new(0.0, 0.0)).1, None);
}

#[test]
fn original_measure_literals_precede_evaluations_and_keep_a_sole_zero_spelling() {
    let evaluated = 20.0_f64;
    let literal = evaluated.next_up();
    let line = Shape::LineString(
        crate::geometry::LineSeq::try_new(
            crate::geometry::CoordSeq::try_from_points(&[
                Point::new_raw_axes(-1.0, 0.0, ZOrdinate(None), MOrdinate(Some(10.0))),
                Point::new_raw_axes(1.0, 0.0, ZOrdinate(None), MOrdinate(Some(30.0))),
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    let point = |m| {
        Shape::Point(Point::new_raw_axes(
            0.0,
            0.0,
            ZOrdinate(None),
            MOrdinate(Some(m)),
        ))
    };
    for sources in [[line.clone(), point(literal)], [point(literal), line]] {
        assert_eq!(
            original_ordinates_at(&sources, XY::new(0.0, 0.0)).1,
            Some(literal)
        );
    }
    assert_eq!(
        original_ordinates_at(&[point(-0.0)], XY::new(0.0, 0.0))
            .1
            .map(f64::to_bits),
        Some((-0.0_f64).to_bits()),
    );
    for sources in [[point(-0.0), point(0.0)], [point(0.0), point(-0.0)]] {
        assert_eq!(
            original_ordinates_at(&sources, XY::new(0.0, 0.0))
                .1
                .map(f64::to_bits),
            Some(0.0_f64.to_bits()),
        );
    }
}

#[rstest::rstest]
#[case::outward_retraced_spur(
    "outward retraced spur",
    "POLYGON ((0 0,4 0,4 4,2 4,2 6,2 4,0 4,0 0))",
    "LINESTRING (0 0, 4 0, 4 4, 0 4, 0 0)"
)]
#[case::inward_retraced_slit(
    "inward retraced slit",
    "POLYGON ((0 0,4 0,4 4,2 4,2 2,2 4,0 4,0 0))",
    "LINESTRING (0 0, 4 0, 4 4, 0 4, 0 0)"
)]
#[case::adjacent_multipolygon_members(
    "adjacent multipolygon members",
    "MULTIPOLYGON (((0 0,2 0,2 2,0 2,0 0)),((2 0,4 0,4 2,2 2,2 0)))",
    "LINESTRING (0 0, 4 0, 4 2, 0 2, 0 0)"
)]
#[case::overlapping_multipolygon_members(
    "overlapping multipolygon members",
    "MULTIPOLYGON (((0 0,4 0,4 2,0 2,0 0)),((2 0,6 0,6 2,2 2,2 0)))",
    "LINESTRING (0 0, 6 0, 6 2, 0 2, 0 0)"
)]
#[case::external_hole(
    "external hole",
    "POLYGON ((0 0,4 0,4 4,0 4,0 0),(5 5,6 5,6 6,5 6,5 5))",
    "LINESTRING (0 0, 4 0, 4 4, 0 4, 0 0)"
)]
fn boundary_cells_publish_the_outline_of_occupied_area(
    #[case] name: &'static str,
    #[case] input: &'static str,
    #[case] expected: &'static str,
) {
    let actual = crate::io::parse_wkt(&boundary_of_polygonal_support(input)).unwrap();
    let expected = crate::io::parse_wkt(expected).unwrap();
    assert!(actual.equals(&expected).unwrap(), "{name}: {actual:?}");
}

#[test]
fn boundary_cells_publish_only_odd_residual_nodes() {
    assert_eq!(
        boundary_of_polygonal_support("POLYGON ((0 0,2 2,4 4,0 0))"),
        "MULTIPOINT ((0 0), (4 4))",
    );
    assert_eq!(
        boundary_of_polygonal_support("POLYGON ((1 2,1 2,1 2,1 2))"),
        "GEOMETRYCOLLECTION EMPTY",
    );
    assert_eq!(
        boundary_of_polygonal_support(
            "MULTIPOLYGON (((0 0,4 0,4 4,0 4,0 0)),((10 0,12 0,14 0,10 0)))"
        ),
        "GEOMETRYCOLLECTION (LINESTRING (0 0, 4 0, 4 4, 0 4, 0 0), MULTIPOINT ((10 0), (14 0)))",
    );
    assert_eq!(
        boundary_of_polygonal_support("MULTIPOLYGON (((0 0,4 0,4 4,0 4,0 0)),((1 1,2 2,3 3,1 1)))"),
        "LINESTRING (0 0, 4 0, 4 4, 0 4, 0 0)",
    );
}

#[test]
fn boundary_emission_preserves_source_zm_for_area_and_residual_points() {
    let input = "MULTIPOLYGON ZM (\
        ((0 0 1 11,4 0 2 22,4 4 3 33,2 4 4 44,2 6 5 55,2 4 4 44,0 4 6 66,0 0 1 11)),\
        ((10 0 5 55,12 0 6 66,14 0 7 77,10 0 5 55))\
    )";
    assert_eq!(
        boundary_of_polygonal_support(input),
        "GEOMETRYCOLLECTION (LINESTRING ZM (0 0 1 11, 4 0 2 22, 4 4 3 33, 2 4 4 44, 0 4 6 66, 0 0 1 11), MULTIPOINT ZM ((10 0 5 55), (14 0 7 77)))",
    );
}

#[test]
fn boundary_node_serializer_keeps_source_fields_when_crossings_round_together() {
    use crate::geometry::numerics::product::exact_power_of_two;
    let source_point = |xy: XY| {
        Point::new_axes(xy.x, xy.y, ZOrdinate(Some(17.25)), MOrdinate(Some(73.5))).unwrap()
    };
    let mut sources: Vec<_> = lattice_crossing_group(1.0, exact_power_of_two(-52))
        .into_iter()
        .map(|segment| {
            Shape::LineString(
                LineSeq::try_new(
                    CoordSeq::try_from_points(&[
                        source_point(segment.start),
                        source_point(segment.end),
                    ])
                    .unwrap(),
                )
                .unwrap(),
            )
        })
        .collect();
    sources.push(Shape::Point(source_point(XY::new(1.0, 1.0))));
    let source_refs: Vec<_> = sources.iter().collect();
    let inventory = ExactSourceInventory::from_shapes(&source_refs).unwrap();
    let mut budget = ExpansionBudget::new("boundary", "accepted embedding serialization");
    let partition = inventory.partition(&mut budget).unwrap();
    let mut crossings = partition.crossings();
    assert_eq!(
        crossings.len(),
        2,
        "the fixed lattice fixture has two crossings"
    );
    try_sort_by(&mut crossings, |left, right| {
        partition.compare_nodes(*left, *right)
    })
    .unwrap();
    let [residual_node, line_node] = crossings.as_slice() else {
        panic!("the fixed lattice fixture has two crossings");
    };
    let residual_node = *residual_node;
    let line_node = *line_node;

    let emission = partition.span_emission(0..u32::try_from(partition.spans.len()).unwrap());
    let accepted = partition
        .embed(
            &[&emission],
            "boundary",
            &mut ExpansionBudget::for_input("boundary", "test publication"),
        )
        .unwrap();
    let xy_bits = |point: XY| (point.x.to_bits(), point.y.to_bits());
    let nearest = partition.nearest_xy(line_node);
    assert_eq!(
        xy_bits(nearest),
        xy_bits(partition.nearest_xy(residual_node))
    );

    let line_nodes = emission
        .items
        .iter()
        .copied()
        .find(|[start, end]| {
            (*start == line_node || *end == line_node)
                && *start != residual_node
                && *end != residual_node
        })
        .expect("the line node has a segment away from the residual node");
    let [line_start, line_end] = line_nodes;
    let line_crossing = line_nodes
        .iter()
        .position(|&node| node == line_node)
        .expect("selected line contains the crossing node");
    let nodes = [residual_node, line_start, line_end];
    let axes = CoordinateAxes::XYZM;
    let accepted_nodes = inventory
        .resolve_node_points::<crate::crs::GeodesicMetric, _>(
            &partition,
            &accepted,
            nodes.iter().copied(),
            axes,
            &crate::geometry::SourceArcContext::cartesian(),
            None,
        )
        .unwrap();
    let accepted_shape = inventory
        .boundary_node_parts_to_shape_resolved(
            NodeParts {
                points: vec![residual_node],
                lines: vec![vec![line_start, line_end]],
                polygons: Vec::new(),
            },
            &accepted_nodes,
            axes,
            true,
            true,
            true,
        )
        .unwrap();
    let Shape::GeometryCollection(accepted_parts) = &accepted_shape else {
        panic!("area boundary with a residual point is a collection");
    };
    let Shape::LineString(accepted_line) = accepted_parts
        .first()
        .expect("the area boundary line is first")
    else {
        panic!("the area boundary component is one line");
    };
    let Shape::MultiPoint(accepted_points) = accepted_parts
        .get(1)
        .expect("the residual component follows the area boundary")
    else {
        panic!("the residual boundary point remains a MultiPoint");
    };
    let accepted_line_xy = XY::new(
        *accepted_line
            .xs()
            .get(line_crossing)
            .expect("line retains the crossing"),
        *accepted_line
            .ys()
            .get(line_crossing)
            .expect("line retains the crossing"),
    );
    let accepted_residual_xy = XY::new(
        *accepted_points
            .xs()
            .first()
            .expect("residual MultiPoint retains its node"),
        *accepted_points
            .ys()
            .first()
            .expect("residual MultiPoint retains its node"),
    );
    assert_eq!(xy_bits(accepted_line_xy), xy_bits(accepted.xy(line_node)));
    assert_eq!(
        xy_bits(accepted_residual_xy),
        xy_bits(accepted.xy(residual_node))
    );
    let line_z = accepted_line.zs().expect("line carries source Z");
    let line_m = accepted_line.ms().expect("line carries source M");
    assert_eq!(line_z.len(), 2);
    assert_eq!(line_m.len(), 2);
    assert!(
        line_z
            .iter()
            .all(|value| value.to_bits() == 17.25_f64.to_bits())
    );
    assert!(
        line_m
            .iter()
            .all(|value| value.to_bits() == 73.5_f64.to_bits())
    );
    let accepted_residual = accepted_points.point_at(0);
    assert_eq!(
        (
            accepted_residual.z().map(f64::to_bits),
            accepted_residual.m().map(f64::to_bits)
        ),
        (Some(17.25_f64.to_bits()), Some(73.5_f64.to_bits()))
    );
}

#[test]
fn mixed_source_order_keeps_absent_and_interpolated_ordinates_distinct() {
    let xy = crate::io::parse_wkt("LINESTRING (0 0,4 0)").unwrap();
    let zm = crate::io::parse_wkt("LINESTRING ZM (2 -1 10 100,2 1 30 300)").unwrap();
    for shapes in [[&xy, &zm], [&zm, &xy]] {
        let inventory = ExactSourceInventory::from_shapes(&shapes).unwrap();
        let mut budget = ExpansionBudget::new("node", "source ordinates");
        let partition = inventory.partition(&mut budget).unwrap();
        let crossing = *partition.crossings().first().unwrap();
        let mut records = super::ordinates::SourceRecordScratch::new(
            &inventory,
            &partition,
            CoordinateAxes::XYZM,
        );
        let (z, m) = inventory
            .resolve_node_ordinates::<crate::crs::GeodesicMetric>(
                &partition,
                &embedding::Embedding::nearest(&partition),
                crossing,
                crate::geometry::CoordinateAxes::XYZM,
                &crate::geometry::SourceArcContext::cartesian(),
                None,
                &mut records,
            )
            .unwrap();
        assert_eq!((z.0, m.0), (Some(20.0), Some(200.0)));
        let endpoint = partition.stored_node(XY::new(0.0, 0.0)).unwrap();
        let (z, m) = inventory
            .resolve_node_ordinates::<crate::crs::GeodesicMetric>(
                &partition,
                &embedding::Embedding::nearest(&partition),
                endpoint,
                crate::geometry::CoordinateAxes::XYZM,
                &crate::geometry::SourceArcContext::cartesian(),
                None,
                &mut records,
            )
            .unwrap();
        assert_eq!((z.0, m.0), (None, None));
    }
}

#[test]
fn resolved_node_points_use_embedding_xy_and_exact_ordinates() {
    let xy = crate::io::parse_wkt("LINESTRING (0 0,4 0)").unwrap();
    let zm = crate::io::parse_wkt("LINESTRING ZM (2 -1 10 100,2 1 30 300)").unwrap();
    let inventory = ExactSourceInventory::from_shapes(&[&xy, &zm]).unwrap();
    let mut budget = ExpansionBudget::new("node", "embedding ordinates");
    let partition = inventory.partition(&mut budget).unwrap();
    let crossing = *partition.crossings().first().unwrap();
    let endpoint = partition.stored_node(XY::new(0.0, 0.0)).unwrap();
    let mut coordinates = partition.points.rounded.clone();
    *coordinates
        .get_mut(crossing.0 as usize)
        .expect("crossing belongs to the partition coordinate table") = XY::new(12.0, 13.0);
    let embedding = embedding::Embedding::from_owned(coordinates);
    let points = inventory
        .resolve_node_points::<crate::crs::GeodesicMetric, _>(
            &partition,
            &embedding,
            [crossing, endpoint],
            crate::geometry::CoordinateAxes::XYZM,
            &crate::geometry::SourceArcContext::cartesian(),
            None,
        )
        .unwrap();

    let crossing = points.point(crossing, embedding.xy(crossing));
    assert_eq!(crossing.xy(), XY::new(12.0, 13.0));
    assert_eq!((crossing.z(), crossing.m()), (Some(20.0), Some(200.0)));
    let endpoint = points.point(endpoint, embedding.xy(endpoint));
    assert_eq!(endpoint.xy(), XY::new(0.0, 0.0));
    assert_eq!((endpoint.z(), endpoint.m()), (None, None));
}

#[test]
fn xy_node_parts_serialize_the_certified_embedding() {
    let horizontal = crate::io::parse_wkt("LINESTRING (0 0,4 0)").unwrap();
    let vertical = crate::io::parse_wkt("LINESTRING (2 -1,2 1)").unwrap();
    let inventory = ExactSourceInventory::from_shapes(&[&horizontal, &vertical]).unwrap();
    let mut budget = ExpansionBudget::new("overlay", "certified XY serialization");
    let partition = inventory.partition(&mut budget).unwrap();
    let crossing = *partition.crossings().first().unwrap();
    let endpoint = partition.stored_node(XY::new(0.0, 0.0)).unwrap();
    let mut coordinates = partition.points.rounded;
    *coordinates
        .get_mut(crossing.0 as usize)
        .expect("crossing belongs to the partition coordinate table") = XY::new(12.0, 13.0);
    let embedding = embedding::Embedding::from_owned(coordinates);
    let points = ResolvedNodePoints::from_embedding(&embedding, None);
    let result = inventory
        .node_parts_to_shape_resolved(
            NodeParts {
                points: Vec::new(),
                lines: vec![vec![endpoint, crossing]],
                polygons: Vec::new(),
            },
            &embedding,
            &points,
            crate::geometry::CoordinateAxes::XY,
            false,
            "test",
            None,
        )
        .unwrap();

    match result {
        Shape::LineString(line) => {
            assert_eq!(line.xs(), [0.0, 12.0]);
            assert_eq!(line.ys(), [0.0, 13.0]);
        },
        Shape::MultiLineString(lines) => {
            assert_eq!(lines.len(), 1);
            assert_eq!(lines[0].xs(), [0.0, 12.0]);
            assert_eq!(lines[0].ys(), [0.0, 13.0]);
        },
        other @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => panic!("expected one line, got {other:?}"),
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    }
}

#[test]
fn coverage_xy_parts_serialize_the_certified_embedding() {
    let source = crate::io::parse_wkt("POLYGON ((0 0,4 0,4 4,0 4,0 0))").unwrap();
    let inventory = ExactSourceInventory::from_shapes(&[&source]).unwrap();
    let mut budget = ExpansionBudget::new("coverage_clean", "certified XY serialization");
    let partition = inventory.partition(&mut budget).unwrap();
    let node = |x, y| partition.stored_node(XY::new(x, y)).unwrap();
    let ring = vec![
        node(0.0, 0.0),
        node(4.0, 0.0),
        node(4.0, 4.0),
        node(0.0, 4.0),
        node(0.0, 0.0),
    ];
    let moved = node(4.0, 4.0);
    let mut coordinates = partition.points.rounded.clone();
    *coordinates
        .get_mut(moved.0 as usize)
        .expect("stored vertex belongs to the partition coordinate table") = XY::new(5.0, 5.0);
    let embedding = embedding::Embedding::from_owned(coordinates);
    let points = ResolvedNodePoints::from_embedding(&embedding, None);
    let result = ExactSourceInventory::coverage_shape_from_node_parts(
        NodeParts {
            points: Vec::new(),
            lines: Vec::new(),
            polygons: vec![vec![ring]],
        },
        &points,
        crate::geometry::CoordinateAxes::XY,
    )
    .unwrap();

    match result {
        Shape::Polygon(polygon) => {
            assert_eq!(polygon.shell().unwrap().coords().xs(), [
                0.0, 4.0, 5.0, 0.0, 0.0
            ]);
            assert_eq!(polygon.shell().unwrap().coords().ys(), [
                0.0, 0.0, 5.0, 4.0, 0.0
            ]);
        },
        Shape::MultiPolygon(polygons) => {
            assert_eq!(polygons.len(), 1);
            assert_eq!(polygons[0].shell().unwrap().coords().xs(), [
                0.0, 4.0, 5.0, 0.0, 0.0
            ]);
            assert_eq!(polygons[0].shell().unwrap().coords().ys(), [
                0.0, 0.0, 5.0, 4.0, 0.0
            ]);
        },
        other @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => panic!("expected one polygon, got {other:?}"),
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    }
}

#[rstest::rstest]
#[case::disabled(false)]
#[case::enabled(true)]
fn line_contraction_preserves_bends_and_protected_points(#[case] protect: bool) {
    let mut sources = vec![
        seg(2.0, 0.0, 1.0, 0.0),
        seg(0.0, 0.0, 1.0, 0.0),
        seg(2.0, 0.0, 2.0, 1.0),
    ];
    if protect {
        sources.push(seg(1.0, 0.0, 1.0, 0.0));
    }
    let case = run(&sources);
    let partition = case.partition();
    let (topology, edges) = partition.local_topology().unwrap();
    let faces = partition.global_faces(&topology, &edges).unwrap();
    let plan = faces
        .boundary_plan(
            &(0..partition.spans.len() as u32).collect::<Vec<_>>(),
            &topology,
            &edges,
            &partition,
            &[false],
        )
        .unwrap();
    let (_, emitted) = certify_plan(&plan, &partition, &topology, &edges).unwrap();
    assert_eq!(emitted.len(), if protect { 3 } else { 2 });
    assert_eq!(plan.source_darts.len(), 3);
    assert!(
        emitted.iter().any(|segment| {
            segment.start == XY::new(2.0, 0.0) && segment.end == XY::new(2.0, 1.0)
        })
    );
    if !protect {
        assert!(emitted.iter().any(|segment| {
            segment.start == XY::new(2.0, 0.0) && segment.end == XY::new(0.0, 0.0)
        }));
    }
}

#[test]
fn line_contraction_ignores_omitted_branch_at_the_join() {
    let case = run(&[
        seg(0.0, 0.0, 1.0, 0.0),
        seg(1.0, 0.0, 2.0, 0.0),
        seg(1.0, 0.0, 1.0, 1.0),
    ]);
    let partition = case.partition();
    let (topology, edges) = partition.local_topology().unwrap();
    let faces = partition.global_faces(&topology, &edges).unwrap();
    let lines: Vec<_> = partition
        .spans
        .iter()
        .enumerate()
        .filter_map(|(index, span)| {
            (partition.nearest_xy(span.start).y == 0.0 && partition.nearest_xy(span.end).y == 0.0)
                .then_some(index as u32)
        })
        .collect();
    let plan = faces
        .boundary_plan(&lines, &topology, &edges, &partition, &[false])
        .unwrap();
    let (_, emitted) = certify_plan(&plan, &partition, &topology, &edges).unwrap();
    assert_eq!(plan.source_darts.len(), 2);
    assert_eq!(emitted.len(), 1);
    let endpoints = [emitted[0].start, emitted[0].end];
    assert!(
        endpoints == [XY::new(0.0, 0.0), XY::new(2.0, 0.0)]
            || endpoints == [XY::new(2.0, 0.0), XY::new(0.0, 0.0)]
    );
}

#[rstest::rstest]
#[case::unprotected("unprotected", false, false)]
#[case::explicit_point("explicit point", true, false)]
#[case::line_junction("line junction", false, true)]
fn boundary_contraction_preserves_explicit_points_and_source_paths(
    #[case] name: &'static str,
    #[case] protect: bool,
    #[case] attach_line: bool,
) {
    let mut sources = vec![
        seg(1.0, 0.0, 2.0, 0.0),
        seg(2.0, 0.0, 2.0, 2.0),
        seg(2.0, 2.0, 0.0, 2.0),
        seg(0.0, 2.0, 0.0, 0.0),
        seg(0.0, 0.0, 1.0, 0.0),
    ];
    if protect {
        sources.push(seg(1.0, 0.0, 1.0, 0.0));
    }
    if attach_line {
        sources.push(seg(1.0, 0.0, 1.0, -1.0));
    }
    let case = run(&sources);
    let partition = case.partition();
    let (topology, edges) = partition.local_topology().unwrap();
    let faces = partition.global_faces(&topology, &edges).unwrap();
    assert_eq!(faces.count, 2);
    let lines = if attach_line {
        let endpoint = partition.stored_node(XY::new(1.0, -1.0)).unwrap();
        vec![
            partition
                .spans
                .iter()
                .position(|span| span.start == endpoint || span.end == endpoint)
                .unwrap() as u32,
        ]
    } else {
        Vec::new()
    };
    let plan = faces
        .boundary_plan(&lines, &topology, &edges, &partition, &[false, true])
        .unwrap();
    assert_eq!(plan.walks.len(), 1);
    assert_eq!(plan.source_darts.len(), if attach_line { 6 } else { 5 });
    let (_, emitted) = certify_plan(&plan, &partition, &topology, &edges).unwrap();
    assert_eq!(
        plan.walks[0].len(),
        if protect || attach_line { 5 } else { 4 },
        "{name}"
    );
    assert_eq!(
        emitted.len(),
        plan.walks[0].len().wrapping_add(usize::from(attach_line))
    );
    assert_eq!(
        emitted
            .iter()
            .any(|segment| segment.start == XY::new(1.0, 0.0)),
        protect || attach_line,
    );
    if !protect && !attach_line {
        assert!(emitted.iter().any(|segment| {
            segment.start == XY::new(0.0, 0.0) && segment.end == XY::new(2.0, 0.0)
        }));
    }
}

#[rstest::rstest]
#[case::four_dart_square_bottom_contracts_once(
    "four-dart square bottom contracts once",
    None,
    vec![
        ((0.0, 0.0), (1.0, 0.0)),
        ((1.0, 0.0), (2.0, 0.0)),
        ((2.0, 0.0), (3.0, 0.0)),
        ((3.0, 0.0), (4.0, 0.0)),
        ((4.0, 0.0), (4.0, 2.0)),
        ((4.0, 2.0), (0.0, 2.0)),
        ((0.0, 2.0), (0.0, 0.0)),
    ],
    vec![
        (0..4, [1, 0]),
        (4..5, [1, 0]),
        (5..6, [1, 0]),
        (6..7, [1, 0]),
    ],
    vec![0.0, 4.0, 4.0, 0.0, 0.0],
    vec![0.0, 0.0, 2.0, 2.0, 0.0]
)]
#[case::explicit_point_at_the_square_bottom_midpoint_splits_the_chord(
    "explicit point at the square bottom midpoint splits the chord",
    Some(XY::new(2.0, 0.0)),
    vec![
        ((0.0, 0.0), (1.0, 0.0)),
        ((1.0, 0.0), (2.0, 0.0)),
        ((2.0, 0.0), (3.0, 0.0)),
        ((3.0, 0.0), (4.0, 0.0)),
        ((4.0, 0.0), (4.0, 2.0)),
        ((4.0, 2.0), (0.0, 2.0)),
        ((0.0, 2.0), (0.0, 0.0)),
    ],
    vec![
        (0..2, [1, 0]),
        (2..4, [1, 0]),
        (4..5, [1, 0]),
        (5..6, [1, 0]),
        (6..7, [1, 0]),
    ],
    vec![0.0, 2.0, 4.0, 4.0, 0.0, 0.0],
    vec![0.0, 0.0, 0.0, 2.0, 2.0, 0.0]
)]
fn square_boundary_contraction_preserves_ordered_chain_and_point(
    #[case] name: &'static str,
    #[case] explicit_point: Option<XY>,
    #[case] expected_sources: Vec<((f64, f64), (f64, f64))>,
    #[case] expected_groups: Vec<(std::ops::Range<usize>, [u32; 2])>,
    #[case] expected_xs: Vec<f64>,
    #[case] expected_ys: Vec<f64>,
) {
    let case = square_boundary_case(explicit_point);
    let mut budget = ExpansionBudget::new("union", "square boundary regression");
    let partition = partition_unique_segments::<true>(
        &case.unique,
        &case.provenance,
        &case.isolated,
        &mut budget,
    )
    .unwrap();
    assert_eq!(budget.used(), 0, "{name}");
    assert!(
        matches!(&partition.kept_nodes, KeptNodes::Selected),
        "{name}"
    );
    if let Some(point) = explicit_point {
        let point = partition
            .stored_node(point)
            .expect("explicit point is stored");
        assert!(partition.point_nodes.contains(&point), "{name}");
    }
    let (topology, edges) = partition.local_topology().unwrap();
    let global = partition.global_faces(&topology, &edges).unwrap();
    assert_eq!(global.count, 2, "{name}");
    let inner_face = edges
        .iter()
        .enumerate()
        .find_map(|(slot, _)| {
            let origin = partition.nearest_xy(NodeId(topology.owners[slot]));
            let target = partition.nearest_xy(NodeId(topology.targets[slot]));
            (origin == XY::new(0.0, 0.0) && target == XY::new(1.0, 0.0))
                .then_some(global.walk_faces[topology.face_of[slot] as usize] as usize)
        })
        .expect("square bottom has a directed source dart");
    assert_ne!(inner_face, 0, "{name}");
    let mut occupied = vec![false; global.count as usize];
    occupied[inner_face] = true;
    let plan = global
        .boundary_plan(&[], &topology, &edges, &partition, &occupied)
        .unwrap();

    assert_eq!(plan.face_quotient, [0, 1], "{name}");
    assert_eq!(plan.walks.len(), 1, "{name}");
    assert!(plan.lines.is_empty(), "{name}");
    assert!(plan.points.is_empty(), "{name}");
    assert_eq!(plan.source_darts.len(), 7, "{name}");
    assert_eq!(
        forward_source_darts(&plan, &partition, &topology),
        expected_sources,
        "{name}: ordered source darts"
    );
    assert_eq!(
        plan.walks[0]
            .iter()
            .map(|chord| (chord.sources.clone(), chord.sides))
            .collect::<Vec<_>>(),
        expected_groups,
        "{name}: chord source ranges and side labels"
    );

    let (points, lines, polygons) = plan
        .emit_xy_parts(
            &partition,
            &topology,
            &edges,
            "union",
            &mut ExpansionBudget::for_input("union", "test publication"),
        )
        .unwrap();
    assert!(points.is_empty(), "{name}");
    assert!(lines.is_empty(), "{name}");
    assert_eq!(polygons.len(), 1, "{name}");
    assert_eq!(polygons[0].holes().len(), 0, "{name}");
    assert_eq!(
        polygons[0].shell().unwrap().coords().xs(),
        expected_xs,
        "{name}: emitted x-coordinate buffer"
    );
    assert_eq!(
        polygons[0].shell().unwrap().coords().ys(),
        expected_ys,
        "{name}: emitted y-coordinate buffer"
    );
}

#[test]
fn areal_boundary_contraction_merges_radial_multi_joins() {
    let radial =
        crate::io::parse_wkt("POLYGON ((-4 0,-3 -1,-2 -2,-1 -3,0 -4,3 -3,4 0,3 3,0 4,-3 3,-4 0))")
            .unwrap();
    let inventory = ExactSourceInventory::from_shapes(&[&radial]).unwrap();
    let context = union_boundary_context(&inventory);
    let plan = context
        .cells
        .emission_plan(
            &context.partition,
            &context.topology,
            &context.edges,
            &context.global,
        )
        .unwrap();

    assert_eq!(context.budget_used, 0);
    assert_eq!(context.global.count, 2);
    assert_eq!(plan.face_quotient, [0, 1]);
    assert_eq!(plan.walks.len(), 1);
    assert_eq!(plan.lines.len(), 0);
    assert!(plan.points.is_empty());
    assert_eq!(plan.source_darts.len(), 10);
    assert_eq!(
        forward_source_darts(&plan, &context.partition, &context.topology),
        [
            ((-4.0, 0.0), (-3.0, -1.0)),
            ((-3.0, -1.0), (-2.0, -2.0)),
            ((-2.0, -2.0), (-1.0, -3.0)),
            ((-1.0, -3.0), (0.0, -4.0)),
            ((0.0, -4.0), (3.0, -3.0)),
            ((3.0, -3.0), (4.0, 0.0)),
            ((4.0, 0.0), (3.0, 3.0)),
            ((3.0, 3.0), (0.0, 4.0)),
            ((0.0, 4.0), (-3.0, 3.0)),
            ((-3.0, 3.0), (-4.0, 0.0)),
        ]
    );
    assert_eq!(plan.walks[0].len(), 7);
    let mut source_counts: Vec<_> = plan.walks[0]
        .iter()
        .map(|chord| chord.sources.len())
        .collect();
    source_counts.sort_unstable();
    assert_eq!(source_counts, [1, 1, 1, 1, 1, 1, 4]);
    assert!(plan.walks[0].iter().all(|chord| chord.sides == [1, 0]));
    let (points, lines, polygons) = plan
        .emit_xy_parts(
            &context.partition,
            &context.topology,
            &context.edges,
            "union",
            &mut ExpansionBudget::for_input("union", "test publication"),
        )
        .unwrap();
    assert!(points.is_empty());
    assert!(lines.is_empty());
    assert_eq!(polygons.len(), 1);
    assert_eq!(
        crate::io::to_wkt(&Shape::Polygon(polygons.into_iter().next().unwrap())).unwrap(),
        "POLYGON ((-4 0, 0 -4, 3 -3, 4 0, 3 3, 0 4, -3 3, -4 0))"
    );
}

#[test]
fn explicit_point_and_residual_line_preserve_forward_join_paths() {
    let case = protected_mixed_boundary_case();
    let context = raw_protected_mixed_boundary_context(&case);
    let protected_node = context
        .partition
        .stored_node(XY::new(-2.0, -2.0))
        .expect("the explicit point is a stored radial boundary node");
    assert!(context.partition.point_nodes.contains(&protected_node));
    let plan = context
        .cells
        .emission_plan(
            &context.partition,
            &context.topology,
            &context.edges,
            &context.global,
        )
        .unwrap();

    assert_eq!(context.budget_used, 0);
    assert_eq!(plan.face_quotient, [0, 1]);
    assert_eq!(plan.walks.len(), 1);
    assert_eq!(plan.walks[0].len(), 8);
    assert_eq!(plan.source_darts.len(), 12);
    let mut source_counts: Vec<_> = plan.walks[0]
        .iter()
        .map(|chord| chord.sources.len())
        .collect();
    source_counts.sort_unstable();
    assert_eq!(source_counts, [1, 1, 1, 1, 1, 1, 2, 2]);
    assert_eq!(plan.lines.len(), 1);
    assert_eq!(plan.lines[0].sources.len(), 2);
    assert!(plan.points.is_empty());
    assert_eq!(
        forward_source_darts(&plan, &context.partition, &context.topology),
        [
            ((-4.0, 0.0), (-3.0, -1.0)),
            ((-3.0, -1.0), (-2.0, -2.0)),
            ((-2.0, -2.0), (-1.0, -3.0)),
            ((-1.0, -3.0), (0.0, -4.0)),
            ((0.0, -4.0), (3.0, -3.0)),
            ((3.0, -3.0), (4.0, 0.0)),
            ((4.0, 0.0), (3.0, 3.0)),
            ((3.0, 3.0), (0.0, 4.0)),
            ((0.0, 4.0), (-3.0, 3.0)),
            ((-3.0, 3.0), (-4.0, 0.0)),
            ((8.0, 0.0), (9.0, 0.0)),
            ((9.0, 0.0), (10.0, 0.0)),
        ]
    );
    let (points, lines, polygons) = plan
        .emit_xy_parts(
            &context.partition,
            &context.topology,
            &context.edges,
            "union",
            &mut ExpansionBudget::for_input("union", "test publication"),
        )
        .unwrap();
    assert!(points.is_empty());
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].xs(), [8.0, 10.0]);
    assert_eq!(lines[0].ys(), [0.0, 0.0]);
    assert_eq!(polygons.len(), 1);
    assert_eq!(
        crate::io::to_wkt(&Shape::Polygon(polygons.into_iter().next().unwrap())).unwrap(),
        "POLYGON ((-4 0, -2 -2, 0 -4, 3 -3, 4 0, 3 3, 0 4, -3 3, -4 0))"
    );
}

struct BoundaryContext<'a> {
    partition: ExactPartition<'a>,
    topology: IndexedTopology,
    edges: Vec<u32>,
    global: GlobalFaces,
    cells: ArealCells,
    budget_used: usize,
}

fn union_boundary_context(inventory: &ExactSourceInventory) -> BoundaryContext<'_> {
    let mut budget = ExpansionBudget::new("union", "boundary regression");
    let partition = inventory.partition(&mut budget).unwrap();
    let budget_used = budget.used();
    let (topology, edges) = partition.local_topology().unwrap();
    let global = partition.global_faces(&topology, &edges).unwrap();
    let cells = inventory
        .select_cells(
            &partition,
            &topology,
            &edges,
            &global,
            crate::geometry::OverlayOp::Union,
            false,
        )
        .unwrap();
    BoundaryContext {
        partition,
        topology,
        edges,
        global,
        cells,
        budget_used,
    }
}

fn protected_mixed_boundary_case() -> Case {
    let mut segments = vec![
        seg(-4.0, 0.0, -3.0, -1.0),
        seg(-3.0, -1.0, -2.0, -2.0),
        seg(-2.0, -2.0, -1.0, -3.0),
        seg(-1.0, -3.0, 0.0, -4.0),
        seg(0.0, -4.0, 3.0, -3.0),
        seg(3.0, -3.0, 4.0, 0.0),
        seg(4.0, 0.0, 3.0, 3.0),
        seg(3.0, 3.0, 0.0, 4.0),
        seg(0.0, 4.0, -3.0, 3.0),
        seg(-3.0, 3.0, -4.0, 0.0),
    ];
    segments.push(seg(-2.0, -2.0, -2.0, -2.0));
    segments.extend([seg(8.0, 0.0, 9.0, 0.0), seg(9.0, 0.0, 10.0, 0.0)]);
    Case::from_segments(&segments)
}

fn square_boundary_case(explicit_point: Option<XY>) -> Case {
    let mut segments = vec![
        seg(0.0, 0.0, 1.0, 0.0),
        seg(1.0, 0.0, 2.0, 0.0),
        seg(2.0, 0.0, 3.0, 0.0),
        seg(3.0, 0.0, 4.0, 0.0),
        seg(4.0, 0.0, 4.0, 2.0),
        seg(4.0, 2.0, 0.0, 2.0),
        seg(0.0, 2.0, 0.0, 0.0),
    ];
    if let Some(point) = explicit_point {
        segments.push(seg(point.x, point.y, point.x, point.y));
    }
    Case::from_segments(&segments)
}

fn raw_protected_mixed_boundary_context(case: &Case) -> BoundaryContext<'_> {
    let mut budget = ExpansionBudget::new("union", "protected mixed boundary regression");
    let partition = partition_unique_segments::<true>(
        &case.unique,
        &case.provenance,
        &case.isolated,
        &mut budget,
    )
    .unwrap();
    assert!(matches!(&partition.kept_nodes, KeptNodes::Selected));
    let budget_used = budget.used();
    let (topology, edges) = partition.local_topology().unwrap();
    let global = partition.global_faces(&topology, &edges).unwrap();
    assert_eq!(global.count, 2);
    let inner_face = edges
        .iter()
        .enumerate()
        .find_map(|(slot, _)| {
            let origin = partition.nearest_xy(NodeId(topology.owners[slot]));
            let target = partition.nearest_xy(NodeId(topology.targets[slot]));
            ((origin.x, origin.y) == (-4.0, 0.0) && (target.x, target.y) == (-3.0, -1.0))
                .then_some(global.walk_faces[topology.face_of[slot] as usize] as usize)
        })
        .expect("the radial boundary has its first directed source dart");
    assert_ne!(inner_face, 0);
    let mut faces = vec![false; global.count as usize];
    faces[inner_face] = true;
    let mut spans = vec![false; partition.spans.len()];
    assert_eq!(partition.point_nodes.len(), 1);
    for (index, span) in partition.spans.iter().enumerate() {
        let start = partition.nearest_xy(span.start);
        let end = partition.nearest_xy(span.end);
        if start.y == 0.0 && end.y == 0.0 && start.x.min(end.x) >= 8.0 {
            spans[index] = true;
        }
    }
    assert_eq!(spans.iter().filter(|&&selected| selected).count(), 2);
    let mut nodes = vec![false; partition.node_count()];
    let point = partition.point_nodes[0];
    assert_eq!(partition.nearest_xy(point), XY::new(-2.0, -2.0));
    nodes[point.0 as usize] = true;
    let cells = ArealCells {
        faces,
        spans,
        nodes,
    };
    BoundaryContext {
        partition,
        topology,
        edges,
        global,
        cells,
        budget_used,
    }
}

fn forward_source_darts(
    plan: &BoundaryPlan,
    partition: &ExactPartition<'_>,
    topology: &IndexedTopology,
) -> Vec<((f64, f64), (f64, f64))> {
    plan.source_darts
        .iter()
        .map(|&slot| {
            let origin = partition.nearest_xy(NodeId(topology.owners[slot as usize]));
            let target = partition.nearest_xy(NodeId(topology.targets[slot as usize]));
            ((origin.x, origin.y), (target.x, target.y))
        })
        .collect()
}
