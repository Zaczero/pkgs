#[test]
fn geographic_frame_installs_domain_and_preserves_all_source_vertices() {
    let source = crate::io::parse_wkt("LINESTRING (0 0,2 0)").unwrap();
    let inventory = ExactSourceInventory::from_shapes(&[&source]).unwrap();
    let mut budget = ExpansionBudget::new("overlay", "geographic embedding domain test");
    let mut partition = inventory.partition(&mut budget).unwrap();
    let frame = crate::geographic::GeographicFrame::crs84();
    partition.set_geographic_frame(frame);

    assert!(matches!(
        partition.embedding_domain,
        embedding::EmbeddingDomain::Geographic(actual) if actual == frame
    ));
    assert!(matches!(partition.kept_nodes, KeptNodes::All));
}

fn subdivision_children(source: &Shape, split_x: bool, cut: f64) -> [Shape; 2] {
    let bounds = source.bounds().unwrap();
    let (minx, miny, maxx, maxy) = bounds.into_tuple();
    let halves = if split_x {
        [
            Bounds::new_raw(minx, miny, cut, maxy),
            Bounds::new_raw(cut, miny, maxx, maxy),
        ]
    } else {
        [
            Bounds::new_raw(minx, miny, maxx, cut),
            Bounds::new_raw(minx, cut, maxx, maxy),
        ]
    };
    let [left_bounds, right_bounds] = halves;
    let left = Shape::Polygon(rect_polygon(left_bounds).unwrap());
    let right = Shape::Polygon(rect_polygon(right_bounds).unwrap());
    let inventory = ExactSourceInventory::from_shapes(&[source, &left, &right]).unwrap();
    let mut budget = ExpansionBudget::new("subdivide", "shared seam");
    let partition = inventory.partition(&mut budget).unwrap();
    let drawing =
        super::retained::RetainedDrawing::build(&partition, "subdivide", &mut budget).unwrap();
    let rows = drawing
        .row_support(&inventory, &partition, false, &mut crate::work::Unmetered)
        .unwrap();
    let first = CellSelection::intersection_pair(&rows, [0, 1]);
    let second = CellSelection::intersection_pair(&rows, [0, 2]);
    let parent = CellSelection::intersection_pair(&rows, [0, 0]);
    for ((&left, &right), &source) in first.faces.iter().zip(&second.faces).zip(&parent.faces) {
        assert_eq!(left || right, source);
        assert!(!(left && right));
    }
    for ((&left, &right), &source) in first.spans.iter().zip(&second.spans).zip(&parent.spans) {
        assert_eq!(left || right, source);
    }
    for ((&left, &right), &source) in first.nodes.iter().zip(&second.nodes).zip(&parent.nodes) {
        assert_eq!(left || right, source);
    }
    let children = inventory
        .subdivision_parts::<crate::crs::GeodesicMetric>(
            &partition,
            source,
            source.axes(),
            false,
            [1, 2],
            &mut budget,
            &crate::geometry::SourceArcContext::cartesian(),
        )
        .unwrap();
    let [first, second] = &children;
    if if split_x { minx < maxx } else { miny < maxy } {
        assert!(first.relate(second).unwrap().starts_with('F'));
    }
    assert!(
        Shape::union_all(&children, Strictness::Lenient)
            .unwrap()
            .validate()
            .unwrap()
            .is_none()
    );
    children
}

#[test]
fn subdivision_preserves_a_selected_zero_length_source_record() {
    let source = crate::io::parse_wkt("LINESTRING (0 0,0 0)").unwrap();
    for child in subdivision_children(&source, true, 0.0) {
        let Shape::LineString(line) = child else {
            panic!("a collapsed source line retains its source-order line record");
        };
        assert_eq!(line.len(), 2);
        assert!(
            line.iter()
                .all(|point| PointKey::new(point) == PointKey::new(Point::new_raw_xy(0.0, 0.0)))
        );
    }
}

#[test]
fn subdivision_rounds_the_exterior_crossing_without_cracking_the_seam() {
    let source =
        crate::io::parse_wkt("POLYGON((0 0,3 1,3 2,2 2,1 2,0 2,-1 2,-1 1,-1 0,0 0))").unwrap();
    let [left, right] = subdivision_children(&source, true, 0.5);
    let seam = crate::io::parse_wkt("LINESTRING(0.5 0.16666666666666666,0.5 2)").unwrap();
    let shared = left.intersection(&right, Strictness::Lenient).unwrap();
    assert!(shared.equals(&seam).unwrap());
    let union = Shape::union_all(&[left, right], Strictness::Lenient).unwrap();
    // The exact exterior crossing is (1/2, 1/6), not a binary64 point.
    assert!(!union.equals(&source).unwrap());
    let Shape::Polygon(polygon) = union else {
        panic!("one shell");
    };
    assert!(polygon.holes().next().is_none());
}

#[test]
fn subdivision_through_a_component_gap_has_no_shared_seam() {
    let source = crate::io::parse_wkt(
        "MULTIPOLYGON(((0 0,1 0,2 0,2 1,2 2,1 2,0 2,0 1,0 0)),\
        ((10 0,11 0,12 0,12 1,12 2,11 2,10 2,10 1,10 0)))",
    )
    .unwrap();
    let [left, right] = subdivision_children(&source, true, 6.0);
    assert!(
        left.intersection(&right, Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    let union = Shape::union_all(&[left, right], Strictness::Lenient).unwrap();
    assert!(union.equals(&source).unwrap());
    let Shape::MultiPolygon(polygons) = union else {
        panic!("two shells");
    };
    assert_eq!(polygons.len(), 2);
    assert!(
        polygons
            .iter()
            .all(|polygon| polygon.holes().next().is_none())
    );
}

#[test]
fn subdivision_keeps_a_zero_dimensional_shared_cut_support() {
    let source =
        crate::io::parse_wkt("MULTIPOLYGON(((-2 0,-1 -1,0 0,-1 1,-2 0)),((0 0,1 -1,2 0,1 1,0 0)))")
            .unwrap();
    let [left, right] = subdivision_children(&source, true, 0.0);
    let shared = left.intersection(&right, Strictness::Lenient).unwrap();
    assert!(
        shared
            .equals(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
            .unwrap()
    );
    assert!(
        Shape::union_all(&[left, right], Strictness::Lenient)
            .unwrap()
            .equals(&source)
            .unwrap()
    );
}

#[test]
fn subdivision_keeps_a_hole_vertex_on_the_other_childs_dissolved_seam() {
    let source =
        crate::io::parse_wkt("POLYGON((-4 -3,4 -3,4 3,-4 3,-4 -3),(-2 -1,0 0,-2 1,-2 -1))")
            .unwrap();
    let [left, right] = subdivision_children(&source, true, 0.0);
    let vertex = XY::new(0.0, 0.0);
    let mut left_keeps = false;
    left.for_each_point(|point| left_keeps |= point.xy() == vertex);
    assert!(left_keeps);
    assert!(
        crate::geometry::boundary_with_metric::<crate::crs::GeodesicMetric>(
            &crate::geometry::PreparedPlan::transient(&right),
            &crate::geometry::SourceArcContext::cartesian(),
        )
        .unwrap()
        .intersects(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
        .unwrap()
    );
    let seam = crate::io::parse_wkt("LINESTRING(0 -3,0 3)").unwrap();
    assert!(
        left.intersection(&right, Strictness::Lenient)
            .unwrap()
            .equals(&seam)
            .unwrap()
    );
    let union = Shape::union_all(&[left, right], Strictness::Lenient).unwrap();
    assert!(union.equals(&source).unwrap());
    let Shape::Polygon(polygon) = union else {
        panic!("one shell");
    };
    assert_eq!(polygon.holes().len(), 1);
}
