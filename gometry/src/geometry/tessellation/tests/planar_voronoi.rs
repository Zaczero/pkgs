// Planar diagram ordering, multipart restriction and shared publication.

#[test]
fn planar_voronoi_holed_clip_splits_shared_collinear_interfaces() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-2 0),(0 0),(2 0))").unwrap();
    let clip = crate::io::parse_wkt(
        "POLYGON((-3 -3,3 -3,3 3,-3 3,-3 -3),\
         (-1.5 -1,-1.5 1,1.5 1,1.5 -1,-1.5 -1))",
    )
    .unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 3);
    assert!(matches!(&cells[1], Shape::MultiPolygon(parts) if parts.len() == 2));
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    let mut extents = edges
        .iter()
        .map(|edge| {
            let Shape::LineString(line) = edge else {
                panic!("a shared interface must be a line");
            };
            let first = line.first().unwrap();
            let last = line.last().unwrap();
            assert_eq!(first.x, last.x);
            (first.x, first.y.min(last.y), first.y.max(last.y))
        })
        .collect::<Vec<_>>();
    extents.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(extents, [
        (-1.0, -3.0, -1.0),
        (-1.0, 1.0, 3.0),
        (1.0, -3.0, -1.0),
        (1.0, 1.0, 3.0),
    ]);
}

#[test]
fn planar_voronoi_keeps_first_occurrence_order_and_empty_site_slots() {
    let sites = crate::io::parse_wkt("MULTIPOINT((2 0),(-2 0),(2 0),(0 0),(-2 0))").unwrap();
    let clip = crate::io::parse_wkt("POLYGON((-3 -1,-1.5 -1,-1.5 1,-3 1,-3 -1))").unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 3);
    assert!(matches!(
        cells[0],
        Shape::Empty(crate::geometry::GeometryKind::Polygon, _)
    ));
    assert!(cells[1].covers(&Shape::Point(xy(-2.0, 0.0))).unwrap());
    assert!(matches!(
        cells[2],
        Shape::Empty(crate::geometry::GeometryKind::Polygon, _)
    ));
    assert!(
        sites
            .planar_voronoi_edges(
                Some(&clip),
                &mut ExpansionBudget::new("voronoi", "test output"),
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn planar_voronoi_multipart_cells_share_each_clipped_interface_once() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-2 0),(2 0))").unwrap();
    let clip = crate::io::parse_wkt(
        "MULTIPOLYGON(((-3 -3,3 -3,3 -1,-3 -1,-3 -3)),\
         ((-3 1,3 1,3 3,-3 3,-3 1)))",
    )
    .unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    assert!(
        cells
            .iter()
            .all(|cell| matches!(cell, Shape::MultiPolygon(parts) if parts.len() == 2))
    );
    for y in [-2.0, 2.0] {
        assert!(cells[0].covers(&Shape::Point(xy(-2.0, y))).unwrap());
        assert!(!cells[0].covers(&Shape::Point(xy(2.0, y))).unwrap());
        assert!(cells[1].covers(&Shape::Point(xy(2.0, y))).unwrap());
    }
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    let mut extents = Vec::new();
    for edge in &edges {
        let Shape::LineString(line) = edge else {
            panic!("expected a shared line");
        };
        assert!(
            line.iter()
                .all(|point| crate::geometry::same_topological_coordinate(point.x, 0.0))
        );
        let first = line.first().unwrap();
        let last = line.last().unwrap();
        extents.push((first.y.min(last.y), first.y.max(last.y)));
        for endpoint in [first, last] {
            // The same published endpoint is present in both cell payloads.
            for cell in &cells {
                let mut present = false;
                cell.try_for_each_point(|point| -> crate::Result<()> {
                    present |= point.x.to_bits() == endpoint.x.to_bits()
                        && point.y.to_bits() == endpoint.y.to_bits();
                    Ok(())
                })
                .unwrap();
                assert!(present);
            }
        }
    }
    extents.sort_unstable_by(|left, right| left.0.total_cmp(&right.0));
    assert_eq!(extents, [(-3.0, -1.0), (1.0, 3.0)]);
}

#[test]
fn planar_voronoi_region_keeps_an_island_inside_another_components_hole() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-2 0),(2 0))").unwrap();
    let clip = crate::io::parse_wkt(
        "MULTIPOLYGON(((-5 -5,5 -5,5 5,-5 5,-5 -5),\
         (-3 -3,-3 3,3 3,3 -3,-3 -3)),\
         ((-1 -1,1 -1,1 1,-1 1,-1 -1)))",
    )
    .unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    assert!(cells[0].covers(&Shape::Point(xy(-4.0, 0.0))).unwrap());
    assert!(cells[0].covers(&Shape::Point(xy(-0.5, 0.0))).unwrap());
    assert!(!cells[0].covers(&Shape::Point(xy(-2.0, 0.0))).unwrap());
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    let mut extents: Vec<_> = edges
        .iter()
        .map(|edge| {
            let Shape::LineString(line) = edge else {
                panic!("expected a shared line");
            };
            let first = line.first().unwrap();
            let last = line.last().unwrap();
            (first.y.min(last.y), first.y.max(last.y))
        })
        .collect();
    extents.sort_unstable_by(|left, right| left.0.total_cmp(&right.0));
    assert_eq!(extents, [(-5.0, -3.0), (-1.0, 1.0), (3.0, 5.0)]);
}

#[test]
fn planar_voronoi_handles_no_sites_one_site_and_empty_clip() {
    let empty = crate::io::parse_wkt("MULTIPOINT EMPTY").unwrap();
    let one = crate::io::parse_wkt("MULTIPOINT((1 1),(1 1))").unwrap();
    let clip =
        crate::io::parse_wkt("MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((4 0,6 0,6 2,4 2,4 0)))")
            .unwrap();
    let empty_clip = crate::io::parse_wkt("POLYGON EMPTY").unwrap();
    assert!(
        empty
            .planar_voronoi_cells(
                Some(&clip),
                &mut ExpansionBudget::new("voronoi", "test output"),
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        empty
            .planar_voronoi_edges(
                Some(&clip),
                &mut ExpansionBudget::new("voronoi", "test output"),
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        one.planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap()
        .as_slice(),
        std::slice::from_ref(&clip)
    );
    assert!(
        one.planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap()
        .is_empty()
    );
    let cells = one
        .planar_voronoi_cells(
            Some(&empty_clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 1);
    assert!(matches!(
        cells[0],
        Shape::Empty(crate::geometry::GeometryKind::Polygon, _)
    ));
    let default = one
        .planar_voronoi_cells(None, &mut ExpansionBudget::new("voronoi", "test output"))
        .unwrap();
    assert_eq!(default.len(), 1);
    assert!(default[0].is_empty());
    let several = crate::io::parse_wkt("MULTIPOINT((2 0),(-2 0),(0 0))").unwrap();
    let cells = several
        .planar_voronoi_cells(
            Some(&empty_clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 3);
    assert!(cells.iter().all(Shape::is_empty));
}

#[test]
fn planar_voronoi_preserves_close_distinct_sites_without_snapping() {
    let sites = crate::io::parse_wkt("MULTIPOINT((0 0),(0.0000000001 0))").unwrap();
    let clip = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    assert!(cells[0].covers(&Shape::Point(xy(0.0, 0.0))).unwrap());
    assert!(
        cells[1]
            .covers(&Shape::Point(xy(0.000_000_000_1, 0.0)))
            .unwrap()
    );
    assert!(
        !cells[0]
            .covers(&Shape::Point(xy(0.000_000_000_1, 0.0)))
            .unwrap()
    );
}

#[test]
fn planar_voronoi_noncollinear_cells_use_one_multipart_restriction() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-2 -2),(2 -2),(0 2))").unwrap();
    let clip = crate::io::parse_wkt(
        "MULTIPOLYGON(((-4 -4,4 -4,4 -1,-4 -1,-4 -4)),\
         ((-4 1,4 1,4 4,-4 4,-4 1)))",
    )
    .unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 3);
    for (owner, point) in [xy(-2.0, -2.0), xy(2.0, -2.0), xy(0.0, 2.0)]
        .into_iter()
        .enumerate()
    {
        assert!(cells[owner].covers(&Shape::Point(point)).unwrap());
        for (other, cell) in cells.iter().enumerate() {
            if other != owner {
                assert!(!cell.covers(&Shape::Point(point)).unwrap());
            }
        }
    }
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(edges.len(), 3);
}

#[test]
fn planar_voronoi_edges_exclude_a_clip_exterior_bisector() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-1 0),(1 0))").unwrap();
    let clip = crate::io::parse_wkt("POLYGON((0 -2,2 -2,2 2,0 2,0 -2))").unwrap();
    assert!(
        sites
            .planar_voronoi_edges(
                Some(&clip),
                &mut ExpansionBudget::new("voronoi", "test output"),
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn planar_voronoi_site_aliases_retain_the_first_source_fields() {
    let first = Point::new_raw_axes(2.0, 0.0, ZOrdinate(Some(7.0)), MOrdinate(Some(11.0)));
    let later = Point::new_raw_axes(2.0, -0.0, ZOrdinate(Some(99.0)), MOrdinate(Some(101.0)));
    let sites = canonical_voronoi_sites(vec![first, xy(-2.0, 0.0), later]).unwrap();
    assert_eq!(sites.len(), 2);
    let retained = sites.iter().find(|site| site.source_ordinal == 0).unwrap();
    assert_eq!(retained.point.z(), Some(7.0));
    assert_eq!(retained.point.m(), Some(11.0));
}

#[test]
fn planar_voronoi_default_domain_contains_each_distinct_generator() {
    let sites = crate::io::parse_wkt("MULTIPOINT((2 0),(-2 0),(0 2))").unwrap();
    let cells = sites
        .planar_voronoi_cells(None, &mut ExpansionBudget::new("voronoi", "test output"))
        .unwrap();
    assert_eq!(cells.len(), 3);
    for (cell, site) in cells
        .iter()
        .zip([xy(2.0, 0.0), xy(-2.0, 0.0), xy(0.0, 2.0)])
    {
        assert!(cell.covers(&Shape::Point(site)).unwrap());
    }
    assert!(
        !sites
            .planar_voronoi_edges(None, &mut ExpansionBudget::new("voronoi", "test output"),)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn planar_voronoi_preserves_point_touching_clip_components() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-1 1),(1 -1))").unwrap();
    let clip = crate::io::parse_wkt(
        "MULTIPOLYGON(((-2 -2,0 -2,0 0,-2 0,-2 -2)),\
         ((0 0,2 0,2 2,0 2,0 0)))",
    )
    .unwrap();
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    for coordinate in [-2.0, -1.0, 0.0, 1.0, 2.0] {
        let point = Shape::Point(xy(coordinate, coordinate));
        assert!(cells.iter().all(|cell| cell.covers(&point).unwrap()));
        assert!(edges.iter().any(|edge| edge.covers(&point).unwrap()));
    }
}

#[test]
fn planar_voronoi_nodes_a_clip_component_touching_another_components_edge() {
    let sites = crate::io::parse_wkt("MULTIPOINT((0 0),(10 0))").unwrap();
    let clip =
        crate::io::parse_wkt("MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((4 2,6 1,6 3,4 2)))").unwrap();
    assert!(clip.validate().unwrap().is_none());
    let cells = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    for cell in &cells {
        assert!(cell.validate().unwrap().is_none());
    }
    // The clip contact (4,2) is inside the square's edge, away from the x=5
    // bisector: separator intersections cannot supply the missing source node.
    for point in [xy(3.0, 2.0), xy(4.0, 2.0), xy(4.5, 2.0)] {
        assert!(cells[0].covers(&Shape::Point(point)).unwrap());
        assert!(!cells[1].covers(&Shape::Point(point)).unwrap());
    }
    assert!(cells[1].covers(&Shape::Point(xy(5.5, 2.0))).unwrap());
    let edges = sites
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_eq!(edges.len(), 1);
    for point in [xy(5.0, 1.5), xy(5.0, 2.0), xy(5.0, 2.5)] {
        assert!(edges[0].covers(&Shape::Point(point)).unwrap());
    }
}

#[test]
fn planar_voronoi_rejects_overlapping_clip_components_as_a_region() {
    let sites = crate::io::parse_wkt("MULTIPOINT((-1 0),(1 0))").unwrap();
    let clip = crate::io::parse_wkt(
        "MULTIPOLYGON(((-2 -2,1 -2,1 2,-2 2,-2 -2)),\
         ((-1 -2,2 -2,2 2,-1 2,-1 -2)))",
    )
    .unwrap();
    let error = sites
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::Voronoi(_))
    ));
}
