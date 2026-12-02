//! Connected native topology regressions with independent geometric answers.

use super::*;
use crate::geometry::graph::CellSelection;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    GeometryKind, Loc, MOrdinate, Point, Polygon, ZOrdinate,
    same_topological_coordinate as same_coordinate,
};
use crate::predicates::engine;

fn surface(wkt: &str, interior: SurfaceSide) -> Shape {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        panic!("polygon fixture")
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), interior),
        polygon
            .holes()
            .map(|ring| SurfaceRing::new(ring.clone(), interior))
            .collect(),
    ))
}

fn context() -> SourceArcContext<'static, 'static> {
    SourceArcContext::new(TopologyDomain::Spherical(GeographicFrame::crs84()), None)
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_queries_reuse_one_operand_and_survive_plan_drop() {
    let shape = surface("POLYGON ((0 0,6 0,6 6,0 6,0 0))", SurfaceSide::Left);
    let plan = crate::geometry::PreparedPlan::new(shape);
    let frame = GeographicFrame::crs84();
    let before = crate::HeapSize::heap_bytes(&plan);
    let mut first = plan.spherical_point_queries(frame).unwrap();
    let prepared = crate::HeapSize::heap_bytes(&plan);
    assert!(prepared >= before.saturating_add(crate::HeapSize::heap_bytes(&first.operand)));
    assert!(crate::HeapSize::heap_bytes(first.operand.as_ref()) > 0);
    let mut second = plan.spherical_point_queries(frame).unwrap();
    assert_eq!(crate::HeapSize::heap_bytes(&plan), prepared);
    assert!(std::sync::Arc::ptr_eq(&first.operand, &second.operand));
    drop(plan);
    let probes = [(2.0, 2.0), (0.0, 0.0), (-2.0, 2.0)].map(|(x, y)| Point::new_raw_xy(x, y));
    let expected = probes.map(|point| second.location(point).unwrap());
    assert_eq!(first.locations(&probes).unwrap(), expected);
    assert_eq!(expected, [Loc::Interior, Loc::Boundary, Loc::Exterior]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_node_excludes_an_off_carrier_point_at_the_crossing_image() {
    let source = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION Z (MULTILINESTRING Z ((-20 -10 10,30 25 10),(-15 30 10,25 -20 10)),\
         POINT Z (3.754687237396271 8.161572021160993 100))",
    )
    .unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let output = source
        .node_with_context(crate::geometry::Strictness::Strict, &context)
        .unwrap();
    let Shape::MultiLineString(parts) = output else {
        panic!("expected four line branches at the crossing: {output:?}");
    };
    assert_eq!(parts.len(), 4);
    for line in parts.iter() {
        let mut count = 0;
        Shape::LineString(line.clone()).for_each_point(|point| {
            assert_eq!(point.z(), Some(10.0));
            count += 1;
        });
        assert_eq!(count, 2);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_boundary_uses_residual_degree_instead_of_ring_endpoint_parity() {
    let source = surface("POLYGON ((190 0,200 0,195 0,190 0))", SurfaceSide::Left);
    let boundary = spherical_boundary(&source, &context()).unwrap();
    let mut longitudes = Vec::new();
    boundary.for_each_point(|point| {
        assert_eq!(point.y, 0.0);
        longitudes.push(point.x);
    });
    longitudes.sort_unstable_by(f64::total_cmp);
    assert!(matches!(boundary, Shape::MultiPoint(_)));
    assert_eq!(longitudes, [-170.0, -160.0]);
}

#[rstest::rstest]
#[case::equator("POLYGON((190 0,200 0,195 0,190 0))", (197.0, 0.0), (197.0, 0.0))]
#[case::reversed("POLYGON((190 0,195 0,200 0,190 0))", (197.0, 0.0), (197.0, 0.0))]
#[case::rotated_subdivision(
    "POLYGON((200 0,198 0,195 0,190 0,193 0,200 0))", (197.0, 0.0), (197.0, 0.0))]
#[case::nonaxis_meridian("POLYGON((37 10,37 20,37 15,37 10))", (37.0, 17.0), (37.0, 15.0))]
#[case::nonaxis_equator_crossing(
    "POLYGON((10 20,30 -20,20 0,10 20))", (20.0, 0.0), (20.0, 0.0))]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn original_retraces_keep_residuals_without_a_spherical_background(
    #[case] wkt: &str,
    #[case] on_source: (f64, f64),
    #[case] native_site: (f64, f64),
) {
    let source = surface(wkt, SurfaceSide::Left);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.ring_retraces, [true]);
    let rows = cells.row_support(false).unwrap();
    assert!(rows.faces.iter().all(|&set| !rows.sets.contains(set, 0)));
    let support = SelectedSphericalSupport::union(&cells, &rows);
    if on_source != native_site {
        use crate::geometry::ordinates::RootId;

        let mut selected = [0_usize; 3];
        let mut long_arc_pieces = Vec::new();
        for span in support.spans() {
            for (root, interval, _) in span.eligible_sources() {
                let count = selected.get_mut(root).expect("three original ring edges");
                *count = count.wrapping_add(1);
                assert_eq!(interval, [0.0, 1.0]);
                if root == 0 {
                    let mut ends = span.nodes();
                    ends.sort_unstable();
                    long_arc_pieces.push(ends);
                }
            }
        }
        assert!(
            selected[0] >= 2,
            "the long source arc retains both native pieces"
        );
        assert!(
            selected[1] > 0 && selected[2] > 0,
            "both retraced subarcs remain"
        );
        let whole = cells.original_images(RootId::from_index(0)).unwrap();
        let first = cells.original_images(RootId::from_index(1)).unwrap();
        let second = cells.original_images(RootId::from_index(2)).unwrap();
        assert_eq!(whole, [second[1], first[0]]);
        assert_eq!(first[1], second[0]);
        for mut piece in [first, second] {
            piece.sort_unstable();
            assert!(
                long_arc_pieces.contains(&piece),
                "both selected native pieces retain the complete original long arc"
            );
        }
    }
    let mut query = cells.selected_query(&rows).unwrap();
    let ray = |(x, y)| gometry_spherical_sys::Ray {
        coordinates: publication::site(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
            .unwrap()
            .ray,
    };
    // SAFETY: all query directions come from admitted finite original sites.
    unsafe {
        assert!(query.covers_point(ray(native_site)).unwrap());
        if on_source != native_site {
            assert!(query.covers_point(ray((37.0, 10.0))).unwrap());
            assert!(query.covers_point(ray((37.0, 20.0))).unwrap());
        }
        assert!(!query.covers_point(ray((0.0, 60.0))).unwrap());
        assert!(!query.covers_point(ray((0.0, -60.0))).unwrap());
    }
}

#[rstest::rstest]
#[case::star_left(
    "POLYGON((135 0,180 45,-90 45,135 0,180 -45,-90 -45,135 0))",
    SurfaceSide::Left
)]
#[case::star_right(
    "POLYGON((135 0,180 45,-90 45,135 0,180 -45,-90 -45,135 0))",
    SurfaceSide::Right
)]
#[case::rotated(
    "POLYGON((180 45,-90 45,135 0,180 -45,-90 -45,135 0,180 45))",
    SurfaceSide::Left
)]
#[case::reversed(
    "POLYGON((135 0,-90 -45,180 -45,135 0,-90 45,180 45,135 0))",
    SurfaceSide::Left
)]
#[case::through_anchor_left("POLYGON((90 -45,180 -45,45 0,90 -45))", SurfaceSide::Left)]
#[case::through_anchor_right("POLYGON((90 -45,180 -45,45 0,90 -45))", SurfaceSide::Right)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn oblique_original_retraces_cannot_supply_a_global_background(
    #[case] wkt: &str,
    #[case] interior: SurfaceSide,
) {
    let source = surface(wkt, interior);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.ring_retraces, [true]);
    let rows = cells.row_support(false).unwrap();
    assert!(rows.faces.iter().all(|&set| !rows.sets.contains(set, 0)));
    let mut query = cells.selected_query(&rows).unwrap();
    // SAFETY: the two exact finite pole rays are admitted unit directions.
    unsafe {
        for sign in [-1.0, 1.0] {
            assert!(
                !query
                    .covers_point(gometry_spherical_sys::Ray {
                        coordinates: [0.0, 0.0, sign],
                    })
                    .unwrap()
            );
        }
    }
}

#[test]
fn original_nonaxis_meridian_query_is_inside_the_source_arc() {
    use crate::geographic::{NormalArc, NormalAxisPosition};

    let frame = GeographicFrame::crs84();
    let source = [Point::new_raw_xy(37.0, 10.0), Point::new_raw_xy(37.0, 20.0)];
    let NormalAxisPosition::Parameter(parameter) =
        NormalArc::axis_position(frame, source, Point::new_raw_xy(37.0, 17.0)).unwrap()
    else {
        panic!("the original nonaxis meridian contains the query");
    };
    assert!(
        parameter
            .try_cmp(&crate::geometry::ExactRational::zero())
            .unwrap()
            .is_gt()
    );
    assert!(
        parameter
            .try_cmp(&crate::geometry::ExactRational::one())
            .unwrap()
            .is_lt()
    );
}

#[rstest::rstest]
#[case::forward("POLYGON((0 0,120 0,-120 0,0 0))", true)]
#[case::reverse("POLYGON((0 0,-120 0,120 0,0 0))", false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn full_original_circuits_keep_their_directed_hemisphere(#[case] wkt: &str, #[case] north: bool) {
    let source = surface(wkt, SurfaceSide::Left);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.ring_retraces, [false]);
    let rows = cells.row_support(false).unwrap();
    let mut query = cells.selected_query(&rows).unwrap();
    // SAFETY: exact finite unit coordinate-axis rays.
    unsafe {
        assert_eq!(
            query
                .covers_point(gometry_spherical_sys::Ray {
                    coordinates: [0.0, 0.0, 1.0]
                })
                .unwrap(),
            north
        );
        assert_eq!(
            query
                .covers_point(gometry_spherical_sys::Ray {
                    coordinates: [0.0, 0.0, -1.0]
                })
                .unwrap(),
            !north
        );
    }
}

#[rstest::rstest]
#[case::island("POLYGON((0 0,1e-322 0,0 1e-322,0 0))", SurfaceSide::Left, false)]
#[case::complement("POLYGON((0 0,0 1e-322,1e-322 0,0 0))", SurfaceSide::Left, true)]
#[case::right_island("POLYGON((0 0,0 1e-322,1e-322 0,0 0))", SurfaceSide::Right, false)]
#[case::right_complement("POLYGON((0 0,1e-322 0,0 1e-322,0 0))", SurfaceSide::Right, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn erased_original_regions_retain_their_transported_background(
    #[case] wkt: &str,
    #[case] side: SurfaceSide,
    #[case] full: bool,
) {
    let source = surface(wkt, side);
    let Shape::Polygon(polygon) = &source else {
        unreachable!("the original fixture is polygonal");
    };
    let coordinates = polygon.shell().unwrap().coords();
    let source_triangle = [0, 1, 2].map(|index| coordinates.point_at(index));
    let orientation =
        crate::geographic::source_triangle_orientation(GeographicFrame::crs84(), source_triangle)
            .unwrap();
    let expected = if (side == SurfaceSide::Left) == full {
        ExactSign::Negative
    } else {
        ExactSign::Positive
    };
    assert_eq!(
        orientation, expected,
        "the distinct original source determines its directed region"
    );
    // The source coordinates are distinct, but this particular native
    // direction codec must actually erase the tiny triangle for this control.
    assert_ne!(1e-322_f64.to_bits(), 0.0_f64.to_bits());
    let frame = GeographicFrame::crs84();
    let rays = [(0.0, 0.0), (1e-322, 0.0), (0.0, 1e-322)].map(|(x, y)| {
        publication::site(frame, Point::new_raw_xy(x, y))
            .unwrap()
            .ray
    });
    assert_eq!(rays[0], rays[1]);
    assert_eq!(rays[0], rays[2]);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.ring_retraces, [false]);
    let windings = cells.ring_windings();
    assert_eq!(
        windings.changes(0).len(),
        1,
        "construction erases the small boundary"
    );
    let rows = cells.row_support(false).unwrap();
    assert!(
        rows.faces
            .iter()
            .all(|&set| rows.sets.contains(set, 0) == full)
    );
    if !full {
        assert!(
            (0..rows.nodes.len()).any(|node| rows.node(0, node) != Loc::Exterior),
            "the erased island retains lower-dimensional original support"
        );
    }
    let repaired = validity::spherical_repair(
        &source,
        crate::geometry::RepairMethod::Structure,
        &context(),
    )
    .unwrap();
    assert!(
        spherical_relate(&source, &repaired, frame)
            .unwrap()
            .is_equal_topo(),
        "explicit repair retains the original boundary and selected side"
    );
}

#[rstest::rstest]
#[case::island(false, SurfaceSide::Left, false)]
#[case::complement(true, SurfaceSide::Left, true)]
#[case::right_island(true, SurfaceSide::Right, false)]
#[case::right_complement(false, SurfaceSide::Right, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn erased_original_ribbons_retain_background_across_hemispheres(
    #[case] reversed: bool,
    #[case] side: SurfaceSide,
    #[case] full: bool,
) {
    let wkt = if reversed {
        "POLYGON((-45 -1e-322,-45 1e-322,45 1e-322,135 1e-322,-135 1e-322,-135 -1e-322,135 -1e-322,45 -1e-322,-45 -1e-322))"
    } else {
        "POLYGON((-45 -1e-322,45 -1e-322,135 -1e-322,-135 -1e-322,-135 1e-322,135 1e-322,45 1e-322,-45 1e-322,-45 -1e-322))"
    };
    let source = surface(wkt, side);
    let frame = GeographicFrame::crs84();
    let Shape::Polygon(polygon) = &source else {
        unreachable!("the original fixture is polygonal");
    };
    let coordinates = polygon.shell().unwrap().coords();
    assert_eq!(
        crate::geographic::source_triangle_orientation(
            frame,
            [0, 1, 2].map(|index| coordinates.point_at(index)),
        )
        .unwrap(),
        ExactSign::Negative,
        "the first turn is rightward in both traversals, not a ring background"
    );
    // The complete original boundary has nonadjacent antipodes, whereas its
    // actual encoded current cancels on four distinct equatorial positions.
    let antipodes = [
        Point::new_raw_xy(-45.0, -1e-322),
        Point::new_raw_xy(135.0, 1e-322),
    ];
    let Err(error) = crate::geographic::NormalArc::from_admitted(frame, &antipodes) else {
        panic!("the original ribbon includes antipodal nonadjacent vertices");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
        )
    ));
    let rays = [-45.0, 45.0, 135.0, -135.0].map(|longitude| {
        let [lower, upper] = [-1e-322, 1e-322].map(|latitude| {
            publication::site(frame, Point::new_raw_xy(longitude, latitude))
                .unwrap()
                .ray
        });
        assert_eq!(
            lower, upper,
            "oppositely traversed source arcs must have identical native endpoints"
        );
        lower
    });
    for (index, ray) in rays.iter().enumerate() {
        for other in &rays[..index] {
            assert_ne!(ray, other, "the erased current has a nonconstant carrier");
        }
    }
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.ring_retraces, [false]);
    let windings = cells.ring_windings();
    assert_eq!(
        windings.changes(0).len(),
        1,
        "the long native retrace has zero net boundary current"
    );
    let rows = cells.row_support(false).unwrap();
    assert!(
        rows.faces
            .iter()
            .all(|&set| rows.sets.contains(set, 0) == full),
        "normalization retains the selected background after erasing the ribbon"
    );
    if !full {
        let support = SelectedSphericalSupport::union(&cells, &rows);
        assert!(
            support.spans().next().is_some(),
            "the erased ribbon retains lower-dimensional original support"
        );
    }
    let repaired =
        validity::spherical_repair(&source, crate::geometry::RepairMethod::Linework, &context())
            .unwrap();
    assert!(
        spherical_relate(&source, &repaired, frame)
            .unwrap()
            .is_equal_topo(),
        "explicit repair retains original ribbons rather than encoded cancellation"
    );
}

#[rstest::rstest]
#[case::collapsed_cancel(
    "POLYGON((190 0,200 0,195 0,190 0),(190 0,195 0,200 0,190 0))",
    [false, false]
)]
#[case::external_collapsed_hole(
    "POLYGON((190 0,200 0,195 0,190 0),(210 0,215 0,220 0,210 0))",
    [true, true]
)]
#[case::partially_trimming_hole(
    "POLYGON((190 0,200 0,195 0,190 0),(195 0,205 0,200 0,195 0))",
    [false, true]
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_original_shells_subtract_only_their_own_closed_holes(
    #[case] wkt: &str,
    #[case] retained: [bool; 2],
) {
    let source = surface(wkt, SurfaceSide::Left);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let rows = cells.row_support(false).unwrap();
    assert!(rows.faces.iter().all(|&set| !rows.sets.contains(set, 0)));
    let mut query = cells.selected_query(&rows).unwrap();
    for (longitude, retained) in [197.0, 192.0].into_iter().zip(retained) {
        let ray = gometry_spherical_sys::Ray {
            coordinates: publication::site(
                GeographicFrame::crs84(),
                Point::new_raw_xy(longitude, 0.0),
            )
            .unwrap()
            .ray,
        };
        // SAFETY: the publication owner admits this finite query ray.
        unsafe {
            assert_eq!(query.covers_point(ray).unwrap(), retained);
        }
    }
}

#[rstest::rstest]
#[case::identical_direction("POLYGON((0 0,10 0,0 10,0 0),(0 0,10 0,0 10,0 0))", true)]
#[case::opposite_direction("POLYGON((0 0,10 0,0 10,0 0),(0 0,0 10,10 0,0 0))", false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn original_hole_direction_keeps_islands_distinct_from_cancellation(
    #[case] wkt: &str,
    #[case] retained: bool,
) {
    let source = surface(wkt, SurfaceSide::Left);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let rows = cells.row_support(false).unwrap();
    let mut query = cells.selected_query(&rows).unwrap();
    let ray = gometry_spherical_sys::Ray {
        coordinates: publication::site(GeographicFrame::crs84(), Point::new_raw_xy(2.0, 2.0))
            .unwrap()
            .ray,
    };
    // SAFETY: the publication owner admits this finite query ray.
    unsafe {
        assert_eq!(query.covers_point(ray).unwrap(), retained);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn interface_views_retain_shared_borders_dissolved_by_union() {
    let rows = [
        surface("POLYGON((-5 0,0 0,0 5,-5 5,-5 0))", SurfaceSide::Left),
        surface("POLYGON((0 0,5 0,5 5,0 5,0 0))", SurfaceSide::Left),
    ];
    let coverage = SphericalCoverage::build(&rows, context().domain()).unwrap();
    let interfaces = coverage
        .interfaces()
        .unwrap()
        .filter(|(_, rows)| rows.iter().all(Option::is_some))
        .map(|(span, _)| span.world_dart() / 2)
        .collect::<Vec<_>>();
    assert!(!interfaces.is_empty());
    let union = coverage.union_support();
    assert!(
        !union
            .spans()
            .any(|span| interfaces.contains(&(span.world_dart() / 2)))
    );
    let recipients = coverage.row_supports().unwrap();
    assert_eq!(recipients.len(), 2);
    for recipient in recipients {
        assert!(
            recipient
                .spans()
                .any(|span| interfaces.contains(&(span.world_dart() / 2)))
        );
    }
    let full = Shape::Polygon(Polygon::full());
    assert!(
        SphericalCoverage::build(&[&full, &full], context().domain())
            .unwrap()
            .interfaces()
            .is_err()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn selected_query_contains_residual_curve_interiors_not_only_vertices() {
    let frame = GeographicFrame::crs84();
    let source = crate::io::parse_wkt("LINESTRING(0 0,90 0)").unwrap();
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let rows = cells.row_support(false).unwrap();
    let mut query = cells.selected_query(&rows).unwrap();
    let ray = |x, y| gometry_spherical_sys::Ray {
        coordinates: publication::site(frame, Point::new_raw_xy(x, y))
            .unwrap()
            .ray,
    };
    // SAFETY: the shared publication owner admits both finite query rays.
    unsafe {
        assert!(query.covers_point(ray(30.0, 0.0)).unwrap());
        assert!(!query.covers_point(ray(30.0, 1.0)).unwrap());
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn selected_query_relates_native_cells_against_a_large_selected_region() {
    use gometry_spherical_sys::QueryRelation;
    let frame = GeographicFrame::crs84();
    let source = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Right);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            [&source].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let rows = cells.row_support(false).unwrap();
    let mut query = cells.selected_query(&rows).unwrap();
    let rays = |positions: [(f64, f64); 3]| {
        positions.map(|(x, y)| gometry_spherical_sys::Ray {
            coordinates: publication::site(frame, Point::new_raw_xy(x, y))
                .unwrap()
                .ray,
        })
    };
    let included = rays([(-90.0, 0.0), (0.0, -90.0), (0.0, 0.0)]);
    let excluded = rays([(20.0, 20.0), (40.0, 20.0), (30.0, 40.0)]);
    let interface = rays([(0.0, 0.0), (90.0, 0.0), (0.0, 90.0)]);
    // SAFETY: these admitted axis/octant and strictly interior triangles have
    // noncrossing interior-left minor-arc boundaries and no closing duplicate.
    unsafe {
        assert_eq!(
            query.classify_polygon(&included).unwrap(),
            QueryRelation::Interior
        );
        assert_eq!(
            query.classify_polygon(&excluded).unwrap(),
            QueryRelation::Outside
        );
        assert_eq!(
            query.classify_polygon(&interface).unwrap(),
            QueryRelation::Boundary
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn selected_rectangle_candidates_preserve_full_empty_and_pole_aliases() {
    use gometry_spherical_sys::RectangleCandidateClass;
    let frame = GeographicFrame::crs84();
    let sources = [
        Shape::Polygon(Polygon::full()),
        Shape::empty_polygon(),
        crate::io::parse_wkt("POINT(0 90)").unwrap(),
    ];
    for (source, expected) in sources.iter().zip([
        RectangleCandidateClass::Interior,
        RectangleCandidateClass::Outside,
        RectangleCandidateClass::Unresolved,
    ]) {
        let cells = cells::SphericalCells::build(
            SourceCatalog::collect(
                TopologyDomain::Spherical(frame),
                [source].into_iter(),
                CoordinateAxes::XY,
            )
            .unwrap(),
        )
        .unwrap();
        let rows = cells.row_support(false).unwrap();
        let mut query = cells.selected_query(&rows).unwrap();
        assert_eq!(
            // SAFETY: the candidate is an ordered finite degree rectangle. Its
            // pole is the source pole even though its longitude window excludes 0.
            unsafe { query.rectangle_candidate([100.0, 80.0, 110.0, 90.0]) }.unwrap(),
            expected,
        );
    }
}

#[test]
fn spherical_relation_shares_only_identically_written_support() {
    let frame = GeographicFrame::crs84();
    let left = crate::io::parse_wkt("LINESTRING Z(0 0 2,10 0 3)").unwrap();
    let right = crate::io::parse_wkt("LINESTRING M(0 0 7,10 0 8)").unwrap();
    assert_eq!(
        spherical_relate(&left, &right, frame).unwrap().0,
        *b"1FFF0FFF2",
    );

    let ring = "POLYGON((0 0,10 0,0 10,0 0))";
    let left = surface(ring, SurfaceSide::Left);
    let same = surface(ring, SurfaceSide::Left);
    let complement = surface(ring, SurfaceSide::Right);
    assert_eq!(
        spherical_relate(&left, &same, frame).unwrap().0,
        *b"2FFF1FFF2",
    );
    assert_eq!(
        spherical_relate(&left, &complement, frame).unwrap().0,
        *b"FF2F1F2FF",
    );

    let antipodal = crate::io::parse_wkt("LINESTRING(0 0,180 0)").unwrap();
    spherical_relate(&antipodal, &antipodal, frame).unwrap_err();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn full_and_empty_relations_do_not_invent_a_planar_exterior() {
    let full = Shape::Polygon(Polygon::full());
    let empty = Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY);
    let frame = GeographicFrame::crs84();
    assert_eq!(
        spherical_relate(&full, &full, frame).unwrap().0,
        *b"2FFFFFFFF"
    );
    assert_eq!(
        spherical_relate(&full, &empty, frame).unwrap().0,
        *b"FF2FFFFFF"
    );
    assert_eq!(
        spherical_relate(&empty, &empty, frame).unwrap().0,
        *b"FFFFFFFF2"
    );
    assert!(
        spherical_overlay(&[&full, &full], OverlayOp::Difference, false, &context())
            .unwrap()
            .is_empty()
    );
    assert!(
        matches!(spherical_overlay(&[&full,&empty],OverlayOp::Union,false,&context()).unwrap(), Shape::Polygon(polygon) if polygon.is_full())
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn coverage_union_uses_spherical_regions_including_full_and_empty() {
    let full = Shape::Polygon(Polygon::full());
    assert_eq!(
        crate::geometry::coverage_union_topo::<Shape>(&[], &context()).unwrap(),
        Shape::empty_polygon(),
    );
    assert_eq!(
        crate::geometry::coverage_union_topo(std::slice::from_ref(&full), &context()).unwrap(),
        full,
    );
    let left = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Left);
    let right = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Right);
    assert_eq!(
        crate::geometry::coverage_union_topo(&[left, right], &context()).unwrap(),
        full,
    );
    let error = crate::geometry::coverage_union_topo(&[&full, &full], &context()).unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::InvalidCoverage {
            operation: "coverage_union_all",
        })
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_spherical_interface_is_valid_between_rows_but_not_multipolygon_members() {
    let a = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Left);
    let b = surface("POLYGON((90 0,180 0,0 90,90 0))", SurfaceSide::Left);
    assert!(
        SphericalCoverage::build(&[&a, &b], context().domain())
            .unwrap()
            .is_valid()
    );
    let (Shape::Polygon(a), Shape::Polygon(b)) = (a, b) else {
        panic!("polygon fixtures")
    };
    let multipart =
        Shape::MultiPolygon(crate::geometry::MultiPolygon::from_dense(vec![a, b]).unwrap());
    assert_eq!(
        spherical_validity(&multipart, GeographicFrame::crs84())
            .unwrap()
            .unwrap()
            .code,
        "overlapping_polygons",
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_ring_contact_cycles_distinguish_connected_polygon_interiors() {
    use crate::geographic::{NormalArc, NormalAxisPosition, source_triangle_orientation};

    let polygon = |wkt| {
        let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
            panic!("polygon fixture")
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
            polygon
                .holes()
                .map(|hole| SurfaceRing::new(hole.clone(), SurfaceSide::Right))
                .collect(),
        ))
    };
    let one_touch = polygon("POLYGON((0 0,40 0,40 40,0 40,0 0),(0 10,10 5,10 20,0 10))");
    let two_touches = polygon("POLYGON((0 0,40 0,40 40,0 40,0 0),(0 10,10 0,20 20,0 10))");
    let frame = GeographicFrame::crs84();
    assert!(matches!(
        NormalArc::axis_position(
            frame,
            [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(0.0, 40.0)],
            Point::new_raw_xy(0.0, 10.0),
        )
        .unwrap(),
        NormalAxisPosition::Parameter(_)
    ));
    assert_eq!(
        source_triangle_orientation(frame, [
            Point::new_raw_xy(0.0, 10.0),
            Point::new_raw_xy(10.0, 5.0),
            Point::new_raw_xy(10.0, 20.0),
        ])
        .unwrap(),
        ExactSign::Positive
    );
    let issue = spherical_validity(&one_touch, GeographicFrame::crs84()).unwrap();
    assert!(
        issue.is_none(),
        "a single boundary contact leaves connected interior: {issue:?}"
    );
    assert_eq!(
        spherical_validity(&two_touches, GeographicFrame::crs84())
            .unwrap()
            .unwrap()
            .code,
        "disconnected_interior",
    );
    assert!(
        SphericalCoverage::build(&[one_touch], context().domain())
            .unwrap()
            .is_valid()
    );
    assert!(
        !SphericalCoverage::build(&[two_touches], context().domain())
            .unwrap()
            .is_valid()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn consecutive_duplicate_records_do_not_create_spherical_self_contacts() {
    let polygon = surface("POLYGON((0 0,90 0,90 0,0 90,0 0))", SurfaceSide::Left);
    assert!(
        spherical_validity(&polygon, GeographicFrame::crs84())
            .unwrap()
            .is_none()
    );
    let line = crate::io::parse_wkt("LINESTRING(0 0,45 0,45 0,90 0)").unwrap();
    assert!(spherical_simple(&line, GeographicFrame::crs84()).unwrap());
}

#[rstest::rstest]
#[case::sequenced_join("POLYGON((-45 10,45 10,0 9,0 11,-45 10))", 0, 0.0, false)]
#[case::proper_crossing("POLYGON((-45 10,45 10,0 9,0 15,-45 10))", 1, 0.0, false)]
#[case::near_seam_below(
    "POLYGON((-45 10,44.99999999999999 10,0 9,0 11,-45 10))",
    0,
    0.0,
    false
)]
#[case::near_seam_above(
    "POLYGON((-45 10,45.00000000000001 10,0 9,0 11,-45 10))",
    0,
    0.0,
    false
)]
#[case::reversed_join("POLYGON((-45 10,0 11,0 9,45 10,-45 10))", 0, 0.0, true)]
#[case::reversed_crossing("POLYGON((-45 10,0 15,0 9,45 10,-45 10))", 1, 0.0, true)]
#[case::rotated_join("POLYGON((45 10,135 10,90 9,90 11,45 10))", 0, 90.0, false)]
#[case::rotated_crossing("POLYGON((45 10,135 10,90 9,90 15,45 10))", 1, 90.0, false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_source_contacts_distinguish_cube_seam_joins_from_crossings(
    #[case] wkt: &str,
    #[case] expected_contacts: usize,
    #[case] contact_longitude: f64,
    #[case] small_on_left: bool,
    #[values(SurfaceSide::Left, SurfaceSide::Right)] side: SurfaceSide,
) {
    let shape = surface(wkt, side);
    let frame = GeographicFrame::crs84();
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            [&shape].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let contacts = validity::spherical_self_intersections(&shape, frame).unwrap();
    for atom in cells.atoms.atoms() {
        if matches!(atom.geometry, atoms::AtomGeometry::Span(_)) {
            let mut sources = Vec::new();
            for &occurrence in cells.atoms.occurrences(atom) {
                for &fragment in cells.graph.occurrence_fragment_ids(occurrence) {
                    if let graph::SourceFragment::Edge { source, .. } =
                        cells.graph.input_fragment(fragment)
                    {
                        sources.push(source);
                    }
                }
            }
            sources.sort_unstable();
            sources.dedup();
            assert_eq!(
                sources.len(),
                1,
                "the constructed source has no common span, including at adjacent seam endpoints: {sources:?}"
            );
        }
    }
    let row_validity = cells
        .polygonal_row_validity()
        .unwrap()
        .iter()
        .map(|row| row.is_valid())
        .collect::<Vec<_>>();
    let valid = expected_contacts == 0;
    // At longitude0, the first great-circle arc has latitude
    // atan(tan(10deg)/cos(45deg)), strictly between11deg and15deg. Thus only
    // the second fixture has a genuine nonadjacent source crossing.
    assert_eq!(
        (
            cells.graph.native.ring_validity(),
            row_validity.as_slice(),
            contacts.len()
        ),
        (&[u8::from(valid)][..], &[valid][..], expected_contacts),
        "side={side:?}, source={wkt}, contacts={contacts:?}"
    );
    if let Some(contact) = contacts.first() {
        assert!(
            (contact.x - contact_longitude).abs() < 1.0e-12,
            "{contact:?}"
        );
        assert!(contact.y > 11.0 && contact.y < 15.0, "{contact:?}");
    }
    if valid {
        let rows = cells.row_support(false).unwrap();
        let mut query = cells.selected_area_query(&rows).unwrap();
        let small_selected = small_on_left == matches!(side, SurfaceSide::Left);
        // The small source region is below the first arc's 14-degree summit
        // and above the 11-degree terminal vertex; 20 degrees is outside.
        for (latitude, expected) in [(12.0, small_selected), (20.0, !small_selected)] {
            let coordinates = frame
                .spherical_direction(Point::new_raw_xy(contact_longitude, latitude))
                .unwrap();
            assert_eq!(
                // SAFETY: the source frame admitted this finite approximately unit ray.
                unsafe { query.covers_point(gometry_spherical_sys::Ray { coordinates }) }.unwrap(),
                expected,
                "side={side:?}, source={wkt}, latitude={latitude}"
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn independently_stored_close_seam_points_keep_their_actual_sites_and_original_fields() {
    let shape = crate::io::parse_wkt("MULTIPOINT ZM((45 10 7 101),(45 10.000000000000002 23 307))")
        .unwrap();
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&shape].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap(),
    )
    .unwrap();
    let first = cells.graph.original_point_endpoint(0).unwrap();
    let second = cells.graph.original_point_endpoint(1).unwrap();
    assert_ne!(
        first, second,
        "independent authored sites are not computational cuts"
    );
    assert_eq!(cells.node(first).0, [45.0, 10.0]);
    assert_eq!(cells.node(second).0, [45.0, 10.000_000_000_000_002]);
    let output = cells
        .emit(
            &CellSelection {
                faces: vec![false; cells.world.face_count()],
                spans: vec![false; cells.world.span_atoms().len()],
                nodes: vec![true; cells.graph.native.sites().len()],
            },
            CoordinateAxes::XYZM,
            None,
            &context(),
        )
        .unwrap();
    let mut points = Vec::new();
    output.for_each_point(|point| points.push((point.x, point.y, point.z(), point.m())));
    points.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    assert_eq!(points, [
        (45.0, 10.0, Some(7.0), Some(101.0)),
        (45.0, 10.000_000_000_000_002, Some(23.0), Some(307.0)),
    ]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn a_valid_170_degree_source_crosses_charts_without_added_semantic_vertices_or_fields() {
    let shape = crate::io::parse_wkt("LINESTRING ZM(-85 0 4 11,85 0 10 29)").unwrap();
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            [&shape].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap(),
    )
    .unwrap();
    let endpoints = cells.graph.original_edge_endpoints(0).unwrap();
    assert_ne!(endpoints[0], endpoints[1]);
    assert!(
        cells.graph.native.edges().iter().all(|edge| {
            edge.endpoints == endpoints || edge.endpoints == [endpoints[1], endpoints[0]]
        }),
        "chart cuts cannot become semantic input waypoints"
    );
    let output = cells
        .emit(
            &CellSelection {
                faces: vec![false; cells.world.face_count()],
                spans: cells.source_spans(),
                nodes: vec![false; cells.graph.native.sites().len()],
            },
            CoordinateAxes::XYZM,
            None,
            &context(),
        )
        .unwrap();
    let mut points = Vec::new();
    output.for_each_point(|point| points.push((point.x, point.y, point.z(), point.m())));
    points.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(points, [
        (-85.0, 0.0, Some(4.0), Some(11.0)),
        (85.0, 0.0, Some(10.0), Some(29.0))
    ]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn empty_boolean_results_keep_the_operations_declared_dimension() {
    let line = crate::io::parse_wkt("LINESTRING(0 0,10 0)").unwrap();
    assert_eq!(
        spherical_overlay(&[&line, &line], OverlayOp::Difference, false, &context()).unwrap(),
        Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY)
    );
    let point = Shape::Point(Point::new_raw_xy(1.0, 2.0));
    assert_eq!(
        spherical_overlay(
            &[&point, &point],
            OverlayOp::SymmetricDifference,
            false,
            &context()
        )
        .unwrap(),
        Shape::typed_empty(GeometryKind::Point, CoordinateAxes::XY)
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_overlay_preserves_distinct_component_fields() {
    let xyz = crate::io::parse_wkt("LINESTRING Z (0 0 3, 10 0 3)").unwrap();
    let xym = crate::io::parse_wkt("LINESTRING M (0 10 6, 10 10 6)").unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    for strictness in [
        crate::geometry::Strictness::Lenient,
        crate::geometry::Strictness::Strict,
    ] {
        let result = crate::geometry::overlay_all_with_metric(
            &[&xyz, &xym],
            context.domain(),
            OverlayOp::Union,
            strictness,
            &access,
        )
        .unwrap();
        assert!(
            result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z() == Some(3.0) && p.m().is_none())
        );
        assert!(result.any_point(|p| same_coordinate(p.x, 0.0)
            && same_coordinate(p.y, 10.0)
            && p.z().is_none()
            && p.m() == Some(6.0)));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_overlay_requires_unavailable_original_polygon_field() {
    let outer = surface(
        "POLYGON Z ((-20 -20 7, 20 -20 7, 20 20 7, -20 20 7, -20 -20 7))",
        SurfaceSide::Left,
    );
    let inner = surface(
        "POLYGON ((-3 -3, 3 -3, 3 3, -3 3, -3 -3))",
        SurfaceSide::Left,
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let lenient =
        spherical_overlay(&[&outer, &inner], OverlayOp::Intersection, false, &context).unwrap();
    assert!(!lenient.is_empty());
    assert!(!lenient.has_z());
    assert!(matches!(
        spherical_overlay(&[&outer, &inner], OverlayOp::Intersection, true, &context)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::OrdinateDropped(_))
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_overlay_drops_conflicting_m_without_losing_z() {
    let first = crate::io::parse_wkt("POINT ZM (0 0 7 10)").unwrap();
    let second = crate::io::parse_wkt("POINT ZM (0 0 7 100)").unwrap();
    let result =
        spherical_overlay(&[&first, &second], OverlayOp::Union, false, &context()).unwrap();
    assert!(result.any_point(|p| p.z() == Some(7.0) && p.m().is_none()));
    assert!(matches!(
        spherical_overlay(&[&first, &second], OverlayOp::Union, true, &context())
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::OrdinateDropped(_))
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_difference_separates_demands_from_incident_donors() {
    let line = crate::io::parse_wkt("LINESTRING M (0 0 10, 20 0 10)").unwrap();
    let keep = crate::io::parse_wkt("POINT Z (0 20 7)").unwrap();
    let left = Shape::geometry_collection(vec![line, keep]).unwrap();
    let cut = crate::io::parse_wkt("POINT Z (10 0 99)").unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let result = spherical_overlay(&[&left, &cut], OverlayOp::Difference, true, &context).unwrap();
    assert!(
        result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z().is_none() && p.m() == Some(10.0))
    );
    assert!(result.any_point(|p| same_coordinate(p.x, 0.0)
        && same_coordinate(p.y, 20.0)
        && p.z() == Some(7.0)
        && p.m().is_none()));
    let measured = crate::io::parse_wkt("LINESTRING Z (0 0 7, 20 0 7)").unwrap();
    let donated =
        spherical_overlay(&[&measured, &cut], OverlayOp::Difference, true, &context).unwrap();
    assert!(
        donated.any_point(|p| same_coordinate(p.x, 10.0)
            && same_coordinate(p.y, 0.0)
            && p.z() == Some(53.0)),
        "{donated:?}"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_touching_polygon_does_not_widen_other_component() {
    let xy = surface("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", SurfaceSide::Left);
    let xyz = surface(
        "POLYGON Z ((10 10 9, 20 10 9, 20 20 9, 10 20 9, 10 10 9))",
        SurfaceSide::Left,
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let result = spherical_overlay(&[&xy, &xyz], OverlayOp::Union, true, &context).unwrap();
    assert!(result.any_point(|p| p.x == 0.0 && p.y == 0.0 && p.z().is_none()));
    assert!(result.any_point(|p| same_coordinate(p.x, 20.0)
        && same_coordinate(p.y, 20.0)
        && p.z() == Some(9.0)));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_cancelled_spur_does_not_request_z_on_residual_line() {
    let polygon = surface(
        "POLYGON Z ((0 0 7, 10 0 7, 15 0 7, 10 0 7, 10 10 7, 0 10 7, 0 0 7))",
        SurfaceSide::Left,
    );
    let line = crate::io::parse_wkt("LINESTRING (10 0, 20 0)").unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let result = spherical_overlay(&[&polygon, &line], OverlayOp::Union, true, &context).unwrap();
    assert!(
        result.any_point(|p| same_coordinate(p.x, 20.0)
            && same_coordinate(p.y, 0.0)
            && p.z().is_none())
    );
    assert!(result.any_point(|p| same_coordinate(p.x, 0.0)
        && same_coordinate(p.y, 10.0)
        && p.z() == Some(7.0)));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn scalar_broadcast_predicates_use_spherical_curves_and_keep_missing_rows() {
    use crate::geometry::storage::ShapeRow;

    let line = crate::io::parse_wkt("LINESTRING(-45 45,45 45)").unwrap();
    let point = Shape::Point(Point::new_raw_xy(0.0, 45.0));
    let plan = crate::geometry::PreparedPlan::transient(&line);
    let cache = crate::geometry::FrameDependentCaches::default();
    let result = engine::scalar_vs_shapes(
        &engine::Predicate::Intersects.spec(),
        &plan,
        [(0, Some(ShapeRow::Shape(&point))), (1, None)].into_iter(),
        true,
        None,
        |_| Ok(context().domain()),
        &cache,
    )
    .unwrap();
    // The equal-latitude chart segment contains (0,45); the minor great-circle
    // arc bows north of it. A Chart/Planar body would incorrectly return true.
    assert_eq!(result, [false, false]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn complementary_octants_close_shared_edges_and_publish_full_union() {
    let left = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Left);
    let right = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Right);
    let union = spherical_overlay(&[&left, &right], OverlayOp::Union, false, &context()).unwrap();
    assert!(matches!(union, Shape::Polygon(polygon) if polygon.is_full()));
    let common =
        spherical_overlay(&[&left, &right], OverlayOp::Intersection, false, &context()).unwrap();
    assert!(matches!(
        common,
        Shape::LineString(_) | Shape::MultiLineString(_)
    ));
    assert!(
        spherical_relate(&left, &right, GeographicFrame::crs84())
            .unwrap()
            .is_touches()
    );
    let difference = spherical_overlay(
        &[&Shape::Polygon(Polygon::full()), &left],
        OverlayOp::Difference,
        false,
        &context(),
    )
    .unwrap();
    assert!(
        spherical_relate(&difference, &right, GeographicFrame::crs84())
            .unwrap()
            .is_equal_topo()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn ordinary_shared_edge_and_point_intersections_keep_their_natural_dimension() {
    let origin = surface("POLYGON((0 0,10 0,0 10,0 0))", SurfaceSide::Left);
    let below = surface("POLYGON((0 0,0 -10,10 0,0 0))", SurfaceSide::Left);
    let west = surface("POLYGON((0 0,-10 0,0 -10,0 0))", SurfaceSide::Left);
    let edge = spherical_overlay(
        &[&origin, &below],
        OverlayOp::Intersection,
        false,
        &context(),
    )
    .unwrap();
    assert!(matches!(edge, Shape::LineString(_)));
    let point = spherical_overlay(
        &[&origin, &west],
        OverlayOp::Intersection,
        false,
        &context(),
    )
    .unwrap();
    assert!(matches!(point, Shape::Point(point) if point.x == 0.0 && point.y == 0.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shell_and_opposite_hole_sides_are_composed_before_row_union() {
    let polygon = surface(
        "POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,5 10,10 10,10 5,5 5))",
        SurfaceSide::Left,
    );
    let frame = GeographicFrame::crs84();
    for (point, occupied) in [
        (Point::new_raw_xy(2.0, 2.0), true),
        (Point::new_raw_xy(7.0, 7.0), false),
        (Point::new_raw_xy(30.0, 30.0), false),
    ] {
        assert_eq!(
            spherical_relate(&polygon, &Shape::Point(point), frame)
                .unwrap()
                .is_intersects(),
            occupied
        );
    }
    let repaired = spherical_overlay(&[&polygon], OverlayOp::Union, false, &context()).unwrap();
    assert!(
        spherical_relate(&polygon, &repaired, frame)
            .unwrap()
            .is_equal_topo()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_original_edge_retains_both_records_before_ordinate_resolution() {
    let line = crate::io::parse_wkt("LINESTRING ZM(11 13 0 10,11 13 100 100)").unwrap();
    let result = spherical_overlay(&[&line], OverlayOp::Union, false, &context()).unwrap();
    let Shape::Point(point) = result else {
        panic!("collapsed line retains point support")
    };
    assert_eq!((point.z(), point.m()), (Some(50.0), None));
    let reverse = crate::io::parse_wkt("LINESTRING ZM(11 13 100 100,11 13 0 10)").unwrap();
    let reversed = spherical_overlay(&[&reverse], OverlayOp::Union, false, &context()).unwrap();
    assert_eq!(
        reversed,
        Shape::Point(Point::new_raw_axes(
            11.0,
            13.0,
            ZOrdinate(Some(50.0)),
            MOrdinate(None)
        ))
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn canonical_face_scores_measure_the_selected_surface_and_cancel_internal_cuts() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let octant = surface("POLYGON((0 0,90 0,0 90,0 0))", SurfaceSide::Left);
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context().domain(),
            std::iter::once(&octant),
            CoordinateAxes::XY,
        )
        .unwrap(),
    )
    .unwrap();
    let support = cells.row_support(false).unwrap();
    let selected = (0..support.faces.len())
        .map(|face| support.face(0, face as u32))
        .collect::<Vec<_>>();
    approx::assert_abs_diff_eq!(
        cells.selected_area(&selected, &metric).unwrap(),
        std::f64::consts::FRAC_PI_2,
        epsilon = 2e-14
    );
    let complement = selected
        .iter()
        .map(|&selected| !selected)
        .collect::<Vec<_>>();
    approx::assert_abs_diff_eq!(
        cells.selected_area(&complement, &metric).unwrap(),
        3.5 * std::f64::consts::PI,
        epsilon = 2e-13
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn boundary_scores_close_south_chart_and_antimeridian_gauge_intervals() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    for (wkt, expected) in [
        ("POLYGON((0 0,0 -90,90 0,0 0))", std::f64::consts::FRAC_PI_2),
        ("POLYGON((0 90,0 0,0 -90,90 0,0 90))", std::f64::consts::PI),
        (
            "POLYGON((170 90,170 0,170 -90,190 0,170 90))",
            2.0 * std::f64::consts::PI / 9.0,
        ),
    ] {
        let shape = surface(wkt, SurfaceSide::Left);
        let frame = GeographicFrame::crs84();
        let area = spherical_shape_area(&metric, &shape, frame).unwrap();
        let complement =
            spherical_shape_area(&metric, &surface(wkt, SurfaceSide::Right), frame).unwrap();
        approx::assert_abs_diff_eq!(area, expected, epsilon = 2e-13);
        approx::assert_abs_diff_eq!(
            area + complement,
            4.0 * std::f64::consts::PI,
            epsilon = 2e-13
        );
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn a_small_region_crossing_the_south_gauge_cut_keeps_its_area() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let shape = surface(
        "POLYGON((-0.00001 -45.00001,0.00001 -45.00001,0.00001 -44.99999,-0.00001 -44.99999,-0.00001 -45.00001))",
        SurfaceSide::Left,
    );
    let area = spherical_shape_area(&metric, &shape, GeographicFrame::crs84()).unwrap();
    // Great-circle top and bottom edges bound a spherical trapezoid. Subtract
    // their north-pole triangles analytically; this is not a chart rectangle.
    let half_width = 0.00001_f64.to_radians().tan();
    let expected = 2.0
        * ((half_width * (-44.99999_f64).to_radians().sin()).atan()
            - (half_width * (-45.00001_f64).to_radians().sin()).atan());
    approx::assert_abs_diff_eq!(area, expected, epsilon = 1e-20);
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn selected_hemisphere_score_and_key_ignore_equatorial_subdivision() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let score = |wkt| {
        let shape = surface(wkt, SurfaceSide::Left);
        let cells = cells::SphericalCells::build(
            SourceCatalog::collect(
                context().domain(),
                std::iter::once(&shape),
                CoordinateAxes::XY,
            )
            .unwrap(),
        )
        .unwrap();
        let support = cells.row_support(false).unwrap();
        let selected = (0..support.faces.len())
            .map(|face| support.face(0, face as u32))
            .collect::<Vec<_>>();
        (
            cells.selected_area(&selected, &metric).unwrap(),
            cells.selection_key(&selected).unwrap(),
        )
    };
    let (area, key) = score("POLYGON((0 0,120 0,240 0,0 0))");
    let (subdivided_area, subdivided_key) = score("POLYGON((0 0,60 0,120 0,240 0,0 0))");
    approx::assert_abs_diff_eq!(area, 2.0 * std::f64::consts::PI, epsilon = 2e-13);
    assert_eq!(area.to_bits(), subdivided_area.to_bits());
    assert_eq!(key, subdivided_key);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute spherical and CRS construction")]
fn original_hemisphere_score_and_key_ignore_equatorial_subdivision() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let shapes = [
        surface("POLYGON((0 0,120 0,240 0,0 0))", SurfaceSide::Left),
        surface("POLYGON((0 0,60 0,120 0,240 0,0 0))", SurfaceSide::Left),
    ];
    let originals = shapes.each_ref().map(|shape| {
        cells::OriginalCells::build(
            SourceCatalog::collect(context().domain(), [shape].into_iter(), CoordinateAxes::XY)
                .unwrap(),
        )
        .unwrap()
    });
    let scores = originals
        .each_ref()
        .map(|original| scores::RegionScores::original(original).unwrap());
    let rows = originals.each_ref().map(|original| {
        original
            .support_cells()
            .original_composition(false)
            .unwrap()
            .rows
    });
    let keys = [0, 1].map(|index| {
        scores[index]
            .key(rows[index].boundary_spans(0), |face| {
                rows[index].face(0, face)
            })
            .unwrap()
    });
    for index in [0, 1] {
        let area = scores[index]
            .area(
                rows[index].boundary_spans(0),
                |face| rows[index].face(0, face),
                &metric,
            )
            .unwrap();
        approx::assert_abs_diff_eq!(area, 2.0 * std::f64::consts::PI, epsilon = 2e-13);
    }
    assert_eq!(
        scores[0].compare_keys(&keys[0], &keys[1]).unwrap(),
        std::cmp::Ordering::Equal
    );
    let opposite = scores[0]
        .key(rows[0].boundary_spans(0), |face| !rows[0].face(0, face))
        .unwrap();
    assert_ne!(
        scores[0].compare_keys(&keys[0], &opposite).unwrap(),
        std::cmp::Ordering::Equal
    );
    let empty = scores[0].key(&[], |_| false).unwrap();
    let full = scores[0].key(&[], |_| true).unwrap();
    assert_eq!(
        scores[0].compare_keys(&empty, &full).unwrap(),
        std::cmp::Ordering::Less
    );
    assert_eq!(scores[0].area(&[], |_| false, &metric).unwrap(), 0.0);
    approx::assert_abs_diff_eq!(
        scores[0].area(&[], |_| true, &metric).unwrap(),
        4.0 * std::f64::consts::PI,
        epsilon = 2e-13
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn conditioned_arc_midpoint_keeps_its_retained_source_parameter_after_encoding() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let line = crate::io::parse_wkt(
        "LINESTRING Z(11.25 31.125 0,191.24999999999997 -31.124999999999996 9007199254740992)",
    )
    .unwrap();
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            context.domain(),
            std::iter::once(&line),
            CoordinateAxes::XYZ,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(cells.graph.input_fragments().len(), 2);
    let midpoint = cells.graph.native.input_endpoints()[0].endpoints[1];
    assert_eq!(
        midpoint,
        cells.graph.native.input_endpoints()[1].endpoints[0]
    );
    let location = cells.graph.native.sites()[midpoint as usize].coordinates;
    let output = cells
        .emit(
            &CellSelection {
                faces: vec![false; cells.world.face_count()],
                spans: cells.source_spans(),
                nodes: vec![false; cells.graph.native.sites().len()],
            },
            CoordinateAxes::XYZ,
            None,
            &context,
        )
        .unwrap();
    let mut found = false;
    output.for_each_component(&mut |component| {
        if let crate::geometry::Component::LineString(line) = component {
            for point in line {
                let [x, y] = location;
                if same_coordinate(point.x, x) && same_coordinate(point.y, y) {
                    found = true;
                    assert_eq!(point.z(), Some(4_503_599_627_370_496.0));
                }
            }
        }
    });
    assert!(
        found,
        "noded linework keeps the conditioned source midpoint image"
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn polygonization_selects_a_physical_exterior_and_area_assembly_keeps_nested_holes() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let loop_shape = crate::io::parse_wkt("LINESTRING(0 0,5 0,5 5,0 5,0 0)").unwrap();
    let ordinary = spherical_polygonize(&[&loop_shape], false, false, None, &context).unwrap();
    assert_eq!(ordinary.polygons.len(), 1);
    let all = spherical_polygonize(&[&loop_shape], false, true, None, &context).unwrap();
    assert_eq!(all.polygons.len(), 2);
    assert!(
        matches!(spherical_overlay(&all.polygons,OverlayOp::Union,false,&context).unwrap(),Shape::Polygon(polygon) if polygon.is_full())
    );
    let nested = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING(0 0,5 0,5 5,0 5,0 0),LINESTRING(1 1,2 1,2 2,1 2,1 1))",
    )
    .unwrap();
    let built = spherical_polygonize(&[&nested], true, false, None, &context).unwrap();
    assert_eq!(built.polygons.len(), 1);
    assert!(
        !spherical_relate(
            &built.polygons[0],
            &Shape::Point(Point::new_raw_xy(1.5, 1.5)),
            GeographicFrame::crs84()
        )
        .unwrap()
        .is_intersects()
    );
    assert!(
        spherical_relate(
            &built.polygons[0],
            &Shape::Point(Point::new_raw_xy(3.0, 3.0)),
            GeographicFrame::crs84()
        )
        .unwrap()
        .is_intersects()
    );
    let large = spherical_polygonize(
        &[&loop_shape],
        true,
        false,
        Some(Point::new_raw_xy(2.5, 2.5)),
        &context,
    )
    .unwrap();
    assert_eq!(large.polygons.len(), 1);
    assert!(
        spherical_relate(
            &large.polygons[0],
            &Shape::Point(Point::new_raw_xy(100.0, 0.0)),
            GeographicFrame::crs84()
        )
        .unwrap()
        .is_intersects()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn open_linework_does_not_polygonize_to_full_and_dangles_keep_source_rows() {
    let line = crate::io::parse_wkt("LINESTRING(0 0,5 0)").unwrap();
    let result = spherical_polygonize(&[&line], false, true, None, &context()).unwrap();
    assert!(result.polygons.is_empty());
    assert_eq!(result.dangles.len(), 1);
    assert_eq!(result.dangles[0].len(), 1);
    assert!(result.cuts[0].is_empty());
    let full = spherical_polygonize(
        &[Shape::Polygon(Polygon::full())],
        false,
        true,
        None,
        &context(),
    )
    .unwrap();
    assert!(full.polygons.is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute spherical construction")]
fn polygonization_locates_an_outside_query_without_encoded_line_contact() {
    let loop_shape = crate::io::parse_wkt("LINESTRING(0 0,90 0,0 90,0 0)").unwrap();
    let outside = Point::new_raw_xy(45.0, -1e-322);
    let frame = GeographicFrame::crs84();
    assert_eq!(
        publication::site(frame, outside).unwrap().ray,
        publication::site(frame, Point::new_raw_xy(45.0, 0.0))
            .unwrap()
            .ray,
        "the numerical image lies on the equator but the query does not"
    );
    for build_area in [false, true] {
        let result =
            spherical_polygonize(&[&loop_shape], build_area, false, Some(outside), &context())
                .unwrap();
        assert_eq!(result.polygons.len(), 1);
        for (point, inside) in [
            (Point::new_raw_xy(10.0, 10.0), true),
            (Point::new_raw_xy(-45.0, 0.0), false),
        ] {
            assert_eq!(
                spherical_relate(&result.polygons[0], &Shape::Point(point), frame)
                    .unwrap()
                    .is_intersects(),
                inside
            );
        }
        assert!(
            spherical_polygonize(
                &[&loop_shape],
                build_area,
                false,
                Some(Point::new_raw_xy(45.0, 0.0)),
                &context(),
            )
            .is_err(),
            "a true original carrier contact is not an outside reference"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute spherical and CRS construction")]
fn polygonization_breaks_hemisphere_area_ties_geometrically() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    for wkt in [
        "LINESTRING(0 0,120 0,240 0,0 0)",
        "LINESTRING(0 0,60 0,120 0,240 0,0 0)",
        "LINESTRING(240 0,120 0,0 0,240 0)",
    ] {
        let line = crate::io::parse_wkt(wkt).unwrap();
        let result = spherical_polygonize(&[line], false, false, None, &context).unwrap();
        assert_eq!(result.polygons.len(), 1);
        for (latitude, inside) in [(30.0, true), (-30.0, false)] {
            assert_eq!(
                spherical_relate(
                    &result.polygons[0],
                    &Shape::Point(Point::new_raw_xy(30.0, latitude)),
                    GeographicFrame::crs84(),
                )
                .unwrap()
                .is_intersects(),
                inside,
                "{wkt}"
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute spherical and CRS construction")]
fn polygonization_diagnostics_keep_independent_fields_scoped_to_each_row() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let rows = [
        crate::io::parse_wkt("LINESTRING Z(0 0 10,5 0 10)").unwrap(),
        crate::io::parse_wkt("LINESTRING ZM(0 0 20 30,5 0 20 30)").unwrap(),
    ];
    let output = spherical_polygonize(&rows, false, true, None, &context).unwrap();
    assert!(output.polygons.is_empty());
    for (row, (z, m)) in [(10.0, None), (20.0, Some(30.0))].into_iter().enumerate() {
        assert_eq!(output.dangles[row].len(), 1);
        assert!(output.cuts[row].is_empty());
        let mut count = 0;
        output.dangles[row][0].for_each_point(|point| {
            assert_eq!((point.z(), point.m()), (Some(z), m));
            count += 1;
        });
        assert_eq!(count, 2);
    }
}

#[rstest::rstest]
#[case::structure(crate::geometry::RepairMethod::Structure)]
#[case::linework(crate::geometry::RepairMethod::Linework)]
#[cfg_attr(miri, ignore = "Miri cannot execute spherical and CRS construction")]
fn spherical_repair_scores_original_lobes_and_resolves_fields_independently(
    #[case] method: crate::geometry::RepairMethod,
) {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let source = surface(
        "POLYGON ZM((0 0 7 0,10 10 7 0,0 10 7 100,10 0 7 100,0 0 7 0))",
        SurfaceSide::Left,
    );
    let output = validity::spherical_repair(&source, method, &context).unwrap();
    for (point, inside) in [
        (Point::new_raw_xy(5.0, 2.0), true),
        (Point::new_raw_xy(5.0, 8.0), true),
        (Point::new_raw_xy(2.0, 5.0), false),
        (Point::new_raw_xy(100.0, 0.0), false),
    ] {
        assert_eq!(
            spherical_relate(&output, &Shape::Point(point), GeographicFrame::crs84())
                .unwrap()
                .is_intersects(),
            inside
        );
    }
    let mut crossing = false;
    output.for_each_point(|point| {
        assert_eq!(point.z(), Some(7.0));
        if point.x > 4.0 && point.x < 6.0 && point.y > 4.0 && point.y < 6.0 {
            crossing = true;
            assert_eq!(point.m(), None, "the two original M roots disagree");
        }
    });
    assert!(crossing, "both repaired lobes retain their true crossing");
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn boundary_free_duplicate_coverage_is_invalid_and_cleans_by_source_row() {
    let rows = [
        Shape::Polygon(Polygon::full()),
        Shape::Polygon(Polygon::full()),
    ];
    let analysis = SphericalCoverage::build(&rows, context().domain()).unwrap();
    assert!(!analysis.is_valid());
    assert!(
        analysis
            .invalid_edges(&context())
            .unwrap()
            .iter()
            .all(Shape::is_empty)
    );
    let cleaned = analysis
        .clean(
            crate::geometry::CoverageOverlapRule::LongestBorder,
            0.0,
            &|| panic!("boundary-free ownership does not measure"),
            &context(),
        )
        .unwrap();
    assert!(matches!(&cleaned[0],Shape::Polygon(polygon) if polygon.is_full()));
    assert!(cleaned[1].is_empty());
    let empty = SphericalCoverage::build::<Shape>(&[], context().domain()).unwrap();
    assert!(empty.is_valid());
    assert!(
        crate::geometry::coverage_union_topo::<Shape>(&[], &context())
            .unwrap()
            .is_empty()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn disjoint_attributed_coverage_preserves_every_recipient_and_source_record() {
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
    )
    .unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(context().domain(), Some(&access));
    let rows = (0..64).map(|row| {
        let x = -160 + (row % 16) * 20;
        let y = -60 + (row / 16) * 30;
        let z = row + 1;
        let m = row + 101;
        surface(&format!(
            "POLYGON ZM(({x} {y} {z} {m},{} {y} {z} {m},{} {} {z} {m},{x} {} {z} {m},{x} {y} {z} {m}))",
            x + 5, x + 5, y + 5, y + 5,
        ), SurfaceSide::Left)
    }).collect::<Vec<_>>();
    let coverage = SphericalCoverage::build(&rows, context.domain()).unwrap();
    assert!(coverage.is_valid());
    let cleaned = coverage
        .clean(
            crate::geometry::CoverageOverlapRule::MinIndex,
            0.0,
            &|| panic!("disjoint min-index ownership does not measure"),
            &context,
        )
        .unwrap();
    assert_eq!(cleaned.len(), rows.len());
    for (row, shape) in cleaned.iter().enumerate() {
        let Shape::Polygon(polygon) = shape else {
            panic!("disjoint row remains one polygon")
        };
        assert!(!polygon.is_full());
        assert_eq!(polygon.rings().len(), 1);
        for point in polygon.rings().flat_map(|ring| ring.iter()) {
            assert_eq!(point.z(), Some(f64::from(u32::try_from(row + 1).unwrap())));
            assert_eq!(
                point.m(),
                Some(f64::from(u32::try_from(row + 101).unwrap()))
            );
        }
    }
}
#[test]
fn spherical_relate_distinguishes_encoded_point_aliases_from_physical_aliases() {
    let frame = GeographicFrame::crs84();
    let line = crate::io::parse_wkt("LINESTRING(37 0,37 60)").unwrap();
    let on = crate::io::parse_wkt("POINT(37 30)").unwrap();
    let off = crate::io::parse_wkt("POINT(37.00000000000001 30)").unwrap();
    assert_eq!(spherical_relate(&line, &on, frame).unwrap().0[0], b'0');
    assert_eq!(spherical_relate(&line, &off, frame).unwrap().0[0], b'F');
    let zero = crate::io::parse_wkt("POINT(0 0)").unwrap();
    let near = crate::io::parse_wkt("POINT(1e-322 0)").unwrap();
    let turn = crate::io::parse_wkt("POINT(360 0)").unwrap();
    assert_eq!(spherical_relate(&zero, &near, frame).unwrap().0[0], b'F');
    assert_eq!(spherical_relate(&zero, &turn, frame).unwrap().0[0], b'0');
}

#[test]
fn spherical_overlay_selects_the_authored_meridian_before_publication() {
    let line = crate::io::parse_wkt("LINESTRING(37 0,37 60)").unwrap();
    for (text, selected) in [
        ("POINT(37 30)", true),
        ("POINT(37.00000000000001 30)", false),
    ] {
        let probe = crate::io::parse_wkt(text).unwrap();
        let output =
            spherical_overlay(&[&line, &probe], OverlayOp::Intersection, false, &context())
                .unwrap();
        if selected {
            let Shape::Point(point) = output else {
                panic!("the original meridian contains the authored point");
            };
            assert_eq!([point.x, point.y], [37.0, 30.0]);
        } else {
            assert!(output.is_empty());
        }
    }
}
