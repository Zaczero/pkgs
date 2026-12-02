use super::super::exact::SourceRowId;
use super::super::q::ExactGeographicTopology;
use super::analyze_geographic_coverage;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::Shape;
use crate::geometry::coverage::CoverageOverlapRule;
use crate::geometry::embedding_search::account::EvaluationBudget;
use crate::geometry::graph::coarsened_faces;
use crate::geometry::space::DirectedRegionAdmission;
use crate::geometry::types::SurfaceSide;
use crate::work::Unmetered;

/// Admit the specified source-side selections without changing ring traversal.
fn surface_polygon(shape: Shape, shell_side: SurfaceSide, hole_side: SurfaceSide) -> Shape {
    use crate::geometry::Polygon;
    use crate::geometry::types::SurfaceRing;

    let Shape::Polygon(polygon) = shape else {
        unreachable!("the fixture is polygonal");
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), shell_side),
        polygon
            .holes()
            .map(|ring| SurfaceRing::new(ring.clone(), hole_side))
            .collect(),
    ))
}

fn directed_rows(rows: &[Shape]) -> Vec<Shape> {
    DirectedRegionAdmission::default()
        .admit_shapes(rows, |_| true)
        .unwrap_or_else(|| rows.to_vec())
}

fn topology(rows: &[Shape]) -> ExactGeographicTopology {
    let frame = GeographicFrame::crs84();
    ExactGeographicTopology::from_views(
        frame,
        rows.iter().map(|shape| {
            ScalarGeographicView::try_new(frame, shape).expect("geographic fixture admits")
        }),
    )
    .expect("Q topology builds")
}

fn face_rows(topology: &ExactGeographicTopology) -> Vec<Vec<usize>> {
    let mut owners = Vec::new();
    let mut work = Unmetered;
    topology
        .q
        .support()
        .unwrap()
        .face_rows
        .for_each_face_occupants(&mut work, |face, rows, _work| {
            let actual: Vec<_> = rows.iter().map(|row| row.0 as usize).collect();
            for row in 0..topology.sources.row_count {
                assert_eq!(
                    rows.binary_search(&SourceRowId(u32::try_from(row).expect("test row ID fits")))
                        .is_ok(),
                    topology.q.support().unwrap().face_rows.contains(
                        face,
                        SourceRowId(u32::try_from(row).expect("test row ID fits")),
                    ),
                );
            }
            owners.push(actual);
            Ok(())
        })
        .expect("face occupancy sweep");
    owners.sort_unstable();
    owners
}

struct CleaningAssignments {
    owners: Vec<Option<usize>>,
    gap_assignments: Vec<bool>,
}

fn cleaning_assignments(
    rows: &[Shape],
    gap_width: f64,
    overlap_rule: CoverageOverlapRule,
) -> (Vec<Vec<usize>>, CleaningAssignments) {
    let frame = GeographicFrame::crs84();
    let analysis = analyze_geographic_coverage(rows, frame, "coverage_clean")
        .expect("geographic coverage admits");
    let face_rows = analysis.face_rows();
    let source_rows = rows.iter().collect::<Vec<_>>();
    let selected = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).expect("coverage metric"),
    )
    .expect("coverage geodesic");
    let assignments = crate::crs::with_ellipsoid_metric("OGC:CRS84", &source_rows, |metric| {
        let row_surface_areas = rows
            .iter()
            .map(|shape| crate::crs::chart_shape_area(metric, shape, frame))
            .collect::<crate::error::Result<Vec<_>>>()?;
        analysis.assign_cleaning_faces(
            Some(&row_surface_areas),
            gap_width.to_radians() * selected.geodesic.a,
            overlap_rule,
            Some(&selected),
            &mut Unmetered,
        )
    })
    .expect("coverage face labels");
    // Scoring concerns source regions, independent of transparent guard splits.
    // Assert that every native face in a region receives the same decision.
    let support = analysis.admitted_support().unwrap();
    let interfaces = support
        .spans
        .iter()
        .map(|span| support.sets.rows(span.boundary).next().is_some());
    let regions = coarsened_faces(analysis.admitted_drawing().unwrap(), interfaces);
    for (face, &region) in regions.iter().enumerate() {
        assert_eq!(face_rows[face], face_rows[region]);
        assert_eq!(assignments.owners[face], assignments.owners[region]);
    }
    let retained = regions
        .iter()
        .enumerate()
        .filter_map(|(face, &region)| (face == region).then_some(face))
        .collect::<Vec<_>>();
    (
        retained
            .iter()
            .map(|&face| face_rows[face].clone())
            .collect(),
        CleaningAssignments {
            owners: retained
                .iter()
                .map(|&face| assignments.owners[face])
                .collect(),
            gap_assignments: retained
                .iter()
                .map(|&face| face_rows[face].is_empty() && assignments.owners[face].is_some())
                .collect(),
        },
    )
}

#[test]
fn rejected_chart_rows_return_false_and_publish_only_genuine_diagnostics() {
    let rejected = crate::io::parse_wkt(
        "POLYGON((-180 40,-180 90,180 90,180 40,-160 40,-160 20,-180 20,-180 40))",
    )
    .unwrap();
    let Shape::Polygon(rejected) = rejected else {
        unreachable!()
    };
    let rejected = Shape::Polygon(rejected.into_directed_surface());
    let rows = [
        Shape::Polygon(crate::geometry::Polygon::full()),
        rejected.clone(),
        rejected,
        crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap(),
    ];
    let domain = crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84());
    assert!(!crate::geometry::coverage_is_valid_with_domain(&rows, domain, None).unwrap());
    let analysis =
        analyze_geographic_coverage(&rows, GeographicFrame::crs84(), "coverage_invalid_edges")
            .unwrap();
    assert!(!analysis.individually_valid());
    assert!(!analysis.is_valid());
    assert!(
        analysis
            .assign_cleaning_faces(
                None,
                0.0,
                CoverageOverlapRule::MinIndex,
                None,
                &mut Unmetered
            )
            .is_err()
    );
    let diagnostics = analysis.invalid_source_shapes(&mut Unmetered).unwrap();
    assert_eq!(diagnostics.len(), rows.len());
    assert!(diagnostics[0].is_empty());
    assert!(!diagnostics[1].is_empty());
    assert!(!diagnostics[2].is_empty());
    assert!(
        !diagnostics[3].is_empty(),
        "the valid box overlaps the known Full row"
    );
    // A second consumer borrows the same lazily encoded native drawing.
    assert!(std::ptr::eq(
        analysis.diagnostic_drawing(&mut Unmetered).unwrap(),
        analysis.diagnostic_drawing(&mut Unmetered).unwrap(),
    ));
}

#[rstest::rstest]
#[case::bow_tie(false)]
#[case::rejected_pole_excursion(true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute the selected CRS metric constructor"
)]
fn unrelated_invalid_rows_do_not_hide_valid_pair_diagnostics(
    #[case] rejected: bool,
    #[values(false, true)] proximity: bool,
) {
    let invalid = crate::io::parse_wkt(if rejected {
        "POLYGON((-180 40,-180 90,180 90,180 40,-160 40,-160 20,-180 20,-180 40))"
    } else {
        "POLYGON((20 20,22 22,20 22,22 20,20 20))"
    })
    .unwrap();
    let invalid = if rejected {
        let Shape::Polygon(polygon) = invalid else {
            unreachable!()
        };
        Shape::Polygon(polygon.into_directed_surface())
    } else {
        invalid
    };
    let pair = [
        crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap(),
        crate::io::parse_wkt(if proximity {
            "POLYGON((1.001 -1,2.001 -1,2.001 1,1.001 1,1.001 -1))"
        } else {
            "POLYGON((0 0,2 0,2 2,0 2,0 0))"
        })
        .unwrap(),
    ];
    let metric = proximity.then(|| {
        crate::crs::ResolvedMetric::from_model(
            &crate::crs::metric_model(Some("+proj=longlat +a=1 +b=1 +type=crs")).unwrap(),
        )
        .unwrap()
    });
    let mut reference =
        analyze_geographic_coverage(&pair, GeographicFrame::crs84(), "coverage_invalid_edges")
            .unwrap();
    if let Some(metric) = &metric {
        // On a unit sphere the .001-degree gap is below .0001 length units.
        reference
            .check_proximity(0.0001, &|| Ok(metric), &mut Unmetered)
            .unwrap();
    }
    let expected = reference.invalid_source_shapes(&mut Unmetered).unwrap();
    assert_eq!(expected.len(), pair.len());
    assert!(expected.iter().all(|linework| !linework.is_empty()));
    let mixed = [invalid, pair[0].clone(), pair[1].clone()];
    let mut analysis =
        analyze_geographic_coverage(&mixed, GeographicFrame::crs84(), "coverage_invalid_edges")
            .unwrap();
    assert!(!analysis.is_valid());
    if rejected {
        assert!(
            analysis.topology.q.support().is_err(),
            "known-row diagnostics do not admit the entire scope"
        );
    }
    if let Some(metric) = &metric {
        analysis
            .check_proximity(0.0001, &|| Ok(metric), &mut Unmetered)
            .unwrap();
    }
    assert!(analysis.admitted_support().is_err());
    assert!(analysis.admitted_drawing().is_err());
    let actual = analysis.invalid_source_shapes(&mut Unmetered).unwrap();
    assert_eq!(actual.len(), mixed.len());
    assert!(
        !actual[0].is_empty(),
        "the invalid row keeps its genuine source edges"
    );
    for (actual, expected) in actual.iter().skip(1).zip(&expected) {
        assert!(
            !actual.is_empty(),
            "the valid overlapping row must have diagnostic boundary"
        );
        assert!(
            topology(&[actual.clone(), expected.clone()])
                .relate_pair()
                .unwrap()
                .is_equal_topo(),
            "unrelated invalid rows cannot change the pair's offending physical linework"
        );
    }
}

#[test]
fn sparse_face_row_sweep_distinguishes_disjoint_regions_and_complement() {
    let rows = [
        crate::io::parse_wkt("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))").expect("first polygon"),
        crate::io::parse_wkt("POLYGON ((3 0, 4 0, 4 1, 3 1, 3 0))").expect("second polygon"),
    ];
    let owners = face_rows(&topology(&rows));
    assert!(owners.contains(&Vec::new()));
    assert!(owners.contains(&vec![0]));
    assert!(owners.contains(&vec![1]));
    assert!(owners.iter().all(|rows| rows.len() <= 1));
}

#[test]
fn sparse_face_row_sweep_retains_overlap_owners_together() {
    let rows = [
        crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").expect("outer polygon"),
        crate::io::parse_wkt("POLYGON ((1 0.5, 3 0.5, 3 1.5, 1 1.5, 1 0.5))")
            .expect("overlapping polygon"),
    ];
    let owners = face_rows(&topology(&rows));
    assert!(owners.contains(&vec![0, 1]));
    assert!(owners.contains(&vec![0]));
    assert!(owners.contains(&vec![1]));
    assert!(owners.contains(&Vec::new()));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_labels_preserve_overlap_tie_rules() {
    let rows = [
        crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").expect("larger polygon"),
        crate::io::parse_wkt("POLYGON ((1 0.5, 3 0.5, 3 1.5, 1 1.5, 1 0.5))")
            .expect("smaller polygon"),
    ];
    let rows = directed_rows(&rows);
    let rules = [
        (CoverageOverlapRule::MinIndex, 0),
        (CoverageOverlapRule::MaxArea, 0),
        (CoverageOverlapRule::MinArea, 1),
        (CoverageOverlapRule::LongestBorder, 1),
    ];
    for (rule, expected_row) in rules {
        let (face_rows, assignment) = cleaning_assignments(&rows, 0.0, rule);
        let overlap_face = face_rows
            .iter()
            .position(|owners| owners == &[0, 1])
            .expect("overlap has one worked Q face");
        assert_eq!(
            assignment.owners.get(overlap_face).copied().flatten(),
            Some(expected_row),
            "{rule:?}",
        );
    }

    let duplicate = rows[0].clone();
    let duplicate_rows = [rows[0].clone(), duplicate];
    let (face_rows, assignment) =
        cleaning_assignments(&duplicate_rows, 0.0, CoverageOverlapRule::LongestBorder);
    let overlap_face = face_rows
        .iter()
        .position(|owners| owners == &[0, 1])
        .expect("coincident rows share one Q face");
    assert_eq!(
        assignment.owners.get(overlap_face).copied().flatten(),
        Some(0),
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_sweep_and_selector_charge_the_supplied_work_account() {
    let rows =
        [crate::io::parse_wkt("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))").expect("coverage polygon")];
    let analysis = analyze_geographic_coverage(&rows, GeographicFrame::crs84(), "coverage_clean")
        .expect("geographic coverage admits");
    let row_areas = [rows[0].area()];

    let mut sweep_budget = EvaluationBudget::with_remaining_ticks_for_test("coverage_clean", 0, 0)
        .expect("empty test budget");
    let sweep_error = analysis
        .admitted_drawing()
        .unwrap()
        .row_support(&analysis.topology, &mut sweep_budget)
        .err()
        .expect("native face support consumes work");
    assert!(matches!(
        sweep_error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::ExactEmbeddingSearchLimit {
                operation: "coverage_clean",
                ..
            }
        )
    ));

    let source_rows = rows.iter().collect::<Vec<_>>();
    let selected = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).expect("coverage metric"),
    )
    .expect("coverage geodesic");
    let selector_error = crate::crs::with_ellipsoid_metric("OGC:CRS84", &source_rows, |_metric| {
        let mut selector_budget =
            EvaluationBudget::with_remaining_ticks_for_test("coverage_clean", 0, 0)
                .expect("empty test budget");
        match analysis.assign_cleaning_faces(
            Some(&row_areas),
            1.0,
            CoverageOverlapRule::LongestBorder,
            Some(&selected),
            &mut selector_budget,
        ) {
            Err(error) => Ok(error),
            Ok(_) => Err(crate::geometry::GeometryErrorKind::Invalid(
                "face metrics did not consume the selector work budget".into(),
            )
            .into()),
        }
    })
    .expect("metric-backed selection rejects an exhausted work budget");
    assert!(matches!(
        selector_error.kind(),
        crate::error::ErrorKind::Geometry(
            crate::geometry::GeometryErrorKind::ExactEmbeddingSearchLimit {
                operation: "coverage_clean",
                ..
            }
        )
    ));
}

#[test]
fn geographic_clean_labels_seam_overlap_without_absorbing_greenwich_rows() {
    let rows = [
        crate::io::parse_wkt("POLYGON ((170 0, -170 0, -170 10, 170 10, 170 0))")
            .expect("seam coverage row"),
        crate::io::parse_wkt("POLYGON ((175 2, -175 2, -175 8, 175 8, 175 2))")
            .expect("overlapping seam row"),
        crate::io::parse_wkt("POLYGON ((-5 2, 5 2, 5 8, -5 8, -5 2))").expect("Greenwich row"),
    ];
    let analysis = analyze_geographic_coverage(&rows, GeographicFrame::crs84(), "coverage_clean")
        .expect("geographic source graph");
    let row_areas: Vec<_> = rows.iter().map(Shape::area).collect();
    let mut work = Unmetered;
    let assignment = analysis
        .assign_cleaning_faces(
            Some(&row_areas),
            0.0,
            CoverageOverlapRule::MinIndex,
            None::<&crate::crs::GeodesicMetric>,
            &mut work,
        )
        .expect("geographic row labels");

    let overlap = analysis
        .face_rows()
        .iter()
        .position(|owners| owners == &[0, 1])
        .expect("Q retains the overlapping seam face");
    let greenwich = analysis
        .face_rows()
        .iter()
        .position(|owners| owners == &[2])
        .expect("Q retains the disjoint Greenwich face");
    assert_eq!(assignment.owners.get(overlap).copied().flatten(), Some(0));
    assert_eq!(assignment.owners.get(greenwich).copied().flatten(), Some(2));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_labels_fill_only_the_small_gap() {
    let rows: Vec<_> = (0..3)
        .flat_map(|x| {
            (0..3).filter(move |&y| x != 1 || y != 1).map(move |y| {
                let (x, y) = (f64::from(x), f64::from(y));
                crate::io::parse_wkt(&format!(
                    "POLYGON (({x} {y}, {} {y}, {} {}, {x} {}, {x} {y}))",
                    x + 1.0,
                    x + 1.0,
                    y + 1.0,
                    y + 1.0,
                ))
                .expect("coverage grid cell")
            })
        })
        .collect();
    let rows = directed_rows(&rows);
    let (face_rows, assignments) =
        cleaning_assignments(&rows, 1.0, CoverageOverlapRule::LongestBorder);
    let assigned_gaps: Vec<_> = assignments
        .gap_assignments
        .iter()
        .enumerate()
        .filter_map(|(face, &assigned)| assigned.then_some(face))
        .collect();
    assert_eq!(assigned_gaps.len(), 1);
    let gap_face = *assigned_gaps.first().expect("one selected gap");
    assert!(face_rows.get(gap_face).is_some_and(Vec::is_empty));
    // The southern horizontal border is longer in ellipsoidal metres, while
    // Coordinate-space border lengths would tie.
    assert_eq!(assignments.owners.get(gap_face).copied().flatten(), Some(3));
    assert_eq!(
        face_rows
            .iter()
            .zip(&assignments.owners)
            .filter(|(rows, owner)| rows.is_empty() && owner.is_none())
            .count(),
        1,
        "the complementary component exceeds the requested diameter",
    );
}

#[test]
fn equal_carriers_with_opposite_open_sides_are_a_valid_shared_boundary() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordSeq, Point, Polygon, Ring};

    let ring = Ring::try_from_closed(
        CoordSeq::try_from_points(
            &[
                (0.0, 80.0),
                (90.0, 80.0),
                (180.0, 80.0),
                (270.0, 80.0),
                (0.0, 80.0),
            ]
            .map(|(x, y)| Point::new_raw_xy(x, y)),
        )
        .unwrap(),
    )
    .unwrap();
    let rows = [SurfaceSide::Left, SurfaceSide::Right].map(|side| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring.clone(), side),
            Vec::new(),
        ))
    });
    let analysis =
        analyze_geographic_coverage(&rows, GeographicFrame::crs84(), "coverage_is_valid").unwrap();
    assert!(analysis.is_valid());
    assert!(analysis.has_shared_boundary());
    assert!(
        analysis
            .invalid_source_shapes(&mut Unmetered)
            .unwrap()
            .iter()
            .all(Shape::is_empty)
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_pole_lens_gap_keeps_distinct_port_approaches() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordSeq, Point, Polygon, Ring};

    let ring = Ring::try_from_closed(
        CoordSeq::try_from_points(
            &[(10.0, 80.0), (20.0, 90.0), (0.0, 90.0), (10.0, 80.0)]
                .map(|(x, y)| Point::new_raw_xy(x, y)),
        )
        .unwrap(),
    )
    .unwrap();
    let rows = [Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring, SurfaceSide::Right),
        Vec::new(),
    ))];
    // Every latitude slice is at most twenty longitude degrees wide and lies
    // north of 80 degrees. Its physical lateral clearance is below four
    // equatorial degrees, even though the meridian extent is ten degrees.
    let (_, assignment) = cleaning_assignments(&rows, 8.0, CoverageOverlapRule::MinIndex);
    assert_eq!(
        assignment
            .gap_assignments
            .iter()
            .filter(|&&gap| gap)
            .count(),
        1
    );
    assert!(assignment.owners.iter().all(|&owner| owner == Some(0)));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_labels_fill_a_seam_bordered_hole() {
    let holed = crate::io::parse_wkt(
        "POLYGON ((160 -10, -160 -10, -160 10, 160 10, 160 -10), \
             (178 -1, -178 -1, -178 1, 178 1, 178 -1))",
    )
    .expect("seam-bounded hole");
    let rows = [surface_polygon(
        holed,
        SurfaceSide::Left,
        SurfaceSide::Right,
    )];
    let (face_rows, assignments) =
        cleaning_assignments(&rows, 2.0, CoverageOverlapRule::LongestBorder);
    let gap_face = assignments
        .gap_assignments
        .iter()
        .position(|&assigned| assigned)
        .expect("narrow seam-bordered hole is selected");
    assert!(face_rows.get(gap_face).is_some_and(Vec::is_empty));
    assert_eq!(assignments.owners.get(gap_face).copied().flatten(), Some(0));
    assert!(
        assignments.gap_assignments.len() == assignments.owners.len(),
        "face labels retain the global face inventory",
    );
}

#[rstest::rstest]
#[case::shell_latitude_70_0(70.0, 89.0)]
#[case::negative_shell_latitude_70_0(-70.0, -89.0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_labels_keep_a_polar_hole_distinct_from_the_complement(
    #[case] shell_latitude: f64,
    #[case] hole_latitude: f64,
) {
    let holed = crate::io::parse_wkt(&format!(
        "POLYGON ((0 {shell_latitude}, 90 {shell_latitude}, \
             180 {shell_latitude}, 270 {shell_latitude}, 0 {shell_latitude}), \
             (0 {hole_latitude}, 90 {hole_latitude}, 180 {hole_latitude}, \
             270 {hole_latitude}, 0 {hole_latitude}))",
    ))
    .expect("polar shell and hole");
    let (shell, hole) = if shell_latitude > 0.0 {
        (SurfaceSide::Left, SurfaceSide::Right)
    } else {
        (SurfaceSide::Right, SurfaceSide::Left)
    };
    let rows = [surface_polygon(holed, shell, hole)];
    let (face_rows, assignments) =
        cleaning_assignments(&rows, 3.0, CoverageOverlapRule::LongestBorder);
    let selected_gaps: Vec<_> = assignments
        .gap_assignments
        .iter()
        .enumerate()
        .filter_map(|(face, &assigned)| assigned.then_some(face))
        .collect();
    assert_eq!(selected_gaps.len(), 1);
    let hole_face = *selected_gaps.first().expect("polar hole is selected");
    assert!(
        face_rows
            .iter()
            .zip(&assignments.owners)
            .any(|(rows, &owner)| rows == &[0] && owner == Some(0))
    );
    assert!(face_rows.get(hole_face).is_some_and(Vec::is_empty));
    assert_eq!(
        assignments.owners.get(hole_face).copied().flatten(),
        Some(0)
    );
    assert_eq!(
        face_rows
            .iter()
            .zip(&assignments.owners)
            .filter(|(rows, owner)| rows.is_empty() && owner.is_none())
            .count(),
        1,
        "the complementary face remains unassigned",
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn geographic_face_zero_keeps_the_whole_sphere_row() {
    let rows = [Shape::Polygon(crate::geometry::Polygon::full())];
    let (face_rows, assignments) =
        cleaning_assignments(&rows, 3.0, CoverageOverlapRule::LongestBorder);

    assert_eq!(face_rows, [vec![0]]);
    assert_eq!(assignments.owners, [Some(0)]);
    assert_eq!(assignments.gap_assignments, [false]);
}

#[rstest::rstest]
#[case::full(false, true)]
#[case::full_after_empty(true, true)]
#[case::chart_cut(false, false)]
#[case::chart_cut_after_empty(true, false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn cleaning_duplicate_full_regions_preserves_output_rows(
    #[case] leading_empty: bool,
    #[case] coordinate_free: bool,
) {
    use crate::crs::frame::Frame;
    use crate::geometry::coverage::{CoverageCleanOutput, coverage_clean_output};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{
        CoordinateAxes, GeometryKind, Polygon, SourceArcContext, TopologyDomain,
    };

    let full = Shape::Polygon(Polygon::full());
    let source = if coordinate_free {
        full.clone()
    } else {
        let Shape::Polygon(polygon) = crate::io::parse_wkt(
            "POLYGON ((-180 -90, -90 -90, 0 -90, 90 -90, 180 -90, \
             180 90, 90 90, 0 90, -90 90, -180 90, -180 0, -180 -90))",
        )
        .unwrap() else {
            unreachable!("the chart-cut fixture is a polygon")
        };
        Shape::Polygon(polygon.into_directed_surface())
    };
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    if leading_empty {
        let empty = Shape::Empty(GeometryKind::Polygon, CoordinateAxes::XYZM);
        rows.push(empty.clone());
        expected.push(empty);
    }
    rows.extend([source.clone(), source]);
    expected.extend([
        full,
        Shape::Empty(GeometryKind::Polygon, CoordinateAxes::XY),
    ]);
    let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
    let context = SourceArcContext::new(TopologyDomain::Chart(GeographicFrame::crs84()), None);
    let output = coverage_clean_output(
        &rows,
        0.0,
        0.0,
        CoverageOverlapRule::MinIndex,
        &|| panic!("zero-width min-index cleaning needs no measurement"),
        &context,
        space.clone(),
    )
    .unwrap();
    let actual = match output {
        CoverageCleanOutput::Shapes(shapes) => shapes,
        CoverageCleanOutput::Finished(finished) => {
            let (rows, output_space) = (*finished).into_array().unwrap();
            assert_eq!(output_space, space);
            rows.logical_rows()
                .map(|row| match row {
                    crate::geometry::storage::LogicalRow::Present { row, .. } => {
                        row.to_shape().unwrap()
                    },
                    crate::geometry::storage::LogicalRow::Missing { .. } => {
                        panic!("coverage cleaning preserves present rows")
                    },
                })
                .collect::<Vec<_>>()
        },
    };
    assert_eq!(actual, expected);
}
