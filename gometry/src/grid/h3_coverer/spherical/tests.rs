//! Native H3 predicates with independent normal-sphere expectations.

use h3o::Resolution;

use super::*;
use crate::geometry::Polygon;
use crate::geometry::types::{SurfaceRing, SurfaceSide};

fn surface(wkt: &str) -> Shape {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        panic!("polygon fixture");
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
        Vec::new(),
    ))
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn sparse_polar_source_prunes_local_certified_h3_windows_before_leaf_refinement() {
    let source = crate::io::parse_wkt("MULTIPOINT((0 90),(-122 0))").unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let mut query = complex.selected_query().unwrap();
    assert_eq!(
        classify_window(
            &mut query,
            Bound::new(37.70, 37.80).unwrap(),
            Bound::new(-122.50, -122.40).unwrap(),
        )
        .unwrap(),
        RectClass::Outside,
        "false-positive polar parents must not force this local window to Boundary"
    );
    let plan = H3CoverPlan::new(Resolution::Twelve);
    let cell = LatLng::new(37.75, -122.45)
        .unwrap()
        .to_cell(Resolution::Ten);
    let window = plan.cap.as_ref().unwrap().descendant_windows(cell);
    assert!(
        matches!(window, DegreeWindowResult::Windows(_)),
        "this actual local H3 descendant window must be certified"
    );
    assert_eq!(
        classify_windows(&mut query, window).unwrap(),
        RectClass::Outside
    );
    assert_eq!(
        classify_cell(&mut query, cell).unwrap(),
        QueryRelation::Outside
    );
    assert_eq!(
        classify_windows(&mut query, DegreeWindowResult::Boundary).unwrap(),
        RectClass::Boundary,
        "unavailable windows cannot invent local exclusion"
    );
    assert_eq!(
        classify_window(
            &mut query,
            Bound::new(90.0, 90.0).unwrap(),
            Bound::new(13.0, 17.0).unwrap(),
        )
        .unwrap(),
        RectClass::Boundary,
        "a physical pole has every longitude alias"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn seam_window_pairs_require_both_native_outer_proofs() {
    let window = DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude: Bound::new(-0.1, 0.1).unwrap(),
        longitude: CertifiedLongitudeDegrees::Two([
            Bound::new(179.0, 180.0).unwrap(),
            Bound::new(-180.0, -179.0).unwrap(),
        ]),
    });
    for (longitude, expected) in [
        (179.5, RectClass::Boundary),
        (-179.5, RectClass::Boundary),
        (180.0, RectClass::Boundary),
        (-180.0, RectClass::Boundary),
        (0.0, RectClass::Outside),
    ] {
        let source = Shape::Point(Point::new_raw_xy(longitude, 0.0));
        let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
        let mut query = complex.selected_query().unwrap();
        assert_eq!(
            classify_windows(&mut query, window).unwrap(),
            expected,
            "{longitude}"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn full_empty_and_realized_h3_output_budget_share_the_native_source() {
    let frame = GeographicFrame::crs84();
    let full = Shape::Polygon(Polygon::full());
    let plan = H3CoverPlan::new(Resolution::Zero);
    for rule in [
        SphericalH3Rule::Center,
        SphericalH3Rule::Within,
        SphericalH3Rule::Overlap,
    ] {
        let full_cover = h3_cover_spherical(&full, frame, &plan, rule, Some(122)).unwrap();
        assert_eq!(full_cover.len(), 122);
        assert!(full_cover.iter().all(|cell| cell.interior));
        assert!(matches!(
            h3_cover_spherical(&full, frame, &plan, rule, Some(121)),
            Err(H3CoverError::Budget(_)),
        ));
        let empty = Shape::typed_empty(
            crate::geometry::GeometryKind::Polygon,
            crate::geometry::CoordinateAxes::XY,
        );
        assert!(
            h3_cover_spherical(&empty, frame, &plan, rule, Some(0))
                .unwrap()
                .is_empty()
        );
    }
}

#[rstest::rstest]
#[case::hemisphere(false)]
#[case::joint_coverage(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn native_h3_cell_regions_follow_the_selected_northern_hemisphere(#[case] split: bool) {
    let source = if split {
        Shape::geometry_collection(vec![
            surface("POLYGON((0 0,90 0,180 0,0 90,0 0))"),
            surface("POLYGON((180 0,-90 0,0 0,0 90,180 0))"),
        ])
        .unwrap()
    } else {
        surface("POLYGON((0 0,90 0,180 0,-90 0,0 0))")
    };
    let frame = GeographicFrame::crs84();
    let plan = H3CoverPlan::new(Resolution::Zero);
    let mut expected_within = Vec::new();
    let mut expected_overlap = Vec::new();
    let mut expected_center = Vec::new();
    for cell in CellIndex::base_cells() {
        let mut north = true;
        let mut south = true;
        cell.visit_boundary_vectors(|point| {
            north &= point[2] >= 0.0;
            south &= point[2] < 0.0;
        });
        // A base cell lies in its small spherical cap. Its minor-arc boundary
        // and selected interior remain north iff all its vertices are north;
        // it is disjoint from the closed north hemisphere iff all are south.
        if north {
            expected_within.push(cell);
        }
        if !south {
            expected_overlap.push(cell);
        }
        if LatLng::from(cell).lat() >= 0.0 {
            expected_center.push(cell);
        }
    }
    assert!(!expected_within.is_empty());
    assert!(expected_overlap.len() > expected_within.len());
    for (rule, mut expected) in [
        (SphericalH3Rule::Within, expected_within),
        (SphericalH3Rule::Overlap, expected_overlap),
        (SphericalH3Rule::Center, expected_center),
    ] {
        expected.sort_unstable();
        let actual = h3_cover_spherical(&source, frame, &plan, rule, None).unwrap();
        assert_eq!(
            actual.iter().map(|entry| entry.cell).collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn normal_arc_h3_cover_retains_the_bowed_interior_not_the_chart_parallel() {
    let source = crate::io::parse_wkt("LINESTRING(-45 30,45 30)").unwrap();
    let frame = GeographicFrame::crs84();
    let plan = H3CoverPlan::new(Resolution::Two);
    // The symmetric normal-arc midpoint has tan(latitude)=tan(30)/cos(45).
    // Its H3 cell is separated from the source-chart parallel at latitude 30.
    let latitude = (2.0_f64 / 3.0).sqrt().atan().to_degrees();
    let witness = LatLng::new(latitude, 0.0).unwrap().to_cell(Resolution::Two);
    let cover = h3_cover_spherical(&source, frame, &plan, SphericalH3Rule::Overlap, None).unwrap();
    assert!(cover.iter().any(|entry| entry.cell == witness));
    let chart =
        super::super::h3_cover_shape(&source, &plan, super::super::H3TraversalRule::Overlap, None)
            .unwrap();
    assert!(!chart.iter().any(|entry| entry.cell == witness));
    let within = h3_cover_spherical(&source, frame, &plan, SphericalH3Rule::Within, None).unwrap();
    assert!(within.is_empty());
}

#[rstest::rstest]
#[case::greenwich("OGC:CRS84")]
#[case::large_prime_meridian(
    r#"GEOGCRS["Shifted longitude",
        DATUM["WGS 84",ELLIPSOID["WGS 84",6378137,298.257223563,LENGTHUNIT["metre",1]]],
        PRIMEM["Shift",1E20,ANGLEUNIT["degree",0.0174532925199433]],
        CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1]],AXIS["latitude",north,ORDER[2]],
        ANGLEUNIT["degree",0.0174532925199433]]"#
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn h3_center_membership_uses_the_admitted_source_point_codec(#[case] crs: &str) {
    let frame = crate::crs::info(crs).unwrap().geographic_frame().unwrap();
    let cell = CellIndex::try_from(0x0862_8300_17FF_FFFF).unwrap();
    let point = SphericalCenterFrame::new(frame)
        .unwrap()
        .native_point(h3_center_point(cell))
        .unwrap();
    let cover = h3_cover_spherical(
        &Shape::Point(point),
        frame,
        &H3CoverPlan::new(cell.resolution()),
        SphericalH3Rule::Center,
        Some(1),
    )
    .unwrap();
    assert_eq!(
        cover.iter().map(|entry| entry.cell).collect::<Vec<_>>(),
        vec![cell]
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn native_class_iii_pentagon_refinement_keeps_face_crossing_insertions() {
    let cell = Resolution::One.pentagons().next().unwrap();
    let mut vertices = Vec::new();
    cell.visit_boundary_vectors(|point| vertices.push(point));
    // Each of this Class-III pentagon's five sides crosses an icosahedron
    // face, so the true loop includes five additional native vertices.
    assert_eq!(vertices.len(), 10);
    let center = LatLng::from(cell);
    let point = Shape::Point(Point::new_raw_xy(center.lng(), center.lat()));
    let cover = h3_cover_spherical(
        &point,
        GeographicFrame::crs84(),
        &H3CoverPlan::new(Resolution::One),
        SphericalH3Rule::Overlap,
        None,
    )
    .unwrap();
    assert_eq!(
        cover.iter().map(|entry| entry.cell).collect::<Vec<_>>(),
        vec![cell]
    );
}

#[rstest::rstest]
#[case::ordinary("8f283082d968108")]
#[case::seam("8f7eb5702c6990b")]
#[case::near_pole("8f0326233ab0399")]
#[case::pentagon("8f0800000000000")]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn a_sparse_spherical_line_includes_its_written_endpoint_center(#[case] id: &str) {
    let cell = id.parse::<CellIndex>().unwrap();
    let p = h3_center_point(cell);
    let other = Point::new_raw_xy(p.x, p.y - 2e-7);
    let line = Shape::LineString(crate::geometry::LineSeq::segment(p, other).unwrap());
    let result = h3_cover_spherical(
        &line,
        GeographicFrame::crs84(),
        &H3CoverPlan::new(cell.resolution()),
        SphericalH3Rule::Center,
        Some(1),
    )
    .unwrap();
    assert_eq!(result.iter().map(|x| x.cell).collect::<Vec<_>>(), [cell]);
}
