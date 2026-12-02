//! Analytic domain and original-record controls for the production site owner.

use super::*;
use crate::geometry::{MOrdinate, ZOrdinate};

#[rstest::rstest]
#[case::local_octant(&[(0.0, 0.0), (90.0, 0.0), (0.0, 90.0)], 1, std::f64::consts::FRAC_PI_2)]
#[case::hemisphere(&[(0.0, 0.0), (90.0, 0.0), (180.0, 0.0), (-90.0, 0.0), (0.0, 90.0)], 4, std::f64::consts::TAU)]
#[case::antipodal_lune(&[(0.0, 90.0), (0.0, -90.0), (0.0, 0.0), (45.0, 0.0)], 2, std::f64::consts::FRAC_PI_2)]
#[case::great_circle(&[(0.0, 0.0), (90.0, 0.0), (180.0, 0.0), (-90.0, 0.0)], 0, 0.0)]
#[case::small_circle(&[(0.0, 45.0), (90.0, 45.0), (180.0, 45.0), (-90.0, 45.0)], 2, 4.0 * (-1.0_f64 / 3.0).acos() - std::f64::consts::TAU)]
fn original_site_mesh_has_its_selected_solid_domain(
    #[case] input: &[(f64, f64)],
    #[case] count: usize,
    #[case] expected_area: f64,
) {
    let frame = GeographicFrame::crs84();
    let records = input
        .iter()
        .map(|&(x, y)| Point::new_raw_xy(x, y))
        .collect::<Vec<_>>();
    let mesh = SphericalSiteMesh::build(frame, &records).unwrap();
    let faces = mesh.solid_faces().map(|(_, face)| face).collect::<Vec<_>>();
    assert_eq!(faces.len(), count);
    assert_eq!(mesh.sites.len(), input.len());
    let area: f64 = faces
        .iter()
        .map(|&face| {
            let points = face.map(|site| mesh.sites[site].record);
            let [a, b, c] = points;
            for edge in [[a, b], [b, c], [c, a]] {
                assert!(NormalArc::from_admitted(frame, &edge).unwrap().is_some());
            }
            triangle_area(points)
        })
        .sum();
    // Unit-sphere analytic triangle excess, allowing only trigonometric
    // evaluation and summation roundoff in these symmetric controls.
    assert!(
        (area - expected_area).abs() < 2.0e-12,
        "{area} versus {expected_area}"
    );
}

#[test]
fn tetrahedral_sites_mesh_the_whole_sphere_without_auxiliary_sites() {
    let latitude = (1.0_f64 / 2.0_f64.sqrt()).atan().to_degrees();
    let records = [
        Point::new_raw_xy(45.0, latitude),
        Point::new_raw_xy(-45.0, -latitude),
        Point::new_raw_xy(135.0, -latitude),
        Point::new_raw_xy(-135.0, latitude),
    ];
    let mesh = SphericalSiteMesh::build(GeographicFrame::crs84(), &records).unwrap();
    let faces = mesh.solid_faces().map(|(_, face)| face).collect::<Vec<_>>();
    assert_eq!(faces.len(), 4);
    let area: f64 = faces
        .iter()
        .map(|face| triangle_area(face.map(|site| mesh.sites[site].record)))
        .sum();
    assert!((area - 4.0 * std::f64::consts::PI).abs() < 2.0e-12);
    assert_eq!(mesh.sites.len(), 4);
    assert!(
        mesh.halfedges
            .iter()
            .enumerate()
            .all(|(slot, &twin)| mesh.halfedges[twin] == slot)
    );
}

#[test]
fn source_antipodes_complete_a_proper_site_patch_with_solid_faces() {
    let frame = GeographicFrame::crs84();
    let mut records = Vec::with_capacity(6);
    for longitude in [0.0, 120.0, -120.0] {
        records.push(Point::new_raw_xy(longitude, 20.0));
    }
    for longitude in [0.0, 120.0, -120.0] {
        records.push(Point::new_raw_xy(longitude + 180.0, -20.0));
    }

    let mesh = SphericalSiteMesh::build(frame, &records).unwrap();

    assert_eq!(mesh.solid_faces().count(), mesh.faces.len());
    assert!(
        mesh.halfedges
            .iter()
            .enumerate()
            .all(|(slot, &twin)| mesh.halfedges[twin] == slot)
    );
    for (_, face) in mesh.solid_faces() {
        let [a, b, c] = face.map(|site| mesh.sites[site].record);
        for pair in [[a, b], [b, c], [c, a]] {
            assert!(NormalArc::from_admitted(frame, &pair).unwrap().is_some());
        }
    }
}

#[test]
fn great_circle_boundary_poles_create_a_solid_sphere_scaffold() {
    let frame = GeographicFrame::crs84();
    let records = [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(90.0, 0.0),
        Point::new_raw_xy(180.0, 0.0),
        Point::new_raw_xy(-90.0, 0.0),
        Point::new_raw_xy(0.0, 90.0),
        Point::new_raw_xy(0.0, -90.0),
    ];

    let mesh = SphericalSiteMesh::build(frame, &records).unwrap();

    assert_eq!(mesh.solid_faces().count(), mesh.faces.len());
    for (_, face) in mesh.solid_faces() {
        let [a, b, c] = face.map(|site| mesh.sites[site].record);
        for pair in [[a, b], [b, c], [c, a]] {
            assert!(NormalArc::from_admitted(frame, &pair).unwrap().is_some());
        }
    }
}

#[test]
fn alias_selection_keeps_first_ordinates_and_canonical_triangle_order() {
    let first = Point::new_axes(0.0, 0.0, ZOrdinate(Some(17.0)), MOrdinate(Some(29.0))).unwrap();
    let records = [
        first,
        Point::new_axes(360.0, 0.0, ZOrdinate(Some(91.0)), MOrdinate(Some(73.0))).unwrap(),
        Point::new_axes(30.0, 10.0, ZOrdinate(Some(31.0)), MOrdinate(Some(43.0))).unwrap(),
        Point::new_axes(10.0, 35.0, ZOrdinate(Some(47.0)), MOrdinate(Some(59.0))).unwrap(),
    ];
    let frame = GeographicFrame::crs84();
    let mut budget = ExpansionBudget::new("triangulate", "method");
    let output = prepare_publication(frame, &records, &mut budget).unwrap();
    assert_eq!(output.points.len(), 4);
    assert!(output.points.contains(&first));
    assert!(!output.points.contains(&records[1]));
    let mut reverse = ExpansionBudget::new("triangulate", "method");
    let reordered =
        prepare_publication(frame, &[records[2], records[3], first], &mut reverse).unwrap();
    assert_eq!(output.points, reordered.points);
}

#[test]
fn close_distinct_sites_are_not_projected_identity_keys() {
    let records = [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(0.0_f64.next_up(), 0.0),
        Point::new_raw_xy(1.0, 1.0),
        Point::new_raw_xy(-1.0, 1.0),
    ];
    let mesh = SphericalSiteMesh::build(GeographicFrame::crs84(), &records).unwrap();
    assert_eq!(mesh.sites.len(), 4);
    for source in &records[..2] {
        assert!(
            mesh.solid_faces()
                .any(|(_, face)| { face.iter().any(|&site| mesh.sites[site].record == *source) })
        );
    }
}

#[rstest::rstest]
#[case::seventeen(17.0_f64)]
#[case::forty_five(45.0_f64)]
#[case::near_ninety(89.999_f64)]
fn adjacent_nonzero_source_angles_survive_radian_rounding(#[case] longitude: f64) {
    let records = [
        Point::new_raw_xy(-140.0, -30.0),
        Point::new_raw_xy(longitude, 17.0),
        Point::new_raw_xy(longitude.next_up(), 17.0),
        Point::new_raw_xy(60.0, 40.0),
        Point::new_raw_xy(110.0, -10.0),
    ];
    let mesh = SphericalSiteMesh::build(GeographicFrame::crs84(), &records).unwrap();
    assert_eq!(mesh.sites.len(), 5);
    for source in &records[1..3] {
        assert!(
            mesh.solid_faces()
                .any(|(_, face)| { face.iter().any(|&site| mesh.sites[site].record == *source) })
        );
    }
}

#[test]
fn arbitrary_original_antipodes_never_become_a_mesh_side() {
    let records = [
        Point::new_raw_xy(17.0, 23.0),
        Point::new_raw_xy(-163.0, -23.0),
        Point::new_raw_xy(60.0, 0.0),
        Point::new_raw_xy(90.0, 0.0),
    ];
    let frame = GeographicFrame::crs84();
    let mesh = SphericalSiteMesh::build(frame, &records).unwrap();
    assert_eq!(mesh.solid_faces().count(), 2);
    for (_, face) in mesh.solid_faces() {
        let [a, b, c] = face.map(|site| mesh.sites[site].record);
        for pair in [[a, b], [b, c], [c, a]] {
            assert!(NormalArc::from_admitted(frame, &pair).unwrap().is_some());
        }
    }
}

#[test]
fn great_circle_mesh_keeps_both_antipodal_support_events_for_diagrams() {
    let records = [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(90.0, 0.0),
        Point::new_raw_xy(180.0, 0.0),
        Point::new_raw_xy(-90.0, 0.0),
    ];
    let mesh = SphericalSiteMesh::build(GeographicFrame::crs84(), &records).unwrap();
    assert_eq!(mesh.solid_faces().count(), 0);
    let centers = (0..mesh.faces.len())
        .map(|face| mesh.supporting_center(face).unwrap())
        .collect::<Vec<_>>();
    assert!(
        centers
            .iter()
            .any(|center| (center.y - 90.0).abs() < 1.0e-12)
    );
    assert!(
        centers
            .iter()
            .any(|center| (center.y + 90.0).abs() < 1.0e-12)
    );
    for (slot, &twin) in mesh.halfedges.iter().enumerate() {
        if mesh.cocircular[slot] {
            assert!((centers[slot / 3].y - centers[twin / 3].y).abs() < 1.0e-12);
        }
    }
}

fn triangle_area(points: [Point; 3]) -> f64 {
    let ray = |point: Point| {
        let (slon, clon) = point.x.to_radians().sin_cos();
        let (slat, clat) = point.y.to_radians().sin_cos();
        [clat * clon, clat * slon, slat]
    };
    let [a, b, c] = points.map(ray);
    let dot = |a: [f64; 3], b: [f64; 3]| a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
    let cross = [
        b[1] * c[2] - b[2] * c[1],
        b[2] * c[0] - b[0] * c[2],
        b[0] * c[1] - b[1] * c[0],
    ];
    2.0 * dot(a, cross).atan2(1.0 + dot(a, b) + dot(b, c) + dot(c, a))
}
