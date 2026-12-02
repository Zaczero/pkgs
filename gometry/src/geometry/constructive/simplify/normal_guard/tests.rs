//! Native-direction interaction controls independent of polygon membership.

use super::{GuardEdge, NormalShortcutGuard, proper_crossing};

fn first_two_bundles(edges: &[GuardEdge]) -> [&[GuardEdge]; 2] {
    edges
        .first_chunk::<2>()
        .unwrap()
        .each_ref()
        .map(std::slice::from_ref)
}

fn unit([x, y, z]: [f64; 3]) -> [f64; 3] {
    let norm = (x * x + y * y + z * z).sqrt();
    [x / norm, y / norm, z / norm]
}

#[test]
fn unobstructed_bend_reduces_to_its_native_endpoint_arc() {
    let rays = [[-0.3, 0.0, 1.0], [0.0, 0.1, 1.0], [0.3, 0.0, 1.0]].map(unit);
    let (mut guard, edges) =
        NormalShortcutGuard::new(|node| rays[node as usize], [[0, 1], [1, 2]], []);
    assert!(
        guard
            .try_replace([0, 1, 2], first_two_bundles(&edges))
            .unwrap()
            .is_some()
    );
}

#[test]
fn allowed_endpoint_contact_does_not_hide_a_forbidden_shortcut_contact() {
    let rays = [
        [-0.3, 0.0, 1.0],
        [0.0, 0.1, 1.0],
        [0.3, 0.0, 1.0],
        [-0.4, -0.1, 1.0],
        [0.0, -0.05, 1.0],
        [0.0, 0.05, 1.0],
    ]
    .map(unit);
    let (mut guard, edges) = NormalShortcutGuard::new(
        |node| rays[node as usize],
        [[0, 1], [1, 2], [0, 3], [4, 5]],
        [],
    );
    // The first unaffected arc shares a permitted endpoint. The second crosses
    // the new arc, although both remain disjoint from the original bent route.
    assert!(
        guard
            .try_replace([0, 1, 2], first_two_bundles(&edges))
            .unwrap()
            .is_none()
    );
}

#[test]
fn isolated_point_in_the_sweep_preserves_its_containment_relationship() {
    let rays = [[-0.3, 0.0, 1.0], [0.0, 0.1, 1.0], [0.3, 0.0, 1.0], [
        0.0, 0.025, 1.0,
    ]]
    .map(unit);
    let (mut guard, edges) =
        NormalShortcutGuard::new(|node| rays[node as usize], [[0, 1], [1, 2]], [3]);
    assert!(
        guard
            .try_replace([0, 1, 2], first_two_bundles(&edges))
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_collinear_shared_point_survives_two_live_index_updates() {
    let rays = [[-0.3, 0.0, 1.0], [-0.1, 0.0, 1.0], [0.1, 0.0, 1.0], [
        0.3, 0.0, 1.0,
    ]]
    .map(unit);
    let (mut guard, edges) =
        NormalShortcutGuard::new(|node| rays[node as usize], [[0, 1], [1, 2], [2, 3]], [1]);
    let first = guard
        .try_replace([0, 1, 2], first_two_bundles(&edges))
        .unwrap()
        .expect("the point remains on identical closed support");
    let second = guard
        .try_replace([0, 2, 3], [
            std::slice::from_ref(&first),
            edges.last_chunk::<1>().unwrap(),
        ])
        .unwrap()
        .expect("the next removal observes the previous accepted shortcut");
    assert_eq!(second.nodes(), [0, 3]);
}

#[rstest::rstest]
#[case::antipodal([[1.0,0.0,0.0], [0.0,1.0,0.0], [-1.0,0.0,0.0]])]
#[case::major_sweep([[1.0,0.0,0.0], [-1.0,1.0,0.0], [0.0,-1.0,0.0]])]
fn a_great_circle_major_sweep_cannot_become_a_minor_shortcut(#[case] directions: [[f64; 3]; 3]) {
    let rays = directions.map(unit);
    let (mut guard, edges) =
        NormalShortcutGuard::new(|node| rays[node as usize], [[0, 1], [1, 2]], []);
    assert!(
        guard
            .try_replace([0, 1, 2], first_two_bundles(&edges))
            .unwrap()
            .is_none()
    );
}

#[test]
fn opposite_plane_meets_are_not_an_arc_crossing() {
    let north = [[1.0, 0.0, 1.0], [-1.0, 0.0, 1.0]].map(unit);
    let south = [[0.0, 1.0, -1.0], [0.0, -1.0, -1.0]].map(unit);
    let same_meet = [[0.0, 1.0, 1.0], [0.0, -1.0, 1.0]].map(unit);
    assert!(!proper_crossing(north, south).unwrap());
    assert!(proper_crossing(north, same_meet).unwrap());
}
