use super::*;
use crate::geometry::graph::{SelectedLayout, selected_layout};

#[test]
fn a_newly_exposed_boundary_remains_in_the_outside_complement_component() {
    let points = vec![
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(2.0, 0.0),
        Point::new_raw_xy(2.0, 2.0),
        Point::new_raw_xy(0.0, 2.0),
        Point::new_raw_xy(1.0, 1.0),
    ];
    let topology = Triangulation {
        triangles: vec![0, 1, 4, 1, 2, 4, 2, 3, 4, 3, 0, 4],
        halfedges: vec![EMPTY, 5, 10, EMPTY, 8, 1, EMPTY, 11, 4, EMPTY, 2, 7],
        hull: Vec::new(),
    };
    let live = [false, true, true, true];
    let mesh = HullMesh::new(
        points,
        (0..5).map(Some).collect(),
        topology,
        vec![None; 12],
        &[],
        vec![false; 4],
        vec![true; 5],
        vec![true; 5],
        live.to_vec(),
        None,
    )
    .unwrap();
    let SelectedLayout {
        areal: ArealLayout::Boundaries(walks),
        ..
    } = selected_layout(&mesh, &mesh.cell_selection(&live))
    else {
        panic!("three connected square faces have one polygon boundary");
    };
    let first_dart = walks[0].1.darts()[0];
    let right_face = mesh.cell.left_faces[(first_dart ^ 1) as usize];
    assert_ne!(
        right_face, 0,
        "the first boundary edge faces a removed triangle"
    );

    let boundaries = mesh.boundary_indices(&live).unwrap();

    assert_eq!(boundaries.len(), 1);
    assert!(boundaries[0].0);
    assert_eq!(boundaries[0].1.len(), 5);
}
