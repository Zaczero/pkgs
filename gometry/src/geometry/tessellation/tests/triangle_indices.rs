//! The index sink must select the same source records, in the same order, as
//! the unrefined polygon publishers, without compacting their open rings.

use super::super::TriangleMeshMethod::{self, Auto, Constrained, Earcut};
use super::{
    CdtRefinement, CoordinateAxes, ExpansionBudget, GENERATED_ITEM_LIMIT, MOrdinate, MultiMember,
    MultiPolygon, Point, Shape, ZOrdinate, polygon, xy,
};

fn indices(shape: &Shape, method: TriangleMeshMethod) -> Vec<i64> {
    let mut budget = ExpansionBudget::new("mesh", "method");
    let mut output = Vec::new();
    shape
        .append_triangle_indices(method, 0, &mut output, &mut budget)
        .unwrap();
    assert_eq!(output.len() % 3, 0);
    assert_eq!(budget.used(), (output.len() / 3).checked_mul(4).unwrap());
    output
}

#[test]
fn triangle_indices_keep_touching_components_distinct_only_for_earcut() {
    let point = |x, y, z, m| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)));
    let vertices = [
        point(-0.0, 0.0, 1.0, 10.0),
        point(0.0, 0.0, 2.0, 20.0), // the first edge has zero XY length
        point(2.0, 0.0, 3.0, 30.0),
        point(0.0, 2.0, 4.0, 40.0),
        point(0.0, 0.0, 5.0, 50.0), // same XY in another component
        point(-2.0, 0.0, 6.0, 60.0),
        point(0.0, -2.0, 7.0, 70.0),
    ];
    let shape = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XYZM, vec![
            MultiMember::Value(polygon(vertices[..4].to_vec(), vec![])),
            MultiMember::Empty,
            MultiMember::Value(polygon(vertices[4..].to_vec(), vec![])),
        ])
        .unwrap(),
    );
    assert_eq!(indices(&shape, Earcut), [0, 2, 3, 4, 5, 6]);
    let faces = indices(&shape, Constrained);
    assert_eq!(indices(&shape, Auto), faces);
    assert_eq!(faces.len(), 6);
    assert_eq!(faces.iter().filter(|&&index| index == 0).count(), 2);
    let packed = shape
        .constrained_delaunay_vertices(CdtRefinement::Off)
        .unwrap();
    assert_eq!(packed.len(), 8);
    for (face, &[a, b, c, closure]) in faces
        .as_chunks::<3>()
        .0
        .iter()
        .zip(packed.as_chunks::<4>().0)
    {
        assert_eq!(a, closure);
        assert_eq!(face.map(|index| vertices[index as usize]), [a, b, c]);
    }
}

#[test]
fn triangle_indices_keep_ring_slots_after_cleaning_and_hole_bridging() {
    let shell = vec![
        xy(0.0, 0.0),
        xy(0.0, 6.0),
        xy(6.0, 6.0),
        xy(6.0, 0.0),
        xy(3.0, 0.0),
        xy(0.0, 0.0),
        xy(0.0, 0.0),
    ];
    let simple = Shape::Polygon(polygon(shell.clone(), vec![]));
    let mut faces = indices(&simple, Auto);
    assert_eq!(faces, indices(&simple, Earcut));
    assert_eq!(faces.len(), 6);
    assert!(faces.iter().all(|index| (0..4).contains(index)));
    let hole = vec![xy(1.0, 1.0), xy(5.0, 1.0), xy(5.0, 5.0), xy(1.0, 5.0)];
    let vertices = [shell[..6].to_vec(), hole.clone()].concat();
    let donut = Shape::Polygon(polygon(shell, vec![hole]));
    let constrained = indices(&donut, Auto);
    assert_eq!(constrained, indices(&donut, Constrained));
    assert!(constrained.contains(&4), "CDT keeps the collinear site");
    assert!(!constrained.contains(&5), "CDT selects the first XY");
    let mut budget = ExpansionBudget::new("mesh", "method");
    donut
        .append_triangle_indices(Earcut, 6, &mut faces, &mut budget)
        .unwrap();
    let packed = donut.polygon_triangle_vertices().unwrap();
    assert_eq!(budget.used(), packed.len());
    assert_eq!(packed.len(), 8 * 4);
    assert_eq!(faces.len(), 6 + 8 * 3);
    for (face, &[a, b, c, _]) in faces[6..]
        .as_chunks::<3>()
        .0
        .iter()
        .zip(packed.as_chunks::<4>().0)
    {
        assert_eq!(face.map(|index| vertices[index as usize - 6]), [a, b, c]);
    }
}

#[test]
fn triangle_indices_skip_all_empty_members_and_admit_before_output() {
    let empty = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XY, vec![
            MultiMember::Empty,
            MultiMember::Empty,
        ])
        .unwrap(),
    );
    assert!(
        empty
            .constrained_delaunay_vertices(CdtRefinement::Off)
            .unwrap()
            .is_empty()
    );
    let triangle = Shape::Polygon(polygon(
        vec![xy(0.0, 0.0), xy(1.0, 0.0), xy(0.0, 1.0)],
        vec![],
    ));
    for method in [Auto, Earcut, Constrained] {
        assert!(indices(&empty, method).is_empty());
        let mut budget = ExpansionBudget::new("mesh", "method");
        budget.add(GENERATED_ITEM_LIMIT - 3).unwrap();
        let mut output = Vec::new();
        triangle
            .append_triangle_indices(method, 0, &mut output, &mut budget)
            .unwrap_err();
        assert_eq!(output.capacity(), 0);
        assert_eq!(budget.remaining(), 3);
    }
}

#[test]
fn triangle_indices_auto_never_retries_invalid_constraints_as_independent_parts() {
    use crate::error::ErrorKind;
    use crate::geometry::GeometryErrorKind;

    let part = polygon(vec![xy(0.0, 0.0), xy(1.0, 0.0), xy(0.0, 1.0)], vec![]);
    let shape = Shape::MultiPolygon(vec![part.clone(), part].into());
    assert_eq!(indices(&shape, Earcut).len(), 6);
    let mut budget = ExpansionBudget::new("mesh", "method");
    let mut output = Vec::new();
    let error = shape
        .append_triangle_indices(Auto, 0, &mut output, &mut budget)
        .unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::Geometry(GeometryErrorKind::Triangulation(message)) if message.as_ref() == "polygon shells touch or overlap")
    );
    assert!(output.is_empty());
    assert_eq!(budget.used(), 0);
}
