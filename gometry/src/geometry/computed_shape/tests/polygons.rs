use super::*;
use crate::geometry::publish_stored_computed_shape;
use crate::geometry::types::SurfaceSide;

#[rstest::rstest]
#[case::raw(publish_raw_computed_shape)]
#[case::stored(publish_stored_computed_shape)]
fn chain_publication_preserves_each_selected_ring_and_full(
    #[case] publish: fn(&Shape, GeographicFrame, &'static str) -> crate::error::Result<Shape>,
) {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(
        "POLYGON((10 10,20 10,20 20,10 20,10 10),(12 12,18 12,18 18,12 18,12 12))",
    )
    .unwrap() else {
        unreachable!()
    };
    for sides in [[SurfaceSide::Left, SurfaceSide::Right], [
        SurfaceSide::Right,
        SurfaceSide::Left,
    ]] {
        let selected = Shape::Polygon(polygon.clone().with_surface_sides(sides.to_vec()).unwrap());
        let Shape::Polygon(output) =
            publish(&selected, GeographicFrame::crs84(), "selected publication").unwrap()
        else {
            panic!("ring publication retains the polygon");
        };
        assert_eq!(output.ring_interior(0), Some(sides[0]));
        assert_eq!(output.ring_interior(1), Some(sides[1]));
    }
    let full = Shape::Polygon(Polygon::full());
    assert_eq!(
        publish(&full, GeographicFrame::crs84(), "selected publication").unwrap(),
        full
    );
}

#[rstest::rstest]
#[case::planar(None)]
#[case::left(Some(SurfaceSide::Left))]
#[case::right(Some(SurfaceSide::Right))]
fn polygon_edge_roles_preserve_clip_fragments_and_publish_bisectors(
    #[case] side: Option<SurfaceSide>,
) {
    let source = Polygon::new(
        Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(370.0, 0.0),
                Point::new_raw_xy(0.0, 5.0),
                Point::new_raw_xy(250.0, 10.0),
                Point::new_raw_xy(250.0, 30.0),
                Point::new_raw_xy(370.0, 0.0),
            ])
            .unwrap(),
        )
        .unwrap(),
        Vec::new(),
    );
    let source = if let Some(side) = side {
        source.with_surface_sides(vec![side]).unwrap()
    } else {
        source
    };
    let mut budget = ExpansionBudget::new("voronoi", "computed edges");
    let output = publish_polygon_with_edge_roles(
        &source,
        &[vec![false, true, true, false]],
        GeographicFrame::crs84(),
        &mut budget,
    )
    .unwrap();
    assert_eq!(output.ring_interior(0), source.ring_interior(0));
    assert_eq!(
        output.shell().unwrap().coords().iter().collect::<Vec<_>>(),
        [
            Point::new_raw_xy(370.0, 0.0),
            Point::new_raw_xy(0.0, 5.0),
            Point::new_raw_xy(125.0, 7.5),
            Point::new_raw_xy(250.0, 10.0),
            Point::new_raw_xy(250.0, 30.0),
            Point::new_raw_xy(370.0, 0.0),
        ]
    );
}

#[test]
fn boundary_free_full_survives_edge_role_publication() {
    let mut budget = ExpansionBudget::new("coverage_simplify", "computed edges");
    let output = publish_polygon_with_edge_roles(
        &Polygon::full(),
        &[],
        GeographicFrame::crs84(),
        &mut budget,
    )
    .unwrap();
    assert_eq!(output, Polygon::full());
}
