//! Actual representative entry paths over normal arcs and directed regions.

use super::*;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{GeometryKind, Ring};

fn cap(side: SurfaceSide) -> Shape {
    Shape::Polygon(crate::geometry::Polygon::surface(
        SurfaceRing::new(
            Ring::closed(
                [(0.0, 80.0), (90.0, 80.0), (180.0, 80.0), (270.0, 80.0)]
                    .map(|(x, y)| Point::new_raw_xy(x, y))
                    .to_vec(),
            )
            .unwrap(),
            side,
        ),
        Vec::new(),
    ))
}

fn covered(source: &Shape, point: Point) -> bool {
    !super::super::spherical_relate(source, &Shape::Point(point), GeographicFrame::crs84())
        .unwrap()
        .is_disjoint()
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn normal_arc_representative_is_not_a_cartesian_chord_midpoint() {
    let source = crate::io::parse_wkt("LINESTRING(-45 60,45 60)").unwrap();
    assert!(!covered(&source, Point::new_raw_xy(0.0, 60.0)));
    let output = crate::geometry::point_on_surface_in_domain(
        &source,
        TopologyDomain::Spherical(GeographicFrame::crs84()),
    )
    .unwrap();
    let Shape::Point(point) = output else {
        panic!("normal arc has a representative")
    };
    assert!(covered(&source, point));
    assert_eq!(CoordinateAxes::from_point(point), CoordinateAxes::XY);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn normal_area_representatives_respect_poles_complements_and_dimensional_priority() {
    let frame = GeographicFrame::crs84();
    for side in [SurfaceSide::Left, SurfaceSide::Right] {
        let source = cap(side);
        let Shape::Point(point) =
            crate::geometry::point_on_surface_in_domain(&source, TopologyDomain::Spherical(frame))
                .unwrap()
        else {
            panic!("nonempty normal region has a representative")
        };
        assert!(covered(&source, point));
    }
    let area = cap(SurfaceSide::Left);
    let mixed = Shape::geometry_collection(vec![
        area.clone(),
        crate::io::parse_wkt("LINESTRING(-45 -60,45 -60)").unwrap(),
        Shape::Point(Point::new_raw_xy(0.0, 0.0)),
    ])
    .unwrap();
    let Shape::Point(point) =
        crate::geometry::point_on_surface_in_domain(&mixed, TopologyDomain::Spherical(frame))
            .unwrap()
    else {
        panic!("mixed support has a representative")
    };
    assert!(
        covered(&area, point),
        "lower dimensions do not replace occupied area"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn normal_representatives_keep_full_empty_and_point_neutral_results() {
    let frame = GeographicFrame::crs84();
    let full = Shape::Polygon(crate::geometry::Polygon::full());
    let Shape::Point(point) = spherical_point_on_surface(&full, frame).unwrap() else {
        panic!("Full has a finite representative");
    };
    assert!(covered(&full, point));
    let empty = Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XYZM);
    let output = spherical_point_on_surface(&empty, frame).unwrap();
    assert!(output.is_empty());
    assert!(matches!(output, Shape::Empty(GeometryKind::Point, _)));
    let point = Point::new_raw_xy(30.0, 20.0);
    assert_eq!(
        spherical_point_on_surface(&Shape::Point(point), frame).unwrap(),
        Shape::Point(point)
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native PROJ and spherical construction"
)]
fn packed_normal_representatives_preserve_gathered_missing_rows_and_model() {
    use crate::crs::frame::Frame;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, ValidityMask};

    let source = crate::io::parse_wkt("LINESTRING(-45 60,45 60)").unwrap();
    let southern = crate::io::parse_wkt("LINESTRING(-45 -60,45 -60)").unwrap();
    let frame = Frame::new(Some("OGC:CRS84".into()), None).unwrap();
    let space = Space::new(frame, GeometryModel::Spherical).unwrap();
    let masked = crate::PyGeometryArray::from_shapes(
        vec![source.clone(), source.clone(), southern.clone()],
        space,
    )
    .unwrap()
    .with_missing_mask(Some(ValidityMask::from_sparse(3, &[1]).unwrap()))
    .unwrap();
    let gathered = masked.gather_logical_rows(&[2, 1, 0, 2]).unwrap();
    assert!(matches!(
        gathered.storage(),
        GeometryArrayStorage::Packed(PackedStorage::Lines { .. })
    ));
    crate::test_support::initialize_python();
    let output = pyo3::Python::attach(|py| gathered.point_on_surface_unary_packed(py)).unwrap();
    assert_eq!(output.len(), 4);
    assert_eq!(output.frame.model(), GeometryModel::Spherical);
    assert!(matches!(
        output.storage(),
        GeometryArrayStorage::Packed(PackedStorage::Points { .. })
    ));
    for (index, row) in output.row_operation().rows_with_missing(|| ()).enumerate() {
        match row {
            crate::array::ArrayRow::Missing { .. } => assert_eq!(index, 1),
            crate::array::ArrayRow::Present(present) => {
                assert_ne!(index, 1);
                let original = if index == 2 { &source } else { &southern };
                assert!(covered(original, present.row().point().unwrap()));
            },
        }
    }
}
