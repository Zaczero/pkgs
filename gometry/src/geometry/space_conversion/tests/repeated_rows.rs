//! Shared continuum images retain row identity, fields and failure order.

use std::sync::Arc;

use super::*;
use crate::geometry::storage::ValidityMask;
use crate::geometry::types::{CoordWindow, MColumn, Ring, SharedSlice, SurfaceRing, SurfaceSide};

fn mercator() -> SpaceShapeTransform {
    let map = SpaceShapeTransform::new(
        &Space::planar(Frame::Crs(crs_arc_static("EPSG:4326"))),
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        None,
        false,
    )
    .unwrap();
    assert!(map.coordinates.is_raw_web_mercator_forward());
    map
}

fn rows(values: &[Option<Shape>]) -> ArrayRows {
    ArrayRows::admit(
        Arc::new(GeometryArrayStorage::Mixed(
            values.iter().filter_map(Clone::clone).collect(),
        )),
        ValidityMask::from_vec(values.len(), values.iter().map(Option::is_none).collect()),
        StorageLayout::PresentOnly,
    )
    .unwrap()
}

fn value(rows: &ArrayRows, logical: usize) -> Option<Shape> {
    match rows.logical_row(logical).unwrap() {
        LogicalRow::Missing { .. } => None,
        LogicalRow::Present { row, .. } => Some(row.to_shape().unwrap()),
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn gathered_shared_rows_reuse_complete_images_without_aliasing_fields_or_windows() {
    let map = mercator();
    let line = |text| crate::io::parse_wkt(text).unwrap();
    let first = line("LINESTRING ZM (-179.9 10 3 7,179.8 10.1 4 8)");
    let equal = line("LINESTRING ZM (-179.9 10 3 7,179.8 10.1 4 8)");
    let Shape::LineString(shared) = &first else {
        panic!("test input must be a line");
    };
    let columns = shared.as_coords().column_arcs();
    let replace_fields = |z, m| {
        let coord =
            CoordSeq::from_shared_columns(columns.xs.clone(), columns.ys.clone(), z, m).unwrap();
        Shape::LineString(LineSeq::try_new(coord).unwrap())
    };
    let z = replace_fields(
        Some(SharedSlice::from_vec(vec![9., 10.])),
        columns.ms.clone(),
    );
    let m = replace_fields(
        columns.zs.clone(),
        Some(MColumn::Shared(SharedSlice::from_vec(vec![50., 60.]))),
    );
    let Shape::LineString(parent) = line("LINESTRING ZM (0 1 3 4,1 2 4 5,2 3 5 6)") else {
        panic!("test input must be a line");
    };
    let window = |range| {
        Shape::LineString(LineSeq::row_view(
            parent.as_coords(),
            CoordWindow::checked(range, parent.len()).unwrap(),
        ))
    };
    let polygon = line("POLYGON ((179.7 9.9,-179.7 9.9,-179.7 10.2,179.7 9.9))");
    let source = rows(&[
        Some(first),
        Some(polygon),
        None,
        Some(equal),
        Some(z),
        Some(m),
        Some(window(0..2)),
        Some(window(1..3)),
    ]);
    let selection = [7, 6, 3, 4, 5, 0, 1, 2, 0, 1];
    let source = source.select(selection.into_iter()).unwrap();
    let expected = (0..source.len())
        .map(|i| value(&source, i).map(|shape| map.transform(&shape).unwrap()))
        .collect::<Vec<_>>();
    assert_ne!(expected[0], expected[1]);
    assert_ne!(expected[3], expected[4]);
    assert_ne!(expected[4], expected[5]);
    let result = map.transform_rows(&source).unwrap();
    drop(source);
    let actual = (0..result.len())
        .map(|i| value(&result, i))
        .collect::<Vec<_>>();
    drop(result);
    assert_eq!(actual, expected);

    // Distinguish a real reuse from independent scalar calls yielding equal bytes.
    let (Some(Shape::LineString(a)), Some(Shape::LineString(b))) = (&actual[5], &actual[8]) else {
        panic!("gathered rows must be lines");
    };
    let key = a.as_coords().shared_point_run_key().unwrap();
    assert_eq!(Some(key), b.as_coords().shared_point_run_key());
    let (Some(Shape::Polygon(a)), Some(Shape::Polygon(b))) = (&actual[6], &actual[9]) else {
        panic!("gathered rows must be polygons");
    };
    assert!(a.shares_boundary_records(b));
}

#[test]
fn boundary_identity_includes_region_variant_and_selected_sides() {
    let Shape::Polygon(planar) = crate::io::parse_wkt("POLYGON ((0 0,4 0,0 4,0 0))").unwrap()
    else {
        panic!("test input must be a polygon");
    };
    let shell: Ring = planar.shell().unwrap().clone();
    let surface = |side| Polygon::surface(SurfaceRing::new(shell.clone(), side), Vec::new());
    let left = surface(SurfaceSide::Left);
    let right = surface(SurfaceSide::Right);
    assert!(left.shares_boundary_records(&left.clone()));
    assert!(!left.shares_boundary_records(&right));
    assert!(!left.shares_boundary_records(&planar));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn first_failing_row_is_reported_after_successful_reuse_and_missing_rows() {
    let map = mercator();
    let good = crate::io::parse_wkt("LINESTRING (1 10,2 11)").unwrap();
    let bad = crate::io::parse_wkt("LINESTRING (1 91,2 92)").unwrap();
    let expected = map.transform(&bad).unwrap_err();
    let source = rows(&[Some(good), Some(bad), None]);
    let source = source.select([0, 2, 0, 1, 1].into_iter()).unwrap();
    let Err(BatchError::Row { row, error }) = map.transform_rows(&source) else {
        panic!("the first inadmissible logical row must fail");
    };
    assert_eq!(row, 3);
    assert_eq!(
        std::mem::discriminant(error.kind()),
        std::mem::discriminant(expected.kind())
    );
    assert_eq!(error.to_string(), expected.to_string());
}
