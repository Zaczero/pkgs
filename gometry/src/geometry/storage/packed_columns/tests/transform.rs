use super::*;
use crate::crs::TransformOptions;
use crate::crs::frame::Frame;
use crate::geometry::space::GeometryModel;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_vertex_conversion_retains_nullable_gathered_records_without_refinement() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let coordinates = CoordSeq::try_from_vecs(
        vec![20_000_000.0, -20_000_000.0, 0.0, 1_000.0],
        vec![0.0; 4],
        Some(vec![13.0, 17.0, 23.0, 29.0]),
        Some(vec![2.0, 7.0, 11.0, 19.0]),
    )
    .unwrap();
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Lines {
            coords: Arc::new(coordinates),
            offsets: CsrOffsetColumn::try_new(vec![0, 2, 4], 4).unwrap(),
            row_map: gather_map(vec![0, 1, 0, 1], 2),
        }),
        Some(ValidityMask::from_vec(4, vec![false, true, false, false]).unwrap()),
        StorageLayout::LogicalRows,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target.clone(),
        TransformOptions::default(),
    )
    .unwrap();
    let mapped = transform.transform_vertices_rows(&source).unwrap();
    assert_eq!(mapped.len(), 4);
    assert_eq!(mapped.missing(), source.missing());
    assert_eq!(transform.target(), &target);
    let Some(PackedColumns::Lines(lines)) = mapped.packed_columns() else {
        panic!("vertex conversion retains packed line storage");
    };
    assert_eq!(lines.row_window(0).len(), 2);
    assert!(lines.row_window(1).is_empty());
    assert_eq!(lines.row_window(2).len(), 2);
    assert_eq!(lines.row_window(3).len(), 2);
    assert_eq!(lines.coords().zs().unwrap(), &[
        13.0, 17.0, 13.0, 17.0, 23.0, 29.0
    ]);
    assert_eq!(lines.coords().ms().unwrap(), &[
        2.0, 7.0, 2.0, 7.0, 11.0, 19.0
    ]);
    // Inverse spherical Mercator: x / 6378137, expressed in degrees.
    let longitude = (20_000_000.0_f64 / 6_378_137.0).to_degrees();
    assert!((lines.coords().point_at(0).x - longitude).abs() < 1.0e-10);
    assert!((lines.coords().point_at(1).x + longitude).abs() < 1.0e-10);
    assert_eq!(lines.coords().point_at(0), lines.coords().point_at(2));
    assert_eq!(lines.coords().point_at(1), lines.coords().point_at(3));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_vertex_conversion_keeps_empty_missing_and_full_distinct() {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::new(source_space.frame().clone(), GeometryModel::Chart).unwrap();
    let storage = PyGeometryArray::storage_from_shapes(vec![
        Shape::Polygon(Polygon::full()),
        Shape::Empty(crate::geometry::GeometryKind::Polygon, CoordinateAxes::XY),
        Shape::Polygon(Polygon::full()),
    ])
    .unwrap();
    let source = packed_owner(
        storage,
        Some(ValidityMask::from_vec(3, vec![false, false, true]).unwrap()),
        StorageLayout::LogicalRows,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let mapped = transform.transform_vertices_rows(&source).unwrap();
    let rows: Vec<_> = mapped
        .logical_rows()
        .map(|row| match row {
            crate::geometry::storage::LogicalRow::Missing { .. } => None,
            crate::geometry::storage::LogicalRow::Present { row, .. } => {
                Some(row.with_shape(Clone::clone).unwrap())
            },
        })
        .collect();
    assert!(matches!(&rows[0], Some(Shape::Polygon(polygon)) if polygon.is_full()));
    assert!(matches!(&rows[1], Some(Shape::Empty(..))));
    assert_eq!(rows[2], None);
}

#[rstest::rstest]
#[case::packed(true)]
#[case::mixed(false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn vertex_conversion_reports_earlier_full_before_later_coordinate_failure(#[case] packed: bool) {
    let source_space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let shapes = vec![
        Shape::Polygon(Polygon::full()),
        crate::io::parse_wkt("POLYGON ((0 100,1 100,1 101,0 100))").unwrap(),
    ];
    let storage = if packed {
        PyGeometryArray::storage_from_shapes(shapes).unwrap()
    } else {
        GeometryArrayStorage::Mixed(shapes)
    };
    let source = packed_owner(storage, None, StorageLayout::LogicalRows);
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let crate::error::BatchError::Row { row, error } =
        transform.transform_vertices_rows(&source).unwrap_err()
    else {
        panic!("a row failure retains its logical index");
    };
    assert_eq!(row, 0);
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::FullRequiresGeographicSpace)
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_vertex_conversion_preserves_compact_point_missing_positions() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Points {
            coords: Arc::new(
                CoordSeq::try_from_vecs(
                    vec![1.0, -2.0],
                    vec![0.0, 0.0],
                    Some(vec![31.0, 37.0]),
                    Some(vec![-0.0, 41.0]),
                )
                .unwrap(),
            ),
            row_map: RowSelection::Identity,
        }),
        Some(ValidityMask::from_vec(4, vec![true, false, true, false]).unwrap()),
        StorageLayout::PresentOnly,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let output = transform.transform_vertices_rows(&source).unwrap();
    assert_eq!(output.len(), 4);
    assert_eq!(output.missing(), source.missing());
    let Some(PackedColumns::Points(points)) = output.packed_columns() else {
        panic!("compact points retain packed storage");
    };
    assert_eq!(points.coords().len(), 2);
    let first = points.coords().point_at(0);
    let second = points.coords().point_at(1);
    assert!((first.x - 111_319.490_793_273_57).abs() < 1.0e-7);
    assert!((second.x + 222_638.981_586_547_13).abs() < 1.0e-7);
    assert_eq!(first.z(), Some(31.0));
    assert_eq!(second.z(), Some(37.0));
    assert_eq!(first.m().unwrap().to_bits(), (-0.0_f64).to_bits());
    assert_eq!(second.m(), Some(41.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_vertex_conversion_uses_geocentric_z_for_two_dimensional_horizontal_output() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Points {
            coords: Arc::new(
                CoordSeq::try_from_vecs(
                    vec![4_517_590.878_848_932; 2],
                    vec![0.0; 2],
                    Some(vec![0.0, 4_487_348.408_865_919]),
                    None,
                )
                .unwrap(),
            ),
            row_map: RowSelection::Identity,
        }),
        None,
        StorageLayout::LogicalRows,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let output = transform.transform_vertices_rows(&source).unwrap();
    let Some(PackedColumns::Points(points)) = output.packed_columns() else {
        panic!("point conversion retains packed point storage");
    };
    // The second Cartesian point lies on WGS84 at latitude 45 degrees.
    // Its otherwise identical zero-Z control lies in the equatorial plane.
    assert!(points.coords().point_at(0).y.abs() < 1.0e-9);
    assert!((points.coords().point_at(1).y - 45.0).abs() < 1.0e-9);
    let equatorial_height = 4_517_590.878_848_932 - 6_378_137.0;
    assert!((points.coords().point_at(0).z().unwrap() - equatorial_height).abs() < 1.0e-6);
    assert!(points.coords().point_at(1).z().unwrap().abs() < 1.0e-6);
}

#[rstest::rstest]
#[case::geocentric_target("EPSG:4979", "EPSG:4978", 0.0)]
#[case::geocentric_source("EPSG:4978", "EPSG:4326", 6_378_137.0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_geocentric_conversion_requires_physical_z_at_the_logical_row(
    #[case] source_crs: &'static str,
    #[case] target_crs: &'static str,
    #[case] x: f64,
) {
    let source_space = Space::planar(Frame::Crs(crs_arc_static(source_crs)));
    let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Points {
            coords: Arc::new(CoordSeq::try_from_vecs(vec![x], vec![0.0], None, None).unwrap()),
            row_map: RowSelection::Identity,
        }),
        Some(ValidityMask::from_vec(2, vec![true, false]).unwrap()),
        StorageLayout::PresentOnly,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let crate::error::BatchError::Row { row, error } =
        transform.transform_vertices_rows(&source).unwrap_err()
    else {
        panic!("missing physical Z retains the logical input row");
    };
    assert_eq!(row, 1);
    assert!(
        matches!(
            error.kind(),
            crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { from, to, .. })
                if from.as_ref() == source_crs && to.as_ref() == target_crs
        ),
        "the logical-row failure retains its ordinary CRS operation context: {error:?}"
    );
    assert!(error.to_string().contains("present physical Z"));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_geocentric_conversion_consumes_declared_height_and_keeps_layout() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4979")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Points {
            coords: Arc::new(
                CoordSeq::try_from_vecs(
                    vec![0.0],
                    vec![0.0],
                    Some(vec![1_000.0]),
                    Some(vec![17.0]),
                )
                .unwrap(),
            ),
            row_map: RowSelection::Identity,
        }),
        Some(ValidityMask::from_vec(2, vec![true, false]).unwrap()),
        StorageLayout::PresentOnly,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let output = transform.transform_vertices_rows(&source).unwrap();
    assert_eq!(output.len(), 2);
    assert_eq!(output.missing(), source.missing());
    let Some(PackedColumns::Points(points)) = output.packed_columns() else {
        panic!("geocentric point output retains packed columns");
    };
    assert_eq!(points.coords().axes(), CoordinateAxes::XYZM);
    let point = points.coords().point_at(0);
    assert!((point.x - 6_379_137.0).abs() < 1.0e-6);
    assert!(point.y.abs() < 1.0e-9);
    assert!(point.z().unwrap().abs() < 1.0e-6);
    assert_eq!(point.m(), Some(17.0));
}

#[rstest::rstest]
#[case::xy(None)]
#[case::carried_z(Some(12_345.0))]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_geocentric_target_rejects_two_dimensional_source_metadata(#[case] z: Option<f64>) {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
    let source = packed_owner(
        GeometryArrayStorage::Packed(PackedStorage::Points {
            coords: Arc::new(
                CoordSeq::try_from_vecs(vec![0.0], vec![0.0], z.map(|z| vec![z]), None).unwrap(),
            ),
            row_map: RowSelection::Identity,
        }),
        None,
        StorageLayout::LogicalRows,
    );
    let error = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .map_err(crate::error::BatchError::Batch)
    .and_then(|transform| transform.transform_vertices_rows(&source))
    .unwrap_err();
    let crate::error::BatchError::Batch(error) = error else {
        panic!("the source CRS declaration is an operation-wide admission failure");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
    ));
    assert!(error.to_string().contains("three-dimensional source CRS"));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn packed_identity_vertex_conversion_keeps_earlier_target_admission_error() {
    let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::new(source_space.frame().clone(), GeometryModel::Spherical).unwrap();
    let source = packed_owner(
        PyGeometryArray::storage_from_shapes(vec![
            crate::io::parse_wkt("LINESTRING (0 0,180 0)").unwrap(),
            crate::io::parse_wkt("LINESTRING (0 100,1 100)").unwrap(),
        ])
        .unwrap(),
        None,
        StorageLayout::LogicalRows,
    );
    let transform = crate::crs::SpaceCoordinateTransform::new(
        &source_space,
        target,
        TransformOptions::default(),
    )
    .unwrap();
    let crate::error::BatchError::Row { row, error } =
        transform.transform_vertices_rows(&source).unwrap_err()
    else {
        panic!("target admission retains the logical error row");
    };
    assert_eq!(row, 0);
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
    ));
}
