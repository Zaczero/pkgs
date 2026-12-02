use std::ffi::CStr;

use pyo3::prelude::*;
use rstest::rstest;

use crate::GeometryKind;
use crate::geometry::space::{GeometryModel, SpaceRequest};
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage};
use crate::py::errors::{GeometryError, InvalidGeometryError};
use crate::py::functions::constructors::build_polygon;
use crate::py::functions::constructors::builders::build_geometry_array;

#[rstest]
#[case::line(
    GeometryKind::LineString,
    c"__import__('numpy').array([[(1,2,3,4), (5,6,7,8)]], dtype='float64')",
    "LINESTRING ZM (1 2 3 4, 5 6 7 8)"
)]
#[case::points(
    GeometryKind::MultiPoint,
    c"__import__('numpy').array([[(1,2,3,4), (5,6,7,8)]], dtype='float64')",
    "MULTIPOINT ZM ((1 2 3 4), (5 6 7 8))"
)]
#[case::polygon(
    GeometryKind::Polygon,
    c"__import__('numpy').array([[(1,2,3,4), (5,6,7,8), (9,10,11,12)]], dtype='float64')",
    "POLYGON ZM ((1 2 3 4, 5 6 7 8, 9 10 11 12, 1 2 3 4))"
)]
#[case::lines(
    GeometryKind::MultiLineString,
    c"__import__('numpy').array([[[(1,2,3,4), (5,6,7,8)]]], dtype='float64')",
    "MULTILINESTRING ZM ((1 2 3 4, 5 6 7 8))"
)]
#[case::polygons(
    GeometryKind::MultiPolygon,
    c"__import__('numpy').array([[[[(1,2,3,4), (5,6,7,8), (9,10,11,12)]]]], dtype='float64')",
    "MULTIPOLYGON ZM (((1 2 3 4, 5 6 7 8, 9 10 11 12, 1 2 3 4)))"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn coordinate_factories_own_xyzm_rows(
    #[case] kind: GeometryKind,
    #[case] expression: &CStr,
    #[case] expected: &str,
    #[values(false, true)] iterable: bool,
) {
    crate::test_support::initialize_python();
    let array = Python::attach(|py| {
        let values = py.eval(expression, None, None).expect("coordinate fixture");
        let values = if iterable {
            values.call_method0("tolist").expect("iterable fixture")
        } else {
            values
        };
        build_geometry_array(&values, SpaceRequest::default(), kind).expect("construct rows")
    });
    let shape = array
        .row_operation()
        .present_rows()
        .next()
        .expect("one present row")
        .row()
        .to_shape()
        .expect("materialize owned row");
    assert_eq!(array.len(), 1);
    assert_eq!(
        shape,
        crate::io::parse_wkt(expected).expect("expected shape")
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn polygon_shell_error_precedes_holes_provider_error() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let shell = py
            .eval(c"[(1, 2), (3, 4)]", None, None)
            .expect("short shell");
        let holes = py
            .eval(c"(1 / x for x in [0])", None, None)
            .expect("holes provider");
        let error = build_polygon(
            py,
            Some(&shell),
            Some(&holes),
            None,
            None,
            None,
            None,
            SpaceRequest::default(),
        )
        .expect_err("short shell is rejected before advancing holes");
        assert!(error.is_instance_of::<InvalidGeometryError>(py));
        assert!(error.to_string().contains("polygon ring"));
    });
}

#[rstest]
#[case::planar(GeometryModel::Planar)]
#[case::chart(GeometryModel::Chart)]
#[case::spherical(GeometryModel::Spherical)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn raw_polygon_and_buffer_factory_admit_directed_boundaries(#[case] model: GeometryModel) {
    use crate::geometry::types::{PolygonRegion, SurfaceSide};
    use crate::py::functions::constructors::build_multi_polygon;
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let space = crate::Space::new(
            crate::Frame::new(Some("EPSG:4326".into()), Some(2020.25)).unwrap(),
            model,
        )
        .unwrap();
        let shell = py.eval(c"[(0,0),(4,0),(4,4),(0,4)]", None, None).unwrap();
        let holes = py.eval(c"[[(1,1),(1,2),(2,2),(2,1)]]", None, None).unwrap();
        let scalar = build_polygon(
            py,
            Some(&shell),
            Some(&holes),
            None,
            None,
            None,
            None,
            SpaceRequest::Complete(space.clone()),
        )
        .unwrap();
        let values = py.eval(
            c"__import__('numpy').array([[[[0,0],[4,0],[4,4],[0,4]],[[1,1],[1,2],[2,2],[2,1]]]], dtype='float64')",
            None, None,
        ).unwrap();
        let array = build_geometry_array(
            &values,
            SpaceRequest::Complete(space.clone()),
            GeometryKind::Polygon,
        )
        .unwrap();
        let multipart =
            build_multi_polygon(py, Some(&values), SpaceRequest::Complete(space.clone())).unwrap();
        let multipart_values = values.call_method1("reshape", ((1, 1, 2, 4, 2),)).unwrap();
        let multipart_array = build_geometry_array(
            &multipart_values,
            SpaceRequest::Complete(space.clone()),
            GeometryKind::MultiPolygon,
        )
        .unwrap();
        assert_eq!(scalar.frame, space);
        assert_eq!(array.frame, space);
        assert_eq!(multipart.frame, space);
        assert_eq!(multipart_array.frame, space);
        let mut shapes = vec![
            scalar.shape.shape().clone(),
            array.geometry_at(0).unwrap().shape.shape().clone(),
        ];
        for shape in [
            multipart.shape.shape().clone(),
            multipart_array
                .geometry_at(0)
                .unwrap()
                .shape
                .shape()
                .clone(),
        ] {
            let crate::Shape::MultiPolygon(polygons) = shape else {
                panic!("multipart polygon input")
            };
            assert_eq!(polygons.len(), 1);
            shapes.push(crate::Shape::Polygon(polygons.first().unwrap().clone()));
        }
        for shape in shapes {
            let crate::Shape::Polygon(polygon) = shape else {
                panic!("coordinate input remains a polygon");
            };
            assert_eq!(polygon.is_surface(), model != GeometryModel::Planar);
            if model != GeometryModel::Planar {
                let PolygonRegion::Surface { shell, holes } = polygon.region else {
                    panic!("geographic input must retain directed selection");
                };
                assert_eq!(shell.interior, SurfaceSide::Left);
                assert_eq!(holes.len(), 1);
                assert_eq!(holes.first().unwrap().interior, SurfaceSide::Left);
            }
        }
    });
}

#[rstest]
#[case::chart(GeometryModel::Chart)]
#[case::spherical(GeometryModel::Spherical)]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn inferred_factory_space_admits_raw_rings_without_reselecting_native_regions(
    #[case] model: GeometryModel,
    #[values(false, true)] native_first: bool,
) {
    use pyo3::IntoPyObjectExt as _;
    use pyo3::types::PyList;

    use crate::geometry::types::{PolygonRegion, SurfaceRing, SurfaceSide};
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let space = crate::Space::new(
            crate::Frame::new(Some("EPSG:4326".into()), Some(2020.25)).unwrap(),
            model,
        )
        .unwrap();
        let native = crate::Polygon::surface(
            SurfaceRing::new(
                crate::Ring::closed(vec![
                    crate::Point::new_raw_xy(0.0, 0.0),
                    crate::Point::new_raw_xy(3.0, 0.0),
                    crate::Point::new_raw_xy(0.0, 3.0),
                ])
                .unwrap(),
                SurfaceSide::Right,
            ),
            Vec::new(),
        );
        let native = crate::Typed(crate::PyGeometry::with_frame(
            crate::Shape::Polygon(native),
            space.clone(),
        ))
        .into_py_any(py)
        .unwrap();
        let raw = py.eval(c"[(10,10),(12,10),(10,12)]", None, None).unwrap();
        let values = if native_first {
            vec![native.bind(py).clone(), raw]
        } else {
            vec![raw, native.bind(py).clone()]
        };
        let values = PyList::new(py, values).unwrap();
        let array =
            build_geometry_array(&values, SpaceRequest::Infer, GeometryKind::Polygon).unwrap();
        assert_eq!(array.frame, space);
        assert!(matches!(
            array.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. })
        ));
        let native_row = usize::from(!native_first);
        for row in 0..2 {
            let geometry = array.geometry_at(row).unwrap();
            let crate::Shape::Polygon(polygon) = geometry.shape.shape() else {
                panic!("polygon row")
            };
            let PolygonRegion::Surface { shell, .. } = &polygon.region else {
                panic!("surface row")
            };
            assert_eq!(
                shell.interior,
                if row == native_row {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                }
            );
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn geographic_factory_rejects_native_planar_polygons_before_raw_admission() {
    use pyo3::IntoPyObjectExt as _;
    use pyo3::types::PyList;
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let frame = crate::Frame::new(Some("EPSG:4326".into()), None).unwrap();
        let source = crate::Space::new(frame.clone(), GeometryModel::Planar).unwrap();
        let target = crate::Space::new(frame, GeometryModel::Chart).unwrap();
        let polygon = crate::Polygon::new(
            crate::Ring::closed(vec![
                crate::Point::new_raw_xy(0.0, 0.0),
                crate::Point::new_raw_xy(2.0, 0.0),
                crate::Point::new_raw_xy(0.0, 2.0),
            ])
            .unwrap(),
            Vec::new(),
        );
        let native = crate::Typed(crate::PyGeometry::with_frame(
            crate::Shape::Polygon(polygon),
            source,
        ))
        .into_py_any(py)
        .unwrap();
        let values = PyList::new(py, [native]).unwrap();
        let error = build_geometry_array(
            &values,
            SpaceRequest::Complete(target),
            GeometryKind::Polygon,
        )
        .expect_err("native planar selection is not raw coordinate input");
        assert!(error.is_instance_of::<GeometryError>(py));
    });
}
