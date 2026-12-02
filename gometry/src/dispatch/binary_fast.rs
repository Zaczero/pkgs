use pyo3::prelude::*;

use crate::broadcast::{
    GeometryInput, SimilarityOp, array_crs_distances, array_crs_dwithin, classify_required,
    predicate_pairwise_arrays, predicate_scalar_vs_array,
};
use crate::dispatch::binary::{dispatch_binary, dispatch_binary_geometry};
use crate::dispatch::kernels;
use crate::dispatch::metric::GeodesicBinaryRow;
use crate::dispatch::operation::{MetricOp, Operation};
use crate::geometry::storage::validity as missing;
use crate::geometry::{GeometryKind, PreparedPlan, TopologyDomain};
use crate::predicates::engine;
use crate::predicates::engine::Predicate;
use crate::{DistanceUnit, DwithinDistance, OverlayOp, Space};

/// Predicate broadcast through the shared scalar and array engines.
pub(crate) fn dispatch_predicate(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    predicate: Predicate,
) -> PyResult<Py<PyAny>> {
    use GeometryInput::{Many, One};

    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let operation = Operation::Predicate(predicate);
    let admission = super::binary::admit_relationship(&left, &right, operation.name())?;
    let spec = predicate.spec();
    match (admission.left, admission.right) {
        (One(left), One(right)) => {
            let (_, domain) = admission.interpretation(
                crate::geometry::storage::ShapeRow::from(left.shape.shape()),
                crate::geometry::storage::ShapeRow::from(right.shape.shape()),
                operation.name(),
            )?;
            // The kind gate answers before prepared topology or frame products
            // are acquired, while binary admission has already settled CRS.
            if let Some(verdict) = spec.predicate.kind_gate(
                GeometryKind::of(left.shape.shape()),
                GeometryKind::of(right.shape.shape()),
            ) {
                return Ok(crate::broadcast::py_bool(py, verdict));
            }
            let left_plan = left.prepared_plan();
            let right_plan = right.prepared_plan();
            // Only geographic topology reads frame products; resolving them for a
            // planar pair allocates a row-product chunk per operand that the
            // Cartesian arm never looks at.
            let value = match domain {
                TopologyDomain::Cartesian => py.detach(move || {
                    let operands = engine::PreparedTopologyPair::cartesian(&left_plan, &right_plan);
                    engine::topology_scalar_pair(&spec, &operands)
                }),
                TopologyDomain::Chart(frame) => {
                    let left_cache = left.frame_cache();
                    let right_cache = right.frame_cache();
                    py.detach(move || {
                        let operands = engine::PreparedTopologyPair::try_geographic(
                            &left_plan,
                            &left_cache,
                            &right_plan,
                            &right_cache,
                            frame,
                        )?;
                        engine::topology_scalar_pair(&spec, &operands)
                    })
                },
                TopologyDomain::Spherical(frame) => py.detach(move || {
                    let operands = engine::PreparedTopologyPair::Spherical {
                        left: &left_plan,
                        right: &right_plan,
                        frame,
                    };
                    engine::topology_scalar_pair(&spec, &operands)
                }),
            }?;
            Ok(crate::broadcast::py_bool(py, value))
        },
        (One(scalar), Many(array)) => {
            predicate_scalar_vs_array(py, &spec, scalar, array, true, &admission, operation.name())
        },
        (Many(array), One(scalar)) => predicate_scalar_vs_array(
            py,
            &spec,
            scalar,
            array,
            false,
            &admission,
            operation.name(),
        ),
        (Many(left), Many(right)) => {
            let pair_missing = missing::union_many([left.missing(), right.missing()]);
            predicate_pairwise_arrays(
                py,
                &spec,
                left,
                right,
                &admission,
                operation.name(),
                pair_missing.as_ref(),
            )
        },
    }
}

/// Geometry overlay through the shared geometry kernel.
pub(crate) fn dispatch_overlay(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    op: OverlayOp,
) -> PyResult<Py<PyAny>> {
    let strictness = crate::geometry::Strictness::Lenient;
    let operation = Operation::from_overlay(op);
    dispatch_binary_geometry(
        py,
        left,
        right,
        operation.name(),
        operation.resolver(),
        // The overlay kernel selects on original Q inputs and owns pole closure.
        false,
        move |left, right, ctx| kernels::binary_overlay(left, right, ctx, op, strictness),
    )
}

/// Value-returning ``broadcast2`` shim onto the spine.
pub(crate) fn dispatch_broadcast2<R>(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    op_name: &str,
    op: impl Fn(&PreparedPlan, &PreparedPlan) -> crate::error::Result<R> + pyo3::marker::Ungil,
) -> PyResult<Py<PyAny>>
where
    R: crate::broadcast::BulkElement,
{
    dispatch_binary(
        py,
        left,
        right,
        op_name,
        super::MetricResolver::None,
        move |left, right, _ctx| op(left, right),
    )
}

/// Metric choice and constant-result policies for one symmetric binary query.
struct MetricBinaryQuery<R> {
    operation: MetricOp,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    empty: fn() -> R,
    shortcut: Option<fn() -> R>,
}

fn dispatch_metric_binary_admitted<R>(
    py: Python<'_>,
    admission: &super::binary::RelationshipAdmission<'_>,
    query: &MetricBinaryQuery<R>,
    planar_kernel: impl Fn(f64, &PreparedPlan, &PreparedPlan) -> crate::error::Result<R>
    + Copy
    + pyo3::marker::Ungil,
    geodesic_kernel: impl Fn(
        &PreparedPlan,
        &PreparedPlan,
        &GeodesicBinaryRow<'_>,
    ) -> crate::error::Result<R>
    + Copy
    + pyo3::marker::Ungil,
    array_lane: impl for<'a> Fn(
        Python<'_>,
        &'a crate::PyGeometryArray,
        GeometryInput<'a>,
        &super::binary::RelationshipAdmission<'a>,
        MetricOp,
        Option<DistanceUnit>,
    ) -> PyResult<Py<PyAny>>,
) -> PyResult<Py<PyAny>>
where
    R: crate::broadcast::BulkElement,
{
    let MetricBinaryQuery {
        operation: op,
        unit,
        selection,
        empty,
        shortcut,
    } = *query;
    let operation = Operation::Metric(op);
    let has_missing = matches!(&admission.left, GeometryInput::Many(array) if array.has_missing())
        || matches!(&admission.right, GeometryInput::Many(array) if array.has_missing());
    if selection != crate::crs::MetricSelection::Default
        || admission.uniform_domain().is_none()
        || matches!(
            admission.uniform_domain(),
            Some(TopologyDomain::Spherical(_))
        )
        || (has_missing && admission.is_geographic())
        || matches!(
            (&admission.left, &admission.right),
            (GeometryInput::One(_), GeometryInput::One(_))
        )
    {
        return super::dispatch_typed_metric_binary(
            py,
            admission,
            op,
            operation.resolver_with_unit(unit).with_metric(selection),
            true,
            empty,
            shortcut,
            planar_kernel,
            geodesic_kernel,
        );
    }
    match (admission.left, admission.right) {
        (GeometryInput::Many(array), other) | (other, GeometryInput::Many(array)) => {
            array_lane(py, array, other, admission, op, unit)
        },
        (GeometryInput::One(_), GeometryInput::One(_)) => unreachable!(),
    }
}

/// Distance free-function dispatch through the spine.
pub(crate) fn dispatch_distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    let operation = MetricOp::Distance;
    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let admission = super::binary::admit_relationship(&left, &right, operation.name())?;
    dispatch_metric_binary_admitted(
        py,
        &admission,
        &MetricBinaryQuery {
            operation,
            unit,
            selection,
            empty: || f64::INFINITY,
            shortcut: None,
        },
        crate::broadcast::pair_distance_planar,
        kernels::binary_distance,
        array_crs_distances,
    )
}

pub(crate) fn dispatch_dwithin_admitted(
    py: Python<'_>,
    admission: &super::binary::RelationshipAdmission<'_>,
    distance: DwithinDistance,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    let shortcut = distance
        .get()
        .is_infinite()
        .then_some((|| true) as fn() -> bool);
    dispatch_metric_binary_admitted(
        py,
        admission,
        &MetricBinaryQuery {
            operation: MetricOp::Dwithin,
            unit,
            selection,
            empty: || false,
            shortcut,
        },
        move |scale, left, right| {
            crate::broadcast::pair_dwithin_planar(scale, left, right, distance.get())
        },
        move |left, right, ctx| kernels::binary_dwithin(left, right, ctx, distance.get()),
        move |py, array, other, admission, op, unit| {
            array_crs_dwithin(py, array, other, admission, distance.get(), op, unit)
        },
    )
}

/// ``distance_3d`` free-function dispatch through the spine.
pub(crate) fn dispatch_distance_3d(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
) -> PyResult<Py<PyAny>> {
    let op = Operation::Metric(MetricOp::Distance3d);
    dispatch_binary(
        py,
        left,
        right,
        op.name(),
        op.resolver().with_unit(unit),
        kernels::binary_distance_3d,
    )
}

/// Hausdorff-distance free-function dispatch through the spine.
pub(crate) fn dispatch_hausdorff_distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    max_error: Option<&Bound<'_, PyAny>>,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    dispatch_similarity_metric(py, left, right, unit, selection, |_| {
        SimilarityOp::hausdorff(max_error)
    })
}

/// Fréchet-distance free-function dispatch through the spine.
pub(crate) fn dispatch_frechet_distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    densify: Option<&Bound<'_, PyAny>>,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    dispatch_similarity_metric(py, left, right, unit, selection, |len| {
        SimilarityOp::frechet_with_densify(densify, len)
    })
}

fn dispatch_similarity_metric(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
    make_operation: impl Fn(usize) -> PyResult<SimilarityOp>,
) -> PyResult<Py<PyAny>> {
    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let left_array = crate::broadcast::exact_geometry_array(&left);
    let right_array = crate::broadcast::exact_geometry_array(&right);
    let array_len = match (left_array, right_array) {
        (Some(array), _) | (None, Some(array)) => Some(array.len()),
        (None, None) => None,
    };
    let Some(len) = array_len else {
        let operation = make_operation(1)?;
        let metric_op = operation.metric_op();
        let left_input = classify_required(&left)?;
        let right_input = classify_required(&right)?;
        let admission =
            super::binary::RelationshipAdmission::new(left_input, right_input, metric_op.name())?;
        return super::binary::dispatch_relationship(
            py,
            &admission,
            metric_op.name(),
            Operation::Metric(metric_op)
                .resolver_with_unit(unit)
                .with_metric(selection),
            move |left, right, ctx| operation.eval_prepared(left, right, ctx),
        );
    };
    let operation = make_operation(len)?;
    let metric_op = operation.metric_op();
    let left_input = classify_required(&left)?;
    let right_input = classify_required(&right)?;
    let admission =
        super::binary::RelationshipAdmission::new(left_input, right_input, metric_op.name())?;
    if admission.uniform_domain().is_none() {
        return super::binary::dispatch_relationship(
            py,
            &admission,
            metric_op.name(),
            Operation::Metric(metric_op)
                .resolver_with_unit(unit)
                .with_metric(selection),
            move |left, right, ctx| operation.eval_prepared(left, right, ctx),
        );
    }
    dispatch_similarity_array_lane(py, &admission, operation, unit, selection)
}

/// Shared array lane for the similarity metrics. Fréchet's per-element
/// densification and the scalar lane's packed column kernels are the only
/// operation-specific branches; the array-operand flip is common.
fn dispatch_similarity_array_lane(
    py: Python<'_>,
    admission: &super::binary::RelationshipAdmission<'_>,
    operation: SimilarityOp,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    let (array, other) = match (admission.left, admission.right) {
        (GeometryInput::Many(array), other) | (other, GeometryInput::Many(array)) => (array, other),
        (GeometryInput::One(_), GeometryInput::One(_)) => unreachable!(),
    };
    if operation.is_per_element() {
        return crate::broadcast::array_crs_frechet_metric_per_densify(
            py,
            array,
            other,
            admission.left.space(),
            operation,
            unit,
            selection,
        );
    }
    similarity_array_lane(
        py,
        array,
        other,
        admission.left.space(),
        operation,
        unit,
        selection,
    )
}

fn similarity_array_lane(
    py: Python<'_>,
    array: &crate::PyGeometryArray,
    other: GeometryInput<'_>,
    frame: &Space,
    operation: SimilarityOp,
    unit: Option<DistanceUnit>,
    selection: crate::crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    crate::broadcast::array_crs_metric_float(py, array, other, frame, operation, unit, selection)
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;

    use crate::PyGeometry;
    use crate::array::PyGeometryArray;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::storage::{
        ValidityMask, reset_shape_iter_materializations, shape_iter_materializations,
    };
    use crate::geometry::{LineSeq, Point, Shape};
    use crate::predicates::engine::Predicate;
    use crate::py::errors::InvalidGeometryError;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn dispatch_predicate_point_crosses_invalid_latitude_is_false() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let frame = Space::new(
                Frame::Crs(crs_arc_static("EPSG:4326")),
                GeometryModel::Chart,
            )
            .expect("EPSG:4326 is a valid geographic frame");
            let invalid = Bound::new(
                py,
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(0.5, 91.0)), frame.clone()),
            )
            .expect("invalid-latitude point binds")
            .into_any();
            let other = Bound::new(
                py,
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(0.0, 0.0)), frame),
            )
            .expect("origin point binds")
            .into_any();
            for predicate in [Predicate::Crosses, Predicate::Overlaps] {
                let value = super::dispatch_predicate(py, &invalid, &other, predicate)
                    .unwrap_or_else(|error| {
                        panic!("{predicate:?} must kind-gate before admission: {error}")
                    });
                let actual = value
                    .bind(py)
                    .extract::<bool>()
                    .expect("named predicate returns a bool");
                assert!(!actual, "{predicate:?} of two points is false");
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn dispatch_predicate_point_intersects_invalid_latitude_is_lonlat_error() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let frame = Space::new(
                Frame::Crs(crs_arc_static("EPSG:4326")),
                GeometryModel::Chart,
            )
            .expect("EPSG:4326 is a valid geographic frame");
            let invalid = Bound::new(
                py,
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(0.5, 91.0)), frame.clone()),
            )
            .expect("invalid-latitude point binds")
            .into_any();
            let other = Bound::new(
                py,
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(0.0, 0.0)), frame),
            )
            .expect("origin point binds")
            .into_any();
            let error = super::dispatch_predicate(py, &invalid, &other, Predicate::Intersects)
                .expect_err("intersects must admit and fail on invalid latitude");
            assert!(error.is_instance_of::<InvalidGeometryError>(py), "{error}");
            let message = error.to_string();
            assert!(
                message.contains("invalid longitude/latitude (0.5, 91)"),
                "{message}"
            );
            assert!(!message.contains("geographic shape"), "{message}");
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn planar_point_predicate_uses_coordinate_plane_outside_latitude_domain() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let frame = Space::new_planar(Some(crs_arc_static("EPSG:4326")), None).unwrap();
            let point = Bound::new(
                py,
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(0.5, 91.0)), frame),
            )
            .unwrap()
            .into_any();
            let result = super::dispatch_predicate(py, &point, &point, Predicate::Intersects)
                .expect("Planar point identity uses literal coordinate-plane values");
            assert!(result.bind(py).extract::<bool>().unwrap());
        });
    }

    #[rstest::rstest]
    #[case::scalar(false)]
    #[case::array(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn metric_point_comparisons_admit_different_geographic_models(#[case] array: bool) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let reference = Frame::Crs("EPSG:4326".into());
            let chart = Space::new(reference.clone(), GeometryModel::Chart).unwrap();
            let spherical = Space::new(reference, GeometryModel::Spherical).unwrap();
            let point = Shape::Point(Point::new_raw_xy(0.0, 0.0));
            let alias = Shape::Point(Point::new_raw_xy(360.0, 0.0));
            let (left, right) = if array {
                (
                    Bound::new(
                        py,
                        PyGeometryArray::from_shapes(vec![point.clone(), point], chart).unwrap(),
                    )
                    .unwrap()
                    .into_any(),
                    Bound::new(
                        py,
                        PyGeometryArray::from_shapes(vec![alias.clone(), alias], spherical)
                            .unwrap(),
                    )
                    .unwrap()
                    .into_any(),
                )
            } else {
                (
                    Bound::new(py, PyGeometry::with_frame(point, chart))
                        .unwrap()
                        .into_any(),
                    Bound::new(py, PyGeometry::with_frame(alias, spherical))
                        .unwrap()
                        .into_any(),
                )
            };
            for (left, right) in [(&left, &right), (&right, &left)] {
                for value in [
                    super::dispatch_distance(
                        py,
                        left,
                        right,
                        None,
                        crate::crs::MetricSelection::Default,
                    )
                    .unwrap(),
                    super::dispatch_hausdorff_distance(
                        py,
                        left,
                        right,
                        None,
                        None,
                        crate::crs::MetricSelection::Default,
                    )
                    .unwrap(),
                ] {
                    let distances = if array {
                        value.bind(py).extract::<Vec<f64>>().unwrap()
                    } else {
                        vec![value.bind(py).extract::<f64>().unwrap()]
                    };
                    assert_eq!(distances.len(), if array { 2 } else { 1 });
                    assert!(distances.iter().all(|&distance| distance == 0.0));
                }
                let threshold = 0.0_f64.into_pyobject(py).unwrap().into_any();
                let result =
                    crate::predicates::dwithin(py, left, right, &threshold, None, None).unwrap();
                if array {
                    assert_eq!(result.bind(py).extract::<Vec<bool>>().unwrap(), [
                        true, true
                    ]);
                    let thresholds = pyo3::types::PyList::new(py, [0.0, 0.0]).unwrap().into_any();
                    let result =
                        crate::predicates::dwithin(py, left, right, &thresholds, None, None)
                            .unwrap();
                    assert_eq!(result.bind(py).extract::<Vec<bool>>().unwrap(), [
                        true, true
                    ]);
                } else {
                    assert!(result.bind(py).extract::<bool>().unwrap());
                }
            }
        });
    }

    #[rstest::rstest]
    #[case::scalar_physical(false, false)]
    #[case::per_element_physical(true, false)]
    #[case::scalar_coordinate(false, true)]
    #[case::per_element_coordinate(true, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn dwithin_admits_actual_model_pairs_before_infinite_threshold_shortcuts(
        #[case] per_element: bool,
        #[case] cartesian: bool,
    ) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let reference = Frame::Crs("EPSG:4326".into());
            let chart = Space::new(reference.clone(), GeometryModel::Chart).unwrap();
            let spherical = Space::new(reference, GeometryModel::Spherical).unwrap();
            let curve = crate::io::parse_wkt("LINESTRING (0 0, 1 1)").unwrap();
            let point = Shape::Point(Point::new_raw_xy(0.0, 0.0));
            let shapes = vec![curve.clone(), point, curve];
            let left = Bound::new(
                py,
                PyGeometryArray::from_shapes(shapes.clone(), chart)
                    .unwrap()
                    .with_missing_mask(Some(
                        ValidityMask::from_vec(3, vec![true, false, false]).unwrap(),
                    ))
                    .unwrap(),
            )
            .unwrap()
            .into_any();
            let right = Bound::new(py, PyGeometryArray::from_shapes(shapes, spherical).unwrap())
                .unwrap()
                .into_any();
            let threshold = if per_element {
                pyo3::types::PyList::new(py, [f64::INFINITY; 3])
                    .unwrap()
                    .into_any()
            } else {
                f64::INFINITY.into_pyobject(py).unwrap().into_any()
            };
            let metric = cartesian.then(|| pyo3::types::PyString::new(py, "cartesian").into_any());
            for (left, right) in [(&left, &right), (&right, &left)] {
                let error =
                    crate::predicates::dwithin(py, left, right, &threshold, None, metric.as_ref())
                        .expect_err("the selected metric or present curve pair is inadmissible");
                if cartesian {
                    assert!(error.is_instance_of::<InvalidGeometryError>(py), "{error}");
                    assert!(
                        error
                            .to_string()
                            .contains("metric='cartesian' requires a planar Space"),
                        "{error}"
                    );
                    continue;
                }
                let error = error.value(py);
                assert_eq!(
                    error.getattr("code").unwrap().extract::<String>().unwrap(),
                    "model_mismatch"
                );
                assert!(
                    error
                        .getattr("__notes__")
                        .unwrap()
                        .extract::<Vec<String>>()
                        .unwrap()
                        .iter()
                        .any(|note| note == "while processing array element 2")
                );
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn similarity_many_skips_shape_materialization_for_missing_rows() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let point = Shape::Point(Point::new_raw_xy(0.0, 0.0));
            let line = Shape::LineString(
                LineSeq::try_new(
                    crate::geometry::CoordSeq::try_from_points(&[
                        Point::new_raw_xy(0.0, 0.0),
                        Point::new_raw_xy(1.0, 1.0),
                    ])
                    .unwrap(),
                )
                .unwrap(),
            );
            let left =
                PyGeometryArray::from_shapes(vec![point.clone(), line.clone()], Space::default())
                    .unwrap()
                    .with_missing_mask(Some(
                        ValidityMask::from_vec(2, vec![false, true]).expect("one missing row"),
                    ))
                    .unwrap();
            let right = PyGeometryArray::from_shapes(vec![point, line], Space::default()).unwrap();
            let left = Bound::new(py, left).unwrap().into_any();
            let right = Bound::new(py, right).unwrap().into_any();

            reset_shape_iter_materializations();
            let max_error = 1e-12_f64.into_pyobject(py).unwrap().into_any();
            let result = super::dispatch_hausdorff_distance(
                py,
                &left,
                &right,
                Some(&max_error),
                None,
                crate::crs::MetricSelection::Default,
            )
            .expect("masked pair is a valid Hausdorff broadcast");
            let values = result
                .bind(py)
                .extract::<Vec<f64>>()
                .expect("Hausdorff returns a float array");

            assert_eq!(values[0], 0.0);
            assert!(values[1].is_nan());
            assert_eq!(
                shape_iter_materializations(),
                0,
                "missing rows must not enter the shape-materializing iterator"
            );
        });
    }
}
