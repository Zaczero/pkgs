use pyo3::IntoPyObjectExt as _;
use pyo3::types::PyAny;

use crate::geometry::publication::{
    GeometryOutput, finish_geographic_line, finish_geographic_nearest_point,
    geographic_line_pending_row,
};
use crate::geometry::storage::validity::union_many;
use crate::py::metric::parse_metric;
use crate::{
    Bound, DistanceUnit, GeometryInput, IntoPyObject as _, NavigationPath, Py, PyErr, PyGeometry,
    PyResult, Python, classify_required, exact_geometry_array,
    fixed_geometry_array_nearest_points_admitted, metric_nearest_points_resolved,
    metric_shortest_line_resolved, nearest_point_columns_masked, pyfunction,
    validate_dwithin_distance, validate_dwithin_distance_arg,
};

fn shortest_line_array_output(
    metric: &crate::crs::ResolvedMetric,
    left: &crate::geometry::PreparedPlan,
    right: &crate::geometry::PreparedPlan,
    ctx: &crate::dispatch::MetricRowContext<'_>,
    source_context: &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> crate::error::Result<GeometryOutput> {
    let output = metric_shortest_line_resolved(
        metric,
        left,
        ctx.frame_caches.copied(),
        right,
        ctx.domain,
        source_context,
    )?;
    match ctx.domain {
        crate::geometry::TopologyDomain::Cartesian => Ok(GeometryOutput::Shape(output)),
        crate::geometry::TopologyDomain::Chart(_)
        | crate::geometry::TopologyDomain::Spherical(_) => Ok(GeometryOutput::Pending(
            geographic_line_pending_row(output, ctx.lane.row(), "shortest_line")?,
        )),
    }
}

/// Resolve one output Space for the present pairs of a geometry-valued result.
fn shortest_line_admission<'a>(
    admission: &crate::dispatch::RelationshipAdmission<'a>,
) -> crate::error::Result<crate::dispatch::BinaryAdmission<'a>> {
    use crate::array::ArrayRow;
    use crate::geometry::space::ModelConstraint;
    use crate::geometry::storage::ShapeRow;

    let operation = crate::dispatch::MetricOp::ShortestLine.name();
    if admission.uniform_domain().is_some() {
        let (frame, domain) = admission.absent_interpretation(operation)?;
        return Ok(crate::dispatch::BinaryAdmission {
            left: admission.left,
            right: admission.right,
            frame: frame.clone(),
            domain,
        });
    }
    let mut selected: Option<(&crate::Space, crate::geometry::TopologyDomain)> = None;
    let mut saw_neutral_pair = false;
    let mut record = |left: ShapeRow<'_>, right: ShapeRow<'_>| -> crate::error::Result<()> {
        if matches!(left.model_constraint(), ModelConstraint::Points)
            && matches!(right.model_constraint(), ModelConstraint::Points)
        {
            saw_neutral_pair = true;
            return Ok(());
        }
        let (space, domain) = admission.interpretation(left, right, operation)?;
        if let Some((previous, _)) = selected {
            if previous.model() != space.model() {
                return Err(crate::geometry::GeometryErrorKind::Invalid(
                    "shortest_line array rows require one output Space".into(),
                )
                .into());
            }
        } else {
            selected = Some((space, domain));
        }
        Ok(())
    };
    match (admission.left, admission.right) {
        (GeometryInput::One(left), GeometryInput::One(right)) => {
            record(
                ShapeRow::from(left.shape.shape()),
                ShapeRow::from(right.shape.shape()),
            )?;
        },
        (GeometryInput::One(fixed), GeometryInput::Many(array)) => {
            let rows = array.row_operation();
            for row in rows.rows_with_missing(|| ()) {
                if let ArrayRow::Present(row) = row {
                    record(ShapeRow::from(fixed.shape.shape()), row.row())?;
                }
            }
        },
        (GeometryInput::Many(array), GeometryInput::One(fixed)) => {
            let rows = array.row_operation();
            for row in rows.rows_with_missing(|| ()) {
                if let ArrayRow::Present(row) = row {
                    record(row.row(), ShapeRow::from(fixed.shape.shape()))?;
                }
            }
        },
        (GeometryInput::Many(left), GeometryInput::Many(right)) => {
            let left_rows = left.row_operation();
            let right_rows = right.row_operation();
            for (left, right) in left_rows
                .rows_with_missing(|| ())
                .zip(right_rows.rows_with_missing(|| ()))
            {
                if let (ArrayRow::Present(left), ArrayRow::Present(right)) = (left, right) {
                    record(left.row(), right.row())?;
                }
            }
        },
    }
    let (frame, domain) = if let Some(selected) = selected {
        selected
    } else {
        if saw_neutral_pair
            || (matches!(admission.left.model_constraint(), ModelConstraint::Points)
                && matches!(admission.right.model_constraint(), ModelConstraint::Points))
        {
            return Err(crate::geometry::GeometryErrorKind::Invalid(
                "shortest_line point-only inputs require one output Space; align their Spaces first"
                    .into(),
            )
            .into());
        }
        admission.absent_interpretation(operation)?
    };
    Ok(crate::dispatch::BinaryAdmission {
        left: admission.left,
        right: admission.right,
        frame: frame.clone(),
        domain,
    })
}

/// Return the shortest connecting line between two geometries (CRS-aware).
///
/// ``nearest_points`` as a connecting ``LineString`` — degenerate when the
/// geometries touch. Planar and projected metrics accept any geometry pair, not
/// only points, and the witness is the closest approach, so an endpoint may
/// land on an edge interior rather than a vertex.
///
/// The input Space defines source curves and the selected metric measures them.
/// Geographic results approximate the shortest physical connector in that
/// Space's curve model; refinement can add intermediate vertices. A planar
/// geographic connector must fit the inputs' retained longitude branch.
///
/// An empty operand yields
/// ``LINESTRING EMPTY`` (the output-type sentinel, like
/// ``distance``'s ``inf``). Output ordinates are the operands' common axes (an
/// XYZM line versus an XY point gives an XY line). See ``nearest_points`` for
/// the witnesses and ``distance`` for their metric separation.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires Planar Space; Sphere requires a
///     geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// Geometry or GeometryArray
///     One connecting ``LineString`` per input pair.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
///
/// See Also
/// --------
/// distance : Minimum pairwise distance.
/// nearest_points : Closest-pair witness points.
/// dwithin : Within-distance test.
/// hausdorff_distance : Hausdorff (set-to-set) similarity distance.
/// frechet_distance : Curve-to-curve similarity (linestrings).
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> square = gm.box(0, 0, 1, 1)
/// >>> gm.shortest_line(square, gm.Point(3, 0.5)).to_wkt()
/// 'LINESTRING (1 0.5, 3 0.5)'
/// >>> # The near point can fall mid-edge, not on a vertex:
/// >>> a = gm.from_wkt('POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))')
/// >>> b = gm.from_wkt('POLYGON ((4 1, 5 0, 6 1, 5 2, 4 1))')
/// >>> gm.shortest_line(a, b).to_wkt()
/// 'LINESTRING (2 1, 4 1)'
#[pyfunction]
#[pyo3(signature = (left, right, *, unit = None, metric = None))]
pub(crate) fn shortest_line(
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    Python::attach(|py| {
        let operation = crate::dispatch::MetricOp::ShortestLine;
        let left = crate::normalize_geometry_batch(py, left)?;
        let right = crate::normalize_geometry_batch(py, right)?;
        let relationship = crate::dispatch::admit_relationship(&left, &right, operation.name())?;
        let admission = shortest_line_admission(&relationship)?;
        let model = crate::broadcast::resolve_selected_metric_at(
            &admission.frame,
            parse_metric(metric)?,
            unit,
            operation,
            None,
        )?;
        match (admission.left, admission.right) {
            (GeometryInput::One(_), GeometryInput::Many(_)) => {
                let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
                crate::dispatch::dispatch_binary_geometry_admitted_with_resolver(
                    py,
                    &admission,
                    crate::dispatch::MetricResolver::GeographicCarry,
                    false,
                    false,
                    move |left, right, ctx| {
                        ctx.with_source_arc_context(|source_context| {
                            shortest_line_array_output(&resolved, left, right, ctx, source_context)
                        })
                    },
                )
            },
            (GeometryInput::Many(_), GeometryInput::One(_)) => {
                let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
                crate::dispatch::dispatch_binary_geometry_admitted_with_resolver(
                    py,
                    &admission,
                    crate::dispatch::MetricResolver::GeographicCarry,
                    false,
                    false,
                    move |left, right, ctx| {
                        ctx.with_source_arc_context(|source_context| {
                            shortest_line_array_output(&resolved, left, right, ctx, source_context)
                        })
                    },
                )
            },
            (GeometryInput::One(left), GeometryInput::One(right)) => {
                let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
                let left_plan = left.prepared_plan();
                let right_plan = right.prepared_plan();
                let frame_cache_arcs = matches!(&resolved, crate::crs::ResolvedMetric::Geodesic(_))
                    .then(|| (left.frame_cache(), right.frame_cache()));
                let domain = admission.domain;
                let source_frame = admission.frame.clone();
                let shape = py.detach(move || {
                    let frame_caches = frame_cache_arcs.as_ref().map(|(left, right)| {
                        crate::geometry::FrameDependentCachePair {
                            left: left.as_ref(),
                            right: right.as_ref(),
                        }
                    });
                    crate::broadcast::with_source_arc_context(
                        &resolved,
                        &source_frame,
                        domain,
                        |source_context| {
                            metric_shortest_line_resolved(
                                &resolved,
                                &left_plan,
                                frame_caches,
                                &right_plan,
                                domain,
                                source_context,
                            )
                        },
                    )
                })?;
                let shape = if domain.is_geographic() {
                    finish_geographic_line(shape, admission.frame.clone()).map_err(PyErr::from)?
                } else {
                    shape
                };
                crate::Typed(PyGeometry::with_frame(shape, admission.frame)).into_py_any(py)
            },
            (GeometryInput::Many(_), GeometryInput::Many(_)) => {
                let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
                crate::dispatch::dispatch_binary_geometry_admitted_with_resolver(
                    py,
                    &admission,
                    crate::dispatch::MetricResolver::GeographicCarry,
                    false,
                    matches!(&resolved, crate::crs::ResolvedMetric::Geodesic(_)),
                    move |left, right, ctx| {
                        ctx.with_source_arc_context(|source_context| {
                            shortest_line_array_output(&resolved, left, right, ctx, source_context)
                        })
                    },
                )
            },
        }
    })
}

/// Compute the minimum distance between ``left`` and ``right``.
///
/// The input Space defines shape edges, and the selected metric measures them.
/// Geographic point-to-point distances use geodesics on the selected surface;
/// filled polygon interiors participate. For two points, ``path='rhumb'``
/// measures the constant-bearing route in meters on a geographic surface.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames.
/// path : {'geodesic', 'rhumb'}, default varies by call form
///     Route for point operands. Omit for geodesic distance; rhumb distance
///     requires ``path='rhumb'`` and a geographic CRS and uses meters.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires a Planar Space; Sphere requires
///     a geographic CRS. Rhumb distance requires a geographic surface.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     One result per input pair.
///
/// Raises
/// ------
/// CRSError
///     If the CRS lacks linear axis units for a metric result, or ``path='rhumb'``
///     is used without a geographic CRS.
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// GeometryTypeError
///     If ``path='rhumb'`` is used with non-point operands.
/// GeometryError
///     If ``unit='meters'`` is requested for a CRS-free geometry, or the
///     selected metric is incompatible with the input Space or path.
///
/// See Also
/// --------
/// dwithin : Within-distance test.
/// nearest_points : Closest-pair witness points.
/// shortest_line : Connecting line between closest points.
/// hausdorff_distance : Hausdorff (set-to-set) similarity distance.
/// frechet_distance : Curve-to-curve similarity (linestrings).
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.distance(gm.Point(0, 0), gm.Point(3, 4))
/// 5.0
/// >>> a, b = gm.Point(13.0, 52.0, space=gm.Space(crs=4326)), gm.Point(13.1, 52.0, space=gm.Space(crs=4326))
/// >>> round(gm.distance(a, b))  # meters
/// 6868
#[pyfunction]
#[pyo3(
    signature = (left, right, *, path = NavigationPath::Geodesic, unit = None, metric = None),
    text_signature = "(left, right, *, path='geodesic', unit=None, metric=None)"
)]
pub(crate) fn distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    path: NavigationPath,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    let selection = parse_metric(metric)?;
    match path {
        NavigationPath::Geodesic => {
            crate::dispatch::dispatch_distance(py, left, right, unit, selection)
        },
        NavigationPath::Rhumb => crate::measures::distance_rhumb(py, left, right, unit, selection),
    }
}

/// Compute the minimum 3D (Euclidean) distance between two geometries,
/// measured for their CRS.
///
/// Distance is over linework: points/multipoints as degenerate segments,
/// polygons via their boundary rings. Part of the 3D Euclidean family with
/// ``length_3d`` only — area and perimeter are inherently 2D (XY footprint)
/// and have no 3D form; the 3D extent is ``bounds`` with ``min_z``/``max_z``.
///
/// A projected CRS gives native linear units and a CRS-free geometry gives
/// raw coordinate units — the same defaults as the 2D ``distance``. A geographic
/// CRS raises under every ``unit``: a Euclidean norm cannot combine degrees
/// with meter heights. Every vertex on both operands must carry a Z ordinate.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames.
#[doc = unit_parameter_doc!()]
///
/// Returns
/// -------
/// float or numpy.ndarray
///     One result per input pair.
///
/// Raises
/// ------
/// CRSError
///     If the CRS lacks linear axis units for a metric result.
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// GeometryError
///     If ``unit='meters'`` is requested for a CRS-free geometry.
/// InvalidGeometryError
///     If either operand lacks a Z ordinate on every vertex.
///
/// See Also
/// --------
/// distance : The 2D sibling, with the same ``unit`` override.
/// length_3d : Total 3D length under the same metric.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.distance_3d(gm.from_wkt('POINT Z (0 0 0)'), gm.from_wkt('POINT Z (0 0 3)'))
/// 3.0
#[pyfunction]
#[pyo3(signature = (left, right, *, unit = None))]
pub(crate) fn distance_3d(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
) -> PyResult<Py<PyAny>> {
    crate::dispatch::dispatch_distance_3d(py, left, right, unit)
}

/// Compute the continuous Hausdorff (set-to-set) distance between ``left``
/// and ``right``.
///
/// Compare complete selected support, including point, curve, filled-area,
/// collection and nonempty Full support. The source Space retains its literal
/// Planar paths, Chart branches or minor spherical arcs; the measuring surface
/// supplies distances without replacing those curves.
///
/// Planar polygons are filled sets, including their interiors. For example,
/// a square ``[-2, 2] by [-2, 2]`` and the same square with a diamond hole at
/// ``(0, 1), (1, 0), (0, -1), (-1, 0)`` have filled-set Hausdorff distance
/// ``1 / sqrt(2)``, whereas their boundary Hausdorff distance is ``1.5``.
/// Shapely's discrete and densified Hausdorff forms measure boundaries instead.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames.
/// max_error : float, optional
///     Nonnegative finite scalar absolute accuracy target in final result units.
///     Physical measurements use a separation-aware automatic target when
///     omitted. Zero requests the highest useful accuracy at the numerical and
///     work limits; an unmet physical target alone does not invalidate a useful
///     estimate. Cartesian results default to a certified relative error of at
///     most ``1e-9``; zero requests binary64 relative resolution.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires Planar Space; Sphere requires a
///     geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     One result per input pair. A planar result is zero exactly when the
///     operands have equal closed support; unequal positive distances remain
///     positive even when smaller than the effective error bound. An empty
///     operand yields ``inf``, including two empty operands. Missing array rows
///     yield ``nan``. Full is nonempty and participates in physical measurements.
///
/// Raises
/// ------
/// CRSError
///     If the CRS or selected measuring surface is outside its supported
///     physical numerical domain.
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// GeometryError
///     If ``max_error`` is not a nonnegative finite scalar; if physical units
///     are requested without a compatible CRS; or if a finite Cartesian result
///     cannot be certified within
///     representable output and the available generated-work or memory
///     resources.
///
/// See Also
/// --------
/// distance : Minimum pairwise distance.
/// frechet_distance : Curve-to-curve similarity (linestrings).
/// dwithin : Within-distance test.
/// nearest_points : Closest-pair witness points.
/// shortest_line : Connecting line between closest points.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> a = gm.LineString([(0, 0), (10, 0)])
/// >>> b = gm.LineString([(0, 1), (10, 3)])
/// >>> abs(gm.hausdorff_distance(a, b, max_error=1e-12) - 3.0) <= 1e-12
/// True
#[pyfunction]
#[pyo3(signature = (left, right, *, max_error = None, unit = None, metric = None))]
pub(crate) fn hausdorff_distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    max_error: Option<&Bound<'_, PyAny>>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    crate::dispatch::dispatch_hausdorff_distance(
        py,
        left,
        right,
        max_error,
        unit,
        parse_metric(metric)?,
    )
}

/// Discrete Fréchet distance between two linestrings.
///
/// Measures XY vertex pairs on the selected surface. ``densify`` subdivides
/// source curves defined by the input ``Space`` before those distances are
/// evaluated. Geographic source stationing uses the original CRS ellipsoid;
/// a selected Sphere changes only the distances between sampled XY vertices.
/// Empty line operands give infinity, and missing array pairs give NaN.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     The line operands; scalar and sequence inputs broadcast pairwise.
/// densify : float or array_like, optional
///     Subdivide source segments by this fraction (in ``(0, 1]``) before
///     measuring. Arrays may provide one fraction per pair. The source
///     parameterization comes from the input ``Space``; the selected metric
///     measures the resulting XY vertex pairs. Omitted measures input
///     vertices only.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Surface for XY vertex-pair distances. Cartesian requires Planar Space;
///     Sphere requires a geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     One result per input pair.
///
/// Raises
/// ------
/// GeometryError
///     If ``densify`` is outside ``(0, 1]``.
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// CRSError
///     If the selected physical surface is unsupported by the CRS.
/// ResourceLimitError
///     If densification exceeds the generated pairwise-work budget.
/// GeometryTypeError
///     If either geometry is not a single line.
/// InvalidGeometryError
///     If geographic measurement encounters a latitude outside the source CRS's
///     pole limits.
///
/// See Also
/// --------
/// distance : Minimum pairwise distance.
/// hausdorff_distance : Hausdorff (set-to-set) similarity distance.
/// dwithin : Within-distance test.
/// nearest_points : Closest-pair witness points.
/// shortest_line : Connecting line between closest points.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> a = gm.LineString([(0, 0), (10, 0)])
/// >>> b = gm.LineString([(0, 1), (10, 1)])
/// >>> gm.frechet_distance(a, b)
/// 1.0
#[pyfunction]
#[pyo3(signature = (left, right, *, densify = None, unit = None, metric = None))]
pub(crate) fn frechet_distance(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    densify: Option<&Bound<'_, PyAny>>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    crate::dispatch::dispatch_frechet_distance(
        py,
        left,
        right,
        densify,
        unit,
        parse_metric(metric)?,
    )
}

/// Return the closest pair of points between two geometries.
///
/// The input Space defines source curves, and the selected metric measures
/// them. Filled polygon interiors participate. A witness can lie inside an
/// edge; the connecting line is ``shortest_line``.
///
/// An empty operand yields
/// ``(POINT EMPTY, POINT EMPTY)``, and the pair is dropped to the operands'
/// common axes so it matches ``shortest_line``'s endpoints exactly.
///
/// Witness coordinates are numerical approximations to points on the inputs.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames. Unpack order is point on
///     ``left``, then on ``right``.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires Planar Space; Sphere requires a
///     geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// tuple of Point or tuple of GeometryArray
///     A ``(left_point, right_point)`` pair for scalar inputs, or a
///     ``(left, right)`` pair of parallel witness point columns when either
///     operand is a `GeometryArray`.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
///
/// See Also
/// --------
/// distance : Minimum pairwise distance.
/// shortest_line : Connecting line between closest points.
/// dwithin : Within-distance test.
/// hausdorff_distance : Hausdorff (set-to-set) similarity distance.
/// frechet_distance : Curve-to-curve similarity (linestrings).
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> square = gm.box(0, 0, 1, 1)
/// >>> a, b = gm.nearest_points(square, gm.Point(3, 0.5))
/// >>> (a.to_wkt(), b.to_wkt())
/// ('POINT (1 0.5)', 'POINT (3 0.5)')
#[pyfunction]
#[pyo3(signature = (left, right, *, unit = None, metric = None))]
pub(crate) fn nearest_points(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let admission = crate::dispatch::admit_relationship(
        &left,
        &right,
        crate::dispatch::MetricOp::NearestPoints.name(),
    )?;
    let model_frame = if admission.left.space().crs_ref().is_some() {
        admission.left.space()
    } else {
        admission.right.space()
    };
    let model = crate::broadcast::resolve_selected_metric_at(
        model_frame,
        parse_metric(metric)?,
        unit,
        crate::dispatch::MetricOp::NearestPoints,
        admission.state.as_deref(),
    )?;
    match (admission.left, admission.right) {
        (GeometryInput::One(left), GeometryInput::One(right)) => {
            let (source_frame, domain) = admission
                .interpretation(
                    crate::geometry::storage::ShapeRow::from(left.shape.shape()),
                    crate::geometry::storage::ShapeRow::from(right.shape.shape()),
                    crate::dispatch::MetricOp::NearestPoints.name(),
                )
                .map_err(PyErr::from)?;
            let common = crate::geometry::common_axes(left.shape.shape(), right.shape.shape());
            let left_plan = left.prepared_plan();
            let right_plan = right.prepared_plan();
            let left_cache = left.frame_cache();
            let right_cache = right.frame_cache();
            let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
            let pair = if common.has_z() || common.has_m() {
                let source_frame = source_frame.clone();
                py.detach(move || {
                    crate::broadcast::with_source_arc_context(
                        &resolved,
                        &source_frame,
                        domain,
                        |source_context| {
                            metric_nearest_points_resolved(
                                &resolved,
                                &left_plan,
                                &left_cache,
                                &right_plan,
                                &right_cache,
                                domain,
                                Some(source_context),
                            )
                        },
                    )
                })?
            } else {
                py.detach(move || {
                    metric_nearest_points_resolved(
                        &resolved,
                        &left_plan,
                        &left_cache,
                        &right_plan,
                        &right_cache,
                        domain,
                        None,
                    )
                })?
            };
            let (left_shape, right_shape) =
                crate::geometry::nearest_point_pair(pair.as_ref(), common);
            let (left_shape, right_shape) = if domain.is_geographic() {
                (
                    finish_geographic_nearest_point(left_shape, left.frame.clone())
                        .map_err(PyErr::from)?,
                    finish_geographic_nearest_point(right_shape, right.frame.clone())
                        .map_err(PyErr::from)?,
                )
            } else {
                (left_shape, right_shape)
            };
            (
                crate::Typed(PyGeometry::with_frame(left_shape, left.frame.clone()))
                    .into_pyobject(py)?
                    .unbind(),
                crate::Typed(PyGeometry::with_frame(right_shape, right.frame.clone()))
                    .into_pyobject(py)?
                    .unbind(),
            )
                .into_py_any(py)
        },
        (GeometryInput::One(fixed), GeometryInput::Many(array)) => {
            fixed_geometry_array_nearest_points_admitted(
                py, fixed, array, true, &model, &admission,
            )?
            .into_py_any(py)
        },
        (GeometryInput::Many(array), GeometryInput::One(fixed)) => {
            fixed_geometry_array_nearest_points_admitted(
                py, fixed, array, false, &model, &admission,
            )?
            .into_py_any(py)
        },
        (GeometryInput::Many(left), GeometryInput::Many(right)) => {
            let missing = union_many([left.missing(), right.missing()]);
            let left_space = left.frame.clone();
            let right_space = right.frame.clone();
            let left = left.clone();
            let right = right.clone();
            let resolved = crate::crs::ResolvedMetric::from_model(&model)?;
            let publication_domain =
                crate::geometry::topology_domain_at(model_frame, admission.state.as_deref())?;
            let pairs = py
                .detach(move || {
                    let mut left_rows = left.row_operation();
                    let mut right_rows = right.row_operation();
                    let pairs = left_rows
                        .rows_with_missing(|| {
                            (
                                None::<(crate::geometry::Point, crate::geometry::Point)>,
                                crate::geometry::CoordinateAxes::XY,
                            )
                        })
                        .zip(right_rows.rows_with_missing(|| {
                            (
                                None::<(crate::geometry::Point, crate::geometry::Point)>,
                                crate::geometry::CoordinateAxes::XY,
                            )
                        }))
                        .map(|(left, right)| {
                            let (
                                crate::array::ArrayRow::Present(left),
                                crate::array::ArrayRow::Present(right),
                            ) = (left, right)
                            else {
                                return Ok((None, crate::geometry::CoordinateAxes::XY));
                            };
                            let row = left.logical();
                            let (source_frame, domain) = admission.interpretation(
                                left.row(),
                                right.row(),
                                crate::dispatch::MetricOp::NearestPoints.name(),
                            )?;
                            let left = left_rows.prepared(left)?;
                            let right = right_rows.prepared(right)?;
                            let left_cache = left_rows.frame_cache(row);
                            let right_cache = right_rows.frame_cache(row);
                            let common = crate::geometry::common_axes(left.shape(), right.shape());
                            if common.has_z() || common.has_m() {
                                crate::broadcast::with_source_arc_context(
                                    &resolved,
                                    source_frame,
                                    domain,
                                    |context| {
                                        metric_nearest_points_resolved(
                                            &resolved,
                                            &left,
                                            &left_cache,
                                            &right,
                                            &right_cache,
                                            domain,
                                            Some(context),
                                        )
                                    },
                                )
                            } else {
                                metric_nearest_points_resolved(
                                    &resolved,
                                    &left,
                                    &left_cache,
                                    &right,
                                    &right_cache,
                                    domain,
                                    None,
                                )
                            }
                            .map(|pair| (pair, common))
                        });
                    nearest_point_columns_masked(pairs, missing.as_ref(), publication_domain)
                })
                .map_err(crate::broadcast::rows_err)?;
            (pairs.0.finish(left_space)?, pairs.1.finish(right_space)?).into_py_any(py)
        },
    }
}

/// Test whether ``left`` and ``right`` are within ``distance`` of each other.
///
/// The input Space defines shape edges, and the selected metric measures them.
/// Geographic point distances use geodesics on the selected surface; filled
/// polygon interiors participate.
///
/// Parameters
/// ----------
/// left, right : Geometry, GeometryArray, or iterable of Geometry or None
///     Scalar and sequence operands broadcast pairwise; sequences must have
///     equal length and compatible CRS/epoch frames.
/// distance : float or sequence of float
///     CRS-aware distance threshold: geodesic meters on a geographic CRS,
///     native linear units on a projected CRS, raw coordinate units when
///     CRS-free. A scalar
///     applies to every pair; with an array operand, an iterable supplies one
///     threshold per result row. Positive infinity is accepted.
#[doc = unit_parameter_doc!()]
/// metric : None, "cartesian", or Sphere, optional
///     Measuring surface. Cartesian requires a Planar Space; Sphere requires
///     a geographic CRS. The default follows the CRS.
///
/// Returns
/// -------
/// bool or numpy.ndarray
///     One result per input pair. Array results retain one boolean per input
///     row; missing rows and present empty geometries are ``False`` rather
///     than being dropped. Positive infinity matches only admitted non-empty
///     operands.
///
/// Raises
/// ------
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// GeometryError
///     If ``distance`` is negative, NaN, or negative infinity, or
///     ``unit='meters'`` is requested for a CRS-free geometry. Positive
///     infinity is accepted and matches every pair of admitted non-empty
///     operands.
/// CRSError
///     If geographic point-edge search exhausts its work allowance (a
///     binary64 midpoint-depth factor times the current live frontier, subject
///     to a 16,384-evaluation ceiling) or parameter precision ends without
///     certifying the threshold.
///
/// See Also
/// --------
/// distance : Minimum pairwise distance.
/// nearest_points : Closest-pair witness points.
/// shortest_line : Connecting line between closest points.
/// hausdorff_distance : Hausdorff (set-to-set) similarity distance.
/// frechet_distance : Curve-to-curve similarity (linestrings).
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> a, b = gm.Point(13.0, 52.0, space=gm.Space(crs=4326)), gm.Point(13.1, 52.0, space=gm.Space(crs=4326))
/// >>> gm.dwithin(a, b, 7000)
/// True
#[pyfunction]
#[pyo3(signature = (left, right, distance, *, unit = None, metric = None))]
pub(crate) fn dwithin(
    py: Python<'_>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
    distance: &Bound<'_, PyAny>,
    unit: Option<DistanceUnit>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    let selection = parse_metric(metric)?;
    let left = crate::normalize_geometry_batch(py, left)?;
    let right = crate::normalize_geometry_batch(py, right)?;
    let left_array = exact_geometry_array(&left);
    let right_array = exact_geometry_array(&right);
    // The per-element distance lane needs an array operand (its result is one
    // bool per row); the broadcast length comes from that operand.
    let Some(len) = (match (left_array, right_array) {
        (Some(array), _) | (None, Some(array)) => Some(array.len()),
        (None, None) => None,
    }) else {
        // Two scalars: a single bool, so the distance must be scalar too.
        let distance = validate_dwithin_distance_arg(distance)?;
        let left_input = classify_required(&left)?;
        let right_input = classify_required(&right)?;
        let admission =
            crate::dispatch::RelationshipAdmission::new(left_input, right_input, "dwithin")?;
        return crate::dispatch::dispatch_dwithin_admitted(
            py, &admission, distance, unit, selection,
        );
    };
    let distance = crate::F64Param::parse_raw(distance, "distance", len)?;
    distance.try_validate(|value| validate_dwithin_distance(value).map(|_| ()))?;
    let left_input = classify_required(&left)?;
    let right_input = classify_required(&right)?;
    let admission =
        crate::dispatch::RelationshipAdmission::new(left_input, right_input, "dwithin")?;
    let Some(scalar) = distance.as_scalar() else {
        return crate::broadcast::array_crs_dwithin_per_element(
            py,
            &admission,
            &distance,
            crate::dispatch::MetricOp::Dwithin,
            unit,
            selection,
        );
    };
    crate::dispatch::dispatch_dwithin_admitted(
        py,
        &admission,
        validate_dwithin_distance(scalar)?,
        unit,
        selection,
    )
}
