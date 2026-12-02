use pyo3::IntoPyObjectExt as _;

use super::adapters::{geometry_point, input_len, is_missing, point_operand, row_zero};
use super::rows::{
    PointOperand, PreparedPointOperand, point_operand_input, row_missing, union_missing_masks,
};
use super::{
    Bound, GeometryInput, MetricOp, Point, Py, PyAny, PyGeometry, PyResult, Python, Space,
    ValidityMask, classify_required, crs, ensure_same_len, expected_geometry_or_array,
    float64_array, pyfunction,
};
use crate::py::metric::parse_metric;

fn cross_track_model(space: &Space, selection: crs::MetricSelection) -> PyResult<crs::MetricModel> {
    let model = crate::broadcast::resolve_selected_metric_at(
        space,
        selection,
        None,
        MetricOp::CrossTrackDistance,
        None,
    )?;
    if matches!(model, crs::MetricModel::Planar { .. }) {
        return Err(crate::geometry::GeometryErrorKind::message(
            "cross_track_distance requires a geographic measuring surface",
        )
        .into());
    }
    Ok(model)
}

fn resolve_cross_track_metric(
    model: &crs::MetricModel,
    points: [Point; 3],
) -> PyResult<crs::GeodesicMetric> {
    let crs::MetricModel::Geodesic { frame, .. } = model else {
        unreachable!("cross-track model admission requires a geographic surface");
    };
    let [probe, from, to] = points;
    crs::admit_cross_track_source(*frame, [from, to])?;
    crs::ensure_geographic_lonlat_in_frame(*frame, probe.x, probe.y)?;
    Ok(crs::GeodesicMetric::from_selected_model(model)?)
}

fn point_cross_track_distance(
    geometry: &PyGeometry,
    start: &PyGeometry,
    end: &PyGeometry,
    selection: crs::MetricSelection,
) -> PyResult<f64> {
    const OP: MetricOp = MetricOp::CrossTrackDistance;
    let probe = point_operand(geometry, OP)?;
    let from = point_operand(start, OP)?;
    let to = point_operand(end, OP)?;
    geometry.frame.compatible_points(&start.frame, OP.name())?;
    geometry.frame.compatible_points(&end.frame, OP.name())?;
    let model = cross_track_model(&geometry.frame, selection)?;
    let (Some(probe), Some(from), Some(to)) = (probe, from, to) else {
        return Ok(f64::NAN);
    };
    let metric = resolve_cross_track_metric(&model, [probe, from, to])?;
    cross_track_points(&metric, probe, from, to)
}

fn cross_track_points(
    metric: &crs::GeodesicMetric,
    probe: Point,
    from: Point,
    to: Point,
) -> PyResult<f64> {
    Ok(crs::normal_great_circle_distance(metric, probe, [
        from, to,
    ])?)
}

fn cross_track_point_rows<const HAS_MISSING: bool>(
    model: &crs::MetricModel,
    points: &PreparedPointOperand<'_>,
    starts: &PreparedPointOperand<'_>,
    ends: &PreparedPointOperand<'_>,
    len: usize,
    missing: Option<&ValidityMask>,
) -> PyResult<Vec<f64>> {
    let mut metric = None;
    (0..len)
        .map(|row| {
            if row_missing::<HAS_MISSING>(missing, row) {
                return Ok(f64::NAN);
            }
            let (p, s, e) = (points.get(row), starts.get(row), ends.get(row));
            if metric.is_none() {
                metric = Some(
                    resolve_cross_track_metric(model, [p, s, e])
                        .map_err(|err| crate::note_array_row(err, row))?,
                );
            }
            cross_track_points(
                metric.as_ref().expect("the point metric is resolved"),
                p,
                s,
                e,
            )
            .map_err(|err| crate::note_array_row(err, row))
        })
        .collect()
}

fn cross_track_point_rows_dispatch(
    model: &crs::MetricModel,
    points: PointOperand<'_>,
    starts: PointOperand<'_>,
    ends: PointOperand<'_>,
    len: usize,
    missing: Option<&ValidityMask>,
) -> PyResult<Vec<f64>> {
    let points = points.prepare();
    let starts = starts.prepare();
    let ends = ends.prepare();
    missing.map_or_else(
        || cross_track_point_rows::<false>(model, &points, &starts, &ends, len, None),
        |mask| cross_track_point_rows::<true>(model, &points, &starts, &ends, len, Some(mask)),
    )
}

fn cross_track_broadcast(
    py: Python<'_>,
    point: &Bound<'_, PyAny>,
    start: &Bound<'_, PyAny>,
    end: &Bound<'_, PyAny>,
    selection: crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    const OP: MetricOp = MetricOp::CrossTrackDistance;
    use GeometryInput::{Many, One};
    let point_in = classify_required(point)?;
    let start_in = classify_required(start)?;
    let end_in = classify_required(end)?;

    let mut broadcast_len = None;
    for len in [&point_in, &start_in, &end_in]
        .into_iter()
        .filter_map(|input| input_len(*input))
    {
        if let Some(previous) = broadcast_len {
            ensure_same_len(previous, len)?;
        } else {
            broadcast_len = Some(len);
        }
    }
    let row_at = |input: &GeometryInput<'_>, row: usize| -> PyResult<PyGeometry> {
        Ok(match input {
            One(geometry) => (*geometry).clone(),
            Many(array) => array.geometry_at(row).map_err(crate::PyErr::from)?,
        })
    };
    match (&point_in, &start_in, &end_in) {
        (One(p), One(s), One(e)) if broadcast_len.is_none() => {
            p.frame.compatible_points(&s.frame, OP.name())?;
            p.frame.compatible_points(&e.frame, OP.name())?;
            match (geometry_point(p), geometry_point(s), geometry_point(e)) {
                (Some(probe), Some(start), Some(end)) => {
                    let model = cross_track_model(&p.frame, selection)?;
                    let metric = resolve_cross_track_metric(&model, [probe, start, end])?;
                    cross_track_points(&metric, probe, start, end)?.into_py_any(py)
                },
                _ => point_cross_track_distance(p, s, e, selection)?.into_py_any(py),
            }
        },
        _ if broadcast_len.is_some() => {
            let len = broadcast_len.expect("checked above");
            point_in
                .space()
                .compatible_points(start_in.space(), OP.name())?;
            point_in
                .space()
                .compatible_points(end_in.space(), OP.name())?;
            let missing = union_missing_masks([point_in, start_in, end_in]);
            if let (Some(points), Some(starts), Some(ends)) = (
                point_operand_input(point_in),
                point_operand_input(start_in),
                point_operand_input(end_in),
            ) {
                let model = cross_track_model(point_in.space(), selection).map_err(row_zero)?;
                return float64_array(
                    py,
                    py.detach(move || {
                        cross_track_point_rows_dispatch(
                            &model,
                            points,
                            starts,
                            ends,
                            len,
                            missing.as_ref(),
                        )
                    })?,
                );
            }
            let model = cross_track_model(point_in.space(), selection)?;
            float64_array(
                py,
                py.detach(move || {
                    let mut metric = None;
                    (0..len)
                        .map(|row| {
                            if is_missing(missing.as_ref(), row) {
                                return Ok(f64::NAN);
                            }
                            let (p, s, e) = (
                                row_at(&point_in, row)?,
                                row_at(&start_in, row)?,
                                row_at(&end_in, row)?,
                            );
                            let (Some(probe), Some(start), Some(end)) = (
                                point_operand(&p, OP)?,
                                point_operand(&s, OP)?,
                                point_operand(&e, OP)?,
                            ) else {
                                return Ok(f64::NAN);
                            };
                            if metric.is_none() {
                                metric = Some(
                                    resolve_cross_track_metric(&model, [probe, start, end])
                                        .map_err(|err| crate::note_array_row(err, row))?,
                                );
                            }
                            cross_track_points(
                                metric.as_ref().expect("the point metric is resolved"),
                                probe,
                                start,
                                end,
                            )
                            .map_err(|err| crate::note_array_row(err, row))
                        })
                        .collect::<PyResult<Vec<_>>>()
                })?,
            )
        },
        _ => Err(expected_geometry_or_array()),
    }
}

/// Signed distance from a point to the great circle through ``start`` and
/// ``end``, in meters.
///
/// Positive when the point lies left of the directed path ``start -> end``,
/// negative right, zero on it. The reference is a normal-sphere great circle;
/// its distance is measured on the selected spheroid. Geographic CRS only.
/// An empty point yields ``nan``.
///
/// Parameters
/// ----------
/// point, start, end : Point or GeometryArray
///     The probe point and two distinct endpoints defining the directed path;
///     all must share a CRS.
/// metric : Sphere, optional
///     Measuring surface. The default is the CRS ellipsoid. Cartesian metrics
///     do not define a physical cross-track distance.
///
/// Returns
/// -------
/// float or numpy.ndarray
///     Signed meters off-path.
///
/// Raises
/// ------
/// GeometryTypeError
///     If any operand is not a `Point`.
/// CRSMismatchError
///     If the operands' CRS or coordinate-epoch metadata differ.
/// GeometryError
///     If the selected metric is Cartesian or the CRS is not geographic.
/// CRSError
///     If geographic coordinates or the CRS cannot be admitted.
/// InvalidGeometryError
///     If ``start`` and ``end`` are coincident or antipodal and therefore do
///     not define a unique great circle.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> a, b = gm.Point(0, 0, space=gm.Space(crs=4326)), gm.Point(1, 0, space=gm.Space(crs=4326))
/// >>> probe = gm.Point(0.5, 0.1, space=gm.Space(crs=4326))
/// >>> round(gm.cross_track_distance(probe, a, b) / 1000, 1)
/// 11.1
#[pyfunction]
#[pyo3(signature = (point, start, end, *, metric = None))]
pub(crate) fn cross_track_distance(
    py: Python<'_>,
    point: &Bound<'_, PyAny>,
    start: &Bound<'_, PyAny>,
    end: &Bound<'_, PyAny>,
    metric: Option<&Bound<'_, PyAny>>,
) -> PyResult<Py<PyAny>> {
    cross_track_broadcast(py, point, start, end, parse_metric(metric)?)
}
