use crate::array::ArrayRow;
use crate::geometry::publication::{GeometryOutput, PublicationRows};
use crate::geometry::storage::ValidityMask;
use crate::py::support::{
    CoordinateAxes, Point, PyGeometry, PyGeometryArray, PyResult, Python, Shape,
    metric_nearest_points_resolved, rows_err,
};

/// Build the `(left, right)` witness point columns from per-row nearest
/// pairs. A `None` row is an empty operand → `(POINT EMPTY, POINT EMPTY)`
/// (the output-type sentinel), so an empty row never aborts the batch; a
/// present row is dropped to its common axes — both via
/// [`crate::geometry::nearest_point_pair`].
pub(crate) fn nearest_point_columns_masked(
    pairs: impl ExactSizeIterator<Item = crate::error::Result<(Option<(Point, Point)>, CoordinateAxes)>>,
    missing: Option<&ValidityMask>,
    domain: crate::geometry::TopologyDomain,
) -> Result<(PublicationRows, PublicationRows), (usize, crate::error::Error)> {
    let pair_count = pairs.len();
    if missing.is_some_and(|mask| mask.len() != pair_count) {
        return Err((
            0,
            crate::geometry::GeometryErrorKind::Invalid(
                "nearest-point validity does not match its output rows".into(),
            )
            .into(),
        ));
    }
    let mut left = PublicationRows::with_capacity(pair_count);
    let mut right = PublicationRows::with_capacity(pair_count);
    for (row, pair) in pairs.enumerate() {
        let (pair, common) = pair.map_err(|error| (row, error))?;
        if missing.is_some_and(|mask| mask.is_missing(row)) {
            left.try_push_missing().map_err(|error| (row, error))?;
            right.try_push_missing().map_err(|error| (row, error))?;
            continue;
        }
        let (left_shape, right_shape) = crate::geometry::nearest_point_pair(pair.as_ref(), common);
        if domain.is_geographic() {
            left.try_push_drawing(left_shape, row, "nearest_points")
                .map_err(|error| (row, error))?;
            right
                .try_push_drawing(right_shape, row, "nearest_points")
                .map_err(|error| (row, error))?;
        } else {
            left.try_push(GeometryOutput::Shape(left_shape))
                .map_err(|error| (row, error))?;
            right
                .try_push(GeometryOutput::Shape(right_shape))
                .map_err(|error| (row, error))?;
        }
    }
    Ok((left, right))
}

pub(crate) fn fixed_geometry_array_nearest_points_admitted(
    py: Python<'_>,
    fixed: &PyGeometry,
    array: &PyGeometryArray,
    fixed_is_left: bool,
    model: &crate::crs::MetricModel,
    admission: &crate::dispatch::RelationshipAdmission<'_>,
) -> PyResult<(PyGeometryArray, PyGeometryArray)> {
    let (left_space, right_space) = if fixed_is_left {
        (&fixed.frame, &array.frame)
    } else {
        (&array.frame, &fixed.frame)
    };
    let fixed_plan = fixed.prepared_plan();
    let array_owned = array.clone();
    let publication_domain =
        crate::geometry::topology_domain_at(&fixed.frame, admission.state.as_deref())?;
    if let crate::crs::MetricModel::Geodesic {
        crs,
        state,
        sphere: None,
        ..
    } = model
        && let Some(domain) = admission.uniform_domain()
        && matches!(domain, crate::geometry::TopologyDomain::Chart(_))
    {
        let crs = std::sync::Arc::clone(crs);
        let state = std::sync::Arc::clone(state);
        let fixed_cache = fixed.frame_cache();
        let rows = py.detach(move || {
            let mut rows = array_owned.row_operation();
            crate::crs::with_resolved_ellipsoid_metric_at(
                &crs,
                &[fixed_plan.shape()],
                &state,
                |crs, metric| {
                    let (semi_major, flattening) = metric.ellipsoid_parameters();
                    let pairs = rows
                        .rows_with_missing(|| (None::<(Point, Point)>, CoordinateAxes::XY))
                        .map(|logical_row| {
                            let ArrayRow::Present(row) = logical_row else {
                                return Ok((None, CoordinateAxes::XY));
                            };
                            let row_index = row.logical();
                            let element = rows.prepared(row)?;
                            let element_cache = rows.frame_cache(row_index);
                            let common =
                                crate::geometry::common_axes(fixed_plan.shape(), element.shape());
                            if fixed_is_left {
                                fixed_plan.geodesic_nearest_points_cached(
                                    &fixed_cache,
                                    &element,
                                    &element_cache,
                                    crs,
                                    semi_major,
                                    flattening,
                                    metric,
                                    None,
                                )
                            } else {
                                element.geodesic_nearest_points_cached(
                                    &element_cache,
                                    &fixed_plan,
                                    &fixed_cache,
                                    crs,
                                    semi_major,
                                    flattening,
                                    metric,
                                    None,
                                )
                            }
                            .map(|pair| (pair, common))
                        });
                    Ok(nearest_point_columns_masked(
                        pairs,
                        array_owned.missing(),
                        domain,
                    ))
                },
            )
        })?;
        let (left, right) = rows.map_err(rows_err)?;
        return Ok((
            left.finish(left_space.clone())?,
            right.finish(right_space.clone())?,
        ));
    }
    let resolved = crate::crs::ResolvedMetric::from_model(model)?;
    let fixed_cache = fixed.frame_cache();
    let pairs = py
        .detach(move || {
            let mut rows = array_owned.row_operation();
            let literal_metric = match &resolved {
                crate::crs::ResolvedMetric::Geodesic(metric) => Some(metric),
                crate::crs::ResolvedMetric::Planar { .. } => None,
            };
            let mut literal_search = None;
            let pairs = rows
                .rows_with_missing(|| (None::<(Point, Point)>, CoordinateAxes::XY))
                .map(|logical_row| {
                    let ArrayRow::Present(row) = logical_row else {
                        return Ok((None, CoordinateAxes::XY));
                    };
                    let row_index = row.logical();
                    let fixed_row = crate::geometry::storage::ShapeRow::from(fixed_plan.shape());
                    let (source_frame, domain) = if fixed_is_left {
                        admission.interpretation(fixed_row, row.row(), "nearest_points")?
                    } else {
                        admission.interpretation(row.row(), fixed_row, "nearest_points")?
                    };
                    let element = rows.prepared(row)?;
                    let common = crate::geometry::common_axes(fixed_plan.shape(), element.shape());
                    let element_cache = rows.frame_cache(row_index);
                    if let (
                        Some(metric),
                        crate::geometry::TopologyDomain::Cartesian,
                        Shape::Point(point),
                    ) = (literal_metric, domain, element.shape())
                        && !matches!(fixed_plan.shape(), Shape::Point(_))
                    {
                        crate::crs::ensure_geographic_domain_in_frame(
                            metric.frame,
                            element.shape(),
                        )?;
                        if literal_search.is_none() {
                            crate::crs::ensure_geographic_domain_in_frame(
                                metric.frame,
                                fixed_plan.shape(),
                            )?;
                            metric.ensure_measuring_surface()?;
                            literal_search =
                                Some(crate::geometry::LiteralPointSearch::<true>::new(
                                    fixed_plan.shape(),
                                    metric,
                                )?);
                        }
                        let target = literal_search
                            .as_mut()
                            .expect("literal support was just prepared")
                            .nearest_point(*point, common)?;
                        return Ok((
                            target.map(|target| {
                                if fixed_is_left {
                                    (target, *point)
                                } else {
                                    (*point, target)
                                }
                            }),
                            common,
                        ));
                    }
                    let fixed_plan_ref: &crate::geometry::PreparedPlan = &fixed_plan;
                    let element_ref: &crate::geometry::PreparedPlan = &element;
                    let fixed_cache_ref: &crate::geometry::FrameDependentCaches = &fixed_cache;
                    let element_cache_ref: &crate::geometry::FrameDependentCaches = &element_cache;
                    let (left, left_cache, right, right_cache) = if fixed_is_left {
                        (
                            fixed_plan_ref,
                            fixed_cache_ref,
                            element_ref,
                            element_cache_ref,
                        )
                    } else {
                        (
                            element_ref,
                            element_cache_ref,
                            fixed_plan_ref,
                            fixed_cache_ref,
                        )
                    };
                    if common.has_z() || common.has_m() {
                        crate::broadcast::with_source_arc_context(
                            &resolved,
                            source_frame,
                            domain,
                            |context| {
                                metric_nearest_points_resolved(
                                    &resolved,
                                    left,
                                    left_cache,
                                    right,
                                    right_cache,
                                    domain,
                                    Some(context),
                                )
                            },
                        )
                    } else {
                        metric_nearest_points_resolved(
                            &resolved,
                            left,
                            left_cache,
                            right,
                            right_cache,
                            domain,
                            None,
                        )
                    }
                    .map(|pair| (pair, common))
                });
            nearest_point_columns_masked(pairs, array_owned.missing(), publication_domain)
        })
        .map_err(crate::broadcast::rows_err)?;
    Ok((
        pairs.0.finish(left_space.clone())?,
        pairs.1.finish(right_space.clone())?,
    ))
}

/// The query point of a linear-referencing locate. POINT EMPTY becomes the
/// NaN point, the form an empty point takes in a point column, which locates
/// nowhere.
pub(crate) fn locate_query(shape: &Shape) -> crate::error::Result<Point> {
    Ok(shape
        .point_operand("line_locate")?
        .unwrap_or(Point::new_raw_xy(f64::NAN, f64::NAN)))
}
