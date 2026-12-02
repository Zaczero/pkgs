use super::{
    GeographicFrame, MOrdinate, Point, PyErr, PyResult, Shape, ZOrdinate, crs, geographic,
    same_topological_coordinate,
};

pub(super) fn to_geodesic_point(frame: GeographicFrame, point: Point) -> PyResult<Point> {
    frame
        .to_geodesic_point(point)
        .map_err(|_| geographic::invalid_lonlat_error(point.x, point.y).into())
}

pub(super) fn point_from_geodesic(frame: GeographicFrame, point: Point) -> PyResult<Point> {
    frame
        .point_from_geodesic(point)
        .map_err(|error| PyErr::from(crs::CrsError::message(error.to_string())))
}

pub(super) fn bearing_degrees(dx: f64, dy: f64) -> f64 {
    let bearing = dx.atan2(dy).to_degrees();
    if bearing < 0.0 {
        bearing + 360.0
    } else {
        bearing
    }
}

pub(super) fn distance_rhumb_points(
    metric: &crs::GeodesicMetric,
    from: Point,
    to: Point,
) -> PyResult<f64> {
    let from = to_geodesic_point(metric.frame, from)?;
    let to = to_geodesic_point(metric.frame, to)?;
    Ok(crs::distance_rhumb_metric(
        metric, from.x, from.y, to.x, to.y,
    )?)
}

pub(super) fn rhumb_bearing_points(
    metric: &crs::GeodesicMetric,
    from: Point,
    to: Point,
) -> PyResult<f64> {
    let from_geodesic = to_geodesic_point(metric.frame, from)?;
    let to_geodesic = to_geodesic_point(metric.frame, to)?;
    if metric.frame.quotient_vertex(from.x, from.y) == metric.frame.quotient_vertex(to.x, to.y) {
        return Ok(0.0);
    }
    Ok(crs::rhumb_bearing_metric(
        metric,
        from_geodesic.x,
        from_geodesic.y,
        to_geodesic.x,
        to_geodesic.y,
    )?)
}

pub(super) fn destination_point_planar(
    to_metre: f64,
    from: Point,
    bearing: f64,
    distance: f64,
) -> PyResult<Point> {
    if same_topological_coordinate(distance, 0.0) {
        return Ok(from);
    }
    let (sine, cosine) = crate::crs::sincos_degrees(bearing, 0.0);
    let step = distance / to_metre;
    if !step.is_finite() && distance.is_finite() {
        // An oversized native step can still produce finite coordinates after
        // applying the direction and adding the original point.
        let step = crate::geometry::ExactRational::from_f64(distance)
            .try_quotient(&crate::geometry::ExactRational::from_f64(to_metre))?;
        let coordinate = |origin: f64, direction: f64| -> crate::error::Result<f64> {
            step.try_product(&crate::geometry::ExactRational::from_f64(direction))?
                .try_add(&crate::geometry::ExactRational::from_f64(origin))?
                .round()
        };
        return Ok(Point::new_axes(
            coordinate(from.x, sine)?,
            coordinate(from.y, cosine)?,
            ZOrdinate(from.z()),
            MOrdinate(from.m()),
        )?);
    }
    Ok(Point::new_axes(
        step * sine + from.x,
        step * cosine + from.y,
        ZOrdinate(from.z()),
        MOrdinate(from.m()),
    )?)
}

pub(super) fn destination_point(
    model: &crs::MetricModel,
    from: Point,
    bearing: f64,
    distance: f64,
) -> PyResult<Point> {
    match model {
        crs::MetricModel::Geodesic { frame, .. } => {
            crs::ensure_geographic_lonlat_in_frame(*frame, from.x, from.y)?;
            let metric = crs::GeodesicMetric::from_selected_model(model)?;
            Ok(destination_point_on_geodesic(
                &metric.geodesic,
                metric.frame,
                from,
                bearing,
                distance,
            )?)
        },
        crs::MetricModel::Planar { to_metre } => {
            destination_point_planar(to_metre.get(), from, bearing, distance)
        },
    }
}

pub(super) fn destination_point_on_geodesic(
    geodesic: &geographiclib_rs::Geodesic,
    frame: GeographicFrame,
    from: Point,
    bearing: f64,
    distance: f64,
) -> crate::error::Result<Point> {
    if same_topological_coordinate(distance, 0.0) {
        frame
            .to_geodesic_point(from)
            .map_err(|_| geographic::invalid_lonlat_error(from.x, from.y))?;
        return Ok(from);
    }
    let from_geodesic = frame
        .to_geodesic_point(from)
        .map_err(|_| geographic::invalid_lonlat_error(from.x, from.y))?;
    let (x, y) = crs::geodesic_destination(
        geodesic,
        from_geodesic.x,
        from_geodesic.y,
        bearing,
        distance,
    )?;
    let point = Point::new_axes(x, y, ZOrdinate(from.z()), MOrdinate(from.m()))?;
    frame
        .point_from_geodesic(point)
        .map_err(|error| crate::crs::CrsError::message(error.to_string()))
}

pub(super) fn rhumb_destination_point(
    metric: &crs::GeodesicMetric,
    from: Point,
    bearing: f64,
    distance: f64,
) -> PyResult<Shape> {
    if same_topological_coordinate(distance, 0.0) {
        to_geodesic_point(metric.frame, from)?;
        return Ok(Shape::Point(from));
    }
    let from_geodesic = to_geodesic_point(metric.frame, from)?;
    let Some((x, y)) =
        crs::rhumb_destination_metric(metric, from_geodesic.x, from_geodesic.y, bearing, distance)?
    else {
        return Err(crate::geometry::GeometryErrorKind::message(
            "destination(path='rhumb') crosses a pole, where the destination longitude is \
             indeterminate",
        )
        .into());
    };
    Ok(Shape::Point(point_from_geodesic(
        metric.frame,
        Point::new_axes(x, y, ZOrdinate(from.z()), MOrdinate(from.m()))?,
    )?))
}

pub(super) fn interpolate_point_on_geodesic(
    geodesic: &geographiclib_rs::Geodesic,
    frame: GeographicFrame,
    from: Point,
    to: Point,
    distance: f64,
    normalized: bool,
) -> crate::error::Result<Point> {
    let from_geodesic = frame
        .to_geodesic_point(from)
        .map_err(|_| geographic::invalid_lonlat_error(from.x, from.y))?;
    let to_geodesic = frame
        .to_geodesic_point(to)
        .map_err(|_| geographic::invalid_lonlat_error(to.x, to.y))?;
    // One inverse (dist+az) + optional direct — total distance is never
    // solved as a separate inverse first.
    let (x, y, ratio) = crs::geodesic_point_between(
        geodesic,
        from_geodesic.x,
        from_geodesic.y,
        to_geodesic.x,
        to_geodesic.y,
        distance,
        normalized,
    )?;
    if same_topological_coordinate(ratio, 0.0) {
        return Ok(from);
    }
    if same_topological_coordinate(ratio, 1.0) {
        return Ok(to);
    }
    let point = Point::new_axes(
        x,
        y,
        ZOrdinate(crate::geometry::interpolate_optional_ordinate(
            from.z(),
            to.z(),
            ratio,
        )),
        MOrdinate(crate::geometry::interpolate_optional_ordinate(
            from.m(),
            to.m(),
            ratio,
        )),
    )?;
    frame
        .point_from_geodesic(point)
        .map_err(|error| crate::crs::CrsError::message(error.to_string()))
}

pub(super) fn interpolate_point_planar(
    to_metre: f64,
    from: Point,
    to: Point,
    distance: f64,
    normalized: bool,
) -> PyResult<Shape> {
    let native = (to.x - from.x).hypot(to.y - from.y);
    let total = native * to_metre;
    let ratio = if normalized {
        distance
    } else if (native.is_infinite()
        || (!native.is_normal() && to_metre > 1.0)
        || !total.is_normal())
        && distance.is_finite()
        && distance > 0.0
        && native != 0.0
    {
        crate::geometry::point_interpolation_ratio(from.xy(), to.xy(), distance, to_metre)?
    } else if total == 0.0 {
        0.0
    } else {
        distance / total
    }
    .clamp(0.0, 1.0);
    if same_topological_coordinate(ratio, 0.0) {
        return Ok(Shape::Point(from));
    }
    if same_topological_coordinate(ratio, 1.0) {
        return Ok(Shape::Point(to));
    }
    // Stable lerp: `start*(1-t)+end*t` avoids the `(end-start)*t`
    // overflow class on extreme-but-finite endpoints.
    Ok(Shape::Point(crate::geometry::lerp_point(from, to, ratio)))
}

pub(super) fn interpolate_point(
    model: &crs::MetricModel,
    from: Point,
    to: Point,
    distance: f64,
    normalized: bool,
) -> PyResult<Shape> {
    match model {
        crs::MetricModel::Geodesic { frame, .. } => {
            crs::ensure_geographic_lonlat_in_frame(*frame, from.x, from.y)?;
            crs::ensure_geographic_lonlat_in_frame(*frame, to.x, to.y)?;
            let metric = crs::GeodesicMetric::from_selected_model(model)?;
            Ok(Shape::Point(interpolate_point_on_geodesic(
                &metric.geodesic,
                metric.frame,
                from,
                to,
                distance,
                normalized,
            )?))
        },
        crs::MetricModel::Planar { to_metre } => {
            interpolate_point_planar(to_metre.get(), from, to, distance, normalized)
        },
    }
}

pub(super) fn rhumb_interpolate_point(
    metric: &crs::GeodesicMetric,
    from: Point,
    to: Point,
    distance: f64,
    normalized: bool,
) -> PyResult<Shape> {
    let from_geodesic = to_geodesic_point(metric.frame, from)?;
    let to_geodesic = to_geodesic_point(metric.frame, to)?;
    if metric.frame.quotient_vertex(from.x, from.y) == metric.frame.quotient_vertex(to.x, to.y) {
        let ratio = if normalized {
            distance.clamp(0.0, 1.0)
        } else {
            0.0
        };
        if same_topological_coordinate(ratio, 0.0) {
            return Ok(Shape::Point(from));
        }
        if same_topological_coordinate(ratio, 1.0) {
            return Ok(Shape::Point(to));
        }
        return Ok(Shape::Point(Point::new_axes(
            from.x,
            from.y,
            ZOrdinate(crate::geometry::interpolate_optional_ordinate(
                from.z(),
                to.z(),
                ratio,
            )),
            MOrdinate(crate::geometry::interpolate_optional_ordinate(
                from.m(),
                to.m(),
                ratio,
            )),
        )?));
    }
    let Some((x, y, ratio)) = crs::rhumb_point_between_metric(
        metric,
        from_geodesic.x,
        from_geodesic.y,
        to_geodesic.x,
        to_geodesic.y,
        distance,
        normalized,
    )?
    else {
        return Err(crate::geometry::GeometryErrorKind::message(
            "point_between(path='rhumb') crosses a pole, where the destination longitude is \
             indeterminate",
        )
        .into());
    };
    if same_topological_coordinate(ratio, 0.0) {
        return Ok(Shape::Point(from));
    }
    if same_topological_coordinate(ratio, 1.0) {
        return Ok(Shape::Point(to));
    }
    Ok(Shape::Point(point_from_geodesic(
        metric.frame,
        Point::new_axes(
            x,
            y,
            ZOrdinate(crate::geometry::interpolate_optional_ordinate(
                from.z(),
                to.z(),
                ratio,
            )),
            MOrdinate(crate::geometry::interpolate_optional_ordinate(
                from.m(),
                to.m(),
                ratio,
            )),
        )?,
    )?))
}
