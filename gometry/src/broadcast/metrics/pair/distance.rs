use super::{
    FrameDependentCachePair, FrameDependentCaches, Point, PreparedPlan, Shape, SourceArcCapture,
    SourceArcContext, TopologyDomain, crs, dispatch_resolved_metric, ensure_geodesic_shape,
    prepare_geodesic_pair,
};
use crate::geometry::space::ReinterpretationAdmission;

/// Measure a spherical point/line pair with source-conditioned wide scaling.
///
/// A line's occupied support is the union of its original arcs. Measure those
/// arcs directly, retaining angular scale until multiplication by the radius.
pub(crate) fn point_spherical_line_distance(
    metric: &crs::GeodesicMetric,
    point: Point,
    line: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> crate::error::Result<Option<f64>> {
    use crate::geometry::Coordinates as _;

    let Some(radius) = metric.spherical_radius() else {
        return Ok(None);
    };
    if !matches!(line, Shape::LineString(_) | Shape::MultiLineString(_)) {
        return Ok(None);
    }
    let mut best = f64::INFINITY;
    line.try_for_each_segment_chain(|chain| -> crate::error::Result<()> {
        for source in chain.segment_pairs() {
            let distance = crs::spherical_point_arc_distance(frame, radius, point, source)?;
            best = best.min(distance);
        }
        Ok(())
    })?;
    Ok(Some(best))
}

/// Settle coordinate-defined normal-arc contact before physical underflow.
/// `None` leaves general great-circle membership with the selected-source query.
fn point_spherical_line_zero_contact(
    point: Point,
    line: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> crate::error::Result<Option<bool>> {
    use crate::geometry::Coordinates as _;
    if !matches!(line, Shape::LineString(_) | Shape::MultiLineString(_)) {
        return Ok(None);
    }
    let mut contact = false;
    let mut unknown = false;
    line.try_for_each_segment_chain(|chain| -> crate::error::Result<()> {
        for source in chain.segment_pairs() {
            match crate::geographic::NormalArc::axis_position(frame, source, point)? {
                crate::geographic::NormalAxisPosition::Parameter(_) => contact = true,
                crate::geographic::NormalAxisPosition::Outside => {},
                crate::geographic::NormalAxisPosition::Unsupported => unknown = true,
            }
        }
        Ok(())
    })?;
    Ok(if contact {
        Some(true)
    } else if unknown {
        None
    } else {
        Some(false)
    })
}

pub(crate) fn pair_distance_planar(
    to_metre: f64,
    a: &PreparedPlan,
    b: &PreparedPlan,
) -> crate::error::Result<f64> {
    a.distance_scaled(b, to_metre)
}

/// A selected sphere's point distance, scaled before narrowing to binary64.
fn spherical_point_pair_distance(
    metric: &crs::GeodesicMetric,
    a: &Shape,
    b: &Shape,
) -> crate::error::Result<Option<crate::geometry::ExactDyadic>> {
    let (Some(radius), Shape::Point(left), Shape::Point(right)) = (metric.spherical_radius(), a, b)
    else {
        return Ok(None);
    };
    ensure_geodesic_shape(metric.frame, a)?;
    ensure_geodesic_shape(metric.frame, b)?;
    crs::spherical_point_distance_wide(metric.frame, radius, *left, *right).map(Some)
}

/// Measure a point against every present member of a multipoint.
pub(crate) fn point_multipoint_distance(
    metric: &crs::GeodesicMetric,
    a: &Shape,
    b: &Shape,
) -> crate::error::Result<Option<f64>> {
    use crate::geometry::{Coordinates as _, GeodesicMetric as _};

    let (point, points) = match (a, b) {
        (Shape::Point(point), Shape::MultiPoint(points))
        | (Shape::MultiPoint(points), Shape::Point(point)) => (*point, points),
        _ => return Ok(None),
    };
    if a.is_empty() || b.is_empty() {
        return Ok(None);
    }
    ensure_geodesic_shape(metric.frame, a)?;
    ensure_geodesic_shape(metric.frame, b)?;
    if let Some(radius) = metric.spherical_radius() {
        let mut best: Option<crate::geometry::ExactDyadic> = None;
        for candidate in points.iter_coords() {
            let value = crs::spherical_point_distance_wide(metric.frame, radius, point, candidate)?;
            if best.as_ref().is_none_or(|best| value.cmp(best).is_lt()) {
                best = Some(value);
            }
        }
        return best
            .map_or(
                Ok(f64::INFINITY),
                crate::geometry::round_nonnegative_distance,
            )
            .map(Some);
    }
    let mut best = f64::INFINITY;
    for candidate in points.iter_coords() {
        let value = crs::finite(
            metric.segment_length(point, candidate),
            crs::GeodesicCalculation::Distance,
        )?;
        best = best.min(value);
    }
    Ok(Some(best))
}

pub(crate) fn pair_distance_geodesic(
    metric: &crs::GeodesicMetric,
    a: &PreparedPlan,
    a_cache: &FrameDependentCaches,
    b: &PreparedPlan,
    b_cache: &FrameDependentCaches,
) -> crate::error::Result<f64> {
    if a.shape().is_empty() || b.shape().is_empty() {
        return Ok(f64::INFINITY);
    }
    if let Some(distance) = spherical_point_pair_distance(metric, a.shape(), b.shape())? {
        return crate::geometry::round_nonnegative_distance(distance);
    }
    let (ellipsoid, semi_major, flattening) = prepare_geodesic_pair(
        &metric.geodesic,
        a,
        b,
        metric.frame,
        metric.state.generation,
    )?;
    crs::finite(
        a.geodesic_distance_cached(
            a_cache,
            b,
            b_cache,
            &metric.crs,
            semi_major,
            flattening,
            &ellipsoid,
        )?,
        crs::GeodesicCalculation::Distance,
    )
}

pub(crate) fn pair_dwithin_planar(
    to_metre: f64,
    a: &PreparedPlan,
    b: &PreparedPlan,
    distance: f64,
) -> crate::error::Result<bool> {
    let distance = crate::DwithinDistance::try_new("distance", distance)?;
    a.dwithin_scaled(b, distance.get(), to_metre)
}

pub(crate) fn pair_dwithin_geodesic(
    metric: &crs::GeodesicMetric,
    a: &PreparedPlan,
    a_cache: &FrameDependentCaches,
    b: &PreparedPlan,
    b_cache: &FrameDependentCaches,
    distance: f64,
) -> crate::error::Result<bool> {
    let distance = crate::DwithinDistance::try_new("distance", distance)?;
    pair_dwithin_geodesic_validated(metric, a, a_cache, b, b_cache, distance)
}

// Zero and positive infinity select exact threshold semantics.
fn pair_dwithin_geodesic_validated(
    metric: &crs::GeodesicMetric,
    a: &PreparedPlan,
    a_cache: &FrameDependentCaches,
    b: &PreparedPlan,
    b_cache: &FrameDependentCaches,
    distance: crate::DwithinDistance,
) -> crate::error::Result<bool> {
    let distance = distance.get();
    if a.shape().is_empty() || b.shape().is_empty() {
        return Ok(false);
    }
    if distance == f64::INFINITY {
        ensure_geodesic_shape(metric.frame, a.shape())?;
        ensure_geodesic_shape(metric.frame, b.shape())?;
        return Ok(true);
    }
    if let Some(estimate) = spherical_point_pair_distance(metric, a.shape(), b.shape())? {
        if distance == 0.0
            && let (Shape::Point(left), Shape::Point(right)) = (a.shape(), b.shape())
        {
            return metric.frame.same_spherical_site(*left, *right);
        }
        // The angular carrier is a numerical estimate, not a certified bound.
        // Radius scaling precedes rounding, matching the published distance.
        return Ok(crate::geometry::round_nonnegative_distance(estimate)? <= distance);
    }
    let (ellipsoid, semi_major, flattening) = prepare_geodesic_pair(
        &metric.geodesic,
        a,
        b,
        metric.frame,
        metric.state.generation,
    )?;
    a.geodesic_dwithin_cached(
        a_cache,
        b,
        b_cache,
        &metric.crs,
        semi_major,
        flattening,
        &ellipsoid,
        distance,
    )
}

// Zero and positive infinity select exact threshold semantics.
pub(crate) fn pair_dwithin_geodesic_in_domain(
    metric: &crs::GeodesicMetric,
    a: &PreparedPlan,
    a_cache: &FrameDependentCaches,
    b: &PreparedPlan,
    b_cache: &FrameDependentCaches,
    domain: TopologyDomain,
    distance: f64,
) -> crate::error::Result<bool> {
    let validated = crate::DwithinDistance::try_new("distance", distance)?;
    let distance = validated.get();
    if metric.geodesic.f < 0.0 && !a.shape().is_empty() && !b.shape().is_empty() {
        if let TopologyDomain::Spherical(frame) = domain {
            let admission = ReinterpretationAdmission::Spherical(frame);
            admission.row(a.shape().into())?;
            admission.row(b.shape().into())?;
        } else {
            ensure_geodesic_shape(metric.frame, a.shape())?;
            ensure_geodesic_shape(metric.frame, b.shape())?;
        }
        metric.ensure_measuring_surface()?;
    }
    if distance == 0.0
        && let (Shape::Point(left), Shape::Point(right)) = (a.shape(), b.shape())
        && !a.shape().is_empty()
        && !b.shape().is_empty()
    {
        ensure_geodesic_shape(metric.frame, a.shape())?;
        ensure_geodesic_shape(metric.frame, b.shape())?;
        if metric.spherical_radius().is_some() {
            return metric.frame.same_spherical_site(*left, *right);
        }
        return Ok(metric.frame.quotient_vertex(left.x, left.y)
            == metric.frame.quotient_vertex(right.x, right.y));
    }
    let point_set_lane =
        metric.spherical_radius().is_some() || matches!(domain, TopologyDomain::Spherical(_));
    if point_set_lane && distance == 0.0 {
        use crate::geometry::Coordinates as _;

        let point_set = match (a.shape(), b.shape()) {
            (Shape::Point(point), Shape::MultiPoint(points))
            | (Shape::MultiPoint(points), Shape::Point(point))
                if !a.shape().is_empty() && !b.shape().is_empty() =>
            {
                Some((*point, points))
            },
            _ => None,
        };
        if let Some((point, points)) = point_set {
            ensure_geodesic_shape(metric.frame, a.shape())?;
            ensure_geodesic_shape(metric.frame, b.shape())?;
            if metric.spherical_radius().is_some() {
                let key = metric.frame.original_spherical_site_key(point);
                return Ok(points
                    .iter_coords()
                    .any(|site| metric.frame.original_spherical_site_key(site) == key));
            }
            let key = metric.frame.quotient_vertex(point.x, point.y);
            return Ok(points
                .iter_coords()
                .any(|site| metric.frame.quotient_vertex(site.x, site.y) == key));
        }
    } else if point_set_lane
        && distance.is_finite()
        && let Some(minimum) = point_multipoint_distance(metric, a.shape(), b.shape())?
    {
        return Ok(minimum <= distance);
    }
    if matches!(domain, TopologyDomain::Cartesian) {
        let point_and_target = match (a.shape(), b.shape()) {
            (Shape::Point(_), Shape::Point(_)) => None,
            (Shape::Point(point), target) | (target, Shape::Point(point)) => Some((*point, target)),
            _ => None,
        };
        if let Some((point, target)) = point_and_target {
            if target.is_empty() {
                return Ok(false);
            }
            ensure_geodesic_shape(metric.frame, a.shape())?;
            ensure_geodesic_shape(metric.frame, b.shape())?;
            metric.ensure_measuring_surface()?;
            if distance.is_infinite() {
                return Ok(true);
            }
            return crate::geometry::LiteralPointSearch::<false>::new(target, metric)?
                .search(point, Some(distance))?
                .1
                .into_bool();
        }
        if !matches!((a.shape(), b.shape()), (Shape::Point(_), Shape::Point(_))) {
            if a.shape().is_empty() || b.shape().is_empty() {
                return Ok(false);
            }
            ensure_geodesic_shape(metric.frame, a.shape())?;
            ensure_geodesic_shape(metric.frame, b.shape())?;
            metric.ensure_measuring_surface()?;
            if distance.is_infinite() {
                return Ok(true);
            }
            return crate::geometry::LiteralPairSearch::<false>::new(a.shape(), b.shape(), metric)?
                .dwithin(distance)?
                .into_bool();
        }
    }
    if let TopologyDomain::Spherical(frame) = domain {
        if a.shape().is_empty() || b.shape().is_empty() {
            return Ok(false);
        }
        let admission = ReinterpretationAdmission::Spherical(frame);
        admission.row(a.shape().into())?;
        admission.row(b.shape().into())?;
        if matches!((a.shape(), b.shape()), (Shape::Point(_), Shape::Point(_))) {
            return pair_dwithin_geodesic_validated(metric, a, a_cache, b, b_cache, validated);
        }
        let point_and_region = match (a.shape(), b.shape()) {
            (Shape::Point(point), region) | (region, Shape::Point(point)) => Some((*point, region)),
            _ => None,
        };
        if let Some((point, region)) = point_and_region {
            if distance == 0.0
                && let Some(contact) = point_spherical_line_zero_contact(point, region, frame)?
            {
                return Ok(contact);
            }
            if distance > 0.0
                && let Some(value) = point_spherical_line_distance(metric, point, region, frame)?
            {
                return Ok(value <= distance);
            }
            let complex = crate::geometry::SelectedSphericalComplex::build(region, frame)?;
            return match crate::geometry::point_selected_normal_dwithin(
                point, &complex, metric, distance,
            )? {
                crate::geometry::DwithinOutcome::Within => Ok(true),
                crate::geometry::DwithinOutcome::Outside => Ok(false),
                crate::geometry::DwithinOutcome::Unresolved => {
                    Err(crate::geometry::GeometryErrorKind::message(
                        "dwithin could not resolve the selected spherical boundary distance",
                    ))
                },
            };
        }
        if distance == 0.0 || !matches!((a.shape(), b.shape()), (Shape::Point(_), Shape::Point(_)))
        {
            let left = crate::geometry::SelectedSphericalComplex::build(a.shape(), frame)?;
            let right = crate::geometry::SelectedSphericalComplex::build(b.shape(), frame)?;
            let mut left_search =
                crate::geometry::SelectedNormalSearch::new(left.support_view(), metric)?;
            let mut right_search =
                crate::geometry::SelectedNormalSearch::new(right.support_view(), metric)?;
            if metric.spherical_radius().is_some() {
                return crate::geometry::selected_sphere_dwithin(
                    &mut left_search,
                    &mut right_search,
                    distance,
                )?
                .into_bool();
            }
            return crate::geometry::selected_oblate_dwithin(
                &mut left_search,
                &mut right_search,
                distance,
            )?
            .into_bool();
        }
    }
    pair_dwithin_geodesic_validated(metric, a, a_cache, b, b_cache, validated)
}

fn planar_nearest_points(
    a: &PreparedPlan,
    b: &PreparedPlan,
    source_context: Option<&SourceArcContext<'_, '_, crs::GeodesicMetric>>,
) -> crate::error::Result<Option<(Point, Point)>> {
    if a.shape().is_empty() || b.shape().is_empty() {
        return Ok(None);
    }
    source_context.map_or_else(
        || a.nearest_points(b),
        |source_context| a.nearest_points_with_source_context(b, source_context),
    )
}

/// `metric_nearest_points` against an already-resolved metric. `None` when an
/// operand is empty — the surfaces map it to the output-type EMPTY sentinel
/// (`(POINT EMPTY, POINT EMPTY)` / `LINESTRING EMPTY`), mirroring distance's
/// `inf`.
pub(crate) fn metric_nearest_points_resolved(
    metric: &crs::ResolvedMetric,
    a: &PreparedPlan,
    a_cache: &FrameDependentCaches,
    b: &PreparedPlan,
    b_cache: &FrameDependentCaches,
    domain: TopologyDomain,
    source_context: Option<&SourceArcContext<'_, '_, crs::GeodesicMetric>>,
) -> crate::error::Result<Option<(Point, Point)>> {
    dispatch_resolved_metric(
        metric,
        |_| planar_nearest_points(a, b, source_context),
        |metric| {
            if a.shape().is_empty() || b.shape().is_empty() {
                return Ok(None);
            }
            if matches!(domain, TopologyDomain::Cartesian) {
                let point_and_target = match (a.shape(), b.shape()) {
                    (Shape::Point(_), Shape::Point(_)) => None,
                    (Shape::Point(point), target) => Some((*point, target, false)),
                    (target, Shape::Point(point)) => Some((*point, target, true)),
                    _ => None,
                };
                if let Some((point, target, swapped)) = point_and_target {
                    ensure_geodesic_shape(metric.frame, a.shape())?;
                    ensure_geodesic_shape(metric.frame, b.shape())?;
                    metric.ensure_measuring_surface()?;
                    let axes = crate::geometry::common_axes(a.shape(), b.shape());
                    return Ok(
                        crate::geometry::LiteralPointSearch::<true>::new(target, metric)?
                            .nearest_point(point, axes)?
                            .map(|target| {
                                if swapped {
                                    (target, point)
                                } else {
                                    (point, target)
                                }
                            }),
                    );
                }
                if !matches!((a.shape(), b.shape()), (Shape::Point(_), Shape::Point(_))) {
                    ensure_geodesic_shape(metric.frame, a.shape())?;
                    ensure_geodesic_shape(metric.frame, b.shape())?;
                    metric.ensure_measuring_surface()?;
                    return crate::geometry::LiteralPairSearch::<true>::new(
                        a.shape(),
                        b.shape(),
                        metric,
                    )?
                    .nearest(crate::geometry::common_axes(a.shape(), b.shape()));
                }
            }
            if let TopologyDomain::Spherical(frame) = domain {
                let admission = ReinterpretationAdmission::Spherical(frame);
                admission.row(a.shape().into())?;
                admission.row(b.shape().into())?;
                metric.ensure_measuring_surface()?;
                if let (Shape::Point(left), Shape::Point(right)) = (a.shape(), b.shape()) {
                    return Ok(Some((*left, *right)));
                }
                let left = crate::geometry::SelectedSphericalComplex::build(a.shape(), frame)?;
                let right = crate::geometry::SelectedSphericalComplex::build(b.shape(), frame)?;
                let mut left_search =
                    crate::geometry::SelectedNormalSearch::new(left.support_view(), metric)?;
                let mut right_search =
                    crate::geometry::SelectedNormalSearch::new(right.support_view(), metric)?;
                let fallback = SourceArcContext::new(domain, None);
                return crate::geometry::selected_normal_nearest(
                    &mut left_search,
                    &mut right_search,
                    crate::geometry::common_axes(a.shape(), b.shape()),
                    source_context.unwrap_or(&fallback),
                );
            }
            let (ellipsoid, semi_major, flattening) = prepare_geodesic_pair(
                &metric.geodesic,
                a,
                b,
                metric.frame,
                metric.state.generation,
            )?;
            a.geodesic_nearest_points_cached(
                a_cache,
                b,
                b_cache,
                &metric.crs,
                semi_major,
                flattening,
                &ellipsoid,
                source_context,
            )
        },
    )
}

/// Realize the selected physical geodesic in the result's source-curve model.
pub(super) fn physical_shortest_connector(
    metric: &crs::GeodesicMetric,
    pair: Option<&(Point, Point)>,
    common: crate::geometry::CoordinateAxes,
    domain: TopologyDomain,
) -> crate::error::Result<Shape> {
    use geographiclib_rs::DirectGeodesic as _;

    use crate::geometry::GeodesicMetric as _;

    let Some((first, last)) = pair else {
        return crate::geometry::nearest_line(None, common);
    };
    let (first, last) = crate::geometry::coerce_to_common_axes(*first, *last);
    let frame = metric.frame;
    let first_geo = frame
        .to_geodesic_point(first)
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
    let last_geo = frame
        .to_geodesic_point(last)
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
    let unit = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
    let mut route = crs::checked_geodesic_route(&unit, first_geo, last_geo)?;
    let coincident =
        frame.quotient_vertex(first.x, first.y) == frame.quotient_vertex(last.x, last.y);
    let mut native_route = None;
    if matches!(domain, TopologyDomain::Cartesian) {
        let opposite_meridians = frame.spherical_longitude_relation(first.x, last.x, true)?;
        if metric.spherical_radius().is_some()
            && !opposite_meridians
            && (first_geo.x - last_geo.x).abs().to_bits() == 180.0_f64.to_bits()
        {
            // Degree conversion can erase a held-factor half-turn residual.
            // Keep the original spherical route rather than sampling the
            // rounded inverse's different, potentially pole-crossing path.
            native_route = crate::geographic::NormalArc::from_admitted(frame, &[first, last])?;
        }
        // Antipodes on a sphere have many equally short connectors. An
        // east/west departure avoids an otherwise unnecessary pole crossing.
        if metric.spherical_radius().is_some()
            && opposite_meridians
            && crate::geometry::same_topological_coordinate(first.y, -last.y)
            && first_geo.y.abs() < 90.0
        {
            route.azimuth = if (last.x - first.x) * frame.longitude_orientation_sign() > 0.0 {
                90.0
            } else {
                -90.0
            };
        }
        let lifted = frame
            .longitude()
            .nearest_longitude_alias(first.x, last.x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let half_turn =
            (last.x - first.x).abs().to_bits() == frame.longitude().half_period().abs().to_bits();
        if (!crate::geometry::same_topological_coordinate(lifted, last.x) && !half_turn)
            || (coincident
                && (!crate::geometry::same_topological_coordinate(first.x, last.x)
                    || !crate::geometry::same_topological_coordinate(first.y, last.y)))
            || (opposite_meridians
                && first_geo.y.abs() < 90.0
                && last_geo.y.abs() < 90.0
                && ((metric.spherical_radius().is_some()
                    && !crate::geometry::same_topological_coordinate(first.y, -last.y))
                    || route.azimuth.abs().rem_euclid(180.0).to_bits() == 0))
        {
            return Err(crate::geometry::GeometryErrorKind::message(
                "shortest_line cannot retain this planar longitude branch; convert the inputs to a geographic Space",
            ));
        }
    }
    if coincident
        && crate::geometry::same_topological_coordinate(first.x, last.x)
        && crate::geometry::same_topological_coordinate(first.y, last.y)
    {
        return crate::geometry::nearest_line(Some(&(first, last)), common);
    }
    let unit_metric = crs::EllipsoidMetric::for_geodesic_at_frame(&unit, 0, frame);
    let accuracy = (route.length * f64::EPSILON.sqrt())
        .max(crate::geometry::GeodesicNumericalPolicy::new(1.0).minimum_gap());
    let failed = std::cell::Cell::new(false);
    let mut budget = crate::geometry::ExpansionBudget::new("shortest_line", "refinement");
    let samples = crate::geometry::approximate_mapped_interval_xy(
        [0.0, 1.0],
        domain,
        accuracy,
        budget.remaining(),
        |parameter| {
            if parameter.to_bits() == 0.0_f64.to_bits() {
                return Ok(first.to_xy());
            }
            if parameter.to_bits() == 1.0_f64.to_bits() {
                return Ok(last.to_xy());
            }
            let mut point = if let Some(arc) = &native_route {
                arc.point_at_parameter(frame, [first, last], parameter)?
            } else {
                let (longitude, latitude) = if route.length > 0.0 {
                    let (latitude, longitude): (f64, f64) = unit.direct(
                        first_geo.y,
                        first_geo.x,
                        route.azimuth,
                        route.length * parameter,
                    );
                    (longitude, latitude)
                } else {
                    let (longitude, latitude, _) = crs::geodesic_point_between(
                        &unit,
                        first_geo.x,
                        first_geo.y,
                        last_geo.x,
                        last_geo.y,
                        parameter,
                        true,
                    )?;
                    (longitude, latitude)
                };
                frame
                    .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?
            };
            if matches!(domain, TopologyDomain::Cartesian) {
                let reference = crate::geometry::interpolate_f64(first.x, last.x, parameter);
                point.x = frame
                    .longitude()
                    .nearest_longitude_alias(reference, point.x)
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?;
            }
            Ok(point)
        },
        |left, right| {
            let distance = unit_metric.segment_length(left, right);
            if !distance.is_finite() {
                failed.set(true);
            }
            distance
        },
    )?;
    if failed.get() || samples.plateau {
        return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
            "shortest_line",
        ));
    }
    budget.add(samples.samples.len().saturating_sub(2))?;
    let points = samples
        .samples
        .into_iter()
        .map(|sample| {
            crate::geometry::lerp_point(first, last, sample.parameter)
                .with_xy_raw(sample.point.x, sample.point.y)
        })
        .collect::<Vec<_>>();
    Ok(Shape::LineString(crate::geometry::LineSeq::from_proven(
        crate::geometry::CoordSeq::try_from_points(&points)?,
    )))
}

/// CRS-aware shortest connecting line — `metric_nearest_points` as a two-point
/// `LineString` (degenerate when the geometries touch), or `LINESTRING EMPTY`
/// in the operands' common axes when a side is empty.
pub(crate) fn metric_shortest_line_resolved(
    metric: &crs::ResolvedMetric,
    a: &PreparedPlan,
    frame_caches: Option<FrameDependentCachePair<'_>>,
    b: &PreparedPlan,
    domain: TopologyDomain,
    source_context: &SourceArcContext<'_, '_, crs::GeodesicMetric>,
) -> crate::error::Result<Shape> {
    let common = crate::geometry::common_axes(a.shape(), b.shape());
    let source_capture = SourceArcCapture::for_output_axes(common, source_context);
    match metric {
        crs::ResolvedMetric::Planar { .. } => {
            if !matches!(domain, TopologyDomain::Cartesian) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "Cartesian shortest line requires a planar Space",
                ));
            }
            let pair = planar_nearest_points(a, b, source_capture.context())?;
            crate::geometry::nearest_line(pair.as_ref(), common)
        },
        crs::ResolvedMetric::Geodesic(geodesic) => {
            let nearest = |caches: FrameDependentCachePair<'_>| {
                metric_nearest_points_resolved(
                    metric,
                    a,
                    caches.left,
                    b,
                    caches.right,
                    domain,
                    source_capture.context(),
                )
            };
            let pair = if let Some(caches) = frame_caches {
                nearest(caches)?
            } else {
                let left_cache = FrameDependentCaches::default();
                let right_cache = FrameDependentCaches::default();
                nearest(FrameDependentCachePair {
                    left: &left_cache,
                    right: &right_cache,
                })?
            };
            physical_shortest_connector(geodesic, pair.as_ref(), common, domain)
        },
    }
}

#[cfg(test)]
mod dwithin_parity_tests {
    use super::*;
    use crate::broadcast::metrics::ShapeData;
    use crate::geometry::{point_distance, points_dwithin};

    fn point(x: f64, y: f64) -> Point {
        Point::new_raw_xy(x, y)
    }

    fn scalar_point_dwithin(a: Point, b: Point, limit: f64) -> bool {
        Shape::Point(a).dwithin(&Shape::Point(b), limit).unwrap()
    }

    fn packed_planar_dwithin(a: Point, b: Point, limit: f64) -> bool {
        points_dwithin(a, b, limit)
    }

    #[rstest::rstest]
    #[case::origin_coincident([(0.0, 0.0), (0.0, 0.0)])]
    #[case::translated_coincident([(3.0, -1.0), (3.0, -1.0)])]
    #[case::positive_diagonal([(0.0, 0.0), (3.0, 4.0)])]
    #[case::positive_diagonal_reversed([(3.0, 4.0), (0.0, 0.0)])]
    #[case::negative_diagonal([(-3.0, -4.0), (0.0, 0.0)])]
    #[case::mixed_diagonal([(-3.0, 1.0), (4.0, -1.0)])]
    #[case::vertical([(1.0, -3.0), (1.0, 4.0)])]
    #[case::horizontal([(1.0, -3.0), (4.0, -3.0)])]
    #[case::wide_extent([(-1e6, -1e6), (1e6, 1e6)])]
    #[case::translated_diagonal([(1e6, 1e6), (1e6 + 3.0, 1e6 + 4.0)])]
    fn planar_dwithin_scalar_packed_and_shape_data_agree(#[case] coordinates: [(f64, f64); 2]) {
        let [(ax, ay), (bx, by)] = coordinates;
        let (a, b) = (point(ax, ay), point(bx, by));
        let first = PreparedPlan::new(ShapeData::new(Shape::Point(a)));
        let second = PreparedPlan::new(ShapeData::new(Shape::Point(b)));
        let dist = point_distance(a, b);
        for limit in [
            0.0,
            f64::MIN_POSITIVE,
            dist * 0.5,
            dist,
            dist.next_down(),
            dist.next_up(),
            dist * 2.0,
            f64::INFINITY,
        ] {
            let scalar = scalar_point_dwithin(a, b, limit);
            let packed = packed_planar_dwithin(a, b, limit);
            let data = first.dwithin(&second, limit).unwrap();
            assert_eq!(
                scalar, packed,
                "scalar vs packed at ({ax},{ay})-({bx},{by}) limit={limit}"
            );
            assert_eq!(
                scalar, data,
                "scalar vs ShapeData at ({ax},{ay})-({bx},{by}) limit={limit}"
            );
        }
    }
}

#[cfg(test)]
mod planar_nearest_source_ordinate_tests {
    use super::{metric_nearest_points_resolved, metric_shortest_line_resolved};
    use crate::crs::{GeodesicMetric, MetricModel, ResolvedMetric};
    use crate::geometry::{
        ChartMetric as _, FrameDependentCachePair, FrameDependentCaches, GeodesicMetric as _,
        LineSeq, Point, PreparedPlan, RootWorkCounters, Shape, SourceArcContext, TopologyDomain,
        reset_root_work_counters, root_work_counters,
    };

    const CRS: &str = "+proj=longlat +a=7000000 +rf=150 +type=crs";

    #[test]
    fn planar_nearest_witness_keeps_xy_and_resolves_source_root_ordinates() {
        let source = Shape::LineString(
            LineSeq::segment(
                Point::new_axes(
                    0.0,
                    0.0,
                    crate::geometry::ZOrdinate(Some(10.0)),
                    crate::geometry::MOrdinate(Some(100.0)),
                )
                .unwrap(),
                Point::new_axes(
                    120.0,
                    60.0,
                    crate::geometry::ZOrdinate(Some(210.0)),
                    crate::geometry::MOrdinate(Some(500.0)),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let query = Shape::Point(
            Point::new_axes(
                60.0,
                31.0,
                crate::geometry::ZOrdinate(Some(7.0)),
                crate::geometry::MOrdinate(Some(9.0)),
            )
            .unwrap(),
        );
        let planar = ResolvedMetric::from_model(&MetricModel::COORDINATE).unwrap();
        let source_plan = PreparedPlan::new(source);
        let query_plan = PreparedPlan::new(query);
        let source_context = SourceArcContext::cartesian();

        let (left, right) = metric_nearest_points_resolved(
            &planar,
            &source_plan,
            &FrameDependentCaches::default(),
            &query_plan,
            &FrameDependentCaches::default(),
            TopologyDomain::Cartesian,
            Some(&source_context),
        )
        .unwrap()
        .unwrap();

        assert_eq!((left.x, left.y), (60.4, 30.2));
        assert_eq!((right.x, right.y), (60.0, 31.0));
        let fraction = 60.4 / 120.0;
        assert!((left.z().unwrap() - (10.0 + 200.0 * fraction)).abs() < 1.0e-9);
        assert!((left.m().unwrap() - (100.0 + 400.0 * fraction)).abs() < 1.0e-9);
        assert_eq!(right.z(), Some(7.0));
        assert_eq!(right.m(), Some(9.0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn shortest_line_keeps_witness_records_for_cartesian_and_physical_metrics() {
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let model = crate::crs::metric_model_at(Some(CRS), &state).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let frame = metric.frame;
        let geodesic = ResolvedMetric::from_model(&model).unwrap();
        let planar = ResolvedMetric::from_model(&MetricModel::COORDINATE).unwrap();
        let metric_access = || Ok(&metric);
        let source_context =
            SourceArcContext::new(TopologyDomain::Chart(frame), Some(&metric_access));

        let start = Point::new_axes(
            0.0,
            0.0,
            crate::geometry::ZOrdinate(Some(10.0)),
            crate::geometry::MOrdinate(Some(100.0)),
        )
        .unwrap();
        let end = Point::new_axes(
            20.0,
            10.0,
            crate::geometry::ZOrdinate(Some(210.0)),
            crate::geometry::MOrdinate(Some(500.0)),
        )
        .unwrap();
        let left = PreparedPlan::new(Shape::Point(start));
        let right = PreparedPlan::new(Shape::Point(end));
        let left_cache = FrameDependentCaches::default();
        let right_cache = FrameDependentCaches::default();
        let frame_caches = Some(FrameDependentCachePair {
            left: &left_cache,
            right: &right_cache,
        });
        let cartesian_context = SourceArcContext::new(TopologyDomain::Cartesian, None);
        for (resolved, domain, context) in [
            (&planar, TopologyDomain::Cartesian, &cartesian_context),
            (&geodesic, TopologyDomain::Chart(frame), &source_context),
        ] {
            let Shape::LineString(line) = metric_shortest_line_resolved(
                resolved,
                &left,
                frame_caches,
                &right,
                domain,
                context,
            )
            .unwrap() else {
                panic!("shortest_line publishes a line");
            };
            let points = line.as_coords().iter().collect::<Vec<_>>();
            assert_eq!(points.first().copied(), Some(start));
            assert_eq!(points.last().copied(), Some(end));
            if matches!(domain, TopologyDomain::Chart(_)) {
                let length: f64 = points
                    .windows(2)
                    .map(|pair| {
                        let [first, second] = pair else {
                            unreachable!("a two-point window has two entries");
                        };
                        let edge = metric.chart_edge(*first, *second).unwrap();
                        metric.chart_edge_length(&edge).unwrap()
                    })
                    .sum();
                let direct = metric.segment_length(start, end);
                // This relative tolerance is below the endpoint-only Chart
                // chord's excess but accommodates numerical route realization.
                let tolerance = direct * 1e-7;
                let coarse = metric
                    .chart_edge_length(&metric.chart_edge(start, end).unwrap())
                    .unwrap();
                assert!(coarse - direct > tolerance);
                assert!((length - direct).abs() <= tolerance);
            }
        }
    }

    #[test]
    fn geographic_xy_planar_nearest_points_skip_source_root_capture() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let planar = ResolvedMetric::from_model(&MetricModel::COORDINATE).unwrap();
        let line = PreparedPlan::new(Shape::LineString(
            LineSeq::segment(Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(120.0, 60.0)).unwrap(),
        ));
        let point = PreparedPlan::new(Shape::Point(Point::new_raw_xy(60.0, 31.0)));

        for (left, right, expected_left, expected_right) in [
            (&line, &point, (60.4, 30.2), (60.0, 31.0)),
            (&point, &line, (60.0, 31.0), (60.4, 30.2)),
        ] {
            reset_root_work_counters();
            let pair = metric_nearest_points_resolved(
                &planar,
                left,
                &FrameDependentCaches::default(),
                right,
                &FrameDependentCaches::default(),
                TopologyDomain::Cartesian,
                None,
            )
            .unwrap()
            .expect("nonempty XY nearest pair");
            assert!((pair.0.x - expected_left.0).abs() < 1.0e-12);
            assert!((pair.0.y - expected_left.1).abs() < 1.0e-12);
            assert!((pair.1.x - expected_right.0).abs() < 1.0e-12);
            assert!((pair.1.y - expected_right.1).abs() < 1.0e-12);
            assert_eq!(pair.0.axes(), crate::geometry::CoordinateAxes::XY);
            assert_eq!(pair.1.axes(), crate::geometry::CoordinateAxes::XY);
            assert_eq!(root_work_counters(), RootWorkCounters::default());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geographic_xy_shortest_line_skips_source_root_capture() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let state = crate::crs::runtime_state_snapshot().unwrap();
        let model = crate::crs::metric_model_at(Some(CRS), &state).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let geodesic = ResolvedMetric::from_model(&model).unwrap();
        let planar = ResolvedMetric::from_model(&MetricModel::COORDINATE).unwrap();
        let metric_access = || Ok(&metric);
        let context =
            SourceArcContext::new(TopologyDomain::Chart(metric.frame), Some(&metric_access));
        let left = PreparedPlan::new(Shape::Point(Point::new_raw_xy(0.0, 0.0)));
        let right = PreparedPlan::new(Shape::Point(Point::new_raw_xy(20.0, 10.0)));
        let left_cache = FrameDependentCaches::default();
        let right_cache = FrameDependentCaches::default();
        let frame_caches = Some(FrameDependentCachePair {
            left: &left_cache,
            right: &right_cache,
        });

        let cartesian_context = SourceArcContext::new(TopologyDomain::Cartesian, None);
        for (unit, domain, source_context) in [
            (&planar, TopologyDomain::Cartesian, &cartesian_context),
            (&geodesic, TopologyDomain::Chart(metric.frame), &context),
        ] {
            reset_root_work_counters();
            let line = metric_shortest_line_resolved(
                unit,
                &left,
                frame_caches,
                &right,
                domain,
                source_context,
            )
            .unwrap();
            assert_eq!(line.axes(), crate::geometry::CoordinateAxes::XY);
            assert_eq!(root_work_counters(), RootWorkCounters::default());
        }
    }
}

#[cfg(test)]
mod shortest_line_tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordSeq, LineSeq};

    fn assert_short_chart_steps(frame: GeographicFrame, line: &LineSeq) {
        let points = line.as_coords().iter().collect::<Vec<_>>();
        let axis = frame.longitude();
        let mut total = 0.0;
        for pair in points.windows(2) {
            let [first, second] = pair else {
                unreachable!("a two-point window has two entries");
            };
            total += axis
                .chart_step(first.x, second.x)
                .unwrap()
                .delta(axis)
                .abs();
        }
        assert!(total < 1.0, "seam connector spans {total} longitude units");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn shortest_line_from_geodesic_point_witnesses_uses_its_stored_short_step() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let metric = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let source_context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let left = PreparedPlan::new(Shape::Point(Point::new_raw_xy(179.8, 0.0)));
        let right = PreparedPlan::new(Shape::Point(Point::new_raw_xy(-179.8, 1.0)));
        let left_cache = FrameDependentCaches::default();
        let right_cache = FrameDependentCaches::default();
        let output = metric_shortest_line_resolved(
            &metric,
            &left,
            Some(FrameDependentCachePair {
                left: &left_cache,
                right: &right_cache,
            }),
            &right,
            TopologyDomain::Chart(frame),
            &source_context,
        )
        .unwrap();
        let Shape::LineString(line) = output else {
            panic!("shortest_line publishes a line");
        };
        assert_eq!(line.as_coords().iter().next().unwrap().x, 179.8);
        assert_eq!(line.as_coords().iter().next_back().unwrap().x, -179.8);
        assert_short_chart_steps(frame, &line);
    }
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn shortest_line_from_chart_edge_witness_retains_its_chart_step() {
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let metric = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let source_context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let left = PreparedPlan::new(Shape::Point(Point::new_raw_xy(179.8, 0.0)));
        let line = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(-179.8, -1.0),
                    Point::new_raw_xy(-179.8, 1.0),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        let right = PreparedPlan::new(line);
        let left_cache = FrameDependentCaches::default();
        let right_cache = FrameDependentCaches::default();
        let output = metric_shortest_line_resolved(
            &metric,
            &left,
            Some(FrameDependentCachePair {
                left: &left_cache,
                right: &right_cache,
            }),
            &right,
            TopologyDomain::Chart(frame),
            &source_context,
        )
        .unwrap();
        let Shape::LineString(line) = output else {
            panic!("shortest_line publishes a line");
        };
        assert_eq!(line.as_coords().iter().next().unwrap().x, 179.8);
        let last = line.as_coords().iter().next_back().unwrap();
        assert_eq!(last.x, -179.8);
        assert!(last.y.abs() < 1e-12);
        assert_short_chart_steps(frame, &line);
    }
}
