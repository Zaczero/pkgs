//! Spherical realization of geographic coordinate enclosures.
//!
//! The source bounds determine the selected longitude interval and latitude
//! band. Latitude sides use the shared one-sided spherical parallel builder;
//! meridian sides retain their source longitudes and pole waypoints. A
//! latitude-degenerate point set retains its input sites on a lineal enclosure.

use crate::error::Result;
use crate::geographic::{GeodeticPole, GeographicFrame};
use crate::geometry::spherical_envelope::{ParallelSide, SphericalParallel, spherical_parallel};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{Bounds, CoordSeq, ExpansionBudget, LineSeq, Point, Polygon, Ring, Shape};

/// Resolve a rectangle's positional target in metres using its angular extent.
///
/// Nondegenerate bounds use the smaller extent; lineal bounds use their nonzero
/// extent so a latitude-degenerate point set still refines its parallel.
pub(crate) fn spherical_rectangle_tolerance(
    bounds: Bounds,
    frame: GeographicFrame,
    radius_bound: f64,
    requested: Option<f64>,
) -> f64 {
    requested.unwrap_or_else(|| {
        let axis = frame.longitude();
        let width = if bounds.minx() <= bounds.maxx() {
            bounds.maxx() - bounds.minx()
        } else {
            (axis.half_period() - bounds.minx()) + (bounds.maxx() + axis.half_period())
        };
        let horizontal = width * axis.radians_per_unit();
        let vertical_span = bounds.maxy() - bounds.miny();
        let vertical = if vertical_span.is_finite() {
            vertical_span.abs() * frame.latitude_radians_per_unit()
        } else {
            (bounds.maxy() * frame.latitude_radians_per_unit()
                - bounds.miny() * frame.latitude_radians_per_unit())
            .abs()
        };
        let scale = if horizontal > 0.0 && vertical > 0.0 {
            horizontal.min(vertical)
        } else {
            horizontal.max(vertical)
        };
        (radius_bound / 500.0) * scale
    })
}

/// Enclose an admitted latitude-degenerate point set without discarding sites.
///
/// `bounds` are the selected geographic bounds of the point set. The caller
/// establishes that all points share a latitude and that the shape has no
/// curve or areal support. Coincident geographic aliases yield a single point.
pub(crate) fn spherical_parallel_point_set(
    frame: GeographicFrame,
    bounds: Bounds,
    shape: &Shape,
    tolerance: f64,
    radius_bound: f64,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let points = shape.distinct_point_values();
    let Some(first) = points.first().copied() else {
        return Ok(Shape::empty_polygon());
    };
    let first_key = frame.quotient_vertex(first.x, first.y);
    if points
        .iter()
        .all(|point| frame.quotient_vertex(point.x, point.y) == first_key)
    {
        return Ok(Shape::Point(first.to_xy()));
    }

    let start = if frame.longitude_orientation_sign() > 0.0 {
        bounds.minx()
    } else {
        bounds.maxx()
    };
    let axis = frame.longitude();
    let start = axis
        .canonicalize(start)
        .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?
        .get();
    let mut ordered = Vec::with_capacity(points.len());
    for point in points {
        let longitude = axis
            .canonicalize(point.x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?
            .get();
        ordered.push((longitude, point));
    }
    ordered.sort_unstable_by(|left, right| {
        let (a, b) = (left.0, right.0);
        let order = if frame.longitude_orientation_sign() > 0.0 {
            (a < start).cmp(&(b < start)).then_with(|| a.total_cmp(&b))
        } else {
            (a > start).cmp(&(b > start)).then_with(|| b.total_cmp(&a))
        };
        order
            .then_with(|| left.1.x.total_cmp(&right.1.x))
            .then_with(|| left.1.y.total_cmp(&right.1.y))
    });
    let points = ordered
        .into_iter()
        .map(|(_, point)| point)
        .collect::<Vec<_>>();
    spherical_parallel_line(frame, &points, tolerance, radius_bound, budget)
}

/// Approximate a latitude-degenerate enclosure through every source anchor.
///
/// Anchors are admitted XY records on one nonpolar latitude, ordered eastward
/// along the selected nonzero longitude interval. Repeated positions are permitted.
/// All input occurrences remain vertices; only additional waypoints consume
/// generated-output budget. An unmet tolerance retains the best complete
/// line that fits the budget.
// The equator has exactly zero native latitude.
pub(crate) fn spherical_parallel_line(
    frame: GeographicFrame,
    anchors: &[Point],
    tolerance: f64,
    radius_bound: f64,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    debug_assert!(tolerance.is_finite() && tolerance >= 0.0);
    debug_assert!(radius_bound.is_finite() && radius_bound > 0.0);
    let Some(first) = anchors.first().copied() else {
        return Ok(Shape::empty_polygon());
    };
    if anchors.len() == 1 {
        return Ok(Shape::Point(first.to_xy()));
    }
    let axis = frame.longitude();
    let mut intervals = Vec::with_capacity(anchors.len().saturating_sub(1));
    let mut generated = 0_usize;
    for pair in anchors.array_windows::<2>() {
        let left = axis
            .canonicalize(pair[0].x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?
            .get();
        let right = axis
            .canonicalize(pair[1].x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?
            .get();
        let native_delta = if frame.longitude_orientation_sign() > 0.0 {
            right - left
        } else {
            left - right
        };
        let width = native_delta.rem_euclid(axis.period()) * axis.radians_per_unit();
        // Quarter-turn pieces avoid antipodal edges, even at the equator.
        let segments = ((width / std::f64::consts::FRAC_PI_2).ceil() as usize).max(1);
        generated = generated
            .checked_add(segments.saturating_sub(1))
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        intervals.push((width, segments));
    }
    budget.check_additional(generated)?;
    loop {
        let mut next_generated = 0_usize;
        let mut needs_refinement = false;
        for &(width, segments) in &intervals {
            let step = width / segments as f64;
            // For ideal steps at most π/2, the largest latitude deviation is
            // atan((1-cos(h))/(2*sqrt(cos(h)))), where h is half the step.
            // It is smaller than step². Represented coordinate and ray
            // rounding have a separate admission boundary.
            let refine = first.y != 0.0 && radius_bound * step * step > tolerance;
            needs_refinement |= refine;
            let next = if refine {
                let Some(next) = segments.checked_mul(2) else {
                    needs_refinement = false;
                    break;
                };
                next
            } else {
                segments
            };
            let Some(total) = next_generated.checked_add(next.saturating_sub(1)) else {
                needs_refinement = false;
                break;
            };
            next_generated = total;
        }
        if !needs_refinement || next_generated > budget.remaining() {
            break;
        }
        for (width, segments) in &mut intervals {
            let step = *width / *segments as f64;
            if first.y != 0.0 && radius_bound * step * step > tolerance {
                *segments = segments.wrapping_mul(2);
            }
        }
        generated = next_generated;
    }
    let capacity = anchors
        .len()
        .checked_add(generated)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    let mut points = Vec::with_capacity(capacity);
    points.push(first.to_xy());
    for (pair, &(width, segments)) in anchors.array_windows::<2>().zip(&intervals) {
        let start = frame
            .to_geodesic_point(pair[0])
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        for index in 1..segments {
            let longitude = start.x + (width * (index as f64 / segments as f64)).to_degrees();
            let generated_point = frame
                .point_from_geodesic(Point::new_raw_xy(longitude, start.y))
                .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
            points.push(generated_point.with_xy_raw(generated_point.x, pair[0].y));
        }
        points.push(pair[1].to_xy());
    }
    let line = LineSeq::try_new(CoordSeq::try_from_points(&points)?)?;
    budget.add(generated)?;
    Ok(Shape::LineString(line))
}

/// Build a nondegenerate spherical coordinate rectangle.
///
/// `bounds` are admitted native-frame geographic bounds, and `tolerance` is
/// the resolved nonnegative metre target. `radius_bound` bounds physical
/// displacement per normal-sphere radian. `ray` is the spherical topology
/// owner's publication codec. The caller handles zero-width and zero-height
/// output, including retained source anchors, before calling this function.
///
/// Quality refinement is best effort: the last complete one-sided rectangle
/// fitting the generated-output budget is retained.
#[expect(
    clippy::float_cmp,
    reason = "native seam and pole endpoints carry exact frame identities"
)]
pub(crate) fn spherical_rectangle(
    bounds: Bounds,
    frame: GeographicFrame,
    tolerance: f64,
    radius_bound: f64,
    budget: &mut ExpansionBudget,
    ray: impl Fn(Point) -> Result<[f64; 3]>,
) -> Result<Shape> {
    let axis = frame.longitude();
    let half = axis.half_period();
    let west = bounds.minx();
    let east = bounds.maxx();
    let full_longitude = west == -half && east == half;
    let native_width = if west <= east {
        east - west
    } else {
        (half - west) + (east + half)
    };
    let width = if full_longitude {
        std::f64::consts::TAU
    } else {
        (native_width * axis.radians_per_unit()).min(std::f64::consts::TAU)
    };
    debug_assert!(width > 0.0);
    let (start_x, end_x) = if frame.longitude_orientation_sign() > 0.0 {
        (west, east)
    } else {
        (east, west)
    };
    let (south_y, north_y) = if frame.latitude_orientation_sign() > 0.0 {
        (bounds.miny(), bounds.maxy())
    } else {
        (bounds.maxy(), bounds.miny())
    };
    let south_pole = frame.native_latitude_pole(GeodeticPole::South);
    let north_pole = frame.native_latitude_pole(GeodeticPole::North);
    if full_longitude && south_y == south_pole && north_y == north_pole {
        return Ok(Shape::Polygon(Polygon::full()));
    }

    let south_endpoints = [
        Point::new_raw_xy(start_x, south_y),
        Point::new_raw_xy(end_x, south_y),
    ];
    let north_endpoints = [
        Point::new_raw_xy(start_x, north_y),
        Point::new_raw_xy(end_x, north_y),
    ];
    let remaining = budget.remaining();
    // A pole side may need one temporary point even if the final Full region
    // has no stored vertices.
    let mut south_capacity = remaining.max(1);
    loop {
        let Some(south) = spherical_parallel(
            frame,
            south_endpoints,
            width,
            ParallelSide::South,
            tolerance,
            radius_bound,
            south_capacity,
            &ray,
        )?
        else {
            budget.check_additional(
                remaining
                    .checked_add(1)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?,
            )?;
            unreachable!("a capacity larger than the remaining budget is rejected");
        };
        let south_count = south.points.len();
        let south_cost = if full_longitude && south_count == 1 {
            0
        } else {
            south_count
        };
        let north_capacity = remaining
            .saturating_sub(south_cost.saturating_add(1))
            .max(1);
        let north = spherical_parallel(
            frame,
            north_endpoints,
            width,
            ParallelSide::North,
            tolerance,
            radius_bound,
            north_capacity,
            &ray,
        )?;
        if let Some(north) = north {
            let (shape, count) = assemble_rectangle(start_x, end_x, full_longitude, south, north)?;
            if count <= remaining {
                budget.add(count)?;
                return Ok(shape);
            }
        }
        // Shed optional refinement of the south side until enough capacity is
        // available for a complete north side and its closure/waypoints.
        let Some(smaller) = south_count.checked_sub(1) else {
            budget.check_additional(
                remaining
                    .checked_add(1)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?,
            )?;
            unreachable!("a capacity larger than the remaining budget is rejected");
        };
        if smaller >= south_capacity {
            budget.check_additional(
                remaining
                    .checked_add(1)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?,
            )?;
            unreachable!("a capacity larger than the remaining budget is rejected");
        }
        south_capacity = smaller;
    }
}

fn closed_ring(mut points: Vec<Point>) -> Result<Ring> {
    let first = *points.first().expect("a parallel has a point");
    if points.last().is_none_or(|last| *last != first) {
        points.push(first);
    }
    Ring::try_from_closed(CoordSeq::try_from_points(&points)?)
}

fn assemble_rectangle(
    start_x: f64,
    end_x: f64,
    full_longitude: bool,
    south: SphericalParallel,
    north: SphericalParallel,
) -> Result<(Shape, usize)> {
    let south_is_pole = south.points.len() == 1;
    let north_is_pole = north.points.len() == 1;
    if full_longitude {
        if south_is_pole && north_is_pole {
            return Ok((Shape::Polygon(Polygon::full()), 0));
        }
        if south_is_pole {
            let mut boundary = north.points;
            boundary.reverse();
            let shell = closed_ring(boundary)?;
            let count = shell.len();
            return Ok((
                Shape::Polygon(Polygon::surface(
                    SurfaceRing::new(shell, SurfaceSide::Left),
                    Vec::new(),
                )),
                count,
            ));
        }
        let shell = closed_ring(south.points)?;
        let mut count = shell.len();
        let mut holes = Vec::new();
        if !north_is_pole {
            let hole = closed_ring(north.points)?;
            count = count
                .checked_add(hole.len())
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            holes.push(SurfaceRing::new(hole, SurfaceSide::Right));
        }
        return Ok((
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(shell, SurfaceSide::Left),
                holes,
            )),
            count,
        ));
    }

    let mut boundary = south.points;
    if south_is_pole && north_is_pole {
        boundary.push(Point::new_raw_xy(end_x, 0.0));
    }
    boundary.extend(north.points.into_iter().rev());
    if south_is_pole && north_is_pole {
        boundary.push(Point::new_raw_xy(start_x, 0.0));
    }
    let shell = closed_ring(boundary)?;
    let count = shell.len();
    Ok((
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(shell, SurfaceSide::Left),
            Vec::new(),
        )),
        count,
    ))
}

#[cfg(test)]
mod tests {
    use geographiclib_rs::Geodesic;

    use super::*;
    use crate::geometry::{ExactRational, normal_ring_signed_area};
    use crate::work::Unmetered;

    #[expect(clippy::float_cmp, reason = "pole latitude is an exact frame identity")]
    fn ray(frame: GeographicFrame, point: Point) -> Result<[f64; 3]> {
        let point = frame
            .to_geodesic_point(point)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        if point.y == 90.0 {
            return Ok([0.0, 0.0, 1.0]);
        }
        if point.y == -90.0 {
            return Ok([0.0, 0.0, -1.0]);
        }
        let (sin_lon, cos_lon) = point.x.to_radians().sin_cos();
        let (sin_lat, cos_lat) = point.y.to_radians().sin_cos();
        Ok([cos_lat * cos_lon, cos_lat * sin_lon, sin_lat])
    }

    #[test]
    fn polar_wedge_keeps_meridians_and_the_selected_side() {
        let frame = GeographicFrame::crs84();
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let shape = spherical_rectangle(
            Bounds::new_raw(-45.0, 0.0, 45.0, 90.0),
            frame,
            0.0,
            1.0,
            &mut budget,
            |point| ray(frame, point),
        )
        .unwrap();
        let Shape::Polygon(polygon) = shape else {
            panic!("a polar wedge is a polygon");
        };
        assert_eq!(polygon.ring_interior(0), Some(SurfaceSide::Left));
        let sphere = Geodesic::new(1.0, 0.0);
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
        let area =
            normal_ring_signed_area(&metric, polygon.shell().unwrap(), frame, &mut Unmetered)
                .unwrap();
        let area = ExactRational::from_dyadic(area.signed).round().unwrap();
        approx::assert_abs_diff_eq!(area, std::f64::consts::FRAC_PI_2, epsilon = 1e-12);
    }

    #[test]
    fn full_bounds_produce_full_without_spending_generated_vertices() {
        let frame = GeographicFrame::crs84();
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let remaining = budget.remaining();
        let shape = spherical_rectangle(
            Bounds::new_raw(-180.0, -90.0, 180.0, 90.0),
            frame,
            0.0,
            1.0,
            &mut budget,
            |point| ray(frame, point),
        )
        .unwrap();
        assert!(matches!(shape, Shape::Polygon(polygon) if polygon.is_full()));
        assert_eq!(budget.remaining(), remaining);
    }

    #[test]
    fn latitude_line_retains_every_anchor_across_the_seam() {
        let frame = GeographicFrame::crs84();
        let anchors = [
            Point::new_raw_xy(170.0, 45.0),
            Point::new_raw_xy(180.0, 45.0),
            Point::new_raw_xy(-170.0, 45.0),
        ];
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let Shape::LineString(line) =
            spherical_parallel_line(frame, &anchors, 0.001, 1.0, &mut budget).unwrap()
        else {
            panic!("a nonzero latitude interval is lineal");
        };
        let points = line.iter().collect::<Vec<_>>();
        let mut remaining = points.iter();
        for anchor in anchors {
            assert!(remaining.any(|point| *point == anchor));
        }
        assert!(points.len() > anchors.len());
    }

    #[test]
    fn latitude_point_set_orders_unsorted_seam_anchors() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTIPOINT ((180 45),(-170 45),(170 45))").unwrap();
        let bounds = Bounds::new_raw(170.0, 45.0, -170.0, 45.0);
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let Shape::LineString(line) =
            spherical_parallel_point_set(frame, bounds, &shape, 0.01, 1.0, &mut budget).unwrap()
        else {
            panic!("three distinct sites on a parallel produce a line");
        };
        let points = line.iter().collect::<Vec<_>>();
        assert_eq!(points.first().unwrap().x, 170.0);
        assert_eq!(points.last().unwrap().x, -170.0);
        assert!(
            points
                .iter()
                .any(|point| point.x.to_bits() == 180.0_f64.to_bits())
        );
    }

    #[test]
    fn latitude_point_set_collapses_geographic_aliases_to_a_point() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTIPOINT ((-180 45),(180 45))").unwrap();
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let envelope = spherical_parallel_point_set(
            frame,
            Bounds::new_raw(-180.0, 45.0, -180.0, 45.0),
            &shape,
            0.0,
            1.0,
            &mut budget,
        )
        .unwrap();
        assert!(
            matches!(envelope, Shape::Point(point) if point == Point::new_raw_xy(-180.0, 45.0))
        );
    }

    #[test]
    fn latitude_point_set_orders_longitude_aliases_by_position() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTIPOINT ((740 45),(720 45),(730 45))").unwrap();
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let Shape::LineString(line) = spherical_parallel_point_set(
            frame,
            Bounds::new_raw(0.0, 45.0, 20.0, 45.0),
            &shape,
            1.0,
            1.0,
            &mut budget,
        )
        .unwrap() else {
            panic!("distinct aliased sites produce a line");
        };
        let anchors = line.iter().map(|point| point.x).collect::<Vec<_>>();
        assert_eq!(anchors, [720.0, 730.0, 740.0]);
    }

    #[test]
    fn latitude_point_set_orders_west_positive_axes_eastward() {
        let unit =
            crate::geographic::AngularFactor::try_new("degree", std::f64::consts::PI / 180.0)
                .unwrap();
        let orientation =
            crate::geographic::GeographicAxisOrientation::from_axis_directions(false, true);
        let frame =
            GeographicFrame::try_new_with_orientation(unit, unit, 0.0, orientation).unwrap();
        let shape = crate::io::parse_wkt("MULTIPOINT ((-20 45),(0 45),(20 45))").unwrap();
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let Shape::LineString(line) = spherical_parallel_point_set(
            frame,
            Bounds::new_raw(-20.0, 45.0, 20.0, 45.0),
            &shape,
            1.0,
            1.0,
            &mut budget,
        )
        .unwrap() else {
            panic!("distinct sites on a parallel produce a line");
        };
        let anchors = line.iter().map(|point| point.x).collect::<Vec<_>>();
        assert_eq!(anchors, [20.0, 0.0, -20.0]);
    }

    #[test]
    fn equatorial_half_turn_has_a_waypoint_without_refinement() {
        let frame = GeographicFrame::crs84();
        let anchors = [Point::new_raw_xy(-90.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        let Shape::LineString(line) =
            spherical_parallel_line(frame, &anchors, 0.0, 1.0, &mut budget).unwrap()
        else {
            panic!("a nonzero longitude interval is lineal");
        };
        let points = line.iter().collect::<Vec<_>>();
        assert_eq!(points.len(), 3);
        assert_eq!(points[0], anchors[0]);
        assert_eq!(points[2], anchors[1]);
        assert_eq!(points[1], Point::new_raw_xy(0.0, 0.0));
    }

    #[test]
    fn exhausted_refinement_budget_still_retains_input_anchors() {
        let frame = GeographicFrame::crs84();
        let anchors = [
            Point::new_raw_xy(-10.0, 45.0),
            Point::new_raw_xy(0.0, 45.0),
            Point::new_raw_xy(10.0, 45.0),
        ];
        let mut budget = ExpansionBudget::new("envelope", "tolerance");
        budget.add(budget.remaining()).unwrap();
        let Shape::LineString(line) =
            spherical_parallel_line(frame, &anchors, 0.0, 1.0, &mut budget).unwrap()
        else {
            panic!("a nonzero longitude interval is lineal");
        };
        assert_eq!(line.iter().collect::<Vec<_>>(), anchors);
    }
}
