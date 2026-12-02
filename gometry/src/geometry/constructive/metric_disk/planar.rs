//! Plane disk realization checked against its retained numerical radius.
//!
//! Coordinate repair changes only pending output vertices. Side and positional
//! checks use temporary exact products; the accepted ring alone is charged to
//! the caller's publication budget.

use super::affine_frame::AffineDiskFrame;
use super::quality::{CircleSamples, DiskAccuracy, DiskPolicy, circle_samples, unit_direction};
use super::radius::DiskRadius;
use crate::error::Result;
use crate::geometry::derived::monotone_chain_hull;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{
    CoordSeq, ExactDyadic, ExactRational, ExpansionBudget, GeometryErrorKind, Point, Polygon,
    ProposalCapacity, Ring, Shape, TopologyDomain, mapped_coordinate_floor, round_sqrt_ratio,
};

/// Realize a finite plane disk in native coordinates.
///
/// `active_scale` converts native distances to tolerance units. Positive
/// retained radii publish polygons or report unrepresentable output; only a
/// genuinely zero radius publishes its center.
pub(super) fn realize(
    center: Point,
    radius: DiskRadius,
    accuracy: DiskAccuracy,
    active_scale: f64,
    policy: DiskPolicy,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    if radius.is_zero() {
        budget.add(1)?;
        return Ok(Shape::Point(center));
    }
    let polygon = propose(
        center,
        radius,
        accuracy,
        active_scale,
        policy,
        budget.proposal_capacity(0),
    )?;
    budget.add(
        polygon
            .shell()
            .expect("a finite disk has a shell")
            .coords()
            .len(),
    )?;
    Ok(Shape::Polygon(polygon))
}

/// Prepare a positive native disk without charging candidate publication.
///
/// Compound constructions retain this ring as an observation and charge their
/// actual selected output. The ordinary realizer commits this same proposal.
pub(in crate::geometry::constructive) fn propose(
    center: Point,
    radius: DiskRadius,
    accuracy: DiskAccuracy,
    active_scale: f64,
    policy: DiskPolicy,
    capacity: ProposalCapacity<'_>,
) -> Result<Polygon> {
    debug_assert!(!radius.is_zero());
    if matches!(policy, DiskPolicy::Inscribed)
        && let Some(prepared) =
            super::PreparedPlanarDisk::new(radius, accuracy, active_scale, capacity)?
    {
        let image = prepared.at(center, capacity)?;
        let mut xs = Vec::with_capacity(image.len());
        let mut ys = Vec::with_capacity(image.len());
        image.append(&mut xs, &mut ys);
        let ring = Ring::try_from_closed(CoordSeq::from_owned_columns(xs, ys, None, None)?)?;
        return Ok(Polygon::new(ring, Vec::new()));
    }
    propose_in_frame(
        &AffineDiskFrame::planar(center, radius, active_scale),
        accuracy,
        policy,
        capacity,
    )
}

/// Propose a positive affine disk with checks in its prepared working metric.
///
/// Publication capacity is borrowed without spending it, so the geographic
/// owner can finish native domain and selected-side admission before charging.
pub(super) fn propose_in_frame(
    frame: &AffineDiskFrame,
    accuracy: DiskAccuracy,
    policy: DiskPolicy,
    capacity: ProposalCapacity<'_>,
) -> Result<Polygon> {
    let requested = frame.target(accuracy)?;
    let mut target = requested;
    let mut previous_samples = None;
    let mut best: Option<Candidate> = None;
    loop {
        let candidate = propose_at_target(frame, policy, capacity, requested, target)?;
        let finished = candidate.within_target
            || candidate.plateau
            || previous_samples == Some(candidate.samples)
            || target == 0.0;
        previous_samples = Some(candidate.samples);
        if best
            .as_ref()
            .is_none_or(|previous| candidate.error < previous.error)
        {
            best = Some(candidate);
        }
        if finished {
            return Ok(best
                .expect("one complete side-correct candidate was constructed")
                .polygon);
        }
        // Stored-coordinate repair participates in achieved quality. Refine
        // again when useful, retaining the complete side-correct construction
        // at a numerical/work plateau instead of turning quality into failure.
        target *= 0.25;
    }
}

struct Candidate {
    polygon: Polygon,
    within_target: bool,
    plateau: bool,
    samples: usize,
    /// Measured radial Hausdorff bound relative to the retained disk radius.
    error: f64,
}

fn propose_at_target(
    frame: &AffineDiskFrame,
    policy: DiskPolicy,
    capacity: ProposalCapacity<'_>,
    requested: f64,
    target: f64,
) -> Result<Candidate> {
    debug_assert!(!frame.is_zero());
    frame.admit_footprint()?;
    let samples = circle_samples(
        TopologyDomain::Cartesian,
        target,
        |parameter| {
            let direction = unit_direction(parameter);
            frame.point(direction.x, direction.y)
        },
        |left, right| frame.distance(left, right),
        capacity,
    )?;
    let candidate = propose_samples(frame, policy, capacity, requested, &samples);
    drop(samples);
    if capacity.remaining() == 4
        && matches!(policy, DiskPolicy::Inscribed)
        && candidate.as_ref().is_err_and(|error| {
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
            )
        })
    {
        // A translated native grid can erase the triangular base while three
        // of the four cardinal images still form an affordable positive ring.
        let points = [0.0, 0.25, 0.5, 0.75, 1.0]
            .into_iter()
            .map(|parameter| {
                let direction = unit_direction(parameter);
                frame
                    .point(direction.x, direction.y)
                    .map(|point| (parameter, point))
            })
            .collect::<Result<_>>()?;
        return propose_samples(frame, policy, capacity, requested, &CircleSamples {
            points,
            plateau: true,
        });
    }
    candidate
}

fn propose_samples(
    frame: &AffineDiskFrame,
    policy: DiskPolicy,
    capacity: ProposalCapacity<'_>,
    requested: f64,
    samples: &CircleSamples,
) -> Result<Candidate> {
    let center = frame.center;
    let exact_radius = frame.radius()?;
    let maximum_gap = samples
        .points
        .array_windows()
        .map(|&[(left, _), (right, _)]| right - left)
        .fold(0.0_f64, f64::max);
    let half_angle = std::f64::consts::PI * maximum_gap;
    let plateau_error = if samples.plateau {
        frame.chord_error(match policy {
            DiskPolicy::Inscribed => 1.0 - half_angle.cos(),
            DiskPolicy::Enclosing => 1.0 / half_angle.cos() - 1.0,
        })?
    } else {
        0.0
    };
    let original_floor = mapped_coordinate_floor(
        samples.points.iter().map(|(_, point)| *point),
        |left, right| frame.distance(left, right),
    );
    let positional_error = requested.max(plateau_error).max(original_floor);
    let error = ExactDyadic::from_f64(positional_error);
    let lower = exact_radius.try_subtract_ref(&error)?;
    let lower = if lower.sign() == ExactSign::Negative {
        ExactDyadic::zero()
    } else {
        lower
    };
    let upper = exact_radius.clone().try_add(error)?;
    let lower_squared = lower.try_product(&lower)?;
    let upper_squared = upper.try_product(&upper)?;
    let side_radius = frame.side_radius(policy)?;
    let squared_radius = side_radius.try_product(&side_radius)?;
    let mut points = Vec::with_capacity(samples.points.len());
    match policy {
        DiskPolicy::Inscribed => {
            for (_, sample) in samples
                .points
                .iter()
                .take(samples.points.len().saturating_sub(1))
            {
                let mut point = *sample;
                while point_squared(frame, point)?.cmp(&squared_radius).is_gt() {
                    let next = inward(center, point);
                    if next.xy() == point.xy() {
                        return Err(unrepresentable());
                    }
                    point = next;
                }
                push_unique(&mut points, point);
            }
        },
        DiskPolicy::Enclosing => {
            for &[(left, _), (right, _)] in samples.points.array_windows() {
                let left = unit_direction(left);
                let right = unit_direction(right);
                let denominator = 1.0 + left.x * right.x + left.y * right.y;
                let x = (left.x + right.x) / denominator;
                let y = (left.y + right.y) / denominator;
                // Quarter bases include the exact cardinals, so their tangent
                // intersections never exceed either unit coordinate. The
                // triangular base has genuinely larger tangent intersections.
                let (x, y) = if maximum_gap <= 0.25 {
                    (x.clamp(-1.0, 1.0), y.clamp(-1.0, 1.0))
                } else {
                    (x, y)
                };
                let point = frame.point(x, y)?;
                push_unique(
                    &mut points,
                    Point::new_raw_xy(
                        enclosing_coordinate(center.x, point.x, x),
                        enclosing_coordinate(center.y, point.y, y),
                    ),
                );
            }
        },
    }
    loop {
        if points
            .iter()
            .any(|point| !point.x.is_finite() || !point.y.is_finite())
        {
            return Err(unrepresentable());
        }
        // Convexity belongs to the disk. Reuse the stored-point hull owner so
        // rounding repairs cannot publish duplicate sites or a folded contour.
        let indices = monotone_chain_hull(&points);
        if indices.len() < 3 {
            return Err(unrepresentable());
        }
        let mut ring_points = Vec::with_capacity(indices.len().saturating_add(1));
        ring_points.extend(indices.into_iter().map(|index| {
            *points
                .get(index)
                .expect("hull indices address the supplied candidate ring")
        }));
        let first = *ring_points
            .first()
            .expect("an admitted hull has at least three sites");
        ring_points.push(first);
        if capacity.remaining() == 4
            && ring_points.len() == 5
            && matches!(policy, DiskPolicy::Inscribed)
        {
            ring_points = inscribed_triangle(frame, &ring_points)?;
        }
        capacity.check_additional(ring_points.len())?;
        let range = radial_range(frame, &ring_points)?;
        let side = match policy {
            DiskPolicy::Inscribed => range.farthest_squared.cmp(&squared_radius).is_le(),
            DiskPolicy::Enclosing => range
                .nearest_squared
                .try_cmp(&ExactRational::from_dyadic(squared_radius.clone()))?
                .is_ge(),
        };
        let position = range.farthest_squared.cmp(&upper_squared).is_le()
            && range
                .nearest_squared
                .try_cmp(&ExactRational::from_dyadic(lower_squared.clone()))?
                .is_ge();
        if side {
            let radius_squared = exact_radius.try_product(&exact_radius)?;
            let maximum = round_sqrt_ratio(&range.farthest_squared, &radius_squared)?;
            let minimum = range
                .nearest_squared
                .try_quotient(&ExactRational::from_dyadic(radius_squared))?
                .round_sqrt()?;
            let coordinates = CoordSeq::try_from_points(&ring_points)?;
            let ring = Ring::try_from_closed(coordinates)?;
            return Ok(Candidate {
                polygon: Polygon::new(ring, Vec::new()),
                within_target: position,
                plateau: samples.plateau,
                samples: samples.points.len(),
                error: (maximum - 1.0).max(1.0 - minimum).max(0.0),
            });
        }
        if matches!(policy, DiskPolicy::Inscribed) {
            // Repair cannot manufacture a positive-area disk or spend its
            // positional allowance by changing the retained numerical radius.
            return Err(unrepresentable());
        }
        let mut changed = false;
        for point in &mut points {
            let next = outward(center, *point);
            changed |= next.xy() != point.xy();
            *point = next;
        }
        if !changed {
            return Err(unrepresentable());
        }
    }
}

/// Keep the best center-covering triangle when native cardinal proof images
/// survive but only three sites and closure can be published.
fn inscribed_triangle(frame: &AffineDiskFrame, ring: &[Point]) -> Result<Vec<Point>> {
    let mut best: Option<(Vec<Point>, ExactRational)> = None;
    let open = ring
        .get(..ring.len().wrapping_sub(1))
        .expect("a closed ring has closure");
    for omitted in 0..open.len() {
        let mut triangle: Vec<_> = open
            .iter()
            .enumerate()
            .filter_map(|(index, point)| (index != omitted).then_some(*point))
            .collect();
        let first = *triangle
            .first()
            .expect("omitting one cardinal leaves three sites");
        triangle.push(first);
        let range = match radial_range(frame, &triangle) {
            Ok(range) => range,
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::UnrepresentableOutput { .. }
                    )
                ) =>
            {
                continue;
            },
            Err(error) => return Err(error),
        };
        if best.as_ref().map_or(Ok(true), |(_, minimum)| {
            range
                .nearest_squared
                .try_cmp(minimum)
                .map(std::cmp::Ordering::is_gt)
        })? {
            best = Some((triangle, range.nearest_squared));
        }
    }
    best.map(|(triangle, _)| triangle)
        .ok_or_else(unrepresentable)
}

fn unrepresentable() -> crate::error::Error {
    GeometryErrorKind::unrepresentable_output("metric disk")
}

fn inward(center: Point, point: Point) -> Point {
    let axis = |center: f64, value: f64| {
        if value > center {
            value.next_down().max(center)
        } else if value < center {
            value.next_up().min(center)
        } else {
            value
        }
    };
    Point::new_raw_xy(axis(center.x, point.x), axis(center.y, point.y))
}

fn outward(center: Point, point: Point) -> Point {
    let axis = |center: f64, value: f64| {
        let next = if value > center {
            value.next_up()
        } else if value < center {
            value.next_down()
        } else {
            value
        };
        if next.is_finite() { next } else { value }
    };
    Point::new_raw_xy(axis(center.x, point.x), axis(center.y, point.y))
}

/// A positive retained displacement can round onto its center. Keep its
/// required enclosing side even when that displacement itself displays zero.
fn enclosing_coordinate(center: f64, coordinate: f64, direction: f64) -> f64 {
    if !crate::geometry::same_topological_coordinate(coordinate, center) {
        return coordinate;
    }
    if direction > 0.0 {
        center.next_up()
    } else if direction < 0.0 {
        center.next_down()
    } else {
        center
    }
}

fn push_unique(points: &mut Vec<Point>, point: Point) {
    if points
        .last()
        .is_none_or(|previous| previous.xy() != point.xy())
    {
        points.push(point);
    }
}

fn point_squared(frame: &AffineDiskFrame, point: Point) -> Result<ExactDyadic> {
    let [x, y] = frame.relative(frame.center, point)?;
    x.try_product(&x)?.try_add(y.try_product(&y)?)
}

/// Stored convex-ring distances from its center, in the checking metric.
struct RadialRange {
    nearest_squared: ExactRational,
    farthest_squared: ExactDyadic,
}

fn radial_range(frame: &AffineDiskFrame, points: &[Point]) -> Result<RadialRange> {
    let mut nearest: Option<ExactRational> = None;
    let mut farthest = ExactDyadic::zero();
    let mut positive_area = false;
    for &[start, end] in points.array_windows() {
        let [x, y] = frame.relative(frame.center, start)?;
        let [u, v] = frame.relative(frame.center, end)?;
        let squared = x.try_product(&x)?.try_add(y.try_product(&y)?)?;
        if squared.cmp(&farthest).is_gt() {
            farthest = squared;
        }
        let dx = u.try_subtract_ref(&x)?;
        let dy = v.try_subtract_ref(&y)?;
        let cross = x.try_product(&v)?.try_subtract(y.try_product(&u)?)?;
        match cross.sign() {
            ExactSign::Negative => return Err(unrepresentable()),
            ExactSign::Zero => {},
            ExactSign::Positive => positive_area = true,
        }
        let length_squared = dx.try_product(&dx)?.try_add(dy.try_product(&dy)?)?;
        let squared = ExactRational::new(cross.try_product(&cross)?, length_squared)?;
        if nearest.as_ref().map_or(Ok(true), |minimum| {
            squared.try_cmp(minimum).map(std::cmp::Ordering::is_lt)
        })? {
            nearest = Some(squared);
        }
    }
    if !positive_area {
        return Err(unrepresentable());
    }
    Ok(RadialRange {
        nearest_squared: nearest.expect("a positive polygon has a boundary"),
        farthest_squared: farthest,
    })
}

/// Lower radial support of an admitted convex contour, used by batch preparation.
pub(super) fn minimum_radius(frame: &AffineDiskFrame, coords: &CoordSeq) -> Result<f64> {
    let points: Vec<_> = coords.iter().collect();
    radial_range(frame, &points)?.nearest_squared.round_sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::derived::circle::{
        assert_disk_is_covered, inscribed_candidate_is_contained,
    };

    #[test]
    fn ordinary_disk_uses_an_affordable_triangle_for_both_policies() {
        let center = Point::new_raw_xy(0.0, 0.0);
        for policy in [DiskPolicy::Inscribed, DiskPolicy::Enclosing] {
            let mut budget = ExpansionBudget::new("circle.to_geometry", "tolerance");
            budget.add(budget.remaining().wrapping_sub(4)).unwrap();
            let shape = realize(
                center,
                DiskRadius::from_parts(1.0, 0).unwrap(),
                DiskAccuracy::Circle,
                1.0,
                policy,
                &mut budget,
            )
            .expect("three vertices and closure fit the original row account");
            let Shape::Polygon(polygon) = &shape else {
                panic!("a positive finite disk remains polygonal")
            };
            let points: Vec<_> = polygon.shell().unwrap().coords().iter().collect();
            assert_eq!(points.len(), 4);
            assert_eq!(budget.remaining(), 0);
            assert_eq!(
                crate::geometry::orientation(points[0], points[1], points[2]),
                crate::geometry::Orientation::CounterClockwise,
            );
            match policy {
                DiskPolicy::Inscribed => {
                    assert!(
                        inscribed_candidate_is_contained(
                            center,
                            &ExactRational::from_f64(1.0),
                            &shape
                        )
                        .unwrap()
                    );
                },
                DiskPolicy::Enclosing => assert_disk_is_covered(center, 1.0, &shape),
            }
        }
    }

    #[test]
    fn positive_inscribed_disk_does_not_publish_a_point_when_area_cannot_fit() {
        let error = realize(
            Point::new_raw_xy(0.0, 0.0),
            DiskRadius::from_parts(1.0, -1075).unwrap(),
            DiskAccuracy::Circle,
            1.0,
            DiskPolicy::Inscribed,
            &mut ExpansionBudget::new("circle.to_geometry", "tolerance"),
        )
        .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
        ));
    }

    #[test]
    fn enclosing_disk_with_zero_display_radius_still_publishes_area() {
        let shape = realize(
            Point::new_raw_xy(0.0, 0.0),
            DiskRadius::from_parts(1.0, -1075).unwrap(),
            DiskAccuracy::Circle,
            1.0,
            DiskPolicy::Enclosing,
            &mut ExpansionBudget::new("circle.to_geometry", "tolerance"),
        )
        .unwrap();
        assert!(matches!(shape, Shape::Polygon(_)));
    }

    #[test]
    fn coordinate_repair_charges_only_the_accepted_positive_ring() {
        let center = Point::new_raw_xy(1.0, 0.0);
        // The east sample rounds to 1.next_up(), outside this radius. The west
        // neighbor and north/south samples still permit a positive-area polygon.
        let radius = (1.0_f64.next_up() - 1.0) * 0.75;
        let mut budget = ExpansionBudget::new("circle.to_geometry", "tolerance");
        // Earlier members leave exactly one triangular ring's publication.
        budget.add(budget.remaining().saturating_sub(4)).unwrap();
        let before = budget.remaining();
        let shape = realize(
            center,
            DiskRadius::from_parts(radius, 0).unwrap(),
            DiskAccuracy::Circle,
            1.0,
            DiskPolicy::Inscribed,
            &mut budget,
        )
        .unwrap();
        let Shape::Polygon(polygon) = &shape else {
            panic!("a positive disk remains Polygon-valued");
        };
        let coordinates = polygon.shell().unwrap().coords();
        assert_eq!(before - budget.remaining(), coordinates.len());
        let squared = ExactRational::from_f64(radius).try_square().unwrap();
        assert!(inscribed_candidate_is_contained(center, &squared, &shape).unwrap());
        // The north boundary is included; one eastward ULP is outside, not
        // an acceptable rounding allowance.
        let boundary = Shape::Point(Point::new_raw_xy(center.x, radius));
        assert!(inscribed_candidate_is_contained(center, &squared, &boundary).unwrap());
        let outside = Shape::Point(Point::new_raw_xy(center.x.next_up(), center.y));
        assert!(!inscribed_candidate_is_contained(center, &squared, &outside).unwrap());
    }
}
