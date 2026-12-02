use crate::geometry::constructive::Result;
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, Coordinates as _, ExpansionBudget, LineSeq, MOrdinate, Point,
    Polygon, Shape, SmoothMethod, ZOrdinate, interpolate_f64, lerp_point, point_distance,
};

/// Per-span sampling target and fair share of the operation's refinement budget.
#[derive(Clone, Copy)]
struct Sampling {
    /// Validated XY target in native units, or the local automatic target.
    tolerance: Option<f64>,
    /// Refinement work available for each input span.
    extra_per_span: usize,
}

impl Sampling {
    /// Use the second-derivative chord bound, stopping at the work budget.
    fn steps(self, curvature: f64, anchor: bool) -> usize {
        let free = if anchor { 2_usize } else { 1_usize };
        let maximum = free.saturating_add(self.extra_per_span);
        let requested = if curvature == 0.0 {
            1
        } else if let Some(tolerance) = self.tolerance {
            if tolerance == 0.0 {
                maximum
            } else {
                (curvature.sqrt() / tolerance.sqrt() / 8.0_f64.sqrt()).ceil() as usize
            }
        } else {
            4
        };
        let mut steps = requested.max(free).min(maximum);
        // A non-affine source ordinate requires a sample at the span midpoint.
        if anchor && !steps.is_multiple_of(2) {
            steps = if steps < maximum {
                steps.wrapping_add(1)
            } else {
                steps.wrapping_sub(1)
            };
        }
        steps
    }
}

/// Quadratic Chaikin smoothing and centripetal Catmull-Rom subdivision
/// for line/polygon boundary chains. Points, empties, and chains with fewer
/// than two vertices pass through unchanged. Z/M follow source-parameter
/// anchors rather than the XY curve's control-point weights.
///
/// Rows, children and rings share the caller-owned refinement budget.
fn smooth_coord_seq<const CLOSED: bool>(
    points: &CoordSeq,
    tolerance: Option<f64>,
    method: SmoothMethod,
    keep_endpoints: bool,
    budget: &mut ExpansionBudget,
    extra_per_span: usize,
) -> Result<CoordSeq> {
    if (CLOSED && points.len() < 4) || (!CLOSED && points.len() < 3) {
        return Ok(points.clone());
    }
    let sampling = Sampling {
        tolerance,
        extra_per_span,
    };
    match method {
        SmoothMethod::Chaikin => chaikin_spans::<CLOSED>(points, keep_endpoints, sampling, budget),
        SmoothMethod::CatmullRom => catmull_rom_subdivide::<CLOSED>(points, sampling, budget),
    }
}

/// Emit each quadratic span with source-associated midpoint and vertex ordinates.
fn chaikin_spans<const CLOSED: bool>(
    points: &CoordSeq,
    keep_endpoints: bool,
    sampling: Sampling,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    let count = points.len();
    let vertices = if CLOSED { count.wrapping_sub(1) } else { count };
    let mut out = CoordSeqBuilder::with_capacity(points.axes(), points.len());
    let mut first = None;
    let (start_index, end_index) = if CLOSED {
        (0, vertices)
    } else {
        (1, vertices.wrapping_sub(1))
    };
    for index in start_index..end_index {
        let previous = points.point_at(if index == 0 {
            vertices.wrapping_sub(1)
        } else {
            index.wrapping_sub(1)
        });
        let control = points.point_at(index);
        let next_index = index.wrapping_add(1);
        let next = points.point_at(if next_index == vertices {
            0
        } else {
            next_index
        });
        let start = if !CLOSED && keep_endpoints && index == 1 {
            previous
        } else {
            lerp_point(previous, control, 0.5)
        };
        let end = if !CLOSED && keep_endpoints && index.wrapping_add(2) == vertices {
            next
        } else {
            lerp_point(control, next, 0.5)
        };
        let midpoint = lerp_point(start, end, 0.5);
        let curvature = 4.0 * point_distance(midpoint.xy(), control.xy());
        let anchor = midpoint.z() != control.z() || midpoint.m() != control.m();
        let samples = sampling.steps(curvature, anchor);
        budget.add(samples.saturating_sub(if anchor { 2 } else { 1 }))?;
        out.reserve(samples.saturating_add(usize::from(first.is_none())));
        if first.is_none() {
            first = Some(start);
            out.push(start);
        }
        for step in 1..=samples {
            if step == samples {
                out.push(if CLOSED && next_index == end_index {
                    first.expect("a closed Chaikin span has a first endpoint")
                } else {
                    end
                });
                continue;
            }
            let t = step as f64 / samples as f64;
            let left = lerp_point(start, control, t);
            let right = lerp_point(control, end, t);
            let xy = lerp_point(left, right, t);
            let attributes = if t <= 0.5 {
                lerp_point(start, control, 2.0 * t)
            } else {
                lerp_point(control, end, 2.0 * t - 1.0)
            };
            out.push(attributes.with_xy_raw(xy.x, xy.y));
        }
    }
    out.finish()
}

fn catmull_rom_subdivide<const CLOSED: bool>(
    points: &CoordSeq,
    sampling: Sampling,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    let count = points.len();
    let edge_count = count.wrapping_sub(1);
    let mut out = CoordSeqBuilder::with_capacity(points.axes(), count);
    out.push(points.point_at(0));
    let first = points.point_at(0);
    for (edge_index, (p1, p2)) in points
        .iter_coords()
        .zip(points.iter_coords().skip(1))
        .enumerate()
    {
        let edge = edge_index as isize;
        let p0 = catmull_control::<CLOSED>(points, edge.wrapping_sub(1));
        let p3 = catmull_control::<CLOSED>(points, edge.wrapping_add(2));
        // Knot increments and tangents are invariant across this span.
        let spline = PreparedCatmullRom::new(p0, p1, p2, p3);
        let samples = sampling.steps(spline.curvature_bound(), false);
        budget.add(samples.saturating_sub(1))?;
        out.reserve(samples);
        let z0 = p1.z();
        let z1 = p2.z();
        let m0 = p1.m();
        let m1 = p2.m();
        for step in 1..samples {
            let fraction = step as f64 / samples as f64;
            let mut point = spline.evaluate(fraction);
            point = Point::new_raw_axes(
                point.x,
                point.y,
                ZOrdinate(match (z0, z1) {
                    (Some(z0), Some(z1)) => Some(interpolate_f64(z0, z1, fraction)),
                    _ => None,
                }),
                MOrdinate(match (m0, m1) {
                    (Some(m0), Some(m1)) => Some(interpolate_f64(m0, m1, fraction)),
                    _ => None,
                }),
            );
            out.push(point);
        }
        if !CLOSED || edge_index < edge_count.wrapping_sub(1) {
            out.push(p2);
        }
    }
    if CLOSED {
        out.push(first);
    }
    out.finish()
}

fn catmull_control<const CLOSED: bool>(points: &CoordSeq, index: isize) -> Point {
    let count = isize::try_from(points.len()).expect("CoordSeq vertex width fits isize");
    let edge_count = count.wrapping_sub(1);
    if CLOSED {
        let wrapped = usize::try_from(index.rem_euclid(edge_count))
            .expect("wrapped Catmull-Rom control index is nonnegative");
        points.point_at(wrapped)
    } else if index < 0 {
        reflect_endpoint(points.point_at(0), points.point_at(1))
    } else if index >= count {
        reflect_endpoint(
            points.point_at(usize::try_from(count.wrapping_sub(1)).expect("count is positive")),
            points.point_at(usize::try_from(count.wrapping_sub(2)).expect("count is at least two")),
        )
    } else {
        points.point_at(usize::try_from(index).expect("interior control index is nonnegative"))
    }
}

fn reflect_endpoint(end: Point, interior: Point) -> Point {
    // `2*end - interior` overflows for extreme-but-finite endpoints; use the
    // equivalent `end + (end - interior)` with a finite fallback to `end`.
    let reflect = |e: f64, i: f64| {
        let delta = e - i;
        let out = e + delta;
        if out.is_finite() { out } else { e }
    };
    Point::new_raw_axes(
        reflect(end.x, interior.x),
        reflect(end.y, interior.y),
        ZOrdinate(match (end.z(), interior.z()) {
            (Some(ez), Some(iz)) => Some(reflect(ez, iz)),
            _ => None,
        }),
        MOrdinate(match (end.m(), interior.m()) {
            (Some(em), Some(im)) => Some(reflect(em, im)),
            _ => None,
        }),
    )
}

fn knot_increment(a: Point, b: Point) -> f64 {
    // Centripetal α=0.5: τ = |Δ|^0.5. Squared-distance then two sqrts
    // overflows for extreme-but-finite coords; hypot-style distance then one
    // sqrt stays finite whenever their coordinate delta is representable.
    let dist = point_distance(a.xy(), b.xy());
    dist.sqrt()
}

/// Per-edge centripetal Catmull–Rom state in Hermite form.
/// A repeated neighboring control gives the corresponding zero tangent.
struct PreparedCatmullRom {
    p1: Point,
    p2: Point,
    start_tangent: [f64; 2],
    end_tangent: [f64; 2],
}

impl PreparedCatmullRom {
    fn new(p0: Point, p1: Point, p2: Point, p3: Point) -> Self {
        let [previous, span, next] = [
            knot_increment(p0, p1),
            knot_increment(p1, p2),
            knot_increment(p2, p3),
        ];
        let tangent = |a: f64, b: f64, c: f64, before: f64, after: f64| {
            if before == 0.0 || after == 0.0 {
                return 0.0;
            }
            let weight = after / (before + after);
            (b - a) * (after / before) - (c - a) * weight + (c - b)
        };
        let start_tangent = [
            tangent(p0.x, p1.x, p2.x, previous, span),
            tangent(p0.y, p1.y, p2.y, previous, span),
        ];
        let end_tangent = [
            tangent(p3.x, p2.x, p1.x, next, span),
            tangent(p3.y, p2.y, p1.y, next, span),
        ]
        .map(|value| -value);
        Self {
            p1,
            p2,
            start_tangent,
            end_tangent,
        }
    }

    fn evaluate(&self, fraction: f64) -> Point {
        let t = fraction;
        let blend = t * t * (3.0 - 2.0 * t);
        let start_weight = t * (1.0 - t) * (1.0 - t);
        let end_weight = t * t * (t - 1.0);
        let base = lerp_point(self.p1, self.p2, blend);
        let out = Point::new_raw_xy(
            base.x + start_weight * self.start_tangent[0] + end_weight * self.end_tangent[0],
            base.y + start_weight * self.start_tangent[1] + end_weight * self.end_tangent[1],
        );
        if out.x.is_finite() && out.y.is_finite() {
            out
        } else {
            lerp_point(self.p1, self.p2, fraction)
        }
    }

    /// A cubic's second derivative is linear, so its norm peaks at an endpoint.
    fn curvature_bound(&self) -> f64 {
        let dx = self.p2.x - self.p1.x;
        let dy = self.p2.y - self.p1.y;
        let start = (6.0 * dx - 4.0 * self.start_tangent[0] - 2.0 * self.end_tangent[0])
            .hypot(6.0 * dy - 4.0 * self.start_tangent[1] - 2.0 * self.end_tangent[1]);
        let end = (-6.0 * dx + 2.0 * self.start_tangent[0] + 4.0 * self.end_tangent[0])
            .hypot(-6.0 * dy + 2.0 * self.start_tangent[1] + 4.0 * self.end_tangent[1]);
        if start.is_nan() || end.is_nan() {
            f64::INFINITY
        } else {
            start.max(end)
        }
    }
}

impl Shape {
    /// Smooth planar coordinates with an admitted non-negative finite target.
    /// When refinement reaches the shared budget, retain the complete curve
    /// approximation rather than failing or dropping source ordinate anchors.
    pub(crate) fn smooth_budgeted(
        &self,
        tolerance: Option<f64>,
        method: SmoothMethod,
        keep_endpoints: bool,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let spans = crate::geometry::ShapeCountQuery::default().segments(self)?;
        let extra_per_span = budget.remaining().checked_div(spans).unwrap_or(0);
        self.smooth_with_sampling(tolerance, method, keep_endpoints, budget, extra_per_span)
    }

    fn smooth_with_sampling(
        &self,
        tolerance: Option<f64>,
        method: SmoothMethod,
        keep_endpoints: bool,
        budget: &mut ExpansionBudget,
        extra_per_span: usize,
    ) -> Result<Self> {
        Ok(match self {
            Self::Point(point) => Self::Point(*point),
            Self::MultiPoint(points) => Self::MultiPoint(points.clone()),
            Self::LineString(points) => {
                // The sampled curve retains at least two points for a line.
                let coordinates = smooth_coord_seq::<false>(
                    points,
                    tolerance,
                    method,
                    keep_endpoints,
                    budget,
                    extra_per_span,
                )?;
                Self::LineString(LineSeq::from_proven(coordinates))
            },
            Self::MultiLineString(lines) => {
                Self::MultiLineString(lines.try_map_values(lines.axes(), |line| {
                    let coordinates = smooth_coord_seq::<false>(
                        line,
                        tolerance,
                        method,
                        keep_endpoints,
                        budget,
                        extra_per_span,
                    )?;
                    Ok::<_, crate::error::Error>(LineSeq::from_proven(coordinates))
                })?)
            },
            Self::Polygon(polygon) => Self::Polygon(smooth_polygon_rings(
                polygon,
                tolerance,
                method,
                keep_endpoints,
                budget,
                extra_per_span,
            )?),
            Self::MultiPolygon(polygons) => {
                Self::MultiPolygon(polygons.try_map_values(polygons.axes(), |polygon| {
                    smooth_polygon_rings(
                        polygon,
                        tolerance,
                        method,
                        keep_endpoints,
                        budget,
                        extra_per_span,
                    )
                })?)
            },
            Self::GeometryCollection(geometries) => {
                Self::GeometryCollection(geometries.try_map_members(|geometry| {
                    geometry.smooth_with_sampling(
                        tolerance,
                        method,
                        keep_endpoints,
                        budget,
                        extra_per_span,
                    )
                })?)
            },
            Self::Empty(..) => self.clone(),
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        })
    }
}

/// Smooth the shell and holes while charging the shared output budget.
fn smooth_polygon_rings(
    polygon: &Polygon,
    tolerance: Option<f64>,
    method: SmoothMethod,
    keep_endpoints: bool,
    budget: &mut ExpansionBudget,
    extra_per_span: usize,
) -> Result<Polygon> {
    polygon.try_map_ring_seqs(|ring| {
        smooth_coord_seq::<true>(
            ring,
            tolerance,
            method,
            keep_endpoints,
            budget,
            extra_per_span,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catmull_repeated_control_has_scale_independent_zero_tangent() {
        for scale in [1e-12, 1.0, 1e12] {
            let start = Point::new_raw_xy(0.0, 0.0);
            let end = Point::new_raw_xy(scale, 0.0);
            let next = Point::new_raw_xy(2.0 * scale, 0.0);
            let spline = PreparedCatmullRom::new(start, start, end, next);
            let sample = spline.evaluate(0.25);
            assert!((sample.x / scale - 0.109_375).abs() < 1e-14);
            assert_eq!(sample.y, 0.0);

            let previous = Point::new_raw_xy(-scale, 0.0);
            let ending = PreparedCatmullRom::new(previous, start, end, end);
            assert!((ending.evaluate(0.75).x / scale - 0.890_625).abs() < 1e-14);

            let stationary = PreparedCatmullRom::new(start, end, end, next);
            assert_eq!(stationary.evaluate(0.5), end);
        }
    }

    #[test]
    fn sampling_respects_curvature_tolerance_and_work_limit() {
        let sampling = Sampling {
            tolerance: Some(0.125),
            extra_per_span: 20,
        };
        assert_eq!(sampling.steps(4.0, false), 2);
        assert_eq!(sampling.steps(0.0, false), 1);
        assert_eq!(sampling.steps(0.0, true), 2);
        let zero = Sampling {
            tolerance: Some(0.0),
            extra_per_span: 5,
        };
        assert_eq!(zero.steps(4.0, false), 6);
        assert_eq!(zero.steps(4.0, true), 6);
    }

    #[test]
    fn smooth_preserves_endpoints_and_catmull_knots() {
        let points = CoordSeq::try_from_points(&[
            Point::new_raw_xy(370.0, 0.0),
            Point::new_raw_xy(500.0, 1.0),
            Point::new_raw_xy(620.0, 0.0),
        ])
        .unwrap();
        let mut budget = ExpansionBudget::new("smooth", "tolerance");
        let chaikin =
            smooth_coord_seq::<false>(&points, None, SmoothMethod::Chaikin, true, &mut budget, 100)
                .unwrap();
        assert_eq!(chaikin.point_at(0), points.point_at(0));
        assert_eq!(chaikin.point_at(chaikin.len() - 1), points.point_at(2));

        let mut budget = ExpansionBudget::new("smooth", "tolerance");
        let catmull = smooth_coord_seq::<false>(
            &points,
            None,
            SmoothMethod::CatmullRom,
            true,
            &mut budget,
            100,
        )
        .unwrap();
        for (output_index, source_index) in [(0, 0), (4, 1), (8, 2)] {
            assert_eq!(
                catmull.point_at(output_index),
                points.point_at(source_index)
            );
        }

        let ring = CoordSeq::try_from_points(&[
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(2.0, 0.0),
            Point::new_raw_xy(1.0, 2.0),
            Point::new_raw_xy(0.0, 0.0),
        ])
        .unwrap();
        let mut budget = ExpansionBudget::new("smooth", "tolerance");
        let catmull_ring = smooth_coord_seq::<true>(
            &ring,
            None,
            SmoothMethod::CatmullRom,
            true,
            &mut budget,
            100,
        )
        .unwrap();
        assert_eq!(
            catmull_ring.point_at(0),
            catmull_ring.point_at(catmull_ring.len() - 1)
        );
    }

    #[test]
    fn tiny_nonzero_knot_span_interpolates_instead_of_collapsing() {
        let left = Point::new_raw_xy(0.0, 0.0);
        let right = Point::new_raw_xy(1e-40, 2e-40);
        let span = knot_increment(left, right);
        assert!(span > 0.0 && span < f64::EPSILON);

        let spline = PreparedCatmullRom::new(
            reflect_endpoint(left, right),
            left,
            right,
            reflect_endpoint(right, left),
        );
        let midpoint = spline.evaluate(0.5);
        assert!((midpoint.x / right.x - 0.5).abs() < 1e-14);
        assert!((midpoint.y / right.y - 0.5).abs() < 1e-14);
    }
}
