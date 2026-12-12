//! Bounded quadratic trims. Each emitted chord is paired to a subsegment
//! of the original path, including the straight links between adjacent trims.

use super::Sampling;
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, ExpansionBudget, Orientation, Point, Shape, ShapeCountQuery,
    lerp_point, orientation, same_active_position, same_point,
};

impl Shape {
    /// `fixed` consumes this row from the admitted flat `.coords` mask.
    pub(crate) fn round_corners_budgeted(
        &self,
        limit: f64,
        tolerance: Option<f64>,
        fixed: &mut Option<&[bool]>,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let spans = ShapeCountQuery::default().segments(self)?;
        let sampling = Sampling {
            tolerance,
            extra_per_span: budget.remaining().checked_div(spans).unwrap_or(0),
        };
        self.map_smoothing_chains(fixed, &mut |points, _, mask| {
            round_chain(points, limit, sampling, mask, budget)
        })
    }
}

fn round_chain(
    points: &CoordSeq,
    limit: f64,
    sampling: Sampling,
    mask: Option<&[bool]>,
    budget: &mut ExpansionBudget,
) -> Result<CoordSeq> {
    if limit == 0.0 || points.len() < 3 {
        return Ok(points.clone());
    }
    let last = points.len().wrapping_sub(1);
    let start = points.point_at(0);
    let end = points.point_at(last);
    let pinned = |index| mask.is_some_and(|bits| bits.get(index) == Some(&true));
    // Equal XY but different active ordinates (e.g. cumulative measure)
    // denotes two distinct records. Never join across such a seam.
    let seam = if same_active_position(start, end) && !pinned(0) && !pinned(last) {
        Corner::plan(
            points.point_at(last.wrapping_sub(1)),
            start,
            points.point_at(1),
            limit,
            sampling,
            budget,
        )?
    } else {
        None
    };
    let mut out = CoordSeqBuilder::with_capacity(points.axes(), points.len());
    let mut previous_trim = None;
    for index in 0..=last {
        let vertex = points.point_at(index);
        let corner = if index == 0 || index == last {
            seam
        } else if pinned(index) {
            None
        } else {
            Corner::plan(
                points.point_at(index.wrapping_sub(1)),
                vertex,
                points.point_at(index.wrapping_add(1)),
                limit,
                sampling,
                budget,
            )?
        };
        let Some(corner) = corner else {
            // Even equal source records have independent identities.
            out.push(vertex);
            previous_trim = None;
            continue;
        };
        // Split a cyclic seam at its parameter midpoint. Reversing the
        // input therefore visits the same samples in reverse order.
        let first = if index == 0 { corner.steps / 2 } else { 0 };
        let through = if index == last {
            corner.steps / 2
        } else {
            corner.steps
        };
        out.reserve(through.wrapping_sub(first).wrapping_add(1));
        for step in first..=through {
            let (sample, ..) = corner.sample(step);
            // Adjacent half-edge trims can share one complete tangent record.
            if step != 0 || previous_trim.is_none_or(|last| !same_active_position(last, sample)) {
                out.push(sample);
            }
            previous_trim = Some(sample);
        }
    }
    out.finish()
}

#[derive(Clone, Copy)]
struct Arm {
    neighbor: Point,
    fraction: f64,
    trim: Point,
}

impl Arm {
    fn new(vertex: Point, neighbor: Point, fraction: f64) -> Self {
        let fraction = fraction.min(0.5);
        Self {
            neighbor,
            fraction,
            trim: lerp_point(vertex, neighbor, fraction),
        }
    }
}

#[derive(Clone, Copy)]
struct Corner {
    vertex: Point,
    incoming: Arm,
    outgoing: Arm,
    steps: usize,
}

impl Corner {
    fn plan(
        a: Point,
        vertex: Point,
        b: Point,
        limit: f64,
        sampling: Sampling,
        budget: &mut ExpansionBudget,
    ) -> Result<Option<Self>> {
        // Includes stationary records, straight runs and exact reversals.
        if orientation(a, vertex, b) == Orientation::Collinear {
            return Ok(None);
        }
        let (ax, ay) = (a.x - vertex.x, a.y - vertex.y);
        let (bx, by) = (b.x - vertex.x, b.y - vertex.y);
        let left = ax.hypot(ay);
        let right = bx.hypot(by);
        let cap = 0.5 * left.min(right);
        if !left.is_finite() || !right.is_finite() || cap == 0.0 {
            return Ok(None);
        }
        // Relative to the vertex, let A and B be equal-length trims.
        // The quadratic differs from the broken path A -> 0 -> B by
        // min(t, 1-t)^2 (A+B), largest at t=1/2. Reserve roundoff room
        // for translated inputs; the publication check below is decisive.
        let turn = (ax / left + bx / right).hypot(ay / left + by / right);
        let trim_for = |distance| {
            if (cap * 0.25) * turn > distance {
                (4.0 * distance) / turn
            } else {
                cap
            }
        };
        let scale = vertex.x.abs().max(vertex.y.abs()).max(trim_for(limit));
        let target = (limit - 16.0 * f64::EPSILON * scale).max(limit * 0.5);
        let length = trim_for(target);
        let incoming = Arm::new(vertex, a, length / left);
        let outgoing = Arm::new(vertex, b, length / right);
        if same_point(incoming.trim, vertex) || same_point(outgoing.trim, vertex) {
            return Ok(None);
        }
        let dx = 0.5 * (incoming.trim.x - vertex.x) + 0.5 * (outgoing.trim.x - vertex.x);
        let dy = 0.5 * (incoming.trim.y - vertex.y) + 0.5 * (outgoing.trim.y - vertex.y);
        let steps = sampling.steps(0.5 * dx.hypot(dy), true);
        budget.add(steps.wrapping_sub(2))?;
        let corner = Self {
            vertex,
            incoming,
            outgoing,
            steps,
        };
        // Check the actual binary64 samples, not the ideal quadratic. The
        // midpoint is mandatory: each pair of consecutive witnesses then
        // lies on ONE source edge. Linear interpolation and convexity keep
        // the entire chord within limit, in both traversal directions.
        for step in 0..=steps {
            let (sample, neighbor, fraction) = corner.sample(step);
            if !sample.x.is_finite()
                || !sample.y.is_finite()
                || !within_limit(sample, vertex, neighbor, fraction, limit)
            {
                return Ok(None);
            }
        }
        Ok(Some(corner))
    }

    /// Sample and its source witness, expressed as a fraction from `vertex`.
    fn sample(self, step: usize) -> (Point, Point, f64) {
        let (near, far, index) = if step <= self.steps / 2 {
            (self.incoming, self.outgoing, step)
        } else {
            (self.outgoing, self.incoming, self.steps.wrapping_sub(step))
        };
        if index == 0 {
            return (near.trim, near.neighbor, near.fraction);
        }
        let t = index as f64 / self.steps as f64;
        let fraction = (1.0 - 2.0 * t) * near.fraction;
        let attributes = lerp_point(self.vertex, near.neighbor, fraction);
        let near_weight = (1.0 - t) * (1.0 - t);
        let far_weight = t * t;
        let axis = |v, a, b| v + ((a - v) * near_weight + (b - v) * far_weight);
        let sample = attributes.with_xy_raw(
            axis(self.vertex.x, near.trim.x, far.trim.x),
            axis(self.vertex.y, near.trim.y, far.trim.y),
        );
        (sample, near.neighbor, fraction)
    }
}

/// Enclose `(sample - vertex) - fraction * (neighbor - vertex)` in a
/// local frame. Normalize before squaring to avoid overflow and underflow.
fn within_limit(sample: Point, vertex: Point, neighbor: Point, fraction: f64, limit: f64) -> bool {
    let component = |s, v, n| {
        let delta = Interval::exact(s).sub(Interval::exact(v));
        let arm = Interval::exact(n).sub(Interval::exact(v));
        let error = delta.sub(arm.mul(Interval::exact(fraction)));
        let ratio = (error.abs_upper() / limit).next_up();
        (ratio * ratio).next_up()
    };
    let x = component(sample.x, vertex.x, neighbor.x);
    let y = component(sample.y, vertex.y, neighbor.y);
    (x + y).next_up() <= 1.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhausted_refinement_still_publishes_the_paired_midpoint() {
        let mut budget = ExpansionBudget::new("round_corners", "tolerance");
        budget.add(budget.remaining()).unwrap();
        let points = CoordSeq::try_from_points(&[
            Point::new_raw_xy(-4.0, 0.0),
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(0.0, 4.0),
        ])
        .unwrap();
        let rounded = round_chain(
            &points,
            1.0,
            Sampling {
                tolerance: Some(0.0),
                extra_per_span: 0,
            },
            None,
            &mut budget,
        )
        .unwrap();
        assert_eq!(rounded.len(), 5);
        assert_eq!(rounded.point_at(2), Point::new_raw_xy(-0.5, 0.5));
    }
}
