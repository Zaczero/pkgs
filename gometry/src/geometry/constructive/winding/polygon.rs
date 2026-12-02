//! Convex native shortcuts and direct selected-support test entry points.

use super::{
    CoordSeq, ExpansionBudget, Polygon, Result, Ring, Shape, WalkJoinRule, WalkPlan, close_xy_loop,
    line_is_simple, raw_offset_loop, ring_winding, shell_is_convex, strict_cycle,
};

/// Convex hole-free polygonal buffer — constructive fast path for both
/// expansion and certified erosion.
///
/// **Expansion** (`distance > 0`): each edge offsets outward and consecutive
/// offset edges join per the style rule (arc, miter, or bevel chord). A
/// convex ring's outward offset never self-intersects, so no boolean
/// resolution runs (the general engine pays its full noding/graph machinery
/// even for a box).
///
/// **Erosion** (`distance < 0`): build the raw inward-offset loop (CW shell
/// walk) and **accept only when the
/// result is simple and correctly oriented** (Clockwise — the monotone
/// eroded shell). Self-intersection or inversion rejects (`None`) and the
/// caller falls through to the selected-support construction. That admission
/// is the only gate: it never rewrites concave/styled-erosion semantics
/// (bevel corner allowances, deep notches, …). Distance zero stays on the
/// winding valid-region path. XY output, like every buffer.
pub(crate) fn convex_buffer_budgeted(
    polygon: &Polygon,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if polygon.is_full() {
        return Ok(Some(Shape::Polygon(polygon.clone())));
    }
    if distance == 0.0 || polygon.holes().next().is_some() {
        return Ok(None);
    }
    let shell = polygon
        .shell()
        .expect("a non-Full polygon stores its shell");
    if !shell_is_convex(shell.coords()) {
        return Ok(None);
    }
    if distance > 0.0 {
        let Some(strict) = strict_cycle(shell.coords(), false) else {
            return Ok(None);
        };
        let Some((mut xs, mut ys)) = budget.with_reserved(1, |budget| {
            raw_offset_loop(&strict, distance, rule, tolerance, budget)
        })?
        else {
            return Ok(None);
        };
        close_xy_loop(&mut xs, &mut ys, budget)?;
        let seq = CoordSeq::from_owned_columns(xs, ys, None, None)?;
        return Ok(Some(Shape::Polygon(Polygon::new(
            Ring::try_from_closed(seq)?,
            Vec::new(),
        ))));
    }
    // Negative distance: inward offset + validity certificate.
    convex_erosion_certified(polygon, -distance, rule, tolerance, budget)
}

/// Inward raw offset of a convex hole-free shell, accepted only when simple
/// and CW. Other candidates use the selected-support construction.
fn convex_erosion_certified(
    polygon: &Polygon,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    // A CW shell puts its inward offset on the right.
    let Some(strict) = polygon
        .shell()
        .and_then(|shell| strict_cycle(shell.coords(), true))
    else {
        return Ok(None);
    };
    let Some(plan) = WalkPlan::new(&strict, true, distance, rule)? else {
        return Ok(None);
    };
    let proposal = budget.with_reserved(1, |budget| {
        super::super::walk::propose_emission(
            |sink| plan.emit_into(tolerance, sink),
            false,
            budget.proposal_capacity(0),
            true,
        )
    })?;
    let Some((columns, ())) = proposal else {
        return Ok(None);
    };
    let (xs, ys, _) = columns.into_columns();
    Ok(simple_erosion_polygon(&xs, &ys, budget)?.map(Shape::Polygon))
}

/// One eroded offset loop as a directly valid polygon.
///
/// The raw offset is a CW open walk. Reverse into a closed CCW ring in one
/// allocation (arrangement shell convention), then accept only when the
/// result is CCW and simple — inversion (was CCW open → CW after reverse)
/// and self-intersection reject to the selected-support construction.
fn simple_erosion_polygon(
    xs: &[f64],
    ys: &[f64],
    budget: &mut ExpansionBudget,
) -> Result<Option<Polygon>> {
    if xs.len() < 3 {
        return Ok(None);
    }
    // Rejected inward candidates do not spend the caller's publication credit.
    let capacity = xs.len().wrapping_add(1);
    budget.check_additional(capacity)?;
    let mut ring_xs = Vec::with_capacity(capacity);
    let mut ring_ys = Vec::with_capacity(capacity);
    // Reverse the CW offset into CCW presentation while closing.
    for (&x, &y) in xs.iter().zip(ys).rev() {
        ring_xs.push(x);
        ring_ys.push(y);
    }
    ring_xs.push(*ring_xs.first().expect("nonempty erosion loop"));
    ring_ys.push(*ring_ys.first().expect("nonempty erosion loop"));
    let ring = CoordSeq::from_owned_columns(ring_xs, ring_ys, None, None)?;
    // Original CW offset → CCW here. Inversion/degenerate was non-CW open
    // and becomes non-CCW after reverse.
    if !ring_winding(&ring).is_ccw() {
        return Ok(None);
    }
    if !line_is_simple(&ring)? {
        return Ok(None);
    }
    budget.add(capacity)?;
    Ok(Some(Polygon::new(Ring::try_from_closed(ring)?, Vec::new())))
}

// Test helpers reach the same production owners with an independent row account.
#[cfg(test)]
pub(crate) fn convex_buffer(
    polygon: &Polygon,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
) -> Option<Shape> {
    let mut budget = ExpansionBudget::new("constructive test", "tolerance");
    convex_buffer_budgeted(polygon, distance, rule, tolerance, &mut budget)
        .expect("bounded constructive test must not exhaust generated-work budget")
}

#[cfg(test)]
pub(crate) fn winding_buffer(
    polygons: &[Polygon],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
) -> Shape {
    polygon_source_buffer(polygons, distance, rule, tolerance)
}

#[cfg(test)]
pub(crate) fn winding_erosion(
    polygons: &[Polygon],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
) -> Shape {
    polygon_source_buffer(polygons, -distance, rule, tolerance)
}

#[cfg(test)]
fn polygon_source_buffer(
    polygons: &[Polygon],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
) -> Shape {
    use crate::geometry::BufferCapStyle;

    let original =
        Shape::geometry_collection(polygons.iter().cloned().map(Shape::Polygon).collect())
            .expect("original polygon members form a collection");
    let mut budget = ExpansionBudget::new("constructive test", "tolerance");
    super::super::buffer::planar::buffer(
        &original,
        distance,
        BufferCapStyle::Round,
        rule,
        tolerance,
        &mut budget,
    )
    .expect("bounded selected-support construction")
}
