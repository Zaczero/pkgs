//! Retained-vertex simplification and model-native topology guards.
//!
//! Douglas-Peucker and Visvalingam-Whyatt share stored-ring publication, carrying
//! geographic sides through ring removal.
//! Normal-sphere edits reconnect canonical endpoint images while retaining
//! complete original curved windows for their distance-error decisions.

mod area;
mod normal;
mod normal_guard;
mod rdp;

pub(crate) use area::vw_keep_physical;
pub(in crate::geometry) use normal::{
    deviation_area as normal_simplification_area, shortcut as normal_simplification_shortcut,
};
pub(in crate::geometry) use normal_guard::{
    NormalShortcutGuard, arc_envelope as normal_source_envelope,
    compare_on_arc as normal_source_ray_order, on_arc as normal_source_contains_ray,
};

use crate::NonNegative;
use crate::error::Result;
use crate::geographic::{ChartSpanGuard, PeriodicAxis};
use crate::geometry::constructive::{
    WalkJoinRule, WalkPlan, materialize_walk, vw_keep, vw_keep_scaled,
};
use crate::geometry::coverage::{original_span_window, original_window_priority};
use crate::geometry::types::{PolygonRegion, SurfaceRing};
use crate::geometry::{
    CoordSeq, Coordinates as _, ExpansionBudget, GeometryKind, LineSeq, MultiLineString,
    MultiMember, MultiPolygon, Orientation, Point, PointKey, Polygon, Ring, Segment, Shape,
    ShapeCountQuery, SimplifyMethod, TopologyGuard, XY, dedup_consecutive_points, line_segments,
    open_point_cycle_winding, orientation, point_segment_exact_distance_key, same_point,
    same_topological_coordinate, simplified_polygon_delta_is_simple, simplify_chain_guarded,
    triangle_area, vw_area_tolerance,
};

pub(crate) trait RdpEdgeSpanGuard: Copy {
    fn span_guard<'a>(&self, xs: &'a [f64]) -> Option<ChartSpanGuard<'a>>;
}

#[derive(Clone, Copy)]
pub(crate) struct PlanarRdpGuard;

impl RdpEdgeSpanGuard for PlanarRdpGuard {
    fn span_guard<'a>(&self, _xs: &'a [f64]) -> Option<ChartSpanGuard<'a>> {
        None
    }
}

#[derive(Clone, Copy)]
pub(crate) struct GeographicRdpGuard<'a>(pub(crate) &'a PeriodicAxis);

impl RdpEdgeSpanGuard for GeographicRdpGuard<'_> {
    fn span_guard<'a>(&self, xs: &'a [f64]) -> Option<ChartSpanGuard<'a>> {
        Some(ChartSpanGuard::new(xs, *self.0))
    }
}

/// The Douglas-Peucker keep mask over raw columns: `keep` and `stack` are
/// cleared and refilled (reusable across packed-array rows); `Ok(Some(kept_count))`
/// unless the chain is too short to simplify. The packed-array lane appends
/// kept vertices straight into new CSR columns from this mask. `stack` must
/// stay batch-local — never a receiver cache or lock (free-threading).
#[cfg(test)]
fn rdp_keep(
    xs: &[f64],
    ys: &[f64],
    tolerance: f64,
    keep: &mut Vec<bool>,
    stack: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>> {
    rdp_keep_with_edge_guard(xs, ys, tolerance, PlanarRdpGuard, keep, stack)
}

const fn rdp_scan_budget(count: usize) -> usize {
    count.saturating_mul(8 * count.ilog2() as usize)
}

/// Monomorphized DP keep mask with a planar or geographic edge-span policy.
pub(crate) fn rdp_keep_with_edge_guard<G: RdpEdgeSpanGuard>(
    xs: &[f64],
    ys: &[f64],
    tolerance: f64,
    edge_guard: G,
    keep: &mut Vec<bool>,
    stack: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>> {
    let count = xs.len();
    if count <= 2 {
        return Ok(None);
    }
    if !tolerance.is_finite() {
        return rdp_keep_with_query(xs, edge_guard, keep, stack, |_, _| Ok(None));
    }
    if count > 1024 {
        let mut index: Option<rdp::Index<'_>> = None;
        let mut scanned = 0_usize;
        // Balanced partitions fit this scan budget. An unbalanced chain builds
        // the range index before repeated scans can become quadratic.
        let budget = rdp_scan_budget(count);
        rdp_keep_with_query(xs, edge_guard, keep, stack, |start, end| {
            if let Some(index) = &index {
                return index.split(start, end, tolerance);
            }
            scanned = scanned.saturating_add(end.wrapping_sub(start));
            if scanned > budget {
                let accelerated = rdp::Index::new(xs, ys)?;
                let split = accelerated.split(start, end, tolerance)?;
                index = Some(accelerated);
                Ok(split)
            } else {
                rdp::split(xs, ys, start, end, tolerance)
            }
        })
    } else {
        let tolerance_squared = tolerance * tolerance;
        rdp_keep_with_query(xs, edge_guard, keep, stack, |start, end| {
            rdp::split_inline!(xs, ys, start, end, tolerance, tolerance_squared)
        })
    }
}

fn rdp_keep_scaled(
    xs: &[f64],
    ys: &[f64],
    tolerance: f64,
    scale: f64,
    keep: &mut Vec<bool>,
    stack: &mut Vec<(usize, usize)>,
) -> Result<Option<usize>> {
    let count = xs.len();
    if count <= 2 {
        return Ok(None);
    }
    let mut index: Option<rdp::Index<'_>> = None;
    let mut scanned = 0_usize;
    let budget = rdp_scan_budget(count);
    rdp_keep_with_query(xs, PlanarRdpGuard, keep, stack, |start, end| {
        if let Some(index) = &index {
            return index.split_scaled(start, end, tolerance, scale);
        }
        scanned = scanned.saturating_add(end.wrapping_sub(start));
        if count > 1024 && scanned > budget {
            let accelerated = rdp::Index::new(xs, ys)?;
            let split = accelerated.split_scaled(start, end, tolerance, scale)?;
            index = Some(accelerated);
            Ok(split)
        } else {
            rdp::split_scaled(xs, ys, start, end, tolerance, scale)
        }
    })
}

fn rdp_keep_with_query<G: RdpEdgeSpanGuard>(
    xs: &[f64],
    edge_guard: G,
    keep: &mut Vec<bool>,
    stack: &mut Vec<(usize, usize)>,
    mut query: impl FnMut(usize, usize) -> Result<Option<usize>>,
) -> Result<Option<usize>> {
    let count = xs.len();
    keep.clear();
    keep.reserve(count);
    keep.resize(count, false);
    *keep
        .first_mut()
        .expect("Douglas-Peucker input has two endpoints") = true;
    *keep
        .last_mut()
        .expect("Douglas-Peucker input has two endpoints") = true;
    let mut kept = 2_usize;
    stack.clear();
    let (mut start, mut end) = (0_usize, count.wrapping_sub(1));
    let span_guard = edge_guard.span_guard(xs);
    loop {
        let split = if span_guard
            .as_ref()
            .is_some_and(|guard| guard.rejects_span(start, end))
        {
            Some(start.wrapping_add(end.wrapping_sub(start) / 2))
        } else {
            query(start, end)?
        };
        if let Some(farthest) = split {
            *keep
                .get_mut(farthest)
                .expect("Douglas-Peucker split belongs to its source range") = true;
            kept = kept.wrapping_add(1);
            if farthest.wrapping_sub(start) >= 2 {
                if end.wrapping_sub(farthest) >= 2 {
                    stack.push((start, farthest));
                    start = farthest;
                } else {
                    end = farthest;
                }
                continue;
            }
            if end.wrapping_sub(farthest) >= 2 {
                start = farthest;
                continue;
            }
        }
        let Some(next) = stack.pop() else {
            break;
        };
        (start, end) = next;
    }
    Ok(Some(kept))
}

#[cfg(test)]
#[test]
fn near_tolerance_chain_does_not_split() {
    let xs = [
        0.0,
        134_217_728.0,
        134_217_732.0,
        134_217_736.0,
        268_435_457.0,
    ];
    let ys = [
        0.0,
        134_217_729.0,
        134_217_733.0,
        134_217_737.0,
        268_435_457.0,
    ];
    // Each interior point is one unit above y=x and projects inside the chord.
    // Its cross product is 268_435_457, while the chord length is that value
    // times sqrt(2), so the segment distance is 1 / sqrt(2), below tolerance.
    assert_eq!(rdp::split(&xs, &ys, 0, 4, 0.707_106_79).unwrap(), None);
}

#[cfg(test)]
#[test]
fn equal_height_sites_choose_the_first_source_position() {
    let xs: [f64; 32] = std::array::from_fn(|index| index as f64);
    let ys: [f64; 32] =
        std::array::from_fn(|index| if index == 2 || index == 9 { 1.0 } else { 0.0 });
    // Equal maxima at positions 2 and 9 are one unit above the horizontal chord.
    assert_eq!(rdp::split(&xs, &ys, 0, 31, 0.5).unwrap(), Some(2));
}

/// Clean strictly-turning vertex cycle of a ring: closing duplicate,
/// repeated vertices, and collinear vertices stripped (they contribute
/// nothing to the offset and would emit zero-sweep duplicate joins);
/// oriented CCW (`clockwise = false`, shells) or CW (holes), so the ring
/// interior side is consistent for the offset walk. `None` below 3 strict
/// vertices.
pub(crate) fn strict_cycle(coords: &CoordSeq, clockwise: bool) -> Option<Vec<Point>> {
    let mut ring = Vec::with_capacity(coords.len());
    ring.extend(coords.iter_coords());
    dedup_consecutive_points(&mut ring);
    if ring
        .first()
        .zip(ring.last())
        .is_some_and(|(first, last)| same_point(*first, *last))
    {
        ring.pop();
    }
    if ring.len() < 3 {
        return None;
    }
    if open_point_cycle_winding(&ring).reverse_for_clockwise(clockwise) {
        ring.reverse();
    }
    let mut strict = Vec::with_capacity(ring.len());
    for (index, &vertex) in ring.iter().enumerate() {
        let previous = *ring
            .get(index.wrapping_sub(1))
            .or_else(|| ring.last())
            .expect("a strict cycle has a previous vertex");
        let next = *ring
            .get(index.wrapping_add(1))
            .or_else(|| ring.first())
            .expect("a strict cycle has a next vertex");
        if orientation(previous, vertex, next) != Orientation::Collinear {
            strict.push(vertex);
        }
    }
    (strict.len() >= 3).then_some(strict)
}

/// Raw offset loop of a strictly-turning cycle walked with the interior on
/// the LEFT: each edge offsets to the right (outward) by `distance`; convex
/// (counter-clockwise) turns join with a positionally refined inscribed arc,
/// reflex turns with a clipped miter where the offset
/// edges still meet, otherwise THROUGH the original vertex (the standard
/// raw-offset excursion — the winding arrangement cancels it). Open column
/// form; the caller closes.
pub(crate) fn raw_offset_loop(
    strict: &[Point],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<(Vec<f64>, Vec<f64>)>> {
    let Some(plan) = WalkPlan::new(strict, true, distance, rule)? else {
        return Ok(None);
    };
    // Capacity: two offset points per edge, up to one reflex insert per
    // vertex. Optional arcs reserve the remaining mandatory walk events.
    let Some(columns) = materialize_walk(&plan, tolerance, false, budget, true)? else {
        return Ok(None);
    };
    let (xs, ys, _) = columns.into_columns();
    Ok(Some((xs, ys)))
}

/// Whether `coords` contains at least three XY-distinct vertices under
/// [`PointKey`] equality (±0.0 unified, NaN by payload bits).
fn has_three_distinct_xy(coords: &CoordSeq) -> bool {
    let mut first = None;
    let mut second = None;
    for (&x, &y) in coords.xs().iter().zip(coords.ys()) {
        let key = PointKey::new(XY::new(x, y));
        match (first, second) {
            (None, _) => first = Some(key),
            (Some(a), None) if key != a => second = Some(key),
            (Some(a), Some(b)) if key != a && key != b => return true,
            _ => {},
        }
    }
    false
}

fn has_two_distinct_xy(coords: &CoordSeq) -> bool {
    let Some((&first_x, &first_y)) = coords.xs().first().zip(coords.ys().first()) else {
        return false;
    };
    let first = PointKey::new(XY::new(first_x, first_y));
    coords
        .xs()
        .iter()
        .zip(coords.ys())
        .skip(1)
        .any(|(&x, &y)| PointKey::new(XY::new(x, y)) != first)
}

fn coords_are_closed(coords: &CoordSeq) -> bool {
    coords
        .xs()
        .first()
        .zip(coords.ys().first())
        .zip(coords.xs().last().zip(coords.ys().last()))
        .is_some_and(|((&first_x, &first_y), (&last_x, &last_y))| {
            same_point(XY::new(first_x, first_y), XY::new(last_x, last_y))
        })
}

fn line_kept_structure(original: &LineSeq, simplified: &LineSeq) -> bool {
    let original = original.as_coords();
    let simplified = simplified.as_coords();
    if !has_two_distinct_xy(original) {
        return true;
    }
    if !has_two_distinct_xy(simplified) {
        return false;
    }
    if !coords_are_closed(original) {
        return true;
    }
    coords_are_closed(simplified)
        && (!has_three_distinct_xy(original)
            || (simplified.len() >= 4 && has_three_distinct_xy(simplified)))
}

/// Operation-local keep-count identity. `Unchanged` means every chain kept
/// every vertex, so the caller clones `self` instead of staging output.
enum RawSimplify {
    Unchanged,
    Changed(Shape),
}

impl RawSimplify {
    #[cfg(test)]
    fn into_shape(self, original: &Shape) -> Shape {
        match self {
            Self::Unchanged => original.clone(),
            Self::Changed(shape) => shape,
        }
    }
}

#[derive(Default)]
struct KeepScratch {
    keep: Vec<bool>,
    stack: Vec<(usize, usize)>,
}

/// One keep-mask pass. `None` when the kernel says the chain is too short or
/// every vertex survives — reuse the input chain, do not `select`.
fn kept_coords(
    points: &CoordSeq,
    scratch: &mut KeepScratch,
    keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
) -> Result<Option<CoordSeq>> {
    let Some(kept) = keep_mask(points.xs(), points.ys(), scratch)? else {
        return Ok(None);
    };
    if kept == points.len() {
        return Ok(None);
    }
    Ok(Some(points.select_mask(&scratch.keep, kept)))
}

enum RingKeep<T = Ring> {
    Same,
    Drop,
    New(T),
}

fn keep_ring(
    ring: &Ring,
    scratch: &mut KeepScratch,
    keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
) -> Result<RingKeep> {
    let output = kept_coords(ring.coords(), scratch, keep_mask)?;
    Ok(output.map_or(RingKeep::Same, |coords| {
        Ring::from_closed(coords).map_or(RingKeep::Drop, RingKeep::New)
    }))
}

enum PolygonKeep {
    Same,
    Empty,
    New(Polygon),
}

fn clone_ring_prefix<T: Clone>(holes: &[T], end: usize) -> Vec<T> {
    holes
        .get(..end)
        .expect("hole prefix ends within the source holes")
        .to_vec()
}

fn keep_polygon(
    polygon: &Polygon,
    scratch: &mut KeepScratch,
    keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
) -> Result<PolygonKeep> {
    match &polygon.region {
        PolygonRegion::Planar { shell, holes } => keep_polygon_boundaries(
            shell,
            holes,
            |ring| keep_ring(ring, scratch, keep_mask),
            Polygon::new,
        ),
        PolygonRegion::Surface { shell, holes } => keep_polygon_boundaries(
            shell,
            holes,
            |boundary| {
                let result = keep_ring(&boundary.ring, scratch, keep_mask)?;
                let result = match result {
                    RingKeep::Same => RingKeep::Same,
                    RingKeep::Drop => RingKeep::Drop,
                    RingKeep::New(ring) => RingKeep::New(SurfaceRing::new(ring, boundary.interior)),
                };
                Ok(result)
            },
            Polygon::surface,
        ),
        PolygonRegion::Full => Ok(PolygonKeep::Same),
    }
}

/// Simplify stored boundaries without losing their associated selected sides.
/// Unchanged prefixes stay borrowed until the first changed or removed ring.
fn keep_polygon_boundaries<T: Clone>(
    shell: &T,
    holes: &[T],
    mut keep: impl FnMut(&T) -> Result<RingKeep<T>>,
    publish: impl FnOnce(T, Vec<T>) -> Polygon,
) -> Result<PolygonKeep> {
    let shell_keep = keep(shell)?;
    let new_shell = match shell_keep {
        RingKeep::Drop => return Ok(PolygonKeep::Empty),
        RingKeep::Same => None,
        RingKeep::New(shell) => Some(shell),
    };
    let mut holes_out = new_shell.is_some().then(|| Vec::with_capacity(holes.len()));
    for (index, hole) in holes.iter().enumerate() {
        let ring_keep = keep(hole)?;
        match ring_keep {
            RingKeep::Same => {
                if let Some(holes) = holes_out.as_mut() {
                    holes.push(hole.clone());
                }
            },
            RingKeep::Drop => {
                if holes_out.is_none() {
                    holes_out = Some(clone_ring_prefix(holes, index));
                }
            },
            RingKeep::New(ring) => {
                if let Some(holes) = holes_out.as_mut() {
                    holes.push(ring);
                } else {
                    let mut output = clone_ring_prefix(holes, index);
                    output.push(ring);
                    holes_out = Some(output);
                }
            },
        }
    }
    Ok(holes_out.map_or(PolygonKeep::Same, |holes| {
        PolygonKeep::New(publish(new_shell.unwrap_or_else(|| shell.clone()), holes))
    }))
}

fn prefix_members<'a, T: Clone + 'a>(
    members: impl Iterator<Item = MultiMember<&'a T>>,
    capacity: usize,
    end: usize,
) -> Vec<MultiMember<T>> {
    let mut out = Vec::with_capacity(capacity);
    out.extend(members.take(end).map(|member| match member {
        MultiMember::Empty => MultiMember::Empty,
        MultiMember::Value(value) => MultiMember::Value(value.clone()),
    }));
    out
}

fn keep_multi_lines(
    lines: &MultiLineString,
    scratch: &mut KeepScratch,
    keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
) -> Result<RawSimplify> {
    let mut out: Option<Vec<MultiMember<LineSeq>>> = None;
    for (index, member) in lines.members_with_values().enumerate() {
        match member {
            MultiMember::Empty => {
                if let Some(members) = out.as_mut() {
                    members.push(MultiMember::Empty);
                }
            },
            MultiMember::Value(line) => match kept_coords(line, scratch, keep_mask)? {
                None => {
                    if let Some(members) = out.as_mut() {
                        members.push(MultiMember::Value(line.clone()));
                    }
                },
                Some(coords) => {
                    if let Some(members) = out.as_mut() {
                        members.push(MultiMember::Value(LineSeq::from_proven(coords)));
                    } else {
                        let mut members = prefix_members(
                            lines.members_with_values(),
                            lines.member_count(),
                            index,
                        );
                        members.push(MultiMember::Value(LineSeq::from_proven(coords)));
                        out = Some(members);
                    }
                },
            },
        }
    }
    Ok(match out {
        None => RawSimplify::Unchanged,
        Some(members) => RawSimplify::Changed(Shape::MultiLineString(MultiLineString::try_new(
            lines.axes(),
            members,
        )?)),
    })
}

fn keep_multi_polygons(
    polygons: &MultiPolygon,
    scratch: &mut KeepScratch,
    keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
) -> Result<RawSimplify> {
    let mut out: Option<Vec<MultiMember<Polygon>>> = None;
    for (index, member) in polygons.members_with_values().enumerate() {
        match member {
            MultiMember::Empty => {
                if let Some(members) = out.as_mut() {
                    members.push(MultiMember::Empty);
                }
            },
            MultiMember::Value(polygon) => {
                let keep = keep_polygon(polygon, scratch, keep_mask)?;
                match keep {
                    PolygonKeep::Same => {
                        if let Some(members) = out.as_mut() {
                            members.push(MultiMember::Value(polygon.clone()));
                        }
                    },
                    PolygonKeep::Empty => {
                        if let Some(members) = out.as_mut() {
                            members.push(MultiMember::Empty);
                        } else {
                            let mut members = prefix_members(
                                polygons.members_with_values(),
                                polygons.member_count(),
                                index,
                            );
                            members.push(MultiMember::Empty);
                            out = Some(members);
                        }
                    },
                    PolygonKeep::New(polygon) => {
                        if let Some(members) = out.as_mut() {
                            members.push(MultiMember::Value(polygon));
                        } else {
                            let mut members = prefix_members(
                                polygons.members_with_values(),
                                polygons.member_count(),
                                index,
                            );
                            members.push(MultiMember::Value(polygon));
                            out = Some(members);
                        }
                    },
                }
            },
        }
    }
    Ok(match out {
        None => RawSimplify::Unchanged,
        Some(members) => RawSimplify::Changed(Shape::MultiPolygon(MultiPolygon::try_new(
            polygons.axes(),
            members,
        )?)),
    })
}

/// Selected-unit affine triangle score, compared before rounding its square root.
pub(in crate::geometry) fn scaled_vw_score(
    a: XY,
    b: XY,
    c: XY,
    tolerance: f64,
    scale: f64,
) -> Result<Option<f64>> {
    use crate::geometry::tessellation::exact::{ExactDyadic, round_sqrt_ratio};

    let difference = |left: f64, right: f64| {
        ExactDyadic::from_f64(left).try_subtract(ExactDyadic::from_f64(right))
    };
    let dx1 = difference(b.x, a.x)?;
    let dy1 = difference(b.y, a.y)?;
    let dx2 = difference(c.x, a.x)?;
    let dy2 = difference(c.y, a.y)?;
    let cross = dx1
        .try_product(&dy2)?
        .try_subtract(dy1.try_product(&dx2)?)?
        .abs();
    let factor = ExactDyadic::from_f64(scale);
    let scaled = cross.try_product(&factor)?.try_product(&factor)?;
    let cutoff = ExactDyadic::from_f64(tolerance);
    if !scaled.cmp(&cutoff.try_product(&cutoff)?).is_lt() {
        return Ok(None);
    }
    Ok(Some(round_sqrt_ratio(&scaled, &ExactDyadic::one())?))
}

/// Admit the complete original affine window before queuing its coarsening.
fn affine_window_score(
    points: &CoordSeq,
    before: usize,
    after: usize,
    tolerance: f64,
    scale: f64,
) -> Result<Option<f64>> {
    let target = Segment {
        start: points.point_at(before).xy(),
        end: points.point_at(after).xy(),
    };
    let window = || original_span_window(before, after, points.coord_count());
    // Both chord endpoints have zero deviation. The original window is
    // half-open even across a ring closure; keep every interior source row.
    for index in window().skip(1) {
        if !point_segment_exact_distance_key(points.point_at(index).xy(), target)
            .within_scaled_distance(tolerance, scale)?
        {
            return Ok(None);
        }
    }
    Ok(Some(original_window_priority(0, window().count())))
}

impl Shape {
    /// Simplify retained normal arcs with the selected measuring surface.
    ///
    /// Topology preservation covers this whole member tree. Original subpaths
    /// remain the distance-error authority after earlier vertices are removed.
    /// The caller admits geographic coordinates and the selected metric before
    /// entry; curve-free values then need no native construction.
    pub(crate) fn simplify_spherical(
        &self,
        frame: crate::geographic::GeographicFrame,
        metric: &crate::crs::GeodesicMetric,
        tolerance: f64,
        method: SimplifyMethod,
        preserve_topology: bool,
    ) -> Result<Self> {
        normal::simplify(self, frame, metric, tolerance, method, preserve_topology)
    }

    pub(crate) fn simplify_scaled(
        &self,
        tolerance: f64,
        scale: f64,
        method: SimplifyMethod,
        preserve_topology: bool,
    ) -> Result<Self> {
        let tolerance = NonNegative::try_new("tolerance", tolerance)?.get();
        if preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            return self.simplify_separated_planar_members(&|member| {
                member.simplify_scaled(tolerance, scale, method, true)
            });
        }
        let mut scratch = KeepScratch::default();
        let raw = self.simplify_raw(&mut scratch, &mut |xs, ys, scratch| match method {
            SimplifyMethod::Dp => rdp_keep_scaled(
                xs,
                ys,
                tolerance,
                scale,
                &mut scratch.keep,
                &mut scratch.stack,
            ),
            SimplifyMethod::Vw => Ok(vw_keep_scaled(xs, ys, tolerance, scale, &mut scratch.keep)),
        })?;
        let axis = crate::geographic::GeographicFrame::crs84().longitude();
        self.finish_simplify(raw, preserve_topology, || {
            self.simplify_guarded_with::<false>(axis, |points, before, index, after| match method {
                SimplifyMethod::Dp => affine_window_score(points, before, after, tolerance, scale),
                SimplifyMethod::Vw => scaled_vw_score(
                    points.point_at(before).xy(),
                    points.point_at(index).xy(),
                    points.point_at(after).xy(),
                    tolerance,
                    scale,
                ),
            })
        })
    }

    /// Douglas-Peucker simplification. With `preserve_topology` (the
    /// default), an output that raw DP made invalid (a collapsed or
    /// self-intersecting ring) or non-simple (a previously simple line now
    /// crossing itself) is recomputed by guarded greedy removal: vertices
    /// whose complete original-window deviation is within `tolerance` coarsen
    /// short windows first, but
    /// only when the shortcut neither crosses surviving linework nor sweeps
    /// another vertex — same-shape output, always topology-safe. The raw
    /// pass is the fast path; the kept-topology check is the BRANCH
    /// CONDITION for the guard, not defensive ceremony — without it every
    /// call would pay the slow guarded walk — and it runs on the REDUCED
    /// output through the indexed validity kernel, so it is cheap.
    pub fn simplify_dp(&self, tolerance: f64, preserve_topology: bool) -> Result<Self> {
        self.simplify_dp_with_edge_guard::<false>(
            tolerance,
            preserve_topology,
            crate::geographic::GeographicFrame::crs84().longitude(),
        )
    }

    pub(crate) fn simplify_dp_geographic(
        &self,
        tolerance: f64,
        preserve_topology: bool,
        frame: crate::geographic::GeographicFrame,
    ) -> Result<Self> {
        if preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            NonNegative::try_new("tolerance", tolerance)?;
            return self.simplify_separated_chart_members(frame, &|member| {
                member.simplify_dp_with_edge_guard::<true>(tolerance, true, frame.longitude())
            });
        }
        self.simplify_dp_with_edge_guard::<true>(tolerance, preserve_topology, frame.longitude())
    }

    fn simplify_dp_with_edge_guard<const CHECK_EDGE_SPAN: bool>(
        &self,
        tolerance: f64,
        preserve_topology: bool,
        axis: PeriodicAxis,
    ) -> Result<Self> {
        if !CHECK_EDGE_SPAN && preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            NonNegative::try_new("tolerance", tolerance)?;
            return self
                .simplify_separated_planar_members(&|member| member.simplify_dp(tolerance, true));
        }
        let raw = self.simplify_raw_dp_with_edge_guard::<CHECK_EDGE_SPAN>(tolerance, axis)?;
        self.finish_simplify(raw, preserve_topology, || {
            self.simplify_guarded::<CHECK_EDGE_SPAN>(tolerance, axis)
        })
    }

    /// In Planar Space a retained-vertex shortcut stays within its original
    /// member's bounds, as does its swept region. Only simplify independently
    /// where those closed bounds prove separation from every sibling. Within
    /// a separated collection the same proof applies recursively.
    fn simplify_separated_planar_members(
        &self,
        simplify: &impl Fn(&Self) -> Result<Self>,
    ) -> Result<Self> {
        self.simplify_separated_members(true, simplify)
    }

    /// For lineal and point members in one ordinary Chart bank, the entire
    /// source and shortcut trace is contained by the same closed bounds.
    /// A polygon can select the unbounded side of its trace; raw extrema do
    /// not certify its support. Retain such collections and uncertified banks.
    fn simplify_separated_chart_members(
        &self,
        frame: crate::geographic::GeographicFrame,
        simplify: &impl Fn(&Self) -> Result<Self>,
    ) -> Result<Self> {
        if !self
            .bounds()
            .is_some_and(|bounds| frame.bounds_certify_ordinary_support(bounds))
            || !chart_collection_has_only_line_and_point_support(self)
        {
            return Ok(self.clone());
        }
        self.simplify_separated_members(false, simplify)
    }

    fn simplify_separated_members(
        &self,
        exact_planar_line_exemption: bool,
        simplify: &impl Fn(&Self) -> Result<Self>,
    ) -> Result<Self> {
        use rstar::primitives::{GeomWithData, Rectangle};

        use crate::geometry::BulkRTree;

        let corners = |bounds: crate::geometry::Bounds| {
            ([bounds.minx(), bounds.miny()], [
                bounds.maxx(),
                bounds.maxy(),
            ])
        };
        let Self::GeometryCollection(members) = self else {
            return simplify(self);
        };
        let mut bounds = Vec::with_capacity(members.iter().len());
        for member in members {
            if member.has_full_polygon() {
                return Ok(self.clone());
            }
            let extent = member.bounds();
            if extent.is_none() && !member.is_empty() {
                return Ok(self.clone());
            }
            bounds.push(extent);
        }
        let index = BulkRTree::bulk_load_with_params(
            bounds
                .iter()
                .enumerate()
                .filter_map(|(ordinal, bounds)| {
                    let (lower, upper) = corners((*bounds)?);
                    Some(GeomWithData::new(
                        Rectangle::from_corners(lower, upper),
                        ordinal,
                    ))
                })
                .collect(),
        );
        let mut output = Vec::with_capacity(bounds.len());
        for (ordinal, (member, bounds)) in members.iter().zip(bounds).enumerate() {
            let Some(bounds) = bounds else {
                output.push(member.clone());
                continue;
            };
            let (lower, upper) = corners(bounds);
            let overlaps = index
                .locate_in_envelope_intersecting(rstar::AABB::from_corners(lower, upper))
                .any(|other| other.data != ordinal);
            output.push(if overlaps {
                // A monotone straight line keeps its exact closed support and
                // boundary under any endpoint-preserving vertex subset.
                if exact_planar_line_exemption
                    && let Self::LineString(line) = member
                    && planar_monotone_line(line.as_coords())
                {
                    simplify(member)?
                } else {
                    member.clone()
                }
            } else {
                member.simplify_separated_members(exact_planar_line_exemption, simplify)?
            });
        }
        Ok(Self::GeometryCollection(
            members.try_rebuild_members(output)?,
        ))
    }

    fn finish_simplify(
        &self,
        raw: RawSimplify,
        preserve_topology: bool,
        guarded: impl FnOnce() -> Result<Self>,
    ) -> Result<Self> {
        match raw {
            RawSimplify::Unchanged => {
                if preserve_topology {
                    Ok(self.clone())
                } else {
                    self.clone().dropping_collapsed_rings()
                }
            },
            RawSimplify::Changed(raw) => {
                // Without the topology guard, raw DP can collapse a polygon ring
                // below its three distinct corners (a sliver) — a degenerate
                // INVALID polygon. Drop collapsed areal rings so a vanished
                // polygon is `POLYGON EMPTY`, never an invalid 2-vertex ring.
                if !preserve_topology {
                    return raw.dropping_collapsed_rings();
                }
                // Keep-count identity already returned `Unchanged`. The validity
                // branch-check only runs when vertices actually dropped.
                if self.simplify_kept_topology(&raw)? {
                    Ok(raw)
                } else {
                    guarded()
                }
            },
        }
    }

    /// Drop areal rings that simplification collapsed below three distinct
    /// corners (they enclose no area): a vanished shell makes the polygon
    /// `POLYGON EMPTY`, a vanished hole is removed; lineal/puntal parts are
    /// untouched. Keeps `simplify`/`simplify_vw` with `preserve_topology=False`
    /// from leaking a degenerate invalid polygon.
    fn dropping_collapsed_rings(self) -> Result<Self> {
        fn clean(polygon: &Polygon) -> Result<Option<Polygon>> {
            polygon
                .map_rings_collapsing(|ring| Ok(has_three_distinct_xy(ring).then(|| ring.clone())))
        }
        Ok(match self {
            Self::Polygon(polygon) => clean(&polygon)?.map_or_else(
                || Self::typed_empty(GeometryKind::Polygon, polygon.axes()),
                Self::Polygon,
            ),
            Self::MultiPolygon(polygons) => {
                let members = polygons
                    .members_with_values()
                    .map(|member| {
                        Ok(match member {
                            crate::geometry::MultiMember::Empty => {
                                crate::geometry::MultiMember::Empty
                            },
                            crate::geometry::MultiMember::Value(polygon) => clean(polygon)?.map_or(
                                crate::geometry::MultiMember::Empty,
                                crate::geometry::MultiMember::Value,
                            ),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                if members.is_empty() {
                    Self::empty_polygon()
                } else {
                    Self::MultiPolygon(MultiPolygon::try_new(polygons.axes(), members)?)
                }
            },
            Self::GeometryCollection(parts) => Self::GeometryCollection(
                parts.try_map_owned_members(Self::dropping_collapsed_rings)?,
            ),
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::Empty(..) => self,
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        })
    }

    /// Whether raw output satisfies the per-geometry topology checks:
    /// valid polygonal input stays valid and non-collapsed; simple lineal input
    /// stays simple, and closed line strings retain a closed non-degenerate
    /// form. This check concerns the individual components. Collection-level
    /// shortcut admission separately protects relationships between siblings.
    fn simplify_kept_topology(&self, simplified: &Self) -> Result<bool> {
        match self {
            Self::Polygon(_) | Self::MultiPolygon(_) => {
                // Delta guard: vertex-subset removals can only break the
                // NEW chord edges (for the contract's valid-input
                // promise), so the chords are checked instead of
                // re-validating the whole polygon.
                Ok(simplified_polygon_delta_is_simple(self, simplified)?
                    && (self.is_empty() || !simplified.is_empty()))
            },
            Self::LineString(original) => {
                let Self::LineString(simplified_line) = simplified else {
                    return Ok(false);
                };
                if !line_kept_structure(original, simplified_line) {
                    return Ok(false);
                }
                Ok(!self.is_simple()? || simplified.is_simple()?)
            },
            Self::MultiLineString(original) => {
                let Self::MultiLineString(simplified_lines) = simplified else {
                    return Ok(false);
                };
                if original.len() != simplified_lines.len()
                    || !original
                        .as_slice()
                        .iter()
                        .zip(simplified_lines.as_slice())
                        .all(|(original, simplified)| line_kept_structure(original, simplified))
                {
                    return Ok(false);
                }
                Ok(!self.is_simple()? || simplified.is_simple()?)
            },
            Self::GeometryCollection(geometries) => {
                let Self::GeometryCollection(parts) = simplified else {
                    return Ok(false);
                };
                for (original, part) in geometries.iter().zip(parts) {
                    if !original.simplify_kept_topology(part)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            Self::Point(_) | Self::MultiPoint(_) | Self::Empty(..) => Ok(true),
            Self::Extended(extended) => Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            )),
        }
    }

    /// Guarded greedy simplification: per chain (line or ring), repeatedly
    /// coarsen short original windows whose complete chord-deviation bound is
    /// within tolerance and whose removal the live topology guard accepts.
    fn simplify_guarded<const CHECK_EDGE_SPAN: bool>(
        &self,
        tolerance: f64,
        axis: PeriodicAxis,
    ) -> Result<Self> {
        self.simplify_guarded_with::<CHECK_EDGE_SPAN>(axis, |points, before, _, after| {
            affine_window_score(points, before, after, tolerance, 1.0)
        })
    }

    /// Guarded greedy simplification over every chain with a pluggable
    /// importance criterion (chord deviation for Douglas-Peucker, triangle
    /// area for Visvalingam-Whyatt): the least important removable vertex
    /// the topology guard accepts drops first.
    fn simplify_guarded_with<const CHECK_EDGE_SPAN: bool>(
        &self,
        axis: PeriodicAxis,
        candidate: impl Fn(&CoordSeq, usize, usize, usize) -> Result<Option<f64>>,
    ) -> Result<Self> {
        let mut counts = ShapeCountQuery::default();
        let segment_count = counts.segments(self)?;
        let coordinate_count = counts.coordinates(self)?;
        drop(counts);
        let mut segments = Vec::with_capacity(segment_count);
        let Ok(()) = self.try_for_each_segment_chain(|chain| {
            segments.extend(line_segments(chain));
            Ok::<_, std::convert::Infallible>(())
        });
        let mut vertex_cloud = Vec::with_capacity(coordinate_count);
        // Original XY only: the guard indexes the source point set, never
        // simplified output. Isolated points participate in the vertex
        // probe, so the walk is every vertex, not only segment chains.
        let Ok(()) = self.try_for_each_point(|point| {
            vertex_cloud.push([point.x, point.y]);
            Ok::<_, std::convert::Infallible>(())
        });
        let mut guard = TopologyGuard::new(&segments, vertex_cloud);
        let shape = self.map_chains(&mut |points: &CoordSeq, ring: bool| {
            let xs = points.xs();
            let ys = points.ys();
            let count = xs.len();
            let span_guard = CHECK_EDGE_SPAN.then(|| ChartSpanGuard::new(xs, axis));
            let closed = count >= 2
                && xs
                    .first()
                    .zip(ys.first())
                    .zip(xs.last().zip(ys.last()))
                    .is_some_and(|((first_x, first_y), (last_x, last_y))| {
                        same_point(XY::new(*first_x, *first_y), XY::new(*last_x, *last_y))
                    });
            let xy = |index| {
                XY::new(
                    *xs.get(index)
                        .expect("guarded simplification vertex belongs to its source"),
                    *ys.get(index)
                        .expect("guarded simplification vertex belongs to its source"),
                )
            };
            let mut kept = simplify_chain_guarded(
                count,
                xy,
                closed,
                &|prev, vertex, next| {
                    if (closed && !ring && vertex == 0)
                        || span_guard
                            .as_ref()
                            .is_some_and(|guard| guard.rejects_span(prev, next))
                    {
                        Ok(None)
                    } else {
                        candidate(points, prev, vertex, next)
                    }
                },
                &mut guard,
            )?;
            if closed && !ring && kept.len() != count {
                *kept
                    .last_mut()
                    .expect("a closed line retains its endpoints") = count.wrapping_sub(1);
            }
            let output = if kept.len() == count {
                None
            } else {
                Some(points.select_rows(&kept)?)
            };
            Ok(output)
        })?;
        Ok(shape)
    }

    #[cfg(test)]
    pub fn simplify_dp_raw(&self, tolerance: f64) -> Result<Self> {
        Ok(self.simplify_raw_dp(tolerance)?.into_shape(self))
    }

    /// Visvalingam-Whyatt simplification with the same topology contract
    /// as `simplify`: raw VW is the fast path; a guarded greedy pass only
    /// kicks in when it broke validity or simplicity. `tolerance` is
    /// distance-scale — the effective-area threshold is `tolerance² / 2`,
    /// the same conversion `coverage_simplify` (and GEOS) uses — so the
    /// same value is directly comparable between `simplify`, `simplify_vw`,
    /// and `coverage_simplify`.
    pub fn simplify_vw(&self, tolerance: f64, preserve_topology: bool) -> Result<Self> {
        self.simplify_vw_with_edge_guard::<false>(
            tolerance,
            preserve_topology,
            crate::geographic::GeographicFrame::crs84().longitude(),
        )
    }

    pub(crate) fn simplify_vw_geographic(
        &self,
        tolerance: f64,
        preserve_topology: bool,
        frame: crate::geographic::GeographicFrame,
    ) -> Result<Self> {
        if preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            NonNegative::try_new("tolerance", tolerance)?;
            return self.simplify_separated_chart_members(frame, &|member| {
                member.simplify_vw_with_edge_guard::<true>(tolerance, true, frame.longitude())
            });
        }
        self.simplify_vw_with_edge_guard::<true>(tolerance, preserve_topology, frame.longitude())
    }

    fn simplify_vw_with_edge_guard<const CHECK_EDGE_SPAN: bool>(
        &self,
        tolerance: f64,
        preserve_topology: bool,
        axis: PeriodicAxis,
    ) -> Result<Self> {
        if !CHECK_EDGE_SPAN && preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            NonNegative::try_new("tolerance", tolerance)?;
            return self
                .simplify_separated_planar_members(&|member| member.simplify_vw(tolerance, true));
        }
        let raw = self.simplify_raw_vw_with_edge_guard::<CHECK_EDGE_SPAN>(tolerance, axis)?;
        self.finish_simplify(raw, preserve_topology, || {
            let area_tolerance = vw_area_tolerance(tolerance);
            self.simplify_guarded_with::<CHECK_EDGE_SPAN>(axis, |points, prev, vertex, next| {
                let area = triangle_area(
                    points.point_at(prev).xy(),
                    points.point_at(vertex).xy(),
                    points.point_at(next).xy(),
                );
                Ok((area < area_tolerance).then_some(area))
            })
        })
    }

    #[cfg(test)]
    pub fn simplify_vw_raw(&self, tolerance: f64) -> Result<Self> {
        Ok(self.simplify_raw_vw(tolerance)?.into_shape(self))
    }

    #[cfg(test)]
    fn simplify_raw_dp(&self, tolerance: f64) -> Result<RawSimplify> {
        self.simplify_raw_dp_with_edge_guard::<false>(
            tolerance,
            crate::geographic::GeographicFrame::crs84().longitude(),
        )
    }

    fn simplify_raw_dp_with_edge_guard<const CHECK_EDGE_SPAN: bool>(
        &self,
        tolerance: f64,
        axis: PeriodicAxis,
    ) -> Result<RawSimplify> {
        let tolerance = NonNegative::try_new("tolerance", tolerance)?.get();
        let mut scratch = KeepScratch::default();
        self.simplify_raw(&mut scratch, &mut |xs, ys, scratch| {
            if CHECK_EDGE_SPAN {
                rdp_keep_with_edge_guard(
                    xs,
                    ys,
                    tolerance,
                    GeographicRdpGuard(&axis),
                    &mut scratch.keep,
                    &mut scratch.stack,
                )
            } else {
                rdp_keep_with_edge_guard(
                    xs,
                    ys,
                    tolerance,
                    PlanarRdpGuard,
                    &mut scratch.keep,
                    &mut scratch.stack,
                )
            }
        })
    }

    #[cfg(test)]
    fn simplify_raw_vw(&self, tolerance: f64) -> Result<RawSimplify> {
        self.simplify_raw_vw_with_edge_guard::<false>(
            tolerance,
            crate::geographic::GeographicFrame::crs84().longitude(),
        )
    }

    fn simplify_raw_vw_with_edge_guard<const CHECK_EDGE_SPAN: bool>(
        &self,
        tolerance: f64,
        axis: PeriodicAxis,
    ) -> Result<RawSimplify> {
        let tolerance = NonNegative::try_new("tolerance", tolerance)?.get();
        let mut scratch = KeepScratch::default();
        self.simplify_raw(&mut scratch, &mut |xs, ys, scratch| {
            Ok(if CHECK_EDGE_SPAN {
                crate::geometry::vw_keep_geographic(xs, ys, tolerance, axis, &mut scratch.keep)
            } else {
                vw_keep(xs, ys, tolerance, &mut scratch.keep)
            })
        })
    }

    fn simplify_raw(
        &self,
        scratch: &mut KeepScratch,
        keep_mask: &mut impl FnMut(&[f64], &[f64], &mut KeepScratch) -> Result<Option<usize>>,
    ) -> Result<RawSimplify> {
        Ok(match self {
            Self::Point(_) | Self::MultiPoint(_) | Self::Empty(..) => RawSimplify::Unchanged,
            Self::LineString(points) => kept_coords(points, scratch, keep_mask)?
                .map_or(RawSimplify::Unchanged, |coords| {
                    RawSimplify::Changed(Self::LineString(LineSeq::from_proven(coords)))
                }),
            Self::MultiLineString(lines) => keep_multi_lines(lines, scratch, keep_mask)?,
            Self::Polygon(polygon) => match keep_polygon(polygon, scratch, keep_mask)? {
                PolygonKeep::Same => RawSimplify::Unchanged,
                PolygonKeep::Empty => {
                    RawSimplify::Changed(Self::typed_empty(GeometryKind::Polygon, polygon.axes()))
                },
                PolygonKeep::New(polygon) => RawSimplify::Changed(Self::Polygon(polygon)),
            },
            Self::MultiPolygon(polygons) => keep_multi_polygons(polygons, scratch, keep_mask)?,
            Self::GeometryCollection(geometries) => {
                let mut out: Option<Vec<Self>> = None;
                for (index, geometry) in geometries.iter().enumerate() {
                    match geometry.simplify_raw(scratch, keep_mask)? {
                        RawSimplify::Unchanged => {
                            if let Some(members) = out.as_mut() {
                                members.push(geometry.clone());
                            }
                        },
                        RawSimplify::Changed(shape) => {
                            if let Some(members) = out.as_mut() {
                                members.push(shape);
                            } else {
                                let mut members = Vec::with_capacity(geometries.len());
                                members.extend(
                                    geometries
                                        .as_slice()
                                        .get(..index)
                                        .expect("collection prefix ends at the changed member")
                                        .iter()
                                        .cloned(),
                                );
                                members.push(shape);
                                out = Some(members);
                            }
                        },
                    }
                }
                match out {
                    None => RawSimplify::Unchanged,
                    Some(members) => RawSimplify::Changed(Self::GeometryCollection(
                        geometries.try_rebuild_members(members)?,
                    )),
                }
            },
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        })
    }
}

fn chart_collection_has_only_line_and_point_support(shape: &Shape) -> bool {
    match shape {
        Shape::GeometryCollection(members) => members
            .iter()
            .all(chart_collection_has_only_line_and_point_support),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_) => true,
        Shape::Polygon(_) | Shape::MultiPolygon(_) | Shape::Empty(..) => shape.is_empty(),
        crate::geometry::Shape::Extended(_) => false,
    }
}

fn planar_monotone_line(line: &CoordSeq) -> bool {
    let (Some(&ax), Some(&bx), Some(&ay), Some(&by)) = (
        line.xs().first(),
        line.xs().last(),
        line.ys().first(),
        line.ys().last(),
    ) else {
        return false;
    };
    let start = XY::new(ax, ay);
    let end = XY::new(bx, by);
    if same_point(start, end) {
        return false;
    }
    let (axis, increasing) = if same_topological_coordinate(ax, bx) {
        (line.ys(), ay < by)
    } else {
        (line.xs(), ax < bx)
    };
    axis.array_windows::<2>()
        .all(|&[a, b]| if increasing { a <= b } else { a >= b })
        && line
            .xs()
            .iter()
            .zip(line.ys())
            .all(|(&x, &y)| orientation(start, end, XY::new(x, y)) == Orientation::Collinear)
}

#[cfg(test)]
mod collapsed_ring_distinct_tests {

    use super::has_three_distinct_xy;
    use crate::geometry::CoordSeq;

    fn columns(xs: &[f64], ys: &[f64]) -> CoordSeq {
        CoordSeq::try_from_vecs(xs.into(), ys.into(), None, None).unwrap()
    }

    #[test]
    fn three_distinct_xy_counts_zero_two_and_three() {
        assert!(!has_three_distinct_xy(&columns(&[], &[])));
        assert!(!has_three_distinct_xy(&columns(&[0.0; 4], &[0.0; 4])));
        assert!(!has_three_distinct_xy(&columns(
            &[0.0, 1.0, 0.0, 1.0, 0.0],
            &[0.0, 0.0, 0.0, 0.0, 0.0],
        )));
        assert!(has_three_distinct_xy(&columns(&[0.0, 1.0, 0.0, 0.0], &[
            0.0, 0.0, 1.0, 0.0
        ],)));
    }

    #[test]
    fn three_collinear_xy_remain_distinct() {
        assert!(has_three_distinct_xy(&columns(&[0.0, 1.0, 2.0, 0.0], &[
            0.0, 0.0, 0.0, 0.0
        ],)));
    }

    #[test]
    fn signed_zero_shares_a_point_key() {
        assert!(!has_three_distinct_xy(&columns(&[0.0, -0.0, 0.0], &[
            0.0, 0.0, -0.0
        ],)));
    }

    #[test]
    fn three_distinct_xy_scan_allocates_nothing() {
        let two = columns(&[0.0, 1.0, 0.0, 1.0, 0.0], &[0.0; 5]);
        let three = columns(&[0.0, 1.0, 0.0, 0.0], &[0.0, 0.0, 1.0, 0.0]);
        crate::test_support::assert_no_allocations(|| {
            assert!(!has_three_distinct_xy(&two));
            assert!(has_three_distinct_xy(&three));
        });
    }
}

#[cfg(test)]
mod keep_identity_tests {

    use super::{RawSimplify, SurfaceRing};
    use crate::geometry::segment_index::take_contact_visits;
    use crate::geometry::{
        CoordSeq, CoordinateAxes, Coordinates as _, GeometryKind, LineSeq, MultiLineString,
        MultiPolygon, Polygon, Ring, Shape,
    };

    fn line_xy(xs: &[f64], ys: &[f64]) -> LineSeq {
        LineSeq::from_proven(CoordSeq::try_from_vecs(xs.into(), ys.into(), None, None).unwrap())
    }

    fn closed_ring(xs: &[f64], ys: &[f64]) -> Ring {
        Ring::from_closed(CoordSeq::try_from_vecs(xs.into(), ys.into(), None, None).unwrap())
            .unwrap()
    }

    fn square() -> Shape {
        Shape::Polygon(Polygon::new(
            closed_ring(&[0.0, 4.0, 4.0, 0.0, 0.0], &[0.0, 0.0, 4.0, 4.0, 0.0]),
            Vec::new(),
        ))
    }

    #[test]
    fn vw_zero_keep_all_shares_line_columns() {
        let line = Shape::LineString(line_xy(&[0.0, 1.0, 2.0], &[0.0, 1.0, 0.0]));
        let Shape::LineString(src) = &line else {
            panic!("line fixture");
        };
        let out = line.simplify_vw(0.0, true).unwrap();
        assert_eq!(out, line);
        let Shape::LineString(got) = &out else {
            panic!("keep-all remains a line");
        };
        assert_eq!(got.xs().as_ptr(), src.xs().as_ptr());
        assert_eq!(got.ys().as_ptr(), src.ys().as_ptr());
    }

    #[test]
    fn dp_zero_drops_collinear_interior() {
        let line = Shape::LineString(line_xy(&[0.0, 1.0, 2.0], &[0.0, 0.0, 0.0]));
        let Shape::LineString(out) = line.simplify_dp(0.0, true).unwrap() else {
            panic!("collinear DP remains a line");
        };
        assert_eq!(out.xs(), &[0.0, 2.0]);
        assert_eq!(out.ys(), &[0.0, 0.0]);
    }

    #[test]
    fn dp_below_feature_keep_all_on_a_corner() {
        let line = Shape::LineString(line_xy(&[0.0, 1.0, 2.0], &[0.0, 1.0, 0.0]));
        let Shape::LineString(src) = &line else {
            panic!("line fixture");
        };
        let out = line.simplify_dp(1e-9, true).unwrap();
        let Shape::LineString(got) = &out else {
            panic!("keep-all remains a line");
        };
        assert_eq!(got.xs().as_ptr(), src.xs().as_ptr());
        assert_eq!(out, line);
    }

    #[test]
    fn dp_indexed_sawtooth_source_work_grows_below_quadratic() {
        let mut counts = Vec::new();
        for count in [128, 256] {
            let xs: Vec<_> = (0..count).map(f64::from).collect();
            let ys: Vec<_> = (0..count).map(|index| f64::from(index % 2)).collect();
            super::rdp::take_source_visits();
            let index = super::rdp::Index::new(&xs, &ys).unwrap();
            let mut keep = Vec::new();
            let mut stack = Vec::new();
            let simplified = super::rdp_keep_with_query(
                &xs,
                super::PlanarRdpGuard,
                &mut keep,
                &mut stack,
                |start, end| index.split(start, end, 0.1),
            )
            .unwrap();
            counts.push(super::rdp::take_source_visits());
            assert_eq!(simplified, Some(xs.len()));
            assert!(keep.iter().all(|kept| *kept));
        }
        assert!(
            counts[0] > 0,
            "the source-work counter observes the operation"
        );
        assert!(
            counts[1] * 10 < counts[0] * 27,
            "doubling sawtooth source visits must stay below 2.7×: {counts:?}",
        );
    }

    #[test]
    fn dp_automatic_range_index_bounds_source_work_after_scan_budget() {
        let count = 1025_usize;
        let xs: Vec<_> = (0..count).map(|index| index as f64).collect();
        let ys: Vec<_> = (0..count).map(|index| (index % 2) as f64).collect();
        let line = Shape::LineString(line_xy(&xs, &ys));
        let mut keep = Vec::new();
        let mut stack = Vec::new();
        super::rdp::take_source_visits();
        let index = super::rdp::Index::new(&xs, &ys).unwrap();
        assert_eq!(
            super::rdp_keep_with_query(
                &xs,
                super::PlanarRdpGuard,
                &mut keep,
                &mut stack,
                |start, end| index.split(start, end, 0.1),
            )
            .unwrap(),
            Some(count),
        );
        let indexed_work = super::rdp::take_source_visits();
        assert!(keep.iter().all(|kept| *kept));
        let simplified = line.simplify_dp(0.1, false).unwrap();
        let automatic_work = super::rdp::take_source_visits();
        assert_eq!(simplified, line);
        // An uncertain range repeats its approximate scan once in exact
        // resolution. Index admission precedes the first over-budget scan.
        let limit = indexed_work + 2 * super::rdp_scan_budget(count);
        assert!(
            automatic_work <= limit,
            "automatic visits {automatic_work} exceed indexed visits {indexed_work} \
             plus the bounded scan prefix ({limit})",
        );
    }

    #[test]
    fn guarded_radial_simplification_contact_work_stays_below_quadratic() {
        let source: Vec<_> = (0..32)
            .map(|index| {
                let angle = f64::from(index) * std::f64::consts::TAU / 32.0;
                let radius = 0.8 + 0.2 * (f64::from(index * 37 % 101) / 100.0);
                (radius * angle.cos(), radius * angle.sin())
            })
            .collect();
        let mut counts = Vec::new();
        // Densify one boundary so doubling rows changes neither its shape nor
        // the simplification tolerance.
        for pieces in [4, 8] {
            let mut xs = Vec::new();
            let mut ys = Vec::new();
            for (index, &(start_x, start_y)) in source.iter().enumerate() {
                let (end_x, end_y) = source[(index + 1) % source.len()];
                for piece in 0..pieces {
                    let fraction = f64::from(piece) / f64::from(pieces);
                    xs.push(start_x + (end_x - start_x) * fraction);
                    ys.push(start_y + (end_y - start_y) * fraction);
                }
            }
            xs.push(xs[0]);
            ys.push(ys[0]);
            let polygon = Shape::Polygon(Polygon::new(closed_ring(&xs, &ys), Vec::new()));
            take_contact_visits();
            let simplified = polygon.simplify_vw(0.05, true).unwrap();
            counts.push(take_contact_visits());
            assert!(!simplified.is_empty());
            assert!(simplified.is_simple().unwrap());
        }
        assert!(counts[0] > 0, "the fixture must probe chord contacts");
        assert!(
            counts[1] * 10 < counts[0] * 30,
            "doubling dense radial input must not quadruple contact probes: {counts:?}",
        );
    }

    #[test]
    fn vw_zero_preserves_nan_and_signed_zero_bits() {
        let nan = f64::NAN;
        let line = Shape::LineString(LineSeq::from_proven(
            CoordSeq::try_from_vecs(
                [-0.0, 1.0, 2.0].into(),
                [0.0, -0.0, 0.0].into(),
                Some([nan, 1.0, nan].into()),
                Some([0.0, nan, -0.0].into()),
            )
            .unwrap(),
        ));
        let out = line.simplify_vw(0.0, true).unwrap();
        assert_eq!(out, line);
        let Shape::LineString(src) = &line else {
            panic!("line fixture");
        };
        let Shape::LineString(got) = &out else {
            panic!("keep-all remains a line");
        };
        assert_eq!(got.xs().as_ptr(), src.xs().as_ptr());
        assert_eq!(got.zs().unwrap()[0].to_bits(), nan.to_bits());
        assert_eq!(got.xs()[0].to_bits(), (-0.0_f64).to_bits());
        assert_eq!(got.ms().unwrap()[2].to_bits(), (-0.0_f64).to_bits());
    }

    #[test]
    fn dp_zero_keeps_repeated_xy_with_distinct_zm() {
        let line = Shape::LineString(LineSeq::from_proven(
            CoordSeq::try_from_vecs(
                [0.0, 1.0, 0.0].into(),
                [0.0, 0.0, 0.0].into(),
                Some([1.0, 2.0, 9.0].into()),
                Some([10.0, 20.0, 90.0].into()),
            )
            .unwrap(),
        ));
        let Shape::LineString(out) = line.simplify_dp(0.0, true).unwrap() else {
            panic!("A-B-A DP remains a line");
        };
        assert_eq!(out.xs(), &[0.0, 1.0, 0.0]);
        assert_eq!(out.zs(), Some(&[1.0, 2.0, 9.0][..]));
        assert_eq!(out.ms(), Some(&[10.0, 20.0, 90.0][..]));
    }

    #[test]
    fn guarded_closed_line_preserves_both_authored_endpoint_records() {
        let input = crate::io::parse_wkt(
            "LINESTRING ZM (0 0 1 10,1 0 2 20,2 0 3 30,2 2 4 40,0 2 5 50,0 0 9 90)",
        )
        .unwrap();
        let output = input
            .simplify_guarded::<false>(0.1, crate::geographic::GeographicFrame::crs84().longitude())
            .unwrap();
        let Shape::LineString(line) = output else {
            panic!("the closed line remains lineal")
        };
        assert!(
            line.coord_count() < 6,
            "the redundant middle vertex is removed"
        );
        let first = line.point_at(0);
        let last = line.point_at(line.coord_count() - 1);
        assert_eq!((first.z(), first.m()), (Some(1.0), Some(10.0)));
        assert_eq!((last.z(), last.m()), (Some(9.0), Some(90.0)));
    }

    #[rstest::rstest]
    #[case::planar(false)]
    #[case::selected_surface(true)]
    fn middle_hole_drop_clones_unchanged_prefix_and_retains_sides(#[case] surface: bool) {
        use crate::geometry::types::SurfaceSide;

        let shell = closed_ring(&[0.0, 8.0, 8.0, 0.0, 0.0], &[0.0, 0.0, 8.0, 8.0, 0.0]);
        let keep_a = closed_ring(&[1.0, 2.0, 2.0, 1.0, 1.0], &[1.0, 1.0, 2.0, 2.0, 1.0]);
        let drop = closed_ring(&[4.0, 6.0, 5.0, 4.0], &[4.0, 4.0, 4.01, 4.0]);
        let keep_b = closed_ring(&[1.0, 2.0, 2.0, 1.0, 1.0], &[5.0, 5.0, 6.0, 6.0, 5.0]);
        let a_ptr = keep_a.xs().as_ptr();
        let b_ptr = keep_b.xs().as_ptr();
        let polygon = Shape::Polygon(if surface {
            Polygon::surface(SurfaceRing::new(shell, SurfaceSide::Right), vec![
                SurfaceRing::new(keep_a, SurfaceSide::Left),
                SurfaceRing::new(drop, SurfaceSide::Left),
                SurfaceRing::new(keep_b, SurfaceSide::Right),
            ])
        } else {
            Polygon::new(shell, vec![keep_a, drop, keep_b])
        });
        // 0.5 keeps the 1×1 holes (diagonal offset ≈ 0.707) and drops the
        // 0.01-high spike below four closed vertices.
        let Shape::Polygon(out) = polygon.simplify_dp_raw(0.5).unwrap() else {
            panic!("shell remains a polygon");
        };
        let mut holes = out.holes();
        let (Some(kept_a), Some(kept_b), None) = (holes.next(), holes.next(), holes.next()) else {
            panic!("both 1x1 holes survive the simplification");
        };
        assert_eq!(kept_a.xs().as_ptr(), a_ptr);
        assert_eq!(kept_b.xs().as_ptr(), b_ptr);
        assert_eq!(out.ring_interior(0), surface.then_some(SurfaceSide::Right));
        assert_eq!(out.ring_interior(1), surface.then_some(SurfaceSide::Left));
        assert_eq!(out.ring_interior(2), surface.then_some(SurfaceSide::Right));
    }

    #[test]
    fn guarded_dp_wraps_at_the_exact_closed_cutoff() {
        // Across closure the only interior vertex is row zero. Its projection
        // onto (0,0)..(6,8) is exactly five units away at y=1. One step down
        // puts it outside even though the distance still rounds to five.
        let score = |y, scale, tolerance| {
            let points =
                CoordSeq::try_from_vecs(vec![7.0, 6.0, 0.0, 7.0], vec![y, 8.0, 0.0, y], None, None)
                    .unwrap();
            super::affine_window_score(&points, 2, 1, tolerance, scale).unwrap()
        };
        for (scale, tolerance) in [(1.0, 5.0), (2.0, 10.0)] {
            assert_eq!(score(1.0, scale, tolerance), Some(2.0));
            assert_eq!(score(1.0_f64.next_down(), scale, tolerance), None);
        }
    }

    #[test]
    fn guarded_dp_keeps_the_error_of_previously_removed_vertices() {
        let input = Shape::LineString(line_xy(&[0.0, 1.0, 2.0, 3.0, 4.0], &[
            0.0, 1.0, 0.6, -0.2, 0.0,
        ]));
        let output = input
            .simplify_guarded::<false>(0.8, crate::geographic::GeographicFrame::crs84().longitude())
            .unwrap();
        let Shape::LineString(line) = output else {
            panic!("the guarded path stays lineal")
        };
        // The original height-one peak is outside the final local swept
        // triangle, so topology alone cannot enforce the distance contract.
        assert!(line.xs().len() > 2);
        assert!(line.xs().len() < 5);
    }

    #[test]
    fn full_simplification_retains_selection_without_coordinate_records() {
        let full = Shape::Polygon(Polygon::full());
        assert_eq!(full.simplify_dp_raw(1.0).unwrap(), full);
        assert_eq!(full.simplify_vw_raw(1.0).unwrap(), full);
        assert_eq!(full.simplify_dp(1.0, false).unwrap(), full);
        assert_eq!(full.simplify_vw(1.0, false).unwrap(), full);
        let simplified = full
            .simplify_dp_geographic(1.0, true, crate::geographic::GeographicFrame::crs84())
            .unwrap();
        assert_eq!(simplified, full);
    }

    #[test]
    fn shell_drop_is_typed_empty() {
        let sliver = Shape::Polygon(Polygon::new(
            closed_ring(&[0.0, 1.0, 0.5, 0.0], &[0.0, 0.0, 0.1, 0.0]),
            Vec::new(),
        ));
        assert_eq!(
            sliver.simplify_dp_raw(1.0).unwrap(),
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY)
        );
    }

    #[test]
    fn collapsed_keep_all_drops_only_when_topology_is_off() {
        let collapsed = Shape::Polygon(Polygon::new(
            closed_ring(&[0.0, 0.0, 0.0, 0.0], &[0.0, 0.0, 0.0, 0.0]),
            Vec::new(),
        ));
        assert_eq!(collapsed.simplify_vw(0.0, true).unwrap(), collapsed);
        assert_eq!(
            collapsed.simplify_vw(0.0, false).unwrap(),
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY)
        );
    }

    #[test]
    fn middle_multiline_member_stages_after_first_change() {
        let first = line_xy(&[0.0, 0.0], &[0.0, 1.0]);
        let middle = line_xy(&[0.0, 1.0, 2.0], &[0.0, 0.0, 0.0]);
        let last = line_xy(&[3.0, 3.0], &[0.0, 1.0]);
        let first_ptr = first.xs().as_ptr();
        let last_ptr = last.xs().as_ptr();
        let shape =
            Shape::MultiLineString(MultiLineString::from_dense(vec![first, middle, last]).unwrap());
        let Shape::MultiLineString(out) = shape.simplify_dp(0.0, true).unwrap() else {
            panic!("multilinestring remains");
        };
        assert_eq!(out.as_slice()[0].xs().as_ptr(), first_ptr);
        assert_eq!(out.as_slice()[1].xs(), &[0.0, 2.0]);
        assert_eq!(out.as_slice()[2].xs().as_ptr(), last_ptr);
    }

    #[test]
    fn empty_collection_is_unchanged() {
        let empty = Shape::geometry_collection(vec![]).unwrap();
        assert_eq!(empty.simplify_dp(1.0, true).unwrap(), empty);
        assert_eq!(empty.simplify_vw(1.0, false).unwrap(), empty);
        assert!(matches!(
            empty.simplify_raw_dp(1.0).unwrap(),
            RawSimplify::Unchanged
        ));
    }

    #[test]
    fn middle_collection_member_clones_prefix() {
        let first = Shape::LineString(line_xy(&[0.0, 0.0], &[0.0, 1.0]));
        let middle = Shape::LineString(line_xy(&[0.0, 1.0, 2.0], &[0.0, 0.0, 0.0]));
        let last = Shape::LineString(line_xy(&[3.0, 3.0], &[0.0, 1.0]));
        let Shape::LineString(first_line) = &first else {
            panic!("line fixture");
        };
        let first_ptr = first_line.xs().as_ptr();
        let collection = Shape::geometry_collection(vec![first, middle, last]).unwrap();
        let Shape::GeometryCollection(out) = collection.simplify_dp(0.0, true).unwrap() else {
            panic!("collection remains");
        };
        let Shape::LineString(got_first) = &out.as_slice()[0] else {
            panic!("first member remains a line");
        };
        assert_eq!(got_first.xs().as_ptr(), first_ptr);
        let Shape::LineString(got_middle) = &out.as_slice()[1] else {
            panic!("middle member remains a line");
        };
        assert_eq!(got_middle.xs(), &[0.0, 2.0]);
    }

    #[test]
    fn square_keep_all_is_unchanged_for_both_methods() {
        let polygon = square();
        assert!(matches!(
            polygon.simplify_raw_dp(1e-9).unwrap(),
            RawSimplify::Unchanged
        ));
        assert!(matches!(
            polygon.simplify_raw_vw(0.0).unwrap(),
            RawSimplify::Unchanged
        ));
        assert_eq!(polygon.simplify_dp(1e-9, true).unwrap(), polygon);
        assert_eq!(polygon.simplify_vw(0.0, false).unwrap(), polygon);
    }

    #[test]
    fn multipolygon_member_emptying_is_changed() {
        let kept = Polygon::new(
            closed_ring(&[0.0, 4.0, 4.0, 0.0, 0.0], &[0.0, 0.0, 4.0, 4.0, 0.0]),
            Vec::new(),
        );
        let sliver = Polygon::new(
            closed_ring(&[10.0, 11.0, 10.5, 10.0], &[0.0, 0.0, 0.1, 0.0]),
            Vec::new(),
        );
        let shape = Shape::MultiPolygon(MultiPolygon::from_dense(vec![kept, sliver]).unwrap());
        let Shape::MultiPolygon(out) = shape.simplify_dp_raw(1.0).unwrap() else {
            panic!("multipolygon remains");
        };
        assert_eq!(out.member_count(), 2);
        assert_eq!(out.as_slice().len(), 1);
    }
}

#[cfg(test)]
mod dp_zero_split_tests {

    use super::rdp_keep;
    use crate::geometry::{CoordSeq, LineSeq, Shape, XY, point_on_segment};

    fn kept_mask(xs: &[f64], ys: &[f64]) -> Vec<bool> {
        let mut keep = Vec::new();
        let mut stack = Vec::new();
        rdp_keep(xs, ys, 0.0, &mut keep, &mut stack)
            .expect("keep-mask scratch")
            .expect("chain long enough to mask");
        keep
    }

    fn line_xy(xs: &[f64], ys: &[f64]) -> Shape {
        Shape::LineString(LineSeq::from_proven(
            CoordSeq::try_from_vecs(xs.into(), ys.into(), None, None).unwrap(),
        ))
    }

    fn discarded_lie_on_surviving_chords(xs: &[f64], ys: &[f64], keep: &[bool]) {
        let kept: Vec<usize> = keep
            .iter()
            .enumerate()
            .filter_map(|(index, &kept)| kept.then_some(index))
            .collect();
        for (index, &is_kept) in keep.iter().enumerate() {
            if is_kept {
                continue;
            }
            let Some(left) = kept.iter().rev().find(|&&k| k < index).copied() else {
                panic!("dropped vertex {index} has no kept predecessor");
            };
            let Some(right) = kept.iter().find(|&&k| k > index).copied() else {
                panic!("dropped vertex {index} has no kept successor");
            };
            assert!(
                point_on_segment(
                    XY::new(xs[index], ys[index]),
                    XY::new(xs[left], ys[left]),
                    XY::new(xs[right], ys[right]),
                ),
                "dropped {index} must lie on surviving chord {left}..{right}"
            );
        }
    }

    #[test]
    fn l_bend_keeps_the_corner() {
        let xs = [0.0, 1.0, 2.0];
        let ys = [0.0, 1.0, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, true, true]);
        let Shape::LineString(out) = line_xy(&xs, &ys).simplify_dp(0.0, true).unwrap() else {
            panic!("line");
        };
        assert_eq!(out.xs(), &xs);
        assert_eq!(out.ys(), &ys);
    }

    #[test]
    fn collinear_interior_drops() {
        let xs = [0.0, 1.0, 2.0];
        let ys = [0.0, 0.0, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, false, true]);
        discarded_lie_on_surviving_chords(&xs, &ys, &keep);
    }

    #[test]
    fn backtrack_outside_endpoint_is_kept() {
        let xs = [0.0, 2.0, 1.0];
        let ys = [0.0, 0.0, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, true, true]);
    }

    #[test]
    fn farthest_nonmember_drops_avoidable_collinear() {
        let xs = [0.0, 1.0, 2.0, 2.0];
        let ys = [0.0, 0.0, 0.0, 1.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, false, true, true]);
        discarded_lie_on_surviving_chords(&xs, &ys, &keep);
        let Shape::LineString(out) = line_xy(&xs, &ys).simplify_dp(0.0, true).unwrap() else {
            panic!("line");
        };
        assert_eq!(out.xs(), &[0.0, 2.0, 2.0]);
        assert_eq!(out.ys(), &[0.0, 0.0, 1.0]);
    }

    #[test]
    fn repeated_endpoint_keeps_the_off_chord_vertex() {
        let xs = [0.0, 1.0, 0.0];
        let ys = [0.0, 1.0, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, true, true]);
    }

    #[test]
    fn signed_zero_on_axis_is_on_chord() {
        let xs = [0.0, 1.0, 2.0];
        let ys = [0.0, -0.0, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, false, true]);
        discarded_lie_on_surviving_chords(&xs, &ys, &keep);
    }

    #[test]
    fn subnormal_offset_is_a_nonmember() {
        let xs = [0.0, 0.5, 1.0];
        let ys = [0.0, f64::from_bits(1), 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, true, true]);
    }

    #[test]
    fn huge_finite_bend_is_kept() {
        let xs = [0.0, 1e100, 2e100];
        let ys = [0.0, 1e100, 0.0];
        let keep = kept_mask(&xs, &ys);
        assert_eq!(keep, [true, true, true]);
    }

    #[test]
    fn xyzm_l_bend_keeps_corner_ordinates() {
        let line = Shape::LineString(LineSeq::from_proven(
            CoordSeq::try_from_vecs(
                [0.0, 1.0, 2.0].into(),
                [0.0, 1.0, 0.0].into(),
                Some([1.0, 7.0, 3.0].into()),
                Some([10.0, 70.0, 30.0].into()),
            )
            .unwrap(),
        ));
        let Shape::LineString(out) = line.simplify_dp(0.0, true).unwrap() else {
            panic!("line");
        };
        assert_eq!(out.zs(), Some(&[1.0, 7.0, 3.0][..]));
        assert_eq!(out.ms(), Some(&[10.0, 70.0, 30.0][..]));
    }

    #[test]
    fn collection_member_uses_the_same_mask() {
        let bent = line_xy(&[0.0, 1.0, 2.0], &[0.0, 1.0, 0.0]);
        let collinear = line_xy(&[0.0, 1.0, 2.0], &[0.0, 0.0, 0.0]);
        let collection = Shape::geometry_collection(vec![bent, collinear]).unwrap();
        let Shape::GeometryCollection(out) = collection.simplify_dp(0.0, true).unwrap() else {
            panic!("collection");
        };
        let Shape::LineString(bent_out) = &out.as_slice()[0] else {
            panic!("bent member");
        };
        let Shape::LineString(col_out) = &out.as_slice()[1] else {
            panic!("collinear member");
        };
        assert_eq!(bent_out.xs(), &[0.0, 1.0, 2.0]);
        assert_eq!(col_out.xs(), &[0.0, 2.0]);
    }

    #[test]
    fn minus_zero_tolerance_matches_plus_zero() {
        let xs = [0.0, 1.0, 2.0];
        let ys = [0.0, 1.0, 0.0];
        let mut keep_pos = Vec::new();
        let mut keep_neg = Vec::new();
        let mut stack = Vec::new();
        rdp_keep(&xs, &ys, 0.0, &mut keep_pos, &mut stack)
            .unwrap()
            .unwrap();
        rdp_keep(&xs, &ys, -0.0, &mut keep_neg, &mut stack)
            .unwrap()
            .unwrap();
        assert_eq!(keep_pos, keep_neg);
        assert_eq!(keep_pos, [true, true, true]);
    }
}

#[cfg(test)]
mod guarded_borrow_tests {

    use super::RawSimplify;
    use crate::geometry::{CoordSeq, Polygon, Ring, Shape};

    fn closed_ring(xs: &[f64], ys: &[f64], zs: Option<&[f64]>, ms: Option<&[f64]>) -> Ring {
        Ring::from_closed(
            CoordSeq::try_from_vecs(
                xs.into(),
                ys.into(),
                zs.map(<[f64]>::to_vec),
                ms.map(<[f64]>::to_vec),
            )
            .unwrap(),
        )
        .unwrap()
    }

    fn sliver_xyzm() -> Shape {
        Shape::Polygon(Polygon::new(
            closed_ring(
                &[0.0, 1.0, 0.5, 0.0],
                &[0.0, 0.0, 0.1, 0.0],
                Some(&[1.0, 2.0, 3.0, 1.0]),
                Some(&[10.0, 20.0, 30.0, 10.0]),
            ),
            Vec::new(),
        ))
    }

    #[test]
    fn guarded_sliver_keep_all_reuses_source_columns() {
        let polygon = sliver_xyzm();
        assert!(matches!(
            polygon.simplify_raw_dp(1.0).unwrap(),
            RawSimplify::Changed(_)
        ));
        let Shape::Polygon(src) = &polygon else {
            panic!("sliver fixture");
        };
        let source_shell = src.shell().expect("sliver fixture has a shell");
        let src_xs = source_shell.xs().as_ptr();
        let src_zs = source_shell.zs().unwrap().as_ptr();
        let src_ms = source_shell.ms().unwrap().as_ptr();
        let Shape::Polygon(out) = polygon.simplify_dp(1.0, true).unwrap() else {
            panic!("topology-preserving sliver remains a polygon");
        };
        let shell = out.shell().expect("simplified sliver has a shell");
        assert_eq!(shell.xs().as_ptr(), src_xs);
        assert_eq!(shell.zs().unwrap().as_ptr(), src_zs);
        assert_eq!(shell.ms().unwrap().as_ptr(), src_ms);
        assert_eq!(shell.zs(), Some(&[1.0, 2.0, 3.0, 1.0][..]));
        assert_eq!(shell.ms(), Some(&[10.0, 20.0, 30.0, 10.0][..]));
    }

    #[test]
    fn guarded_select_keeps_source_index_ordinates() {
        let polygon = Shape::Polygon(Polygon::new(
            closed_ring(
                &[0.0, 10.0, 10.0, 5.0, 0.0, 0.0],
                &[0.0, 0.0, 0.01, 0.01, 0.01, 0.0],
                Some(&[1.0, 2.0, 3.0, 4.0, 5.0, 1.0]),
                Some(&[10.0, 20.0, 30.0, 40.0, 50.0, 10.0]),
            ),
            Vec::new(),
        ));
        assert!(matches!(
            polygon.simplify_raw_dp(1.0).unwrap(),
            RawSimplify::Changed(_)
        ));
        let Shape::Polygon(out) = polygon.simplify_dp(1.0, true).unwrap() else {
            panic!("topology-preserving thin ring remains a polygon");
        };
        let shell = out.shell().expect("simplified thin ring has a shell");
        let xs = shell.xs();
        let ys = shell.ys();
        let zs = shell.zs().expect("XYZM");
        let ms = shell.ms().expect("XYZM");
        assert!(
            (4..6).contains(&xs.len()),
            "guarded cyclic floor is a triangle, got {}",
            xs.len()
        );
        let original = [
            (0.0, 0.0, 1.0, 10.0),
            (10.0, 0.0, 2.0, 20.0),
            (10.0, 0.01, 3.0, 30.0),
            (5.0, 0.01, 4.0, 40.0),
            (0.0, 0.01, 5.0, 50.0),
        ];
        for index in 0..xs.len() {
            assert!(
                original.contains(&(xs[index], ys[index], zs[index], ms[index])),
                "output vertex is not an original index"
            );
        }
    }
}

#[cfg(test)]
mod keep_mask_scratch_tests {

    use super::rdp_keep;
    use crate::geometry::constructive::vw_keep;

    fn collinear_xy(count: usize) -> (Vec<f64>, Vec<f64>) {
        ((0..count).map(|index| index as f64).collect(), vec![
            0.0;
            count
        ])
    }

    #[test]
    fn rdp_keep_removes_collinear_interior_vertices() {
        let (xs, ys) = collinear_xy(8);
        let run = || {
            let mut keep = Vec::new();
            let mut stack = Vec::new();
            rdp_keep(&xs, &ys, 0.0, &mut keep, &mut stack)
        };
        let kept = run().unwrap();
        assert_eq!(kept, Some(2));
    }

    #[test]
    fn vw_keep_removes_collinear_interior_vertices() {
        let (xs, ys) = collinear_xy(8);
        let run = || {
            let mut keep = Vec::new();
            vw_keep(&xs, &ys, 1.0, &mut keep)
        };
        let kept = run();
        assert_eq!(kept, Some(2));
    }

    #[test]
    fn reused_keep_storage_handles_a_larger_chain() {
        let small = collinear_xy(8);
        let mut keep = Vec::new();
        let mut stack = Vec::new();
        rdp_keep(&small.0, &small.1, 0.0, &mut keep, &mut stack).unwrap();
        let capacity = keep.capacity();
        assert!(capacity >= 8);
        let (xs, ys) = collinear_xy(capacity + 1);
        stack.clear();
        assert_eq!(
            rdp_keep(&xs, &ys, 0.0, &mut keep, &mut stack).unwrap(),
            Some(2)
        );

        let mut keep = Vec::new();
        vw_keep(&small.0, &small.1, 1.0, &mut keep);
        let capacity = keep.capacity();
        let (xs, ys) = collinear_xy(capacity + 1);
        assert_eq!(vw_keep(&xs, &ys, 1.0, &mut keep), Some(2));
    }
}
