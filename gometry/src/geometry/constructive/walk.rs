//! Planned native joins and budgeted offset/stroke emission.
//!
//! Plans own geometric joins; sinks share coordinate coalescing and mandatory
//! reservations. Offset receipts bind emitted spans to original carriers or
//! corners so attribute consumers need not reinterpret a rendered chord.

use std::borrow::Cow;

use crate::geometry::constructive::offset::{MiterConstruction, miter_join};
use crate::geometry::constructive::{Result, emit_arc, unit_right_normal};
use crate::geometry::segments::projection::segment_projection;
use crate::geometry::{
    BufferCapStyle, BufferJoinStyle, ExpansionBudget, Orientation, Point, ProposalCapacity,
    Segment, SegmentProjection, XY, orientation, segment_cross_point, segments_intersect,
    wrap_index,
};

/// One planned join of a right-offset walk, between consecutive offset
/// edges (at the head vertex of the incoming edge).
pub(crate) enum WalkJoin {
    /// Outside turn, round rule: inscribed arc from the incoming normal's
    /// angle, sweeping counter-clockwise.
    Arc { from_angle: f64, sweep: f64 },
    /// Exact 180-degree line reversal under the round rule. The midpoint is
    /// emitted from the incoming normal directly so it coincides exactly with
    /// a perpendicular stroke that meets the reversal tip.
    ReversalArc { normal: (f64, f64) },
    /// Outside turn, miter rule within the limit: the offset carrier
    /// lines' crossing. Pure extension — never consumes an edge, so no
    /// clip parameters.
    Miter { point: XY },
    /// Outside turn, miter rule past the limit: the spike clipped flat
    /// between `entry` (on the incoming carrier) and `exit` (on the
    /// outgoing) at `limit * distance` from the vertex. This keeps the
    /// limited-miter construction continuous in the corner angle; a bevel
    /// fallback would jump discontinuously as a corner sharpens past the
    /// threshold.
    MiterCut { entry: XY, exit: XY },
    /// Inside turn whose offset edges meet within their extents: the
    /// crossing, with its parameters along the incoming (`t_in`) and
    /// outgoing (`t_out`) offset edges — the edge-consumption evidence
    /// [`WalkPlan::validate`] runs on.
    Cross {
        point: XY,
        t_in: SegmentProjection,
        t_out: SegmentProjection,
    },
    /// Fold fallback: through the original vertex — an excursion lobe the
    /// winding selection cancels where it is an inside fold. Also the
    /// demotion target for any crossing that would traverse an edge backwards.
    Excursion,
    /// Collinear vertex (and bevel outside turns): no join geometry — the
    /// offset endpoints connect directly.
    Straight,
}

impl WalkJoin {
    /// Joins whose own geometry replaces the surrounding offset endpoints
    /// (the incoming edge's end and the outgoing edge's start).
    const fn replaces_endpoints(&self) -> bool {
        matches!(
            self,
            Self::Cross { .. } | Self::Miter { .. } | Self::MiterCut { .. }
        )
    }
}

/// The outside-turn join rule of an offset walk — the style axis of the
/// engine. Inside turns are style-independent; crossings and excursions are
/// resolved by the winding selection.
#[derive(Clone, Copy)]
pub(crate) enum WalkJoinRule {
    Arc,
    Bevel,
    Miter { limit: f64 },
}

impl WalkJoinRule {
    pub(crate) const fn new(join_style: BufferJoinStyle, miter_limit: f64) -> Self {
        match join_style {
            BufferJoinStyle::Round => Self::Arc,
            BufferJoinStyle::Bevel => Self::Bevel,
            BufferJoinStyle::Miter => Self::Miter { limit: miter_limit },
        }
    }
}

/// The crossing of a reflex (inside) join: where the two right-offset
/// edges around the vertex cross, with the crossing's parameters along
/// each edge. `None` when the offset edges do not meet within their
/// extents (deep folds).
pub(crate) fn reflex_cross(
    incoming: Segment,
    outgoing: Segment,
) -> crate::error::Result<Option<(XY, SegmentProjection, SegmentProjection)>> {
    if !segments_intersect(incoming, outgoing) {
        return Ok(None);
    }
    let Some(point) = segment_cross_point(incoming, outgoing)? else {
        return Ok(None);
    };
    let t_in = segment_projection(point, incoming)?;
    let t_out = segment_projection(point, outgoing)?;
    debug_assert!(t_in.is_start() || t_in.is_end() || (0.0..=1.0).contains(&t_in.fraction()));
    debug_assert!(t_out.is_start() || t_out.is_end() || (0.0..=1.0).contains(&t_out.fraction()));
    Ok(Some((point, t_in, t_out)))
}

/// For three collinear points, whether `b` lies outside the closed segment
/// between its neighbors.
pub(crate) fn middle_outside_segment_bounds(a: Point, b: Point, c: Point) -> bool {
    b.x < a.x.min(c.x) || b.x > a.x.max(c.x) || b.y < a.y.min(c.y) || b.y > a.y.max(c.y)
}

/// The outside miter join at `vertex`: the crossing of the two offset
/// carriers when it stays within `limit` offset widths of the vertex,
/// otherwise the spike clipped flat where the perpendicular to the corner
/// bisector at `limit * distance` cuts the two carriers. Near-parallel
/// carriers (no usable crossing) degrade to the direct bevel.
pub(crate) fn convex_miter(
    incoming: Segment,
    outgoing: Segment,
    vertex: Point,
    distance: f64,
    limit: f64,
) -> WalkJoin {
    match miter_join(incoming, outgoing, vertex, distance, limit) {
        MiterConstruction::WithinLimit(point) => WalkJoin::Miter { point },
        MiterConstruction::Clipped { entry, exit } => WalkJoin::MiterCut { entry, exit },
        MiterConstruction::Unusable => WalkJoin::Straight,
    }
}

/// A planned right-offset walk over `points`: per-edge unit right normals
/// plus the validated joins between consecutive edges. `joins[k]` sits at
/// the head vertex of edge `k` — cyclic walks carry one join per edge
/// (the last wraps to edge `0`), open walks one fewer. Planning the whole
/// walk before emission lets miters be demoted wherever inversion consumes
/// an entire edge — the cancellation a greedy single-pass emitter breaks.
pub(crate) struct WalkPlan<'a> {
    points: Cow<'a, [Point]>,
    normals: Vec<(f64, f64)>,
    pub(crate) joins: Vec<WalkJoin>,
    cyclic: bool,
    distance: f64,
}

#[cfg(test)]
thread_local! {
    static WALK_PLAN_CONSTRUCTIONS: std::cell::Cell<usize> = const {
        std::cell::Cell::new(0)
    };
}

#[cfg(test)]
pub(crate) fn reset_walk_plan_construction_count() {
    WALK_PLAN_CONSTRUCTIONS.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn walk_plan_construction_count() -> usize {
    WALK_PLAN_CONSTRUCTIONS.with(std::cell::Cell::get)
}

/// Destination for one planned offset-walk vertex.  The walk deliberately
/// owns the duplicate rule, so every destination — count-only preflight,
/// budgeted growth, and materialized columns — sees the identical sequence.
pub(crate) trait WalkSink {
    /// Accepted events; coordinate sinks coalesce adjacent duplicate sites.
    fn len(&self) -> usize;
    fn push(&mut self, x: f64, y: f64, source: u32) -> Result<()>;

    /// End an original offset carrier; the following joins keep corner origin.
    fn push_carrier(&mut self, x: f64, y: f64, corner: u32, _: u32) -> Result<()> {
        self.push(x, y, corner)
    }

    /// Optional arc samples leave slots for the remaining mandatory vertices.
    fn optional_capacity(&self) -> usize {
        0
    }

    fn push_optional(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.push(x, y, source)
    }

    /// A round reversal belongs to the footprint, while a requested raw side
    /// retains its straight reversal bridge. Joint sinks can retain that
    /// distinction without resampling their common ordinary joins.
    fn reversal_arc(
        &mut self,
        center: Point,
        normal: (f64, f64),
        distance: f64,
        tolerance: Option<f64>,
        source: u32,
    ) -> Result<()> {
        emit_reversal_arc(
            center, normal.0, normal.1, distance, tolerance, source, self,
        )
    }
}

/// Original construction supporting the span arriving at one emitted site.
#[derive(Clone, Copy)]
pub(crate) enum WalkSpanSource {
    /// Untrimmed offset carrier of this original walk edge.
    Carrier(u32),
    /// Join or excursion of this original walk corner.
    Corner(u32),
}

/// One genuine corner image and the preceding span's original construction.
pub(crate) struct WalkVertexSource {
    /// Original walk corner whose genuine image produced this site.
    pub(crate) corner: u32,
    /// Construction preceding the site, before any emitted-chord noding.
    pub(crate) incoming: WalkSpanSource,
}

/// Original construction receipts, separate from emitted chord fractions.
pub(crate) struct WalkSources {
    /// One receipt per accepted XY site, in the same column order.
    pub(crate) vertices: Vec<WalkVertexSource>,
    /// Additional genuine corner images coalesced at one output site.
    coincident: Vec<(usize, u32)>,
}

impl WalkSources {
    /// Every original corner represented by one accepted emitted site.
    pub(crate) fn corners(&self, vertex: usize) -> impl Iterator<Item = u32> + '_ {
        let start = self.coincident.partition_point(|&(site, _)| site < vertex);
        std::iter::once(
            self.vertices
                .get(vertex)
                .expect("source site belongs to the walk")
                .corner,
        )
        .chain(
            self.coincident
                .iter()
                .skip(start)
                .take_while(move |&&(site, _)| site == vertex)
                .map(|&(_, corner)| corner),
        )
    }
}

/// Materialized XY columns and optional original-construction receipts.
pub(crate) struct WalkColumns {
    xs: Vec<f64>,
    ys: Vec<f64>,
    sources: Option<WalkSources>,
}

impl WalkColumns {
    pub(crate) fn new(capacity: usize, track_sources: bool) -> Self {
        Self {
            xs: Vec::with_capacity(capacity),
            ys: Vec::with_capacity(capacity),
            sources: track_sources.then(|| WalkSources {
                vertices: Vec::with_capacity(capacity),
                coincident: Vec::new(),
            }),
        }
    }

    pub(crate) fn into_columns(self) -> (Vec<f64>, Vec<f64>, Option<WalkSources>) {
        (self.xs, self.ys, self.sources)
    }

    fn needs_push(&self, x: f64, y: f64) -> bool {
        !(self
            .xs
            .last()
            .is_some_and(|last| last.to_bits() == x.to_bits())
            && self
                .ys
                .last()
                .is_some_and(|last| last.to_bits() == y.to_bits()))
    }

    fn push_source(&mut self, x: f64, y: f64, corner: u32, incoming: WalkSpanSource) {
        if !self.needs_push(x, y) {
            let vertex = self.len().wrapping_sub(1);
            if let Some(sources) = &mut self.sources
                && sources
                    .vertices
                    .get(vertex)
                    .expect("duplicate has a preceding site")
                    .corner
                    != corner
                && sources.coincident.last() != Some(&(vertex, corner))
            {
                // Preserve the first nonzero incoming span. This duplicate is
                // another corner image, not another segment or record weight.
                sources.coincident.push((vertex, corner));
            }
            return;
        }
        self.xs.push(x);
        self.ys.push(y);
        if let Some(sources) = &mut self.sources {
            sources.vertices.push(WalkVertexSource { corner, incoming });
        }
    }
}

impl WalkSink for WalkColumns {
    fn len(&self) -> usize {
        self.xs.len()
    }

    fn push(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.push_source(x, y, source, WalkSpanSource::Corner(source));
        Ok(())
    }

    fn push_carrier(&mut self, x: f64, y: f64, corner: u32, edge: u32) -> Result<()> {
        self.push_source(x, y, corner, WalkSpanSource::Carrier(edge));
        Ok(())
    }
}

/// Count-only companion to [`WalkColumns`].  It retains only the previous
/// vertex because duplicate suppression is part of the emitted-work count.
struct WalkCount {
    len: usize,
    previous: Option<(u64, u64)>,
    all_finite: bool,
}

impl WalkCount {
    const fn new() -> Self {
        Self {
            len: 0,
            previous: None,
            all_finite: true,
        }
    }

    const fn all_finite(&self) -> bool {
        self.all_finite
    }
}

impl WalkSink for WalkCount {
    fn len(&self) -> usize {
        self.len
    }

    fn push(&mut self, x: f64, y: f64, _: u32) -> Result<()> {
        let point = (x.to_bits(), y.to_bits());
        if self.previous == Some(point) {
            return Ok(());
        }
        self.previous = Some(point);
        let next = self.len.wrapping_add(1);
        self.len = next;
        self.all_finite &= x.is_finite() && y.is_finite();
        Ok(())
    }
}

/// Count a pending proposal inside its borrowed observation-capacity view.
struct BoundedWalkCount<'budget> {
    count: WalkCount,
    capacity: ProposalCapacity<'budget>,
}

impl WalkSink for BoundedWalkCount<'_> {
    fn len(&self) -> usize {
        self.count.len()
    }

    fn push(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.count.push(x, y, source)?;
        self.capacity.check_additional(self.count.len())
    }

    fn optional_capacity(&self) -> usize {
        self.capacity.remaining().saturating_sub(self.count.len())
    }
}

/// Count mandatory emission events independently of optional arc subdivision.
///
/// Duplicates still reserve one event: an intervening optional sample can make
/// two identical mandatory records nonadjacent. This is a holdback, not spend
/// or a precondition that rejects an otherwise affordable deduplicated walk.
#[derive(Default)]
struct MandatoryWalk {
    events: usize,
}

impl WalkSink for MandatoryWalk {
    fn len(&self) -> usize {
        self.events
    }

    fn push(&mut self, _: f64, _: f64, _: u32) -> Result<()> {
        self.events = self.events.wrapping_add(1);
        Ok(())
    }
}

/// Reserve later mandatory events while one deterministic emitter runs.
struct ReservedWalk<'sink> {
    sink: &'sink mut dyn WalkSink,
    limit: usize,
    mandatory: usize,
}

impl WalkSink for ReservedWalk<'_> {
    fn len(&self) -> usize {
        self.sink.len()
    }

    fn push(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.mandatory = self.mandatory.saturating_sub(1);
        self.sink.push(x, y, source)
    }

    fn push_carrier(&mut self, x: f64, y: f64, corner: u32, edge: u32) -> Result<()> {
        self.mandatory = self.mandatory.saturating_sub(1);
        self.sink.push_carrier(x, y, corner, edge)
    }

    fn optional_capacity(&self) -> usize {
        self.limit
            .saturating_sub(self.len())
            .saturating_sub(self.mandatory)
    }

    fn push_optional(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.sink.push_optional(x, y, source)
    }
}

/// Materialize one complete walk, reserving later mandatory vertices before
/// optional arc refinement. Both passes use the same original capacity and
/// event reservation, so exact output allocation cannot change the sampling.
pub(crate) fn materialize_emission<T>(
    emit: impl FnMut(&mut dyn WalkSink) -> Result<T>,
    track_sources: bool,
    budget: &mut ExpansionBudget,
    reject_nonfinite: bool,
) -> Result<Option<(WalkColumns, T)>> {
    let output = propose_emission(
        emit,
        track_sources,
        budget.proposal_capacity(0),
        reject_nonfinite,
    )?;
    if let Some((columns, _)) = &output {
        budget.add(columns.len())?;
    }
    Ok(output)
}

/// Prepare a complete source-labelled candidate without spending publication.
/// Its count fits the borrowed observation capacity, including row holdbacks.
pub(in crate::geometry::constructive) fn propose_emission<T>(
    mut emit: impl FnMut(&mut dyn WalkSink) -> Result<T>,
    track_sources: bool,
    capacity: ProposalCapacity<'_>,
    reject_nonfinite: bool,
) -> Result<Option<(WalkColumns, T)>> {
    let mut mandatory = MandatoryWalk::default();
    emit(&mut mandatory)?;
    let limit = capacity.remaining();
    let count_len = {
        let mut count = BoundedWalkCount {
            count: WalkCount::new(),
            capacity,
        };
        emit(&mut ReservedWalk {
            sink: &mut count,
            limit,
            mandatory: mandatory.events,
        })?;
        if !count.count.all_finite() {
            if reject_nonfinite {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "buffer calculation produced non-finite coordinates",
                ));
            }
            return Ok(None);
        }
        count.len()
    };
    let mut columns = WalkColumns::new(count_len, track_sources);
    let value = emit(&mut ReservedWalk {
        sink: &mut columns,
        limit,
        mandatory: mandatory.events,
    })?;
    debug_assert_eq!(columns.len(), count_len);
    Ok(Some((columns, value)))
}

/// Count the sole walk emitter, admit that exact count, then materialize it
/// with an exact final allocation.  The preflight and output are deliberately
/// the same [`WalkPlan::emit_into`] traversal, so arc, crossing, cap, and
/// duplicate rules cannot drift into a second estimate.
pub(crate) fn materialize_walk(
    plan: &WalkPlan<'_>,
    tolerance: Option<f64>,
    track_sources: bool,
    budget: &mut ExpansionBudget,
    reject_nonfinite: bool,
) -> Result<Option<WalkColumns>> {
    materialize_emission(
        |sink| plan.emit_into(tolerance, sink),
        track_sources,
        budget,
        reject_nonfinite,
    )
    .map(|output| output.map(|(columns, ())| columns))
}

/// Prepare an offset candidate whose accepted visible result is charged later.
pub(in crate::geometry::constructive) fn propose_walk(
    plan: &WalkPlan<'_>,
    tolerance: Option<f64>,
    capacity: ProposalCapacity<'_>,
) -> Result<Option<WalkColumns>> {
    propose_emission(
        |sink| plan.emit_into(tolerance, sink),
        true,
        capacity,
        false,
    )
    .map(|output| output.map(|(columns, ())| columns))
}

/// Count a complete emitter with optional interiors disabled.
pub(in crate::geometry::constructive) fn minimum_emission<T>(
    emit: impl FnOnce(&mut dyn WalkSink) -> Result<T>,
) -> Result<usize> {
    let mut count = WalkCount::new();
    emit(&mut count)?;
    Ok(count.len())
}

/// Close a materialized XY loop at the only point where the duplicate closing
/// coordinate is actually emitted. The walk itself deliberately stays open
/// for winding consumers; direct polygon/offset emitters must charge this
/// final coordinate before growing their result columns.
pub(crate) fn close_xy_loop(
    xs: &mut Vec<f64>,
    ys: &mut Vec<f64>,
    budget: &mut ExpansionBudget,
) -> Result<()> {
    debug_assert_eq!(xs.len(), ys.len());
    let Some((&x, &y)) = xs.first().zip(ys.first()) else {
        return Ok(());
    };
    budget.add(1)?;
    xs.reserve(1);
    ys.reserve(1);
    xs.push(x);
    ys.push(y);
    Ok(())
}

impl<'a> WalkPlan<'a> {
    /// Retain a prepared source across whole-row reservation and emission.
    ///
    /// Planning borrows during validation; the resulting normals and joins own
    /// no references into that borrow, so the source can then move into the plan.
    pub(crate) fn from_owned(
        points: Vec<Point>,
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
    ) -> Result<Option<WalkPlan<'static>>> {
        Self::owned_plan(points, cyclic, distance, rule, false)
    }

    /// Retain a buffer-side source, including its styled reversal joins.
    pub(crate) fn from_owned_stroke(
        points: Vec<Point>,
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
    ) -> Result<Option<WalkPlan<'static>>> {
        Self::owned_plan(points, cyclic, distance, rule, true)
    }

    fn owned_plan(
        points: Vec<Point>,
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
        style_reversals: bool,
    ) -> Result<Option<WalkPlan<'static>>> {
        let (normals, joins) = {
            let Some(plan) = WalkPlan::plan(&points, cyclic, distance, rule, style_reversals)?
            else {
                return Ok(None);
            };
            (plan.normals, plan.joins)
        };
        Ok(Some(WalkPlan {
            points: Cow::Owned(points),
            normals,
            joins,
            cyclic,
            distance,
        }))
    }

    /// End geometric planning while retaining its source-corner attributes.
    ///
    /// Owned plans transfer their source allocation; borrowed plans retain their
    /// original borrow. Normals and joins are released at this phase boundary.
    pub(crate) fn into_source(self) -> Cow<'a, [Point]> {
        self.points
    }

    /// Plan and validate one walk. `None` when an edge degenerates or its
    /// offset cannot be represented. A numerically ambiguous near-fold is
    /// emitted as an excursion inside this walk rather than switching to a
    /// different geometry engine.
    pub(crate) fn new(
        points: &'a [Point],
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
    ) -> crate::error::Result<Option<Self>> {
        Self::plan(points, cyclic, distance, rule, false)
    }

    /// Plan a buffer walk, where exact 180-degree reversals use the requested
    /// join style just like other interior vertices.
    #[cfg(test)]
    pub(crate) fn new_stroke(
        points: &'a [Point],
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
    ) -> crate::error::Result<Option<Self>> {
        Self::plan(points, cyclic, distance, rule, true)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "count >= 2 and edge/join bounds keep wrapped point and normal indices in range"
    )]
    fn plan(
        points: &'a [Point],
        cyclic: bool,
        distance: f64,
        rule: WalkJoinRule,
        style_reversals: bool,
    ) -> crate::error::Result<Option<Self>> {
        let count = points.len();
        if count < 2 {
            return Ok(None);
        }
        let edges = if cyclic { count } else { count.wrapping_sub(1) };
        let mut normals = Vec::with_capacity(edges);
        for edge in 0..edges {
            let Some(normal) = unit_right_normal(
                points[edge],
                points[wrap_index(edge.wrapping_add(1), count)],
            ) else {
                return Ok(None);
            };
            normals.push(normal);
        }
        let offset_edge = |from: Point, to: Point, (nx, ny): (f64, f64)| Segment {
            start: Point::new_raw_xy(from.x + distance * nx, from.y + distance * ny).into(),
            end: Point::new_raw_xy(to.x + distance * nx, to.y + distance * ny).into(),
        };
        let join_count = if cyclic { edges } else { edges.wrapping_sub(1) };
        let mut joins = Vec::with_capacity(join_count);
        for join in 0..join_count {
            let v = points[join];
            let w = points[wrap_index(join.wrapping_add(1), count)];
            let u = points[wrap_index(join.wrapping_add(2), count)];
            let planned = match orientation(v, w, u) {
                Orientation::CounterClockwise => match rule {
                    WalkJoinRule::Arc => {
                        let (nx, ny) = normals[join];
                        let (mx, my) = normals[wrap_index(join.wrapping_add(1), edges)];
                        let from_angle = ny.atan2(nx);
                        let mut sweep = my.atan2(mx) - from_angle;
                        if sweep < 0.0 {
                            sweep += std::f64::consts::TAU;
                        }
                        if sweep > std::f64::consts::PI {
                            WalkJoin::Excursion
                        } else {
                            WalkJoin::Arc { from_angle, sweep }
                        }
                    },
                    WalkJoinRule::Bevel => WalkJoin::Straight,
                    WalkJoinRule::Miter { limit } => convex_miter(
                        offset_edge(v, w, normals[join]),
                        offset_edge(w, u, normals[wrap_index(join.wrapping_add(1), edges)]),
                        w,
                        distance,
                        limit,
                    ),
                },
                Orientation::Clockwise => match reflex_cross(
                    offset_edge(v, w, normals[join]),
                    offset_edge(w, u, normals[wrap_index(join.wrapping_add(1), edges)]),
                )? {
                    Some((point, t_in, t_out)) => WalkJoin::Cross { point, t_in, t_out },
                    None => WalkJoin::Excursion,
                },
                Orientation::Collinear
                    if style_reversals && middle_outside_segment_bounds(v, w, u) =>
                {
                    match rule {
                        WalkJoinRule::Arc => WalkJoin::ReversalArc {
                            normal: normals[join],
                        },
                        WalkJoinRule::Bevel | WalkJoinRule::Miter { .. } => WalkJoin::Straight,
                    }
                },
                Orientation::Collinear => WalkJoin::Straight,
            };
            joins.push(planned);
        }
        let mut plan = Self {
            points: Cow::Borrowed(points),
            normals,
            joins,
            cyclic,
            distance,
        };
        plan.validate()?;
        #[cfg(test)]
        WALK_PLAN_CONSTRUCTIONS.with(|count| count.set(count.get().wrapping_add(1)));
        Ok(Some(plan))
    }

    pub(crate) fn last_normal(&self) -> (f64, f64) {
        self.normals
            .last()
            .copied()
            .expect("a walk plan has at least one edge")
    }

    pub(crate) fn source_len(&self) -> usize {
        self.points.len()
    }

    /// Literal endpoint at the start of this planned source traversal.
    pub(crate) fn first_point(&self) -> Point {
        *self.points.first().expect("a walk has source endpoints")
    }

    /// Literal endpoint at the end of this planned source traversal.
    pub(crate) fn last_point(&self) -> Point {
        *self.points.last().expect("a walk has source endpoints")
    }

    /// Native construction radius shared by every edge of this walk.
    pub(crate) const fn distance(&self) -> f64 {
        self.distance
    }

    /// The admitted source traversal, before any displacement or tessellation.
    pub(crate) fn source_points(&self) -> &[Point] {
        &self.points
    }

    /// Demote any inside crossing clipping an edge to a BACKWARDS
    /// traversal — entry parameter (the previous join's `t_out`) strictly
    /// past the exit (its own join's `t_in`), the signature of an edge
    /// consumed by inversion. The through-vertex excursion is the
    /// always-correct fallback: its lobe cancels in the winding
    /// selection. Outside joins only EXTEND edges (their crossings sit
    /// past the endpoints), so they are never demotion candidates.
    ///
    /// [`reflex_cross`] obtains both parameters from an exact segment contact
    /// and a clamped segment projection, so every `Cross` parameter is in
    /// `[0, 1]`. Demoting a crossing replaces an edge's entry or exit with
    /// the corresponding endpoint, which can only widen that edge's usable
    /// parameter interval. Therefore an already-scanned edge cannot become
    /// backwards later, and one source-ordered scan is the complete fixpoint.
    /// Equal entry and exit retain a genuine collapsed contact. A missing
    /// crossing leaves the corresponding source endpoint, so one crossing
    /// alone cannot reverse its edge.
    fn validate(&mut self) -> crate::error::Result<()> {
        let joins = self.joins.len();
        if joins == 0 {
            return Ok(());
        }
        let edges = self.normals.len();
        for edge in 0..edges {
            let entry_join = if edge == 0 {
                self.cyclic.then(|| joins.wrapping_sub(1))
            } else {
                Some(edge.wrapping_sub(1))
            };
            let exit_join = (edge < joins).then_some(edge);
            let entry = entry_join.and_then(|join| {
                match self
                    .joins
                    .get(join)
                    .expect("walk entry join belongs to the validated plan")
                {
                    WalkJoin::Cross { t_out, .. } => Some(t_out),
                    WalkJoin::Arc { .. }
                    | WalkJoin::ReversalArc { .. }
                    | WalkJoin::Miter { .. }
                    | WalkJoin::MiterCut { .. }
                    | WalkJoin::Excursion
                    | WalkJoin::Straight => None,
                }
            });
            let exit = exit_join.and_then(|join| {
                match self
                    .joins
                    .get(join)
                    .expect("walk exit join belongs to the validated plan")
                {
                    WalkJoin::Cross { t_in, .. } => Some(t_in),
                    WalkJoin::Arc { .. }
                    | WalkJoin::ReversalArc { .. }
                    | WalkJoin::Miter { .. }
                    | WalkJoin::MiterCut { .. }
                    | WalkJoin::Excursion
                    | WalkJoin::Straight => None,
                }
            });
            let backwards = if let (Some(entry), Some(exit)) = (entry, exit) {
                entry.cmp_along(exit)?.is_gt()
            } else {
                false
            };
            if backwards {
                for join in [entry_join, exit_join].into_iter().flatten() {
                    if matches!(
                        self.joins
                            .get(join)
                            .expect("walk endpoint join belongs to the validated plan"),
                        WalkJoin::Cross { .. }
                    ) {
                        *self
                            .joins
                            .get_mut(join)
                            .expect("walk endpoint join belongs to the validated plan") =
                            WalkJoin::Excursion;
                    }
                }
            }
        }
        Ok(())
    }

    /// Count the actual lowest-fidelity sites needed by a later complete walk.
    ///
    /// Optional arc interiors are disabled, while required reversal midpoints
    /// and adjacent-site coalescing use the ordinary emitter. This reserves
    /// publication, rather than rejecting on the larger mandatory event census.
    pub(crate) fn mandatory_vertex_count(
        &self,
        tolerance: Option<f64>,
        budget: &ExpansionBudget,
    ) -> Result<usize> {
        let count = self.mandatory_observation_count(tolerance)?;
        budget.check_additional(count)?;
        Ok(count)
    }

    /// Count mandatory input-proportional observations without publication admission.
    pub(in crate::geometry::constructive) fn mandatory_observation_count(
        &self,
        tolerance: Option<f64>,
    ) -> Result<usize> {
        minimum_emission(|sink| self.emit_into(tolerance, sink))
    }

    /// Append the walk's offset points: per-edge offsets stitched by the
    /// planned joins. Crossings and miters replace BOTH the incoming
    /// edge's end and the outgoing edge's start; on cyclic walks a wrap
    /// join of that kind simply suppresses the first edge's start point
    /// (rotation of a closed loop is free). Cyclic output is the open
    /// column form — the consumer closes the loop.
    /// Emit into one materialized or count-only sink.  There is deliberately
    /// one branch sequence for dry-run planning and realized output: keeping
    /// two similar emitters was the source of the former undercount.
    pub(crate) fn emit_into<S: WalkSink + ?Sized>(
        &self,
        tolerance: Option<f64>,
        sink: &mut S,
    ) -> Result<()> {
        let count = self.points.len();
        for (edge, &(nx, ny)) in self.normals.iter().enumerate() {
            let previous = if edge == 0 {
                self.cyclic.then(|| self.joins.len().wrapping_sub(1))
            } else {
                Some(edge.wrapping_sub(1))
            };
            if !previous.is_some_and(|join| {
                self.joins
                    .get(join)
                    .expect("walk predecessor join belongs to the plan")
                    .replaces_endpoints()
            }) {
                let v = *self
                    .points
                    .get(edge)
                    .expect("walk edge belongs to the source vertices");
                sink.push(
                    v.x + self.distance * nx,
                    v.y + self.distance * ny,
                    edge as u32,
                )?;
            }
            let source_index = wrap_index(edge.wrapping_add(1), count);
            let source = source_index as u32;
            let w = *self
                .points
                .get(source_index)
                .expect("walk destination belongs to the source vertices");
            match self.joins.get(edge) {
                Some(WalkJoin::Cross { point, .. } | WalkJoin::Miter { point }) => {
                    sink.push_carrier(point.x, point.y, source, edge as u32)?;
                },
                Some(WalkJoin::MiterCut { entry, exit }) => {
                    sink.push_carrier(entry.x, entry.y, source, edge as u32)?;
                    sink.push(exit.x, exit.y, source)?;
                },
                Some(WalkJoin::Arc { from_angle, sweep }) => {
                    sink.push_carrier(
                        w.x + self.distance * nx,
                        w.y + self.distance * ny,
                        source,
                        edge as u32,
                    )?;
                    emit_arc(
                        w,
                        *from_angle,
                        *sweep,
                        self.distance,
                        tolerance,
                        source,
                        sink,
                    )?;
                },
                Some(WalkJoin::ReversalArc {
                    normal: (normal_x, normal_y),
                }) => {
                    sink.push_carrier(
                        w.x + self.distance * nx,
                        w.y + self.distance * ny,
                        source,
                        edge as u32,
                    )?;
                    sink.reversal_arc(w, (*normal_x, *normal_y), self.distance, tolerance, source)?;
                },
                Some(WalkJoin::Excursion) => {
                    sink.push_carrier(
                        w.x + self.distance * nx,
                        w.y + self.distance * ny,
                        source,
                        edge as u32,
                    )?;
                    sink.push(w.x, w.y, source)?;
                },
                Some(WalkJoin::Straight) | None => {
                    sink.push_carrier(
                        w.x + self.distance * nx,
                        w.y + self.distance * ny,
                        source,
                        edge as u32,
                    )?;
                },
            }
        }
        Ok(())
    }
}

fn emit_reversal_arc<S: WalkSink + ?Sized>(
    center: Point,
    nx: f64,
    ny: f64,
    distance: f64,
    tolerance: Option<f64>,
    source: u32,
    sink: &mut S,
) -> crate::error::Result<()> {
    let from = ny.atan2(nx);
    emit_arc(
        center,
        from,
        std::f64::consts::FRAC_PI_2,
        distance,
        tolerance,
        source,
        sink,
    )?;
    sink.push(center.x - distance * ny, center.y + distance * nx, source)?;
    emit_arc(
        center,
        from + std::f64::consts::FRAC_PI_2,
        std::f64::consts::FRAC_PI_2,
        distance,
        tolerance,
        source,
        sink,
    )?;
    Ok(())
}

/// Emit one cap at `tip` continuing from offset normal `(nx, ny)` (the
/// arriving side's normal at the tip): round sweeps pi; flat connects
/// directly (no points — the sides' endpoints already join); square adds
/// the two extended corners.
pub(crate) fn emit_cap<S: WalkSink + ?Sized>(
    tip: Point,
    nx: f64,
    ny: f64,
    distance: f64,
    cap_style: BufferCapStyle,
    tolerance: Option<f64>,
    source: u32,
    sink: &mut S,
) -> Result<()> {
    match cap_style {
        BufferCapStyle::Round => {
            emit_arc(
                tip,
                ny.atan2(nx),
                std::f64::consts::PI,
                distance,
                tolerance,
                source,
                sink,
            )?;
        },
        BufferCapStyle::Flat => {},
        BufferCapStyle::Square => {
            // The tip extends along the walk direction, the right-side
            // normal rotated +90 degrees: t = (-ny, nx).
            let (tx, ty) = (-ny, nx);
            sink.push(
                tip.x + distance * (nx + tx),
                tip.y + distance * (ny + ty),
                source,
            )?;
            sink.push(
                tip.x + distance * (-nx + tx),
                tip.y + distance * (-ny + ty),
                source,
            )?;
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::GENERATED_ITEM_LIMIT;

    #[test]
    fn loop_closure_charges_before_appending_the_public_coordinate() {
        let mut budget = ExpansionBudget::new("test", "count");
        budget.add(GENERATED_ITEM_LIMIT).unwrap();
        let mut xs = vec![1.0];
        let mut ys = vec![2.0];

        assert!(close_xy_loop(&mut xs, &mut ys, &mut budget).is_err());
        assert_eq!((xs.len(), ys.len()), (1, 1));
    }

    #[test]
    fn walk_count_is_admitted_before_materializing_the_arc() {
        let points = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(1.0, 0.0),
            Point::new_raw_xy(1.0, 1.0),
        ];
        let plan = WalkPlan::new(&points, false, 1.0, WalkJoinRule::Arc)
            .unwrap()
            .unwrap();
        let mut budget = ExpansionBudget::new("test", "count");
        budget.add(GENERATED_ITEM_LIMIT).unwrap();

        assert!(materialize_walk(&plan, Some(0.1), false, &mut budget, false).is_err());
    }
}

#[cfg(test)]
#[path = "walk/tests.rs"]
mod constructive_operation_tests;
