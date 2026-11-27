#[cfg(test)]
use super::NEAREST_WORK;
use super::{
    BvhCode, BvhNode, Facet, FacetBvh, NearestCandidate, Point, PreparedLinework, Segment,
    aabb_distance, aabb_distance_lower, aabb_distance_squared, aabb_distance_squared_lower,
    aabb_max_distance_squared, point_aabb, point_segment_distance_squared, point_segment_selection,
};

/// Expand the shared exact candidate rule in facet and streaming loops, avoiding
/// a call per segment. Ordinal mapping is deferred until a tie or a win; `?`
/// propagates exact-selection errors in the caller.
macro_rules! update_nearest_candidate {
    ($selection:expr, $probe:expr, $segment:expr, $ordinal:expr, $best:expr $(,)?) => {{
        let selection = $selection;
        let probe = $probe;
        let segment = $segment;
        let segment_ordinal = $ordinal;
        let best = &mut *($best);
        let closer = match best.as_ref() {
            None => true,
            Some(candidate) => {
                selection.precedes(probe.xy(), segment, &candidate.distance_key, || {
                    candidate
                        .segment_ordinal()
                        .is_some_and(|best| segment_ordinal() < best)
                })?
            },
        };
        if closer {
            *best = Some($crate::geometry::NearestCandidate {
                probe,
                target: $crate::geometry::NearestTarget::Segment(segment_ordinal()),
                distance_key: selection.distance_key(probe.xy(), segment),
            });
        }
        $crate::error::Result::<bool>::Ok(closer)
    }};
}
pub(crate) use update_nearest_candidate;

trait TraversalStack {
    fn clear_stack(&mut self);
    fn push_node(&mut self, value: u32);
    fn pop_node(&mut self) -> Option<u32>;
}

impl TraversalStack for Vec<u32> {
    #[inline]
    fn clear_stack(&mut self) {
        self.clear();
    }

    #[inline]
    fn push_node(&mut self, value: u32) {
        self.push(value);
    }

    #[inline]
    fn pop_node(&mut self) -> Option<u32> {
        self.pop()
    }
}

/// Fixed-capacity BVH traversal stack with heap overflow for trees deeper than 64.
struct BvhStack {
    inline: [u32; 64],
    len: usize,
    overflow: Vec<u32>,
}

impl BvhStack {
    #[inline]
    const fn new() -> Self {
        Self {
            inline: [0; 64],
            len: 0,
            overflow: Vec::new(),
        }
    }

    #[cold]
    #[inline(never)]
    fn push_overflow(&mut self, value: u32) {
        self.overflow.push(value);
    }
}

impl TraversalStack for BvhStack {
    #[inline]
    fn clear_stack(&mut self) {
        self.len = 0;
        self.overflow.clear();
    }

    #[inline]
    fn push_node(&mut self, value: u32) {
        if self.len < self.inline.len() {
            // SAFETY: `self.len < self.inline.len()` is checked immediately above.
            unsafe {
                *self.inline.get_unchecked_mut(self.len) = value;
            }
            self.len = self.len.wrapping_add(1);
        } else {
            self.push_overflow(value);
        }
    }

    #[inline]
    fn pop_node(&mut self) -> Option<u32> {
        if !self.overflow.is_empty() {
            return self.overflow.pop();
        }
        if self.len == 0 {
            return None;
        }
        self.len = self.len.wrapping_sub(1);
        // SAFETY: `self.len` was `> 0` and `<= self.inline.len()`, so after
        // decrementing `self.len < self.inline.len()`.
        Some(unsafe { *self.inline.get_unchecked(self.len) })
    }
}

impl FacetBvh {
    #[inline]
    fn assert_matching_linework(&self, linework: &PreparedLinework) {
        assert!(
            linework.facets.len() >= self.aabbs.len().div_ceil(2),
            "FacetBvh must match its PreparedLinework"
        );
    }

    /// Minimum squared (or `hypot`) distance from a probe vertex set to the
    /// linework — one branch-and-bound descent per probe over a single
    /// shared traversal stack, carrying `best` across the whole sweep so
    /// every later probe prunes on what earlier ones learned. `SQUARED`
    /// selects squared-space bounds + the SIMD facet kernel; `false` runs
    /// overflow-safe `hypot` space throughout.
    pub(crate) fn min_points_distance<const SQUARED: bool>(
        &self,
        linework: &PreparedLinework,
        probes: impl Iterator<Item = (f64, f64)>,
        mut best: f64,
    ) -> crate::error::Result<f64> {
        let mut stack = BvhStack::new();
        for (x, y) in probes {
            best = self.min_point_distance_impl::<SQUARED>(linework, x, y, &mut stack, best)?;
        }
        Ok(best)
    }

    /// One probe's branch-and-bound descent over a caller-provided (reused)
    /// stack — the per-row engine behind
    /// [`min_points_distance`](Self::min_points_distance) and the packed
    /// point-array lanes (which need per-row results, not one fold). Returns
    /// `best` folded with this probe's minimum.
    fn min_point_distance_with_stack_by<S: TraversalStack>(
        &self,
        linework: &PreparedLinework,
        stack: &mut S,
        mut best: f64,
        bound: impl Fn([f64; 4]) -> f64,
        mut refine: impl FnMut(Facet) -> crate::error::Result<f64>,
    ) -> crate::error::Result<f64> {
        self.assert_matching_linework(linework);
        stack.clear_stack();
        stack.push_node(0);
        while let Some(index) = stack.pop_node() {
            // SAFETY: `FacetBvh` is immutable with `aabbs.len() == codes.len() == 2*F - 1 >= 1`.
            // Stack entries begin at root `0` and only push builder-encoded sibling
            // pairs `(first_child, first_child + 1)` with `first_child + 1 < aabbs.len()`.
            let aabb = unsafe { *self.aabbs.get_unchecked(index as usize) };
            if bound(aabb) >= best {
                continue;
            }
            // SAFETY: Same node-index proof as `self.aabbs` above.
            let code = unsafe { *self.codes.get_unchecked(index as usize) };
            match BvhCode::new(code).decode() {
                BvhNode::Leaf(facet_index) => {
                    // SAFETY: Every builder-encoded leaf has `facet_index < F`, and
                    // the entry check guarantees `F <= linework.facets.len()`.
                    let facet = unsafe { *linework.facets.get_unchecked(facet_index) };
                    let candidate = refine(facet)?;
                    best = best.min(candidate);
                },
                BvhNode::Internal(first_child) => {
                    // SAFETY: Decoded `Internal` nodes own sibling pair `first_child..=first_child + 1 < aabbs.len()`.
                    unsafe {
                        self.push_nearer_last_stack(stack, first_child as u32, &bound);
                    }
                },
            }
        }
        Ok(best)
    }

    fn min_point_distance_impl<const SQUARED: bool>(
        &self,
        linework: &PreparedLinework,
        x: f64,
        y: f64,
        stack: &mut impl TraversalStack,
        best: f64,
    ) -> crate::error::Result<f64> {
        let bound = |aabb: [f64; 4]| {
            if SQUARED {
                aabb_distance_squared(aabb, point_aabb(x, y))
            } else {
                aabb_distance(aabb, point_aabb(x, y))
            }
        };
        self.min_point_distance_with_stack_by(linework, stack, best, bound, |facet| {
            if SQUARED {
                linework.facet_point_distance_squared(facet, x, y)
            } else {
                linework.facet_point_distance(facet, Point::new_raw_xy(x, y))
            }
        })
    }

    pub(crate) fn min_point_distance_with_stack<const SQUARED: bool>(
        &self,
        linework: &PreparedLinework,
        x: f64,
        y: f64,
        stack: &mut Vec<u32>,
        best: f64,
    ) -> crate::error::Result<f64> {
        self.min_point_distance_impl::<SQUARED>(linework, x, y, stack, best)
    }

    /// Whether any probe vertex lies within `limit` (squared, inclusive) of
    /// the linework, over a single shared traversal stack. The AABB upper
    /// bound answers TRUE without exact tests when a whole subtree sits
    /// inside the limit. `simd` enables the vector facet kernel (callers
    /// gate it on squared-space-safe coordinates; the scalar kernel carries
    /// its own extreme-coordinate rescue).
    pub(crate) fn any_points_within(
        &self,
        linework: &PreparedLinework,
        probes: impl Iterator<Item = (f64, f64)>,
        limit: f64,
        simd: bool,
    ) -> crate::error::Result<bool> {
        let mut stack = BvhStack::new();
        for (x, y) in probes {
            if self.point_within_impl(linework, x, y, limit, simd, &mut stack)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One probe's within-limit descent over a caller-provided (reused) stack
    /// — the per-row engine behind
    /// [`any_points_within`](Self::any_points_within) and the packed
    /// point-array lanes.
    pub(crate) fn point_within_with_stack(
        &self,
        linework: &PreparedLinework,
        x: f64,
        y: f64,
        limit: f64,
        simd: bool,
        stack: &mut Vec<u32>,
    ) -> crate::error::Result<bool> {
        self.point_within_impl(linework, x, y, limit, simd, stack)
    }

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "A decoded internal node owns an allocated adjacent child pair, so first_child + 1 is below self.aabbs.len()"
    )]
    fn point_within_impl(
        &self,
        linework: &PreparedLinework,
        x: f64,
        y: f64,
        limit: f64,
        simd: bool,
        stack: &mut impl TraversalStack,
    ) -> crate::error::Result<bool> {
        self.assert_matching_linework(linework);
        let probe = point_aabb(x, y);
        stack.clear_stack();
        stack.push_node(0);
        while let Some(index) = stack.pop_node() {
            // SAFETY: Stack starts at root `0` and pushes only builder-encoded
            // children `< self.aabbs.len() == self.codes.len()`.
            let aabb = unsafe { *self.aabbs.get_unchecked(index as usize) };
            if aabb_distance_squared(aabb, probe) > limit {
                continue;
            }
            // Upper-bound early-TRUE: every point of the node's box
            // (hence every segment vertex beneath it) is within limit.
            if aabb_max_distance_squared(aabb, probe) <= limit {
                return Ok(true);
            }
            // SAFETY: Same node-index proof as `self.aabbs` above.
            let code = unsafe { *self.codes.get_unchecked(index as usize) };
            match BvhCode::new(code).decode() {
                BvhNode::Leaf(facet_index) => {
                    // SAFETY: Every leaf has `facet_index < F`, and entry check guarantees
                    // `F <= linework.facets.len()`.
                    let facet = unsafe { *linework.facets.get_unchecked(facet_index) };
                    let candidate = if simd {
                        linework.facet_point_distance_squared(facet, x, y)?
                    } else {
                        let point = Point::new_raw_xy(x, y);
                        let mut best = f64::INFINITY;
                        for i in 0..facet.segment_count as usize {
                            best = best.min(point_segment_distance_squared(
                                point,
                                linework.segment(facet, i),
                            )?);
                        }
                        best
                    };
                    if candidate <= limit {
                        return Ok(true);
                    }
                },
                BvhNode::Internal(first_child) => {
                    let first_child = first_child as u32;
                    stack.push_node(first_child);
                    stack.push_node(first_child + 1);
                },
            }
        }
        Ok(false)
    }

    /// Argmin sibling of the min sweep: the nearest `(probe vertex,
    /// projection)` pair from a full-point probe stream to the linework.
    /// Directed box bounds reject candidates before exact segment selection.
    /// Winning segments retain their full source ordinates.
    pub(crate) fn nearest_to_points<const SQUARED: bool>(
        &self,
        linework: &PreparedLinework,
        probes: impl Iterator<Item = Point>,
        keep: &impl Fn(Point, Segment) -> bool,
        best: &mut Option<NearestCandidate>,
    ) -> crate::error::Result<bool> {
        let mut stack = BvhStack::new();
        let mut changed = false;
        for probe in probes {
            changed |= self.nearest_point_impl::<SQUARED, false>(
                linework,
                probe,
                f64::INFINITY,
                &|point, _, segment| keep(point, segment),
                &mut stack,
                best,
            )?;
        }
        Ok(changed)
    }

    pub(crate) fn nearest_point_with_stack<const SQUARED: bool, const BOUNDED: bool>(
        &self,
        linework: &PreparedLinework,
        probe: Point,
        tolerance: f64,
        keep: &impl Fn(Point, Segment) -> bool,
        stack: &mut Vec<u32>,
        best: &mut Option<NearestCandidate>,
    ) -> crate::error::Result<bool> {
        self.nearest_point_with_stack_and_ordinal::<SQUARED, BOUNDED>(
            linework,
            probe,
            tolerance,
            &|point, _, segment| keep(point, segment),
            stack,
            best,
        )
    }

    pub(crate) fn nearest_point_with_stack_and_ordinal<const SQUARED: bool, const BOUNDED: bool>(
        &self,
        linework: &PreparedLinework,
        probe: Point,
        tolerance: f64,
        keep: &impl Fn(Point, usize, Segment) -> bool,
        stack: &mut Vec<u32>,
        best: &mut Option<NearestCandidate>,
    ) -> crate::error::Result<bool> {
        self.nearest_point_impl::<SQUARED, BOUNDED>(linework, probe, tolerance, keep, stack, best)
    }

    fn nearest_point_impl<const SQUARED: bool, const BOUNDED: bool>(
        &self,
        linework: &PreparedLinework,
        probe: Point,
        tolerance: f64,
        keep: &impl Fn(Point, usize, Segment) -> bool,
        stack: &mut impl TraversalStack,
        best: &mut Option<NearestCandidate>,
    ) -> crate::error::Result<bool> {
        self.assert_matching_linework(linework);
        let mut changed_any = false;
        let upper_bound = if BOUNDED && SQUARED {
            if tolerance == 0.0 {
                0.0
            } else {
                (tolerance * tolerance).next_up()
            }
        } else {
            f64::INFINITY
        };
        let probe_aabb = point_aabb(probe.x, probe.y);
        let bound = |aabb: [f64; 4]| {
            if SQUARED {
                aabb_distance_squared_lower(aabb, probe_aabb)
            } else {
                aabb_distance_lower(aabb, probe_aabb)
            }
        };
        let mut distance_limit = if SQUARED {
            upper_bound
        } else {
            let incumbent = best
                .as_ref()
                .map(|best| best.distance_key.distance_upper_bound())
                .transpose()?
                .unwrap_or(f64::INFINITY);
            if BOUNDED {
                tolerance.min(incumbent)
            } else {
                incumbent
            }
        };
        stack.clear_stack();
        stack.push_node(0);
        while let Some(index) = stack.pop_node() {
            #[cfg(test)]
            NEAREST_WORK.with(|work| work.set(work.get().saturating_add(1)));
            let limit = if SQUARED {
                best.as_ref().map_or(upper_bound, |b| {
                    if BOUNDED {
                        upper_bound.min(b.distance_key.upper_bound())
                    } else {
                        b.distance_key.upper_bound()
                    }
                })
            } else {
                distance_limit
            };
            // SAFETY: Stack starts at root `0` and pushes only builder-encoded
            // children `< self.aabbs.len() == self.codes.len()`.
            let aabb = unsafe { *self.aabbs.get_unchecked(index as usize) };
            if bound(aabb) > limit {
                continue;
            }
            // SAFETY: Same node-index proof as `self.aabbs` above.
            let code = unsafe { *self.codes.get_unchecked(index as usize) };
            match BvhCode::new(code).decode() {
                BvhNode::Leaf(facet_index) => {
                    // SAFETY: Every leaf has `facet_index < F`, and entry check guarantees
                    // `F <= linework.facets.len()`.
                    let facet = unsafe { *linework.facets.get_unchecked(facet_index) };
                    let changed = refine_facet_nearest_with_ordinal::<BOUNDED>(
                        linework, facet, probe, tolerance, keep, best,
                    )?;
                    changed_any |= changed;
                    if !SQUARED && changed {
                        let incumbent = best
                            .as_ref()
                            .expect("refinement improved the nearest candidate")
                            .distance_key
                            .distance_upper_bound()?;
                        distance_limit = if BOUNDED {
                            tolerance.min(incumbent)
                        } else {
                            incumbent
                        };
                    }
                },
                BvhNode::Internal(first_child) => {
                    if BOUNDED {
                        stack.push_node(first_child as u32);
                        stack.push_node((first_child as u32).wrapping_add(1));
                    } else {
                        // SAFETY: Decoded `Internal` nodes own sibling pair `first_child..=first_child + 1 < aabbs.len()`.
                        unsafe {
                            self.push_nearer_last_stack(stack, first_child as u32, &bound);
                        }
                    }
                },
            }
        }
        Ok(changed_any)
    }

    #[inline]
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "first_child names an allocated sibling pair, so right = left + 1 and stack child + 1 stay below self.aabbs.len()"
    )]
    unsafe fn push_nearer_last_stack(
        &self,
        stack: &mut impl TraversalStack,
        first_child: u32,
        bound: &impl Fn([f64; 4]) -> f64,
    ) {
        let left = first_child as usize;
        let right = left + 1;
        debug_assert!(right < self.aabbs.len());
        // SAFETY: Caller guarantees `first_child` is a decoded `BvhNode::Internal`
        // sibling pair with `left + 1 < self.aabbs.len()`.
        let (left_aabb, right_aabb) = unsafe {
            (
                *self.aabbs.get_unchecked(left),
                *self.aabbs.get_unchecked(right),
            )
        };
        let left_bound = bound(left_aabb);
        let right_bound = bound(right_aabb);
        if left_bound <= right_bound {
            stack.push_node(first_child + 1);
            stack.push_node(first_child);
        } else {
            stack.push_node(first_child);
            stack.push_node(first_child + 1);
        }
    }

    pub(super) fn push_nearer_last(
        &self,
        stack: &mut Vec<u32>,
        first_child: u32,
        bound: &impl Fn([f64; 4]) -> f64,
    ) {
        assert!((first_child as usize).wrapping_add(1) < self.aabbs.len());
        // SAFETY: Checked immediately above.
        unsafe {
            self.push_nearer_last_stack(stack, first_child, bound);
        }
    }
}

/// Scalar-refine one facet's exact selection keys, deferring projection
/// and ordinate interpolation until the selected witness is emitted.
pub(in crate::geometry::facet_bvh::engine) fn refine_facet_nearest<const BOUNDED: bool>(
    linework: &PreparedLinework,
    facet: Facet,
    probe: Point,
    tolerance: f64,
    keep: &impl Fn(Point, Segment) -> bool,
    best: &mut Option<NearestCandidate>,
) -> crate::error::Result<bool> {
    refine_facet_nearest_with_ordinal::<BOUNDED>(
        linework,
        facet,
        probe,
        tolerance,
        &|probe, _, segment| keep(probe, segment),
        best,
    )
}

fn refine_facet_nearest_with_ordinal<const BOUNDED: bool>(
    linework: &PreparedLinework,
    facet: Facet,
    probe: Point,
    tolerance: f64,
    keep: &impl Fn(Point, usize, Segment) -> bool,
    best: &mut Option<NearestCandidate>,
) -> crate::error::Result<bool> {
    let mut changed = false;
    for index in 0..facet.segment_count as usize {
        #[cfg(test)]
        NEAREST_WORK.with(|work| work.set(work.get().saturating_add(1)));
        let segment = linework.segment(facet, index);
        let ordinal = linework.segment_ordinal(facet, index);
        if !keep(probe, ordinal, segment) {
            continue;
        }
        let selection = point_segment_selection(probe.xy(), segment)?;
        if BOUNDED
            && !selection
                .distance_key(probe.xy(), segment)
                .within_distance(tolerance)?
        {
            continue;
        }
        changed |= update_nearest_candidate!(&selection, probe, segment, || ordinal, best,)?;
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::numerics::product::exact_power_of_two;
    use crate::geometry::{CoordSeq, CoordinateAxes, MOrdinate, ZOrdinate};

    #[rstest::rstest]
    #[case::tail(7)]
    #[case::full(8)]
    #[case::full_and_tail(9)]
    #[case::below_tree(63)]
    #[case::tree(64)]
    #[case::above_tree(65)]
    fn exact_nearest_refines_facets_before_selecting_source(
        #[case] segments: u32,
        #[values(false, true)] tree: bool,
        #[values(false, true)] squared: bool,
        #[values(-700, 0, 600)] exponent: i32,
        #[values(false, true)] reversed: bool,
    ) {
        let scale = exact_power_of_two(exponent);
        let delta = exact_power_of_two(-60) * scale;
        let near: Vec<_> = (1..=9)
            .map(|i| Point::new_raw_xy(scale, f64::from(i) * delta))
            .collect();
        let mut contact: Vec<_> = (0..=segments)
            .map(|i| {
                let x = 49.0 * f64::from(i);
                Point::new_raw_axes(
                    x * scale,
                    0.0,
                    ZOrdinate(Some(x + 100.0)),
                    MOrdinate(Some(2.0 * x + 200.0)),
                )
            })
            .collect();
        if reversed {
            contact.reverse();
        }
        let work = PreparedLinework::from_chains(vec![
            CoordSeq::try_from_points(&near).unwrap(),
            CoordSeq::try_from_points(&contact).unwrap(),
        ])
        .unwrap();
        let probe = Point::new_raw_xy(scale, 0.0);
        let mut best = None;
        let keep = |_, _| true;
        if tree {
            let bvh = FacetBvh::build(&work).unwrap();
            if squared {
                bvh.nearest_to_points::<true>(&work, std::iter::once(probe), &keep, &mut best)
            } else {
                bvh.nearest_to_points::<false>(&work, std::iter::once(probe), &keep, &mut best)
            }
        } else if squared {
            work.nearest_to_points::<true>(std::iter::once(probe), &keep, &mut best)
        } else {
            work.nearest_to_points::<false>(std::iter::once(probe), &keep, &mut best)
        }
        .unwrap();
        let winner = best.unwrap();
        let expected = if reversed {
            (segments as usize).wrapping_add(7)
        } else {
            8
        };
        assert_eq!(winner.segment_ordinal(), Some(expected));
        assert!(winner.distance_key.is_exact_zero().unwrap());
        let (point, _) = winner
            .target_point::<true>(&work, CoordinateAxes::XYZM)
            .unwrap();
        assert_eq!(point.x, scale);
        assert_eq!(point.y, 0.0);
        assert_eq!(point.z(), Some(101.0));
        assert_eq!(point.m(), Some(202.0));
    }

    #[rstest::rstest]
    #[case::exact_contact(0.0, 0.0, true)]
    #[case::positive_equality(1.0, 1.0, true)]
    #[case::positive_inside(1.0_f64.next_down(), 1.0, true)]
    #[case::positive_outside(1.0_f64.next_up(), 1.0, false)]
    #[case::subnormal_equality(f64::from_bits(7), f64::from_bits(7), true)]
    #[case::subnormal_outside(f64::from_bits(8), f64::from_bits(7), false)]
    #[case::nonzero_at_zero(f64::from_bits(1), 0.0, false)]
    #[case::huge_equality(1e200, 1e200, true)]
    fn bounded_nearest_uses_closed_exact_distance_cutoff(
        #[case] offset: f64,
        #[case] tolerance: f64,
        #[case] accepted: bool,
        #[values(false, true)] squared: bool,
    ) {
        let points: Vec<_> = (0..=8)
            .map(|i| Point::new_raw_xy(49.0 * f64::from(i), 0.0))
            .collect();
        let work = PreparedLinework::from_chains(vec![CoordSeq::try_from_points(&points).unwrap()])
            .unwrap();
        let bvh = FacetBvh::build(&work).unwrap();
        let mut stack = Vec::new();
        let mut best = None;
        let probe = Point::new_raw_xy(1.0, offset);
        if squared {
            bvh.nearest_point_with_stack::<true, true>(
                &work,
                probe,
                tolerance,
                &|_, _| true,
                &mut stack,
                &mut best,
            )
        } else {
            bvh.nearest_point_with_stack::<false, true>(
                &work,
                probe,
                tolerance,
                &|_, _| true,
                &mut stack,
                &mut best,
            )
        }
        .unwrap();
        assert_eq!(
            best.as_ref().map(NearestCandidate::segment_ordinal),
            accepted.then_some(Some(0))
        );
    }

    #[rstest::rstest]
    fn bounded_nearest_rejects_distance_rounding_to_the_cutoff(
        #[values(false, true)] squared: bool,
    ) {
        let points = [
            Point::new_raw_xy(1.0, exact_power_of_two(-27)),
            Point::new_raw_xy(49.0, 1.0),
        ];
        let work = PreparedLinework::from_chains(vec![CoordSeq::try_from_points(&points).unwrap()])
            .unwrap();
        let bvh = FacetBvh::build(&work).unwrap();
        let mut stack = Vec::new();
        let mut best = None;
        let probe = Point::new_raw_xy(0.0, 0.0);
        // The nearest endpoint's exact square is 1 + 2^-54, above the
        // cutoff even though both its squared magnitude and distance round to 1.
        if squared {
            bvh.nearest_point_with_stack::<true, true>(
                &work,
                probe,
                1.0,
                &|_, _| true,
                &mut stack,
                &mut best,
            )
        } else {
            bvh.nearest_point_with_stack::<false, true>(
                &work,
                probe,
                1.0,
                &|_, _| true,
                &mut stack,
                &mut best,
            )
        }
        .unwrap();
        assert!(best.is_none());
    }

    #[rstest::rstest]
    fn nearest_keeps_interior_and_source_order_ties_across_facets(
        #[values(false, true)] tree: bool,
        #[values(false, true)] squared: bool,
    ) {
        let endpoint = [Point::new_raw_xy(1.0, 1.0); 2];
        let upper: Vec<_> = (0..=8)
            .map(|i| Point::new_raw_xy(49.0 * f64::from(i), 1.0))
            .collect();
        let lower: Vec<_> = (0..=8)
            .map(|i| Point::new_raw_xy(49.0 * f64::from(i), -1.0))
            .collect();
        let work = PreparedLinework::from_chains(vec![
            CoordSeq::try_from_points(&endpoint).unwrap(),
            CoordSeq::try_from_points(&upper).unwrap(),
            CoordSeq::try_from_points(&lower).unwrap(),
        ])
        .unwrap();
        let probe = Point::new_raw_xy(1.0, 0.0);
        let mut best = None;
        if tree {
            let bvh = FacetBvh::build(&work).unwrap();
            if squared {
                bvh.nearest_to_points::<true>(
                    &work,
                    std::iter::once(probe),
                    &|_, _| true,
                    &mut best,
                )
            } else {
                bvh.nearest_to_points::<false>(
                    &work,
                    std::iter::once(probe),
                    &|_, _| true,
                    &mut best,
                )
            }
        } else if squared {
            work.nearest_to_points::<true>(std::iter::once(probe), &|_, _| true, &mut best)
        } else {
            work.nearest_to_points::<false>(std::iter::once(probe), &|_, _| true, &mut best)
        }
        .unwrap();
        assert_eq!(best.unwrap().segment_ordinal(), Some(1));
    }
}
