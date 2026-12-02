use crate::HeapSize;
use crate::error::Result;
use crate::geometry::{BvhCode, BvhNode, ChartBox, ChartMetric, Point};

const BVH_LEAF_SIZE: usize = 8;

fn balanced_leaf_count(entry_count: usize) -> usize {
    if entry_count <= BVH_LEAF_SIZE {
        return 1;
    }
    let quotient = entry_count / BVH_LEAF_SIZE;
    let base = 1_usize << quotient.ilog2();
    let complete_level = base.wrapping_mul(2);
    let partial_level = base
        .wrapping_add(entry_count)
        .wrapping_sub(BVH_LEAF_SIZE.wrapping_mul(base));
    complete_level.min(partial_level)
}

#[derive(Clone, Copy)]
struct ChartEdgeBuild {
    index: u32,
    center: [f64; 2],
}

#[derive(Clone, Copy)]
struct ChartEdgeLeaf {
    first: u32,
    len: u8,
}
crate::heapless!(ChartEdgeLeaf);

/// Flat BVH over the chart boxes of one prepared geometry.
pub(crate) struct ChartEdgeBvh {
    boxes: Box<[ChartBox]>,
    codes: Box<[u32]>,
    leaves: Box<[ChartEdgeLeaf]>,
    edge_ids: Box<[u32]>,
}

impl ChartEdgeBvh {
    /// Conservative minimum-distance bound over all eligible contributors.
    ///
    /// `bounds` must return the same contributor envelopes used to build this
    /// tree. `lower` must return a finite nonnegative distance lower bound to
    /// every point in its supplied envelope. A node can be skipped only after
    /// an eligible contributor supplies a no-larger bound. Returns `None` when
    /// no contributor is eligible.
    #[expect(
        clippy::indexing_slicing,
        reason = "the immutable builder admits node, child and leaf ranges together"
    )]
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "leaf spans are admitted by the BVH builder"
    )]
    pub(crate) fn minimum_box_bound(
        &self,
        bounds: impl Fn(usize) -> ChartBox,
        lower: impl Fn(ChartBox) -> f64,
        eligible: impl Fn(usize) -> bool,
        stack: &mut Vec<(u32, f64)>,
    ) -> Option<f64> {
        stack.clear();
        stack.push((0, lower(self.boxes[0])));
        let mut best = f64::INFINITY;
        while let Some((node, bound)) = stack.pop() {
            if bound >= best {
                continue;
            }
            match BvhCode::new(self.codes[node as usize]).decode() {
                BvhNode::Leaf(leaf_index) => {
                    let leaf = self.leaves[leaf_index];
                    let first = leaf.first as usize;
                    for &edge in &self.edge_ids[first..first + leaf.len as usize] {
                        let index = edge as usize;
                        if eligible(index) {
                            best = best.min(lower(bounds(index)));
                        }
                    }
                },
                BvhNode::Internal(first) => {
                    let first = first as u32;
                    let second = first.wrapping_add(1);
                    let first_bound = lower(self.boxes[first as usize]);
                    let second_bound = lower(self.boxes[second as usize]);
                    let (near, far) = if first_bound <= second_bound {
                        ((first, first_bound), (second, second_bound))
                    } else {
                        ((second, second_bound), (first, first_bound))
                    };
                    if far.1 < best {
                        stack.push(far);
                    }
                    if near.1 < best {
                        stack.push(near);
                    }
                },
            }
        }
        best.is_finite().then_some(best)
    }

    /// Whether two indexed physical envelopes can share a location.
    pub(crate) fn may_overlap(&self, other: &Self) -> bool {
        self.boxes
            .first()
            .zip(other.boxes.first())
            .is_some_and(|(left, right)| chart_boxes_intersect(*left, *right))
    }

    /// Index a dense envelope column, retaining its order as contributor IDs.
    #[expect(
        clippy::indexing_slicing,
        reason = "the builder issues indices only within the exact supplied column length"
    )]
    pub(crate) fn from_boxes(boxes: &[ChartBox]) -> Option<Self> {
        Self::build(boxes.len(), |index| boxes[index])
    }

    /// Index immutable original-curve envelopes supplied by their owner.
    pub(crate) fn build(count: usize, bounds: impl Fn(usize) -> ChartBox) -> Option<Self> {
        let edge_count = u32::try_from(count).ok()?;
        if edge_count == 0 || edge_count > BvhCode::LEAF_BIT / 2 {
            return None;
        }
        let leaf_count = balanced_leaf_count(count);
        let node_count = leaf_count.checked_mul(2)?.checked_sub(1)?;
        let world_box = ChartBox {
            west: -180.0,
            south: -90.0,
            east: 180.0,
            north: 90.0,
        };
        let mut tree = Self {
            boxes: vec![world_box; node_count].into_boxed_slice(),
            codes: vec![0; node_count].into_boxed_slice(),
            leaves: vec![ChartEdgeLeaf { first: 0, len: 0 }; leaf_count].into_boxed_slice(),
            edge_ids: vec![0; count].into_boxed_slice(),
        };
        let mut entries = (0..count)
            .map(|index| ChartEdgeBuild {
                index: index as u32,
                center: chart_box_center(bounds(index)),
            })
            .collect::<Vec<_>>();
        let mut next_node = 1;
        let mut next_leaf = 0;
        let mut next_edge = 0;
        tree.fill_node(
            0,
            &mut next_node,
            &mut next_leaf,
            &mut next_edge,
            &bounds,
            &mut entries,
        );
        debug_assert_eq!(next_node, node_count);
        debug_assert_eq!(next_leaf, leaf_count);
        debug_assert_eq!(next_edge, count);
        Some(tree)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "node, leaf, and edge indexes are generated together within the admitted u32-sized chart BVH"
    )]
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "the admitted node count bounds adjacent child slots and cursor increments"
    )]
    fn fill_node(
        &mut self,
        node: usize,
        next_node: &mut usize,
        next_leaf: &mut usize,
        next_edge: &mut usize,
        bounds: &impl Fn(usize) -> ChartBox,
        entries: &mut [ChartEdgeBuild],
    ) {
        self.boxes[node] =
            chart_box_union(entries.iter().map(|entry| bounds(entry.index as usize)));
        if entries.len() <= BVH_LEAF_SIZE {
            entries.sort_unstable_by_key(|entry| entry.index);
            let first = *next_edge as u32;
            for entry in entries.iter() {
                self.edge_ids[*next_edge] = entry.index;
                *next_edge = (*next_edge).wrapping_add(1);
            }
            let leaf_index = *next_leaf as u32;
            self.leaves[*next_leaf] = ChartEdgeLeaf {
                first,
                len: entries.len() as u8,
            };
            *next_leaf = (*next_leaf).wrapping_add(1);
            self.codes[node] = BvhCode::leaf(leaf_index as usize).raw();
            return;
        }

        let axis = chart_split_axis(self.boxes[node]);
        let middle = entries.len() / 2;
        entries.select_nth_unstable_by(middle, |left, right| {
            left.center[axis]
                .total_cmp(&right.center[axis])
                .then_with(|| left.index.cmp(&right.index))
        });
        let (lower, upper) = entries.split_at_mut(middle);
        let first_child = *next_node;
        *next_node = (*next_node).wrapping_add(2);
        self.codes[node] = BvhCode::internal(first_child as u32).raw();
        self.fill_node(first_child, next_node, next_leaf, next_edge, bounds, lower);
        self.fill_node(
            first_child + 1,
            next_node,
            next_leaf,
            next_edge,
            bounds,
            upper,
        );
    }

    /// Visit candidate edges from the nearer chart boxes first. `limit` is
    /// inclusive for threshold queries and an improving upper bound for
    /// minima; the visitor may lower `best` or stop with a value.
    #[expect(
        clippy::indexing_slicing,
        reason = "Traversal IDs and leaf ranges are encoded by this immutable chart BVH builder"
    )]
    pub(crate) fn visit_point_candidates<T>(
        &self,
        bounds: impl Fn(usize) -> ChartBox,
        point: Point,
        metric: &impl ChartMetric,
        best: &mut f64,
        limit: Option<f64>,
        stack: &mut Vec<(u32, f64)>,
        mut visit: impl FnMut(usize, f64, &mut f64) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        stack.clear();
        let bound = metric.point_envelope_bound(point);
        let root_bound = bound(self.boxes[0]);
        if chart_bound_prunes(root_bound, *best, limit) {
            return Ok(None);
        }
        stack.push((0, root_bound));
        while let Some((node, lower_bound)) = stack.pop() {
            if chart_bound_prunes(lower_bound, *best, limit) {
                continue;
            }
            match BvhCode::new(self.codes[node as usize]).decode() {
                BvhNode::Leaf(leaf_index) => {
                    let leaf = self.leaves[leaf_index];
                    let Some(edge_ids) = self
                        .edge_ids
                        .get(leaf.first as usize..)
                        .and_then(|remaining| remaining.get(..leaf.len as usize))
                    else {
                        unreachable!("chart BVH leaf range belongs to its edge-id table")
                    };
                    for &edge_id in edge_ids {
                        let edge_index = edge_id as usize;
                        let edge_bound = bound(bounds(edge_index));
                        if chart_bound_prunes(edge_bound, *best, limit) {
                            continue;
                        }
                        if let Some(result) = visit(edge_index, edge_bound, best)? {
                            return Ok(Some(result));
                        }
                    }
                },
                BvhNode::Internal(first_child) => {
                    let lower_child = first_child as u32;
                    let upper_child = lower_child.wrapping_add(1);
                    let lower_bound = bound(self.boxes[lower_child as usize]);
                    let upper_bound = bound(self.boxes[upper_child as usize]);
                    let lower_admitted = !chart_bound_prunes(lower_bound, *best, limit);
                    let upper_admitted = !chart_bound_prunes(upper_bound, *best, limit);
                    match (lower_admitted, upper_admitted) {
                        (true, true) if lower_bound <= upper_bound => {
                            stack.push((upper_child, upper_bound));
                            stack.push((lower_child, lower_bound));
                        },
                        (true, true) => {
                            stack.push((lower_child, lower_bound));
                            stack.push((upper_child, upper_bound));
                        },
                        (true, false) => stack.push((lower_child, lower_bound)),
                        (false, true) => stack.push((upper_child, upper_bound)),
                        (false, false) => {},
                    }
                },
            }
        }
        Ok(None)
    }

    /// Visit entries whose conservative physical chart boxes meet `query`.
    #[expect(
        clippy::indexing_slicing,
        reason = "traversal IDs and leaf ranges are encoded by this immutable chart BVH builder"
    )]
    pub(crate) fn visit_box_candidates<T>(
        &self,
        bounds: impl Fn(usize) -> ChartBox,
        query: ChartBox,
        stack: &mut Vec<u32>,
        mut visit: impl FnMut(usize) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        stack.clear();
        if !chart_boxes_intersect(self.boxes[0], query) {
            return Ok(None);
        }
        stack.push(0);
        while let Some(node) = stack.pop() {
            if !chart_boxes_intersect(self.boxes[node as usize], query) {
                continue;
            }
            match BvhCode::new(self.codes[node as usize]).decode() {
                BvhNode::Leaf(leaf_index) => {
                    let leaf = self.leaves[leaf_index];
                    let Some(edge_ids) = self
                        .edge_ids
                        .get(leaf.first as usize..)
                        .and_then(|remaining| remaining.get(..leaf.len as usize))
                    else {
                        unreachable!("chart BVH leaf range belongs to its edge-id table")
                    };
                    for &edge_id in edge_ids {
                        let index = edge_id as usize;
                        if chart_boxes_intersect(bounds(index), query)
                            && let Some(result) = visit(index)?
                        {
                            return Ok(Some(result));
                        }
                    }
                },
                BvhNode::Internal(first_child) => {
                    let first = first_child as u32;
                    stack.push(first.wrapping_add(1));
                    stack.push(first);
                },
            }
        }
        Ok(None)
    }
}

/// Inclusive intersection of periodic longitude/latitude boxes.
fn chart_boxes_intersect(first: ChartBox, second: ChartBox) -> bool {
    if first.north < second.south || second.north < first.south {
        return false;
    }
    let parts = |bounds: ChartBox| {
        if bounds.west <= bounds.east {
            [(bounds.west, bounds.east), (bounds.west, bounds.east)]
        } else {
            [(bounds.west, 180.0), (-180.0, bounds.east)]
        }
    };
    parts(first).into_iter().any(|(a, b)| {
        parts(second).into_iter().any(|(c, d)| {
            (a <= d && c <= b) || (b >= 180.0 && c <= -180.0) || (d >= 180.0 && a <= -180.0)
        })
    })
}

impl HeapSize for ChartEdgeBvh {
    fn heap_bytes(&self) -> usize {
        self.boxes
            .heap_bytes()
            .saturating_add(self.codes.heap_bytes())
            .saturating_add(self.leaves.heap_bytes())
            .saturating_add(self.edge_ids.heap_bytes())
    }
}

fn chart_bound_prunes(lower_bound: f64, best: f64, limit: Option<f64>) -> bool {
    limit.map_or_else(|| lower_bound > best.next_up(), |limit| lower_bound > limit)
}

#[expect(
    clippy::float_cmp,
    reason = "the exact (-180, 180) endpoints encode the canonical full-longitude sentinel"
)]
fn chart_box_union(boxes: impl Iterator<Item = ChartBox>) -> ChartBox {
    let mut south = f64::INFINITY;
    let mut north = f64::NEG_INFINITY;
    let mut west = 180.0_f64;
    let mut east = -180.0_f64;
    let mut full_longitude = false;
    for bounds in boxes {
        south = south.min(bounds.south);
        north = north.max(bounds.north);
        if bounds.west > bounds.east || (bounds.west == -180.0 && bounds.east == 180.0) {
            full_longitude = true;
        } else {
            west = west.min(bounds.west);
            east = east.max(bounds.east);
        }
    }
    if full_longitude {
        ChartBox {
            west: -180.0,
            south,
            east: 180.0,
            north,
        }
    } else {
        ChartBox {
            west,
            south,
            east,
            north,
        }
    }
}

#[expect(
    clippy::float_cmp,
    reason = "the exact (-180, 180) endpoints encode the canonical full-longitude sentinel"
)]
fn chart_box_center(bounds: ChartBox) -> [f64; 2] {
    let longitude = if bounds.west == -180.0 && bounds.east == 180.0 {
        0.0
    } else if bounds.west <= bounds.east {
        f64::midpoint(bounds.west, bounds.east)
    } else {
        let sweep = (180.0 - bounds.west) + (bounds.east + 180.0);
        let unwrapped = bounds.west + sweep / 2.0;
        if unwrapped > 180.0 {
            unwrapped - 360.0
        } else {
            unwrapped
        }
    };
    [longitude, f64::midpoint(bounds.south, bounds.north)]
}

#[expect(
    clippy::float_cmp,
    reason = "the exact (-180, 180) endpoints encode the canonical full-longitude sentinel"
)]
fn chart_longitude_span(bounds: ChartBox) -> f64 {
    if bounds.west == -180.0 && bounds.east == 180.0 {
        360.0
    } else if bounds.west <= bounds.east {
        bounds.east - bounds.west
    } else {
        (180.0 - bounds.west) + (bounds.east + 180.0)
    }
}

fn chart_split_axis(bounds: ChartBox) -> usize {
    usize::from(chart_longitude_span(bounds) < bounds.north - bounds.south)
}

#[cfg(test)]
mod tests {
    use super::{ChartBox, ChartEdgeBvh, balanced_leaf_count, chart_boxes_intersect};

    #[test]
    fn minimum_box_bound_respects_eligibility_across_subtrees() {
        let boxes = (0..24)
            .map(|index| ChartBox {
                west: 0.0,
                south: f64::from(index),
                east: 1.0,
                north: f64::from(index) + 0.5,
            })
            .collect::<Vec<_>>();
        let tree = ChartEdgeBvh::from_boxes(&boxes).unwrap();
        let mut stack = Vec::new();
        let minimum = tree.minimum_box_bound(
            |index| boxes[index],
            |bounds| bounds.south.max(0.0),
            |index| index >= 13,
            &mut stack,
        );
        assert_eq!(minimum, Some(13.0));
        assert_eq!(
            tree.minimum_box_bound(|index| boxes[index], |_| 0.0, |_| false, &mut stack),
            None
        );
    }

    #[test]
    fn minimum_box_bound_visits_near_subtrees_before_far_subtrees() {
        let mut counts = Vec::new();
        for size in [1_024_u32, 8_192] {
            let boxes = (0..size)
                .map(|index| ChartBox {
                    west: 0.0,
                    south: f64::from(index) / f64::from(size),
                    east: 0.000_01,
                    north: (f64::from(index) + 0.5) / f64::from(size),
                })
                .collect::<Vec<_>>();
            let tree = ChartEdgeBvh::from_boxes(&boxes).unwrap();
            let calls = std::cell::Cell::new(0_usize);
            let lower = |bounds: ChartBox| {
                calls.set(calls.get() + 1);
                1.0 + bounds.south.max(0.0) * f64::from(size)
            };
            let result =
                tree.minimum_box_bound(|index| boxes[index], lower, |_| true, &mut Vec::new());
            assert_eq!(result, Some(1.0));
            assert!(calls.get() > 0);
            assert!(calls.get() <= 2 * size.ilog2() as usize + 10);
            counts.push(calls.get());
        }
        assert!(counts[1] <= counts[0] + 6);
    }

    #[test]
    fn physical_box_intersection_includes_seam_aliases() {
        let east = ChartBox {
            west: 170.0,
            south: -1.0,
            east: 180.0,
            north: 1.0,
        };
        let west = ChartBox {
            west: -180.0,
            south: -1.0,
            east: -170.0,
            north: 1.0,
        };
        assert!(chart_boxes_intersect(east, west));
        let north = ChartBox {
            south: 2.0,
            north: 3.0,
            ..west
        };
        assert!(!chart_boxes_intersect(east, north));
    }

    #[rstest::rstest]
    #[case::segment_count_1(1, 1)]
    #[case::segment_count_8(8, 1)]
    #[case::segment_count_9(9, 2)]
    #[case::segment_count_16(16, 2)]
    #[case::segment_count_17(17, 3)]
    #[case::segment_count_18(18, 4)]
    #[case::segment_count_23(23, 4)]
    #[case::segment_count_32(32, 4)]
    #[case::segment_count_33(33, 5)]
    #[case::segment_count_34(34, 6)]
    #[case::segment_count_35(35, 7)]
    #[case::segment_count_36(36, 8)]
    #[case::segment_count_64(64, 8)]
    #[case::segment_count_65(65, 9)]
    #[case::segment_count_71(71, 15)]
    #[case::segment_count_72(72, 16)]
    #[case::segment_count_95(95, 16)]
    #[case::segment_count_128(128, 16)]
    #[case::segment_count_129(129, 17)]
    #[case::segment_count_144(144, 32)]
    #[case::segment_count_256(256, 32)]
    #[case::segment_count_257(257, 33)]
    #[case::segment_count_512(512, 64)]
    #[case::segment_count_513(513, 65)]
    fn balanced_leaf_count_matches_split_boundaries(
        #[case] segment_count: usize,
        #[case] expected_leaves: usize,
    ) {
        let leaves = balanced_leaf_count(segment_count);
        assert_eq!(leaves, expected_leaves, "segments={segment_count}");
    }
}
