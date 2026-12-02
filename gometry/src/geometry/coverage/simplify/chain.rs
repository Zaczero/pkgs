use super::{
    BinaryHeap, ExactChainView, ExactPartition, NodeId, PointKey, Result, Reverse, Segment,
    SimplifyMethod, TopologyGuard, XY, point_segment_distance, same_point,
    undirected_segment_edge_key,
};

/// Exact chain coordinates plus the shared/exterior ownership class.
pub(super) struct Chain {
    pub(super) nodes: Vec<NodeId>,
    pub(super) spans: Vec<u32>,
    pub(super) points: Vec<XY>,
    /// Sorted geometric membership keys; original records stay in the inventory.
    pub(super) source_edge_keys: Vec<(PointKey, PointKey)>,
    pub(super) shared: bool,
}

/// A chain's retained original node indices and their source coordinates.
pub(super) struct SimplifiedChain {
    pub(super) kept: Vec<usize>,
}

pub(super) fn exact_chain(
    partition: &ExactPartition<'_>,
    view: ExactChainView,
    source_ordinals: &[usize],
    source_segments: &[Segment],
) -> Chain {
    let points = view
        .nodes
        .iter()
        .map(|&node| partition.nearest_xy(node))
        .collect();
    let mut source_edge_keys = Vec::with_capacity(source_ordinals.len());
    for &source in source_ordinals {
        let segment = source_segments
            .get(source)
            .expect("chain source ordinal comes from the source segment inventory");
        if same_point(segment.start, segment.end) {
            continue;
        }
        source_edge_keys.push(undirected_segment_edge_key(*segment));
    }
    source_edge_keys.sort_unstable();
    source_edge_keys.dedup();
    Chain {
        nodes: view.nodes,
        spans: view.spans,
        points,
        source_edge_keys,
        shared: view.shared,
    }
}

/// Simplify one chain with endpoints pinned and a global topology guard: a
/// vertex is dropped only when its shortcut neither crosses any other
/// surviving linework nor sweeps another vertex (which could silently move a
/// small neighbor onto the wrong side). `method` picks the importance
/// criterion — effective triangle area (Visvalingam-Whyatt) or chord
/// deviation (Douglas-Peucker) — both read `tolerance` on the same distance
/// scale.
pub(in crate::geometry) fn simplify_chain_kept_with_try_remove(
    count: usize,
    xy: impl Fn(usize) -> XY,
    cyclic: bool,
    tolerance: f64,
    method: SimplifyMethod,
    mut try_remove: impl FnMut(usize, usize, usize, XY, XY, XY) -> Result<bool>,
) -> Result<Vec<usize>> {
    match method {
        SimplifyMethod::Vw => {
            let area_tolerance = vw_area_tolerance(tolerance);
            simplify_chain_guarded_with_try_remove(
                count,
                &xy,
                cyclic,
                &|prev, vertex, next| {
                    let area = triangle_area(xy(prev), xy(vertex), xy(next));
                    Ok((area < area_tolerance).then_some(area))
                },
                try_remove,
            )
        },
        SimplifyMethod::Dp => {
            simplify_chain_guarded_with_try_remove(
                count,
                &xy,
                cyclic,
                &|prev, _vertex, next| {
                    Ok(Some(original_window_priority(
                        0,
                        original_span_window(prev, next, count).count(),
                    )))
                },
                |before, vertex, after, previous, point, next| {
                    let target = Segment {
                        start: previous,
                        end: next,
                    };
                    // Distance to a convex finite segment is convex along
                    // each original Cartesian edge, so its endpoints bound
                    // the complete original piecewise-linear window.
                    for original in original_span_window(before, after, count).skip(1) {
                        if point_segment_distance(xy(original), target)? > tolerance {
                            return Ok(false);
                        }
                    }
                    try_remove(before, vertex, after, previous, point, next)
                },
            )
        },
    }
}

/// Guarded greedy simplification of one chain with caller-selected queue order.
///
/// `candidate` supplies a priority, or `None` when the vertex must survive.
/// Priority can represent effective area or original-window width; it is not
/// itself a distance-error bound. The guard is probed lazily in priority order
/// — the first safe candidate has the minimum queued priority, so each round
/// pays O(failures + 1) guard queries instead of guarding every candidate.
/// Open-chain endpoints are pinned; a closed chain considers every distinct
/// vertex and keeps at least a triangle.
///
/// `xy` is random-access original XY (borrowed columns or an index slice).
/// Survivors are original indices so the caller can select from the source
/// carrier without staging a `Point` AoS just to walk the chain.
pub(in crate::geometry) fn simplify_chain_guarded(
    count: usize,
    xy: impl Fn(usize) -> XY,
    cyclic: bool,
    candidate: &impl Fn(usize, usize, usize) -> Result<Option<f64>>,
    guard: &mut TopologyGuard<'_>,
) -> Result<Vec<usize>> {
    simplify_chain_guarded_with_try_remove(
        count,
        xy,
        cyclic,
        candidate,
        |_, _, _, previous, point, next| Ok(guard.try_remove(previous, point, next, &[])),
    )
}

/// Guarded greedy simplification with a caller-owned decision and update
/// boundary. A `true` result commits the candidate's topology-state update;
/// `false` must leave that state unchanged. A cyclic input repeats its first
/// coordinate at the end; wrapped callback windows use original indices.
pub(in crate::geometry) fn simplify_chain_guarded_with_try_remove(
    count: usize,
    xy: impl Fn(usize) -> XY,
    cyclic: bool,
    candidate: &impl Fn(usize, usize, usize) -> Result<Option<f64>>,
    mut try_remove: impl FnMut(usize, usize, usize, XY, XY, XY) -> Result<bool>,
) -> Result<Vec<usize>> {
    let vertices = if cyclic {
        count.saturating_sub(1)
    } else {
        count
    };
    let floor = if cyclic { 3 } else { 2 };
    if vertices <= floor {
        return Ok((0..count).collect());
    }
    // Lazy min-heap over a doubly linked interior walk: each removal
    // re-evaluates only its two neighbors (generation stamps invalidate
    // stale entries), so heap maintenance is O(n log n). Metric and guard
    // callback work is additional and can scan a complete original window.
    // A declined candidate is revisited
    // only when one of its neighbors changes; a stateful guard must therefore
    // remain conservative when a nonlocal obstruction later disappears.
    let total_order_key = |importance: f64| -> u64 {
        let bits = importance.to_bits();
        if bits >> 63 == 1 {
            !bits
        } else {
            bits ^ (1 << 63)
        }
    };
    let mut prev: Vec<_> = (0..vertices)
        .map(|index| {
            if cyclic && index == 0 {
                vertices.wrapping_sub(1)
            } else {
                index.wrapping_sub(1)
            }
        })
        .collect();
    let mut next: Vec<_> = (0..vertices)
        .map(|index| {
            if cyclic && index.wrapping_add(1) == vertices {
                0
            } else {
                index.wrapping_add(1)
            }
        })
        .collect();
    let mut generation = vec![0_usize; vertices];
    let mut removed = vec![false; vertices];
    let mut heap = BinaryHeap::with_capacity(vertices);
    for index in 0..vertices {
        if !cyclic && (index == 0 || index == vertices.wrapping_sub(1)) {
            continue;
        }
        if let Some(importance) = candidate(
            *prev.get(index).expect("chain predecessor"),
            index,
            *next.get(index).expect("chain successor"),
        )? {
            heap.push(Reverse((total_order_key(importance), index, 0)));
        }
    }
    let mut live = vertices;
    while live > floor {
        let Some(Reverse((_, index, stamp))) = heap.pop() else {
            break;
        };
        if *removed
            .get(index)
            .expect("heap vertex index is within the chain")
            || *generation
                .get(index)
                .expect("heap generation index is within the chain")
                != stamp
        {
            continue;
        }
        let (before, after) = (
            *prev
                .get(index)
                .expect("heap vertex index is within the chain"),
            *next
                .get(index)
                .expect("heap vertex index is within the chain"),
        );
        if !try_remove(before, index, after, xy(before), xy(index), xy(after))? {
            continue;
        }
        *removed
            .get_mut(index)
            .expect("heap vertex index is within the chain") = true;
        live = live.wrapping_sub(1);
        *next
            .get_mut(before)
            .expect("previous vertex index is within the chain") = after;
        *prev
            .get_mut(after)
            .expect("next vertex index is within the chain") = before;
        for neighbor in [before, after] {
            if !cyclic && (neighbor == 0 || neighbor == vertices.wrapping_sub(1)) {
                continue;
            }
            // A vertex is refreshed at most once per removal, fewer than count times.
            let stamp = generation
                .get_mut(neighbor)
                .expect("neighbor vertex index is within the chain");
            *stamp = stamp.wrapping_add(1);
            if let Some(importance) = candidate(
                *prev
                    .get(neighbor)
                    .expect("neighbor index is within the chain"),
                neighbor,
                *next
                    .get(neighbor)
                    .expect("neighbor index is within the chain"),
            )? {
                heap.push(Reverse((
                    total_order_key(importance),
                    neighbor,
                    *generation
                        .get(neighbor)
                        .expect("neighbor generation index is within the chain"),
                )));
            }
        }
    }
    if cyclic {
        if live == vertices {
            return Ok((0..count).collect());
        }
        let mut kept = removed
            .iter()
            .enumerate()
            .filter_map(|(index, removed)| (!removed).then_some(index))
            .collect::<Vec<_>>();
        kept.push(*kept.first().expect("a closed chain retains three vertices"));
        return Ok(kept);
    }
    let mut kept = Vec::with_capacity(live);
    let mut cursor = 0;
    while cursor < vertices {
        kept.push(cursor);
        cursor = *next
            .get(cursor)
            .expect("simplification link index is within the chain");
    }
    Ok(kept)
}

/// Original directed span indices, including a wrapped closed-chain window.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "a wrapped window belongs to a nonempty closed chain"
)]
pub(in crate::geometry) fn original_span_window(
    before: usize,
    after: usize,
    count: usize,
) -> impl Iterator<Item = usize> + Clone {
    let wraps = before > after;
    let end = if wraps { count - 1 } else { after };
    (before..end).chain(0..if wraps { after } else { 0 })
}

/// Prioritize short original windows before growing a long accepted shortcut.
///
/// This is coarsening order only: callers still qualify every complete original
/// window. It balances ordinary all-admitted chains;
/// rejected removals and numerical refinement have their own work costs.
#[expect(
    clippy::cast_precision_loss,
    reason = "the approximate width orders work only; complete-window admission remains independent of this priority"
)]
pub(in crate::geometry) const fn original_window_priority(before: usize, after: usize) -> f64 {
    after.wrapping_sub(before) as f64
}

/// The Visvalingam-Whyatt effective-area threshold for a distance-scale
/// `tolerance` — GEOS's coverage-simplifier convention, shared by
/// `simplify_vw` and `coverage_simplify` so the same tolerance value means
/// the same thing across the whole simplify family.
pub(crate) fn vw_area_tolerance(tolerance: f64) -> f64 {
    tolerance * tolerance / 2.0
}

pub(in crate::geometry) fn triangle_area(
    a: impl Into<XY>,
    b: impl Into<XY>,
    c: impl Into<XY>,
) -> f64 {
    let (a, b, c) = (a.into(), b.into(), c.into());
    0.5 * ((b.x - a.x) * (c.y - a.y) - (b.y - a.y) * (c.x - a.x)).abs()
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn dp_remembers_a_removed_peak_in_the_complete_original_window() {
        let points = [
            XY::new(0.0, 0.0),
            XY::new(1.0, 1.0),
            XY::new(2.0, 0.6),
            XY::new(3.0, 0.0),
            XY::new(4.0, 0.0),
        ];
        let kept = simplify_chain_kept_with_try_remove(
            points.len(),
            |index| points[index],
            false,
            0.8,
            SimplifyMethod::Dp,
            |_, _, _, _, _, _| Ok(true),
        )
        .unwrap();
        assert!(
            kept.len() > 2,
            "the removed height-one peak forbids the endpoint shortcut"
        );
        assert!(
            kept.len() < points.len(),
            "the complete-window check still permits useful reduction"
        );
        for original in points {
            let error = kept
                .array_windows::<2>()
                .map(|&[start, end]| {
                    point_segment_distance(original, Segment {
                        start: points[start],
                        end: points[end],
                    })
                    .unwrap()
                })
                .fold(f64::INFINITY, f64::min);
            assert!(error <= 0.8);
        }
    }

    #[test]
    fn closed_dp_considers_every_anchor_and_preserves_closure() {
        let original = [
            XY::new(-5.0, -1.0),
            XY::new(5.0, -1.0),
            XY::new(5.0, 1.0),
            XY::new(0.0, 1.2),
            XY::new(-5.0, 1.0),
        ];
        for reverse in [false, true] {
            for start in 0..original.len() {
                let mut points = original.to_vec();
                if reverse {
                    points.reverse();
                }
                points.rotate_left(start);
                points.push(points[0]);
                let kept = simplify_chain_kept_with_try_remove(
                    points.len(),
                    |index| points[index],
                    true,
                    0.5,
                    SimplifyMethod::Dp,
                    |_, _, _, _, _, _| Ok(true),
                )
                .unwrap();
                let result = kept.iter().map(|&index| points[index]).collect::<Vec<_>>();
                assert_eq!(result.len(), 5);
                assert!(same_point(result[0], result[4]));
                assert!(
                    !result
                        .iter()
                        .any(|&point| same_point(point, XY::new(0.0, 1.2)))
                );
                for &corner in &original {
                    if !same_point(corner, XY::new(0.0, 1.2)) {
                        assert!(result.iter().any(|&point| same_point(point, corner)));
                    }
                }
            }
        }
    }

    #[test]
    fn short_window_coarsening_avoids_a_growing_prefix_scan() {
        let visits = |count: usize| {
            let reads = Cell::new(0_usize);
            let kept = simplify_chain_kept_with_try_remove(
                count,
                |index| {
                    reads.set(reads.get().wrapping_add(1));
                    XY::new(f64::from(u32::try_from(index).unwrap()), 0.0)
                },
                false,
                1.0,
                SimplifyMethod::Dp,
                |_, _, _, _, _, _| Ok(true),
            )
            .unwrap();
            assert_eq!(kept.len(), 2);
            assert!(
                reads.get() > count,
                "the count observes original-window admission"
            );
            reads.get()
        };
        let small = visits(65);
        let large = visits(129);
        assert!(
            large < small * 3,
            "doubling an all-admitted chain must not quadruple original-window visits"
        );
    }
}
