//! Cancellation and contraction of proof-only chains in one original piece.
//!
//! Closed balanced support and unbranched monotone runs may be simplified;
//! neither operation can merge source pieces or emit a surviving geometry.

use super::{Anchor, BTreeMap, BTreeSet, DeadArc, Ordering, Piece, ProofAxis};

impl Piece {
    /// Remove only unbranched dormant subdivisions on a single collapse
    /// line. A directed closed chain on that line has zero winding. A
    /// monotone open chain has exactly its oriented endpoint segment.
    pub(super) fn conserve_dead(
        &mut self,
        anchors: &BTreeMap<u32, Anchor>,
        protected: &BTreeSet<u32>,
    ) {
        let dead = self.dead(true).collect::<Vec<_>>();
        let original_count = dead.len();
        let dead = discard_balanced_axes(dead);
        let mut next = vec![None; dead.len()];
        let mut has_previous = vec![false; dead.len()];
        for (node, [from, to]) in Self::unbranched_joins(dead.iter().map(|arc| arc.nodes)) {
            if !protected.contains(&node)
                && let Some(free) = anchors[&node].slide_axis()
            {
                let axis = free.other();
                let fixed = anchors[&node].pinned_ordinate(axis);
                let [start, _] = arc_at(&dead, from).nodes;
                let [_, end] = arc_at(&dead, to).nodes;
                if anchors[&start].pinned_ordinate(axis) == fixed
                    && anchors[&end].pinned_ordinate(axis) == fixed
                {
                    register_join(&mut next, &mut has_previous, [from, to], free);
                }
            }
        }
        if next.iter().all(Option::is_none) {
            if dead.len() < original_count {
                self.conserved = Some(dead);
            }
            return;
        }
        let mut reduced = Vec::new();
        let mut seen = AxisTraversal::new(dead.len());
        // Start open paths first; any unvisited edges then form cycles.
        for start in has_previous
            .iter()
            .enumerate()
            .filter_map(|(id, &previous)| (!previous).then_some(id))
            .chain(0..dead.len())
        {
            if !seen.claim(start) {
                continue;
            }
            let Some((_, free)) = continuation(&next, start) else {
                reduced.push(*arc_at(&dead, start));
                continue;
            };
            let mut end = start;
            let mut order = Some(Ordering::Equal);
            loop {
                if let Some(prior) = order {
                    let step = *free.at(&arc_at(&dead, end).direction);
                    if prior.is_eq() {
                        order = Some(step);
                    } else if !step.is_eq() && prior != step {
                        order = None;
                    }
                }
                let Some((after, _)) = continuation(&next, end) else {
                    break;
                };
                if !seen.claim(after) {
                    break;
                }
                end = after;
            }
            let [first, _] = arc_at(&dead, start).nodes;
            let [_, last] = arc_at(&dead, end).nodes;
            if first == last {
                continue;
            }
            if let Some(order) = order {
                let mut direction = [Ordering::Equal; 2];
                *free.at_mut(&mut direction) = order;
                reduced.push(DeadArc {
                    nodes: [first, last],
                    direction,
                    collapse_axis: Some(free.other()),
                });
            } else {
                // Cancellation and projection keep the original directed
                // walk order. Replay only a run that cannot be collapsed.
                let mut id = start;
                loop {
                    reduced.push(*arc_at(&dead, id));
                    if id == end {
                        break;
                    }
                    let Some((after, _)) = continuation(&next, id) else {
                        unreachable!("the first walk reached its admitted last arc")
                    };
                    id = after;
                }
            }
        }
        if reduced.len() < original_count {
            self.conserved = Some(reduced);
        }
    }
}

/// A compact oriented chain on one line is determined by its signed endpoint
/// boundary. A connected component with zero balance contributes nothing,
/// even when several of its nodes also meet surviving occurrences. Cancellation
/// is local to one original piece and never authorizes removal of a native mark.
fn discard_balanced_axes(arcs: Vec<DeadArc>) -> Vec<DeadArc> {
    let mut neighbors = BTreeMap::<(ProofAxis, u32), Vec<usize>>::new();
    for (index, arc) in arcs.iter().enumerate() {
        if let Some(axis) = arc.collapse_axis {
            for node in arc.nodes {
                neighbors.entry((axis, node)).or_default().push(index);
            }
        }
    }
    let mut state = AxisTraversal::new(arcs.len());
    let mut stack = Vec::new();
    let mut component = Vec::new();
    let mut balance = BTreeMap::<u32, i64>::new();
    for (index, arc) in arcs.iter().enumerate() {
        let Some(axis) = arc.collapse_axis else {
            continue;
        };
        if !state.claim(index) {
            continue;
        }
        stack.push(index);
        component.clear();
        balance.clear();
        while let Some(id) = stack.pop() {
            component.push(id);
            let [start, end] = arc_at(&arcs, id).nodes;
            // At most one contribution per arc has each sign. An addressable
            // buffer of DeadArcs cannot contain i64::MAX entries.
            let departures = balance.entry(start).or_default();
            *departures = departures.wrapping_sub(1);
            let arrivals = balance.entry(end).or_default();
            *arrivals = arrivals.wrapping_add(1);
            for node in [start, end] {
                // Consuming adjacency keeps even a highly branched node
                // linear in its incident edges. Identity joins only arcs
                // with the same fixed ordinate on this axis.
                if let Some(found) = neighbors.remove(&(axis, node)) {
                    for next in found {
                        if state.claim(next) {
                            stack.push(next);
                        }
                    }
                }
            }
        }
        if balance.values().all(|&value| value == 0) {
            for &id in &component {
                state.cancel(id);
            }
        }
    }
    state.surviving(arcs)
}

/// Publish a continuation between the sole incidence pair on the collapse line.
#[expect(
    clippy::indexing_slicing,
    reason = "both arc ordinals were issued by the same endpoint census that sized the columns"
)]
const fn register_join(
    next: &mut [Option<(usize, ProofAxis)>],
    previous: &mut [bool],
    [from, to]: [usize; 2],
    free: ProofAxis,
) {
    next[from] = Some((to, free));
    previous[to] = true;
}

/// Successor certified by endpoint incidence on the same dormant arc roster.
#[expect(
    clippy::indexing_slicing,
    reason = "walks only follow ordinals registered in this chain bank"
)]
const fn continuation(
    next: &[Option<(usize, ProofAxis)>],
    arc: usize,
) -> Option<(usize, ProofAxis)> {
    next[arc]
}

/// One entry per dormant arc. A claimed component can later be cancelled.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AxisVisit {
    Unseen,
    Retained,
    Cancelled,
}

/// Retained and cancelled arcs share one state column for axis traversal.
struct AxisTraversal(Vec<AxisVisit>);

impl AxisTraversal {
    fn new(count: usize) -> Self {
        Self(vec![AxisVisit::Unseen; count])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "endpoint incidence is enumerated over the same dead arc bank"
    )]
    fn claim(&mut self, arc: usize) -> bool {
        let slot = &mut self.0[arc];
        if *slot != AxisVisit::Unseen {
            return false;
        }
        *slot = AxisVisit::Retained;
        true
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the component contains only claimed ordinals from this bank"
    )]
    fn cancel(&mut self, arc: usize) {
        self.0[arc] = AxisVisit::Cancelled;
    }

    fn surviving(self, arcs: Vec<DeadArc>) -> Vec<DeadArc> {
        arcs.into_iter()
            .zip(self.0)
            .filter_map(|(arc, state)| (state != AxisVisit::Cancelled).then_some(arc))
            .collect()
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "the stack holds admitted arc ordinals from endpoint incidence"
)]
const fn arc_at(arcs: &[DeadArc], id: usize) -> &DeadArc {
    &arcs[id]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelling_a_balanced_axis_keeps_other_axes_and_unbalanced_arcs_in_order() {
        let arc = |nodes, collapse_axis| DeadArc {
            nodes,
            direction: [Ordering::Equal; 2],
            collapse_axis,
        };
        let arcs = discard_balanced_axes(vec![
            arc([0, 1], Some(ProofAxis::X)),
            arc([0, 1], Some(ProofAxis::Y)),
            arc([1, 0], Some(ProofAxis::X)),
            arc([2, 3], Some(ProofAxis::X)),
            arc([4, 5], None),
        ]);
        assert!(
            arcs.iter()
                .map(|arc| arc.nodes)
                .eq([[0, 1], [2, 3], [4, 5]])
        );
        assert!(arcs.iter().map(|arc| arc.collapse_axis).eq([
            Some(ProofAxis::Y),
            Some(ProofAxis::X),
            None
        ]));
    }

    #[test]
    fn only_a_monotone_open_chain_contracts() {
        use super::super::{Arc, XY};

        let anchors = [0.0, 1.0, 2.0, 0.0, 2.0, 1.0]
            .into_iter()
            .enumerate()
            .map(|(node, y)| {
                (node as u32, Anchor {
                    literal: XY::new(1.0, y),
                    fixed: [true, false],
                })
            })
            .collect();
        let dead = |nodes, order| Arc {
            nodes,
            collapse_axis: Some(ProofAxis::X),
            live: Vec::new(),
            direction: [Ordering::Equal, order],
        };
        let mut piece = Piece {
            arcs: vec![
                dead([0, 1], Ordering::Greater),
                dead([3, 4], Ordering::Greater),
                dead([1, 2], Ordering::Greater),
                dead([4, 5], Ordering::Less),
            ],
            conserved: None,
            continued: None,
        };
        piece.conserve_dead(&anchors, &BTreeSet::new());
        let output = piece.conserved.unwrap();
        assert!(
            output
                .iter()
                .map(|arc| arc.nodes)
                .eq([[0, 2], [3, 4], [4, 5]])
        );
        assert!(output.iter().map(|arc| arc.direction).eq([
            [Ordering::Equal, Ordering::Greater],
            [Ordering::Equal, Ordering::Greater],
            [Ordering::Equal, Ordering::Less],
        ]));
    }
}
