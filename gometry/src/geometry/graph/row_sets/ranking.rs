//! Rank operand rows once per original coverage and reuse each subtree winner.
//!
//! A transient range tree supplies winners for implicit full roots. Explicit
//! branches follow their children in arena order, so each winner is ready
//! when its parents are considered. Neither index alters the membership arena.

use super::{INLINE_MAX_ROWS, RowSet, RowSets, inline_full_mask, inline_to_mask};

/// Transient area preference over the arena's shared roots.
pub(in crate::geometry) enum RowRanking {
    Inline {
        rows: usize,
        /// Rank of each row (`0` = best); lower rank wins.
        rank: [u8; INLINE_MAX_ROWS],
    },
    Tree {
        best: Vec<Option<usize>>,
    },
}

impl RowRanking {
    /// Winning admitted row for a root in the ranked arena, if nonempty.
    #[expect(
        clippy::indexing_slicing,
        reason = "inline row indices are strictly below INLINE_MAX_ROWS and tree roots address their arena"
    )]
    pub(in crate::geometry) fn winner(&self, root: RowSet) -> Option<usize> {
        match self {
            Self::Inline { rows, rank } => {
                let full = inline_full_mask(*rows);
                let mut mask = inline_to_mask(root, full);
                if mask == 0 {
                    return None;
                }
                let mut best_row = mask.trailing_zeros() as usize;
                let mut best_rank = rank[best_row];
                mask &= mask.wrapping_sub(1);
                while mask != 0 {
                    let row = mask.trailing_zeros() as usize;
                    let r = rank[row];
                    if r < best_rank {
                        best_rank = r;
                        best_row = row;
                    }
                    mask &= mask.wrapping_sub(1);
                }
                Some(best_row)
            },
            Self::Tree { best } => best[root.0],
        }
    }
}

impl RowSets {
    /// Rank shared subtrees once, rather than enumerate candidates per face.
    /// Equal scores retain the lowest original row. A consumer can include its
    /// explicit tie key in each score.
    pub(in crate::geometry) fn ranking<T: PartialOrd>(
        &self,
        scores: &[T],
        maximize: bool,
    ) -> RowRanking {
        debug_assert_eq!(scores.len(), self.rows);
        if self.is_inline() {
            let mut order: Vec<usize> = (0..self.rows).collect();
            order.sort_unstable_by(|&a, &b| {
                if a == b {
                    return std::cmp::Ordering::Equal;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a and b are row ordinals strictly below self.rows == scores.len()"
                )]
                let ordering = scores[a].partial_cmp(&scores[b]);
                match ordering {
                    Some(std::cmp::Ordering::Less) => {
                        if maximize {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    },
                    Some(std::cmp::Ordering::Greater) => {
                        if maximize {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    },
                    Some(std::cmp::Ordering::Equal) | None => a.cmp(&b),
                }
            });
            let mut rank = [u8::MAX; INLINE_MAX_ROWS];
            for (pos, row) in order.into_iter().enumerate() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "row < self.rows <= INLINE_MAX_ROWS"
                )]
                {
                    rank[row] = pos as u8;
                }
            }
            return RowRanking::Inline {
                rows: self.rows,
                rank,
            };
        }
        let choose = |a, b| preferred_row(scores, maximize, a, b);
        let ranges = RangeRanking::new(self.rows, choose);
        let mut best = Vec::with_capacity(RowSet::explicit(self.branches.len()).0);
        best.extend([None, ranges.winner(0, self.rows, choose)]);
        for branch in &self.branches {
            let middle = branch.start.midpoint(branch.end);
            let child_best = |root: RowSet, start, end| {
                if root == RowSet::FULL {
                    ranges.winner(start, end, choose)
                } else {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "branch children precede their parent in arena order"
                    )]
                    best[root.0]
                }
            };
            let [left, right] = branch.children;
            let winner = choose(
                child_best(left, branch.start, middle),
                child_best(right, middle, branch.end),
            );
            best.push(winner);
        }
        RowRanking::Tree { best }
    }
}

/// Prefer the requested score; equal scores retain the earliest operand.
#[expect(
    clippy::indexing_slicing,
    reason = "the range tree emits only enrolled row ordinals"
)]
fn preferred_row<T: PartialOrd>(
    scores: &[T],
    maximize: bool,
    left: Option<usize>,
    right: Option<usize>,
) -> Option<usize> {
    match (left, right) {
        (None, other) | (other, None) => other,
        (Some(a), Some(b)) => {
            let [left, right] = [a, b].map(|row| &scores[row]);
            let better = if maximize { right > left } else { right < left };
            Some(if better || (left == right && b < a) {
                b
            } else {
                a
            })
        },
    }
}

/// Complete tree over row intervals; unused padding leaves have no winner.
struct RangeRanking {
    base: usize,
    nodes: Vec<Option<usize>>,
}

impl RangeRanking {
    #[expect(
        clippy::indexing_slicing,
        reason = "nodes 1..base have two children in 0..2*base"
    )]
    fn new(rows: usize, choose: impl Fn(Option<usize>, Option<usize>) -> Option<usize>) -> Self {
        let base = rows.max(1).next_power_of_two();
        let mut nodes = vec![None; base.wrapping_mul(2)];
        let (_, leaves) = nodes.split_at_mut(base);
        for (leaf, row) in leaves.iter_mut().zip(0..rows) {
            *leaf = Some(row);
        }
        for node in (1..base).rev() {
            let child = node.wrapping_mul(2);
            nodes[node] = choose(nodes[child], nodes[child.wrapping_add(1)]);
        }
        Self { base, nodes }
    }

    /// Combine the disjoint canonical intervals of one admitted row range.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted ranges lie in the enrolled leaves and accesses exclude the upper bound"
    )]
    fn winner(
        &self,
        start: usize,
        end: usize,
        choose: impl Fn(Option<usize>, Option<usize>) -> Option<usize>,
    ) -> Option<usize> {
        let (mut left, mut right) = (self.base.wrapping_add(start), self.base.wrapping_add(end));
        let mut best = None;
        while left < right {
            if left % 2 != 0 {
                best = choose(best, self.nodes[left]);
                left = left.wrapping_add(1);
            }
            if right % 2 != 0 {
                right = right.wrapping_sub(1);
                best = choose(best, self.nodes[right]);
            }
            left /= 2;
            right /= 2;
        }
        best
    }
}
