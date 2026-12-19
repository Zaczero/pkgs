//! Dominance over a control-flow graph given as successor lists.

/// The dominator tree of the blocks reachable from an entry block, built
/// with Cooper, Harvey and Kennedy's iterative algorithm over reverse
/// postorder. Queries compare preorder intervals in constant time.
#[derive(Default)]
pub struct Dominators {
    /// Preorder number of each reachable block in the dominator tree, and
    /// the last preorder number inside its subtree.
    intervals: Vec<Option<(u32, u32)>>,
}

/// Flat adjacency and traversal stacks retained across function validation.
#[derive(Default)]
pub(crate) struct DominanceScratch {
    rank: Vec<usize>,
    order: Vec<usize>,
    stack: Vec<(usize, usize)>,
    heads: Vec<usize>,
    predecessors: Vec<(usize, usize)>,
    idom: Vec<usize>,
    siblings: Vec<usize>,
}

const ABSENT: usize = usize::MAX;

impl Dominators {
    pub fn new(successors: &[Vec<usize>], entry: usize) -> Self {
        let mut dominators = Self::default();
        dominators.rebuild(
            successors.len(),
            entry,
            |block| successors[block].as_slice(),
            &mut DominanceScratch::default(),
        );
        dominators
    }

    pub(crate) fn rebuild<'cfg>(
        &mut self,
        count: usize,
        entry: usize,
        successors: impl Fn(usize) -> &'cfg [usize],
        scratch: &mut DominanceScratch,
    ) {
        let DominanceScratch {
            rank,
            order,
            stack,
            heads,
            predecessors,
            idom,
            siblings,
        } = scratch;
        rank.clear();
        rank.resize(count, ABSENT);
        order.clear();
        // While walking, zero marks discovery and ABSENT marks unvisited.
        // Once a block is popped its slot becomes its final postorder rank.
        rank[entry] = 0;
        stack.clear();
        stack.push((entry, 0));
        while let Some((block, next)) = stack.last_mut() {
            if let Some(&successor) = successors(*block).get(*next) {
                *next += 1;
                if rank[successor] == ABSENT {
                    rank[successor] = 0;
                    stack.push((successor, 0));
                }
            } else {
                rank[*block] = order.len();
                order.push(*block);
                stack.pop();
            }
        }

        heads.clear();
        heads.resize(count, ABSENT);
        predecessors.clear();
        // Push in reverse so each list retains postorder visitation order.
        for &block in order.iter().rev() {
            for &successor in successors(block) {
                let next = std::mem::replace(&mut heads[successor], predecessors.len());
                predecessors.push((block, next));
            }
        }
        idom.clear();
        idom.resize(count, ABSENT);
        idom[entry] = entry;
        let mut changed = true;
        while changed {
            changed = false;
            for &block in order.iter().rev().skip(1) {
                let mut dominator = ABSENT;
                let mut edge = heads[block];
                while edge != ABSENT {
                    let (predecessor, next) = predecessors[edge];
                    edge = next;
                    if idom[predecessor] == ABSENT {
                        continue;
                    }
                    dominator = if dominator == ABSENT {
                        predecessor
                    } else {
                        intersect(idom, rank, predecessor, dominator)
                    };
                }
                if idom[block] != dominator {
                    idom[block] = dominator;
                    changed = true;
                }
            }
        }

        // The dominator tree has one parent per reachable non-entry block.
        // Reuse the adjacency heads and link each parent's children directly.
        heads.fill(ABSENT);
        siblings.clear();
        siblings.resize(count, ABSENT);
        for &block in order.iter().take(order.len() - 1) {
            siblings[block] = std::mem::replace(&mut heads[idom[block]], block);
        }
        self.intervals.clear();
        self.intervals.resize(count, None);
        let mut next = 0u32;
        self.intervals[entry] = Some((next, next));
        stack.push((entry, heads[entry]));
        while let Some((block, child)) = stack.last_mut() {
            if *child == ABSENT {
                self.intervals[*block].as_mut().expect("visited block").1 = next;
                stack.pop();
            } else {
                let nested = *child;
                *child = siblings[nested];
                next += 1;
                self.intervals[nested] = Some((next, next));
                stack.push((nested, heads[nested]));
            }
        }
    }

    pub fn is_reachable(&self, block: usize) -> bool {
        self.intervals.get(block).is_some_and(Option::is_some)
    }

    /// Whether every path from the entry to `block` passes through
    /// `dominator`. False when either block is unreachable.
    pub fn dominates(&self, dominator: usize, block: usize) -> bool {
        match (
            self.intervals.get(dominator).copied().flatten(),
            self.intervals.get(block).copied().flatten(),
        ) {
            (Some((start, end)), Some((position, _))) => start <= position && position <= end,
            _ => false,
        }
    }
}

fn intersect(idom: &[usize], rank: &[usize], mut left: usize, mut right: usize) -> usize {
    while left != right {
        while rank[left] < rank[right] {
            left = idom[left];
        }
        while rank[right] < rank[left] {
            right = idom[right];
        }
    }
    left
}

#[cfg(test)]
mod tests {
    use super::Dominators;

    #[test]
    fn diamond_loop_and_unreachable_blocks() {
        // 0 -> 1, 2; 1 -> 3; 2 -> 3; 3 -> 4, 1; 5 -> 3 (unreachable).
        let successors = vec![vec![1, 2], vec![3], vec![3], vec![4, 1], vec![], vec![3]];
        let dominators = Dominators::new(&successors, 0);
        for block in 0..5 {
            assert!(dominators.dominates(0, block));
            assert!(dominators.dominates(block, block));
        }
        assert!(dominators.dominates(3, 4));
        assert!(!dominators.dominates(1, 3));
        assert!(!dominators.dominates(2, 3));
        assert!(!dominators.dominates(1, 4));
        assert!(!dominators.dominates(4, 3));
        assert!(!dominators.is_reachable(5));
        assert!(!dominators.dominates(0, 5));
        assert!(!dominators.dominates(5, 3));
    }

    #[test]
    fn a_long_else_if_chain_keeps_each_condition_over_its_arms() {
        // Condition k branches to then k and to condition k + 1; every
        // then block and the last condition's else jump to one merge.
        let branches = 5000;
        let merge = 2 * branches + 1;
        let mut successors = vec![Vec::new(); merge + 1];
        for k in 0..branches {
            successors[2 * k] = vec![2 * k + 1, 2 * k + 2];
            successors[2 * k + 1] = vec![merge];
        }
        successors[2 * branches] = vec![merge];
        let dominators = Dominators::new(&successors, 0);
        assert!(dominators.dominates(0, merge));
        assert!(!dominators.dominates(2, merge));
        assert!(dominators.dominates(2 * (branches - 1), 2 * branches));
        assert!(dominators.dominates(10, 2 * branches - 1));
        assert!(!dominators.dominates(3, 5));
    }
}
