//! Dense connected components whose representative is the least original ID.

/// Partition with stable minimum-ID representatives, without a rank table.
///
/// Each parent is either the node itself or a smaller ID in this forest. Unlike
/// rank or size union, this keeps an externally meaningful root (for example,
/// face zero for the unbounded face) when components merge in any order.
pub(crate) struct MinimumComponents {
    parents: Vec<u32>,
}

impl MinimumComponents {
    /// Start with `count` singleton components in original ID order.
    pub(crate) fn new(count: u32) -> Self {
        Self {
            parents: (0..count).collect(),
        }
    }

    /// Join two admitted IDs, halving their paths before linking their roots.
    #[expect(
        clippy::indexing_slicing,
        reason = "both roots were found in the same dense forest"
    )]
    pub(crate) fn join(&mut self, a: u32, b: u32) {
        let a = self.halve_to_root(a);
        let b = self.halve_to_root(b);
        self.parents[a.max(b) as usize] = a.min(b);
    }

    /// Read the minimum ID of the admitted node's component without mutating it.
    #[expect(
        clippy::indexing_slicing,
        reason = "the admitted node and every parent belong to this dense forest"
    )]
    pub(crate) fn representative(&self, mut node: u32) -> u32 {
        loop {
            let parent = self.parents[node as usize];
            if parent == node {
                return node;
            }
            node = parent;
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "each parent and grandparent belongs to this dense forest"
    )]
    fn halve_to_root(&mut self, mut node: u32) -> u32 {
        loop {
            let parent = self.parents[node as usize];
            if parent == node {
                return node;
            }
            let grandparent = self.parents[parent as usize];
            self.parents[node as usize] = grandparent;
            node = grandparent;
        }
    }

    /// Return the minimum ID for each original node, reusing the parent table.
    #[expect(
        clippy::indexing_slicing,
        reason = "the table is visited in bounds and contains only IDs from itself"
    )]
    pub(crate) fn into_representatives(self) -> Vec<u32> {
        let mut parents = self.parents;
        // A nonroot's parent is smaller, so its slot already contains the
        // final representative when we reach this node in increasing order.
        for node in 0..parents.len() {
            parents[node] = parents[parents[node] as usize];
        }
        parents
    }
}

#[cfg(test)]
mod tests {
    use super::MinimumComponents;

    #[test]
    fn publication_flattens_a_descending_chain_and_keeps_isolated_ids() {
        let mut components = MinimumComponents::new(7);
        for [a, b] in [[4, 5], [4, 3], [2, 3], [2, 0], [6, 6]] {
            components.join(a, b);
        }
        for id in [0, 2, 3, 4, 5] {
            assert_eq!(components.representative(id), 0);
        }
        assert_eq!(components.into_representatives(), [0, 1, 0, 0, 0, 0, 6]);
    }
}
