//! Dense component joins that preserve the caller's chosen representative.

use std::convert::Infallible;

use crate::error::Result;
use crate::work::Work;

/// Parent forest in one dense ID domain. Joining into a component retains its
/// current representative (not necessarily its smallest ID).
pub(crate) struct DirectedComponents {
    parents: Vec<usize>,
}

impl DirectedComponents {
    /// Start with one singleton for each original ID.
    pub(crate) fn new(count: usize) -> Self {
        Self {
            parents: (0..count).collect(),
        }
    }

    /// Number of IDs, including those never joined to another component.
    pub(crate) const fn len(&self) -> usize {
        self.parents.len()
    }

    /// Merge the source component into the destination, returning whether they differed.
    pub(crate) fn join_into(&mut self, destination: usize, source: usize) -> bool {
        let destination = self.representative(destination);
        let source = self.representative(source);
        self.link_roots(destination, source)
    }

    /// Merge in destination/source lookup order, charging each lookup entry and path advance.
    pub(crate) fn join_into_with_work(
        &mut self,
        destination: usize,
        source: usize,
        work: &mut impl Work,
    ) -> Result<bool> {
        let destination = self.representative_with_work(destination, work)?;
        let source = self.representative_with_work(source, work)?;
        Ok(self.link_roots(destination, source))
    }

    /// Join from source to destination when both endpoint lookups are already
    /// budgeted. Visit the source path first and charge each rewrite in order.
    /// Return false for an existing connection; an interrupted lookup never
    /// links the roots, though earlier charged path halvings remain applied.
    pub(crate) fn join_charging_rewrites(
        &mut self,
        source: usize,
        destination: usize,
        work: &mut impl Work,
    ) -> Result<bool> {
        let source = self.halve_path(source, || work.charge_into_error(1))?;
        let destination = self.halve_path(destination, || work.charge_into_error(1))?;
        Ok(self.link_roots(destination, source))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "only representative lookups on this forest supply the root IDs"
    )]
    fn link_roots(&mut self, destination: usize, source: usize) -> bool {
        if destination == source {
            return false;
        }
        self.parents[source] = destination;
        true
    }

    /// Find the current representative of an admitted ID, halving the path.
    pub(crate) fn representative(&mut self, node: usize) -> usize {
        match self.halve_path(node, || Ok::<_, Infallible>(())) {
            Ok(root) => root,
            Err(never) => match never {},
        }
    }

    /// Find a representative, charging entry and every rewrite before progress.
    pub(crate) fn representative_with_work(
        &mut self,
        node: usize,
        work: &mut impl Work,
    ) -> Result<usize> {
        work.charge_into_error(1)?;
        self.halve_path(node, || work.charge_into_error(1))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "admitted ID and each successor are from the same dense parent table"
    )]
    fn halve_path<E>(
        &mut self,
        mut node: usize,
        mut charge: impl FnMut() -> core::result::Result<(), E>,
    ) -> core::result::Result<usize, E> {
        loop {
            let parent = self.parents[node];
            if parent == node {
                return Ok(node);
            }
            charge()?;
            let grandparent = self.parents[parent];
            self.parents[node] = grandparent;
            node = grandparent;
        }
    }

    /// Publish every representative in original ID order, reusing the forest.
    pub(crate) fn into_representatives(self) -> Vec<usize> {
        let count = self.len();
        self.into_representatives_for(0..count)
    }

    /// Publish representatives for the set entries in this forest's aligned mask.
    /// Unset entries do not describe final membership and must not be read.
    pub(crate) fn into_masked_representatives(self, mask: &[bool]) -> Vec<usize> {
        debug_assert_eq!(self.len(), mask.len(), "mask is issued with this forest");
        self.into_representatives_for(
            mask.iter()
                .enumerate()
                .filter_map(|(id, &selected)| selected.then_some(id)),
        )
    }

    fn into_representatives_for(mut self, ids: impl Iterator<Item = usize>) -> Vec<usize> {
        for node in ids {
            let root = self.representative(node);
            self.store_representative(node, root);
        }
        self.parents
    }

    /// Publish every representative in original ID order using the metered lookup.
    pub(crate) fn into_representatives_with_work(
        mut self,
        work: &mut impl Work,
    ) -> Result<Vec<usize>> {
        for node in 0..self.len() {
            let root = self.representative_with_work(node, work)?;
            self.store_representative(node, root);
        }
        Ok(self.parents)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the publication pass visits each ordinal in this forest"
    )]
    fn store_representative(&mut self, node: usize, representative: usize) {
        self.parents[node] = representative;
    }
}

#[cfg(test)]
mod tests {
    use super::DirectedComponents;

    #[test]
    fn destination_identity_survives_joins_and_publication() {
        let mut forest = DirectedComponents::new(6);
        assert!(forest.join_into(4, 3));
        assert!(forest.join_into(3, 0));
        assert!(!forest.join_into(0, 4));
        assert!(forest.join_into(2, 3));
        assert_eq!(forest.into_representatives(), [2, 1, 2, 2, 2, 5]);
    }

    #[test]
    fn precharged_join_visits_source_before_destination_without_publishing_on_failure() {
        let mut forest = DirectedComponents::new(6);
        for [destination, source] in [[1, 0], [2, 1], [4, 3], [5, 4]] {
            assert!(forest.join_into(destination, source));
        }
        let mut work = crate::geometry::RecordingWork::with_remaining("quotient", 1).unwrap();
        forest.join_charging_rewrites(0, 3, &mut work).unwrap_err();
        assert_eq!(work.attempted, [1, 1]);
        assert_eq!(work.accepted, [1]);
        assert_eq!(forest.parents, [2, 2, 2, 4, 5, 5]);

        let mut work = crate::geometry::RecordingWork::with_remaining("quotient", 2).unwrap();
        assert!(forest.join_charging_rewrites(0, 3, &mut work).unwrap());
        assert_eq!(work.accepted, [1, 1]);
        assert_eq!(forest.into_representatives(), [5; 6]);
    }

    #[test]
    fn interrupted_path_halving_does_not_publish_an_uncharged_link() {
        let mut forest = DirectedComponents::new(5);
        for [destination, source] in [[3, 4], [2, 3], [1, 2]] {
            forest.join_into(destination, source);
        }
        let original = forest.parents.clone();
        assert_eq!(forest.halve_path(4, || Err(())), Err(()));
        assert_eq!(forest.parents, original);

        let mut advances = 0_u8;
        assert_eq!(
            forest.halve_path(4, || {
                advances = advances.wrapping_add(1);
                Ok::<_, ()>(())
            }),
            Ok(1)
        );
        assert_eq!(advances, 2);
    }
}
