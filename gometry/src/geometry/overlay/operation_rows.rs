//! Operation-level row pairing and first-present group admission, independent of topology.

use crate::geometry::storage::{ArrayRows, ShapeRow};

/// Pair two length-admitted arrays. A missing operand suppresses the pair; an
/// Empty or Full operand is an ordinary present geometry. Both cursors advance
/// in logical order, including through compact nullable storage and gathers.
pub(crate) fn paired_rows<'a, 'b>(
    left: &'a ArrayRows,
    right: &'b ArrayRows,
) -> impl ExactSizeIterator<Item = Option<(ShapeRow<'a>, ShapeRow<'b>)>> {
    debug_assert_eq!(left.len(), right.len());
    left.logical_rows()
        .zip(right.logical_rows())
        .map(|(left, right)| {
            let (_, left) = left.present()?;
            let (_, right) = right.present()?;
            Some((left, right))
        })
}

/// Key representatives and nonempty groups in order of first present member.
/// Key equivalence belongs to the caller (e.g. Python equality or native IDs).
pub(crate) struct OverlayGroups<K, T>(Vec<(K, Vec<T>)>);

impl<K, T> OverlayGroups<K, T> {
    pub(crate) const fn new() -> Self {
        Self(Vec::new())
    }

    pub(crate) const fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.0.iter().map(|(key, _)| key)
    }

    pub(crate) fn key(&self, index: usize) -> &K {
        &self
            .0
            .get(index)
            .expect("previously admitted group index")
            .0
    }

    /// Append a present member to a previously admitted group.
    pub(crate) fn append(&mut self, index: usize, row: T) {
        self.0
            .get_mut(index)
            .expect("previously admitted group index")
            .1
            .push(row);
    }

    /// Admit a new key with its first present member, returning its group index.
    pub(crate) fn insert(&mut self, key: K, row: T) -> usize {
        let index = self.len();
        self.0.push((key, vec![row]));
        index
    }

    /// Stage the entire output privately and return it with the parallel keys
    /// only when all groups succeed. The callback receives the destination group
    /// index even when earlier source rows were missing.
    pub(crate) fn try_fold<O, E>(
        self,
        mut output: O,
        mut push: impl FnMut(&mut O, usize, &[T]) -> Result<(), E>,
    ) -> Result<(O, Vec<K>), E> {
        let mut keys = Vec::with_capacity(self.len());
        for (index, (key, rows)) in self.0.into_iter().enumerate() {
            push(&mut output, index, &rows)?;
            keys.push(key);
        }
        Ok((output, keys))
    }
}
