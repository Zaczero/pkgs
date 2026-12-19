//! Values that carry an exact revision of their own content.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};

/// The next revision in the one process-wide sequence. A table restored
/// wholesale from an earlier copy would otherwise let a later mutation repeat
/// a revision that derived state was already keyed on.
pub fn next_revision() -> u64 {
    static REVISION: AtomicU64 = AtomicU64::new(1);
    REVISION.fetch_add(1, Ordering::Relaxed)
}

/// A value whose revision changes whenever its content does, so state
/// derived from it can be keyed on [`Revised::revision`] instead of on
/// callers remembering to invalidate it.
///
/// Reads go through `Deref`; every write goes through a method here or
/// through [`Revised::edit`]. A clone keeps the revision of the content it
/// copied, so restoring that clone restores a revision whose content is
/// exactly what it was.
#[derive(Clone, Debug)]
pub struct Revised<T> {
    value: T,
    revision: u64,
}

impl<T> Revised<T> {
    pub fn new(value: T) -> Self {
        Self {
            value,
            revision: next_revision(),
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Mutable access to the whole value. Advancing the revision before the
    /// borrow is exact: nothing can observe the value until the borrow ends.
    pub fn edit(&mut self) -> &mut T {
        self.touch();
        &mut self.value
    }

    pub fn into_inner(self) -> T {
        self.value
    }

    fn touch(&mut self) {
        self.revision = next_revision();
    }
}

impl<T: Default> Default for Revised<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> From<T> for Revised<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

impl<T> Deref for Revised<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

/// Equal when the content is; the revision records edit history.
impl<T: PartialEq> PartialEq for Revised<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: Eq> Eq for Revised<T> {}

impl<'a, T> IntoIterator for &'a Revised<T>
where
    &'a T: IntoIterator,
{
    type Item = <&'a T as IntoIterator>::Item;
    type IntoIter = <&'a T as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        (&self.value).into_iter()
    }
}

impl<K: Ord, V: PartialEq> Revised<BTreeMap<K, V>> {
    /// Rewriting a key with an equal value changes nothing derived from the
    /// map, so it keeps the revision.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let previous = match self.value.entry(key) {
            btree_map::Entry::Vacant(entry) => {
                entry.insert(value);
                None
            },
            btree_map::Entry::Occupied(entry) if *entry.get() == value => return Some(value),
            btree_map::Entry::Occupied(mut entry) => Some(entry.insert(value)),
        };
        self.touch();
        previous
    }
}

impl<K: Ord, V> Revised<BTreeMap<K, V>> {
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        let removed = self.value.remove(key);
        if removed.is_some() {
            self.touch();
        }
        removed
    }

    pub fn entry(&mut self, key: K) -> btree_map::Entry<'_, K, V> {
        self.edit().entry(key)
    }

    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.edit().get_mut(key)
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let before = self.value.len();
        self.value.retain(|key, value| keep(key, value));
        if self.value.len() != before {
            self.touch();
        }
    }

    pub fn clear(&mut self) {
        if !self.value.is_empty() {
            self.value.clear();
            self.touch();
        }
    }
}

impl<K: Ord, V> Extend<(K, V)> for Revised<BTreeMap<K, V>> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, entries: I) {
        self.edit().extend(entries);
    }
}

impl<T: Ord> Revised<BTreeSet<T>> {
    pub fn insert(&mut self, value: T) -> bool {
        let inserted = self.value.insert(value);
        if inserted {
            self.touch();
        }
        inserted
    }

    pub fn remove<Q>(&mut self, value: &Q) -> bool
    where
        T: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        let removed = self.value.remove(value);
        if removed {
            self.touch();
        }
        removed
    }
}

impl<T: Ord> Extend<T> for Revised<BTreeSet<T>> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, values: I) {
        self.edit().extend(values);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revision_advances_exactly_when_content_changes() {
        let mut map = Revised::<BTreeMap<u32, u32>>::default();
        let empty = map.revision();
        map.insert(1, 10);
        let inserted = map.revision();
        assert_ne!(inserted, empty);
        map.insert(1, 10);
        assert_eq!(map.revision(), inserted, "an equal rewrite changes nothing");
        map.insert(1, 11);
        assert_ne!(map.revision(), inserted);
        let rewritten = map.revision();
        assert_eq!(map.remove(&2), None);
        map.retain(|_, _| true);
        assert_eq!(
            map.revision(),
            rewritten,
            "no-op removals keep the revision"
        );
        map.remove(&1);
        assert_ne!(map.revision(), rewritten);
    }

    #[test]
    fn restoring_a_copy_never_lets_a_later_edit_repeat_a_revision() {
        let mut map = Revised::<BTreeMap<u32, u32>>::default();
        let saved = map.clone();
        map.insert(1, 10);
        let abandoned = map.revision();
        map = saved;
        map.insert(2, 20);
        assert_ne!(map.revision(), abandoned);
    }
}
