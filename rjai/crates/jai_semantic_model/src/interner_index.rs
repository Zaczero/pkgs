//! Reverse lookup indexes for live interning and selected record projections.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

/// Live inserts must detach only the edited path after a capture. Selected
/// projections usually read only by ID. If a projection needs reverse lookup,
/// build it from the exact selected slots. A cold projection (or a clone of
/// one) pays no cache allocation; clones of a populated index share its map.
#[derive(Clone, Debug)]
pub(crate) enum InternerIndex<K: Ord, V> {
    Live(imbl::OrdMap<K, V>),
    Projected(OnceLock<Arc<BTreeMap<K, V>>>),
}

impl<K: Ord, V> Default for InternerIndex<K, V> {
    fn default() -> Self {
        Self::Live(imbl::OrdMap::new())
    }
}

impl<K: Ord + Clone, V: Clone> InternerIndex<K, V> {
    pub(crate) fn projected() -> Self {
        Self::Projected(OnceLock::new())
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Live(entries) => entries.len(),
            Self::Projected(entries) => entries.get().map_or(0, |entries| entries.len()),
        }
    }

    pub(crate) fn get<Q: Ord + ?Sized>(
        &self,
        key: &Q,
        project: impl FnOnce() -> BTreeMap<K, V>,
    ) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        match self {
            Self::Live(entries) => entries.get(key),
            Self::Projected(entries) => entries.get_or_init(|| Arc::new(project())).get(key),
        }
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        match self {
            Self::Live(entries) => {
                entries.insert(key, value);
            },
            Self::Projected(entries) => {
                let loaded = entries
                    .get_mut()
                    .expect("interning checked the existing index before appending");
                Arc::make_mut(loaded).insert(key, value);
            },
        }
    }

    pub(crate) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
    {
        match self {
            Self::Live(entries) => {
                entries.remove(key);
            },
            Self::Projected(entries) => {
                if let Some(entries) = entries.get_mut() {
                    Arc::make_mut(entries).remove(key);
                }
            },
        }
    }

    pub(crate) fn find_map<T>(
        &self,
        project: impl FnOnce() -> BTreeMap<K, V>,
        mut f: impl FnMut(&K, &V) -> Option<T>,
    ) -> Option<T> {
        match self {
            Self::Live(entries) => entries.iter().find_map(|(k, v)| f(k, v)),
            Self::Projected(entries) => entries
                .get_or_init(|| Arc::new(project()))
                .iter()
                .find_map(|(k, v)| f(k, v)),
        }
    }
}
