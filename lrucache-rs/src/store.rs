//! Python-free slab, hash index and doubly linked recency order.
//!
//! Reference positions use the same slab indices. Only membership and value
//! changes advance the revision; recency-only reads must not invalidate an
//! equality callback's enclosing lookup.

use core::num::niche_types::U32NotAllOnes;
use std::iter;
use std::num::NonZeroU32;

use hashbrown::HashTable;
use pyo3::ffi::Py_hash_t;

pub(crate) type Slot = U32NotAllOnes;

pub(crate) const MAX_CAPACITY: usize = (u32::MAX - 1) as usize;

#[cfg(kani)]
mod proofs;

/// Bijective 64-bit SplitMix64 finalizer so sequential or stride-shaped Python
/// integer hashes (`hash(n) == n`) spread evenly across SwissTable's top-7-bit
/// `h2` control tags and bucket indices while `Node.hash` retains raw `Py_hash_t`.
#[inline]
const fn mix_hash(hash: Py_hash_t) -> u64 {
    let mut z = (hash as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Clone, Copy)]
struct Node {
    hash: Py_hash_t,
    prev: Option<Slot>,
    // Occupied nodes link recency order; vacant nodes link the free list.
    next: Option<Slot>,
}

pub(crate) struct Store {
    table: HashTable<Slot>,
    nodes: Box<[Node]>,
    free: Option<Slot>,
    recency: Option<(Slot, Slot)>,
    len: u32,
    /// Cyclic mutation token for detecting changes across Python callbacks, not a total.
    revision: u64,
}

impl Store {
    pub(crate) fn new(maxsize: NonZeroU32) -> Self {
        let cap = maxsize.get();
        let nodes: Box<[_]> = (1..cap)
            .map(Slot::new)
            .chain(iter::once(None))
            .map(|next| Node {
                hash: 0,
                prev: None,
                next,
            })
            .collect();
        Self {
            table: HashTable::with_capacity(cap as usize),
            nodes,
            free: Slot::new(0),
            recency: None,
            len: 0,
            revision: 0,
        }
    }

    pub(crate) const fn len(&self) -> usize {
        self.len as usize
    }

    pub(crate) const fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn heap_size_bytes(&self) -> usize {
        self.nodes
            .len()
            .saturating_mul(std::mem::size_of::<Node>())
            .saturating_add(self.table.allocation_size())
    }

    pub(crate) fn candidates(&self, hash: Py_hash_t) -> impl Iterator<Item = Slot> + '_ {
        self.table
            .iter_hash(mix_hash(hash))
            .copied()
            .filter(move |&idx| self.node(idx).hash == hash)
    }

    pub(crate) fn indices(&self) -> impl ExactSizeIterator<Item = Slot> + '_ {
        let mut idx = self.lru();
        std::iter::repeat_with(move || {
            let current = idx.expect("one recency slot per live entry");
            idx = self.node(current).prev;
            current
        })
        .take(self.len())
    }

    pub(crate) fn touch(&mut self, idx: Slot) {
        let (head, _) = self.recency.expect("touched entry lives in recency order");
        if head == idx {
            return;
        }
        let Node { prev, next, .. } = *self.node(idx);
        self.unlink(prev, next);
        let (head, tail) = self.recency.expect("a non-head entry has a predecessor");
        self.node_mut(idx).prev = None;
        self.node_mut(idx).next = Some(head);
        self.node_mut(head).prev = Some(idx);
        self.recency = Some((idx, tail));
    }

    pub(crate) fn changed_value(&mut self, idx: Slot) {
        self.touch(idx);
        self.revision = self.revision.wrapping_add(1);
    }

    pub(crate) const fn lru(&self) -> Option<Slot> {
        match self.recency {
            Some((_, tail)) => Some(tail),
            None => None,
        }
    }

    pub(crate) fn is_full(&self) -> bool {
        self.len() == self.nodes.len()
    }

    #[cfg(any(debug_assertions, kani))]
    pub(crate) fn insertion_slot(&self) -> Slot {
        if self.is_full() {
            self.lru().expect("full store has a tail")
        } else {
            self.free.expect("free slot below capacity")
        }
    }

    pub(crate) fn insert(&mut self, hash: Py_hash_t) -> Slot {
        let idx = self.free.expect("free slot after admission or eviction");
        self.free = self.node(idx).next;
        let head = self.recency.map(|(head, _)| head);
        *self.node_mut(idx) = Node {
            hash,
            prev: None,
            next: head,
        };
        self.recency = if let Some((head, tail)) = self.recency {
            self.node_mut(head).prev = Some(idx);
            Some((idx, tail))
        } else {
            Some((idx, idx))
        };
        self.len = self.len.checked_add(1).expect("live entries fit the slab");
        let nodes = &self.nodes;
        self.table.insert_unique(mix_hash(hash), idx, |&stored| {
            mix_hash(
                nodes
                    .get(stored.as_inner() as usize)
                    .expect("occupied table index")
                    .hash,
            )
        });
        self.revision = self.revision.wrapping_add(1);
        idx
    }

    pub(crate) fn replace_lru(&mut self, hash: Py_hash_t) -> Slot {
        debug_assert!(self.is_full(), "replace_lru requires a full store");
        let (head, idx) = self.recency.expect("full store has a tail");
        let old_hash = self.node(idx).hash;
        if old_hash != hash {
            self.table
                .find_entry(mix_hash(old_hash), |&stored| stored == idx)
                .expect("occupied slot in hash index")
                .remove();
            self.node_mut(idx).hash = hash;
            let nodes = &self.nodes;
            self.table.insert_unique(mix_hash(hash), idx, |&stored| {
                mix_hash(
                    nodes
                        .get(stored.as_inner() as usize)
                        .expect("occupied table index")
                        .hash,
                )
            });
        }
        if head != idx {
            let new_tail = self
                .node(idx)
                .prev
                .expect("multi-entry tail has a predecessor");
            self.node_mut(new_tail).next = None;
            self.node_mut(idx).prev = None;
            self.node_mut(idx).next = Some(head);
            self.node_mut(head).prev = Some(idx);
            self.recency = Some((idx, new_tail));
        }
        self.revision = self.revision.wrapping_add(1);
        idx
    }

    pub(crate) fn remove(&mut self, idx: Slot) {
        let Node { hash, prev, next } = *self.node(idx);
        self.table
            .find_entry(mix_hash(hash), |&stored| stored == idx)
            .expect("occupied slot in hash index")
            .remove();
        self.unlink(prev, next);
        self.node_mut(idx).next = self.free;
        self.free = Some(idx);
        self.len = self.len.checked_sub(1).expect("removed slot was occupied");
        self.revision = self.revision.wrapping_add(1);
    }

    pub(crate) fn clear(&mut self) {
        if let Some((head, tail)) = self.recency.take() {
            // The live chain is already linked head-to-tail. Splice it onto
            // the vacant chain without visiting or rewriting every live node.
            self.node_mut(tail).next = self.free;
            self.free = Some(head);
        }
        if self.len > 0 {
            self.table.clear();
            self.len = 0;
        }
        self.revision = self.revision.wrapping_add(1);
    }

    fn node(&self, idx: Slot) -> &Node {
        self.nodes.get(idx.as_inner() as usize).expect("slab index")
    }

    fn node_mut(&mut self, idx: Slot) -> &mut Node {
        self.nodes
            .get_mut(idx.as_inner() as usize)
            .expect("slab index")
    }

    fn unlink(&mut self, prev: Option<Slot>, next: Option<Slot>) {
        if let Some(prev) = prev {
            self.node_mut(prev).next = next;
        }
        if let Some(next) = next {
            self.node_mut(next).prev = prev;
        }
        self.recency = match (prev, next, self.recency) {
            (None, None, _) => None,
            (None, Some(new_head), Some((_, tail))) => Some((new_head, tail)),
            (Some(new_tail), None, Some((head, _))) => Some((head, new_tail)),
            (Some(_), Some(_), current) => current,
            (_, _, None) => unreachable!("unlinked node belongs to a nonempty recency chain"),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replace_lru_single_capacity_reuses_slot_in_place() {
        let mut store = Store::new(NonZeroU32::new(1).expect("nonzero"));
        let first = store.insert(11);
        let rev_before = store.revision();
        assert!(store.is_full());

        let replaced = store.replace_lru(29);
        assert_eq!(replaced, first);
        assert_eq!(store.len(), 1);
        assert!(store.free.is_none());
        assert_eq!(store.revision(), rev_before.wrapping_add(1));
        assert_eq!(store.candidates(11).collect::<Vec<_>>(), Vec::new());
        assert_eq!(store.candidates(29).collect::<Vec<_>>(), vec![first]);
        assert_eq!(store.indices().collect::<Vec<_>>(), vec![first]);

        let same_hash = store.replace_lru(29);
        assert_eq!(same_hash, first);
        assert_eq!(store.revision(), rev_before.wrapping_add(2));
        assert_eq!(store.candidates(29).collect::<Vec<_>>(), vec![first]);
    }

    #[test]
    fn replace_lru_multi_capacity_moves_tail_to_head() {
        let mut store = Store::new(NonZeroU32::new(3).expect("nonzero"));
        let s0 = store.insert(10);
        let s1 = store.insert(20);
        let s2 = store.insert(30);
        assert_eq!(store.indices().collect::<Vec<_>>(), vec![s0, s1, s2]);

        let rev_before = store.revision();
        let replaced = store.replace_lru(40);
        assert_eq!(replaced, s0);
        assert_eq!(store.len(), 3);
        assert!(store.free.is_none());
        assert_eq!(store.revision(), rev_before.wrapping_add(1));
        assert_eq!(store.indices().collect::<Vec<_>>(), vec![s1, s2, s0]);
        assert_eq!(store.candidates(10).collect::<Vec<_>>(), Vec::new());
        assert_eq!(store.candidates(40).collect::<Vec<_>>(), vec![s0]);

        // Capacity 2 exercises the `new_tail == head` transition.
        let mut pair = Store::new(NonZeroU32::new(2).expect("nonzero"));
        let p0 = pair.insert(1);
        let p1 = pair.insert(2);
        let next = pair.replace_lru(3);
        assert_eq!(next, p0);
        assert_eq!(pair.indices().collect::<Vec<_>>(), vec![p1, p0]);
        assert_eq!(pair.lru(), Some(p1));
    }
}
