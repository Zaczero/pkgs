//! Inline-first map keyed by HTTP/2 [`StreamId`].
//!
//! Most HTTP/2 connections carry a single active stream at a time. Keeping one
//! `(StreamId, V)` slot inline eliminates the backing `HashMap` heap allocation
//! on the single-stream fast path while spilling transparently to a
//! multiplicative-hashed `HashMap` once concurrent streams overlap.

use std::collections::{HashMap, hash_map};
use std::hash::{BuildHasherDefault, Hasher};
use std::mem;

use crate::h2::frame::StreamId;

type OverflowStreamMap<V> = HashMap<StreamId, V, BuildHasherDefault<StreamIdHasher>>;

/// Hasher for peer-chosen HTTP/2 stream identifiers.
///
/// An identity hash is tempting for a `u32` key, but the peer picks these:
/// hashbrown takes its 7-bit control byte from the *top* of the hash, so an
/// identity hash leaves it permanently zero and every SIMD group match hits,
/// and a client numbering its streams `1, 65537, 131073, ...` lands every entry
/// in one bucket chain. `max_concurrent_streams` bounds the damage, so this is
/// an amplifier rather than a vulnerability -- but the key is not trusted, and
/// one multiply restores both the control byte and the bucket spread.
#[derive(Default)]
struct StreamIdHasher(u64);

impl Hasher for StreamIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("stream-map keys hash themselves as a single integer")
    }

    fn write_u32(&mut self, value: u32) {
        self.0 = u64::from(value).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

/// Per-connection stream-keyed map with one inline slot and a lazy overflow map.
///
/// Invariant: any [`StreamId`] appears in at most one of `first` or `others`,
/// never both.
///
/// Per-connection containers start empty and spill only when two streams are
/// live at the same time. Reserving up front for even a handful of streams
/// measured 17 KB of resident memory per idle connection because entries are
/// large; keeping one slot inline avoids even the first heap allocation on
/// single-stream traffic.
#[derive(Debug)]
pub(super) struct InlineStreamMap<V> {
    first: Option<(StreamId, V)>,
    others: OverflowStreamMap<V>,
}

impl<V> Default for InlineStreamMap<V> {
    fn default() -> Self {
        Self::new()
    }
}

pub(super) enum OccupiedStreamEntry<'a, V> {
    First(&'a mut Option<(StreamId, V)>),
    Other(hash_map::OccupiedEntry<'a, StreamId, V>),
}

impl<V> OccupiedStreamEntry<'_, V> {
    #[inline]
    pub(super) fn get(&self) -> &V {
        match self {
            Self::First(slot) => &slot.as_ref().expect("occupied inline stream slot").1,
            Self::Other(entry) => entry.get(),
        }
    }

    #[inline]
    pub(super) fn get_mut(&mut self) -> &mut V {
        match self {
            Self::First(slot) => &mut slot.as_mut().expect("occupied inline stream slot").1,
            Self::Other(entry) => entry.get_mut(),
        }
    }

    #[inline]
    pub(super) fn remove(self) -> V {
        match self {
            Self::First(slot) => slot.take().expect("occupied inline stream slot").1,
            Self::Other(entry) => entry.remove(),
        }
    }
}

impl<V> InlineStreamMap<V> {
    pub(super) fn new() -> Self {
        Self {
            first: None,
            others: HashMap::with_hasher(BuildHasherDefault::default()),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        usize::from(self.first.is_some())
            .checked_add(self.others.len())
            .expect("stream map length fits usize")
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.first.is_none() && self.others.is_empty()
    }

    #[inline]
    pub(super) fn get(&self, id: StreamId) -> Option<&V> {
        if let Some((first, value)) = &self.first
            && *first == id
        {
            return Some(value);
        }
        if self.others.is_empty() {
            return None;
        }
        self.others.get(&id)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, id: StreamId) -> Option<&mut V> {
        if let Some((first, value)) = &mut self.first
            && *first == id
        {
            return Some(value);
        }
        if self.others.is_empty() {
            return None;
        }
        self.others.get_mut(&id)
    }

    #[inline]
    pub(super) fn contains_key(&self, id: StreamId) -> bool {
        self.get(id).is_some()
    }

    pub(super) fn insert(&mut self, id: StreamId, value: V) -> Option<V> {
        if let Some((first, existing)) = &mut self.first
            && *first == id
        {
            return Some(mem::replace(existing, value));
        }
        if self.first.is_none() {
            if let Some(existing) = self.others.get_mut(&id) {
                return Some(mem::replace(existing, value));
            }
            self.first = Some((id, value));
            return None;
        }
        self.others.insert(id, value)
    }

    pub(super) fn get_or_insert_with(
        &mut self,
        id: StreamId,
        create: impl FnOnce() -> V,
    ) -> &mut V {
        if let Some((first, _)) = &self.first
            && *first == id
        {
            return &mut self.first.as_mut().expect("inline stream matched").1;
        }
        if self.first.is_none() {
            // A vacant entry could grow the overflow table just to refill the inline slot.
            return match self.others.get_mut(&id) {
                Some(value) => value,
                None => &mut self.first.insert((id, create())).1,
            };
        }
        self.others.entry(id).or_insert_with(create)
    }

    pub(super) fn occupied(&mut self, id: StreamId) -> Option<OccupiedStreamEntry<'_, V>> {
        if self.first.as_ref().is_some_and(|(first, _)| *first == id) {
            return Some(OccupiedStreamEntry::First(&mut self.first));
        }
        if self.others.is_empty() {
            return None;
        }
        match self.others.entry(id) {
            hash_map::Entry::Occupied(entry) => Some(OccupiedStreamEntry::Other(entry)),
            hash_map::Entry::Vacant(_) => None,
        }
    }

    #[inline]
    pub(super) fn remove(&mut self, id: StreamId) -> Option<V> {
        if let Some((_, value)) = self.first.take_if(|(first, _)| *first == id) {
            return Some(value);
        }
        if self.others.is_empty() {
            return None;
        }
        self.others.remove(&id)
    }

    pub(super) fn clear(&mut self) {
        self.first = None;
        self.others.clear();
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &StreamId> {
        self.first
            .iter()
            .map(|(id, _)| id)
            .chain(self.others.keys())
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.first
            .iter()
            .map(|(_, value)| value)
            .chain(self.others.values())
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.first
            .iter_mut()
            .map(|(_, value)| value)
            .chain(self.others.values_mut())
    }

    pub(super) fn drain(&mut self) -> impl Iterator<Item = (StreamId, V)> {
        self.first.take().into_iter().chain(self.others.drain())
    }

    pub(super) fn into_values(self) -> impl Iterator<Item = V> {
        self.first
            .into_iter()
            .map(|(_, value)| value)
            .chain(self.others.into_values())
    }
}

#[cfg(test)]
mod tests {
    use super::InlineStreamMap;
    use crate::h2::frame::StreamId;

    fn sid(raw: u32) -> StreamId {
        StreamId::new(raw).expect("non-zero stream id")
    }

    #[test]
    fn single_stream_stays_inline_without_overflow_allocation() {
        let mut map = InlineStreamMap::new();
        assert!(map.is_empty());
        assert_eq!(map.len(), 0);

        assert_eq!(map.insert(sid(1), "one"), None);
        assert_eq!(map.others.capacity(), 0);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(sid(1)), Some(&"one"));

        assert_eq!(map.insert(sid(1), "updated"), Some("one"));
        assert_eq!(map.others.capacity(), 0);
        assert_eq!(map.get(sid(1)), Some(&"updated"));

        assert_eq!(map.remove(sid(1)), Some("updated"));
        assert!(map.is_empty());
        assert_eq!(map.others.capacity(), 0);
    }

    #[test]
    fn overflow_preserves_uniqueness_across_inline_and_map_slots() {
        let mut map = InlineStreamMap::new();
        assert_eq!(map.insert(sid(1), 10), None);
        assert_eq!(map.insert(sid(3), 30), None);
        assert_eq!(map.len(), 2);

        assert_eq!(map.remove(sid(5)), None);
        assert_eq!(map.remove(sid(3)), Some(30));
        assert_eq!(map.get(sid(1)), Some(&10));
        assert_eq!(map.insert(sid(3), 30), None);

        // Removing the inline slot leaves sid(3) in `others`; updating or
        // get_or_insert_with on sid(3) must not create a duplicate in `first`.
        assert_eq!(map.remove(sid(1)), Some(10));
        assert_eq!(map.len(), 1);
        assert_eq!(map.insert(sid(3), 33), Some(30));
        assert_eq!(map.len(), 1);
        assert_eq!(*map.get_or_insert_with(sid(3), || 999), 33);
        assert_eq!(map.len(), 1);

        // A new key reuses the empty inline slot cleanly.
        assert_eq!(*map.get_or_insert_with(sid(5), || 50), 50);
        assert_eq!(map.len(), 2);

        let mut entry = map.occupied(sid(5)).expect("inline occupied entry");
        *entry.get_mut() = 55;
        assert_eq!(entry.remove(), 55);
        assert_eq!(map.len(), 1);

        let entry = map.occupied(sid(3)).expect("overflow occupied entry");
        assert_eq!(*entry.get(), 33);
        assert_eq!(entry.remove(), 33);
        assert!(map.is_empty());
    }

    #[test]
    fn iterators_and_drain_cover_both_storage_tiers() {
        let mut map = InlineStreamMap::new();
        map.insert(sid(1), 1);
        map.insert(sid(3), 3);
        map.insert(sid(5), 5);

        for value in map.values_mut() {
            *value *= 10;
        }
        let mut drained: Vec<_> = map.drain().collect();
        drained.sort_unstable_by_key(|(id, _)| *id);
        assert_eq!(drained, vec![(sid(1), 10), (sid(3), 30), (sid(5), 50)]);
        assert!(map.is_empty());

        map.insert(sid(7), 7);
        map.insert(sid(9), 9);
        let mut values: Vec<_> = map.into_values().collect();
        values.sort_unstable();
        assert_eq!(values, vec![7, 9]);
    }
}
