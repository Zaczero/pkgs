//! Droppable, write-once storage with nonblocking reads, plus sharded interning.

use std::sync::{Mutex, OnceLock};

use hashbrown::HashTable;

const BUCKETS: usize = 26;
// Eight buckets cover 255 * FIRST_BUCKET slots without a directory allocation
// or an extra publication check. Keep the remaining descriptors out of each
// shard until a write needs one; the split does not affect slot numbering.
const INLINE_BUCKETS: usize = 8;
type Bucket<T> = OnceLock<Box<[OnceLock<T>]>>;
type Overflow<T> = [Bucket<T>; BUCKETS - INLINE_BUCKETS];

const SHARD_BITS: u32 = 4;
const SHARDS: usize = 1 << SHARD_BITS;
const SHARD_MASK: u32 = SHARDS as u32 - 1;

/// Stable storage for individually published entries. Buckets contain `FIRST_BUCKET`, twice that,
/// and so on and are allocated only on first write. Prefer dense slot
/// assignment: a write at an arbitrary large slot can allocate a large bucket.
/// Dropping the slab drops every published entry.
pub struct ChunkedOnceTable<T, const FIRST_BUCKET: u32 = 64> {
    buckets: [Bucket<T>; INLINE_BUCKETS],
    overflow: OnceLock<Box<Overflow<T>>>,
}

impl<T, const FIRST_BUCKET: u32> ChunkedOnceTable<T, FIRST_BUCKET> {
    /// Number of supported slots, including unallocated buckets.
    pub const CAPACITY: u32 = {
        let upper = (FIRST_BUCKET as u64) << BUCKETS;
        let upper = if upper > 1_u64 << 32 {
            1_u64 << 32
        } else {
            upper
        };
        (upper - FIRST_BUCKET as u64) as u32
    };

    pub const fn new() -> Self {
        assert!(FIRST_BUCKET.is_power_of_two());
        Self {
            buckets: [const { OnceLock::new() }; INLINE_BUCKETS],
            overflow: OnceLock::new(),
        }
    }

    #[inline]
    fn location(slot: u32) -> Option<(usize, usize)> {
        if slot >= Self::CAPACITY {
            return None;
        }
        let shifted = slot.checked_add(FIRST_BUCKET)?;
        let bucket = (shifted.ilog2() - FIRST_BUCKET.ilog2()) as usize;
        let offset = shifted - (FIRST_BUCKET << bucket);
        Some((bucket, offset as usize))
    }

    /// Wait-free lookup, even while the bucket or slot is being initialized.
    #[inline]
    pub fn get(&self, slot: u32) -> Option<&T> {
        let (bucket, offset) = Self::location(slot)?;
        let entries = if bucket < INLINE_BUCKETS {
            &self.buckets[bucket]
        } else {
            &self.overflow.get()?[bucket - INLINE_BUCKETS]
        };
        entries.get()?[offset].get()
    }

    fn cell(&self, slot: u32) -> &OnceLock<T> {
        let (bucket, offset) = Self::location(slot).expect("slab slot overflow");
        let descriptor = if bucket < INLINE_BUCKETS {
            &self.buckets[bucket]
        } else {
            let overflow = self
                .overflow
                .get_or_init(|| Box::new([const { OnceLock::new() }; BUCKETS - INLINE_BUCKETS]));
            &overflow[bucket - INLINE_BUCKETS]
        };
        let entries = descriptor.get_or_init(|| {
            (0..FIRST_BUCKET << bucket)
                .map(|_| OnceLock::new())
                .collect()
        });
        &entries[offset]
    }

    /// Run at most one initializer at a time for this slot. A failure leaves
    /// it available for retry. Initializers must not depend on their own slot,
    /// even indirectly. Like `insert`, panics outside `CAPACITY`.
    pub fn get_or_try_init<E>(
        &self,
        slot: u32,
        init: impl FnOnce() -> Result<T, E>,
    ) -> Result<&T, E> {
        self.cell(slot).get_or_try_init(init)
    }

    /// Publish at a supported slot. If already published, return the rejected
    /// value and leave the original in place. Panics outside `CAPACITY`.
    pub fn insert(&self, slot: u32, value: T) -> Result<(), T> {
        self.cell(slot).set(value)
    }
}

impl<T, const FIRST_BUCKET: u32> Default for ChunkedOnceTable<T, FIRST_BUCKET> {
    fn default() -> Self {
        Self::new()
    }
}

struct ShardWrite {
    table: HashTable<u32>,
    next_slot: u32,
}

impl ShardWrite {
    // Erase the callbacks here, so all stored value types share the same
    // SwissTable lookup/rehash code.
    fn find(&self, hash: u64, matches: &mut dyn FnMut(&u32) -> bool) -> Option<u32> {
        self.table.find(hash, matches).copied()
    }

    fn insert(&mut self, hash: u64, slot: u32, hash_of: &dyn Fn(&u32) -> u64) {
        self.table.insert_unique(hash, slot, hash_of);
    }
}

struct Shard<T, const FIRST_BUCKET: u32> {
    entries: ChunkedOnceTable<T, FIRST_BUCKET>,
    write: Mutex<ShardWrite>,
}

impl<T, const FIRST_BUCKET: u32> Shard<T, FIRST_BUCKET> {
    const fn new() -> Self {
        Self {
            entries: ChunkedOnceTable::new(),
            write: Mutex::new(ShardWrite {
                table: HashTable::new(),
                next_slot: 0,
            }),
        }
    }
}

/// An append-only interner with sixteen independently serialized write shards.
/// Low four bits select the shard; upper bits select its dense local slot.
/// IDs from balanced hashes are compact but their order is not deterministic.
/// `FIRST_DYNAMIC` reserves a shard-aligned prefix for caller-owned constants.
pub struct ShardedInterner<T, const FIRST_DYNAMIC: u32 = 0, const FIRST_BUCKET: u32 = 64> {
    shards: [Shard<T, FIRST_BUCKET>; SHARDS],
}

/// Write-once, deduplicating table; see [`ShardedInterner`].
pub type ShardedTable<T, const FIRST_DYNAMIC: u32 = 0> = ShardedInterner<T, FIRST_DYNAMIC>;

impl<T, const FIRST_DYNAMIC: u32, const FIRST_BUCKET: u32>
    ShardedInterner<T, FIRST_DYNAMIC, FIRST_BUCKET>
{
    pub const fn new() -> Self {
        assert!(FIRST_DYNAMIC & SHARD_MASK == 0);
        Self {
            shards: [const { Shard::new() }; SHARDS],
        }
    }

    /// Return a published dynamic entry. Never takes a shard mutex.
    #[inline]
    pub fn get(&self, id: u32) -> Option<&T> {
        let interleaved = id.checked_sub(FIRST_DYNAMIC)?;
        self.shards[(interleaved & SHARD_MASK) as usize]
            .entries
            .get(interleaved >> SHARD_BITS)
    }

    /// Find a match or construct and publish the value exactly once. `hash_of`
    /// must return the original insertion hash of every entry; `matches` must
    /// agree with that key's equality. Callbacks run inside the write shard and
    /// may read published entries but must not write to this table recursively.
    /// `create` is invoked only on a miss, with the assigned ID.
    pub fn intern_with(
        &self,
        hash: u64,
        mut matches: impl FnMut(&T) -> bool,
        hash_of: impl Fn(&T) -> u64,
        create: impl FnOnce(u32) -> T,
    ) -> u32 {
        let shard_index = (hash >> 48) as u32 & SHARD_MASK;
        let shard = &self.shards[shard_index as usize];
        let mut write = shard.write.lock().expect("interner shard poisoned");
        let entry = |slot| {
            shard
                .entries
                .get(slot)
                .expect("indexed entry already published")
        };
        let encode = |slot: u32| {
            let id = (u64::from(slot) << SHARD_BITS) + u64::from(FIRST_DYNAMIC | shard_index);
            let id = u32::try_from(id).expect("interner ID overflow");
            assert_ne!(id, u32::MAX, "interner ID overflow");
            id
        };
        if let Some(slot) = write.find(hash, &mut |&slot| matches(entry(slot))) {
            return encode(slot);
        }
        let slot = write.next_slot;
        let id = encode(slot);
        assert!(
            shard.entries.insert(slot, create(id)).is_ok(),
            "duplicate interner slot"
        );
        write.insert(hash, slot, &|&old| hash_of(entry(old)));
        write.next_slot += 1;
        id
    }
}

impl<T, const FIRST_DYNAMIC: u32, const FIRST_BUCKET: u32> Default
    for ShardedInterner<T, FIRST_DYNAMIC, FIRST_BUCKET>
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_edges_holes_and_duplicate_publication() {
        let slab = ChunkedOnceTable::<u32>::new();
        for slot in [0, 63, 64, 191, 192, 447, 448] {
            assert_eq!(slab.get(slot), None);
            assert_eq!(slab.insert(slot, slot), Ok(()));
            assert_eq!(slab.insert(slot, slot + 1), Err(slot + 1));
            assert_eq!(slab.get(slot), Some(&slot));
        }
        assert_eq!(slab.get(100), None);
        assert_eq!(slab.get(u32::MAX), None);
        assert_eq!(
            ChunkedOnceTable::<u32>::location(ChunkedOnceTable::<u32>::CAPACITY - 1),
            Some((25, (1 << 31) - 1))
        );
    }

    #[test]
    fn sparse_bucket_publication_across_the_directory_split() {
        let table = ChunkedOnceTable::<u32, 1>::new();
        let split = (1_u32 << INLINE_BUCKETS) - 1;
        table.insert(split - 1, 1).unwrap();
        assert_eq!(table.get(split), None);
        assert!(table.overflow.get().is_none());
        table.insert(2 * split + 1, 3).unwrap();
        assert_eq!(table.get(split), None);
        table.insert(split, 2).unwrap();
        assert_eq!(table.get(split - 1), Some(&1));
        assert_eq!(table.get(split), Some(&2));
        assert_eq!(table.get(2 * split + 1), Some(&3));
    }

    #[test]
    fn racing_initializers_share_one_publication_after_failure() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let table = ChunkedOnceTable::<usize>::new();
        assert_eq!(table.get_or_try_init(64, || Err(())), Err(()));
        let calls = AtomicUsize::new(0);
        let ready = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    ready.wait();
                    let value = table.get_or_try_init(64, || {
                        assert!(table.get(64).is_none());
                        Ok::<_, ()>(calls.fetch_add(1, Ordering::Relaxed))
                    });
                    assert_eq!(value, Ok(&0));
                });
            }
        });
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn shards_interleave_and_compare_colliding_keys() {
        let table = ShardedInterner::<_, 64>::new();
        for slot in 0..70 {
            for shard in 0..16 {
                let hash = u64::from(shard) << 48;
                let expected = 64 + (slot * 16) + shard;
                let id = table.intern_with(hash, |value| *value == slot, |_| hash, |_| slot);
                assert_eq!(id, expected);
                assert_eq!(table.get(id), Some(&slot));
                assert_eq!(
                    table.intern_with(
                        hash,
                        |value| *value == slot,
                        |_| hash,
                        |_| panic!("duplicate allocation")
                    ),
                    id
                );
            }
        }
        assert_eq!(table.get(63), None);
    }
}

#[cfg(test)]
mod drop_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn dropping_shards_reclaims_published_payloads() {
        struct Value<'a> {
            key: u64,
            drops: &'a AtomicUsize,
        }
        impl Drop for Value<'_> {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }
        let drops = AtomicUsize::new(0);
        {
            let table = ShardedTable::<_, 64>::new();
            for i in 0..128 {
                let hash = (i << 48) | i;
                let id = table.intern_with(
                    hash,
                    |value: &Value<'_>| value.key == hash,
                    |value| value.key,
                    |_| Value {
                        key: hash,
                        drops: &drops,
                    },
                );
                assert_eq!(table.get(id).unwrap().key, hash);
            }
            assert_eq!(drops.load(Ordering::Relaxed), 0);
        }
        assert_eq!(drops.load(Ordering::Relaxed), 128);
    }
}
