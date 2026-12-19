//! An insertion-ordered bucket per symbol. Index rows share one SwissTable
//! instantiation independently of typed value domain and inline bucket size.

use hashbrown::HashTable;
use smallvec::{Array, SmallVec};

use crate::{PodU32, SymId};

#[derive(Default)]
struct Names(HashTable<(u32, u32)>);

impl Names {
    fn get(&self, name: SymId) -> Option<usize> {
        self.0
            .find(name.fx_hash(), |&(key, _)| key == name.to_u32())
            .map(|&(_, row)| row as usize)
    }

    fn insert(&mut self, name: SymId, row: usize) {
        let row = u32::try_from(row).expect("symbol bucket count overflow");
        self.0
            .insert_unique(name.fx_hash(), (name.to_u32(), row), |&(name, _)| {
                SymId::from_u32(name).fx_hash()
            });
    }
}

/// Name lookup is constant-time in the expected case; buckets preserve first
/// insertion order and `insert` suppresses repetitions of the same handle.
pub struct SymMultiMap<I: PodU32, const INLINE: usize = 2>
where
    [I; INLINE]: Array<Item = I>,
{
    names: Names,
    buckets: Vec<SmallVec<[I; INLINE]>>,
}

impl<I: PodU32, const INLINE: usize> Default for SymMultiMap<I, INLINE>
where
    [I; INLINE]: Array<Item = I>,
{
    fn default() -> Self {
        Self {
            names: Names::default(),
            buckets: Vec::new(),
        }
    }
}

impl<I: PodU32, const INLINE: usize> SymMultiMap<I, INLINE>
where
    [I; INLINE]: Array<Item = I>,
{
    /// Enumerate keys without making their internal table order contractual.
    pub fn names(&self) -> impl Iterator<Item = SymId> + '_ {
        self.names.0.iter().map(|&(name, _)| SymId::from_u32(name))
    }

    pub fn get(&self, name: SymId) -> &[I] {
        self.names
            .get(name)
            .map_or(&[], |row| self.buckets[row].as_slice())
    }

    fn bucket(&mut self, name: SymId) -> &mut SmallVec<[I; INLINE]> {
        let row = self.names.get(name).unwrap_or_else(|| {
            let row = self.buckets.len();
            self.names.insert(name, row);
            self.buckets.push(SmallVec::new());
            row
        });
        &mut self.buckets[row]
    }

    pub fn push(&mut self, name: SymId, id: I) {
        self.bucket(name).push(id);
    }

    pub fn insert(&mut self, name: SymId, id: I) {
        let bucket = self.bucket(name);
        if !bucket.iter().any(|entry| entry.to_u32() == id.to_u32()) {
            bucket.push(id);
        }
    }
}
