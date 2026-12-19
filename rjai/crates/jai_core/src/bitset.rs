//! Dense membership indexed by a typed domain, with a fixed-width inline variant.

use std::marker::PhantomData;

use crate::PodU32;

const WORD_BITS: usize = u64::BITS as usize;

fn bit(index: usize) -> (usize, u64) {
    (index / WORD_BITS, 1 << (index % WORD_BITS))
}

/// The non-generic implementation; absent words contain only clear bits.
#[derive(Clone, Debug, Default)]
pub struct RawBitSet {
    words: Vec<u64>,
}

impl RawBitSet {
    pub const fn new() -> Self {
        Self { words: Vec::new() }
    }

    pub fn contains(&self, index: usize) -> bool {
        let (word, mask) = bit(index);
        self.words.get(word).is_some_and(|bits| bits & mask != 0)
    }

    /// Insert a bit, returning whether it changed.
    pub fn insert(&mut self, index: usize) -> bool {
        let (word, mask) = bit(index);
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        let changed = self.words[word] & mask == 0;
        self.words[word] |= mask;
        changed
    }

    /// Remove a bit, returning whether it changed. Does not grow storage.
    pub fn remove(&mut self, index: usize) -> bool {
        let (word, mask) = bit(index);
        let Some(bits) = self.words.get_mut(word) else {
            return false;
        };
        let changed = *bits & mask != 0;
        *bits &= !mask;
        changed
    }

    /// Clear all bits without deallocating.
    pub fn clear(&mut self) {
        self.words.clear();
    }

    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|word| *word == 0)
    }
}

/// Growable bitset keyed by `I`. Use only compact domains: capacity depends
/// on the largest inserted index, not the number of set bits.
#[derive(Clone, Debug)]
pub struct DenseBitSet<I> {
    bits: RawBitSet,
    marker: PhantomData<fn(I)>,
}

impl<I> DenseBitSet<I> {
    pub const fn new() -> Self {
        Self {
            bits: RawBitSet::new(),
            marker: PhantomData,
        }
    }

    #[inline(always)]
    pub fn clear(&mut self) {
        self.bits.clear();
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }
}

impl<I: PodU32> DenseBitSet<I> {
    #[inline(always)]
    pub fn contains(&self, index: I) -> bool {
        self.bits.contains(index.index())
    }

    #[inline(always)]
    pub fn insert(&mut self, index: I) -> bool {
        self.bits.insert(index.index())
    }

    #[inline(always)]
    pub fn remove(&mut self, index: I) -> bool {
        self.bits.remove(index.index())
    }
}

impl<I> Default for DenseBitSet<I> {
    fn default() -> Self {
        Self::new()
    }
}

/// An inline bitset of `W` **words** (`64 * W` bits). Testing or removing an
/// out-of-range bit returns false; insertion out of range panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineBitSet<const W: usize> {
    words: [u64; W],
}

impl<const W: usize> InlineBitSet<W> {
    pub const fn new() -> Self {
        Self { words: [0; W] }
    }

    pub fn contains(&self, index: usize) -> bool {
        let (word, mask) = bit(index);
        self.words.get(word).is_some_and(|bits| bits & mask != 0)
    }

    pub fn insert(&mut self, index: usize) -> bool {
        let (word, mask) = bit(index);
        let changed = self.words[word] & mask == 0;
        self.words[word] |= mask;
        changed
    }

    pub fn remove(&mut self, index: usize) -> bool {
        let (word, mask) = bit(index);
        let Some(bits) = self.words.get_mut(word) else {
            return false;
        };
        let changed = *bits & mask != 0;
        *bits &= !mask;
        changed
    }

    pub fn clear(&mut self) {
        self.words.fill(0);
    }

    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|word| *word == 0)
    }
}

impl<const W: usize> Default for InlineBitSet<W> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn across_word_edges_and_outside_allocated_storage() {
        let mut dense = DenseBitSet::<u32>::new();
        let mut inline = InlineBitSet::<2>::new();
        assert!(!dense.remove(64));
        assert!(!inline.remove(128));
        for bit in [0, 63, 64, 127] {
            assert!(dense.insert(bit));
            assert!(inline.insert(bit as usize));
            assert!(!dense.insert(bit));
            assert!(!inline.insert(bit as usize));
            assert!(dense.contains(bit));
            assert!(inline.contains(bit as usize));
            assert!(dense.remove(bit));
            assert!(inline.remove(bit as usize));
        }
        assert!(dense.is_empty());
        assert!(inline.is_empty());
    }
}
