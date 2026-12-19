//! One predicate bit per byte, ordered from low to high within each u64.
//! Callers supply a checked byte range backed by the given words.

use std::ops::Range;

pub(crate) fn masks(mut range: Range<usize>) -> impl Iterator<Item = (usize, u64)> {
    std::iter::from_fn(move || {
        if range.is_empty() {
            return None;
        }
        let start = range.start;
        let shift = start % 64;
        let count = range.len().min(64 - shift);
        range.start += count;
        Some((start / 64, (u64::MAX >> (64 - count)) << shift))
    })
}

/// Whether every byte in the range has the predicate.
pub fn covers(words: &[u64], range: Range<usize>) -> bool {
    masks(range).all(|(i, m)| words[i] & m == m)
}

pub(crate) fn overlaps(words: &[u64], range: Range<usize>) -> bool {
    masks(range).any(|(i, m)| words[i] & m != 0)
}

/// Change only the selected bits, including partial boundary words.
pub fn assign(words: &mut [u64], range: Range<usize>, set: bool) {
    for (i, m) in masks(range) {
        if set {
            words[i] |= m;
        } else {
            words[i] &= !m;
        }
    }
}

/// Set portions in order, splitting at word boundaries. Never reads a byte
/// from the storage whose initializedness or origin these bits describe.
pub fn parts(words: &[u64], range: Range<usize>) -> impl Iterator<Item = Range<usize>> {
    masks(range).flat_map(move |(i, m)| {
        let mut bits = words[i] & m;
        std::iter::from_fn(move || {
            if bits == 0 {
                return None;
            }
            let shift = bits.trailing_zeros();
            let start = i * 64 + shift as usize;
            let len = (bits >> shift).trailing_ones() as usize;
            // Carry through the first run, then retain only higher runs.
            bits &= bits.wrapping_add(1u64 << shift);
            Some(start..start + len)
        })
    })
}
