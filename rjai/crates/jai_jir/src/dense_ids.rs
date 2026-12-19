//! Bounded membership for local IR tables. Malformed public input can carry
//! IDs outside the table; keep those separately to preserve diagnostics.

use std::collections::BTreeSet;

#[derive(Default)]
pub(crate) struct IdMarks {
    words: Vec<u64>,
    len: usize,
    outside: BTreeSet<usize>,
}

impl IdMarks {
    pub(crate) fn reset(&mut self, len: usize) {
        self.len = len;
        self.words.clear();
        self.words.resize(len.div_ceil(u64::BITS as usize), 0);
        self.outside.clear();
    }

    pub(crate) fn insert(&mut self, index: usize) -> bool {
        if index >= self.len {
            return self.outside.insert(index);
        }
        let mask = 1 << (index % u64::BITS as usize);
        let word = &mut self.words[index / u64::BITS as usize];
        let inserted = *word & mask == 0;
        *word |= mask;
        inserted
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.outside.is_empty() && self.words.iter().all(|&word| word == 0)
    }

    pub(crate) fn contains(&self, index: usize) -> bool {
        if index >= self.len {
            return self.outside.contains(&index);
        }
        self.words[index / u64::BITS as usize] & (1 << (index % u64::BITS as usize)) != 0
    }
}
