//! Byte ranges within one source buffer.

use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TextRange {
    pub start: u32,
    pub end: u32,
}

impl TextRange {
    pub const fn new(start: usize, end: usize) -> Self {
        Self {
            start: start as u32,
            end: end as u32,
        }
    }
    pub const fn len(self) -> usize {
        (self.end - self.start) as usize
    }
    pub const fn is_empty(self) -> bool {
        self.start == self.end
    }
    /// The same span in a buffer where its text starts `offset` bytes later.
    pub const fn shifted(self, offset: u32) -> Self {
        Self {
            start: self.start + offset,
            end: self.end + offset,
        }
    }
}

/// For each query, the value of the smallest interval containing it, ties
/// going to the smaller value. Sweeping queries by start keeps only the
/// intervals that have begun and not yet ended, so nested spans cost their
/// depth rather than their count.
pub fn innermost_enclosing<T: Ord + Copy>(
    intervals: impl IntoIterator<Item = (TextRange, T)>,
    queries: &[TextRange],
) -> Vec<Option<T>> {
    let mut intervals = intervals.into_iter().collect::<Vec<_>>();
    intervals.sort_by_key(|(range, _)| range.start);
    let mut order = (0..queries.len()).collect::<Vec<_>>();
    order.sort_by_key(|index| queries[*index].start);
    let mut result = vec![None; queries.len()];
    let mut active = std::collections::BTreeSet::new();
    let mut ending = std::collections::BTreeSet::new();
    let mut next = 0;
    for index in order {
        let query = queries[index];
        while let Some(&(range, value)) = intervals.get(next)
            && range.start <= query.start
        {
            active.insert((range.len(), value, range.end, next));
            ending.insert((range.end, range.len(), value, next));
            next += 1;
        }
        while let Some(&(end, len, value, slot)) = ending.first()
            && end < query.start
        {
            ending.pop_first();
            active.remove(&(len, value, end, slot));
        }
        result[index] = active
            .iter()
            .find(|(_, _, end, _)| query.end <= *end)
            .map(|(_, value, ..)| *value);
    }
    result
}

impl fmt::Debug for TextRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextRange")
            .field("start", &self.start)
            .field("end", &self.end)
            .finish()
    }
}
