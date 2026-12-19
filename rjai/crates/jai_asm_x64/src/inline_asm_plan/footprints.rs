use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Normalized half-open byte ranges within one selected register bank.
pub struct InlineAsmByteRanges {
    ranges: Vec<Range<u8>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Byte reads and writes for one binding in one selected instruction.
pub struct InlineAsmByteAccess {
    /// Bytes whose incoming values may be consumed.
    pub reads: InlineAsmByteRanges,
    /// Bytes the instruction may change on some execution.
    pub possible_writes: InlineAsmByteRanges,
    /// Bytes the instruction defines on every execution.
    pub definite_writes: InlineAsmByteRanges,
}

impl InlineAsmByteRanges {
    /// Return an empty byte range set.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Construct a set containing one nonempty half-open range.
    pub fn from_range(range: Range<u8>) -> Self {
        let mut ranges = Self::empty();
        ranges.insert(range);
        ranges
    }

    /// Construct the prefix `[0, end)`.
    pub fn prefix(end: u8) -> Self {
        Self::from_range(0..end)
    }

    /// Return the normalized ranges in ascending order.
    pub fn ranges(&self) -> &[Range<u8>] {
        &self.ranges
    }

    /// Whether this set contains no bytes.
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// Return the union of two normalized range sets.
    pub fn union(&self, other: &Self) -> Self {
        let mut result = self.clone();
        for range in &other.ranges {
            result.insert(range.clone());
        }
        result
    }

    /// Return these ranges with every byte in `other` removed.
    pub fn subtract(&self, other: &Self) -> Self {
        let mut result = Self::empty();
        for source in &self.ranges {
            let mut cursor = source.start;
            for removed in &other.ranges {
                if removed.end <= cursor {
                    continue;
                }
                if removed.start >= source.end {
                    break;
                }
                if cursor < removed.start {
                    result.insert(cursor..removed.start.min(source.end));
                }
                cursor = cursor.max(removed.end);
                if cursor >= source.end {
                    break;
                }
            }
            if cursor < source.end {
                result.insert(cursor..source.end);
            }
        }
        result
    }

    /// Intersect this set with the bank prefix `[0, end)`.
    pub fn intersect_prefix(&self, end: u8) -> Self {
        let mut result = Self::empty();
        for range in &self.ranges {
            if range.start >= end {
                break;
            }
            result.insert(range.start..range.end.min(end));
        }
        result
    }

    pub(super) fn insert(&mut self, range: Range<u8>) {
        if range.start >= range.end {
            return;
        }
        self.ranges.push(range);
        self.ranges
            .sort_unstable_by_key(|range| (range.start, range.end));
        let mut normalized = Vec::<Range<u8>>::with_capacity(self.ranges.len());
        for range in self.ranges.drain(..) {
            if let Some(last) = normalized.last_mut()
                && range.start <= last.end
            {
                last.end = last.end.max(range.end);
            } else {
                normalized.push(range);
            }
        }
        self.ranges = normalized;
    }
}

impl InlineAsmByteAccess {
    /// Project precise byte effects to the legacy whole-binding role.
    pub fn role(&self) -> InlineAsmOperandRole {
        match (self.reads.is_empty(), self.possible_writes.is_empty()) {
            (false, false) => InlineAsmOperandRole::UseDef,
            (false, true) => InlineAsmOperandRole::Use,
            (true, false) => InlineAsmOperandRole::Def,
            (true, true) => InlineAsmOperandRole::Use,
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.reads = self.reads.union(&other.reads);
        self.possible_writes = self.possible_writes.union(&other.possible_writes);
        self.definite_writes = self.definite_writes.union(&other.definite_writes);
    }

    pub fn is_empty(&self) -> bool {
        self.reads.is_empty() && self.possible_writes.is_empty() && self.definite_writes.is_empty()
    }
}
