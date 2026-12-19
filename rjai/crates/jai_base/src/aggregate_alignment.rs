//! Byte alignment of a record and its members, independent of target type IDs.

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AggregateAlignment {
    pub no_padding: bool,
    pub alignment: Option<u64>,
}

impl AggregateAlignment {
    /// A member override replaces (rather than increases) natural alignment.
    /// An aggregate override caps implicit member alignment without moving
    /// every small member to its own over-aligned boundary.
    pub fn member(self, natural: u64, authored: Option<u64>) -> u64 {
        authored.unwrap_or_else(|| {
            if self.no_padding {
                1
            } else {
                natural.min(self.alignment.unwrap_or(natural))
            }
        })
    }

    pub fn record(self, physical: u64) -> u64 {
        self.alignment
            .unwrap_or(if self.no_padding { 1 } else { physical })
    }
}

/// One selection within the owning field of a #place or #overlay anchor.
/// Keep indices, not byte offsets: each target lays out the element type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PlacementStep {
    Field(u32),
    FixedElement(u64),
}

/// A #place rewind changes the cursor but cannot shrink existing storage.
/// A direct overlay on a void marker supplies its own backing extent; a
/// typed alias must instead fit the completed record (including padding).
#[derive(Default)]
pub struct RecordExtent {
    cursor: u64,
    storage_end: u64,
    alias_end: u64,
    alignment: u64,
}

impl RecordExtent {
    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    pub fn field(&mut self, end: u64, align: u64) {
        self.cursor = end;
        self.storage_end = self.storage_end.max(end);
        self.alignment = self.alignment.max(align);
    }

    pub fn marker_view(&mut self, end: u64, align: u64) {
        self.storage_end = self.storage_end.max(end);
        self.alignment = self.alignment.max(align);
    }

    pub fn typed_alias(&mut self, end: u64) {
        self.alias_end = self.alias_end.max(end);
    }

    /// Check once after final padding, not against an incomplete prefix.
    pub fn alias_overflow(&self, size: u64) -> Option<u64> {
        (self.alias_end > size).then_some(self.alias_end)
    }

    pub fn unpadded_size(&self) -> u64 {
        self.storage_end
    }

    pub fn alignment(&self, rules: AggregateAlignment) -> u64 {
        rules.record(self.alignment.max(1))
    }
}

/// Round a byte extent up to a nonzero power of two, failing on invalid alignment or overflow.
pub const fn checked_align_up(value: u64, align: u64) -> Option<u64> {
    if !align.is_power_of_two() {
        return None;
    }
    value.checked_add(value.wrapping_neg() & (align - 1))
}

#[cfg(test)]
#[test]
fn alignment_rejects_bad_boundaries_and_only_actual_overflow() {
    assert_eq!(checked_align_up(0, 0), None);
    assert_eq!(checked_align_up(6, 3), None);
    assert_eq!(checked_align_up(u64::MAX, 1), Some(u64::MAX));
    assert_eq!(checked_align_up(u64::MAX - 2, 2), Some(u64::MAX - 1));
    assert_eq!(checked_align_up(u64::MAX, 2), None);
}
