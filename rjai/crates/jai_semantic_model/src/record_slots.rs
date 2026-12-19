//! Snapshot-friendly storage keyed by a semantic slot number. Sparse projections
//! retain original IDs; a high ID alone never allocates the intervening pages.

use std::sync::Arc;

pub(crate) type RecordSlots<T> = PagedSlots<Arc<T>>;

/// A detached builder keeps inherited IDs and allocates new ones in the upper
/// half of the same sparse slot space. The gap is neither storage nor length.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ValueRecordDomain {
    private_prefix: Option<usize>,
}

impl ValueRecordDomain {
    const PRIVATE_START: usize = jai_base::PRIVATE_SEMANTIC_RECORD_BIT as usize;

    pub(crate) fn for_projection<T>(slots: &RecordSlots<T>) -> Self {
        if slots.len() <= Self::PRIVATE_START {
            return Self::default();
        }
        let canonical = slots
            .indexed()
            .take_while(|(slot, _)| *slot < Self::PRIVATE_START)
            .last()
            .map_or(0, |(slot, _)| slot + 1);
        Self {
            private_prefix: Some(canonical),
        }
    }

    pub(crate) fn begin_private(&mut self, end: usize) {
        self.private_prefix.get_or_insert(end);
    }

    pub(crate) fn next(&self, end: usize, width: u32) -> u32 {
        let (first, limit) = if self.private_prefix.is_some() {
            (end.max(Self::PRIVATE_START), u32::MAX as usize)
        } else {
            (end, Self::PRIVATE_START)
        };
        assert!(
            first
                .checked_add(width as usize)
                .is_some_and(|end| end <= limit),
            "semantic value ID space exhausted"
        );
        first as u32
    }

    pub(crate) fn logical_end(&self, end: usize) -> usize {
        match self.private_prefix {
            Some(prefix) if end > Self::PRIVATE_START => prefix + end - Self::PRIVATE_START,
            _ => end,
        }
    }
}

// One word describes the occupied offsets. Values are packed in offset order;
// a projected page with one live slot costs one value, not 64 empty slots.
const PAGE: usize = u64::BITS as usize;

#[derive(Clone, Debug)]
struct SlotPage<V> {
    occupied: u64,
    values: Vec<V>,
}

impl<V> SlotPage<V> {
    fn slot(&self, bit: u64) -> usize {
        (self.occupied & (bit - 1)).count_ones() as usize
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PagedSlots<V> {
    pages: Arc<PageDirectory<V>>,
}

type PageDirectory<V> = Vec<(usize, Arc<SlotPage<V>>)>;

/// Weak identity of a particular immutable page directory. A writer's
/// `Arc::make_mut` dissociates it even when there are no other strong readers.
#[derive(Clone, Debug)]
pub(crate) struct SlotSnapshot<V>(std::sync::Weak<PageDirectory<V>>);

impl<V> PagedSlots<V> {
    pub(crate) fn snapshot(&self) -> SlotSnapshot<V> {
        SlotSnapshot(Arc::downgrade(&self.pages))
    }

    pub(crate) fn matches_snapshot(&self, snapshot: &SlotSnapshot<V>) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.pages), snapshot.0.as_ptr())
    }
}

impl<V> Default for PagedSlots<V> {
    fn default() -> Self {
        Self {
            pages: Arc::default(),
        }
    }
}

impl<V> PagedSlots<V> {
    // Dense ranges use direct indexing; only directories containing holes
    // have to search. Both paths index pages, not individual records.
    fn page_position(&self, page: usize) -> Result<usize, usize> {
        if let Some((first, _)) = self.pages.first()
            && let Some(i) = page.checked_sub(*first)
            && self.pages.get(i).is_some_and(|(key, _)| *key == page)
        {
            return Ok(i);
        }
        self.pages.binary_search_by_key(&page, |(key, _)| *key)
    }

    /// First unused index after the highest selected ID, not occupancy.
    pub(crate) fn len(&self) -> usize {
        self.pages.last().map_or(0, |(key, p)| {
            key * PAGE + PAGE - p.occupied.leading_zeros() as usize
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    pub(crate) fn get(&self, index: usize) -> Option<&V> {
        let page = &self.pages[self.page_position(index / PAGE).ok()?].1;
        let bit = 1 << (index % PAGE);
        (page.occupied & bit != 0).then(|| &page.values[page.slot(bit)])
    }

    pub(crate) fn indexed(&self) -> impl Iterator<Item = (usize, &V)> {
        self.pages.iter().flat_map(|(key, page)| {
            let base = key * PAGE;
            let mut mask = page.occupied;
            page.values.iter().map(move |v| {
                let index = base + mask.trailing_zeros() as usize;
                mask &= mask - 1;
                (index, v)
            })
        })
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &V> {
        self.pages.iter().flat_map(|(_, page)| &page.values)
    }
}

impl<V: Clone> PagedSlots<V> {
    pub(crate) fn selected(records: impl IntoIterator<Item = (usize, V)>) -> Self {
        let mut slots = Self::default();
        for (i, v) in records {
            slots.insert(i, v);
        }
        slots
    }

    pub(crate) fn get_mut(&mut self, index: usize) -> Option<&mut V> {
        let i = self.page_position(index / PAGE).ok()?;
        let bit = 1 << (index % PAGE);
        let page = &self.pages[i].1;
        if page.occupied & bit == 0 {
            return None;
        }
        let slot = page.slot(bit);
        Some(&mut Arc::make_mut(&mut Arc::make_mut(&mut self.pages)[i].1).values[slot])
    }

    pub(crate) fn insert(&mut self, index: usize, value: V) {
        let key = index / PAGE;
        let bit = 1 << (index % PAGE);
        let position = self.page_position(key);
        let pages = Arc::make_mut(&mut self.pages);
        match position {
            Err(i) => pages.insert(
                i,
                (
                    key,
                    Arc::new(SlotPage {
                        occupied: bit,
                        values: vec![value],
                    }),
                ),
            ),
            Ok(i) => {
                let page = Arc::make_mut(&mut pages[i].1);
                let slot = page.slot(bit);
                if page.occupied & bit == 0 {
                    page.values.insert(slot, value);
                    page.occupied |= bit;
                } else {
                    page.values[slot] = value;
                }
            },
        }
    }

    pub(crate) fn remove(&mut self, index: usize) -> Option<V> {
        let i = self.page_position(index / PAGE).ok()?;
        let bit = 1 << (index % PAGE);
        if self.pages[i].1.occupied & bit == 0 {
            return None;
        }
        let pages = Arc::make_mut(&mut self.pages);
        let page = Arc::make_mut(&mut pages[i].1);
        let slot = page.slot(bit);
        let value = page.values.remove(slot);
        page.occupied &= !bit;
        if page.occupied == 0 {
            pages.remove(i);
        }
        Some(value)
    }

    pub(crate) fn push(&mut self, record: V) {
        self.insert(self.len(), record);
    }
    pub(crate) fn pop(&mut self) -> Option<V> {
        self.remove(self.len().checked_sub(1)?)
    }
    pub(crate) fn truncate(&mut self, len: usize) {
        if len >= self.len() {
            return;
        }
        let cut = self.page_position(len / PAGE);
        let pages = Arc::make_mut(&mut self.pages);
        match cut {
            Err(i) => pages.truncate(i),
            Ok(i) => {
                let mask = pages[i].1.occupied & ((1u64 << (len % PAGE)) - 1);
                if mask == 0 {
                    pages.truncate(i);
                } else {
                    pages.truncate(i + 1);
                    let page = Arc::make_mut(&mut pages[i].1);
                    page.occupied = mask;
                    page.values.truncate(mask.count_ones() as usize);
                }
            },
        }
    }
}

impl<V> std::ops::Index<usize> for PagedSlots<V> {
    type Output = V;
    fn index(&self, i: usize) -> &V {
        self.get(i).expect("record slot is absent")
    }
}
impl<V: Clone> std::ops::IndexMut<usize> for PagedSlots<V> {
    fn index_mut(&mut self, i: usize) -> &mut V {
        self.get_mut(i).expect("record slot is absent")
    }
}

#[cfg(test)]
mod tests;
