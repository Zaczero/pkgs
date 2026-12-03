//! Canonical persistent row membership for model-owned cell complexes.
//!
//! Domains with at most `INLINE_MAX_ROWS` rows (62 on 64-bit targets) encode
//! membership directly in the `RowSet` word with O(1) bitwise set algebra and
//! zero heap allocations. Larger domains fall back to hash-consed binary trees
//! with implicit empty/full roots.

use crate::collections::{HashMap, try_hash_map};
use crate::error::Result;
use crate::work::{Unmetered, Work};

mod ranking;
pub(in crate::geometry) use ranking::RowRanking;

/// Maximum row domain encoded directly inside a `RowSet(usize)` bitmask.
///
/// Reserves `0` (`EMPTY`) and `1` (`FULL`), storing every proper non-empty
/// subset mask `m` in `1..full_mask` as `RowSet(m + 1)`.
pub(in crate::geometry::graph) const INLINE_MAX_ROWS: usize = (usize::BITS as usize) - 2;

/// Membership root owned by one `RowSets` arena.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::geometry) struct RowSet(usize);

impl RowSet {
    pub(in crate::geometry) const EMPTY: Self = Self(0);
    const FULL: Self = Self(1);
    // Implicit roots keep their IDs across construction and compaction.
    const FIRST_EXPLICIT: usize = 2;

    const fn explicit(index: usize) -> Self {
        Self(index.wrapping_add(Self::FIRST_EXPLICIT))
    }
}

#[inline]
pub(in crate::geometry::graph) const fn inline_full_mask(rows: usize) -> usize {
    debug_assert!(rows <= INLINE_MAX_ROWS);
    if rows == 0 {
        0
    } else {
        (1_usize << rows).wrapping_sub(1)
    }
}

#[inline]
pub(in crate::geometry::graph) const fn inline_to_mask(root: RowSet, full: usize) -> usize {
    match root {
        RowSet::EMPTY => 0,
        RowSet::FULL => full,
        RowSet(id) => id.wrapping_sub(1),
    }
}

#[inline]
pub(in crate::geometry::graph) const fn inline_from_mask(mask: usize, full: usize) -> RowSet {
    if mask == 0 {
        RowSet::EMPTY
    } else if mask == full {
        RowSet::FULL
    } else {
        RowSet(mask.wrapping_add(1))
    }
}

/// Visit canonical binary-tree subranges whose bits are all set in `mask`.
///
/// Matches the exact `start..middle`, `middle..end` decomposition of
/// `RowSets::common_ranges_in` so `RowTraversal::select` observes identical
/// subrange boundaries for inline and tree-backed domains.
fn common_ranges_inline_in(
    mask: usize,
    start: usize,
    end: usize,
    visit: &mut impl FnMut(std::ops::Range<usize>),
) {
    let len = end.wrapping_sub(start);
    if len == 0 {
        return;
    }
    debug_assert!(end <= INLINE_MAX_ROWS);
    let range_mask = ((1_usize << len).wrapping_sub(1)) << start;
    let sub = mask & range_mask;
    if sub == 0 {
        return;
    }
    if sub == range_mask {
        visit(start..end);
        return;
    }
    let middle = start.wrapping_add(len / 2);
    common_ranges_inline_in(sub, start, middle, visit);
    common_ranges_inline_in(sub, middle, end, visit);
}

#[derive(Clone, Copy)]
struct Branch {
    start: usize,
    end: usize,
    children: [RowSet; 2],
    count: usize,
}

/// One operation's authority for row-set identity and Boolean set operations.
pub(in crate::geometry) struct RowSets {
    rows: usize,
    branches: Vec<Branch>,
}

/// Mutable construction, including the interner discarded before publication.
pub(in crate::geometry) struct RowSetBuilder {
    sets: RowSets,
    interned: HashMap<(usize, usize, [RowSet; 2]), RowSet>,
}

/// Owned translation from construction roots to the frozen arena.
///
/// This retains no borrow of the cell columns supplied during finalization.
pub(in crate::geometry) enum RowRemap {
    /// Inline bitmask domains require no compaction or root rewriting.
    Identity,
    /// Compacted tree-arena lookup table.
    Table(Vec<RowSet>),
}

impl RowRemap {
    /// Translate a root included in finalization's live-root inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "the table covers every ID of its tree construction arena"
    )]
    #[inline]
    pub(in crate::geometry) fn get(&self, root: RowSet) -> RowSet {
        match self {
            Self::Identity => root,
            Self::Table(table) => table[root.0],
        }
    }

    /// Install an arena-local translation during marking and compaction.
    #[expect(
        clippy::indexing_slicing,
        reason = "the table covers every ID of its tree construction arena"
    )]
    fn set(&mut self, root: RowSet, compact: RowSet) {
        if let Self::Table(table) = self {
            table[root.0] = compact;
        }
    }
}

impl std::ops::Deref for RowSetBuilder {
    type Target = RowSets;

    fn deref(&self) -> &Self::Target {
        &self.sets
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Union,
    Intersection,
    Difference,
    Xor,
}

impl RowSetBuilder {
    pub(in crate::geometry) fn new(rows: usize) -> Result<Self> {
        let interned = if rows <= INLINE_MAX_ROWS {
            HashMap::default()
        } else {
            try_hash_map()?
        };
        Ok(Self {
            sets: RowSets {
                rows,
                branches: Vec::new(),
            },
            interned,
        })
    }
}

impl RowSets {
    #[inline]
    pub(super) const fn is_inline(&self) -> bool {
        self.rows <= INLINE_MAX_ROWS
    }

    /// Complete operand domain, including empty rows.
    pub(in crate::geometry) const fn row_count(&self) -> usize {
        self.rows
    }

    /// Number of occupied rows in a complete-domain root.
    #[inline]
    pub(in crate::geometry) fn count(&self, root: RowSet) -> usize {
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            return inline_to_mask(root, full).count_ones() as usize;
        }
        self.count_in(root, 0, self.rows)
    }

    /// Resolve an explicit branch; implicit empty and full roots have no slot.
    #[expect(
        clippy::indexing_slicing,
        reason = "an explicit root names a branch issued by this arena"
    )]
    fn explicit_branch(&self, id: usize) -> &Branch {
        &self.branches[id.wrapping_sub(RowSet::FIRST_EXPLICIT)]
    }

    fn count_in(&self, root: RowSet, start: usize, end: usize) -> usize {
        match root {
            RowSet::EMPTY => 0,
            RowSet::FULL => end.wrapping_sub(start),
            RowSet(id) => self.explicit_branch(id).count,
        }
    }

    fn children(&self, root: RowSet) -> [RowSet; 2] {
        match root {
            RowSet::EMPTY | RowSet::FULL => [root; 2],
            RowSet(id) => self.explicit_branch(id).children,
        }
    }

    /// Visit canonical row subranges occupied by both roots without materializing
    /// their intersection or expanding complete subtrees into individual rows.
    pub(in crate::geometry) fn common_ranges(
        &self,
        left: RowSet,
        right: RowSet,
        mut visit: impl FnMut(std::ops::Range<usize>),
    ) {
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            let mask = inline_to_mask(left, full) & inline_to_mask(right, full);
            if mask != 0 {
                common_ranges_inline_in(mask, 0, self.rows, &mut visit);
            }
            return;
        }
        self.common_ranges_in(left, right, 0, self.rows, &mut visit);
    }

    fn common_ranges_in(
        &self,
        left: RowSet,
        right: RowSet,
        start: usize,
        end: usize,
        visit: &mut impl FnMut(std::ops::Range<usize>),
    ) {
        if start == end || left == RowSet::EMPTY || right == RowSet::EMPTY {
            return;
        }
        if left == RowSet::FULL && right == RowSet::FULL {
            visit(start..end);
            return;
        }
        let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
        let [left_a, left_b] = self.children(left);
        let [right_a, right_b] = self.children(right);
        self.common_ranges_in(left_a, right_a, start, middle, visit);
        self.common_ranges_in(left_b, right_b, middle, end, visit);
    }

    /// Visit members not covered by any supplied root, skipping canonically
    /// identical and complete excluded subtrees before enumerating output rows.
    pub(in crate::geometry) fn rows_excluding(
        &self,
        root: RowSet,
        exclusions: &[RowSet],
        mut visit: impl FnMut(usize),
    ) {
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            let mut mask = inline_to_mask(root, full);
            for &excluded in exclusions {
                mask &= !inline_to_mask(excluded, full);
                if mask == 0 {
                    return;
                }
            }
            while mask != 0 {
                let row = mask.trailing_zeros() as usize;
                visit(row);
                mask &= mask.wrapping_sub(1);
            }
            return;
        }
        self.rows_excluding_in(root, exclusions, 0, self.rows, &mut visit);
    }

    fn rows_excluding_in(
        &self,
        root: RowSet,
        exclusions: &[RowSet],
        start: usize,
        end: usize,
        visit: &mut impl FnMut(usize),
    ) {
        if start == end
            || root == RowSet::EMPTY
            || exclusions
                .iter()
                .any(|&excluded| excluded == root || excluded == RowSet::FULL)
        {
            return;
        }
        if root == RowSet::FULL && exclusions.iter().all(|&root| root == RowSet::EMPTY) {
            for row in start..end {
                visit(row);
            }
            return;
        }
        let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
        let mut children = Vec::with_capacity(exclusions.len());
        let [left, right] = self.children(root);
        for (forward, child, start, end) in
            [(false, left, start, middle), (true, right, middle, end)]
        {
            children.clear();
            children.extend(exclusions.iter().filter_map(|&excluded| {
                let [left, right] = self.children(excluded);
                let root = if forward { right } else { left };
                (root != RowSet::EMPTY).then_some(root)
            }));
            self.rows_excluding_in(child, &children, start, end, visit);
        }
    }
}

impl RowSetBuilder {
    fn branch(&mut self, start: usize, end: usize, children: [RowSet; 2]) -> RowSet {
        if children == [RowSet::EMPTY; 2] {
            return RowSet::EMPTY;
        }
        if children == [RowSet::FULL; 2] {
            return RowSet::FULL;
        }
        let sets = &mut self.sets;
        *self
            .interned
            .entry((start, end, children))
            .or_insert_with(|| {
                let middle = start.midpoint(end);
                let [left, right] = children;
                let count = sets
                    .count_in(left, start, middle)
                    .wrapping_add(sets.count_in(right, middle, end));
                let root = RowSet::explicit(sets.branches.len());
                sets.branches.push(Branch {
                    start,
                    end,
                    children,
                    count,
                });
                root
            })
    }

    /// Return the same set with this admitted row's membership changed.
    #[inline]
    pub(in crate::geometry) fn set(&mut self, root: RowSet, row: usize, selected: bool) -> RowSet {
        debug_assert!(row < self.rows);
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            let bit = 1_usize << row;
            let mask = inline_to_mask(root, full);
            let next = if selected { mask | bit } else { mask & !bit };
            return inline_from_mask(next, full);
        }
        self.set_rows(root, std::slice::from_ref(&row), |_| selected)
    }

    /// Intern an initial dense membership without staging row ordinals.
    pub(in crate::geometry) fn initial_rows(&mut self, selected: impl Fn(usize) -> bool) -> RowSet {
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            let mut mask = 0_usize;
            for row in 0..self.rows {
                if selected(row) {
                    mask |= 1_usize << row;
                }
            }
            return inline_from_mask(mask, full);
        }
        self.initial_rows_in(0, self.rows, &selected)
    }

    fn initial_rows_in(
        &mut self,
        start: usize,
        end: usize,
        selected: &impl Fn(usize) -> bool,
    ) -> RowSet {
        match end.wrapping_sub(start) {
            0 => RowSet::EMPTY,
            1 => {
                if selected(start) {
                    RowSet::FULL
                } else {
                    RowSet::EMPTY
                }
            },
            _ => {
                let middle = start.midpoint(end);
                let left = self.initial_rows_in(start, middle, selected);
                let right = self.initial_rows_in(middle, end, selected);
                self.branch(start, end, [left, right])
            },
        }
    }

    /// Change an ordered unique row batch in one tree traversal.
    pub(in crate::geometry) fn set_rows(
        &mut self,
        root: RowSet,
        rows: &[usize],
        selected: impl Fn(usize) -> bool,
    ) -> RowSet {
        self.set_rows_with_work(root, rows, selected, &mut Unmetered)
            .expect("unmetered row update")
    }

    pub(in crate::geometry) fn set_rows_with_work(
        &mut self,
        root: RowSet,
        rows: &[usize],
        selected: impl Fn(usize) -> bool,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(rows.len().max(1) as u64)?;
            let full = inline_full_mask(self.rows);
            let mut mask = inline_to_mask(root, full);
            for &row in rows {
                debug_assert!(row < self.rows);
                let bit = 1_usize << row;
                if selected(row) {
                    mask |= bit;
                } else {
                    mask &= !bit;
                }
            }
            return Ok(inline_from_mask(mask, full));
        }
        self.set_rows_in(root, 0, self.rows, rows, &selected, work)
    }

    pub(in crate::geometry) fn set_with_work(
        &mut self,
        root: RowSet,
        row: usize,
        selected: bool,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            debug_assert!(row < self.rows);
            let full = inline_full_mask(self.rows);
            let bit = 1_usize << row;
            let mask = inline_to_mask(root, full);
            let next = if selected { mask | bit } else { mask & !bit };
            return Ok(inline_from_mask(next, full));
        }
        self.set_rows_with_work(root, std::slice::from_ref(&row), |_| selected, work)
    }

    fn set_rows_in(
        &mut self,
        root: RowSet,
        start: usize,
        end: usize,
        rows: &[usize],
        selected: &impl Fn(usize) -> bool,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        work.charge_into_error(1)?;
        if rows.is_empty() {
            return Ok(root);
        }
        if end.wrapping_sub(start) == 1 {
            return Ok(if selected(start) {
                RowSet::FULL
            } else {
                RowSet::EMPTY
            });
        }
        let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
        work.charge_product_into_error(rows.len().bit_width() as usize, 1)?;
        let (left, right) = rows.split_at(rows.partition_point(|&row| row < middle));
        let [a, b] = self.children(root);
        let children = [
            self.set_rows_in(a, start, middle, left, selected, work)?,
            self.set_rows_in(b, middle, end, right, selected, work)?,
        ];
        Ok(if children == [a, b] {
            root
        } else {
            self.branch(start, end, children)
        })
    }
}

impl RowSets {
    /// Membership of an admitted operand row in a complete-domain root.
    #[inline]
    pub(in crate::geometry) fn contains(&self, root: RowSet, row: usize) -> bool {
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            return (inline_to_mask(root, full) & (1_usize << row)) != 0;
        }
        let (mut root, mut start, mut end) = (root, 0_usize, self.rows);
        loop {
            match root {
                RowSet::EMPTY => return false,
                RowSet::FULL => return true,
                RowSet(id) => {
                    let branch = self.explicit_branch(id);
                    let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
                    if row < middle {
                        root = branch.children[0];
                        end = middle;
                    } else {
                        root = branch.children[1];
                        start = middle;
                    }
                },
            }
        }
    }
}

impl RowSetBuilder {
    #[inline]
    pub(in crate::geometry) fn union(&mut self, a: RowSet, b: RowSet) -> RowSet {
        self.union_with_work(a, b, &mut Unmetered)
            .expect("unmetered row algebra")
    }

    #[inline]
    pub(in crate::geometry) fn union_with_work(
        &mut self,
        a: RowSet,
        b: RowSet,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            let full = inline_full_mask(self.rows);
            return Ok(inline_from_mask(
                inline_to_mask(a, full) | inline_to_mask(b, full),
                full,
            ));
        }
        self.combine(Operation::Union, a, b, 0, self.rows, work)
    }

    #[cfg(test)]
    pub(in crate::geometry) fn intersection(&mut self, a: RowSet, b: RowSet) -> RowSet {
        self.intersection_with_work(a, b, &mut Unmetered)
            .expect("unmetered row algebra")
    }

    #[inline]
    pub(in crate::geometry) fn intersection_with_work(
        &mut self,
        a: RowSet,
        b: RowSet,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            let full = inline_full_mask(self.rows);
            return Ok(inline_from_mask(
                inline_to_mask(a, full) & inline_to_mask(b, full),
                full,
            ));
        }
        self.combine(Operation::Intersection, a, b, 0, self.rows, work)
    }

    #[cfg(test)]
    pub(in crate::geometry) fn difference(&mut self, a: RowSet, b: RowSet) -> RowSet {
        self.difference_with_work(a, b, &mut Unmetered)
            .expect("unmetered row algebra")
    }

    #[inline]
    pub(in crate::geometry) fn difference_with_work(
        &mut self,
        a: RowSet,
        b: RowSet,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            let full = inline_full_mask(self.rows);
            return Ok(inline_from_mask(
                inline_to_mask(a, full) & !inline_to_mask(b, full),
                full,
            ));
        }
        self.combine(Operation::Difference, a, b, 0, self.rows, work)
    }

    #[cfg(test)]
    pub(in crate::geometry) fn xor(&mut self, a: RowSet, b: RowSet) -> RowSet {
        self.xor_with_work(a, b, &mut Unmetered)
            .expect("unmetered row algebra")
    }

    #[inline]
    pub(in crate::geometry) fn xor_with_work(
        &mut self,
        a: RowSet,
        b: RowSet,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            let full = inline_full_mask(self.rows);
            return Ok(inline_from_mask(
                inline_to_mask(a, full) ^ inline_to_mask(b, full),
                full,
            ));
        }
        self.combine(Operation::Xor, a, b, 0, self.rows, work)
    }

    fn combine(
        &mut self,
        operation: Operation,
        a: RowSet,
        b: RowSet,
        start: usize,
        end: usize,
        work: &mut impl Work,
    ) -> Result<RowSet> {
        work.charge_into_error(1)?;
        match operation {
            Operation::Union => {
                if a == b || b == RowSet::EMPTY || a == RowSet::FULL {
                    return Ok(a);
                }
                if a == RowSet::EMPTY || b == RowSet::FULL {
                    return Ok(b);
                }
            },
            Operation::Intersection => {
                if a == b || b == RowSet::FULL || a == RowSet::EMPTY {
                    return Ok(a);
                }
                if a == RowSet::FULL || b == RowSet::EMPTY {
                    return Ok(b);
                }
            },
            Operation::Difference => {
                if a == b || a == RowSet::EMPTY || b == RowSet::FULL {
                    return Ok(RowSet::EMPTY);
                }
                if b == RowSet::EMPTY {
                    return Ok(a);
                }
            },
            Operation::Xor => {
                if a == b {
                    return Ok(RowSet::EMPTY);
                }
                if a == RowSet::EMPTY {
                    return Ok(b);
                }
                if b == RowSet::EMPTY {
                    return Ok(a);
                }
            },
        }
        let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
        let [a0, a1] = self.children(a);
        let [b0, b1] = self.children(b);
        let children = [
            self.combine(operation, a0, b0, start, middle, work)?,
            self.combine(operation, a1, b1, middle, end, work)?,
        ];
        Ok(if children == [a0, a1] {
            a
        } else if children == [b0, b1] {
            b
        } else {
            self.branch(start, end, children)
        })
    }

    /// Publish only branches reachable from the supplied cell roots.
    ///
    /// The returned mapping translates every supplied root into the frozen
    /// arena. Temporary update versions and hash keys end at this transition.
    #[cfg(test)]
    pub(in crate::geometry) fn finish(
        self,
        roots: impl Iterator<Item = RowSet>,
    ) -> (RowSets, RowRemap) {
        self.finish_with_work(roots, &mut Unmetered)
            .expect("unmetered row freeze")
    }

    pub(in crate::geometry) fn finish_with_work(
        self,
        roots: impl Iterator<Item = RowSet>,
        work: &mut impl Work,
    ) -> Result<(RowSets, RowRemap)> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            return Ok((self.sets, RowRemap::Identity));
        }
        let roots_count = self
            .sets
            .branches
            .len()
            .saturating_add(RowSet::FIRST_EXPLICIT);
        work.charge_product_into_error(roots_count, 4)?;
        let Self { mut sets, interned } = self;
        drop(interned);
        // During marking a live root maps to itself. EMPTY marks a dead
        // branch; the implicit EMPTY and FULL roots retain their identities.
        let mut mapping = RowRemap::Table(vec![RowSet::EMPTY; roots_count]);
        mapping.set(RowSet::FULL, RowSet::FULL);
        for root in roots {
            work.charge_into_error(1)?;
            mapping.set(root, root);
        }
        // Branches follow their children in arena order. Mark dependencies
        // backwards, then replace each live identity with its compacted ID.
        for (ordinal, branch) in sets.branches.iter().enumerate().rev() {
            if mapping.get(RowSet::explicit(ordinal)) != RowSet::EMPTY {
                for child in branch.children {
                    mapping.set(child, child);
                }
            }
        }
        let mut old = 0_usize;
        let mut new = 0_usize;
        sets.branches.retain_mut(|branch| {
            let id = RowSet::explicit(old);
            old = old.wrapping_add(1);
            if mapping.get(id) == RowSet::EMPTY {
                return false;
            }
            branch.children = branch.children.map(|root| mapping.get(root));
            mapping.set(id, RowSet::explicit(new));
            new = new.wrapping_add(1);
            true
        });
        sets.branches.shrink_to_fit();
        Ok((sets, mapping))
    }
}

impl RowSets {
    /// Visit only unequal branches; equal canonical subtrees require no work.
    pub(in crate::geometry) fn changed_rows(
        &self,
        a: RowSet,
        b: RowSet,
        mut visit: impl FnMut(usize),
    ) {
        self.changed_rows_with_work(a, b, &mut visit, &mut Unmetered)
            .expect("unmetered change traversal");
    }

    pub(in crate::geometry) fn changed_rows_with_work(
        &self,
        a: RowSet,
        b: RowSet,
        mut visit: impl FnMut(usize),
        work: &mut impl Work,
    ) -> Result<()> {
        if self.is_inline() {
            work.charge_into_error(1)?;
            let full = inline_full_mask(self.rows);
            let mut diff = inline_to_mask(a, full) ^ inline_to_mask(b, full);
            while diff != 0 {
                let row = diff.trailing_zeros() as usize;
                visit(row);
                diff &= diff.wrapping_sub(1);
            }
            return Ok(());
        }
        self.visit_changed(a, b, 0, self.rows, &mut visit, work)
    }

    fn visit_changed(
        &self,
        a: RowSet,
        b: RowSet,
        start: usize,
        end: usize,
        visit: &mut impl FnMut(usize),
        work: &mut impl Work,
    ) -> Result<()> {
        work.charge_into_error(1)?;
        if a == b {
            return Ok(());
        }
        if end.wrapping_sub(start) == 1 {
            visit(start);
            return Ok(());
        }
        let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
        let [a0, a1] = self.children(a);
        let [b0, b1] = self.children(b);
        self.visit_changed(a0, b0, start, middle, visit, work)?;
        self.visit_changed(a1, b1, middle, end, visit, work)
    }

    /// Lowest selected row, or ordinary absence for an empty root.
    #[inline]
    pub(in crate::geometry) fn first(&self, root: RowSet) -> Option<usize> {
        if root == RowSet::EMPTY || self.rows == 0 {
            return None;
        }
        if self.is_inline() {
            let full = inline_full_mask(self.rows);
            let mask = inline_to_mask(root, full);
            return (mask != 0).then(|| mask.trailing_zeros() as usize);
        }
        let (mut root, mut start, mut end) = (root, 0_usize, self.rows);
        while root != RowSet::FULL {
            let [a, b] = self.children(root);
            let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
            if a == RowSet::EMPTY {
                root = b;
                start = middle;
            } else {
                root = a;
                end = middle;
            }
        }
        Some(start)
    }

    /// Lend selected rows in ascending order without materializing membership.
    ///
    /// Complete subranges stream directly; finding the next selected subrange
    /// skips empty branches and takes at most the arena's logarithmic depth.
    pub(in crate::geometry) fn rows(&self, root: RowSet) -> impl Iterator<Item = usize> + '_ {
        let mut inline_mask = if self.is_inline() {
            inline_to_mask(root, inline_full_mask(self.rows))
        } else {
            0
        };
        let is_inline = self.is_inline();
        let mut next = 0_usize;
        let mut range = 0_usize..0_usize;
        std::iter::from_fn(move || {
            if is_inline {
                if inline_mask == 0 {
                    return None;
                }
                let row = inline_mask.trailing_zeros() as usize;
                inline_mask &= inline_mask.wrapping_sub(1);
                return Some(row);
            }
            loop {
                if let Some(row) = range.next() {
                    return Some(row);
                }
                range = self.next_range(root, 0, self.rows, next)?;
                next = range.end;
            }
        })
    }

    /// Find the first complete selected subrange at or beyond `next`.
    fn next_range(
        &self,
        root: RowSet,
        start: usize,
        end: usize,
        next: usize,
    ) -> Option<std::ops::Range<usize>> {
        if end <= next {
            return None;
        }
        match root {
            RowSet::EMPTY => None,
            RowSet::FULL => Some(start.max(next)..end),
            RowSet(_) => {
                let middle = start.wrapping_add(end.wrapping_sub(start) / 2);
                let [left, right] = self.children(root);
                self.next_range(left, start, middle, next)
                    .or_else(|| self.next_range(right, middle, end, next))
            },
        }
    }
}

crate::heapless!(Branch, RowSet);

impl crate::HeapSize for RowSets {
    fn heap_bytes(&self) -> usize {
        self.branches.heap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_initial_rows_share_the_canonical_update_root() {
        let mut empty = RowSetBuilder::new(0).unwrap();
        assert_eq!(
            empty.initial_rows(|_| unreachable!("empty domain")),
            RowSet::EMPTY
        );

        for domain in [7, 70] {
            let mut sets = RowSetBuilder::new(domain).unwrap();
            let selected = |row| matches!(row, 1 | 2 | 6);
            let root = sets.initial_rows(selected);
            assert_eq!(root, sets.set_rows(RowSet::EMPTY, &[1, 2, 6], |_| true));
            assert_eq!(sets.initial_rows(|_| true), RowSet::FULL);
        }
    }

    #[test]
    fn persistent_membership_and_set_algebra_preserve_earlier_versions() {
        for domain in [7, 70] {
            let mut sets = RowSetBuilder::new(domain).unwrap();
            let a = [0, 2, 6]
                .into_iter()
                .fold(RowSet::EMPTY, |root, row| sets.set(root, row, true));
            let b = [1, 2, 4, 6]
                .into_iter()
                .fold(RowSet::EMPTY, |root, row| sets.set(root, row, true));
            let union = sets.union(a, b);
            let intersection = sets.intersection(a, b);
            let difference = sets.difference(a, b);
            let xor = sets.xor(a, b);
            let without_zero = sets.set(a, 0, false);
            assert_eq!(without_zero, intersection);
            let (sets, remap) =
                sets.finish([a, b, union, intersection, difference, xor].into_iter());
            let [a, b, union, intersection, difference, xor] =
                [a, b, union, intersection, difference, xor].map(|root| remap.get(root));
            let members = |root| {
                (0..domain)
                    .filter(|&row| sets.contains(root, row))
                    .collect::<Vec<_>>()
            };
            assert_eq!(members(a), [0, 2, 6]);
            assert_eq!(members(b), [1, 2, 4, 6]);
            assert_eq!(members(union), [0, 1, 2, 4, 6]);
            assert_eq!(members(intersection), [2, 6]);
            assert_eq!(members(difference), [0]);
            assert_eq!(members(xor), [0, 1, 4]);
            assert_eq!(sets.count(union), 5);
            for root in [a, b, union, intersection, difference, xor, RowSet::EMPTY] {
                assert_eq!(sets.rows(root).collect::<Vec<_>>(), members(root));
            }
            let mut changed = Vec::new();
            sets.changed_rows(a, b, |row| changed.push(row));
            assert_eq!(changed, [0, 1, 4]);
            assert_eq!(sets.first(intersection), Some(2));
        }
    }

    #[test]
    fn finalization_keeps_children_but_retires_unpublished_roots() {
        let mut builder = RowSetBuilder::new(INLINE_MAX_ROWS + 8).unwrap();
        let dead = builder.set(RowSet::EMPTY, 7, true);
        let live = builder.set(RowSet::EMPTY, 0, true);
        let live = builder.set(live, 5, true);
        let (sets, remap) = builder.finish([live, live, RowSet::EMPTY].into_iter());
        assert_eq!(remap.get(dead), RowSet::EMPTY);
        assert_eq!(remap.get(RowSet::FULL), RowSet::FULL);
        assert_eq!(sets.rows(remap.get(live)).collect::<Vec<_>>(), [0, 5]);
    }

    #[test]
    fn ranking_respects_implicit_full_ranges_and_lowest_row_ties() {
        let mut sets = RowSetBuilder::new(7).unwrap();
        let all = (0..7).fold(RowSet::EMPTY, |root, row| sets.set(root, row, true));
        let subset = sets.set(all, 0, false);
        let subset = sets.set(subset, 3, false);
        let scores = [1.0, 8.0, 8.0, 0.5, 4.0, 3.0, 2.0];
        let minimum = sets.ranking_by(&scores, false, f64::total_cmp);
        let maximum = sets.ranking_by(&scores, true, f64::total_cmp);
        assert_eq!(minimum.winner(all), Some(3));
        assert_eq!(minimum.winner(subset), Some(6));
        assert_eq!(maximum.winner(all), Some(1));
        assert_eq!(maximum.winner(subset), Some(1));
        assert_eq!(maximum.winner(RowSet::EMPTY), None);
        assert_eq!(sets.rows(all).collect::<Vec<_>>(), [0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(sets.rows(subset).collect::<Vec<_>>(), [1, 2, 4, 5, 6]);
        let empty = RowSetBuilder::new(0).unwrap();
        assert_eq!(empty.rows(RowSet::EMPTY).next(), None);
    }

    #[test]
    fn common_ranges_inline_matches_canonical_tree_subranges() {
        fn collect_canonical(rows: usize, members: &[usize]) -> Vec<std::ops::Range<usize>> {
            let mut builder = RowSetBuilder::new(rows).unwrap();
            let root = members
                .iter()
                .copied()
                .fold(RowSet::EMPTY, |acc, row| builder.set(acc, row, true));
            let (sets, remap) = builder.finish(std::iter::once(root));
            let root = remap.get(root);
            let mut ranges = Vec::new();
            sets.common_ranges(root, root, |range| ranges.push(range));
            ranges
        }

        fn valid_nodes(start: usize, end: usize, out: &mut Vec<std::ops::Range<usize>>) {
            if start == end {
                return;
            }
            out.push(start..end);
            if end - start > 1 {
                let mid = start + (end - start) / 2;
                valid_nodes(start, mid, out);
                valid_nodes(mid, end, out);
            }
        }

        // Non-dyadic runs must decompose into the exact binary-tree ranges
        // visited by `RowTraversal::select` (start..middle, middle..end).
        assert_eq!(collect_canonical(16, &[0, 1, 2]), vec![0..2, 2..3]);
        assert_eq!(collect_canonical(16, &[1, 2, 3, 4, 5, 6]), vec![
            1..2,
            2..4,
            4..6,
            6..7
        ]);
        assert_eq!(collect_canonical(16, &(0..16).collect::<Vec<_>>()), vec![
            0..16
        ]);
        assert_eq!(collect_canonical(7, &[0, 1, 2, 3, 4]), vec![0..3, 3..5]);
        // Every range emitted for inline domains must be an exact node of the
        // `0..rows` binary split tree.
        for rows in [5, 16, 17, INLINE_MAX_ROWS] {
            let mut nodes = Vec::new();
            valid_nodes(0, rows, &mut nodes);
            let members: Vec<usize> = (1..rows.saturating_sub(1)).collect();
            let emitted = collect_canonical(rows, &members);
            for range in &emitted {
                assert!(
                    nodes.contains(range),
                    "rows={rows}: emitted non-canonical range {range:?}"
                );
            }
            let expanded: Vec<usize> = emitted.into_iter().flatten().collect();
            assert_eq!(expanded, members);
        }
    }
}
