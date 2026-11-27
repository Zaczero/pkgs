//! Generic hierarchical cell-set algebra.
//!
//! `CanonicalCellSet` stores a normalized, non-overlapping, sibling-merged
//! representation in descendant-range order for the algorithms. Its public
//! conversion is explicitly sorted by each cell's `public_key`, so internal
//! range order never becomes an accidental Python ordering contract.

use super::cell::HierarchicalCell;

/// A canonical cell set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CanonicalCellSet<C: HierarchicalCell> {
    cells: Vec<C>,
}

impl<C: HierarchicalCell> CanonicalCellSet<C> {
    /// Normalize an arbitrary finite vector.
    pub(crate) fn new(cells: Vec<C>) -> Self {
        Self::from_range_sorted(normalize_with_floor(cells, 0))
    }

    const fn from_range_sorted(cells: Vec<C>) -> Self {
        Self { cells }
    }

    pub(crate) fn as_slice(&self) -> &[C] {
        &self.cells
    }

    /// Consume the set in the grid family's documented public identity order.
    /// The range-canonical storage is never exposed to callers.
    pub(crate) fn into_public_vec(mut self) -> Vec<C> {
        if !self.cells.is_sorted_by_key(|cell| cell.public_key()) {
            self.cells.sort_unstable_by_key(|cell| cell.public_key());
        }
        self.cells
    }
}

/// Bit-level H3 resolution (`0..=15`) from a validated `CellIndex` bit pattern.
#[inline]
const fn h3_res(raw: u64) -> u8 {
    ((raw >> 52) & 0xF) as u8
}

/// Bitmask covering unused H3 child digits below resolution `res`.
#[inline]
const fn h3_unused_mask(res: u8) -> u64 {
    let shift = 45_u32.wrapping_sub(3_u32.wrapping_mul(res as u32));
    (1_u64 << shift).wrapping_sub(1)
}

/// Packed `(range_min << 4) | res` sort key: orders ascending by descendant
/// range start, with coarser ancestors first on ties.
#[inline]
const fn h3_sort_key(raw: u64) -> u64 {
    let res = h3_res(raw);
    let range_min = raw & !h3_unused_mask(res) & ((1_u64 << 52) - 1);
    (range_min << 4) | (res as u64)
}

/// Immediate H3 parent raw bits for a valid cell with `res > 0`.
#[inline]
const fn h3_parent_raw(raw: u64, res: u8) -> u64 {
    let parent_res = res.wrapping_sub(1);
    let child_digit_shift = 45_u32.wrapping_sub(3_u32.wrapping_mul(res as u32));
    (raw & !(0xF_u64 << 52)) | ((parent_res as u64) << 52) | (7_u64 << child_digit_shift)
}

/// Whether valid H3 cell `ancestor` contains `cell` (including equality).
#[inline]
const fn h3_contains(ancestor_raw: u64, ancestor_res: u8, cell_raw: u64, cell_res: u8) -> bool {
    if cell_res < ancestor_res {
        return false;
    }
    let prefix_mask = ((1_u64 << 52) - 1) & !h3_unused_mask(ancestor_res);
    ((cell_raw ^ ancestor_raw) & prefix_mask) == 0
}

#[expect(
    clippy::indexing_slicing,
    reason = "sibling compaction bounds tail_start against out.len() before indexing"
)]
fn compact_h3_tail<const FLOOR_ZERO: bool>(out: &mut Vec<h3o::CellIndex>, floor: u8) {
    let mut raw = u64::from(*out.last().expect("pushed H3 cell is present"));
    let mut res = h3_res(raw);
    loop {
        if FLOOR_ZERO {
            if res == 0 {
                break;
            }
        } else if res <= floor {
            break;
        }
        // In H3, both hexagon children (digits 0..=6) and pentagon children
        // (digits 0, 2..=6) end at digit 6. Skip 6/7 cells without touching
        // the parent or scanning the output tail.
        let digit_shift = 45_u32.wrapping_sub(3_u32.wrapping_mul(u32::from(res)));
        if ((raw >> digit_shift) & 7) != 6 {
            break;
        }
        let parent_raw = h3_parent_raw(raw, res);
        let parent = h3o::CellIndex::try_from(parent_raw)
            .expect("valid non-base H3 cell has a valid parent index");
        let count = if parent.is_pentagon() { 6 } else { 7 };
        if out.len() < count {
            break;
        }
        let tail_start = out.len().wrapping_sub(count);
        // Mask covering mode, resolution, base cell, and digits 1..(res - 1).
        let parent_mask =
            !((1_u64 << (48_u32.wrapping_sub(3_u32.wrapping_mul(u32::from(res))))).wrapping_sub(1));
        let mut all_siblings = true;
        for &sibling in &out[tail_start..out.len().wrapping_sub(1)] {
            if (u64::from(sibling) ^ raw) & parent_mask != 0 {
                all_siblings = false;
                break;
            }
        }
        if !all_siblings {
            break;
        }
        out.truncate(tail_start);
        out.push(parent);
        raw = parent_raw;
        res = res.wrapping_sub(1);
    }
}

fn normalize_h3_with_floor_impl<const FLOOR_ZERO: bool>(
    cells: &mut Vec<h3o::CellIndex>,
    floor: u8,
) {
    if cells.len() <= 1 {
        return;
    }
    let Some(&first) = cells.first() else {
        return;
    };
    let first_res = h3_res(u64::from(first));
    let uniform_res = cells
        .iter()
        .all(|&cell| h3_res(u64::from(cell)) == first_res);
    if uniform_res {
        // Same-resolution H3 cells share identical mode/resolution/unused bits,
        // so raw `u64` order matches descendant-range order AND public order,
        // and distinct cells never contain one another.
        cells.sort_unstable_by_key(|&cell| u64::from(cell));
        cells.dedup();
        if (!FLOOR_ZERO && first_res <= floor) || first_res == 0 {
            return;
        }
        let mut out: Vec<h3o::CellIndex> = Vec::with_capacity(cells.len());
        for cell in cells.drain(..) {
            out.push(cell);
            compact_h3_tail::<FLOOR_ZERO>(&mut out, floor);
        }
        *cells = out;
        return;
    }

    cells.sort_unstable_by_key(|&cell| h3_sort_key(u64::from(cell)));
    cells.dedup();
    let mut out: Vec<h3o::CellIndex> = Vec::with_capacity(cells.len());
    for cell in cells.drain(..) {
        let cell_raw = u64::from(cell);
        let cell_res = h3_res(cell_raw);
        if let Some(&last) = out.last() {
            let last_raw = u64::from(last);
            if h3_contains(last_raw, h3_res(last_raw), cell_raw, cell_res) {
                continue;
            }
        }
        out.push(cell);
        compact_h3_tail::<FLOOR_ZERO>(&mut out, floor);
    }
    *cells = out;
}

/// Direct H3 compaction returning cells in documented public identity order.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "exposed as a pub(crate) direct H3 compaction entrypoint for grid/Python wiring"
    )
)]
pub(crate) fn compact_h3_with_floor(
    mut cells: Vec<h3o::CellIndex>,
    floor: u8,
) -> Vec<h3o::CellIndex> {
    if floor == 0 {
        normalize_h3_with_floor_impl::<true>(&mut cells, 0);
    } else {
        normalize_h3_with_floor_impl::<false>(&mut cells, floor);
    }
    if !cells.is_sorted_by_key(|&cell| u64::from(cell)) {
        cells.sort_unstable_by_key(|&cell| u64::from(cell));
    }
    cells
}

/// Canonicalize with sibling groups never merging into parents coarser than
/// `floor` (cells already coarser pass through unchanged). The returned set's
/// public conversion follows the family's explicit identity order.
fn normalize_with_floor<C: HierarchicalCell>(mut cells: Vec<C>, floor: u8) -> Vec<C> {
    if cells.len() <= 1 {
        return cells;
    }
    if let Some(h3_cells) =
        (&mut cells as &mut dyn std::any::Any).downcast_mut::<Vec<h3o::CellIndex>>()
    {
        if floor == 0 {
            normalize_h3_with_floor_impl::<true>(h3_cells, 0);
        } else {
            normalize_h3_with_floor_impl::<false>(h3_cells, floor);
        }
        return cells;
    }
    // Ancestors first on equal range starts, so absorption is a single
    // forward pass.
    cells.sort_unstable_by(|a, b| {
        a.range_min()
            .cmp(&b.range_min())
            .then(b.range_max().cmp(&a.range_max()))
    });
    cells.dedup();
    let mut out: Vec<C> = Vec::with_capacity(cells.len());
    for cell in cells {
        if out.last().is_some_and(|&last| last.contains(cell)) {
            continue;
        }
        out.push(cell);
        // Merge complete sibling groups (cascading upward). `out` is sorted,
        // distinct, and free of containment, so `count` cells one level below
        // `parent` and inside its range are exactly its children.
        while let Some(&last) = out.last() {
            let Some(parent) = last.parent() else {
                break;
            };
            if floor > 0 && parent.depth() < floor {
                break;
            }
            if last.range_max() != parent.range_max() {
                break;
            }
            let count = parent.child_count();
            if out.len() < count {
                break;
            }
            let child_depth = parent
                .depth()
                .checked_add(1)
                .expect("a parent with children has a representable child depth");
            let tail_start = out
                .len()
                .checked_sub(count)
                .expect("a complete child group fits in the output prefix");
            let tail = out
                .get(tail_start..)
                .expect("the complete child group lies in the output prefix");
            if !tail.first().is_some_and(|&first| parent.contains(first))
                || !tail.iter().all(|&cell| cell.depth() == child_depth)
            {
                break;
            }
            out.truncate(tail_start);
            out.push(parent);
        }
    }
    out
}

/// Compact to the coarsest covering with merging stopped at `floor`
/// (cells already coarser than the floor pass through unchanged).
pub(crate) fn compact_with_floor<C: HierarchicalCell>(
    cells: Vec<C>,
    floor: u8,
) -> CanonicalCellSet<C> {
    CanonicalCellSet::from_range_sorted(normalize_with_floor(cells, floor))
}

/// Expand every cell to `target` (each must be at or above it). Overlapping
/// inputs collapse to a canonical set in public order. The only bounds are
/// checked arithmetic and allocator capacity; there is no fixed cell count
/// budget.
pub(crate) fn uncompact<C: HierarchicalCell>(
    cells: &[C],
    target: u8,
) -> crate::error::Result<CanonicalCellSet<C>> {
    let canonical = CanonicalCellSet::new(cells.to_vec());
    uncompact_canonical(&canonical, target)
}

fn checked_estimate<C: HierarchicalCell>(cells: &[C], target: u8) -> crate::error::Result<usize> {
    let mut estimated = 0_usize;
    for &cell in cells {
        let count = usize::try_from(cell.descendant_count(target))
            .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        estimated = estimated
            .checked_add(count)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
    }
    Ok(estimated)
}

fn uncompact_canonical<C: HierarchicalCell>(
    cells: &CanonicalCellSet<C>,
    target: u8,
) -> crate::error::Result<CanonicalCellSet<C>> {
    let estimated = checked_estimate(cells.as_slice(), target)?;
    let mut out = Vec::with_capacity(estimated);
    let mut stack = Vec::with_capacity(cells.as_slice().len());
    stack.extend(cells.as_slice().iter().rev().copied());
    while let Some(cell) = stack.pop() {
        if cell.depth() >= target {
            out.push(cell);
        } else {
            let children_start = stack.len();
            let children = cell.children();
            stack.reserve(children.len());
            stack.extend(children);
            stack
                .get_mut(children_start..)
                .expect("all children were appended to the expansion stack")
                .reverse();
        }
    }
    Ok(CanonicalCellSet::from_range_sorted(out))
}

/// Hierarchy-aware union: the normalized combination of both sets.
pub(crate) fn union<C: HierarchicalCell>(
    left: CanonicalCellSet<C>,
    right: CanonicalCellSet<C>,
) -> CanonicalCellSet<C> {
    let mut cells = left;
    cells.cells.extend(right.cells);
    CanonicalCellSet::new(cells.cells)
}

/// Hierarchy-aware intersection of two NORMALIZED sets: overlap implies
/// containment, so the finer cell survives on each overlapping range.
pub(crate) fn intersection<C: HierarchicalCell>(
    left: &CanonicalCellSet<C>,
    right: &CanonicalCellSet<C>,
) -> CanonicalCellSet<C> {
    let mut out = Vec::with_capacity(left.cells.len().min(right.cells.len()));
    let mut left_cells = left.cells.iter().copied().peekable();
    let mut right_cells = right.cells.iter().copied().peekable();
    while let (Some(&a), Some(&b)) = (left_cells.peek(), right_cells.peek()) {
        if a.range_max() < b.range_min() {
            left_cells.next();
        } else if b.range_max() < a.range_min() {
            right_cells.next();
        } else {
            out.push(if a.contains(b) { b } else { a });
            if a.range_max() < b.range_max() {
                left_cells.next();
            } else {
                right_cells.next();
            }
        }
    }
    CanonicalCellSet::from_range_sorted(out)
}

/// Hierarchy-aware difference of two NORMALIZED sets: cells partially
/// covered by `right` split into children until the remainder is exact
/// (recursion bottoms out at the system's maximum depth).
pub(crate) fn difference<C: HierarchicalCell>(
    left: &CanonicalCellSet<C>,
    right: &CanonicalCellSet<C>,
) -> CanonicalCellSet<C> {
    fn subtract<C: HierarchicalCell>(cell: C, subtrahend: &[C], out: &mut Vec<C>) {
        let start = subtrahend.partition_point(|member| member.range_max() < cell.range_min());
        let suffix = subtrahend
            .get(start..)
            .expect("partition point is within the normalized set");
        let overlap_len = suffix.partition_point(|member| member.range_min() <= cell.range_max());
        let end = start
            .checked_add(overlap_len)
            .expect("overlap end is within the normalized set");
        let overlapping = subtrahend
            .get(start..end)
            .expect("overlap range is within the normalized set");
        match overlapping.first().copied() {
            None => out.push(cell),
            Some(first) if !first.contains(cell) && cell.depth() < C::max_depth() => {
                for child in cell.children() {
                    subtract(child, overlapping, out);
                }
            },
            Some(_) => {},
        }
    }
    let mut out = Vec::with_capacity(left.cells.len());
    for &cell in &left.cells {
        subtract(cell, &right.cells, &mut out);
    }
    CanonicalCellSet::from_range_sorted(out)
}

/// Whether a NORMALIZED set contains `cell` entirely (some member is an
/// ancestor-or-equal of it).
#[cfg(test)]
pub(crate) fn contains_any<C: HierarchicalCell>(cells: &[C], cell: C) -> bool {
    let index = cells.partition_point(|member| member.range_min() <= cell.range_min());
    cells
        .get(..index)
        .and_then(|prefix| prefix.last())
        .is_some_and(|previous| previous.range_max() >= cell.range_max())
}

/// Whether a NORMALIZED set overlaps `cell` at all (test oracle helper; the
/// production difference traversal carries narrowed overlapping slices).
#[cfg(test)]
pub(crate) fn intersects_any<C: HierarchicalCell>(cells: &[C], cell: C) -> bool {
    let index = cells.partition_point(|member| member.range_max() < cell.range_min());
    index < cells.len() && cells[index].range_min() <= cell.range_max()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::super::geohash::Geohash;
    use super::super::s2::cellid::CellId;
    use super::super::tile::Tile;
    use super::*;

    static ROOT_CHILD_ENUMERATIONS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct InstrumentedId(u8);

    impl HierarchicalCell for InstrumentedId {
        fn depth(self) -> u8 {
            u8::from(self.0 != 0)
        }

        fn max_depth() -> u8 {
            1
        }

        fn public_key(self) -> u64 {
            u64::from(self.0)
        }

        fn range_min(self) -> u64 {
            u64::from(self.0)
        }

        fn range_max(self) -> u64 {
            if self == Self(0) {
                2
            } else {
                u64::from(self.0)
            }
        }

        fn parent(self) -> Option<Self> {
            None
        }

        fn child_count(self) -> usize {
            2
        }

        fn children(self) -> impl ExactSizeIterator<Item = Self> {
            if self == Self(0) {
                ROOT_CHILD_ENUMERATIONS.fetch_add(1, Ordering::Relaxed);
            }
            [Self(1), Self(2)].into_iter()
        }
    }

    fn assert_uncompact_order<C: HierarchicalCell + std::fmt::Debug>(
        roots: [C; 2],
        target: u8,
        inputs: &[C],
    ) {
        let roots = CanonicalCellSet::new(roots.into_iter().collect());
        let expected = roots
            .as_slice()
            .iter()
            .flat_map(|&root| {
                HierarchicalCell::children(root)
                    .flat_map(HierarchicalCell::children)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let expanded = uncompact(inputs, target).unwrap();
        assert_eq!(expanded.as_slice(), expected);
        assert!(
            expanded
                .as_slice()
                .array_windows::<2>()
                .all(|[a, b]| a.range_min() < b.range_min())
        );
    }

    #[test]
    fn geohash_set_algebra_identities() {
        let base = Geohash::from_lonlat(13.4, 52.5, 4);
        let children: Vec<_> = HierarchicalCell::children(base).collect();
        let left = CanonicalCellSet::new(vec![base]);
        let right = CanonicalCellSet::new(children[..2].to_vec());

        assert_eq!(union(left.clone(), right.clone()), left);
        assert_eq!(intersection(&left, &right), right);
        let expected = CanonicalCellSet::new(children[2..].to_vec());
        assert_eq!(difference(&left, &right), expected);
        assert!(difference(&left, &left).as_slice().is_empty());
        let empty = CanonicalCellSet::new(Vec::new());
        assert_eq!(difference(&left, &empty), left);
        // A complete sibling group merges back into the parent.
        assert_eq!(
            CanonicalCellSet::new(HierarchicalCell::children(base).collect::<Vec<_>>())
                .into_public_vec(),
            vec![base]
        );
        assert!(contains_any(left.as_slice(), children[7]));
        assert!(intersects_any(right.as_slice(), base));
        assert!(!contains_any(right.as_slice(), base));
        assert!(!intersects_any(right.as_slice(), children[5]));
    }

    #[test]
    fn tile_set_algebra_identities() {
        let base = Tile::from_lonlat(13.4, 52.5, 8).expect("in domain");
        let children: Vec<_> = HierarchicalCell::children(base).collect();
        let left = CanonicalCellSet::new(vec![base]);
        let right = CanonicalCellSet::new(children[..2].to_vec());

        assert_eq!(union(left.clone(), right.clone()), left);
        assert_eq!(intersection(&left, &right), right);
        assert_eq!(
            difference(&left, &right),
            CanonicalCellSet::new(children[2..].to_vec())
        );
        assert!(difference(&left, &left).as_slice().is_empty());
        assert_eq!(
            CanonicalCellSet::new(HierarchicalCell::children(base).collect::<Vec<_>>())
                .into_public_vec(),
            vec![base]
        );
        // Range keys nest: every child range inside the parent's.
        for child in &children {
            assert!(base.range_min() <= child.range_min());
            assert!(child.range_max() <= base.range_max());
        }
    }

    #[test]
    fn uncompact_normalizes_and_preserves_tile_range_order() {
        let first = Tile { z: 5, x: 3, y: 7 };
        let second = Tile { z: 5, x: 20, y: 11 };
        let first_child = first.children()[0];
        assert_uncompact_order([first, second], 7, &[
            second,
            first_child,
            first,
            second,
            first_child,
        ]);
    }

    #[test]
    fn uncompact_normalizes_and_preserves_geohash_range_order() {
        let first = Geohash::parse("u").unwrap();
        let second = Geohash::parse("e").unwrap();
        let first_child = first.children().next().unwrap();
        assert_uncompact_order([first, second], 3, &[
            second,
            first_child,
            first,
            second,
            first_child,
        ]);
    }

    #[test]
    fn uncompact_normalizes_and_preserves_s2_range_order() {
        let first = CellId::from_lonlat(-120.0, 30.0).parent(5).unwrap();
        let second = CellId::from_lonlat(120.0, 30.0).parent(5).unwrap();
        let first_child = first.children().unwrap()[0];
        assert_uncompact_order([first, second], 7, &[
            second,
            first_child,
            first,
            second,
            first_child,
        ]);
    }

    #[test]
    fn uncompact_normalizes_roots_before_expansion() {
        ROOT_CHILD_ENUMERATIONS.store(0, Ordering::Relaxed);
        let expanded = uncompact(
            &[InstrumentedId(0), InstrumentedId(1), InstrumentedId(0)],
            1,
        )
        .unwrap();

        assert_eq!(expanded.into_public_vec(), vec![
            InstrumentedId(1),
            InstrumentedId(2)
        ]);
        assert_eq!(ROOT_CHILD_ENUMERATIONS.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn compact_h3_fast_path_handles_hexagons_pentagons_mixed_res_and_floors() {
        let hex_parent = h3o::CellIndex::try_from(0x0842_A107_FFFF_FFFF_u64).unwrap();
        let hex_children: Vec<h3o::CellIndex> =
            hex_parent.children(h3o::Resolution::Five).collect();
        assert_eq!(hex_children.len(), 7);
        assert_eq!(compact_h3_with_floor(hex_children.clone(), 0), vec![
            hex_parent
        ]);
        assert_eq!(compact_h3_with_floor(hex_children.clone(), 4), vec![
            hex_parent
        ]);
        assert_eq!(compact_h3_with_floor(hex_children, 5).len(), 7);

        // Pentagon base cell (base cell 4 is a pentagon): 6 children compact to parent.
        let pent_parent = h3o::CellIndex::base_cells()
            .find(|cell| cell.is_pentagon())
            .expect("H3 has pentagon base cells");
        let pent_children: Vec<h3o::CellIndex> =
            pent_parent.children(h3o::Resolution::Two).collect();
        assert_eq!(compact_h3_with_floor(pent_children.clone(), 0), vec![
            pent_parent
        ]);
        assert_eq!(compact_h3_with_floor(pent_children.clone(), 1).len(), 6);

        // Mixed resolutions with redundant descendants + duplicates.
        let mut mixed = pent_children;
        mixed.push(pent_parent);
        mixed.push(hex_parent);
        mixed.extend(hex_parent.children(h3o::Resolution::Six).take(3));
        let mut expected = vec![pent_parent, hex_parent];
        expected.sort_unstable_by_key(|&cell| u64::from(cell));
        assert_eq!(compact_h3_with_floor(mixed.clone(), 0), expected);
        assert_eq!(CanonicalCellSet::new(mixed).into_public_vec(), expected);
    }
}
