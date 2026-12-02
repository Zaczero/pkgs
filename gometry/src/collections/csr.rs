//! Ragged row construction and storage with checked, monotonic offsets.

use crate::error::{ResourceError, Result};

pub(crate) trait CsrOffset: Copy + Default + Ord {
    fn checked_end(end: usize) -> Result<Self>;
}

impl CsrOffset for usize {
    fn checked_end(end: usize) -> Result<Self> {
        Ok(end)
    }
}

impl CsrOffset for i64 {
    #[inline]
    fn checked_end(end: usize) -> Result<Self> {
        Self::try_from(end).map_err(|_| ResourceError::SizeOverflow.into())
    }
}

impl CsrOffset for i32 {
    #[inline]
    fn checked_end(end: usize) -> Result<Self> {
        Self::try_from(end)
            .map_err(|_| crate::geometry::GeometryErrorKind::OffsetCapacityExceeded.into())
    }
}

/// One generic CSR owner for ragged output. Every row end is monotonic and
/// representable in its stored offset width before it is retained. Empty offsets
/// mean the implicit initial zero; the finished zero-row representation is `[0]`.
pub(crate) struct CsrBuilder<T, Offset = i64> {
    values: Vec<T>,
    offsets: Vec<Offset>,
}

impl<T, Offset: CsrOffset> CsrBuilder<T, Offset> {
    pub(crate) const fn new() -> Self {
        Self {
            values: Vec::new(),
            offsets: Vec::new(),
        }
    }

    /// Reserve exact, already-validated capacities for values and rows.
    pub(crate) fn with_capacity(value_capacity: usize, row_capacity: usize) -> Self {
        Self {
            values: Vec::with_capacity(value_capacity),
            offsets: Vec::with_capacity(row_capacity.wrapping_add(1)),
        }
    }

    pub(crate) fn reserve_rows(&mut self, additional: usize) {
        self.offsets
            .reserve(additional.wrapping_add(usize::from(self.offsets.is_empty())));
    }

    fn release(&mut self) {
        self.values = Vec::new();
        self.offsets = Vec::new();
    }

    pub(crate) fn push_row(&mut self, values: impl IntoIterator<Item = T>) -> Result<()> {
        self.values.extend(values);
        let end = self.values.len();
        self.push_end(end)
    }

    /// Transfer one staged row in order, leaving the scratch allocation with
    /// the caller for the next row. The scratch is emptied even if its end is
    /// rejected by the destination offset width.
    pub(crate) fn append_row(&mut self, scratch: &mut Vec<T>) -> Result<()> {
        self.values.append(scratch);
        self.push_end(self.values.len())
    }

    /// The last retained end, or the implicit zero of a new CSR column.
    pub(crate) fn last_end(&self) -> Offset {
        self.offsets.last().copied().unwrap_or_default()
    }

    /// Append a checked row end after values have been emitted. This is also
    /// used by packed representations whose physical value count differs from
    /// the logical row count (for example, four vertices per triangle).
    #[inline]
    pub(crate) fn push_end(&mut self, end: usize) -> Result<()> {
        let end = match Offset::checked_end(end) {
            Ok(end) => end,
            Err(error) => {
                self.release();
                return Err(error);
            },
        };
        let last = self.last_end();
        if end < last {
            self.release();
            return Err(crate::geometry::GeometryErrorKind::MalformedCsrOffsets.into());
        }
        if self.offsets.is_empty() {
            self.offsets.push(Offset::default());
        }
        self.offsets.push(end);
        Ok(())
    }

    pub(crate) const fn len(&self) -> usize {
        self.values.len()
    }

    pub(crate) const fn row_count(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    pub(crate) const fn values_mut(&mut self) -> &mut Vec<T> {
        &mut self.values
    }

    pub(crate) fn finish(self) -> (Vec<T>, Vec<Offset>) {
        let Self {
            values,
            mut offsets,
        } = self;
        if offsets.is_empty() {
            offsets.push(Offset::default());
        }
        (values, offsets)
    }
}

/// Packed physical rows addressing their own value bank.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CsrRows<T> {
    values: Vec<T>,
    offsets: Vec<usize>,
}

impl<T> CsrRows<T> {
    /// Retain a value bank with exactly one value in each physical row.
    pub(crate) fn singleton_rows(values: Vec<T>) -> Self {
        let offsets = (0..=values.len()).collect();
        Self { values, offsets }
    }

    /// Admit a known number of empty physical rows, with no value storage.
    pub(crate) fn empty(rows: usize) -> Self {
        Self {
            values: Vec::new(),
            offsets: vec![0; rows.wrapping_add(1)],
        }
    }

    /// Physical rows in the issuing column, including empty rows.
    pub(crate) const fn row_count(&self) -> usize {
        self.offsets.len().wrapping_sub(1)
    }

    /// Reverse elements inside each row without changing its domain or bounds.
    pub(crate) fn reverse_each_row(&mut self) {
        let mut rest = self.values.as_mut_slice();
        for &[start, end] in self.offsets.array_windows::<2>() {
            let (row, trailing) = rest.split_at_mut(end.wrapping_sub(start));
            row.reverse();
            rest = trailing;
        }
    }

    /// Borrow the flattened values in physical row order.
    pub(crate) const fn values(&self) -> &[T] {
        self.values.as_slice()
    }

    /// Bytes reserved for the value and offset buffers, excluding value-owned allocations.
    pub(crate) const fn buffer_bytes(&self) -> usize {
        self.values
            .capacity()
            .wrapping_mul(std::mem::size_of::<T>())
            .wrapping_add(
                self.offsets
                    .capacity()
                    .wrapping_mul(std::mem::size_of::<usize>()),
            )
    }

    /// Borrow one row, including an empty row. The caller supplies an admitted row ordinal.
    pub(crate) fn row(&self, row: usize) -> &[T] {
        self.get_row(row).expect("admitted CSR row ordinal")
    }

    /// Borrow a physical row by ordinal, if present.
    pub(crate) fn get_row(&self, row: usize) -> Option<&[T]> {
        let &bounds = self.offsets.array_windows::<2>().nth(row)?;
        Some(self.between(bounds))
    }

    /// Convert the values one-for-one without changing row boundaries or order.
    pub(crate) fn map_values<U>(&self, transform: impl FnMut(&T) -> U) -> CsrRows<U> {
        CsrRows {
            values: self.values.iter().map(transform).collect(),
            offsets: self.offsets.clone(),
        }
    }

    /// Stream all physical rows in their original order, including empty rows.
    pub(crate) fn rows(&self) -> impl ExactSizeIterator<Item = &[T]> + '_ {
        self.offsets
            .array_windows::<2>()
            .map(move |&bounds| self.between(bounds))
    }

    /// Lengths of the physical rows, without reading their value bank.
    pub(crate) fn row_lengths(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.offsets
            .array_windows::<2>()
            .map(|&[start, end]| end.wrapping_sub(start))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "monotonic ends were admitted against this exact value bank"
    )]
    fn between(&self, [lo, hi]: [usize; 2]) -> &[T] {
        &self.values[lo..hi]
    }
}

impl<T: Copy> CsrRows<T> {
    /// Group admitted paired entries `(left, right)` per item into CSR rows,
    /// preserving forward order within each row with a single tight pass per
    /// stage (no `flat_map` or double-ended iterator overhead).
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted row IDs bound counts and the reverse scatter fills each counted bucket"
    )]
    pub(crate) fn group_admitted_pairs<F>(
        rows: usize,
        count: usize,
        mut pair_at: F,
        fill: T,
    ) -> Self
    where
        F: FnMut(usize) -> [(usize, T); 2],
    {
        let mut offsets = vec![0_usize; rows.wrapping_add(1)];
        let (sentinel, cursors) = offsets.split_last_mut().expect("CSR has an end offset");
        for i in 0..count {
            let [(r0, _), (r1, _)] = pair_at(i);
            cursors[r0] = cursors[r0].wrapping_add(1);
            cursors[r1] = cursors[r1].wrapping_add(1);
        }
        let mut end = 0_usize;
        for cursor in &mut *cursors {
            end = end.wrapping_add(*cursor);
            *cursor = end;
        }
        *sentinel = end;
        let mut values = vec![fill; end];
        for i in (0..count).rev() {
            let [(r0, v0), (r1, v1)] = pair_at(i);
            let c1 = &mut cursors[r1];
            *c1 = c1.wrapping_sub(1);
            values[*c1] = v1;
            let c0 = &mut cursors[r0];
            *c0 = c0.wrapping_sub(1);
            values[*c0] = v0;
        }
        Self { values, offsets }
    }

    /// Group admitted values by row while preserving input order within each row.
    /// Every key is below `rows`, the row count admits its final offset, and a
    /// cloned iterator yields the same entries as the original. The temporary
    /// `fill` value is overwritten in every occupied slot before publication.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted row IDs bound counts and the reverse scatter fills each counted bucket"
    )]
    pub(crate) fn group_admitted<I>(rows: usize, entries: I, fill: T) -> Self
    where
        I: Clone + DoubleEndedIterator<Item = (usize, T)>,
    {
        let mut offsets = vec![0_usize; rows.wrapping_add(1)];
        let (sentinel, cursors) = offsets.split_last_mut().expect("CSR has an end offset");
        for (row, _) in entries.clone() {
            let count = &mut cursors[row];
            *count = count.wrapping_add(1);
        }
        let mut end = 0_usize;
        for cursor in &mut *cursors {
            end = end.wrapping_add(*cursor);
            *cursor = end;
        }
        *sentinel = end;
        let mut values = vec![fill; end];
        // The count column starts as row ends. A reverse scatter makes it
        // the final starts without copying a separate cursor table.
        for (row, value) in entries.rev() {
            let cursor = &mut cursors[row];
            *cursor = cursor.wrapping_sub(1);
            values[*cursor] = value;
        }
        Self { values, offsets }
    }

    /// Replace consecutive pairs within each row when `combine` supplies a value.
    /// A merged value participates in the next comparison; no pair crosses a
    /// row boundary. Remaining values and empty rows retain their order.
    #[expect(
        clippy::indexing_slicing,
        reason = "row ends bound reads, and compaction never writes past its current read"
    )]
    pub(crate) fn coalesce_adjacent(&mut self, mut combine: impl FnMut(T, T) -> Option<T>) {
        let mut start = 0;
        let mut write = 0_usize;
        for end in self.offsets.iter_mut().skip(1) {
            let row_start = write;
            for read in start..*end {
                let value = self.values[read];
                if write > row_start {
                    let prior = &mut self.values[write.wrapping_sub(1)];
                    if let Some(merged) = combine(*prior, value) {
                        *prior = merged;
                        continue;
                    }
                }
                self.values[write] = value;
                write = write.wrapping_add(1);
            }
            start = *end;
            *end = write;
        }
        self.values.truncate(write);
        self.values.shrink_to_fit();
    }
}

impl CsrRows<u32> {
    /// Invert an admitted input-to-row table, retaining input order within each row.
    /// Each row ID is below `rows` and every position in `input_rows` fits in u32.
    pub(crate) fn group_input_ordinals(rows: usize, input_rows: &[u32]) -> Self {
        Self::group_admitted(
            rows,
            input_rows
                .iter()
                .enumerate()
                .map(|(ordinal, &row)| (row as usize, ordinal as u32)),
            0,
        )
    }
}

impl<T> CsrBuilder<T, usize> {
    /// Retain physical row boundaries, not a logical offset column for another bank.
    pub(crate) fn finish_rows(self) -> Result<CsrRows<T>> {
        let (values, offsets) = self.finish();
        if offsets.last().copied() != Some(values.len()) {
            return Err(crate::geometry::GeometryErrorKind::MalformedCsrOffsets.into());
        }
        Ok(CsrRows { values, offsets })
    }
}

impl<T> CsrBuilder<T, i32> {
    /// Append ends admitted by their owning packed CSR window. That owner has
    /// established their monotonicity, including the join to `last_end`, and
    /// the destination's `i32` width.
    pub(crate) fn extend_admitted_i32_ends(&mut self, ends: impl IntoIterator<Item = i32>) {
        let mut ends = ends.into_iter();
        let Some(first) = ends.next() else {
            return;
        };
        let last = self.offsets.last().copied().unwrap_or_default();
        assert!(first >= last, "rebased CSR offsets must be nondecreasing");
        if self.offsets.is_empty() {
            self.offsets.push(i32::default());
        }
        self.offsets.push(first);
        self.offsets.extend(ends);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;
    use crate::geometry::GeometryErrorKind;

    #[test]
    fn csr_builder_preserves_empty_rows_and_checked_offsets() {
        let mut builder = CsrBuilder::<u8>::with_capacity(4, 3);
        builder.push_row(std::iter::empty()).expect("empty row");
        builder.push_row([1, 2]).expect("values");
        builder
            .push_row(std::iter::empty())
            .expect("second empty row");
        let (values, offsets) = builder.finish();
        assert_eq!(values, [1, 2]);
        assert_eq!(offsets, [0, 0, 2, 2]);
    }

    #[test]
    fn physical_rows_retain_positions_of_empty_and_nonempty_rows() {
        let fixture: [&[u8]; 4] = [&[], &[1, 2], &[], &[3]];
        let mut builder = CsrBuilder::<_, usize>::with_capacity(3, fixture.len());
        for row in fixture {
            builder.push_row(row.iter().copied()).unwrap();
        }
        let rows = builder.finish_rows().unwrap();
        assert!(rows.row(0).is_empty());
        assert_eq!(rows.row(1), [1, 2]);
        assert!(rows.row(2).is_empty());
        assert_eq!(rows.row(3), [3]);
        assert_eq!(rows.values(), [1, 2, 3]);
        assert_eq!(rows.rows().collect::<Vec<_>>(), fixture);
        assert!(rows.get_row(fixture.len()).is_none());
        let encoded = rows.map_values(|&value| u32::from(value));
        assert!(encoded.row(0).is_empty());
        assert_eq!(encoded.row(1), [1, 2]);
        assert!(encoded.row(2).is_empty());
        assert_eq!(encoded.row(3), [3]);
    }

    #[test]
    fn inverse_rows_keep_each_original_occurrence_in_input_order() {
        let rows = CsrRows::group_input_ordinals(5, &[2, 4, 2, 0, 4, 2]);
        let expected: [&[u32]; 5] = [&[3], &[], &[0, 2, 5], &[], &[1, 4]];
        assert!(rows.rows().eq(expected));
        assert!(
            CsrRows::group_input_ordinals(0, &[])
                .rows()
                .next()
                .is_none()
        );
    }

    #[test]
    fn admitted_rows_preserve_interleaved_source_values() {
        let entries = [(2, 'a'), (0, 'b'), (2, 'c'), (0, 'd')];
        let rows = CsrRows::group_admitted(3, entries.into_iter(), '\0');
        let expected: [&[char]; 3] = [&['b', 'd'], &[], &['a', 'c']];
        assert!(rows.rows().eq(expected));
    }

    #[test]
    fn adjacent_runs_coalesce_without_crossing_empty_or_nonempty_rows() {
        let entries = [
            (0, [0, 1]),
            (2, [3, 4]),
            (0, [1, 2]),
            (0, [2, 3]),
            (2, [4, 5]),
        ];
        let mut rows = CsrRows::group_admitted(4, entries.into_iter(), [0; 2]);
        rows.coalesce_adjacent(|[start, stop], [next_start, next_stop]| {
            (stop == next_start).then_some([start, next_stop])
        });
        let expected: [&[[i32; 2]]; 4] = [&[[0, 3]], &[], &[[3, 5]], &[]];
        assert!(rows.rows().eq(expected));
        assert!(rows.row_lengths().eq([1, 0, 1, 0]));
    }

    #[test]
    fn logical_offsets_cannot_become_physical_rows_for_an_unrelated_value_bank() {
        let mut builder = CsrBuilder::<u8, usize>::new();
        builder.push_end(2).unwrap();
        let Err(error) = builder.finish_rows() else {
            panic!("an offset must not address values outside its own bank");
        };
        assert!(matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::MalformedCsrOffsets)
        ));
    }

    #[test]
    fn staged_rows_transfer_in_order_and_leave_scratch_reusable() {
        let mut builder = CsrBuilder::<_, usize>::with_capacity(3, 3);
        let mut scratch = vec![String::from("a"), String::from("b")];
        let capacity = scratch.capacity();
        builder.append_row(&mut scratch).expect("first row");
        assert!(scratch.is_empty());
        assert_eq!(scratch.capacity(), capacity);
        builder.append_row(&mut scratch).expect("empty row");
        scratch.push(String::from("c"));
        builder.append_row(&mut scratch).expect("last row");
        let (values, offsets) = builder.finish();
        assert_eq!(values, ["a", "b", "c"]);
        assert_eq!(offsets, [0, 2, 2, 3]);
    }

    #[test]
    fn csr_builder_rejects_non_monotonic_and_non_i64_offsets() {
        let mut builder = CsrBuilder::<u8>::new();
        builder.push_end(3).expect("first end");
        assert!(builder.push_end(2).is_err());
        builder.push_row([2]).expect("reuse after invalid row end");
        let (values, offsets) = builder.finish();
        assert_eq!(values, [2]);
        assert_eq!(offsets, [0, 1]);

        let mut builder = CsrBuilder::<u8>::new();
        if usize::BITS > 63 {
            assert!(builder.push_end(i64::MAX as usize + 1).is_err());
            let (values, offsets) = builder.finish();
            assert!(values.is_empty());
            assert_eq!(offsets, [0]);
        }
    }
}
