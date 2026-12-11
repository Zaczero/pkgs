#[cfg(test)]
use super::construct::concat_coord_columns;
use super::{CoordSeq, CoordWindow, MColumn, Result, SharedSlice, reversed_column};

impl CoordSeq {
    /// Zero-copy coordinate sub-sequence: the same shared columns, a narrowed
    /// XY window and advanced M start. Visible length is `CoordSeq::range`.
    pub fn view(&self, window: CoordWindow) -> Self {
        assert!(
            window.end() <= self.len(),
            "coordinate view window must lie within the sequence"
        );
        let offset = window.start() as u32;
        let start = self.range.start.wrapping_add(offset);
        let end = self.range.start.wrapping_add(window.end() as u32);
        let m_start = if self.axes.has_m() {
            self.m_start
                .checked_add(offset)
                .expect("admitted M view start fits in u32")
        } else {
            0
        };
        Self {
            xs: self.xs.clone(),
            ys: self.ys.clone(),
            zs: self.zs.clone(),
            ms: self.ms.clone(),
            range: start..end,
            m_start,
            axes: self.axes,
        }
    }

    /// `Some` when `rows` is a non-empty strictly increasing run by `1` — the
    /// `take`/`filter` fast-path predicate for zero-copy `view`.
    pub(crate) fn contiguous_row_window(
        rows: &[usize],
        physical_len: usize,
    ) -> Option<CoordWindow> {
        let first = *rows.first()?;
        let end = first.checked_add(rows.len())?;
        (rows.len() <= 1
            || rows
                .iter()
                .enumerate()
                .all(|(offset, &row)| row.checked_sub(first) == Some(offset)))
        .then(|| CoordWindow::checked(first..end, physical_len).ok())
        .flatten()
    }

    /// Gather selected rows — zero-copy `view` when `rows` is contiguous,
    /// column-wise `select` otherwise (scatter / reversed stride).
    pub fn select_rows(&self, rows: &[usize]) -> Result<Self> {
        Self::contiguous_row_window(rows, self.len()).map_or_else(
            || self.gather(rows.iter().copied(), rows.len()),
            |window| Ok(self.view(window)),
        )
    }

    /// Swap the X and Y columns — `O(1)`: the columns are `Arc`-shared, so this
    /// swaps two pointers (Z/M and the row window untouched) instead of the
    /// scalar per-vertex `(x, y) → (y, x)` copy a closure map would emit. Same
    /// coordinates, swapped — bit-identical to that map.
    pub fn swap_xy(&self) -> Self {
        Self {
            xs: self.ys.clone(),
            ys: self.xs.clone(),
            zs: self.zs.clone(),
            ms: self.ms.clone(),
            range: self.range.clone(),
            m_start: self.m_start,
            axes: self.axes,
        }
    }

    /// Gather rows from an arbitrary producer. Its hints only size the initial
    /// reservation: an under- or over-yielding stream returns its actual yield.
    #[cfg(test)]
    #[expect(
        clippy::impl_trait_in_params,
        reason = "the row stream is consumed once and its concrete iterator type is not part of the API"
    )]
    pub fn select(&self, rows: impl Iterator<Item = usize>) -> Result<Self> {
        let (lower, upper) = rows.size_hint();
        let capacity = upper
            .unwrap_or(lower)
            .min(crate::collections::MAX_RESERVE_HINT);
        self.gather(rows, capacity)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "row selection admits each gather index against these parallel coordinate columns"
    )]
    fn gather(&self, rows: impl Iterator<Item = usize>, capacity: usize) -> Result<Self> {
        let xs_src = self.xs();
        let ys_src = self.ys();
        let zs_src = self.zs();
        let ms_src = self.ms();
        let mut xs = Vec::with_capacity(capacity);
        let mut ys = Vec::with_capacity(capacity);
        let mut zs = zs_src.map(|_| Vec::with_capacity(capacity));
        let mut ms = ms_src.map(|_| Vec::with_capacity(capacity));
        for row in rows {
            xs.push(xs_src[row]);
            ys.push(ys_src[row]);
            if let (Some(out), Some(src)) = (&mut zs, zs_src) {
                out.push(src[row]);
            }
            if let (Some(out), Some(src)) = (&mut ms, ms_src) {
                out.push(src[row]);
            }
        }
        Self::try_from_vecs(xs, ys, zs, ms)
    }

    pub(in crate::geometry) fn select_mask(&self, keep: &[bool], kept: usize) -> Self {
        debug_assert_eq!(keep.len(), self.len());
        let xs_src = self.xs();
        let ys_src = self.ys();
        let zs_src = self.zs();
        let ms_src = self.ms();
        let mut xs = Vec::with_capacity(kept);
        let mut ys = Vec::with_capacity(kept);
        let mut zs = zs_src.map(|_| Vec::with_capacity(kept));
        let mut ms = ms_src.map(|_| Vec::with_capacity(kept));
        let mut append = |range: std::ops::Range<usize>| {
            xs.extend_from_slice(xs_src.get(range.clone()).expect("selected source run"));
            ys.extend_from_slice(ys_src.get(range.clone()).expect("selected source run"));
            if let (Some(output), Some(source)) = (&mut zs, zs_src) {
                output.extend_from_slice(source.get(range.clone()).expect("selected source run"));
            }
            if let (Some(output), Some(source)) = (&mut ms, ms_src) {
                output.extend_from_slice(source.get(range).expect("selected source run"));
            }
        };
        let mut offset = 0_usize;
        for run in keep.chunk_by(|a, b| a == b) {
            let end = offset.wrapping_add(run.len());
            if run.first().copied() == Some(true) {
                append(offset..end);
            }
            offset = end;
        }
        let xs = SharedSlice::from_vec(xs);
        let ys = SharedSlice::from_vec(ys);
        let zs = zs.map(SharedSlice::from_vec);
        let ms = ms.map(|values| MColumn::Shared(SharedSlice::from_vec(values)));
        Self::from_admitted_columns(xs, ys, zs, ms)
    }

    /// Concatenate two sequences of identical axes. `Ok(None)` means only an
    /// axes mismatch; size or layout overflow is returned as `Err`.
    #[cfg(test)]
    pub fn concat(&self, other: &Self) -> Result<Option<Self>> {
        if self.axes() != other.axes() {
            return Ok(None);
        }
        concat_coord_columns(self, other).map(Some)
    }

    /// Reverse the vertex order (orientation flips, ring normalization).
    ///
    /// Reverse the vertex order into newly frozen ordinate owners.
    pub fn reversed(&self) -> Result<Self> {
        Self::try_from_vecs(
            reversed_column(self.xs()),
            reversed_column(self.ys()),
            self.zs().map(reversed_column),
            self.ms().map(reversed_column),
        )
    }
}
