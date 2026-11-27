use super::{
    CoordSeq, GeometryErrorKind, Point, Range, Result, SharedSlice, VisiblePointRunKey,
    VisibleXYKey, XY,
};

/// One sequence's shared column storage and coordinate row window (see
/// [`CoordSeq::column_arcs`]).
pub(crate) struct SharedColumns {
    pub xs: SharedSlice<f64>,
    pub ys: SharedSlice<f64>,
    pub zs: Option<SharedSlice<f64>>,
    pub ms: Option<MColumn>,
    pub window: Range<usize>,
}

impl SharedColumns {
    /// Return the M owner and its visible window in the same shape consumed by
    /// Arrow primitive-array builders.
    pub(crate) fn m_parts(&self) -> Option<(SharedSlice<f64>, Range<usize>)> {
        self.ms
            .as_ref()
            .map(|column| (column.owner(), column.window(self.window.clone())))
    }
}

/// M storage is either aligned with the shared X/Y/Z columns or has an
/// independent offset into a local owner. The offset advances when a nested
/// coordinate view is made; local views never copy their M payload.
#[derive(Debug)]
pub(crate) enum MColumn {
    Shared(SharedSlice<f64>),
    Local {
        owner: SharedSlice<f64>,
        offset: usize,
    },
}

impl Clone for MColumn {
    fn clone(&self) -> Self {
        match self {
            Self::Shared(owner) => Self::Shared(owner.clone()),
            Self::Local { owner, offset } => Self::Local {
                owner: owner.clone(),
                offset: *offset,
            },
        }
    }
}

impl MColumn {
    fn owner(&self) -> SharedSlice<f64> {
        match self {
            Self::Shared(owner) | Self::Local { owner, .. } => owner.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn values(&self, range: Range<usize>) -> &[f64] {
        let window = self.window(range);
        match self {
            Self::Shared(owner) | Self::Local { owner, .. } => {
                owner.get(window).expect("admitted M window fits its owner")
            },
        }
    }

    const fn window(&self, range: Range<usize>) -> Range<usize> {
        match self {
            Self::Shared(_) => range,
            Self::Local { offset, .. } => {
                *offset..offset.wrapping_add(range.end.wrapping_sub(range.start))
            },
        }
    }

    pub(super) fn into_parts(self, default_start: u32) -> (SharedSlice<f64>, u32) {
        match self {
            Self::Shared(owner) => (owner, default_start),
            Self::Local { owner, offset } => (owner, offset as u32),
        }
    }

    fn heap_bytes_saturating(&self) -> usize {
        match self {
            Self::Shared(owner) | Self::Local { owner, .. } => owner.shallow_heap_bytes(),
        }
    }
}

fn local_m_covers(owner: &SharedSlice<f64>, offset: usize, visible: usize) -> Result<()> {
    let Some(remaining) = owner.len().checked_sub(offset) else {
        return Err(GeometryErrorKind::CoordinateRange {
            start: offset,
            end: offset,
            length: owner.len(),
        }
        .into());
    };
    if visible > remaining || u32::try_from(offset).is_err() {
        return Err(GeometryErrorKind::CoordinateRange {
            start: offset,
            end: offset.wrapping_add(visible),
            length: owner.len(),
        }
        .into());
    }
    Ok(())
}

pub(super) fn admit_m_column(
    ms: Option<&MColumn>,
    xy_physical: usize,
    visible: usize,
) -> Result<()> {
    match ms {
        None => Ok(()),
        Some(MColumn::Shared(owner)) => {
            if owner.len() == xy_physical {
                Ok(())
            } else {
                Err(GeometryErrorKind::CoordinateLength(xy_physical, owner.len()).into())
            }
        },
        Some(MColumn::Local { owner, offset }) => local_m_covers(owner, *offset, visible),
    }
}

pub(super) fn reversed_column(values: &[f64]) -> Vec<f64> {
    values.iter().rev().copied().collect()
}

impl crate::HeapSize for MColumn {
    fn heap_bytes(&self) -> usize {
        self.heap_bytes_saturating()
    }
}

impl crate::HeapSize for CoordSeq {
    fn heap_bytes(&self) -> usize {
        self.heap_bytes_saturating()
    }
}

impl CoordSeq {
    /// Identity of a visible XY window when its backing columns are shared.
    /// Empty runs have no point payload and need no owner key.
    pub(crate) fn shared_xy_key(&self) -> Option<VisibleXYKey> {
        if self.is_empty() || !(self.xs.is_shared() || self.ys.is_shared()) {
            return None;
        }
        Some(VisibleXYKey {
            x: self.xs().as_ptr().addr(),
            y: self.ys().as_ptr().addr(),
            len: self.len(),
        })
    }

    pub(crate) fn shared_z_key(&self) -> Option<(usize, usize)> {
        let values = self.zs()?;
        (self.zs.is_shared() && !values.is_empty()).then(|| (values.as_ptr().addr(), values.len()))
    }

    pub(crate) fn shared_m_key(&self) -> Option<(usize, usize)> {
        let values = self.ms()?;
        (self.ms.is_shared() && !values.is_empty()).then(|| (values.as_ptr().addr(), values.len()))
    }

    /// Identity of a visible full-ordinate window when any active column is
    /// shared. The M address comes from the visible slice so local offsets are
    /// part of the key.
    pub(crate) fn shared_point_run_key(&self) -> Option<VisiblePointRunKey> {
        if self.is_empty()
            || !(self.xs.is_shared()
                || self.ys.is_shared()
                || self.zs.is_shared()
                || self.ms.is_shared())
        {
            return None;
        }
        Some(VisiblePointRunKey {
            x: self.xs().as_ptr().addr(),
            y: self.ys().as_ptr().addr(),
            z: self.zs().map_or(0, |values| values.as_ptr().addr()),
            m: self.ms().map_or(0, |values| values.as_ptr().addr()),
            axes: self.axes().bits(),
            len: self.len(),
        })
    }

    pub(crate) fn heap_bytes_saturating(&self) -> usize {
        self.xs
            .shallow_heap_bytes()
            .saturating_add(self.ys.shallow_heap_bytes())
            .saturating_add(self.zs.shallow_heap_bytes())
            .saturating_add(self.ms.shallow_heap_bytes())
    }

    /// Fixed owner overhead for a logical view into these shared columns.
    /// Coordinate payload is supplied separately because a packed array can
    /// select fewer rows than the physical sequence owns.
    pub(crate) fn logical_owner_heap_bytes(&self) -> usize {
        let column = |present: bool| {
            if present {
                crate::heap_size::ARC_CONTROL_BYTES.wrapping_add(std::mem::size_of::<Vec<f64>>())
            } else {
                0
            }
        };
        column(!self.xs.is_empty())
            .saturating_add(column(!self.ys.is_empty()))
            .saturating_add(column(!self.zs.is_empty()))
            .saturating_add(column(!self.ms.is_empty()))
    }

    #[inline]
    fn m_range(&self) -> Range<usize> {
        let start = self.m_start as usize;
        start..start.wrapping_add(self.len())
    }

    /// Borrow the visible M slice.
    ///
    /// # Safety
    ///
    /// `self.axes.has_m()` must hold (establishing that `m_start..m_start + self.len()`
    /// lies within `self.ms`).
    #[inline]
    unsafe fn m_window(&self) -> &[f64] {
        let range = self.m_range();
        debug_assert!(self.axes.has_m());
        debug_assert!(range.start <= range.end && range.end <= self.ms.len());
        // SAFETY: Caller guarantees `self.axes.has_m()`, and every `CoordSeq`
        // constructor and `view` validates `m_start + self.len() <= self.ms.len()`.
        unsafe { self.ms.get_unchecked(range) }
    }

    pub(crate) fn logical_heap_bytes_saturating(&self) -> usize {
        let range = self.range.start as usize..self.range.end as usize;
        self.xs
            .logical_heap_bytes(range.clone())
            .saturating_add(self.ys.logical_heap_bytes(range.clone()))
            .saturating_add(if self.axes.has_z() {
                self.zs.logical_heap_bytes(range)
            } else {
                0
            })
            .saturating_add(if self.axes.has_m() {
                self.ms.logical_heap_bytes(self.m_range())
            } else {
                0
            })
    }

    /// Retained bytes for a packed coordinate owner exposing `count` rows.
    /// This keeps full capacity only when the sequence is the complete owner;
    /// selected/rebased views use their logical payload.
    pub(crate) fn logical_heap_bytes_for_count_saturating(&self, count: usize) -> usize {
        if count == self.len()
            && self.range.start == 0
            && self.range.end as usize == self.xs.len()
            && (!self.axes.has_z() || self.zs.len() == self.xs.len())
            && (!self.axes.has_m() || (self.m_start == 0 && self.ms.len() == self.xs.len()))
        {
            self.heap_bytes_saturating()
        } else {
            self.logical_owner_heap_bytes()
                .saturating_add(count.saturating_mul(self.axes().byte_width(1)))
        }
    }

    /// The window of one shared column (every accessor routes through this).
    ///
    /// # Safety
    ///
    /// `column` must be an active backing column of `self` with
    /// `self.range.end as usize <= column.len()`.
    #[inline]
    unsafe fn window<'a>(&self, column: &'a [f64]) -> &'a [f64] {
        let start = self.range.start as usize;
        let end = self.range.end as usize;
        debug_assert!(start <= end && end <= column.len());
        // SAFETY: Every `CoordSeq` constructor and `view` guarantees
        // `range.start <= range.end <= xs.len() == ys.len()` (and `zs.len()`
        // when `axes.has_z()`), and the caller passes a matching active column.
        unsafe { column.get_unchecked(start..end) }
    }

    /// The shared column storage + this sequence's windows — the zero-copy
    /// hand-off for buffer-protocol exports (Arrow coordinate buffers).
    pub(crate) fn column_arcs(&self) -> SharedColumns {
        let window = self.range.start as usize..self.range.end as usize;
        let ms = self.axes.has_m().then(|| {
            if self.m_start == self.range.start && self.ms.len() == self.xs.len() {
                MColumn::Shared(self.ms.clone())
            } else {
                MColumn::Local {
                    owner: self.ms.clone(),
                    offset: self.m_start as usize,
                }
            }
        });
        SharedColumns {
            xs: self.xs.clone(),
            ys: self.ys.clone(),
            zs: self.axes.has_z().then(|| self.zs.clone()),
            ms,
            window,
        }
    }

    /// Raw ordinate-column payload in bytes (`f64` lanes actually stored).
    pub fn coordinate_bytes(&self) -> usize {
        self.axes().byte_width(self.len())
    }

    #[inline]
    pub fn xs(&self) -> &[f64] {
        // SAFETY: `self.xs` is always an active column covering `self.range`.
        unsafe { self.window(&self.xs) }
    }

    #[inline]
    pub fn ys(&self) -> &[f64] {
        // SAFETY: `self.ys` always matches `self.xs.len()` and covers `self.range`.
        unsafe { self.window(&self.ys) }
    }

    pub(crate) fn xy_shared_owner_count(&self) -> usize {
        self.xs.owner_count().min(self.ys.owner_count())
    }

    #[inline]
    pub fn zs(&self) -> Option<&[f64]> {
        self.axes.has_z().then(|| {
            // SAFETY: `self.axes.has_z()` guarantees `self.zs.len() == self.xs.len()`.
            unsafe { self.window(&self.zs) }
        })
    }

    #[inline]
    pub fn ms(&self) -> Option<&[f64]> {
        self.axes.has_m().then(|| {
            // SAFETY: `self.axes.has_m()` is checked immediately above.
            unsafe { self.m_window() }
        })
    }

    /// Whether this sequence's row window spans the whole backing column.
    fn is_full_window(&self, column: &SharedSlice<f64>) -> bool {
        self.range.start == 0 && self.range.end as usize == column.len()
    }

    /// Carry one shared XY/Z column through an op that leaves it untouched:
    /// zero copy when this sequence spans the column's whole backing owner,
    /// otherwise a copy of the visible window.
    ///
    /// # Safety
    ///
    /// `column` must be an active backing column of `self` covering `self.range`.
    unsafe fn carried(&self, column: &SharedSlice<f64>) -> SharedSlice<f64> {
        if self.is_full_window(column) {
            column.clone()
        } else {
            // SAFETY: Precondition matches `Self::window`.
            SharedSlice::from_vec(unsafe { self.window(column) }.to_vec())
        }
    }

    /// The X column carried with zero copy on the full-window common case.
    pub(crate) fn carried_xs(&self) -> SharedSlice<f64> {
        // SAFETY: `self.xs` always covers `self.range`.
        unsafe { self.carried(&self.xs) }
    }

    /// The Y column carried with zero copy on the full-window common case.
    pub(crate) fn carried_ys(&self) -> SharedSlice<f64> {
        // SAFETY: `self.ys` always covers `self.range`.
        unsafe { self.carried(&self.ys) }
    }

    /// The Z column (if present) carried with zero copy on the full-window
    /// common case — for ops that rewrite XY but leave Z untouched.
    pub(crate) fn carried_zs(&self) -> Option<SharedSlice<f64>> {
        self.axes.has_z().then(|| {
            // SAFETY: `self.axes.has_z()` guarantees `self.zs` covers `self.range`.
            unsafe { self.carried(&self.zs) }
        })
    }

    /// Carry M into newly computed coordinates, sharing a full owner and
    /// copying only the visible values of a partial owner, like XY/Z carry.
    pub(crate) fn carried_ms(&self) -> Option<MColumn> {
        self.axes.has_m().then(|| {
            if self.m_start == 0 && self.ms.len() == self.len() {
                MColumn::Shared(self.ms.clone())
            } else {
                // SAFETY: `self.axes.has_m()` is checked immediately above.
                let visible = unsafe { self.m_window() };
                MColumn::Local {
                    owner: SharedSlice::from_vec(visible.to_vec()),
                    offset: 0,
                }
            }
        })
    }

    /// Read the XY pair at `index` without touching Z/M columns or building a
    /// `Point` (panics out of bounds, like slice indexing).
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "xy_at deliberately keeps slice-like random access and its out-of-range panic on xs[index]"
    )]
    pub(crate) fn xy_at(&self, index: usize) -> XY {
        let xs = self.xs();
        let x = xs[index];
        // SAFETY: `xs[index]` succeeded, so `index < xs.len() == self.ys().len()`.
        let y = unsafe { *self.ys().get_unchecked(index) };
        XY::new(x, y)
    }

    /// Reconstruct the `Point` at `index` (panics out of bounds, like slice
    /// indexing). Prefer column access in hot loops; this is for the by-value
    /// `Point` interchange paths.
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "point_at deliberately keeps slice-like random access and its out-of-range panic on xs[index]"
    )]
    pub fn point_at(&self, index: usize) -> Point {
        let xs = self.xs();
        let x = xs[index];
        // SAFETY: `xs[index]` succeeded, so `index < xs.len() == self.len()`.
        // Every active column (`ys`, and `zs`/`ms` when present) has visible
        // length `self.len()`.
        unsafe {
            Point {
                x,
                y: *self.ys().get_unchecked(index),
                z: self.zs().map_or(0.0, |column| *column.get_unchecked(index)),
                m: self.ms().map_or(0.0, |column| *column.get_unchecked(index)),
                axes: self.axes(),
            }
        }
    }

    #[cfg(test)]
    pub fn get(&self, index: usize) -> Option<Point> {
        (index < self.len()).then(|| self.point_at(index))
    }

    pub fn first(&self) -> Option<Point> {
        (!self.is_empty()).then(|| self.point_at(0))
    }

    pub fn last(&self) -> Option<Point> {
        self.len().checked_sub(1).map(|index| self.point_at(index))
    }
}

/// Compare two columns by bit pattern (so `NaN` is deterministic and
/// `-0.0`/`0.0` stay distinct), mirroring [`Point`]'s structural identity.
fn columns_bits_eq(left: &[f64], right: &[f64]) -> bool {
    use zerocopy::IntoBytes as _;
    left.as_bytes() == right.as_bytes()
}

impl PartialEq for CoordSeq {
    fn eq(&self, other: &Self) -> bool {
        // WINDOWED comparison: a view equals any sequence with the same
        // coordinates, independent of the backing buffer it shares.
        self.axes() == other.axes() && coordinate_columns_eq(self, other)
    }
}

pub(crate) fn coordinate_columns_eq(
    left: &(impl crate::geometry::Coordinates + ?Sized),
    right: &(impl crate::geometry::Coordinates + ?Sized),
) -> bool {
    let (Some((left_x, left_y)), Some((right_x, right_y))) =
        (left.xy_columns(), right.xy_columns())
    else {
        return false;
    };
    columns_bits_eq(left_x, right_x)
        && columns_bits_eq(left_y, right_y)
        && match (left.z_column(), right.z_column()) {
            (Some(a), Some(b)) => columns_bits_eq(a, b),
            (None, None) => true,
            _ => false,
        }
        && match (left.m_column(), right.m_column()) {
            (Some(a), Some(b)) => columns_bits_eq(a, b),
            (None, None) => true,
            _ => false,
        }
}

impl Eq for CoordSeq {}

impl std::hash::Hash for CoordSeq {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let hash_column = |column: &[f64], state: &mut H| {
            for value in column {
                value.to_bits().hash(state);
            }
        };
        self.axes().bits().hash(state);
        hash_column(self.xs(), state);
        hash_column(self.ys(), state);
        if let Some(column) = self.zs() {
            hash_column(column, state);
        }
        if let Some(column) = self.ms() {
            hash_column(column, state);
        }
    }
}
