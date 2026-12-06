//! Bulk result containers and shared ragged-row publication.
//!
//! Integer columns can borrow immutable CSR storage; [`ListArray`] is the
//! shared CSR ragged container (Arrow ListArray shape: flat `values` +
//! `offsets`). Spatial-index match call sites use the `Int64` backing; geometry
//! row groups use the `Geometry` backing; ragged cell rows (a cell array's
//! `neighbors`/`children`) use the `Cells` backing.

use std::ops::Range;
use std::sync::Arc;

use pyo3::IntoPyObjectExt as _;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyInt, PyList, PySequence};

use crate::array::PyGeometryArray;
use crate::boundary::coordinates::measure_storage_payload_bytes;
use crate::geometry::storage::ValidityMask;
use crate::geometry::{Shape, SharedSlice};
use crate::py::cells::{GridKind, PyCellArray};
use crate::py::errors::{GeometryError, parse_error};
use crate::py::numpy::{
    ImmutableI64Owner, bool_array, false_bool_array, float64_array, frozen_i64_owner,
    frozen_i64_view, int64_array,
};
use crate::py::row::{
    RowContainer, RowIndexOrSlice, RowIterState, parse_row_index_or_slice, slice_row_indices,
};
use crate::py::sizeof::python_sizeof;
use crate::{CsrBuilder, HeapSize};

/// Format a short preview list of already-rendered row strings.
///
/// Callers own the per-row rendering so geometry/cell groups use the public
/// Python `__repr__` path rather than Rust `Debug`.
fn preview(
    values: impl Iterator<Item = PyResult<String>>,
    len: usize,
    name: &str,
) -> PyResult<String> {
    const PREVIEW: usize = 8;
    let body = values.take(PREVIEW).collect::<pyo3::PyResult<Vec<_>>>()?;
    let ellipsis = if len > PREVIEW { ", ..." } else { "" };
    Ok(format!(
        "{name}([{}{}], len={len})",
        body.join(", "),
        ellipsis
    ))
}

fn rows_to_list(
    py: Python<'_>,
    rows: impl ExactSizeIterator<Item = PyResult<Py<PyAny>>>,
) -> PyResult<Py<PyAny>> {
    let mut output = Vec::with_capacity(rows.len());
    for row in rows {
        output.push(row?);
    }
    PyList::new(py, output)?.into_py_any(py)
}

#[cfg(test)]
mod preview_tests {
    use super::preview;

    #[test]
    fn preview_only_renders_visible_rows_and_propagates_their_errors() {
        let rows = (0..100).map(|row| {
            assert!(row < 8, "hidden row was rendered");
            Ok(row.to_string())
        });
        assert_eq!(
            preview(rows, 100, "ListArray").unwrap(),
            "ListArray([0, 1, 2, 3, 4, 5, 6, 7, ...], len=100)"
        );
        let rows = std::iter::once(Err(pyo3::exceptions::PyValueError::new_err("row failed")));
        preview(rows, 1, "ListArray").unwrap_err();
    }
}

/// Step-`1` slices with `start <= stop` and both bounds in-range are
/// contiguous zero-copy windows.
const fn contiguous_positive_window(
    start: isize,
    stop: isize,
    step: isize,
) -> Option<Range<usize>> {
    if step != 1 || start < 0 || stop < start {
        return None;
    }
    Some(start as usize..stop as usize)
}

fn geometry_arrays_equal(
    left: &PyGeometryArray,
    right: &PyGeometryArray,
) -> crate::error::Result<bool> {
    if left.frame != right.frame || left.missing() != right.missing() || left.len() != right.len() {
        return Ok(false);
    }
    if Arc::ptr_eq(left.storage_arc(), right.storage_arc()) {
        return Ok(true);
    }
    for (left, right) in left
        .row_operation()
        .rows_with_missing(|| ())
        .zip(right.row_operation().rows_with_missing(|| ()))
    {
        let equal = match (left, right) {
            (crate::array::ArrayRow::Missing { .. }, crate::array::ArrayRow::Missing { .. }) => {
                true
            },
            (crate::array::ArrayRow::Present(left), crate::array::ArrayRow::Present(right)) => left
                .row()
                .try_with_shape(|left| right.row().with_shape(|right| left == right))?,
            _ => false,
        };
        if !equal {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Flat backing storage for a [`ListArray`] container.
#[derive(Clone)]
enum ListArrayValues {
    Int64(SharedSlice<i64>),
    Float64(SharedSlice<f64>),
    Geometry(Arc<PyGeometryArray>),
    Cells(Arc<PyCellArray>),
}

/// Shared CSR ragged container: one flat `values` payload plus row `offsets`.
/// The values payload keeps its actual type (int64, float64, geometry array, or cell
/// array). A contiguous values window may share backing; offsets for a window
/// starting after row zero are rebased, and counts are materialized.
#[pyclass(
    name = "ListArray",
    module = "gometry",
    frozen,
    sequence,
    generic,
    freelist = 4
)]
#[cfg_attr(not(Py_3_14), pyo3(immutable_type))]
#[derive(Clone)]
pub struct ListArray {
    values: ListArrayValues,
    /// `rows.len() + 1` absolute offsets into the FULL `values` buffer; row
    /// slicing narrows `rows` and never rebases int64 views (they stay
    /// zero-copy).
    offsets: SharedSlice<i64>,
    rows: Range<usize>,
    /// Source-row validity, independent of output counts. Dense producers
    /// allocate no bitmap; missing rows have empty CSR windows.
    missing: Option<ValidityMask>,
}

enum ListArrayNeedle {
    NoMatch,
    Missing,
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Geometry(PyGeometryArray),
    Cells(PyCellArray),
}

enum ListArrayPicklePayload {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Geometry(PyGeometryArray),
    Cells(PyCellArray),
}

// Frozen + immutable SharedSlice<i64> backing: the only owner admitted to
// `frozen_i64_view` (Item C). A mutable pyclass cannot implement Sealed.
impl frozen_i64_owner::Sealed for ListArray {}
impl ImmutableI64Owner for ListArray {}

mod ctor;
mod numeric;

impl ListArray {
    pub(crate) fn with_row_missing(mut self, missing: Option<ValidityMask>) -> Self {
        if let Some(mask) = &missing {
            debug_assert_eq!(
                mask.len(),
                self.rows.len(),
                "ListArray missing mask length must match its row count"
            );
            debug_assert!(
                (0..self.rows.len())
                    .all(|row| !mask.is_missing(row) || self.row_values_window(row).is_empty()),
                "missing ListArray rows must not contain values"
            );
        }
        self.missing = missing;
        self
    }

    fn visible_offsets(&self) -> &[i64] {
        self.offsets
            .get(self.rows.start..=self.rows.end)
            .expect("ListArray rows are bounded by their admitted offsets")
    }

    /// Read one admitted adjacent offset pair.
    fn row_values_window_at(offsets: &[i64], row_offset: usize) -> Range<usize> {
        let &[start, end] = offsets
            .get(row_offset..)
            .and_then(|offsets| offsets.first_chunk::<2>())
            .expect("ListArray row offsets are bounded by their admitted CSR range");
        start as usize..end as usize
    }

    /// Row `i`'s logical value window in the backing payload.
    fn row_values_window(&self, row: usize) -> Range<usize> {
        // Callers admit `row` against this visible row range before rebasing it.
        let offset = self.rows.start.wrapping_add(row);
        Self::row_values_window_at(&self.offsets, offset)
    }

    fn row_is_missing(&self, row: usize) -> bool {
        self.missing
            .as_ref()
            .is_some_and(|missing| missing.is_missing(self.rows.start.wrapping_add(row)))
    }

    fn int64_row_slice(&self, row: usize) -> &[i64] {
        let ListArrayValues::Int64(values) = &self.values else {
            unreachable!("int64_row_slice requires Int64 backing");
        };
        values
            .get(self.row_values_window(row))
            .expect("ListArray row values are bounded by admitted offsets")
    }

    fn geometry_row_view(&self, row: usize) -> crate::error::Result<PyGeometryArray> {
        let ListArrayValues::Geometry(values) = &self.values else {
            unreachable!("geometry_row_view requires Geometry backing");
        };
        values.gather_logical_row_range(self.row_values_window(row))
    }

    fn cell_row_view(&self, row: usize) -> PyCellArray {
        let ListArrayValues::Cells(values) = &self.values else {
            unreachable!("cell_row_view requires Cells backing");
        };
        values.logical_row_range(self.row_values_window(row))
    }

    fn slice_rows(&self, rows: Range<usize>) -> Self {
        Self {
            values: self.values.clone(),
            offsets: self.offsets.clone(),
            rows,
            missing: self.missing.clone(),
        }
    }

    fn gather_rows(
        &self,
        rows: impl ExactSizeIterator<Item = usize> + Clone,
        count: usize,
    ) -> crate::error::Result<Self> {
        let offsets = self.visible_offsets();
        let missing = ValidityMask::from_missing_iter(
            count,
            rows.clone().map(|row| self.row_is_missing(row)),
        );
        let value_count = rows.clone().try_fold(0_usize, |total, row| {
            total
                .checked_add(Self::row_values_window_at(offsets, row).len())
                .ok_or_else(|| {
                    crate::error::Error::from(crate::error::ResourceError::SizeOverflowContext(
                        "ListArray values size overflows usize",
                    ))
                })
        })?;

        match &self.values {
            ListArrayValues::Float64(values) => {
                let mut builder = CsrBuilder::<f64>::with_capacity(value_count, count);
                for row in rows {
                    builder.push_row(
                        values
                            .get(Self::row_values_window_at(offsets, row))
                            .expect("admitted numeric ListArray window")
                            .iter()
                            .copied(),
                    )?;
                }
                let (values, offsets) = builder.finish();
                Ok(Self::from_float64_csr(values, offsets)?.with_row_missing(missing))
            },
            ListArrayValues::Int64(values) => {
                let mut builder = CsrBuilder::<i64>::with_capacity(value_count, count);
                for row in rows {
                    let row_values = values
                        .get(Self::row_values_window_at(offsets, row))
                        .expect("ListArray row values are bounded by admitted offsets");
                    builder.values_mut().extend_from_slice(row_values);
                    let end = builder.len();
                    builder.push_end(end)?;
                }
                let (ids, offsets) = builder.finish();
                Ok(Self {
                    values: ListArrayValues::Int64(SharedSlice::from_vec(ids)),
                    offsets: SharedSlice::from_vec(offsets),
                    rows: 0..count,
                    missing,
                })
            },
            ListArrayValues::Geometry(values) => {
                let mut builder = CsrBuilder::<usize>::with_capacity(value_count, count);
                for row in rows {
                    builder.push_row(Self::row_values_window_at(offsets, row))?;
                }
                let (indices, offsets) = builder.finish();
                let flat = values.gather_logical_rows(&indices)?;
                Ok(Self::from_geometry_csr(flat, offsets)?.with_row_missing(missing))
            },
            ListArrayValues::Cells(values) => {
                let mut builder = CsrBuilder::<usize>::with_capacity(value_count, count);
                for row in rows {
                    builder.push_row(Self::row_values_window_at(offsets, row))?;
                }
                let (indices, offsets) = builder.finish();
                Ok(
                    Self::from_cell_csr(values.select_logical_rows(indices), offsets)?
                        .with_row_missing(missing),
                )
            },
        }
    }

    fn values_window_in(offsets: &[i64]) -> Range<usize> {
        match offsets {
            [only] => {
                let only = *only as usize;
                only..only
            },
            [start, .., end] => *start as usize..*end as usize,
            [] => unreachable!("ListArray rows include their starting offset"),
        }
    }

    fn values_window(&self) -> Range<usize> {
        Self::values_window_in(self.visible_offsets())
    }

    fn logical_offsets_bytes(&self) -> usize {
        self.rows
            .len()
            .wrapping_add(1)
            .wrapping_mul(std::mem::size_of::<i64>())
    }

    pub(crate) fn geometry_values_view(&self) -> crate::error::Result<Option<PyGeometryArray>> {
        let ListArrayValues::Geometry(values) = &self.values else {
            return Ok(None);
        };
        Ok(Some(values.gather_logical_row_range(self.values_window())?))
    }

    fn logical_payload_pyint<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyInt>> {
        let rows = self.values_window();
        let missing_bytes = self
            .missing
            .as_ref()
            .map_or(0, |_| self.rows.len().div_ceil(8));
        let value_width = match &self.values {
            ListArrayValues::Int64(_) | ListArrayValues::Float64(_) => std::mem::size_of::<i64>(),
            ListArrayValues::Cells(_) => std::mem::size_of::<u64>(),
            ListArrayValues::Geometry(values) => {
                let bytes =
                    measure_storage_payload_bytes(py, values.storage(), values.missing(), rows)?;
                return Ok(bytes
                    .add_native_bytes(py, self.logical_offsets_bytes().wrapping_add(missing_bytes))?
                    .into_pyint(py));
            },
        };
        // These fixed-width ranges are backed by Vec-sized owners. Each byte
        // count is at most isize::MAX, so their sum fits usize.
        let value_bytes = rows.len().wrapping_mul(value_width);
        Ok(PyInt::new(
            py,
            value_bytes
                .wrapping_add(self.logical_offsets_bytes())
                .wrapping_add(missing_bytes),
        ))
    }

    fn logical_heap_bytes(&self) -> usize {
        let values_bytes = match &self.values {
            ListArrayValues::Int64(_) | ListArrayValues::Float64(_) => {
                crate::heap_size::ARC_CONTROL_BYTES.saturating_add(
                    self.values_window()
                        .len()
                        .saturating_mul(std::mem::size_of::<i64>()),
                )
            },
            ListArrayValues::Geometry(values) => crate::heap_size::ARC_CONTROL_BYTES
                .saturating_add(std::mem::size_of::<PyGeometryArray>())
                .saturating_add(values.logical_heap_bytes_range(self.values_window())),
            ListArrayValues::Cells(values) => crate::heap_size::ARC_CONTROL_BYTES
                .saturating_add(std::mem::size_of::<PyCellArray>())
                .saturating_add(values.logical_heap_bytes_range(self.values_window())),
        };
        values_bytes
            .saturating_add(crate::heap_size::ARC_CONTROL_BYTES)
            .saturating_add(self.logical_offsets_bytes())
            .saturating_add(
                self.missing
                    .as_ref()
                    .map_or(0, |_| self.rows.len().div_ceil(8)),
            )
    }

    fn row_pyobject(
        &self,
        py: Python<'_>,
        slf: &Bound<'_, Self>,
        row: usize,
    ) -> PyResult<Py<PyAny>> {
        if self.row_is_missing(row) {
            return Ok(py.None());
        }
        match &self.values {
            ListArrayValues::Float64(_) => float64_array(py, self.float64_row_slice(row).to_vec()),
            ListArrayValues::Int64(_) => frozen_i64_view(slf, |this| this.int64_row_slice(row)),
            ListArrayValues::Geometry(_) => self.geometry_row_view(row)?.into_py_any(py),
            ListArrayValues::Cells(_) => self.cell_row_view(row).into_py_any(py),
        }
    }

    fn groups_equal(&self, other: &Self) -> crate::error::Result<bool> {
        if self.rows.len() != other.rows.len()
            || (0..self.rows.len()).any(|row| {
                self.row_is_missing(row) != other.row_is_missing(row)
                    || self.row_values_window(row).len() != other.row_values_window(row).len()
            })
        {
            return Ok(false);
        }
        match (&self.values, &other.values) {
            (ListArrayValues::Float64(left), ListArrayValues::Float64(right)) => Ok(left
                .get(self.values_window())
                .expect("admitted float ListArray window")
                == right
                    .get(other.values_window())
                    .expect("admitted float ListArray window")),
            (ListArrayValues::Int64(left), ListArrayValues::Int64(right)) => {
                let left = left
                    .get(self.values_window())
                    .expect("ListArray values are bounded by their admitted offsets");
                let right = right
                    .get(other.values_window())
                    .expect("ListArray values are bounded by their admitted offsets");
                Ok(left == right)
            },
            (ListArrayValues::Geometry(_), ListArrayValues::Geometry(_)) => geometry_arrays_equal(
                self.geometry_values_view()?
                    .as_ref()
                    .expect("geometry backing is known from the match"),
                other
                    .geometry_values_view()?
                    .as_ref()
                    .expect("geometry backing is known from the match"),
            ),
            (ListArrayValues::Cells(left), ListArrayValues::Cells(right)) => Ok(left
                .logical_row_range(self.values_window())
                .logical_eq(&right.logical_row_range(other.values_window()))),
            _ => Ok(false),
        }
    }

    /// Whether ragged row `row` equals the Python `item` (a per-row payload:
    /// int sequence / `GeometryArray` / `CellArray`, by backing type). The
    /// shared row comparator for membership (`in`, any row) and positional
    /// equality (`==`, row-aligned) — so the two can never disagree. Internal
    /// (not a `#[pymethods]` surface).
    fn parse_int64_row_item(item: &Bound<'_, PyAny>) -> PyResult<Option<Vec<i64>>> {
        let Some(iter) = crate::py_iter_or_none(item)? else {
            return Ok(None);
        };
        let mut values = Vec::new();
        crate::reserve_from_py_len(item, &mut values)?;
        for (position, candidate) in iter.enumerate() {
            crate::check_python_signals(item.py(), position)?;
            let candidate = candidate?;
            if candidate.cast_exact::<pyo3::types::PyBool>().is_ok() {
                return Ok(None);
            }
            let index = match crate::py_index_object("row value", &candidate) {
                Ok(index) => index,
                Err(error)
                    if error.is_instance_of::<PyTypeError>(item.py())
                        && !pyo3_extra::protocol::has_index(&candidate) =>
                {
                    return Ok(None);
                },
                Err(error) => return Err(error),
            };
            let Ok(candidate) = index.extract::<i64>() else {
                return Ok(None);
            };
            values.push(candidate);
        }
        Ok(Some(values))
    }

    fn int64_row_matches(&self, row: usize, expected: &[i64]) -> bool {
        !self.row_is_missing(row) && self.int64_row_slice(row) == expected
    }

    fn row_matches(&self, row: usize, item: &Bound<'_, PyAny>) -> PyResult<bool> {
        if self.row_is_missing(row) {
            return Ok(item.is_none());
        }
        match &self.values {
            ListArrayValues::Float64(_) => {
                Ok(Self::parse_float64_row_item(item)?.is_some_and(|expected| {
                    !self.row_is_missing(row) && self.float64_row_slice(row) == expected
                }))
            },
            ListArrayValues::Int64(_) => Ok(Self::parse_int64_row_item(item)?
                .is_some_and(|expected| self.int64_row_matches(row, &expected))),
            ListArrayValues::Geometry(_) => {
                let Ok(other) = item.cast::<PyGeometryArray>() else {
                    return Ok(false);
                };
                Ok(geometry_arrays_equal(
                    &self.geometry_row_view(row)?,
                    other.get(),
                )?)
            },
            ListArrayValues::Cells(_) => {
                let Ok(other) = item.cast::<PyCellArray>() else {
                    return Ok(false);
                };
                Ok(self.cell_row_view(row).logical_eq(other.get()))
            },
        }
    }

    fn admit_needle(&self, item: &Bound<'_, PyAny>) -> PyResult<ListArrayNeedle> {
        if item.is_none() {
            return Ok(ListArrayNeedle::Missing);
        }
        match &self.values {
            ListArrayValues::Float64(_) => Ok(Self::parse_float64_row_item(item)?
                .map_or(ListArrayNeedle::NoMatch, ListArrayNeedle::Float64)),
            ListArrayValues::Int64(_) => Ok(Self::parse_int64_row_item(item)?
                .map_or(ListArrayNeedle::NoMatch, ListArrayNeedle::Int64)),
            ListArrayValues::Geometry(_) => Ok(item
                .cast::<PyGeometryArray>()
                .ok()
                .map_or(ListArrayNeedle::NoMatch, |other| {
                    ListArrayNeedle::Geometry(other.get().clone())
                })),
            ListArrayValues::Cells(_) => Ok(item
                .cast::<PyCellArray>()
                .ok()
                .map_or(ListArrayNeedle::NoMatch, |other| {
                    ListArrayNeedle::Cells(other.get().clone())
                })),
        }
    }

    fn row_matches_needle(
        &self,
        row: usize,
        needle: &ListArrayNeedle,
    ) -> crate::error::Result<bool> {
        match needle {
            ListArrayNeedle::NoMatch => Ok(false),
            ListArrayNeedle::Missing => Ok(self.row_is_missing(row)),
            ListArrayNeedle::Int64(expected) => Ok(self.int64_row_matches(row, expected)),
            ListArrayNeedle::Float64(expected) => {
                Ok(!self.row_is_missing(row) && self.float64_row_slice(row) == expected)
            },
            ListArrayNeedle::Geometry(expected) => {
                if self.row_is_missing(row) {
                    return Ok(false);
                }
                geometry_arrays_equal(&self.geometry_row_view(row)?, expected)
            },
            ListArrayNeedle::Cells(expected) => {
                Ok(!self.row_is_missing(row) && self.cell_row_view(row).logical_eq(expected))
            },
        }
    }

    fn find_needle(
        &self,
        range: Range<usize>,
        needle: &ListArrayNeedle,
    ) -> crate::error::Result<Option<usize>> {
        for row in range {
            if self.row_matches_needle(row, needle)? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    fn count_needle(&self, needle: &ListArrayNeedle) -> crate::error::Result<usize> {
        let mut count = 0_usize;
        for row in 0..self.rows.len() {
            count = count.wrapping_add(usize::from(self.row_matches_needle(row, needle)?));
        }
        Ok(count)
    }

    fn contains_needle(&self, needle: &ListArrayNeedle) -> crate::error::Result<bool> {
        Ok(self.find_needle(0..self.rows.len(), needle)?.is_some())
    }
}

impl HeapSize for ListArray {
    fn heap_bytes(&self) -> usize {
        self.logical_heap_bytes()
    }
}

impl RowContainer for ListArray {
    const LABEL: &'static str = "ListArray";

    fn row_count(&self) -> usize {
        self.rows.len()
    }

    fn scalar_row(&self, py: Python<'_>, row: usize) -> PyResult<Py<PyAny>> {
        let bound = Bound::new(py, self.clone())?;
        self.row_pyobject(py, &bound, row)
    }
}

mod iter;
pub(crate) use iter::ListArrayIter;

#[pymethods]
impl ListArray {
    /// Group a flat typed values array using CSR row boundaries.
    ///
    /// The values kind is explicit even when empty. Numeric values are copied,
    /// retaining int64 versus float64; geometry and cell arrays share immutable
    /// storage. Integer values remain exact int64 values.
    ///
    /// Parameters
    /// ----------
    /// values : numpy.ndarray, GeometryArray, or CellArray
    ///     Flat payload. Numeric arrays must be one-dimensional int64 or float64.
    /// offsets : iterable of int
    ///     Nondecreasing boundaries, starting at zero and ending at len(values).
    /// missing : iterable of bool, optional
    ///     One flag per group. Missing groups must have empty values windows.
    ///
    /// Returns
    /// -------
    /// ListArray
    ///     A row-grouped view over the supplied values and offsets.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If ``values`` is not an int64 or float64 ndarray, ``GeometryArray``,
    ///     or ``CellArray``, or if ``offsets`` / ``missing`` has the wrong type.
    /// GeometryError
    ///     If ``offsets`` are not valid CSR boundaries or a missing row has a
    ///     non-empty values window.
    #[new]
    #[pyo3(signature = (values, offsets, *, missing = None))]
    fn new(
        values: &Bound<'_, PyAny>,
        offsets: &Bound<'_, PyAny>,
        missing: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let offsets = crate::collect_i64_sequence(offsets, "ListArray offsets")?;
        let groups = if let Ok(values) = values.cast::<PyGeometryArray>() {
            Self::from_geometry_csr(values.get().clone(), offsets)?
        } else if let Ok(values) = values.cast::<PyCellArray>() {
            Self::from_cell_csr(values.get().clone(), offsets)?
        } else {
            Self::from_numeric_values(values, offsets)?
        };
        restore_group_missing(groups, missing, false)
    }

    // Sequences compare by value; like lists, they do not hash.
    #[expect(non_upper_case_globals, reason = "Python dunder name")]
    const __hash__: Option<Py<PyAny>> = None;

    fn __copy__<'py>(slf: &Bound<'py, Self>) -> Bound<'py, Self> {
        slf.clone()
    }

    #[pyo3(signature = (memo))]
    fn __deepcopy__<'py>(slf: &Bound<'py, Self>, memo: &Bound<'py, PyAny>) -> Bound<'py, Self> {
        let _ = memo;
        slf.clone()
    }

    #[classattr]
    #[expect(non_upper_case_globals, reason = "Python dunder name")]
    const __array_ufunc__: Option<Py<PyAny>> = None;

    /// Logical CSR payload in bytes: the selected flat values payload, the
    /// ``len(self) + 1`` int64 offsets column, and a row-validity bitmap when
    /// any group is missing. For geometry-valued groups this uses the values
    /// ``GeometryArray.nbytes`` and excludes geometry structural offsets,
    /// matching NumPy's payload-only convention.
    ///
    /// Returns
    /// -------
    /// int
    #[getter]
    fn nbytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyInt>> {
        self.logical_payload_pyint(py)
    }

    /// ``sys.getsizeof`` support: Python's allocation base plus this group's
    /// logical CSR payload. Sliced groups report the visible values window and
    /// rebased logical offsets, not the whole shared backing allocation.
    ///
    /// Raises
    /// ------
    /// OverflowError
    ///     If the reported size exceeds Python's platform integer range.
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<isize> {
        python_sizeof(slf.py(), slf.as_any(), slf.borrow().logical_heap_bytes())
    }

    /// The logical flat payload window (numeric ndarray, `GeometryArray`, or
    /// `CellArray`), with values in group order. A contiguous source window
    /// can share backing; gathered values may be materialized.
    ///
    /// Returns
    /// -------
    /// Group values
    ///     The selected flat payload window. Integer values are a read-only
    ///     view retaining this ``ListArray`` as their NumPy base; use ``.copy()``
    ///     for a writable copy. Float values are writable copies. Geometry and
    ///     cell payloads retain their immutable array types.
    #[getter]
    fn values(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        match &slf.borrow().values {
            ListArrayValues::Float64(values) => float64_array(
                slf.py(),
                values
                    .get(slf.borrow().values_window())
                    .expect("admitted float ListArray window")
                    .to_vec(),
            ),
            ListArrayValues::Int64(_) => frozen_i64_view(slf, |this| {
                let ListArrayValues::Int64(values) = &this.values else {
                    unreachable!("values getter int64 branch");
                };
                let offsets = this
                    .offsets
                    .get(this.rows.start..=this.rows.end)
                    .expect("ListArray rows are bounded by their admitted offsets");
                let start = *offsets
                    .first()
                    .expect("ListArray rows include their starting offset")
                    as usize;
                let end = *offsets
                    .last()
                    .expect("ListArray rows include their terminal offset")
                    as usize;
                values
                    .get(start..end)
                    .expect("ListArray offsets are bounded by their int64 values")
            }),
            // Mirror the int64 branch: return the LOGICAL window (matching the
            // rebased `offsets`), not the full backing — else a sliced
            // Geometry-valued groups break the CSR `values[offsets[i]:offsets[i+1]]`
            // invariant.
            ListArrayValues::Geometry(values) => {
                let this = slf.borrow();
                let offsets = this
                    .offsets
                    .get(this.rows.start..=this.rows.end)
                    .expect("ListArray rows are bounded by their admitted offsets");
                let start = *offsets
                    .first()
                    .expect("ListArray rows include their starting offset")
                    as usize;
                let end = *offsets
                    .last()
                    .expect("ListArray rows include their terminal offset")
                    as usize;
                let py = slf.py();
                if start == 0 && end == values.len() {
                    values.as_ref().clone().into_py_any(py)
                } else {
                    values.gather_logical_row_range(start..end)?.into_py_any(py)
                }
            },
            ListArrayValues::Cells(values) => {
                let this = slf.borrow();
                let offsets = this
                    .offsets
                    .get(this.rows.start..=this.rows.end)
                    .expect("ListArray rows are bounded by their admitted offsets");
                let start = *offsets
                    .first()
                    .expect("ListArray rows include their starting offset")
                    as usize;
                let end = *offsets
                    .last()
                    .expect("ListArray rows include their terminal offset")
                    as usize;
                let py = slf.py();
                if start == 0 && end == values.len() {
                    values.as_ref().clone().into_py_any(py)
                } else {
                    values.logical_row_range(start..end).into_py_any(py)
                }
            },
        }
    }

    /// The `len(self) + 1` row boundaries into ``values`` (CSR offsets
    /// column): row ``i`` is ``values[offsets[i]:offsets[i + 1]]``.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     An ``int64`` array starting at zero. When no rebasing is needed, it
    ///     is a read-only view retaining this ``ListArray`` as its NumPy base;
    ///     use ``.copy()`` for a writable copy. A slice starting after row zero
    ///     returns a writable rebased copy.
    #[getter]
    fn offsets(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        if slf.borrow().rows.start == 0 {
            return frozen_i64_view(slf, |this| {
                this.offsets
                    .get(0..=this.rows.end)
                    .expect("ListArray rows are bounded by their admitted offsets")
            });
        }
        let this = slf.borrow();
        let this = &*this;
        let py = slf.py();
        let offsets = py.detach(|| {
            let source_offsets = this
                .offsets
                .get(this.rows.start..=this.rows.end)
                .expect("ListArray rows are bounded by their admitted offsets");
            let base = *source_offsets
                .first()
                .expect("ListArray rows include their starting offset");
            source_offsets
                .iter()
                .map(|&offset| offset.wrapping_sub(base))
                .collect()
        });
        int64_array(py, offsets)
    }

    /// Per-group element counts (`offsets[i + 1] - offsets[i]`). Missing
    /// groups have count zero; `.is_missing` distinguishes them from present
    /// groups with no values.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     A writable int64 count for each group in row order.
    #[getter]
    fn counts(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        if slf.borrow().rows.is_empty() {
            return int64_array(slf.py(), Vec::new());
        }
        let this = slf.borrow();
        let this = &*this;
        let counts = slf.py().detach(|| {
            let offsets = this
                .offsets
                .get(this.rows.start..=this.rows.end)
                .expect("ListArray rows are bounded by their admitted offsets");
            offsets
                .array_windows::<2>()
                .map(|&[start, end]| end.wrapping_sub(start))
                .collect()
        });
        int64_array(slf.py(), counts)
    }

    /// Missing source groups, distinct from present groups with no outputs.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     A writable boolean mask in group order.
    #[getter]
    fn is_missing(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let this = slf.borrow();
        if this.missing.is_none() {
            return false_bool_array(slf.py(), this.rows.len());
        }
        let this = &*this;
        let py = slf.py();
        let missing = py.detach(|| {
            (0..this.rows.len())
                .map(|row| this.row_is_missing(row))
                .collect()
        });
        bool_array(py, missing)
    }

    /// Expand integer CSR rows into parallel ``(row_ids, values)`` columns.
    ///
    /// The right column is a zero-copy read-only view of the flat CSR values;
    /// only the repeated row-id column is materialized. Row ids are positions
    /// in this logical ``ListArray`` object, so sliced groups start again at zero.
    ///
    /// Returns
    /// -------
    /// tuple of numpy.ndarray
    ///     Parallel ``int64`` columns. ``row_ids`` is writable. ``values``
    ///     retains this ``ListArray`` as its NumPy base; use ``values.copy()``
    ///     for a writable copy.
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If the groups contain geometry or cell rows rather than integers.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> idx = gm.SpatialIndex([
    /// ...     gm.box(0, 0, 2, 2), gm.box(1, 1, 3, 3), gm.box(10, 10, 11, 11)])
    /// >>> row_ids, values = idx.query(
    /// ...     gm.GeometryArray([gm.Point(1.5, 1.5), gm.Point(10.5, 10.5)])
    /// ... ).to_pairs()
    /// >>> (row_ids.tolist(), values.tolist())
    /// ([0, 0, 1], [0, 1, 2])
    fn to_pairs(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        if !matches!(slf.borrow().values, ListArrayValues::Int64(_)) {
            return Err(PyTypeError::new_err(
                "to_pairs is only available for integer ListArray",
            ));
        }
        let py = slf.py();
        let row_ids = {
            let this = slf.borrow();
            let this = &*this;
            let values_len = this.values_window().len();
            if values_len == 0 {
                Vec::new()
            } else {
                let offsets = this.visible_offsets();
                let expand = || {
                    let mut row_ids = Vec::with_capacity(values_len);
                    for (logical_row, &[start, end]) in offsets.array_windows::<2>().enumerate() {
                        let count = end.wrapping_sub(start) as usize;
                        if count == 0 {
                            continue;
                        }
                        let row = logical_row as i64;
                        if count == 1 {
                            row_ids.push(row);
                        } else {
                            row_ids.resize(row_ids.len().wrapping_add(count), row);
                        }
                    }
                    row_ids
                };
                if values_len >= 1024 || offsets.len() >= 1024 {
                    py.detach(expand)
                } else {
                    expand()
                }
            }
        };
        let row_ids = int64_array(py, row_ids)?;
        let values = frozen_i64_view(slf, |this| {
            let ListArrayValues::Int64(values) = &this.values else {
                unreachable!("to_pairs checked integer backing");
            };
            values
                .get(this.values_window())
                .expect("ListArray values window is bounded by its backing column")
        })?;
        Ok((row_ids, values))
    }

    /// Number of row groups.
    ///
    /// Returns
    /// -------
    /// int
    fn __len__(&self) -> usize {
        self.rows.len()
    }

    /// ``False`` only when there are zero groups.
    ///
    /// Returns
    /// -------
    /// bool
    fn __bool__(&self) -> bool {
        !self.rows.is_empty()
    }

    /// Iterate one row group at a time, with the same array behavior as
    /// integer indexing.
    ///
    /// Returns
    /// -------
    /// iterator
    fn __iter__(&self) -> ListArrayIter {
        ListArrayIter::new((*self).clone(), false)
    }

    /// Iterate row groups in reverse order, with the same array behavior as
    /// integer indexing.
    ///
    /// Returns
    /// -------
    /// iterator
    fn __reversed__(&self) -> ListArrayIter {
        ListArrayIter::new((*self).clone(), true)
    }

    /// Select groups by integer or slice.
    ///
    /// An ``int`` returns one group's values (for example an ``int64``
    /// ndarray of matched ids), or ``None`` for a missing source group. A
    /// ``slice`` returns a ``ListArray`` view or selection preserving validity.
    /// Integer row arrays are read-only views retaining their ``ListArray``
    /// owner; use ``.copy()`` for a writable copy. Float rows are writable copies.
    ///
    /// Returns
    /// -------
    /// Group values, None, or ListArray
    fn __getitem__(slf: &Bound<'_, Self>, index: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let parsed = {
            let this = slf.borrow();
            parse_row_index_or_slice(index, this.rows.len(), Self::LABEL)?
        };
        match parsed {
            RowIndexOrSlice::Index(row) => slf.borrow().row_pyobject(slf.py(), slf, row),
            RowIndexOrSlice::Slice {
                start,
                stop,
                step,
                count,
            } => {
                let this = slf.borrow();
                let py = slf.py();
                let groups = if let Some(window) = contiguous_positive_window(start, stop, step) {
                    // The normalized window is bounded by this admitted row range.
                    this.slice_rows(
                        this.rows.start.wrapping_add(window.start)
                            ..this.rows.start.wrapping_add(window.end),
                    )
                } else {
                    let rows = slice_row_indices(start, step, count);
                    let this = &*this;
                    py.detach(|| this.gather_rows(rows, count))?
                };
                groups.into_py_any(py)
            },
        }
    }

    /// Whether any group equals ``item`` (whole-row value equality).
    ///
    /// Returns
    /// -------
    /// bool
    fn __contains__(&self, py: Python<'_>, item: &Bound<'_, PyAny>) -> PyResult<bool> {
        let needle = self.admit_needle(item)?;
        if matches!(&needle, ListArrayNeedle::NoMatch) {
            return Ok(false);
        }
        if self.rows.is_empty()
            || (matches!(&needle, ListArrayNeedle::Missing) && self.missing.is_none())
        {
            return Ok(false);
        }
        let groups = self.clone();
        Ok(py.detach(move || groups.contains_needle(&needle))?)
    }

    /// First index of an equal row in ``[start, stop)``.
    ///
    /// Parameters
    /// ----------
    /// value : object
    ///     The row value to locate.
    /// start : int, default 0
    ///     First position searched.
    /// stop : int, optional
    ///     One past the last position searched.
    ///
    /// Returns
    /// -------
    /// int
    ///     The first matching position.
    ///
    /// Raises
    /// ------
    /// ValueError
    ///     If no row in the window equals ``value``.
    #[pyo3(signature = (value, start = 0, stop = None), text_signature = "($self, value, start=0, stop=None)")]
    fn index(
        &self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        #[pyo3(from_py_with = crate::strict_i64)] start: i64,
        #[pyo3(from_py_with = crate::strict_optional_i64)] stop: Option<i64>,
    ) -> PyResult<usize> {
        let row_len = self.rows.len();
        let len = i64::try_from(row_len).expect("ListArray length fits in i64");
        let clamp = |bound: i64| -> usize {
            let resolved = if bound < 0 {
                bound.saturating_add(len)
            } else {
                bound
            };
            usize::try_from(resolved.max(0)).unwrap_or(0).min(row_len)
        };
        let start = clamp(start);
        let stop = stop.map_or(row_len, clamp);
        if start < stop {
            if value.is_none() {
                if self.missing.is_some()
                    && let Some(row) =
                        py.detach(|| (start..stop).find(|&row| self.row_is_missing(row)))
                {
                    return Ok(row);
                }
            } else if matches!(&self.values, ListArrayValues::Int64(_)) {
                if let Some(expected) = Self::parse_int64_row_item(value)? {
                    let needle = ListArrayNeedle::Int64(expected);
                    if let Some(row) = py.detach(|| self.find_needle(start..stop, &needle))? {
                        return Ok(row);
                    }
                }
            } else {
                let needle = self.admit_needle(value)?;
                if let Some(row) = py.detach(|| self.find_needle(start..stop, &needle))? {
                    return Ok(row);
                }
            }
        }
        let value = value
            .repr()
            .and_then(|repr| repr.extract::<String>())
            .unwrap_or_else(|_| "value".to_owned());
        Err(PyValueError::new_err(format!(
            "{value} is not in ListArray"
        )))
    }

    /// Number of rows equal to ``value``.
    ///
    /// Parameters
    /// ----------
    /// value : object
    ///     The row value to count.
    ///
    /// Returns
    /// -------
    /// int
    fn count(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<usize> {
        if value.is_none() {
            if self.rows.is_empty() || self.missing.is_none() {
                return Ok(0);
            }
            return Ok(py.detach(|| self.count_needle(&ListArrayNeedle::Missing))?);
        }
        if matches!(&self.values, ListArrayValues::Int64(_)) {
            let Some(expected) = Self::parse_int64_row_item(value)? else {
                return Ok(0);
            };
            return Ok(py.detach(|| self.count_needle(&ListArrayNeedle::Int64(expected)))?);
        }
        if self.rows.is_empty() {
            return Ok(0);
        }
        let needle = self.admit_needle(value)?;
        if matches!(&needle, ListArrayNeedle::NoMatch) {
            return Ok(0);
        }
        Ok(py.detach(|| self.count_needle(&needle))?)
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(groups) = other.cast::<Self>() {
            let groups = groups.get();
            if self.rows.len() != groups.rows.len()
                || !matches!(
                    (&self.values, &groups.values),
                    (ListArrayValues::Int64(_), ListArrayValues::Int64(_))
                        | (ListArrayValues::Float64(_), ListArrayValues::Float64(_))
                        | (ListArrayValues::Geometry(_), ListArrayValues::Geometry(_))
                        | (ListArrayValues::Cells(_), ListArrayValues::Cells(_))
                )
            {
                return false.into_py_any(py);
            }
            if self.rows.is_empty() {
                return self.groups_equal(groups)?.into_py_any(py);
            }
            return py.detach(|| self.groups_equal(groups))?.into_py_any(py);
        }
        let Ok(sequence) = other.cast::<PySequence>() else {
            return Ok(py.NotImplemented());
        };
        // Positional, row-aligned: row `i` must equal `sequence[i]` (NOT mere
        // membership — order and multiplicity are significant, as for any
        // Python sequence equality). Do not use `__len__` as a semantic gate:
        // a provider's size hint is advisory and may lie.
        let mut items = sequence.try_iter()?;
        for row in 0..self.rows.len() {
            crate::check_python_signals(py, row)?;
            let Some(item) = items.next() else {
                return false.into_py_any(py);
            };
            let item = item?;
            if !self.row_matches(row, &item)? {
                return false.into_py_any(py);
            }
        }
        match items.next() {
            None => {},
            Some(Err(error)) => return Err(error),
            Some(Ok(_)) => return false.into_py_any(py),
        }
        true.into_py_any(py)
    }

    /// Compact HTML summary card for Jupyter notebooks.
    fn _repr_html_(&self) -> PyResult<String> {
        let kind = match &self.values {
            ListArrayValues::Int64(_) => "int64",
            ListArrayValues::Float64(_) => "float64",
            ListArrayValues::Geometry(_) => "Geometry",
            ListArrayValues::Cells(cells) => cells.kind().class_name(),
        };
        let total_values = self.values_window().len();
        let mut rows: Vec<(&str, String)> = vec![
            ("Groups", self.rows.len().to_string()),
            ("Value type", kind.to_owned()),
            ("Total values", total_values.to_string()),
        ];
        if let Some(missing) = &self.missing {
            let missing_count = (0..self.rows.len())
                .filter(|&row| missing.is_missing(self.rows.start.wrapping_add(row)))
                .count();
            if missing_count > 0 {
                rows.push(("Missing groups", missing_count.to_string()));
            }
        }
        let preview_text = self.__repr__()?;
        rows.push(("Preview", preview_text));
        Ok(crate::render::render_summary_card_html(
            "gometry-list-array-html",
            &format!("<ListArray[{kind}] len={}>", self.rows.len()),
            &rows,
        ))
    }

    fn __repr__(&self) -> PyResult<String> {
        match &self.values {
            ListArrayValues::Float64(_) => preview(
                (0..self.rows.len()).map(|row| {
                    Ok(if self.row_is_missing(row) {
                        "None".to_owned()
                    } else {
                        format!("{:?}", self.float64_row_slice(row))
                    })
                }),
                self.rows.len(),
                "ListArray",
            ),
            ListArrayValues::Int64(_) => preview(
                (0..self.rows.len()).map(|row| {
                    Ok(if self.row_is_missing(row) {
                        "None".to_owned()
                    } else {
                        format!("{:?}", self.int64_row_slice(row))
                    })
                }),
                self.rows.len(),
                "ListArray",
            ),
            ListArrayValues::Geometry(_) => preview(
                (0..self.rows.len()).map(|row| {
                    if self.row_is_missing(row) {
                        Ok("None".to_owned())
                    } else {
                        self.geometry_row_view(row)?.__repr__()
                    }
                }),
                self.rows.len(),
                "ListArray",
            ),
            ListArrayValues::Cells(_) => preview(
                (0..self.rows.len()).map(|row| {
                    Ok(if self.row_is_missing(row) {
                        "None".to_owned()
                    } else {
                        self.cell_row_view(row).__repr__()
                    })
                }),
                self.rows.len(),
                "ListArray",
            ),
        }
    }

    /// Copy into a plain nested Python list.
    ///
    /// Returns
    /// -------
    /// list
    ///     Materialized rows of the grouped values; missing rows are ``None``.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> groups = gm.GeometryArray([gm.box(0, 0, 2, 2)]).triangulate(method='earcut')
    /// >>> [g.to_wkt() for g in groups.to_list()[0]]
    /// ['POLYGON ((0 2, 0 0, 2 0, 0 2))', 'POLYGON ((2 2, 0 2, 2 0, 2 2))']
    fn to_list(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match &self.values {
            ListArrayValues::Float64(_) => PyList::new(
                py,
                (0..self.rows.len())
                    .map(|row| (!self.row_is_missing(row)).then(|| self.float64_row_slice(row))),
            )?
            .into_py_any(py),
            ListArrayValues::Int64(_) => PyList::new(
                py,
                (0..self.rows.len())
                    .map(|row| (!self.row_is_missing(row)).then(|| self.int64_row_slice(row))),
            )?
            .into_py_any(py),
            ListArrayValues::Geometry(_) => rows_to_list(
                py,
                (0..self.rows.len()).map(|row| {
                    if self.row_is_missing(row) {
                        return Ok(py.None());
                    }
                    let items = self.geometry_row_view(row)?.materialized_objects(py)?;
                    PyList::new(py, items)?.into_py_any(py)
                }),
            ),
            ListArrayValues::Cells(_) => rows_to_list(
                py,
                (0..self.rows.len()).map(|row| {
                    if self.row_is_missing(row) {
                        return Ok(py.None());
                    }
                    let items = self.cell_row_view(row).to_cell_list(py)?;
                    PyList::new(py, items)?.into_py_any(py)
                }),
            ),
        }
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
        let module = crate::gometry_lib_module(py)?;
        let (payload, rebased, missing) = py.detach(|| {
            // Pickle the logical rows: rebase offsets to zero and select only
            // the backing window so the unpickler receives a valid CSR range.
            let source_offsets = self
                .offsets
                .get(self.rows.start..=self.rows.end)
                .expect("ListArray rows are bounded by their admitted offsets");
            let base = *source_offsets
                .first()
                .expect("ListArray rows include their starting offset");
            let start = base as usize;
            let end = *source_offsets
                .last()
                .expect("ListArray rows include their terminal offset")
                as usize;
            let rebased: Vec<i64> = source_offsets
                .iter()
                .map(|&offset| offset.wrapping_sub(base))
                .collect();
            let missing = self.missing.as_ref().map(|_| {
                (0..self.rows.len())
                    .map(|row| self.row_is_missing(row))
                    .collect::<Vec<_>>()
            });
            let payload = match &self.values {
                ListArrayValues::Float64(values) => ListArrayPicklePayload::Float64(
                    values
                        .get(start..end)
                        .expect("admitted float ListArray window")
                        .to_vec(),
                ),
                ListArrayValues::Int64(values) => ListArrayPicklePayload::Int64(
                    values
                        .get(start..end)
                        .expect("ListArray offsets are bounded by their int64 values")
                        .to_vec(),
                ),
                ListArrayValues::Geometry(values) => {
                    let windowed = if start == 0 && end == values.len() {
                        values.as_ref().clone()
                    } else {
                        values.gather_logical_row_range(start..end)?
                    };
                    ListArrayPicklePayload::Geometry(windowed)
                },
                ListArrayValues::Cells(values) => {
                    let windowed = if start == 0 && end == values.len() {
                        values.as_ref().clone()
                    } else {
                        values.logical_row_range(start..end)
                    };
                    ListArrayPicklePayload::Cells(windowed)
                },
            };
            Ok::<_, crate::error::Error>((payload, rebased, missing))
        })?;
        match payload {
            ListArrayPicklePayload::Float64(values) => Ok((
                module
                    .getattr(pyo3::intern!(py, "_unpickle_float64_groups_v1"))?
                    .unbind(),
                (values, rebased, missing).into_py_any(py)?,
            )),
            ListArrayPicklePayload::Int64(values) => {
                let args = (values, rebased, missing).into_py_any(py)?;
                Ok((
                    module
                        .getattr(pyo3::intern!(py, "_unpickle_int64_groups_v1"))?
                        .unbind(),
                    args,
                ))
            },
            ListArrayPicklePayload::Geometry(values) => {
                let args = (Py::new(py, values)?, rebased, missing).into_py_any(py)?;
                Ok((
                    module
                        .getattr(pyo3::intern!(py, "_unpickle_geometry_groups_v1"))?
                        .unbind(),
                    args,
                ))
            },
            ListArrayPicklePayload::Cells(values) => {
                let args = (Py::new(py, values)?, rebased, missing).into_py_any(py)?;
                Ok((
                    module
                        .getattr(pyo3::intern!(py, "_unpickle_cell_groups_v1"))?
                        .unbind(),
                    args,
                ))
            },
        }
    }
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
#[pyfunction]
#[pyo3(signature = (ids, offsets, missing = None))]
pub(crate) fn _unpickle_int64_groups_v1(
    ids: &Bound<'_, PyAny>,
    offsets: &Bound<'_, PyAny>,
    missing: Option<&Bound<'_, PyAny>>,
) -> PyResult<ListArray> {
    let ids = crate::collect_i64_sequence(ids, "ListArray pickle ids")?;
    let offsets = crate::collect_i64_sequence(offsets, "ListArray pickle offsets")?;
    let groups = ListArray::from_int64_values_csr(ids, offsets)?;
    restore_group_missing(groups, missing, true)
}

#[expect(
    clippy::used_underscore_items,
    reason = "pickle stores this module-private entry point as its first public wire revision"
)]
#[pyfunction]
#[pyo3(signature = (values, offsets, missing = None))]
pub(crate) fn _unpickle_float64_groups_v1(
    values: Vec<f64>,
    offsets: &Bound<'_, PyAny>,
    missing: Option<&Bound<'_, PyAny>>,
) -> PyResult<ListArray> {
    let offsets = crate::collect_i64_sequence(offsets, "ListArray pickle offsets")?;
    restore_group_missing(ListArray::from_float64_csr(values, offsets)?, missing, true)
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "PyO3 owns the pickled array handle while this entry point borrows it for reconstruction"
)]
#[pyfunction]
#[pyo3(signature = (values, offsets, missing = None))]
pub(crate) fn _unpickle_geometry_groups_v1(
    values: Py<PyGeometryArray>,
    offsets: &Bound<'_, PyAny>,
    missing: Option<&Bound<'_, PyAny>>,
) -> PyResult<ListArray> {
    let offsets = crate::collect_i64_sequence(offsets, "geometry ListArray pickle offsets")?;
    Python::attach(|py| {
        let array = values.bind(py).borrow().clone();
        restore_group_missing(ListArray::from_geometry_csr(array, offsets)?, missing, true)
    })
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
#[expect(
    clippy::needless_pass_by_value,
    reason = "PyO3 owns the pickled array handle while this entry point borrows it for reconstruction"
)]
#[pyfunction]
#[pyo3(signature = (values, offsets, missing = None))]
pub(crate) fn _unpickle_cell_groups_v1(
    values: Py<PyCellArray>,
    offsets: &Bound<'_, PyAny>,
    missing: Option<&Bound<'_, PyAny>>,
) -> PyResult<ListArray> {
    let offsets = crate::collect_i64_sequence(offsets, "cell ListArray pickle offsets")?;
    Python::attach(|py| {
        let array = values.bind(py).borrow().clone();
        restore_group_missing(ListArray::from_cell_csr(array, offsets)?, missing, true)
    })
}

fn restore_group_missing(
    groups: ListArray,
    missing: Option<&Bound<'_, PyAny>>,
    for_pickle: bool,
) -> PyResult<ListArray> {
    let Some(missing) = missing else {
        return Ok(groups);
    };
    if missing.is_none() {
        return Ok(groups);
    }
    let len = groups.rows.len();
    let mask = crate::collect_bool_mask(missing, len)?;
    if mask
        .iter()
        .enumerate()
        .any(|(row, &missing)| missing && !groups.row_values_window(row).is_empty())
    {
        return Err(if for_pickle {
            parse_error(
                "missing ListArray rows must have empty values windows",
                crate::error::ParseFormat::Pickle,
            )
        } else {
            GeometryError::new_err("missing ListArray rows must have empty values windows")
        });
    }
    Ok(groups.with_row_missing(ValidityMask::from_vec(len, mask)))
}

/// Register the public result containers on the module.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_classes!(module; ListArray, ListArrayIter);
    pyo3_extra::add_functions!(
        module;
        _unpickle_int64_groups_v1,
        _unpickle_float64_groups_v1,
        _unpickle_geometry_groups_v1,
        _unpickle_cell_groups_v1,
    );
    Ok(())
}
