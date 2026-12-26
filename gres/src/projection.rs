//! Construct final Python rows directly from native values on the consuming asyncio task.
mod checks;

use std::sync::Arc;

use checks::Direct;
pub(crate) use checks::{Column, ColumnSpec, RowChecks, column_constructor};
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyStopIteration, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyList, PyString, PyTuple, PyType};

use crate::failure::Failure;
use crate::json::JsonDecoder;
use crate::query::{Description, Signature};
use crate::rows::{Codec, Integer, Layout, Value};

/// Compact primitive column tag for validated flat wire-chunk staging.
#[derive(Clone, Copy)]
enum WireCol {
    Bool,
    Int2,
    Int4,
    Int8,
    U32,
    U64,
    Float4,
    Float8,
    Text,
    Bytes,
}
impl WireCol {
    const fn from_codec(codec: Codec) -> Option<Self> {
        match codec {
            Codec::Bool => Some(Self::Bool),
            Codec::Integer(Integer::I16) => Some(Self::Int2),
            Codec::Integer(Integer::I32) => Some(Self::Int4),
            Codec::Integer(Integer::I64) => Some(Self::Int8),
            Codec::Integer(Integer::U32) => Some(Self::U32),
            Codec::Integer(Integer::U64) => Some(Self::U64),
            Codec::Float4 => Some(Self::Float4),
            Codec::Float8 => Some(Self::Float8),
            Codec::Text | Codec::Xml | Codec::Search(_) => Some(Self::Text),
            Codec::Bytea | Codec::Array(_) => Some(Self::Bytes),
            Codec::Json(_)
            | Codec::Numeric
            | Codec::Mac(_)
            | Codec::Time(_)
            | Codec::Network(_)
            | Codec::Bits
            | Codec::Timestamp(_)
            | Codec::Date
            | Codec::Interval
            | Codec::Uuid
            | Codec::Tid
            | Codec::Geometry(_)
            | Codec::Vector(_)
            | Codec::Hstore
            | Codec::Dense(_)
            | Codec::Sparse
            | Codec::BoundingBox(_) => None,
        }
    }
}
/// Validated flat wire payload for a page of primitive rows, without per-row column-count headers.
struct WireChunk {
    rows: usize,
    bytes: Vec<u8>,
    null_mask: u64,
    extra_nulls: Vec<bool>,
}
impl WireChunk {
    fn has_nulls(&self, col: usize) -> bool {
        if col < 64 {
            (self.null_mask & (1_u64 << col)) != 0
        } else {
            self.extra_nulls
                .get(col.wrapping_sub(64))
                .copied()
                .unwrap_or(false)
        }
    }
}
enum WirePage {
    Chunk(WireChunk),
    Row(Vec<Option<Value>>),
}
/// Stage validated wire frames directly into contiguous byte chunks for direct CPython projection.
struct WireBuffer {
    cols: Box<[WireCol]>,
    pages: Vec<WirePage>,
    buf: Vec<u8>,
    rows: usize,
    null_mask: u64,
    extra_nulls: Vec<bool>,
}
impl WireBuffer {
    fn new(codecs: &[Codec]) -> Option<Self> {
        if codecs.is_empty() {
            return None;
        }
        let cols: Box<[WireCol]> = codecs
            .iter()
            .copied()
            .map(WireCol::from_codec)
            .collect::<Option<_>>()?;
        Some(Self {
            cols,
            pages: Vec::new(),
            buf: Vec::new(),
            rows: 0,
            null_mask: 0,
            extra_nulls: Vec::new(),
        })
    }
    fn push(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        const TARGET: usize = 1024 * 1024;
        let Some((hdr, payload)) = data.split_first_chunk::<2>() else {
            return Err(Failure::Protocol("truncated backend field"));
        };
        if usize::from(u16::from_be_bytes(*hdr)) != self.cols.len() {
            return Err(Failure::Protocol(
                "row width does not match result descriptor",
            ));
        }
        if data.len() >= TARGET {
            let mut row = Vec::with_capacity(codecs.len());
            Layout::append_row(codecs, data, &mut row)?;
            self.flush();
            self.pages.push(WirePage::Row(row));
            return Ok(());
        }
        let mut rest = payload;
        let mut row_null_mask = 0_u64;
        let mut row_has_extra_null = false;
        for (index, &col) in self.cols.iter().enumerate() {
            let Some((len_bytes, after_len)) = rest.split_first_chunk::<4>() else {
                return Err(Failure::Protocol("truncated backend field"));
            };
            let size = i32::from_be_bytes(*len_bytes);
            if size == -1 {
                if index < 64 {
                    row_null_mask |= 1_u64 << index;
                } else {
                    row_has_extra_null = true;
                }
                rest = after_len;
                continue;
            }
            let Ok(len) = usize::try_from(size) else {
                return Err(Failure::Protocol("invalid field length"));
            };
            let Some((field, next)) = after_len.split_at_checked(len) else {
                return Err(Failure::Protocol("invalid field length"));
            };
            match col {
                WireCol::Bool => {
                    if !matches!(field, [0 | 1]) {
                        return Err(Failure::Protocol("invalid binary boolean").at_column(index));
                    }
                },
                WireCol::Int2 => {
                    if len != 2 {
                        return Err(
                            Failure::Protocol("invalid binary numeric width").at_column(index)
                        );
                    }
                },
                WireCol::Int4 | WireCol::U32 | WireCol::Float4 => {
                    if len != 4 {
                        return Err(
                            Failure::Protocol("invalid binary numeric width").at_column(index)
                        );
                    }
                },
                WireCol::Int8 | WireCol::U64 | WireCol::Float8 => {
                    if len != 8 {
                        return Err(
                            Failure::Protocol("invalid binary numeric width").at_column(index)
                        );
                    }
                },
                WireCol::Text => {
                    if !field.is_ascii() && str::from_utf8(field).is_err() {
                        return Err(Failure::Protocol("invalid UTF-8 text field").at_column(index));
                    }
                },
                WireCol::Bytes => {},
            }
            rest = next;
        }
        if !rest.is_empty() {
            return Err(Failure::Protocol("trailing bytes in backend message"));
        }
        if self.rows != 0 && self.buf.len().saturating_add(payload.len()) > TARGET {
            self.flush();
        }
        if self.rows == 16 && self.buf.capacity() < 64 * 1024 {
            self.buf.reserve(64 * 1024);
        }
        self.buf.extend_from_slice(payload);
        self.null_mask |= row_null_mask;
        if row_has_extra_null {
            if self.extra_nulls.is_empty() {
                self.extra_nulls
                    .resize(self.cols.len().saturating_sub(64), false);
            }
            let mut scan = payload;
            for index in 0..self.cols.len() {
                let (len_bytes, after_len) =
                    scan.split_first_chunk::<4>().expect("validated field");
                let size = i32::from_be_bytes(*len_bytes);
                if size == -1 {
                    if let Some(slot) = self.extra_nulls.get_mut(index.wrapping_sub(64)) {
                        *slot = true;
                    }
                    scan = after_len;
                } else {
                    scan = after_len.get(size as usize..).expect("validated field");
                }
            }
        }
        self.rows = self.rows.wrapping_add(1);
        if self.rows == 4096 || self.buf.len() >= TARGET {
            self.flush();
        }
        Ok(())
    }
    fn flush(&mut self) {
        if self.rows == 0 {
            return;
        }
        self.pages.push(WirePage::Chunk(WireChunk {
            rows: self.rows,
            bytes: std::mem::take(&mut self.buf),
            null_mask: self.null_mask,
            extra_nulls: std::mem::take(&mut self.extra_nulls),
        }));
        self.rows = 0;
        self.null_mask = 0;
    }
    fn finish(mut self) -> (Box<[WireCol]>, Vec<WirePage>) {
        self.flush();
        (self.cols, self.pages)
    }
}

/// Read the next field slice from a `WireBuffer`-validated chunk and advance `pos`.
///
/// # Safety
/// `bytes` must come from a validated `WireChunk` and `pos` must point to a field header within it.
#[inline]
unsafe fn next_wire_field<'a>(bytes: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    // SAFETY: caller guarantees `pos + 4 <= bytes.len()`.
    let size = i32::from_be_bytes(unsafe { *bytes.as_ptr().add(*pos).cast::<[u8; 4]>() });
    *pos = pos.wrapping_add(4);
    if size == -1 {
        return None;
    }
    let len = size as usize;
    let start = *pos;
    *pos = start.wrapping_add(len);
    // SAFETY: `WireBuffer::push` verified `start + len <= bytes.len()`.
    Some(unsafe { bytes.get_unchecked(start..*pos) })
}

/// Return a newly owned CPython object for a single validated wire field, or null on allocation error.
#[inline]
fn decode_wire_field_raw(col: WireCol, field: Option<&[u8]>) -> *mut ffi::PyObject {
    let Some(b) = field else {
        // SAFETY: thread is attached to Python and `Py_None()` is always valid.
        return unsafe { ffi::Py_NewRef(ffi::Py_None()) };
    };
    // SAFETY: `WireBuffer::push` validated widths and UTF-8; thread is attached to Python.
    unsafe {
        match col {
            WireCol::Bool => ffi::PyBool_FromLong(std::ffi::c_long::from(*b.get_unchecked(0) != 0)),
            WireCol::Int2 => {
                let v = i16::from_be_bytes(*b.as_ptr().cast::<[u8; 2]>());
                ffi::PyLong_FromLong(std::ffi::c_long::from(v))
            },
            WireCol::Int4 => {
                let v = i32::from_be_bytes(*b.as_ptr().cast::<[u8; 4]>());
                ffi::PyLong_FromLong(std::ffi::c_long::from(v))
            },
            WireCol::Int8 => {
                let v = i64::from_be_bytes(*b.as_ptr().cast::<[u8; 8]>());
                ffi::PyLong_FromLongLong(v)
            },
            WireCol::U32 => {
                let v = u32::from_be_bytes(*b.as_ptr().cast::<[u8; 4]>());
                ffi::PyLong_FromUnsignedLong(std::ffi::c_ulong::from(v))
            },
            WireCol::U64 => {
                let v = u64::from_be_bytes(*b.as_ptr().cast::<[u8; 8]>());
                ffi::PyLong_FromUnsignedLongLong(v)
            },
            WireCol::Float4 => {
                let v = f32::from_be_bytes(*b.as_ptr().cast::<[u8; 4]>());
                ffi::PyFloat_FromDouble(f64::from(v))
            },
            WireCol::Float8 => {
                let v = f64::from_be_bytes(*b.as_ptr().cast::<[u8; 8]>());
                ffi::PyFloat_FromDouble(v)
            },
            WireCol::Text => ffi::PyUnicode_FromStringAndSize(
                b.as_ptr().cast::<std::ffi::c_char>(),
                b.len() as ffi::Py_ssize_t,
            ),
            WireCol::Bytes => ffi::PyBytes_FromStringAndSize(
                b.as_ptr().cast::<std::ffi::c_char>(),
                b.len() as ffi::Py_ssize_t,
            ),
        }
    }
}

/// Check whether column `target` in the row starting at `pos` is SQL NULL.
///
/// # Safety
/// `bytes` must come from a validated `WireChunk` and `pos` must point to a row start with > `target` columns.
unsafe fn wire_row_is_null(bytes: &[u8], mut pos: usize, target: usize) -> bool {
    for col in 0..=target {
        // SAFETY: caller guarantees valid row start and `target < width`.
        let field = unsafe { next_wire_field(bytes, &mut pos) };
        if col == target {
            return field.is_none();
        }
    }
    false
}

/// Advance `pos` past `remaining` fields in a validated `WireChunk`.
///
/// # Safety
/// `bytes` must come from a validated `WireChunk` and `pos` must have at least `remaining` fields left.
#[cold]
unsafe fn skip_wire_fields(bytes: &[u8], pos: &mut usize, remaining: usize) {
    for _ in 0..remaining {
        // SAFETY: caller guarantees at least `remaining` valid fields remain.
        let _ = unsafe { next_wire_field(bytes, pos) };
    }
}

type Page = Vec<Option<Value>>;
/// Build dense pages of complete rows. Unlike a growable result-sized allocation,
/// completed pages never move and can be released as projection advances.
#[derive(Default)]
pub(crate) struct RowBuffer {
    wire: Option<Box<WireBuffer>>,
    pages: Vec<Page>,
    tail: Page,
    count: usize,
}
impl RowBuffer {
    pub(crate) const fn len(&self) -> usize {
        self.count
    }
    pub(crate) fn push(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        if self.count == 0 {
            self.wire = WireBuffer::new(codecs).map(Box::new);
        }
        if let Some(wire) = &mut self.wire {
            wire.push(codecs, data)?;
        } else {
            self.push_dense(codecs, data)?;
        }
        self.count = self.count.wrapping_add(1);
        Ok(())
    }
    fn push_dense(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        const PAGE_CELLS: usize = 64 * 1024 / size_of::<Option<Value>>();
        if self.tail.len() >= PAGE_CELLS {
            self.pages.push(std::mem::take(&mut self.tail));
        }
        let start = self.tail.len();
        if let Err(e) = Layout::append_row(codecs, data, &mut self.tail) {
            self.tail.truncate(start);
            return Err(e);
        }
        Ok(())
    }
    pub(crate) fn finish(mut self, width: usize) -> RowBatch {
        // The common singular result already fits in the tail. Do not allocate a page index for it.
        let active = if self.pages.is_empty() {
            self.tail
        } else {
            self.pages.push(self.tail);
            Vec::new()
        };
        let wire = self.wire.map(|b| {
            let (cols, pages) = b.finish();
            Box::new(WireRows {
                cols,
                pages: pages.into(),
                row_offset: 0,
                byte_offset: 0,
                required_nulls: false,
            })
        });
        RowBatch {
            dense_remaining: if wire.is_some() { 0 } else { self.count },
            wire,
            pages: self.pages.into_iter(),
            active,
            offset: 0,
            width,
            count: self.count,
        }
    }
}
/// Own native cells until their Python rows have been constructed on the caller's task.
#[pyclass(module = "gres._lib")]
pub(crate) struct RowBatch {
    dense_remaining: usize,
    wire: Option<Box<WireRows>>,
    pages: std::vec::IntoIter<Page>,
    active: Page,
    offset: usize,
    width: usize,
    count: usize,
}
struct WireRows {
    cols: Box<[WireCol]>,
    pages: std::collections::VecDeque<WirePage>,
    row_offset: usize,
    byte_offset: usize,
    // Established at the first checked row of a wire chunk.
    required_nulls: bool,
}
impl WireRows {
    fn project<'py>(&mut self, py: Python<'py>, plan: &Projection) -> PyResult<Bound<'py, PyAny>> {
        let page = self
            .pages
            .front_mut()
            .expect("count records every wire row");
        let (value, last) = match page {
            WirePage::Row(row) => (plan.build(py, row), true),
            WirePage::Chunk(chunk) => {
                let mut pos = self.byte_offset;
                let row_idx = self.row_offset;
                let res = plan.build_wire::<false>(py, &self.cols, &chunk.bytes, &mut pos, &[]);
                self.byte_offset = pos;
                (res, row_idx.wrapping_add(1) == chunk.rows)
            },
        };
        self.advance(last);
        value
    }
    fn advance(&mut self, last: bool) {
        if last {
            self.pages.pop_front();
            self.row_offset = 0;
            self.byte_offset = 0;
        } else {
            self.row_offset = self.row_offset.wrapping_add(1);
        }
    }
}
impl RowBatch {
    /// Python can supply a different projection for each pull. A scalar or a
    /// truncated zip must never leave the cursor inside a successfully shaped row.
    fn check_width(&self, plan: &Projection) -> PyResult<()> {
        let width = self
            .wire
            .as_ref()
            .map_or(self.width, |wire| wire.cols.len());
        match &plan.shape {
            Shape::Scalar { .. } if width != 1 => {
                return Err(PyValueError::new_err(
                    "scalar projection requires one column",
                ));
            },
            Shape::Named { keys, .. } if keys.len() != width => {
                return Err(PyValueError::new_err("column names do not match row width"));
            },
            Shape::Tuple(_) | Shape::Named { .. } | Shape::Scalar { .. } => {},
        }
        if let Some(checks) = &plan.checks {
            let outputs = &checks.get().outputs;
            if !outputs.is_empty() && outputs.len() != width {
                return Err(PyValueError::new_err(
                    "column checks do not match row width",
                ));
            }
        }
        Ok(())
    }
    fn take_unchecked<'py>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.count == 0 {
            return Err(PyStopIteration::new_err(()));
        }
        self.count = self.count.wrapping_sub(1);
        if self.dense_remaining != 0 {
            plan.build(py, self.next_dense())
        } else {
            self.wire
                .as_mut()
                .expect("remaining row belongs to a wire page")
                .project(py, plan)
        }
    }
    fn next_dense(&mut self) -> &mut [Option<Value>] {
        if self.width != 0 && self.offset == self.active.len() {
            self.active = self.pages.next().expect("pages contain complete rows");
            self.offset = 0;
        }
        self.dense_remaining = self.dense_remaining.wrapping_sub(1);
        let start = self.offset;
        self.offset = start.wrapping_add(self.width);
        self.active
            .get_mut(start..self.offset)
            .expect("one complete row")
    }
    fn single_with<'py>(
        &mut self,
        py: Python<'py>,
        required: bool,
        project: impl FnOnce(&mut Self) -> PyResult<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let message = match self.count {
            0 if !required => return Ok(py.None().into_bound(py)),
            0 => "expected exactly one row; received none",
            1 => return project(self),
            _ if required => "expected exactly one row; received at least 2",
            _ => "expected zero or one row; received at least 2",
        };
        Err(PyErr::from_value(
            py.import("gres.errors")?
                .getattr("CardinalityError")?
                .call1((message,))?,
        ))
    }
}
/// Longest stretch of row conversion before the event loop runs other tasks.
const CONVERSION_SLICE: std::time::Duration = std::time::Duration::from_micros(500);
/// Most rows converted between two clock reads within a slice.
const MAX_CLOCK_STRIDE: usize = 256;
#[pymethods]
impl RowBatch {
    const fn __len__(&self) -> usize {
        self.count
    }
    fn take_one<'py>(&mut self, py: Python<'py>, plan: &Projection) -> PyResult<Bound<'py, PyAny>> {
        self.check_width(plan)?;
        if let Some(checks) = &plan.checks {
            let checks = checks.get();
            if checks.outputs.is_empty() {
                self.take_checked::<false>(py, plan, checks)
            } else {
                self.take_checked::<true>(py, plan, checks)
            }
        } else {
            self.take_unchecked(py, plan)
        }
    }
    /// Project a one-use native row on the caller without exposing a temporary Python plan.
    fn project_one<'py>(
        &mut self,
        py: Python<'py>,
        description: &Description,
        factory: Option<Py<PyAny>>,
        scalar: bool,
        json: &Bound<'_, PyAny>,
        temporal_exact: bool,
        required: bool,
        checks: Option<Py<RowChecks>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.single_with(py, required, |batch| {
            let plan = Projection::new(
                py,
                description,
                factory,
                scalar,
                None,
                json,
                temporal_exact,
                checks,
            )?;
            batch.take_one(py, &plan)
        })
    }
    /// Resolve a completed singular fetch before invoking a factory. A SQL NULL row is
    /// still one row; the optional case admits an empty result without calling the factory.
    pub(crate) fn single<'py>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
        required: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.single_with(py, required, |batch| batch.take_one(py, plan))
    }
    /// Append complete rows only. Return control to asyncio between conversion slices of about
    /// [`CONVERSION_SLICE`]; a user factory may run arbitrary code and must not see a half-initialized
    /// container. The number of rows between clock reads doubles from one, so a slow factory is
    /// observed after its first row while cheap rows rarely read the clock; a slice overruns its
    /// budget by at most the time it had already used.
    pub(crate) fn extend(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        result: &Bound<'_, PyList>,
    ) -> PyResult<bool> {
        self.check_width(plan)?;
        if let Some(checks) = &plan.checks {
            let checks = checks.get();
            return if checks.outputs.is_empty() {
                self.extend_checked::<false>(py, plan, checks, result)
            } else {
                self.extend_checked::<true>(py, plan, checks, result)
            };
        }
        let start = std::time::Instant::now();
        let mut stride = 1_usize;
        while self.count != 0 {
            self.extend_stride_unchecked(py, plan, result, stride.min(self.count))?;
            if start.elapsed() >= CONVERSION_SLICE {
                break;
            }
            stride = stride.wrapping_mul(2).min(MAX_CLOCK_STRIDE);
        }
        Ok(self.count != 0)
    }
}

impl RowBatch {
    fn extend_stride_unchecked(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        result: &Bound<'_, PyList>,
        mut remaining: usize,
    ) -> PyResult<()> {
        while remaining != 0 {
            if self.dense_remaining != 0 {
                let take = remaining.min(self.dense_remaining);
                for _ in 0..take {
                    self.count = self.count.wrapping_sub(1);
                    result.append(plan.build(py, self.next_dense())?)?;
                }
                remaining = remaining.wrapping_sub(take);
                continue;
            }
            let wire = self
                .wire
                .as_mut()
                .expect("remaining row belongs to a wire page");
            let cols = &wire.cols;
            match wire
                .pages
                .front_mut()
                .expect("count records every wire row")
            {
                WirePage::Row(row) => {
                    self.count = self.count.wrapping_sub(1);
                    let value = plan.build(py, row);
                    wire.advance(true);
                    result.append(value?)?;
                    remaining = remaining.wrapping_sub(1);
                },
                WirePage::Chunk(chunk) => {
                    let page_len = chunk.rows;
                    let start_row = wire.row_offset;
                    let take = remaining.min(page_len.wrapping_sub(start_row));
                    let outcome = plan.extend_wire_unchecked(
                        py,
                        cols,
                        &chunk.bytes,
                        wire.byte_offset,
                        take,
                        result,
                    );
                    match outcome {
                        Ok(next_byte) => {
                            self.count = self.count.wrapping_sub(take);
                            let next_row = start_row.wrapping_add(take);
                            if next_row == page_len {
                                wire.pages.pop_front();
                                wire.row_offset = 0;
                                wire.byte_offset = 0;
                            } else {
                                wire.row_offset = next_row;
                                wire.byte_offset = next_byte;
                            }
                            remaining = remaining.wrapping_sub(take);
                        },
                        Err((done, next_byte, err)) => {
                            let consumed = done.wrapping_add(1);
                            self.count = self.count.wrapping_sub(consumed);
                            let next_row = start_row.wrapping_add(consumed);
                            if next_row == page_len {
                                wire.pages.pop_front();
                                wire.row_offset = 0;
                                wire.byte_offset = 0;
                            } else {
                                wire.row_offset = next_row;
                                wire.byte_offset = next_byte;
                            }
                            return Err(err);
                        },
                    }
                },
            }
        }
        Ok(())
    }
}

/// Owns a temporary buffer of non-null CPython object pointers, decref'ing on clear or drop.
struct OwnedPtrs {
    ptrs: Vec<*mut ffi::PyObject>,
}

impl OwnedPtrs {
    fn with_capacity(cap: usize) -> Self {
        Self {
            ptrs: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn push(&mut self, ptr: *mut ffi::PyObject) {
        self.ptrs.push(ptr);
    }

    #[inline]
    fn clear(&mut self) {
        for ptr in self.ptrs.drain(..) {
            // SAFETY: every stored pointer is a non-null owned Python reference.
            unsafe {
                ffi::Py_DECREF(ptr);
            }
        }
    }
}

impl Drop for OwnedPtrs {
    fn drop(&mut self) {
        self.clear();
    }
}
enum Shape {
    Tuple(Arc<Signature>),
    Named {
        factory: Option<Py<PyAny>>,
        keys: Vec<Py<PyString>>,
        kwnames: Option<Py<PyTuple>>,
    },
    Scalar {
        signature: Arc<Signature>,
        convert: Option<Py<PyAny>>,
    },
}
/// Column keys, optional spatial conversions, and the selected constructor live for one result set.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Projection {
    shape: Shape,
    decoders: Vec<Option<Py<PyAny>>>,
    temporal_exact: bool,
    checks: Option<Py<RowChecks>>,
}
#[pymethods]
impl Projection {
    // Factories and adapters can close over the consumer that owns this plan.
    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires the GC traversal slot name"
    )]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        match &self.shape {
            Shape::Named {
                factory,
                keys,
                kwnames,
            } => {
                visit.call(factory)?;
                for key in keys {
                    visit.call(key)?;
                }
                visit.call(kwnames)?;
            },
            Shape::Scalar { convert, .. } => {
                visit.call(convert)?;
            },
            Shape::Tuple(_) => {},
        }
        for decoder in self.decoders.iter().flatten() {
            visit.call(decoder)?;
        }
        visit.call(&self.checks)
    }
    /// Build directly from the admitted descriptor. Never export names, OIDs or JSON
    /// column indices to Python just to pass those lists back to the native projector.
    #[new]
    #[pyo3(signature=(description, factory, scalar, decoders, json, temporal_exact, checks=None))]
    fn new(
        py: Python<'_>,
        description: &Description,
        factory: Option<Py<PyAny>>,
        scalar: bool,
        decoders: Option<Vec<Option<Py<PyAny>>>>,
        json: &Bound<'_, PyAny>,
        temporal_exact: bool,
        checks: Option<Py<RowChecks>>,
    ) -> PyResult<Self> {
        let layout = &description.layout;
        let shape = if scalar {
            Shape::Scalar {
                signature: Arc::clone(&description.signature),
                convert: factory,
            }
        } else if factory
            .as_ref()
            .is_some_and(|f| f.bind(py).is(py.get_type::<PyTuple>()))
        {
            Shape::Tuple(Arc::clone(&description.signature))
        } else {
            let keys: Vec<Py<PyString>> = checks
                .as_ref()
                .and_then(|checks| checks.get().keys.as_ref())
                .map_or_else(
                    || {
                        layout
                            .names
                            .iter()
                            .map(|s| PyString::new(py, s).unbind())
                            .collect()
                    },
                    |keys| keys.iter().map(|key| key.clone_ref(py)).collect(),
                );
            let kwnames = if factory.is_some() && !keys.is_empty() {
                Some(PyTuple::new(py, keys.iter().map(|k| k.bind(py)))?.unbind())
            } else {
                None
            };
            Shape::Named {
                factory,
                keys,
                kwnames,
            }
        };
        let mut decoders = decoders.unwrap_or_else(|| {
            let mut decoders = Vec::new();
            for (i, &oid) in layout.oids.iter().enumerate() {
                if Codec::from_oid(oid).is_some_and(Codec::json_document) {
                    decoders.resize_with(i, || None);
                    decoders.push(Some(json.clone().unbind()));
                }
            }
            decoders
        });
        decoders.truncate(
            decoders
                .iter()
                .rposition(Option::is_some)
                .map_or(0, |i| i.wrapping_add(1)),
        );
        Ok(Self {
            shape,
            decoders,
            temporal_exact,
            checks,
        })
    }
}
/// Cell storage produces the driver's ordinary Python value. Adapter invocation and error
/// attribution are shared regardless of where the wire value was stored.
trait ProjectCell {
    fn text(&self) -> Option<&str>;
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>>;
    fn project_cell(self, py: Python<'_>, exact: bool) -> PyResult<Option<Bound<'_, PyAny>>>;
}
impl ProjectCell for Option<Value> {
    fn text(&self) -> Option<&str> {
        match self {
            Some(Value::Text(text)) => Some(text),
            _ => None,
        }
    }
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>> {
        match self {
            Some(Value::Text(s)) => target.text(py, s),
            Some(Value::Bytes(b)) => target.bytes(py, b),
            Some(Value::Decimal(d)) => target.numeric(py, &d.0),
            Some(Value::Int(n)) => target.integer(py, *n),
            Some(Value::UInt(n)) => target.integer(py, i64::try_from(*n).ok()?),
            Some(Value::Bool(b)) => target.boolean(py, *b),
            Some(Value::Float(n)) => target.float(py, *n),
            _ => None,
        }
    }
    fn project_cell(self, py: Python<'_>, exact: bool) -> PyResult<Option<Bound<'_, PyAny>>> {
        self.map(|v| v.project(py, exact)).transpose()
    }
}
impl ProjectCell for (WireCol, Option<&[u8]>) {
    fn text(&self) -> Option<&str> {
        match self {
            (WireCol::Text, Some(bytes)) => std::str::from_utf8(bytes).ok(),
            _ => None,
        }
    }
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>> {
        let bytes = self.1?;
        match self.0 {
            WireCol::Text => target.text(py, self.text()?),
            WireCol::Bytes => target.bytes(py, bytes),
            WireCol::Bool => target.boolean(py, *bytes.first()? != 0),
            WireCol::Int2 => target.integer(py, i16::from_be_bytes(bytes.try_into().ok()?).into()),
            WireCol::Int4 => target.integer(py, i32::from_be_bytes(bytes.try_into().ok()?).into()),
            WireCol::Int8 => target.integer(py, i64::from_be_bytes(bytes.try_into().ok()?)),
            WireCol::U32 => target.integer(py, u32::from_be_bytes(bytes.try_into().ok()?).into()),
            WireCol::U64 => target.integer(
                py,
                i64::try_from(u64::from_be_bytes(bytes.try_into().ok()?)).ok()?,
            ),
            WireCol::Float4 => target.float(py, f32::from_be_bytes(bytes.try_into().ok()?).into()),
            WireCol::Float8 => target.float(py, f64::from_be_bytes(bytes.try_into().ok()?)),
        }
    }
    fn project_cell(self, py: Python<'_>, _exact: bool) -> PyResult<Option<Bound<'_, PyAny>>> {
        let (col, field) = self;
        if field.is_none() {
            return Ok(None);
        }
        let ptr = decode_wire_field_raw(col, field);
        // SAFETY: `decode_wire_field_raw` returns a new owned reference or null with Python error set.
        let bound = unsafe { Bound::from_owned_ptr_or_err(py, ptr) }?;
        Ok(Some(bound))
    }
}
struct Cell<'a, V> {
    plan: &'a Projection,
    index: usize,
    value: V,
}
impl<'py, V: ProjectCell> IntoPyObject<'py> for Cell<'_, V> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let decoder = self.decoder();
        self.plan
            .column_result(py, self.index, self.decode(py, decoder))
    }
}
impl<'a, V: ProjectCell> Cell<'a, V> {
    fn decoder(&self) -> Option<&'a Py<PyAny>> {
        self.plan.decoders.get(self.index).and_then(Option::as_ref)
    }

    fn decode<'py>(
        self,
        py: Python<'py>,
        decoder: Option<&Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(f) = decoder
            && let Some(text) = self.value.text()
            && let Ok(json) = f.bind(py).cast_exact::<JsonDecoder>()
        {
            return json.get().parse(py, text);
        }
        let Some(value) = self.value.project_cell(py, self.plan.temporal_exact)? else {
            return Ok(py.None().into_bound(py));
        };
        match decoder {
            Some(f) => f.bind(py).call1((value,)),
            None => Ok(value),
        }
    }
}
impl Projection {
    /// Preserve the exception raised by a converter; label driver decoding errors at the cell boundary.
    #[inline]
    fn column_result<T>(&self, py: Python<'_>, index: usize, result: PyResult<T>) -> PyResult<T> {
        match result {
            Ok(value) => Ok(value),
            Err(err) => Err(self.label_decoding_error(py, index, err)),
        }
    }

    #[cold]
    #[inline(never)]
    fn label_decoding_error(&self, py: Python<'_>, index: usize, err: PyErr) -> PyErr {
        static DECODING_ERROR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let update = || -> PyResult<()> {
            let cls = DECODING_ERROR.import(py, "gres.errors", "DecodingError")?;
            let exception = err.value(py);
            if exception.is_instance(cls)? {
                exception.setattr("_phase", "decode")?;
                exception.setattr("_column_index", index)?;
                match &self.shape {
                    Shape::Named { keys, .. } => {
                        if let Some(key) = keys.get(index) {
                            exception.setattr("_column_name", key.bind(py))?;
                        }
                    },
                    // Positional rows only need SQL names on this error path.
                    Shape::Tuple(signature) | Shape::Scalar { signature, .. } => {
                        if let Some(name) = signature.layout.names.get(index) {
                            exception.setattr("_column_name", name.as_str())?;
                        }
                    },
                }
            }
            Ok(())
        };
        update().err().unwrap_or(err)
    }

    #[inline]
    fn decode_wire_cell_raw(
        &self,
        py: Python<'_>,
        col: WireCol,
        field: Option<&[u8]>,
        col_idx: usize,
        has_decoders: bool,
    ) -> PyResult<*mut ffi::PyObject> {
        let ptr = decode_wire_field_raw(col, field);
        if ptr.is_null() {
            return Err(self.label_decoding_error(py, col_idx, PyErr::fetch(py)));
        }
        // SAFETY: thread is attached to Python and `Py_None()` returns the singleton pointer.
        let none_ptr = unsafe { ffi::Py_None() };
        if has_decoders
            && !std::ptr::eq(ptr, none_ptr)
            && let Some(decoder) = self.decoders.get(col_idx).and_then(Option::as_ref)
        {
            // SAFETY: `ptr` is a newly owned non-null Python object reference.
            let bound = unsafe { Bound::from_owned_ptr(py, ptr) };
            let decoded = self.column_result(py, col_idx, decoder.bind(py).call1((bound,)))?;
            return Ok(decoded.into_ptr());
        }
        Ok(ptr)
    }

    /// Batch-project `count` rows starting at `byte_offset` from a validated wire chunk into `result`.
    /// Returns the new byte offset on success, or `(rows_already_appended, next_byte_offset, err)` on error.
    fn extend_wire_unchecked(
        &self,
        py: Python<'_>,
        cols: &[WireCol],
        bytes: &[u8],
        mut pos: usize,
        count: usize,
        result: &Bound<'_, PyList>,
    ) -> Result<usize, (usize, usize, PyErr)> {
        let width = cols.len();
        let has_decoders = !self.decoders.is_empty();
        let list_ptr = result.as_ptr();
        match &self.shape {
            Shape::Tuple(_) if !has_decoders => {
                let width_ssize = width as ffi::Py_ssize_t;
                for i in 0..count {
                    // SAFETY: thread is attached to Python.
                    let tuple = unsafe { ffi::PyTuple_New(width_ssize) };
                    if tuple.is_null() {
                        // SAFETY: `width` fields remain for row `i`.
                        unsafe {
                            skip_wire_fields(bytes, &mut pos, width);
                        }
                        return Err((i, pos, PyErr::fetch(py)));
                    }
                    for (col_idx, &col) in cols.iter().enumerate() {
                        // SAFETY: `bytes` is a validated `WireChunk` and `pos` is at `(i, col_idx)`.
                        let field = unsafe { next_wire_field(bytes, &mut pos) };
                        let item = decode_wire_field_raw(col, field);
                        if item.is_null() {
                            // SAFETY: `PyTuple_New` zero-initializes slots; `Py_DECREF` cleans up filled ones.
                            unsafe {
                                ffi::Py_DECREF(tuple);
                                skip_wire_fields(
                                    bytes,
                                    &mut pos,
                                    width.wrapping_sub(col_idx.wrapping_add(1)),
                                );
                            }
                            return Err((
                                i,
                                pos,
                                self.label_decoding_error(py, col_idx, PyErr::fetch(py)),
                            ));
                        }
                        // SAFETY: `tuple` is freshly allocated and exclusively owned; `col_idx < width`.
                        unsafe {
                            let status =
                                ffi::PyTuple_SetItem(tuple, col_idx as ffi::Py_ssize_t, item);
                            debug_assert_eq!(status, 0);
                        }
                    }
                    // SAFETY: `list_ptr` is a live `PyList` and `tuple` is a valid owned `PyTuple`.
                    let rc = unsafe { ffi::PyList_Append(list_ptr, tuple) };
                    // SAFETY: `PyList_Append` increments refcount; release our local reference.
                    unsafe {
                        ffi::Py_DECREF(tuple);
                    }
                    if rc != 0 {
                        return Err((i, pos, PyErr::fetch(py)));
                    }
                }
                Ok(pos)
            },
            Shape::Tuple(_) => {
                let width_ssize = width as ffi::Py_ssize_t;
                let mut buf = OwnedPtrs::with_capacity(width);
                for i in 0..count {
                    // Run adapters before allocating the tuple.
                    for (col_idx, &col) in cols.iter().enumerate() {
                        // SAFETY: `bytes` is a validated `WireChunk` and `pos` is at `(i, col_idx)`.
                        let field = unsafe { next_wire_field(bytes, &mut pos) };
                        let item = match self.decode_wire_cell_raw(py, col, field, col_idx, true) {
                            Ok(item) => item,
                            Err(err) => {
                                // SAFETY: remaining fields of row `i` are valid.
                                unsafe {
                                    skip_wire_fields(
                                        bytes,
                                        &mut pos,
                                        width.wrapping_sub(col_idx.wrapping_add(1)),
                                    );
                                }
                                return Err((i, pos, err));
                            },
                        };
                        buf.push(item);
                    }
                    // SAFETY: thread is attached to Python.
                    let tuple = unsafe { ffi::PyTuple_New(width_ssize) };
                    if tuple.is_null() {
                        return Err((i, pos, PyErr::fetch(py)));
                    }
                    for (col_idx, item) in buf.ptrs.drain(..).enumerate() {
                        // SAFETY: `tuple` is freshly allocated; `PyTuple_SetItem` steals `item`.
                        unsafe {
                            let status =
                                ffi::PyTuple_SetItem(tuple, col_idx as ffi::Py_ssize_t, item);
                            debug_assert_eq!(status, 0);
                        }
                    }
                    // SAFETY: `list_ptr` is a live `PyList` and `tuple` is a valid owned `PyTuple`.
                    let rc = unsafe { ffi::PyList_Append(list_ptr, tuple) };
                    // SAFETY: release our local reference.
                    unsafe {
                        ffi::Py_DECREF(tuple);
                    }
                    if rc != 0 {
                        return Err((i, pos, PyErr::fetch(py)));
                    }
                }
                Ok(pos)
            },
            Shape::Named {
                factory,
                keys,
                kwnames,
            } => {
                if keys.len() != width {
                    return Err((
                        0,
                        pos,
                        PyValueError::new_err("column names do not match row width"),
                    ));
                }
                let mut buf = OwnedPtrs::with_capacity(width);
                if let Some(f) = factory {
                    let f_ptr = f.as_ptr();
                    let kw_ptr = kwnames.as_ref().map_or(std::ptr::null_mut(), Py::as_ptr);
                    for i in 0..count {
                        for (col_idx, &col) in cols.iter().enumerate() {
                            // SAFETY: `bytes` is a validated `WireChunk` and `pos` is at `(i, col_idx)`.
                            let field = unsafe { next_wire_field(bytes, &mut pos) };
                            let item = match self.decode_wire_cell_raw(
                                py,
                                col,
                                field,
                                col_idx,
                                has_decoders,
                            ) {
                                Ok(item) => item,
                                Err(err) => {
                                    // SAFETY: remaining fields of row `i` are valid.
                                    unsafe {
                                        skip_wire_fields(
                                            bytes,
                                            &mut pos,
                                            width.wrapping_sub(col_idx.wrapping_add(1)),
                                        );
                                    }
                                    return Err((i, pos, err));
                                },
                            };
                            buf.push(item);
                        }
                        // SAFETY: `f_ptr` is a live Python callable, `buf.ptrs` holds `width` live
                        // owned references matching `kw_ptr` (or null when `width == 0`).
                        let obj = unsafe {
                            ffi::PyObject_Vectorcall(f_ptr, buf.ptrs.as_ptr(), 0, kw_ptr)
                        };
                        buf.clear();
                        if obj.is_null() {
                            return Err((i, pos, PyErr::fetch(py)));
                        }
                        // SAFETY: `list_ptr` is a live `PyList` and `obj` is a live owned object.
                        let rc = unsafe { ffi::PyList_Append(list_ptr, obj) };
                        // SAFETY: release our local reference.
                        unsafe {
                            ffi::Py_DECREF(obj);
                        }
                        if rc != 0 {
                            return Err((i, pos, PyErr::fetch(py)));
                        }
                    }
                } else {
                    let borrowed_keys: Vec<Borrowed<'_, '_, PyAny>> = keys
                        .iter()
                        .map(|k| pyo3::BoundObject::into_any(k.bind_borrowed(py)))
                        .collect();
                    let mut borrowed_vals: Vec<Borrowed<'_, '_, PyAny>> = Vec::with_capacity(width);
                    for i in 0..count {
                        for (col_idx, &col) in cols.iter().enumerate() {
                            // SAFETY: `bytes` is a validated `WireChunk` and `pos` is at `(i, col_idx)`.
                            let field = unsafe { next_wire_field(bytes, &mut pos) };
                            let item = match self.decode_wire_cell_raw(
                                py,
                                col,
                                field,
                                col_idx,
                                has_decoders,
                            ) {
                                Ok(item) => item,
                                Err(err) => {
                                    // SAFETY: remaining fields of row `i` are valid.
                                    unsafe {
                                        skip_wire_fields(
                                            bytes,
                                            &mut pos,
                                            width.wrapping_sub(col_idx.wrapping_add(1)),
                                        );
                                    }
                                    return Err((i, pos, err));
                                },
                            };
                            buf.push(item);
                        }
                        borrowed_vals.clear();
                        for &ptr in &buf.ptrs {
                            // SAFETY: `ptr` is non-null and kept alive by `buf` until after `from_borrowed_items`.
                            borrowed_vals.push(unsafe { Borrowed::from_ptr(py, ptr) });
                        }
                        let dict = PyDict::from_borrowed_items(py, &borrowed_keys, &borrowed_vals)
                            .map_err(|err| (i, pos, err))?;
                        borrowed_vals.clear();
                        buf.clear();
                        result.append(dict).map_err(|err| (i, pos, err))?;
                    }
                }
                Ok(pos)
            },
            Shape::Scalar { convert, .. } => {
                let Some(&col) = cols.first() else {
                    return Err((0, pos, PyValueError::new_err("empty scalar row")));
                };
                for i in 0..count {
                    // SAFETY: `bytes` is a validated `WireChunk` and `pos` is at `(i, 0)`.
                    let field = unsafe { next_wire_field(bytes, &mut pos) };
                    let item = self
                        .decode_wire_cell_raw(py, col, field, 0, has_decoders)
                        .map_err(|err| (i, pos, err))?;
                    if let Some(f) = convert {
                        // SAFETY: `item` is a newly owned non-null Python object reference.
                        let bound = unsafe { Bound::from_owned_ptr(py, item) };
                        let converted = self
                            .column_result(py, 0, f.bind(py).call1((bound,)))
                            .map_err(|err| (i, pos, err))?;
                        result.append(converted).map_err(|err| (i, pos, err))?;
                    } else {
                        // SAFETY: `list_ptr` is a live `PyList` and `item` is a live owned object.
                        let rc = unsafe { ffi::PyList_Append(list_ptr, item) };
                        // SAFETY: release our local reference.
                        unsafe {
                            ffi::Py_DECREF(item);
                        }
                        if rc != 0 {
                            return Err((i, pos, PyErr::fetch(py)));
                        }
                    }
                }
                Ok(pos)
            },
        }
    }
    fn build<'py>(
        &self,
        py: Python<'py>,
        row: &mut [Option<Value>],
    ) -> PyResult<Bound<'py, PyAny>> {
        let cells = row
            .iter_mut()
            .map(Option::take)
            .enumerate()
            .map(|(index, value)| Cell {
                plan: self,
                index,
                value,
            });
        self.shape_row::<false, _>(py, cells)
    }
    fn shape_row<'py, const CONVERT: bool, T>(
        &self,
        py: Python<'py>,
        mut cells: impl ExactSizeIterator<Item = T>,
    ) -> PyResult<Bound<'py, PyAny>>
    where
        T: IntoPyObject<'py, Target = PyAny, Output = Bound<'py, PyAny>, Error = PyErr>,
    {
        match &self.shape {
            Shape::Tuple(_) if CONVERT || !self.decoders.is_empty() => {
                // Run adapters before allocating the tuple, not while its item slots are being initialized.
                let values = cells
                    .map(|v| v.into_pyobject(py))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyTuple::new(py, values)?.into_any())
            },
            Shape::Tuple(_) => Ok(PyTuple::new(py, cells)?.into_any()),
            Shape::Named {
                factory,
                keys,
                kwnames,
            } => {
                if keys.len() != cells.len() {
                    return Err(PyValueError::new_err("column names do not match row width"));
                }
                if let Some(f) = factory {
                    let mut buf = OwnedPtrs::with_capacity(keys.len());
                    for cell in cells {
                        buf.push(cell.into_pyobject(py)?.into_ptr());
                    }
                    let kw_ptr = kwnames.as_ref().map_or(std::ptr::null_mut(), Py::as_ptr);
                    // SAFETY: `f` is a live Python callable; `buf.ptrs` holds `keys.len()` live
                    // owned references matching `kw_ptr` (or null when `keys` is empty).
                    let obj = unsafe {
                        ffi::PyObject_Vectorcall(f.as_ptr(), buf.ptrs.as_ptr(), 0, kw_ptr)
                    };
                    buf.clear();
                    // SAFETY: `PyObject_Vectorcall` returns a new reference or sets an exception.
                    unsafe { Bound::from_owned_ptr_or_err(py, obj) }
                } else {
                    let values = cells
                        .map(|cell| cell.into_pyobject(py))
                        .collect::<PyResult<Vec<_>>>()?;
                    let borrowed_keys: Vec<Borrowed<'_, 'py, PyAny>> = keys
                        .iter()
                        .map(|k| pyo3::BoundObject::into_any(k.bind_borrowed(py)))
                        .collect();
                    let borrowed_vals: Vec<Borrowed<'_, 'py, PyAny>> =
                        values.iter().map(Bound::as_borrowed).collect();
                    let dict = PyDict::from_borrowed_items(py, &borrowed_keys, &borrowed_vals)?;
                    Ok(dict.into_any())
                }
            },
            Shape::Scalar { convert, .. } => {
                let cell = cells
                    .next()
                    .ok_or_else(|| PyValueError::new_err("empty scalar row"))?
                    .into_pyobject(py)?;
                if let Some(f) = convert {
                    self.column_result(py, 0, f.bind(py).call1((cell,)))
                } else {
                    Ok(cell)
                }
            },
        }
    }
}

/// A row with dynamic outputs passes a rule only to the cells that need one.
struct CheckedCell<'a, V>(Cell<'a, V>, Option<&'a checks::Column>);

impl<'py, V: ProjectCell> IntoPyObject<'py> for CheckedCell<'_, V> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let Self(cell, check) = self;
        let Some(check) = check else {
            return cell.into_pyobject(py);
        };
        let (plan, index) = (cell.plan, cell.index);
        let decoder = cell.decoder();
        if decoder.is_none()
            && let Some(target) = check.direct()
            && let Some(result) = cell.value.direct(py, target)
        {
            return plan.column_result(py, index, result);
        }
        let result = cell
            .decode(py, decoder)
            .and_then(|value| check.apply(value));
        plan.column_result(py, index, result)
    }
}

impl RowBatch {
    fn take_checked<'py, const OUTPUT: bool>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
        checks: &RowChecks,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.count == 0 {
            return Err(PyStopIteration::new_err(()));
        }
        self.count = self.count.wrapping_sub(1);
        if self.dense_remaining != 0 {
            return plan.build_checked::<OUTPUT>(py, self.next_dense(), checks);
        }
        let wire = self
            .wire
            .as_mut()
            .expect("remaining row belongs to a wire page");
        let cols = &wire.cols;
        let (value, last) = match wire
            .pages
            .front_mut()
            .expect("count records every wire row")
        {
            WirePage::Row(row) => (plan.build_checked::<OUTPUT>(py, row, checks), true),
            WirePage::Chunk(chunk) => {
                let row_idx = wire.row_offset;
                let row_start = wire.byte_offset;
                if row_idx == 0 {
                    wire.required_nulls = checks
                        .required
                        .iter()
                        .any(|(i, _)| *i < cols.len() && chunk.has_nulls(*i));
                }
                let value = if wire.required_nulls {
                    plan.require_values(py, checks, |i| {
                        // SAFETY: `chunk.bytes` is validated and `row_start` is a row start.
                        i < cols.len() && unsafe { wire_row_is_null(&chunk.bytes, row_start, i) }
                    })
                } else {
                    Ok(())
                };
                let mut pos = row_start;
                let res = match value {
                    Ok(()) => {
                        plan.build_wire::<OUTPUT>(py, cols, &chunk.bytes, &mut pos, &checks.outputs)
                    },
                    Err(err) => {
                        // SAFETY: advance past this row so subsequent calls see the next row.
                        unsafe {
                            skip_wire_fields(&chunk.bytes, &mut pos, cols.len());
                        }
                        Err(err)
                    },
                };
                wire.byte_offset = pos;
                (res, row_idx.wrapping_add(1) == chunk.rows)
            },
        };
        wire.advance(last);
        value
    }

    fn extend_checked<const OUTPUT: bool>(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        checks: &RowChecks,
        result: &Bound<'_, PyList>,
    ) -> PyResult<bool> {
        let start = std::time::Instant::now();
        let mut stride = 1_usize;
        while self.count != 0 {
            if OUTPUT {
                for _ in 0..stride.min(self.count) {
                    result.append(self.take_checked::<OUTPUT>(py, plan, checks)?)?;
                }
            } else {
                self.extend_stride_checked_no_output(
                    py,
                    plan,
                    checks,
                    result,
                    stride.min(self.count),
                )?;
            }
            if start.elapsed() >= CONVERSION_SLICE {
                break;
            }
            stride = stride.wrapping_mul(2).min(MAX_CLOCK_STRIDE);
        }
        Ok(self.count != 0)
    }

    fn extend_stride_checked_no_output(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        checks: &RowChecks,
        result: &Bound<'_, PyList>,
        mut remaining: usize,
    ) -> PyResult<()> {
        while remaining != 0 {
            if self.dense_remaining != 0 {
                let take = remaining.min(self.dense_remaining);
                for _ in 0..take {
                    self.count = self.count.wrapping_sub(1);
                    result.append(plan.build_checked::<false>(py, self.next_dense(), checks)?)?;
                }
                remaining = remaining.wrapping_sub(take);
                continue;
            }
            let wire = self
                .wire
                .as_mut()
                .expect("remaining row belongs to a wire page");
            let cols_len = wire.cols.len();
            let use_fast_page = match wire
                .pages
                .front_mut()
                .expect("count records every wire row")
            {
                WirePage::Row(_) => false,
                WirePage::Chunk(chunk) => {
                    if wire.row_offset == 0 {
                        wire.required_nulls = checks
                            .required
                            .iter()
                            .any(|(i, _)| *i < cols_len && chunk.has_nulls(*i));
                    }
                    !wire.required_nulls
                },
            };
            if use_fast_page {
                let cols = &wire.cols;
                let WirePage::Chunk(chunk) = wire
                    .pages
                    .front_mut()
                    .expect("count records every wire row")
                else {
                    unreachable!();
                };
                let page_len = chunk.rows;
                let start_row = wire.row_offset;
                let take = remaining.min(page_len.wrapping_sub(start_row));
                match plan.extend_wire_unchecked(
                    py,
                    cols,
                    &chunk.bytes,
                    wire.byte_offset,
                    take,
                    result,
                ) {
                    Ok(next_byte) => {
                        self.count = self.count.wrapping_sub(take);
                        let next_row = start_row.wrapping_add(take);
                        if next_row == page_len {
                            wire.pages.pop_front();
                            wire.row_offset = 0;
                            wire.byte_offset = 0;
                        } else {
                            wire.row_offset = next_row;
                            wire.byte_offset = next_byte;
                        }
                        remaining = remaining.wrapping_sub(take);
                    },
                    Err((done, next_byte, err)) => {
                        let consumed = done.wrapping_add(1);
                        self.count = self.count.wrapping_sub(consumed);
                        let next_row = start_row.wrapping_add(consumed);
                        if next_row == page_len {
                            wire.pages.pop_front();
                            wire.row_offset = 0;
                            wire.byte_offset = 0;
                        } else {
                            wire.row_offset = next_row;
                            wire.byte_offset = next_byte;
                        }
                        return Err(err);
                    },
                }
            } else {
                result.append(self.take_checked::<false>(py, plan, checks)?)?;
                remaining = remaining.wrapping_sub(1);
            }
        }
        Ok(())
    }
}

impl Projection {
    fn require_values(
        &self,
        py: Python<'_>,
        checks: &RowChecks,
        is_null: impl Fn(usize) -> bool,
    ) -> PyResult<()> {
        if let Some((index, label)) = checks.required.iter().find(|(index, _)| is_null(*index)) {
            return self.column_result(py, *index, Err(checks::null_field(py, label)));
        }
        Ok(())
    }

    fn build_checked<'py, const OUTPUT: bool>(
        &self,
        py: Python<'py>,
        row: &mut [Option<Value>],
        checks: &RowChecks,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.require_values(py, checks, |i| row.get(i).is_some_and(Option::is_none))?;
        if !OUTPUT {
            return self.build(py, row);
        }
        self.shape_row::<OUTPUT, _>(
            py,
            row.iter_mut()
                .zip(&checks.outputs)
                .enumerate()
                .map(|(index, (value, check))| {
                    CheckedCell(
                        Cell {
                            plan: self,
                            index,
                            value: value.take(),
                        },
                        check.as_ref(),
                    )
                }),
        )
    }

    fn build_wire<'py, const OUTPUT: bool>(
        &self,
        py: Python<'py>,
        cols: &[WireCol],
        bytes: &[u8],
        pos: &mut usize,
        outputs: &[Option<checks::Column>],
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut cur = *pos;
        let res = if OUTPUT {
            self.shape_row::<OUTPUT, _>(
                py,
                cols.iter()
                    .zip(outputs)
                    .enumerate()
                    .map(|(index, (&col, check))| {
                        // SAFETY: `bytes` is a validated `WireChunk` and `cur` is at `index`.
                        let field = unsafe { next_wire_field(bytes, &mut cur) };
                        CheckedCell(
                            Cell {
                                plan: self,
                                index,
                                value: (col, field),
                            },
                            check.as_ref(),
                        )
                    }),
            )
        } else {
            self.shape_row::<OUTPUT, _>(
                py,
                cols.iter().enumerate().map(|(index, &col)| {
                    // SAFETY: `bytes` is a validated `WireChunk` and `cur` is at `index`.
                    let field = unsafe { next_wire_field(bytes, &mut cur) };
                    Cell {
                        plan: self,
                        index,
                        value: (col, field),
                    }
                }),
            )
        };
        if res.is_err() {
            // Ensure `pos` always lands at the start of the next row even if an iterator short-circuits.
            let mut end = *pos;
            // SAFETY: `cols.len()` valid fields start at `*pos`.
            unsafe {
                skip_wire_fields(bytes, &mut end, cols.len());
            }
            *pos = end;
        } else {
            *pos = cur;
        }
        res
    }
}
