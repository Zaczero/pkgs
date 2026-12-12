use std::ffi::CStr;

use numpy::PyArrayDescrMethods as _;
use pyo3::buffer::{Element, ElementType, PyUntypedBuffer};

use super::*;
use crate::boundary::coordinates::checked_vector_len;
use crate::boundary::input::{complex_not_supported, reject_complex_array};

/// The formats captured in bulk at the float-column boundary.
pub(crate) struct FloatBuffer {
    storage: FloatStorage,
    count: usize,
}

enum FloatStorage {
    F64(PyBuffer<f64>),
    F32(PyBuffer<Float32Bytes>),
}

/// An f32 bit pattern in the exporter's byte order. PyO3's built-in f32
/// buffer accepts only host byte order; decoding here also admits swapped f32.
#[repr(transparent)]
#[derive(Clone, Copy)]
struct Float32Bytes([u8; 4]);

// SAFETY: Float32Bytes has the size of a 32-bit float, alignment 1, and all
// bit patterns (including any swapped float) are valid values of this type.
unsafe impl Element for Float32Bytes {
    fn is_compatible_format(format: &CStr) -> bool {
        ElementType::from_format(format) == (ElementType::Float { bytes: 4 })
    }
}

/// Acquire once, distinguishing an unsupported type from a failing exporter.
fn get_real_buffer(value: &Bound<'_, PyAny>, name: &str) -> PyResult<Option<PyUntypedBuffer>> {
    let buffer = buffer_endian::get_untyped_buffer(value)?;
    if let Some(buffer) = &buffer {
        let format = buffer.format().to_bytes();
        let format = match format {
            [b'@' | b'=' | b'<' | b'>' | b'!', inner @ ..] => inner,
            _ => format,
        };
        if matches!(format, b"Zf" | b"Zd" | b"Zg") {
            return Err(complex_not_supported(name));
        }
    }
    Ok(buffer)
}

impl FloatBuffer {
    /// Complex dtype and buffer format are rejected before any scalar casts;
    /// real dtypes without a bulk lane still use the numeric item protocol.
    pub(crate) fn get(
        value: &Bound<'_, PyAny>,
        name: &str,
        kind: FloatInput,
    ) -> PyResult<Option<Self>> {
        reject_masked_array(value)?;
        let array = value.cast::<PyUntypedArray>().ok();
        if let Some(array) = array {
            let dtype = array.dtype();
            // Some NumPy dtypes do not even export a PEP 3118 view. Diagnose
            // complex before asking for a buffer and let other NumPy types
            // outside the f32/f64 lanes use their ordinary scalar conversion.
            if dtype.kind() == b'c' {
                return Err(complex_not_supported(name));
            }
            if matches!(kind, FloatInput::Coordinate) {
                reject_coordinate_buffer_rank(array.ndim(), name)?;
            }
            if dtype.kind() != b'f' || !matches!(dtype.itemsize(), 4 | 8) {
                return Ok(None);
            }
        }
        if let Some(buffer) = get_real_buffer(value, name)? {
            let typed = match buffer.item_size() {
                8 => buffer.into_typed::<f64>().ok().map(FloatStorage::F64),
                4 => buffer
                    .into_typed::<Float32Bytes>()
                    .ok()
                    .map(FloatStorage::F32),
                _ => None,
            };
            if let Some(storage) = typed {
                let (dimensions, count) = match &storage {
                    FloatStorage::F64(buffer) => (buffer.dimensions(), buffer_item_count(buffer)?),
                    FloatStorage::F32(buffer) => (buffer.dimensions(), buffer_item_count(buffer)?),
                };
                if matches!(kind, FloatInput::Coordinate) {
                    reject_coordinate_buffer_rank(dimensions, name)?;
                }
                return Ok(Some(Self { storage, count }));
            }
        }
        Ok(None)
    }

    pub(crate) fn dimensions(&self) -> usize {
        self.shape().len()
    }

    pub(super) fn shape(&self) -> &[usize] {
        match &self.storage {
            FloatStorage::F64(buffer) => buffer.shape(),
            FloatStorage::F32(buffer) => buffer.shape(),
        }
    }

    pub(crate) const fn len(&self) -> usize {
        self.count
    }

    /// Capture while holding the export, whose producer must stay quiescent.
    pub(crate) fn copy_column(&self, py: Python<'_>) -> PyResult<Vec<f64>> {
        match &self.storage {
            FloatStorage::F64(buffer) => {
                coordinate_column_values_from_buffer(py, buffer, self.count)
            },
            FloatStorage::F32(buffer) => widen_float32_column(py, buffer, self.count),
        }
    }
}

fn widen_float32_column(
    py: Python<'_>,
    buffer: &PyBuffer<Float32Bytes>,
    count: usize,
) -> PyResult<Vec<f64>> {
    fn snapshot<const SWAP: bool>(
        py: Python<'_>,
        buffer: &PyBuffer<Float32Bytes>,
        count: usize,
    ) -> PyResult<Vec<f64>> {
        let widen = |Float32Bytes(bytes)| {
            let bits = u32::from_ne_bytes(bytes);
            f64::from(f32::from_bits(if SWAP { bits.swap_bytes() } else { bits }))
        };
        if buffer_endian::exporter_supports_direct_capture(py, buffer)
            && buffer.suboffsets().is_none()
        {
            if let Some(pointer) = buffer.as_slice_ptr() {
                // SAFETY: the admitted contiguous export has count compatible
                // elements and stays pinned and quiescent throughout this copy.
                let source = unsafe { pointer.as_ref() };
                return Ok(source.iter().copied().map(widen).collect());
            }
            if let [stride] = buffer.strides() {
                let source = buffer.buf_ptr().cast::<u8>();
                let mut values = vec![0.0; count];
                for (i, dst) in values.iter_mut().enumerate() {
                    let offset = (i as isize).wrapping_mul(*stride);
                    // SAFETY: len() checked the entire stride span, the
                    // producer stays quiescent, and there is no indirection.
                    // Each item consists of four bytes with no alignment requirement.
                    let item = unsafe { source.offset(offset).cast::<Float32Bytes>().read() };
                    *dst = widen(item);
                }
                return Ok(values);
            }
        }
        // CPython follows indirect/ND views and captures mutable free-threaded
        // exporters just as for f64. Bytes stay in exporter order until widen.
        Ok(buffer.to_vec(py)?.into_iter().map(widen).collect())
    }

    if count == 0 {
        return Ok(Vec::new());
    }
    checked_vector_len::<f64>(count, "coordinate column")?;
    if buffer_endian::buffer_format_is_native_endian(buffer.format()) {
        snapshot::<false>(py, buffer, count)
    } else {
        snapshot::<true>(py, buffer, count)
    }
}

/// Capture a coordinate column in owned native-endian storage. Contiguous and
/// simple strided buffers fill the column directly; general inputs use
/// [`float_values`]. The producer must remain quiescent until capture
/// returns; retaining a `PyBuffer` pins its allocation but does not synchronize
/// native writers.
pub(crate) fn coordinate_column_values(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    name: &str,
) -> PyResult<Vec<f64>> {
    float_values(py, value, name, FloatInput::Coordinate)
}

/// Copy an already-admitted `f64` buffer into its final native-endian column.
/// Keeping the admission object across the caller's length checks avoids a
/// second `PyBuffer::get` and preserves the same contiguous/strided safety
/// paths as [`coordinate_column_values`]. `item_count` must come from
/// [`buffer_item_count`] for this buffer.
fn coordinate_column_values_from_buffer(
    py: Python<'_>,
    buffer: &PyBuffer<f64>,
    item_count: usize,
) -> PyResult<Vec<f64>> {
    let values = if buffer.is_c_contiguous() {
        buffer_to_column_f64(py, buffer, item_count)?
    } else {
        // Strided 1-D (or flattened multi-D): fill the column via a strided walk.
        strided_buffer_to_column_f64(py, buffer, item_count)?
    };
    #[cfg(test)]
    crate::test_support::import_transfer(|counts| {
        counts.coordinate_columns = counts
            .coordinate_columns
            .saturating_add(values.len().saturating_mul(std::mem::size_of::<f64>()));
    });
    Ok(values)
}

/// Capture a non-contiguous buffer in an owned column.
///
/// Each element is read through [`pyo3::buffer::ReadOnlyCell`] — never as a
/// plain `&f64` / `&[f64]` over buffer memory. `ReadOnlyCell::get` is a
/// non-atomic load, and the fallback copy is an ordinary copy rather than a
/// synchronization protocol: the producer must stay quiescent until this
/// capture returns. Afterward only the owned column is retained.
fn strided_buffer_to_column_f64(
    py: Python<'_>,
    buffer: &PyBuffer<f64>,
    len: usize,
) -> PyResult<Vec<f64>> {
    use pyo3::buffer::ReadOnlyCell;

    // The strided fast path below reads through a raw pointer. When the
    // exporter does not support direct capture, take the ordinary contiguous
    // copy the suboffset case already falls back to. Neither choice
    // synchronizes a native writer; the producer remains quiescent for both.
    if !buffer_endian::exporter_supports_direct_capture(py, buffer) {
        return buffer_to_vec_f64(py, buffer, len);
    }

    // Indirect (PIL-style) buffers store pointers in the strided slots;
    // `suboffsets[n] >= 0` requires a pointer dereference before adding the
    // suboffset. The flat `buf_ptr + i*stride` arithmetic would read the
    // pointer-table bytes as f64 coordinates. Route through PyO3's safe
    // contiguous copy which honors suboffsets via `PyBuffer_GetPointer`.
    if buffer.suboffsets().is_some() {
        return buffer_to_vec_f64(py, buffer, len);
    }
    // General strides and byte order use PyO3's contiguous copy. A simple
    // native-endian column can fill its destination directly.
    if buffer.dimensions() == 1 && buffer_endian::buffer_format_is_native_endian(buffer.format()) {
        let stride = *buffer
            .strides()
            .first()
            .expect("one-dimensional buffers have one stride");
        let item = isize::try_from(std::mem::size_of::<f64>()).expect("f64 item size fits isize");
        if stride.checked_rem(item) == Some(0) {
            check_1d_byte_stride_span(len, stride)?;
            let step = stride.checked_div(item).expect("f64 item size is nonzero");
            let mut values = vec![0.0; len];
            // ReadOnlyCell is transparent over T; treating each strided slot as
            // a cell matches PyBuffer::as_slice for the contiguous case.
            let base = buffer.buf_ptr().cast::<ReadOnlyCell<f64>>();
            for (i, value) in values.iter_mut().enumerate() {
                // The admitted final byte offset bounds every element offset.
                let index = i as isize;
                let offset = index.wrapping_mul(step);
                // SAFETY: PyBuffer is held; length and stride were validated;
                // no suboffsets are present, so each step addresses an element
                // in the declared range for CPython and NumPy exporters.
                *value = unsafe { (*base.offset(offset)).get() };
            }
            return Ok(values);
        }
    }
    buffer_to_vec_f64(py, buffer, len)
}

fn check_1d_byte_stride_span(len: usize, stride: isize) -> PyResult<()> {
    let Some(last_index) = len.checked_sub(1) else {
        return Ok(());
    };
    let index = isize::try_from(last_index)
        .map_err(|_| pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows"))?;
    index.checked_mul(stride).ok_or_else(|| {
        pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows")
    })?;
    Ok(())
}

/// Copy a `f64` buffer through PyO3's layout-aware path, then de-interleave it.
fn coordseq_from_copied_nd_buffer(
    py: Python<'_>,
    buffer: &PyBuffer<f64>,
    item_count: usize,
    point_count: usize,
    d: usize,
    shape: CoordSeqShape,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
) -> PyResult<CoordSeqBuffer> {
    let flat = buffer_to_vec_f64(py, buffer, item_count)?;
    #[cfg(test)]
    crate::test_support::import_transfer(|counts| {
        counts.coordinate_staging = counts
            .coordinate_staging
            .saturating_add(flat.len().saturating_mul(std::mem::size_of::<f64>()));
    });
    let mut xs = Vec::with_capacity(point_count);
    let mut ys = Vec::with_capacity(point_count);
    let mut zs_col = (d >= 3).then(|| Vec::with_capacity(point_count));
    let mut ms_col = (d >= 4).then(|| Vec::with_capacity(point_count));
    // `buffer_item_count` admitted the shape product, and this copy preserves
    // its exact item count, so `chunks_exact` covers every coordinate.
    for row in flat.chunks_exact(d) {
        let mut ordinates = row.iter().copied();
        xs.push(
            ordinates
                .next()
                .expect("coordinate rows have at least two axes"),
        );
        ys.push(ordinates.next().expect("N×D rows have at least two axes"));
        if let Some(zs) = zs_col.as_mut() {
            zs.push(ordinates.next().expect("three-axis rows carry Z"));
        }
        if let Some(ms) = ms_col.as_mut() {
            ms.push(ordinates.next().expect("four-axis rows carry M"));
        }
    }
    #[cfg(test)]
    crate::test_support::import_transfer(|counts| {
        counts.coordinate_columns = counts
            .coordinate_columns
            .saturating_add(flat.len().saturating_mul(std::mem::size_of::<f64>()));
    });
    let mut zs = zs_col;
    let mut ms = ms_col;
    if let Some(z_col) = z {
        zs = Some(float_values_exact(
            z_col.py(),
            z_col,
            "z",
            FloatInput::Coordinate,
            point_count,
            |got| {
                InvalidGeometryError::new_err(format!(
                    "z must have the same length as x/y coordinates (got length {got})"
                ))
            },
        )?);
    }
    if let Some(m_col) = m {
        ms = Some(float_values_exact(
            m_col.py(),
            m_col,
            "m",
            FloatInput::Coordinate,
            point_count,
            |got| {
                InvalidGeometryError::new_err(format!(
                    "m must have the same length as x/y coordinates (got length {got})"
                ))
            },
        )?);
    }
    Ok(CoordSeqBuffer {
        coordinates: CoordSeq::try_from_vecs(xs, ys, zs, ms)?,
        shape,
    })
}

/// Capture a typed coordinate buffer into SoA columns, retaining the regular
/// dimensions above its final ordinate axis for Rust-side row slicing.
///
/// `z`/`m` optional columns override inline ordinates and cannot combine with
/// D>2 buffers (same rule as [`crate::py::support::extract::extract_points`]).
pub(crate) fn try_coordseq_from_nd_buffer(
    value: &Bound<'_, PyAny>,
    z: Option<&Bound<'_, PyAny>>,
    m: Option<&Bound<'_, PyAny>>,
    mode: CoordSeqBufferMode,
) -> PyResult<Option<CoordSeqBuffer>> {
    reject_masked_array(value)?;
    reject_complex_array(value, "coordinates")?;
    if matches!(mode, CoordSeqBufferMode::GeometryArray(_))
        && value.cast_exact::<PyUntypedArray>().is_err()
    {
        return Ok(None);
    }
    let Some(buffer) = get_real_buffer(value, "coordinates")? else {
        return Ok(None);
    };
    let Ok(buffer) = buffer.into_typed::<f64>() else {
        return Ok(None);
    };
    let item_count = buffer_item_count(&buffer)?;
    let dimensions = buffer.dimensions();
    if !mode.accepts_rank(dimensions) {
        return Ok(None);
    }
    let Some((&ordinate_count, leading_shape)) = buffer.shape().split_last() else {
        return Ok(None);
    };
    if !(2..=4).contains(&ordinate_count) {
        return Ok(None);
    }
    let Some(shape) = CoordSeqShape::from_slice(leading_shape) else {
        return Ok(None);
    };
    let point_count = leading_shape
        .iter()
        .try_fold(1_usize, |total, &length| total.checked_mul(length))
        .ok_or(crate::error::ResourceError::SizeOverflow)
        .map_err(crate::error::Error::from)?;
    if dimensions > 2 && (z.is_some() || m.is_some()) {
        return Ok(None);
    }
    if ordinate_count > 2 && (z.is_some() || m.is_some()) {
        return Err(InvalidGeometryError::new_err(
            "inline Z/M coordinates cannot be combined with z/m arrays",
        ));
    }
    // Indirect (PIL-style) buffers need pointer indirection via suboffsets.
    // Snapshot through PyO3's safe contiguous copy rather than reading their
    // pointer tables as coordinates.
    if buffer.suboffsets().is_some() {
        return coordseq_from_copied_nd_buffer(
            value.py(),
            &buffer,
            item_count,
            point_count,
            ordinate_count,
            shape,
            z,
            m,
        )
        .map(Some);
    }
    if dimensions > 2 {
        let mut xs = Vec::with_capacity(point_count);
        let mut ys = Vec::with_capacity(point_count);
        let mut zs = (ordinate_count >= 3).then(|| Vec::with_capacity(point_count));
        let mut ms = (ordinate_count >= 4).then(|| Vec::with_capacity(point_count));
        if point_count > 0
            && buffer_endian::exporter_supports_direct_capture(value.py(), &buffer)
            && let Some(pointer) = buffer.as_slice_ptr()
        {
            // SAFETY: the typed C-contiguous export pins admitted f64 storage,
            // and the coordinate capture contract excludes concurrent writes.
            let coordinates = unsafe { pointer.as_ref() };
            let swap = !buffer_endian::buffer_format_is_native_endian(buffer.format());
            for coordinate in coordinates.chunks_exact(ordinate_count) {
                let mut ordinates = [0.0; 4];
                for (slot, &value) in ordinates.iter_mut().zip(coordinate) {
                    let mut ordinate = value;
                    if swap {
                        ordinate = buffer_endian::swap_f64_endian(ordinate);
                    }
                    *slot = ordinate;
                }
                let [
                    first_ordinate,
                    second_ordinate,
                    third_ordinate,
                    fourth_ordinate,
                ] = ordinates;
                xs.push(first_ordinate);
                ys.push(second_ordinate);
                if let Some(zs) = &mut zs {
                    zs.push(third_ordinate);
                }
                if let Some(ms) = &mut ms {
                    ms.push(fourth_ordinate);
                }
            }
            #[cfg(test)]
            crate::test_support::import_transfer(|counts| {
                counts.coordinate_columns = counts
                    .coordinate_columns
                    .saturating_add(coordinates.len().saturating_mul(std::mem::size_of::<f64>()));
            });
        } else if point_count > 0 {
            return coordseq_from_copied_nd_buffer(
                value.py(),
                &buffer,
                item_count,
                point_count,
                ordinate_count,
                shape,
                None,
                None,
            )
            .map(Some);
        }
        return Ok(Some(CoordSeqBuffer {
            coordinates: CoordSeq::try_from_vecs(xs, ys, zs, ms)?,
            shape,
        }));
    }

    let n = point_count;
    let Some(&[row_stride, col_stride]) = buffer.strides().first_chunk::<2>() else {
        return Ok(None);
    };
    let item = isize::try_from(std::mem::size_of::<f64>()).expect("f64 item size fits isize");
    if row_stride.checked_rem(item) != Some(0) || col_stride.checked_rem(item) != Some(0) {
        return Ok(None);
    }
    let row_step = row_stride
        .checked_div(item)
        .expect("f64 item size is nonzero");
    let col_step = col_stride
        .checked_div(item)
        .expect("f64 item size is nonzero");
    // The direct stride walk and the ordinary copy both require a quiescent
    // producer; the copy path is not a native-writer synchronization protocol.
    if !buffer_endian::exporter_supports_direct_capture(value.py(), &buffer) {
        return coordseq_from_copied_nd_buffer(
            value.py(),
            &buffer,
            item_count,
            point_count,
            ordinate_count,
            shape,
            z,
            m,
        )
        .map(Some);
    }
    check_2d_byte_stride_corners(n, ordinate_count, row_stride, col_stride)?;
    let swap = !buffer_endian::buffer_format_is_native_endian(buffer.format());
    let fill_column = |col: usize| {
        use pyo3::buffer::ReadOnlyCell;

        let mut values = vec![0.0; n];
        // Load each element through ReadOnlyCell rather than forming a slice
        // over foreign storage. The loads are non-atomic; the producer must
        // stay quiescent for this finite capture.
        let base = buffer.buf_ptr().cast::<ReadOnlyCell<f64>>();
        let column = col as isize;
        for (i, value) in values.iter_mut().enumerate() {
            // Each stride is an exact multiple of the element size. The
            // admitted byte corners bound every row, column, and combined
            // offset, including when the two strides have opposite signs.
            let row = i as isize;
            let offset = row
                .wrapping_mul(row_step)
                .wrapping_add(column.wrapping_mul(col_step));
            // SAFETY: buffer is held; shape/strides and `col < ordinate_count` were
            // validated; no suboffsets are present, so this is in the declared
            // range. The provider must remain quiescent during capture.
            let mut ordinate = unsafe { (*base.offset(offset)).get() };
            if swap {
                ordinate = buffer_endian::swap_f64_endian(ordinate);
            }
            *value = ordinate;
        }
        #[cfg(test)]
        crate::test_support::import_transfer(|counts| {
            counts.coordinate_columns = counts
                .coordinate_columns
                .saturating_add(values.len().saturating_mul(std::mem::size_of::<f64>()));
        });
        values
    };

    let xs = fill_column(0);
    let ys = fill_column(1);
    let mut zs = (ordinate_count >= 3).then(|| fill_column(2));
    let mut ms = (ordinate_count >= 4).then(|| fill_column(3));
    if let Some(z_col) = z {
        zs = Some(float_values_exact(
            z_col.py(),
            z_col,
            "z",
            FloatInput::Coordinate,
            point_count,
            |got| {
                InvalidGeometryError::new_err(format!(
                    "z must have the same length as x/y coordinates (got length {got})"
                ))
            },
        )?);
    }
    if let Some(m_col) = m {
        ms = Some(float_values_exact(
            m_col.py(),
            m_col,
            "m",
            FloatInput::Coordinate,
            point_count,
            |got| {
                InvalidGeometryError::new_err(format!(
                    "m must have the same length as x/y coordinates (got length {got})"
                ))
            },
        )?);
    }
    Ok(Some(CoordSeqBuffer {
        coordinates: CoordSeq::try_from_vecs(xs, ys, zs, ms)?,
        shape,
    }))
}

fn check_2d_byte_stride_corners(
    rows: usize,
    columns: usize,
    row_stride: isize,
    column_stride: isize,
) -> PyResult<()> {
    let (Some(last_row), Some(last_column)) = (rows.checked_sub(1), columns.checked_sub(1)) else {
        return Ok(());
    };
    let last_row = isize::try_from(last_row)
        .map_err(|_| pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows"))?;
    let last_column = isize::try_from(last_column)
        .map_err(|_| pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows"))?;
    let row_offset = last_row.checked_mul(row_stride).ok_or_else(|| {
        pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows")
    })?;
    let column_offset = last_column.checked_mul(column_stride).ok_or_else(|| {
        pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows")
    })?;
    row_offset.checked_add(column_offset).ok_or_else(|| {
        pyo3::exceptions::PyOverflowError::new_err("buffer stride index overflows")
    })?;
    Ok(())
}

/// Like [`coordinate_column_values`], but stop after `expected + 1` items when
/// the length is known from the receiver (D11: `with_coordinates`, …).
pub(crate) fn coordinate_column_values_exact(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    name: &str,
    expected: usize,
    on_len: impl FnOnce(usize) -> PyErr,
) -> PyResult<Vec<f64>> {
    float_values_exact(py, value, name, FloatInput::Coordinate, expected, on_len)
}

/// Optional `z`/`m` column for the columnar constructor path — the
/// [`coordinate_column_values`] sibling of [`optional_coordinates`].
pub(crate) fn optional_coordinate_column_values(
    py: Python<'_>,
    value: Option<&Bound<'_, PyAny>>,
    expected_len: usize,
    name: &str,
) -> PyResult<Option<Vec<f64>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    let values = coordinate_column_values_exact(py, value, name, expected_len, |got| {
        InvalidGeometryError::new_err(format!(
            "{name} must have the same length as x/y coordinates (got length {got})"
        ))
    })?;
    Ok(Some(values))
}

#[cfg(test)]
mod transfer_tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "CPython buffer protocol")]
    fn reversed_coordinate_buffer_counts_successful_column_writes() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let array = py.import("array").unwrap();
            let values = array
                .getattr("array")
                .unwrap()
                .call1(("d", vec![1.0, 2.0, 3.0, 4.0]))
                .unwrap();
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("values", values).unwrap();
            let reversed = py
                .eval(c"memoryview(values)[::-1]", None, Some(&locals))
                .unwrap();
            let (column, counts) = crate::test_support::import_transfer_stats(|| {
                coordinate_column_values(py, &reversed, "x").unwrap()
            });
            assert_eq!(column, [4.0, 3.0, 2.0, 1.0]);
            assert_eq!(counts.coordinate_columns, 4 * std::mem::size_of::<f64>());
            assert_eq!(counts.coordinate_staging, 0);
            let empty = py
                .eval(c"memoryview(values)[:0]", None, Some(&locals))
                .unwrap();
            let (column, counts) = crate::test_support::import_transfer_stats(|| {
                coordinate_column_values(py, &empty, "x").unwrap()
            });
            assert!(column.is_empty());
            assert_eq!(counts.coordinate_columns, 0);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "NumPy and CPython buffer protocol")]
    fn noncontiguous_coordinate_array_counts_staging_and_columns() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let locals = pyo3::types::PyDict::new(py);
            locals.set_item("np", py.import("numpy").unwrap()).unwrap();
            let matrix = py
                .eval(
                    c"np.arange(8, dtype=np.float64).reshape(2, 2, 2)[:, ::-1, :]",
                    None,
                    Some(&locals),
                )
                .unwrap();
            let (result, counts) = crate::test_support::import_transfer_stats(|| {
                try_coordseq_from_nd_buffer(
                    &matrix,
                    None,
                    None,
                    CoordSeqBufferMode::GeometryArray(CoordSeqStructure::Sequence),
                )
                .unwrap()
                .expect("the typed matrix is captured")
            });
            assert_eq!(result.coordinates.xs(), &[2.0, 0.0, 6.0, 4.0]);
            assert_eq!(result.coordinates.ys(), &[3.0, 1.0, 7.0, 5.0]);
            assert_eq!(counts.coordinate_staging, 8 * std::mem::size_of::<f64>());
            assert_eq!(counts.coordinate_columns, 8 * std::mem::size_of::<f64>());
        });
    }
}
