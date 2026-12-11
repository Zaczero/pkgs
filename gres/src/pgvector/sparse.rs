//! A sparse embedding owns sorted zero-based indices and finite nonzero float32 components.
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bytes::BytesMut;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyMapping, PyMemoryView};

use super::Vector;
use crate::failure::Failure;
use crate::rows::field::admit_size;

/// An immutable pgvector `sparsevec`: sorted zero-based indices, finite nonzero `float32` components, and a positive dimension count.
#[derive(Clone, PartialEq)]
#[pyclass(frozen, eq, hash, module = "gres")]
pub(crate) struct SparseVector {
    /// Total number of dimensions in the sparse vector.
    #[pyo3(get)]
    pub(crate) dimensions: i32,
    pub(crate) indices: Arc<[i32]>,
    pub(crate) values: Arc<[f32]>,
}
/// Stored components are finite and nonzero, so their bits agree with `==`.
impl Hash for SparseVector {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.dimensions.hash(state);
        self.indices.hash(state);
        for value in self.values.iter() {
            value.to_bits().hash(state);
        }
    }
}
impl SparseVector {
    pub(crate) fn normalize(
        dimensions: i32,
        mut pairs: Vec<(i32, f32)>,
    ) -> Result<Self, &'static str> {
        if dimensions <= 0 {
            return Err("sparse vector dimensions must be positive");
        }
        if !pairs.is_sorted_by_key(|p| p.0) {
            pairs.sort_unstable_by_key(|p| p.0);
        }
        let mut prev = None;
        let mut idx = Vec::with_capacity(pairs.len());
        let mut val = Vec::with_capacity(pairs.len());
        for (i, x) in pairs {
            if !(0..dimensions).contains(&i) {
                return Err("sparse vector index outside dimensions");
            }
            if Some(i) == prev {
                return Err("duplicate sparse vector index");
            }
            prev = Some(i);
            if !x.is_finite() {
                return Err("sparse vector components must be finite");
            }
            if x != 0. {
                idx.push(i);
                val.push(x);
            }
        }
        Ok(Self {
            dimensions,
            indices: idx.into(),
            values: val.into(),
        })
    }
    pub(crate) fn bind(v: &Bound<'_, PyAny>) -> PyResult<Self> {
        v.cast::<Self>().map(|v| v.get().clone()).map_err(|_| {
            let message = if super::is_pgvector_python(v, "pgvector.sparsevec", "SparseVector") {
                "for pgvector-python SparseVector v, pass gres.SparseVector(v.indices(), v.values(), dimensions=v.dimensions())"
            } else {
                "sparsevec requires SparseVector with explicit dimensions"
            };
            Failure::Encoding(message).python(false, false)
        })
    }
    pub(crate) fn emit(&self, put: impl FnMut(&[u8])) {
        emit(self.dimensions, &self.indices, &self.values, put);
    }
    pub(crate) fn wire_len(&self) -> usize {
        12_usize
            .saturating_add(size_of_val(self.indices.as_ref()))
            .saturating_add(size_of_val(self.values.as_ref()))
    }
    pub(crate) fn wire(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        admit_size(self.wire_len(), limit)?;
        self.emit(|b| out.extend_from_slice(b));
        Ok(())
    }
    pub(crate) fn unpack(data: &[u8]) -> Result<Self, Failure> {
        let (d, items) = wire_items(data)?;
        let mut indices = Vec::with_capacity(items.len());
        let mut values = Vec::with_capacity(items.len());
        for pair in items {
            let (i, x) = pair?;
            indices.push(i);
            values.push(x);
        }
        Ok(Self {
            dimensions: d,
            indices: indices.into(),
            values: values.into(),
        })
    }
    pub(crate) fn parse(data: &[u8]) -> Result<Self, Failure> {
        let bad = || Failure::Decoding("invalid sparsevec text");
        let (body, dim) = str::from_utf8(data)
            .ok()
            .and_then(|s| s.strip_prefix('{'))
            .and_then(|s| s.split_once("}/"))
            .ok_or_else(bad)?;
        let d = dim.parse().map_err(|_| bad())?;
        let mut pairs = Vec::new();
        if !body.is_empty() {
            for pair in body.split(',') {
                let (i, x) = pair.split_once(':').ok_or_else(bad)?;
                let index = i
                    .parse::<i32>()
                    .ok()
                    .and_then(|x| x.checked_sub(1))
                    .ok_or_else(bad)?;
                pairs.push((index, x.parse::<f32>().map_err(|_| bad())?));
            }
        }
        Self::normalize(d, pairs).map_err(Failure::Decoding)
    }
}
/// Write canonical sparse storage directly from borrowed, validated parallel slices.
pub(crate) fn emit(dimensions: i32, indices: &[i32], values: &[f32], mut put: impl FnMut(&[u8])) {
    put(&dimensions.to_be_bytes());
    put(&(indices.len() as i32).to_be_bytes());
    put(&0_i32.to_be_bytes());
    for i in indices {
        put(&i.to_be_bytes());
    }
    for x in values {
        put(&x.to_be_bytes());
    }
}
/// One decoded sparse coordinate and its finite, nonzero value.
type Component = Result<(i32, f32), Failure>;
/// Dimension plus an iterator over the stored entries, without expanding absent coordinates.
type SparseFrame<I> = (i32, I);
pub(crate) fn wire_items(
    data: &[u8],
) -> Result<SparseFrame<impl ExactSizeIterator<Item = Component> + '_>, Failure> {
    let bad = || Failure::Protocol("invalid sparsevec envelope");
    let (header, tail) = data.split_first_chunk::<12>().ok_or_else(bad)?;
    let [dim, n, reserved] = *header.as_chunks::<4>().0 else {
        unreachable!("three header words")
    };
    let d = i32::from_be_bytes(dim);
    let n = usize::try_from(i32::from_be_bytes(n)).map_err(|_| bad())?;
    if reserved != [0; 4] || d <= 0 || n > d as usize || n.checked_mul(8) != Some(tail.len()) {
        return Err(bad());
    }
    let (indices, values) = tail.split_at(tail.len() / 2);
    let mut prev = -1;
    let items = indices
        .as_chunks::<4>()
        .0
        .iter()
        .zip(values.as_chunks::<4>().0)
        .map(move |(&i, &x)| {
            let i = i32::from_be_bytes(i);
            let x = f32::from_be_bytes(x);
            if i <= prev || i >= d || !x.is_finite() || x == 0. {
                return Err(Failure::Protocol("invalid sparsevec component"));
            }
            prev = i;
            Ok((i, x))
        });
    Ok((d, items))
}
impl fmt::Display for SparseVector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;
        for (pos, (&i, &x)) in self.indices.iter().zip(self.values.iter()).enumerate() {
            if pos != 0 {
                f.write_str(",")?;
            }
            write!(f, "{}:{x}", i.wrapping_add(1))?;
        }
        write!(f, "}}/{}", self.dimensions)
    }
}
#[pymethods]
impl SparseVector {
    fn __repr__(&self) -> String {
        let entries =
            crate::value_protocol::items(self.indices.iter().zip(self.values.iter()), |(i, &v)| {
                format!("{i}: {}", crate::value_protocol::float(f64::from(v)))
            });
        format!(
            "SparseVector({{{entries}}}, dimensions={})",
            self.dimensions
        )
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
        crate::value_protocol::sizeof(
            slf.as_any(),
            size_of_val(slf.get().indices.as_ref())
                .wrapping_add(size_of_val(slf.get().values.as_ref())),
        )
    }
    fn __reduce__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, PyAny>, (Bound<'py, pyo3::types::PyBytes>,))> {
        let n = 12_usize.wrapping_add(self.indices.len().wrapping_mul(8));
        let bytes = pyo3::types::PyBytes::new_with(py, n, |buf| {
            let mut out = &mut *buf;
            self.emit(|b| {
                let (slot, tail) = std::mem::take(&mut out).split_at_mut(b.len());
                slot.copy_from_slice(b);
                out = tail;
            });
            Ok(())
        })?;
        Ok((py.get_type::<Self>().getattr("_from_binary")?, (bytes,)))
    }
    #[staticmethod]
    fn _from_binary(data: &[u8]) -> PyResult<Self> {
        Self::unpack(data).map_err(|e| PyValueError::new_err(e.to_string()))
    }
    /// Build a sparse vector from a mapping or parallel sequences.
    ///
    /// Args:
    ///     indices: Zero-based indices, or a mapping of indices to components.
    ///     values: Corresponding components when indices are supplied separately.
    ///     dimensions: Total dimension count, including implicit zero components.
    #[new]
    #[pyo3(signature=(indices,values=None,*,dimensions))]
    fn new(
        indices: &Bound<'_, PyAny>,
        values: Option<&Bound<'_, PyAny>>,
        dimensions: i32,
    ) -> PyResult<Self> {
        let mut pairs = Vec::new();
        if let Some(values) = values {
            let values = Vector::new(values)?;
            let mut ix = indices.try_iter()?;
            pairs.reserve(values.data.len());
            for &v in values.data.iter() {
                let i = ix.next().transpose()?.ok_or_else(|| {
                    PyValueError::new_err("sparse vector index/value length mismatch")
                })?;
                pairs.push((i.extract()?, v));
            }
            if ix.next().transpose()?.is_some() {
                return Err(PyValueError::new_err(
                    "sparse vector index/value length mismatch",
                ));
            }
        } else {
            let map = indices.cast::<PyMapping>()?;
            let items = map.items()?;
            pairs.reserve(items.len());
            for item in items.try_iter()? {
                pairs.push(item?.extract()?);
            }
        }
        Self::normalize(dimensions, pairs).map_err(PyValueError::new_err)
    }
    /// Read-only `memoryview` of sorted zero-based `int32` indices.
    #[getter]
    fn indices<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyMemoryView>> {
        let owner = Bound::new(py, Indices {
            data: Arc::clone(&self.indices),
            length: self.indices.len() as isize,
        })?;
        PyMemoryView::from(owner.as_any())
    }
    /// Read-only `memoryview` of finite nonzero `float32` components.
    #[getter]
    fn values<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyMemoryView>> {
        let owner = Bound::new(py, Vector::from_data(Arc::clone(&self.values)))?;
        PyMemoryView::from(owner.as_any())
    }
}
/// Readonly buffer owner retained by memoryview, independent of the sparse carrier's lifetime.
#[pyclass(frozen, module = "gres._lib")]
struct Indices {
    data: Arc<[i32]>,
    length: isize,
}
#[pymethods]
impl Indices {
    unsafe fn __getbuffer__(
        slf: &Bound<'_, Self>,
        view: *mut pyo3::ffi::Py_buffer,
        flags: std::ffi::c_int,
    ) -> PyResult<()> {
        let v = slf.get();
        // SAFETY: the frozen owner retains both the index allocation and shape until release.
        unsafe { super::dense::export(slf.as_any(), &v.data, &v.length, c"i", view, flags) }
    }
}
