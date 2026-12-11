//! Immutable, native-endian dense vectors. Exported buffers retain the frozen owner, not the query or the source iterable.
use std::ffi::{CStr, c_int};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use half::f16;
use pyo3::exceptions::{PyBufferError, PyIndexError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PySlice};
use pyo3::{IntoPyObjectExt as _, ffi};

trait Component: Copy {
    const FORMAT: &'static CStr;
    fn narrow(x: f64) -> Self;
    fn widen(self) -> f64;
    /// Python sequence membership: exact equality with the stored component.
    #[expect(
        clippy::float_cmp,
        reason = "membership is exact equality, as for a list of floats"
    )]
    fn matches(self, x: f64) -> bool {
        self.widen() == x
    }
}
impl Component for f32 {
    const FORMAT: &'static CStr = c"f";
    fn narrow(x: f64) -> Self {
        x as Self
    }
    fn widen(self) -> f64 {
        f64::from(self)
    }
}
impl Component for f16 {
    const FORMAT: &'static CStr = c"e";
    fn narrow(x: f64) -> Self {
        Self::from_f64(x)
    }
    fn widen(self) -> f64 {
        self.to_f64()
    }
}
fn finite<T: Component>(x: f64) -> PyResult<T> {
    let x = T::narrow(x);
    if !x.widen().is_finite() {
        return Err(PyValueError::new_err(
            "vector components must be finite at the selected precision",
        ));
    }
    Ok(x)
}
fn input<T: Component>(value: &Bound<'_, PyAny>) -> PyResult<Arc<[T]>> {
    if value.is_instance_of::<PyBytes>() || value.is_instance_of::<PyByteArray>() {
        return Err(PyTypeError::new_err(
            "expected numeric values, not raw bytes",
        ));
    }
    // Ask buffer exporters for a snapshot in logical order. A memoryview can own a strided
    // or non-native-endian view whose Python scalar indexing is not implemented (notably float16).
    if let Some(view) = crate::buffer::Buffer::from_exporter(value)? {
        if view.dimensions()? != 1 {
            return Err(PyValueError::new_err(
                "expected a one-dimensional numeric buffer",
            ));
        }
        let format = view.format()?;
        let width = view.item_size()?;
        let (little, code) = match format.as_ref() {
            [b'<', c] => (true, *c),
            [b'>' | b'!', c] => (false, *c),
            [b'=' | b'@', c] | [c] => (cfg!(target_endian = "little"), *c),
            _ => return Err(PyTypeError::new_err("expected a real numeric buffer")),
        };
        let data = view.bytes()?;
        macro_rules! collect {
            ($ty:ty,$convert:expr) => {{
                if width != size_of::<$ty>() {
                    return Err(PyValueError::new_err(
                        "inconsistent numeric buffer item size",
                    ));
                }
                let (chunks, rest) = data.as_bytes().as_chunks::<{ size_of::<$ty>() }>();
                if !rest.is_empty() {
                    return Err(PyValueError::new_err("truncated numeric buffer"));
                }
                chunks
                    .iter()
                    .map(|&b| {
                        let x = if little {
                            <$ty>::from_le_bytes(b)
                        } else {
                            <$ty>::from_be_bytes(b)
                        };
                        finite(($convert)(x))
                    })
                    .collect()
            }};
        }
        return match (code, width) {
            (b'e', _) => collect!(u16, |x| f16::from_bits(x).to_f64()),
            (b'f', _) => collect!(f32, f64::from),
            (b'd', _) => collect!(f64, std::convert::identity),
            (b'b', _) => collect!(i8, f64::from),
            (b'B', _) => collect!(u8, f64::from),
            (b'h', _) => collect!(i16, f64::from),
            (b'H', _) => collect!(u16, f64::from),
            (b'i' | b'l' | b'n', 4) => collect!(i32, f64::from),
            (b'I' | b'L' | b'N', 4) => collect!(u32, f64::from),
            (b'q' | b'l' | b'n', 8) => collect!(i64, |x| x as f64),
            (b'Q' | b'L' | b'N', 8) => collect!(u64, |x| x as f64),
            _ => Err(PyTypeError::new_err("expected a real numeric buffer")),
        };
    }
    crate::value_protocol::collect_items(value, |v| finite(v.extract::<f64>()?))
}
/// Export the immutable slice, using only owner-backed or static layout metadata.
///
/// # Safety
/// `view` must be a writable buffer descriptor supplied by CPython. The frozen `owner` must
/// retain `data` and `shape` unchanged until the consumer releases its reference.
pub(super) unsafe fn export<T>(
    owner: &Bound<'_, PyAny>,
    data: &[T],
    shape: &isize,
    format: &'static CStr,
    view: *mut ffi::Py_buffer,
    flags: c_int,
) -> PyResult<()> {
    if view.is_null() {
        return Err(PyBufferError::new_err("missing buffer destination"));
    }
    let n = isize::try_from(size_of_val(data))
        .map_err(|_| PyBufferError::new_err("vector too large for a Python buffer"))?;
    // SAFETY: view is CPython's output struct; the frozen owner pins the slice until release.
    unsafe {
        if ffi::PyBuffer_FillInfo(
            view,
            owner.as_ptr(),
            data.as_ptr().cast_mut().cast(),
            n,
            1,
            flags,
        ) < 0
        {
            return Err(PyErr::fetch(owner.py()));
        }
        describe_components::<T>(&mut *view, shape, format, flags);
    }
    Ok(())
}
/// Replace the byte-oriented layout from FillInfo. All referenced metadata outlives the view.
const fn describe_components<T>(
    view: &mut ffi::Py_buffer,
    shape: &isize,
    format: &'static CStr,
    flags: c_int,
) {
    view.itemsize = size_of::<T>() as isize;
    if flags & ffi::PyBUF_FORMAT != 0 {
        view.format = format.as_ptr().cast_mut();
    }
    if flags & ffi::PyBUF_ND != 0 {
        view.shape = std::ptr::from_ref(shape).cast_mut();
    }
    if flags & ffi::PyBUF_STRIDES == ffi::PyBUF_STRIDES {
        view.strides = std::ptr::from_ref(const { &(size_of::<T>() as isize) }).cast_mut();
    }
}
macro_rules! dense {
    ($name:ident,$ty:ty,$doc:literal) => {
        #[doc=$doc]
        #[derive(Clone, PartialEq)]
        #[pyclass(frozen, eq, hash, sequence, module = "gres")]
        pub(crate) struct $name {
            pub(super) data: Arc<[$ty]>,
            len: isize,
        }
        /// Hashes agree with `==`, which compares components numerically (`0.0 == -0.0`).
        impl Hash for $name {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.data.len().hash(state);
                for value in self.data.iter() {
                    crate::value_protocol::float_key(value.widen()).hash(state);
                }
            }
        }
        impl $name {
            pub(super) fn from_data(data: Arc<[$ty]>) -> Self {
                Self {
                    len: data.len() as isize,
                    data,
                }
            }
        }
        #[pymethods]
        impl $name {
            fn __repr__(&self) -> String {
                let values = crate::value_protocol::items(self.data.iter(), |&v| {
                    crate::value_protocol::float(f64::from(v))
                });
                format!(concat!(stringify!($name), "([{}])"), values)
            }
            const fn __copy__(slf: Py<Self>) -> Py<Self> {
                slf
            }
            const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
                slf
            }
            fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
                crate::value_protocol::sizeof(slf.as_any(), size_of_val(slf.get().data.as_ref()))
            }
            fn __reduce__<'py>(
                &self,
                py: Python<'py>,
            ) -> PyResult<(Bound<'py, PyAny>, (Bound<'py, PyBytes>,))> {
                let bytes = PyBytes::new_with(py, size_of_val(self.data.as_ref()), |buf| {
                    for (dest, value) in
                        buf.chunks_exact_mut(size_of::<$ty>()).zip(self.data.iter())
                    {
                        dest.copy_from_slice(&value.to_le_bytes());
                    }
                    Ok(())
                })?;
                Ok((py.get_type::<Self>().getattr("_from_bytes")?, (bytes,)))
            }
            #[staticmethod]
            fn _from_bytes(data: &[u8]) -> PyResult<Self> {
                let (items, rest) = data.as_chunks::<{ size_of::<$ty>() }>();
                if !rest.is_empty() {
                    return Err(PyValueError::new_err("truncated vector component"));
                }
                let values = items
                    .iter()
                    .map(|b| {
                        let value = <$ty>::from_le_bytes(*b);
                        if value.is_finite() {
                            Ok(value)
                        } else {
                            Err(PyValueError::new_err("vector components must be finite"))
                        }
                    })
                    .collect::<PyResult<Arc<[_]>>>()?;
                Ok(Self::from_data(values))
            }
            /// Build an immutable vector at its native component precision.
            ///
            /// Args:
            ///     values: Finite components from a numeric iterable or supported numeric buffer.
            #[new]
            pub(super) fn new(values: &Bound<'_, PyAny>) -> PyResult<Self> {
                if let Ok(existing) = values.cast::<Self>() {
                    return Ok(existing.get().clone());
                }
                input(values).map(Self::from_data)
            }
            fn __len__(&self) -> usize {
                self.data.len()
            }
            /// Count components equal to `value`; an object that is not a real number never matches.
            #[pyo3(signature=(value,/))]
            fn count(&self, value: &Bound<'_, PyAny>) -> usize {
                value
                    .extract::<f64>()
                    .map_or(0, |x| self.data.iter().filter(|v| v.matches(x)).count())
            }
            /// Return the first matching component in the half-open slice; negative bounds count from the end.
            #[pyo3(signature=(value,start=None,stop=None,/))]
            fn index(
                &self,
                value: &Bound<'_, PyAny>,
                start: Option<&Bound<'_, PyAny>>,
                stop: Option<&Bound<'_, PyAny>>,
            ) -> PyResult<usize> {
                let bounds = value
                    .py()
                    .get_type::<PySlice>()
                    .call1((start, stop))?
                    .cast_into::<PySlice>()?
                    .indices(self.len)?;
                let (start, stop) = (bounds.start as usize, bounds.stop as usize);
                value
                    .extract::<f64>()
                    .ok()
                    .and_then(|x| {
                        self.data
                            .get(start..stop.max(start))?
                            .iter()
                            .position(|v| v.matches(x))
                    })
                    .map(|i| i.wrapping_add(start))
                    .ok_or_else(|| PyValueError::new_err("value is not in vector"))
            }
            fn __getitem__<'py>(&self, key: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
                let py = key.py();
                if let Ok(slice) = key.cast::<PySlice>() {
                    let s = slice.indices(self.len)?;
                    let selected = if s.step == 1 {
                        let start = s.start.cast_unsigned();
                        Arc::from(
                            self.data
                                .get(start..start.wrapping_add(s.slicelength))
                                .expect("normalized slice"),
                        )
                    } else {
                        crate::value_protocol::slice_items(&self.data, &s).collect()
                    };
                    return Ok(Bound::new(py, Self::from_data(selected))?.into_any());
                }
                let i = key.extract::<isize>()?;
                self.data
                    .get(if i < 0 { i.wrapping_add(self.len) } else { i } as usize)
                    .ok_or_else(|| PyIndexError::new_err("vector index out of range"))?
                    .widen()
                    .into_bound_py_any(py)
            }
            unsafe fn __getbuffer__(
                slf: Bound<'_, Self>,
                view: *mut ffi::Py_buffer,
                flags: c_int,
            ) -> PyResult<()> {
                let v = slf.get();
                // SAFETY: frozen owner retains its data and shape for the lifetime of every exported view.
                unsafe { export(slf.as_any(), &v.data, &v.len, <$ty>::FORMAT, view, flags) }
            }
        }
    };
}
dense!(
    Vector,
    f32,
    "An immutable pgvector `vector` of finite `float32` components.\n\nSupports the sequence and buffer protocols. Rejects non-finite values (at `float32` precision) and raw `bytes`/`bytearray` inputs."
);
dense!(
    HalfVector,
    f16,
    "An immutable pgvector `halfvec` of finite `float16` components.\n\nSupports the sequence and buffer protocols. Rejects non-finite values (at `float16` precision) and raw `bytes`/`bytearray` inputs."
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_buffer_layout_retains_owner_shape_and_native_stride() {
        let owner = Arc::new(HalfVector::from_data(Arc::from([f16::ONE, f16::ZERO])));
        let retained = Arc::clone(&owner);
        let descriptor = {
            let mut view = ffi::Py_buffer::new();
            view.buf = owner.data.as_ptr().cast_mut().cast();
            describe_components::<f16>(&mut view, &owner.len, c"e", ffi::PyBUF_FULL_RO);
            view
        };
        drop(owner);
        // SAFETY: retained owns the allocation and its shape; format and stride are static.
        unsafe {
            assert_eq!(*descriptor.shape, 2);
            assert_eq!(*descriptor.strides, 2);
            assert_eq!(CStr::from_ptr(descriptor.format), c"e");
            assert_eq!(
                std::slice::from_raw_parts(descriptor.buf.cast::<f16>(), 2),
                &[f16::ONE, f16::ZERO]
            );
        }
        drop(retained);
    }
}
