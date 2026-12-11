//! Gather buffers in logical C order, retaining the exporter through metadata access and copying.
use std::borrow::Cow;
use std::ffi::{CStr, c_char};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyMemoryView};
use pyo3::{ffi, intern};

pub(crate) enum Buffer<'a, 'py> {
    View(Cow<'a, Bound<'py, PyMemoryView>>),
    Native(Export<'py>),
}

/// A successful FULL_RO export held at its original address until release.
pub(crate) struct Export<'py> {
    raw: Box<ffi::Py_buffer>,
    py: Python<'py>,
}
impl Drop for Export<'_> {
    fn drop(&mut self) {
        // SAFETY: this is the unique owner of a successful export. The descriptor
        // has not moved and its Python attachment outlives this call.
        unsafe {
            ffi::PyBuffer_Release(&raw mut *self.raw);
        }
    }
}
impl<'a, 'py> Buffer<'a, 'py> {
    pub(crate) fn new(value: &'a Bound<'py, PyAny>) -> PyResult<Self> {
        if let Some(buffer) = Self::from_exporter(value)? {
            return Ok(buffer);
        }
        // Preserve the established memoryview error for non-buffer inputs.
        PyMemoryView::from(value).map(|view| Self::View(Cow::Owned(view)))
    }

    /// None means no buffer slot, not a failed export.
    pub(crate) fn from_exporter(value: &'a Bound<'py, PyAny>) -> PyResult<Option<Self>> {
        // Exact memoryviews already hold the export. Don't acquire a sibling view
        // or increase the export count of a concurrently read view.
        if let Ok(view) = value.cast_exact::<PyMemoryView>() {
            return Ok(Some(Self::View(Cow::Borrowed(view))));
        }
        if !pyo3_extra::protocol::supports_buffer(value) {
            return Ok(None);
        }
        let mut raw = Box::<ffi::Py_buffer>::new_uninit();
        // SAFETY: the uninitialized box is writable and address-stable, and value
        // remains live during acquisition. On failure there is no export to release.
        if unsafe { ffi::PyObject_GetBuffer(value.as_ptr(), raw.as_mut_ptr(), ffi::PyBUF_FULL_RO) }
            < 0
        {
            return Err(PyErr::fetch(value.py()));
        }
        // SAFETY: a successful buffer acquisition initializes the descriptor.
        let raw = unsafe { raw.assume_init() };
        Ok(Some(Self::Native(Export {
            raw,
            py: value.py(),
        })))
    }
    pub(crate) fn dimensions(&self) -> PyResult<usize> {
        match self {
            Self::View(v) => v.getattr(intern!(v.py(), "ndim"))?.extract(),
            Self::Native(e) => Ok(e.raw.ndim.try_into()?),
        }
    }
    pub(crate) fn item_size(&self) -> PyResult<usize> {
        match self {
            Self::View(v) => v.getattr(intern!(v.py(), "itemsize"))?.extract(),
            Self::Native(e) => Ok(e.raw.itemsize.try_into()?),
        }
    }
    pub(crate) fn format(&self) -> PyResult<Cow<'_, [u8]>> {
        match self {
            Self::View(v) => Ok(Cow::Owned(
                v.getattr(intern!(v.py(), "format"))?
                    .extract::<String>()?
                    .into_bytes(),
            )),
            Self::Native(e) => {
                let format = if e.raw.format.is_null() {
                    c"B"
                } else {
                    // SAFETY: the exporter retains a NUL-terminated format string
                    // for the lifetime of the export.
                    unsafe { CStr::from_ptr(e.raw.format) }
                };
                Ok(Cow::Borrowed(format.to_bytes()))
            },
        }
    }
    pub(crate) fn bytes(&self) -> PyResult<Bound<'py, PyBytes>> {
        match self {
            Self::View(v) => v
                .call_method0(intern!(v.py(), "tobytes"))?
                .cast_into::<PyBytes>()
                .map_err(Into::into),
            Self::Native(e) => {
                let len = e.raw.len.try_into()?;
                // SAFETY: CPython's C-order gather fills exactly len bytes on success.
                // The live export retains the source layout and storage; the fresh bytes
                // cannot alias it and the destination is never accessed after the callback.
                unsafe {
                    PyBytes::new_with_uninit(e.py, len, |out| {
                        if len != 0
                            && ffi::PyBuffer_ToContiguous(
                                out.as_mut_ptr().cast(),
                                &raw const *e.raw,
                                e.raw.len,
                                b'C' as c_char,
                            ) < 0
                        {
                            return Err(PyErr::fetch(e.py));
                        }
                        Ok(())
                    })
                }
            },
        }
    }
}
