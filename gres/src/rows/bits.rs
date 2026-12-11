//! Packed, most-significant-bit-first strings. The final byte's unused low bits are always zero.
use std::fmt::{self, Write as _};
use std::sync::Arc;

use pyo3::IntoPyObjectExt as _;
use pyo3::exceptions::{PyIndexError, PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PySlice, PyString, PyTuple};

use crate::failure::Failure;

/// An immutable PostgreSQL `bit` or `varbit` value. Equality and hashing include the bit length.
#[derive(Clone, PartialEq, Eq, Hash)]
#[pyclass(frozen, module = "gres", eq, hash)]
pub(crate) struct BitString {
    packed: Arc<[u8]>,
    length: usize,
}
impl BitString {
    fn digits(text: &str) -> Option<Self> {
        let mut bytes = Vec::with_capacity(text.len().div_ceil(8));
        for group in text.as_bytes().chunks(8) {
            let mut b = 0;
            for (i, c) in group.iter().enumerate() {
                match c {
                    b'0' => {},
                    b'1' => b |= 0x80 >> i,
                    _ => return None,
                }
            }
            bytes.push(b);
        }
        Some(Self {
            packed: bytes.into(),
            length: text.len(),
        })
    }
    pub(crate) fn parse(text: &str) -> Result<Self, Failure> {
        Self::digits(text).ok_or(Failure::Decoding("invalid PostgreSQL bit string"))
    }
    pub(crate) fn bytes_ref(&self) -> &[u8] {
        &self.packed
    }
    pub(crate) const fn len(&self) -> usize {
        self.length
    }
    pub(crate) fn inspect(bytes: &[u8]) -> Result<(usize, &[u8]), Failure> {
        let bad = || Failure::Protocol("invalid PostgreSQL bit-string length or padding");
        let (n, data) = bytes.split_first_chunk::<4>().ok_or_else(bad)?;
        let length = usize::try_from(i32::from_be_bytes(*n)).map_err(|_| bad())?;
        if !Self::canonical(data, length) {
            return Err(bad());
        }
        Ok((length, data))
    }
    pub(crate) fn canonical(data: &[u8], length: usize) -> bool {
        data.len() == length.div_ceil(8)
            && data
                .last()
                .is_none_or(|b| b & !Self::last_mask(length) == 0)
    }
    const fn last_mask(length: usize) -> u8 {
        u8::MAX << (length.wrapping_neg() % 8)
    }
    pub(crate) fn unpack(bytes: &[u8]) -> Result<Self, Failure> {
        let (length, data) = Self::inspect(bytes)?;
        Ok(Self {
            packed: Arc::from(data),
            length,
        })
    }
    pub(crate) fn bind(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        value.cast::<Self>().map(|v| v.get().clone()).map_err(|_| {
            Failure::Encoding("bit string parameter requires BitString or str").python(false, false)
        })
    }
    fn bit(&self, i: usize) -> bool {
        self.packed.get(i / 8).expect("admitted bit index") & (0x80 >> (i % 8)) != 0
    }
}
impl fmt::Display for BitString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for i in 0..self.length {
            f.write_char(if self.bit(i) { '1' } else { '0' })?;
        }
        Ok(())
    }
}
#[pymethods]
impl BitString {
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
        crate::value_protocol::sizeof(slf.as_any(), slf.get().packed.len())
    }
    /// Pack binary digits or copy the significant bits of a buffer.
    ///
    /// Args:
    ///     value: String of 0 and 1 digits, or a packed buffer in most-significant-bit order.
    ///     bit_length: Number of significant bits in a buffer; omitted means all bits.
    #[new]
    #[pyo3(signature=(value,/,*,bit_length=None))]
    fn new(value: &Bound<'_, PyAny>, bit_length: Option<usize>) -> PyResult<Self> {
        if let Ok(s) = value.cast::<PyString>() {
            if bit_length.is_some() {
                return Err(PyTypeError::new_err(
                    "bit_length applies only to packed buffers",
                ));
            }
            return Self::digits(s.to_str()?)
                .ok_or_else(|| PyValueError::new_err("expected only binary digits 0 and 1"));
        }
        let data = crate::bytea::snapshot(value)?;
        let length = match bit_length {
            Some(n) => n,
            None => data
                .len()
                .checked_mul(8)
                .ok_or_else(|| PyOverflowError::new_err("bit length overflow"))?,
        };
        if data.len() != length.div_ceil(8) {
            return Err(PyValueError::new_err(
                "packed buffer must contain exactly ceil(bit_length / 8) bytes",
            ));
        }
        let mut packed: Arc<[u8]> = Arc::from(data.as_ref());
        if let Some(last) = Arc::get_mut(&mut packed)
            .expect("new allocation")
            .last_mut()
        {
            *last &= Self::last_mask(length);
        }
        Ok(Self { packed, length })
    }
    /// Packed bytes, most-significant bit first, with unused trailing bits zeroed.
    #[getter]
    fn data<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.packed)
    }
    /// Number of bits in the string.
    #[getter]
    const fn bit_length(&self) -> usize {
        self.length
    }
    const fn __len__(&self) -> usize {
        self.length
    }
    /// Count booleans directly in packed storage; other objects retain Python equality semantics.
    #[pyo3(signature=(value,/))]
    fn count(&self, value: &Bound<'_, PyAny>) -> PyResult<usize> {
        if let Ok(b) = value.cast::<PyBool>() {
            let ones = self
                .packed
                .iter()
                .map(|byte| byte.count_ones() as usize)
                .sum::<usize>();
            return Ok(if b.is_true() {
                ones
            } else {
                self.length.wrapping_sub(ones)
            });
        }
        let py = value.py();
        let mut count = 0_usize;
        for i in 0..self.length {
            if PyAnyMethods::eq(PyBool::new(py, self.bit(i)).as_any(), value)? {
                count = count.wrapping_add(1);
            }
        }
        Ok(count)
    }
    /// Return the first matching bit in the half-open slice; negative bounds count from the end.
    #[pyo3(signature=(value,start=None,stop=None,/))]
    fn index(
        &self,
        value: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let py = value.py();
        let len = isize::try_from(self.length)
            .map_err(|_| PyOverflowError::new_err("bit length exceeds Python sequence range"))?;
        let slice = py
            .get_type::<PySlice>()
            .call1((start, stop))?
            .cast_into::<PySlice>()?;
        let bounds = slice.indices(len)?;
        let range = bounds.start as usize..bounds.stop as usize;
        if let Ok(b) = value.cast::<PyBool>() {
            let target = b.is_true();
            if let Some(i) = range.into_iter().find(|&i| self.bit(i) == target) {
                return Ok(i);
            }
        } else {
            for i in range {
                if PyAnyMethods::eq(PyBool::new(py, self.bit(i)).as_any(), value)? {
                    return Ok(i);
                }
            }
        }
        Err(PyValueError::new_err("value is not in BitString"))
    }
    fn __bytes__<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        self.data(py)
    }
    fn __str__(&self) -> String {
        self.to_string()
    }
    fn __repr__(&self) -> String {
        format!("BitString('{self}')")
    }
    fn __getitem__<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let len = isize::try_from(self.length)
            .map_err(|_| PyOverflowError::new_err("bit length exceeds Python sequence range"))?;
        if let Ok(s) = key.cast::<PySlice>() {
            let r = s.indices(len)?;
            let mut pos = r.start;
            let mut data = Vec::with_capacity(r.slicelength.div_ceil(8));
            let mut rem = r.slicelength;
            while rem != 0 {
                let mut byte = 0;
                let n = rem.min(8);
                for j in 0..n {
                    if self.bit(pos as usize) {
                        byte |= 0x80 >> j;
                    }
                    pos = pos.wrapping_add(r.step);
                }
                data.push(byte);
                rem = rem.wrapping_sub(n);
            }
            return Ok(Bound::new(py, Self {
                packed: data.into(),
                length: r.slicelength,
            })?
            .into_any());
        }
        let i = key.extract::<isize>()?;
        let i = if i < 0 { i.wrapping_add(len) } else { i };
        if i < 0 || i >= len {
            return Err(PyIndexError::new_err("bit index out of range"));
        }
        self.bit(i as usize).into_bound_py_any(py)
    }
    fn __getnewargs_ex__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, PyTuple>, Bound<'py, PyDict>)> {
        let kwargs = PyDict::new(py);
        kwargs.set_item("bit_length", self.length)?;
        Ok((PyTuple::new(py, [self.data(py)])?, kwargs))
    }
}
