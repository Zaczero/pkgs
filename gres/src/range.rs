//! PostgreSQL range framing. Endpoint payloads use their declared subtype's codec.
pub(crate) mod text;
use bytes::{BufMut as _, BytesMut};
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple, PyType};

use crate::catalog::Entry;
use crate::composite::text::quoted;
use crate::failure::Failure;
use crate::rows::Fields;
use crate::rows::field::{FieldCodec, remaining};

/// PostgreSQL's range header and its textual and Arrow equivalents. Text delimiters describe
/// inclusion only; the fields distinguish finite endpoints from unbounded ones.
#[derive(Clone, Copy, Default)]
pub(crate) struct RangeFlags(u8);
impl RangeFlags {
    const EMPTY: Self = Self(1);
    const LOWER_INC: u8 = 2;
    const UPPER_INC: u8 = 4;
    const NO_LOWER: u8 = 8;
    const NO_UPPER: u8 = 16;

    pub(crate) const fn from_parts(
        empty: bool,
        lower_inclusive: bool,
        upper_inclusive: bool,
    ) -> Self {
        Self(
            (if empty { Self::EMPTY.0 } else { 0 })
                | (if lower_inclusive { Self::LOWER_INC } else { 0 })
                | (if upper_inclusive { Self::UPPER_INC } else { 0 }),
        )
    }

    const fn from_delimiters(left: u8, right: u8) -> Option<Self> {
        if !matches!(left, b'[' | b'(') || !matches!(right, b']' | b')') {
            return None;
        }
        Some(Self::from_parts(false, left == b'[', right == b']'))
    }

    const fn from_binary(bits: u8) -> Option<Self> {
        let flags = Self(bits);
        if bits
            & !(Self::EMPTY.0 | Self::LOWER_INC | Self::UPPER_INC | Self::NO_LOWER | Self::NO_UPPER)
            != 0
            || (flags.is_empty() && bits != Self::EMPTY.0)
            || (flags.lower_inclusive() && !flags.has_lower())
            || (flags.upper_inclusive() && !flags.has_upper())
        {
            return None;
        }
        Some(flags)
    }

    pub(crate) const fn is_empty(self) -> bool {
        self.0 & Self::EMPTY.0 != 0
    }

    pub(crate) const fn lower_inclusive(self) -> bool {
        self.0 & Self::LOWER_INC != 0
    }

    pub(crate) const fn upper_inclusive(self) -> bool {
        self.0 & Self::UPPER_INC != 0
    }

    const fn has_lower(self) -> bool {
        self.0 & (Self::EMPTY.0 | Self::NO_LOWER) == 0
    }

    const fn has_upper(self) -> bool {
        self.0 & (Self::EMPTY.0 | Self::NO_UPPER) == 0
    }

    pub(crate) const fn binary(self, has_lower: bool, has_upper: bool) -> u8 {
        if self.is_empty() {
            return Self::EMPTY.0;
        }
        (self.0 & (Self::LOWER_INC | Self::UPPER_INC))
            | (if has_lower { 0 } else { Self::NO_LOWER })
            | (if has_upper { 0 } else { Self::NO_UPPER })
    }
}

/// An absent endpoint means unbounded, never a finite SQL NULL.
pub(crate) struct Bounds<'a> {
    pub(crate) flags: RangeFlags,
    pub(crate) lower: Option<&'a [u8]>,
    pub(crate) upper: Option<&'a [u8]>,
}
impl<'a> Bounds<'a> {
    pub(crate) fn read(data: &'a [u8]) -> Result<Self, Failure> {
        let bad = || Failure::Decoding("invalid binary PostgreSQL range");
        let (&header, rest) = data.split_first().ok_or_else(bad)?;
        let flags = RangeFlags::from_binary(header).ok_or_else(bad)?;
        let mut fields = Fields(rest);
        let mut bound = |present| {
            if present {
                fields.value()?.map(Some).ok_or_else(bad)
            } else {
                Ok(None)
            }
        };
        let lower = bound(flags.has_lower())?;
        let upper = bound(flags.has_upper())?;
        fields.finish()?;
        Ok(Self {
            flags,
            lower,
            upper,
        })
    }
}

/// One prepared binary range layout; adapters transform only finite endpoints.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct RangeCodec {
    limit: Option<u32>,
    codec: FieldCodec,
    range: Py<PyType>,
    multi: Option<Py<PyType>>,
    convert: Option<Py<PyAny>>,
    temporal_exact: bool,
    finalize: Option<Py<PyAny>>,
    binary: bool,
}
#[pymethods]
impl RangeCodec {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.range)?;
        visit.call(&self.multi)?;
        visit.call(&self.convert)?;
        visit.call(&self.finalize)
    }
    #[new]
    #[pyo3(signature=(storage,range_type,multirange_type=None,convert=None,temporal_exact=false,finalize=None,binary=true,limit=None))]
    fn new(
        storage: Option<PyRef<'_, Entry>>,
        range_type: Py<PyType>,
        multirange_type: Option<Py<PyType>>,
        convert: Option<Py<PyAny>>,
        temporal_exact: bool,
        finalize: Option<Py<PyAny>>,
        binary: bool,
        limit: Option<u32>,
    ) -> PyResult<Self> {
        Ok(Self {
            limit,
            codec: FieldCodec::compile(storage)?,
            range: range_type,
            multi: multirange_type,
            convert,
            temporal_exact,
            finalize,
            binary,
        })
    }
    fn encode<'py>(&self, value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
        let py = value.py();
        let convert = self.convert.as_ref().map(|f| f.bind(py));
        let mut out = BytesMut::new();
        let mut scratch = Default::default();
        self.walk(value, &mut out, |v, out| {
            if self.binary {
                framed(out, |out| self.put_endpoint(v, convert, out, &mut scratch))
            } else {
                self.put_endpoint(v, convert, out, &mut scratch)
            }
        })?;
        remaining(self.limit, out.len())?;
        Ok(PyBytes::new(py, &out))
    }
    /// Snapshot the header and converted endpoints before awaiting the CRS catalog. No caller objects are reread during finish.
    fn capture<'py>(&self, value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyTuple>> {
        let py = value.py();
        let capture = self
            .convert
            .as_ref()
            .ok_or_else(|| {
                Failure::Encoding("range has no staged endpoint converter").python(false, false)
            })?
            .bind(py);
        let mut header = BytesMut::new();
        let cells = PyList::empty(py);
        self.walk(value, &mut header, |v, _| {
            let cell = capture.call1((v,))?;
            if cell.is_none() {
                return Err(
                    Failure::Encoding("finite range endpoint cannot encode as None")
                        .python(false, false),
                );
            }
            cells.append(cell)
        })?;
        PyTuple::new(py, [
            PyBytes::new(py, &header).into_any(),
            cells.to_tuple().into_any(),
        ])
    }
    /// Frame only driver-owned spatial conversions against the resolved operation-local namespace.
    fn finish<'py>(
        &self,
        plan: &Bound<'py, PyAny>,
        cells: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let py = plan.py();
        let finish = self
            .finalize
            .as_ref()
            .ok_or_else(|| {
                Failure::Encoding("range has no staged endpoint finalizer").python(false, false)
            })?
            .bind(py);
        let (header, endpoints): (Bound<'py, PyBytes>, Bound<'py, PyTuple>) = cells.extract()?;
        let mut out = BytesMut::from(header.as_bytes());
        for cell in endpoints.iter() {
            let v = finish.call1((plan, cell))?.cast_into::<PyBytes>()?;
            out.put_i32(length(v.as_bytes().len())?);
            remaining(self.limit, out.len().saturating_add(v.as_bytes().len()))?;
            out.extend_from_slice(v.as_bytes());
        }
        remaining(self.limit, out.len())?;
        Ok(PyBytes::new(py, &out))
    }
    fn decode<'py>(&self, py: Python<'py>, payload: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let temporal_exact = self.temporal_exact;
        let convert = self.convert.as_ref().map(|f| f.bind(py));
        if let Some(multi) = &self.multi {
            let bad = |e: Failure| e.python(true, false);
            if !self.binary {
                let result = PyList::empty(py);
                text::members(
                    payload,
                    |r| result.append(self.read_endpoint(py, r, temporal_exact, convert)?),
                    bad,
                )?;
                return multi.bind(py).call1((result,));
            }
            let mut fields = Fields(payload);
            let n = fields.oid().map_err(bad)? as usize;
            if n > fields.0.len() / 5 {
                return Err(bad(Failure::Decoding("invalid multirange count")));
            }
            let result = PyList::empty(py);
            for _ in 0..n {
                let bytes = fields
                    .value()
                    .map_err(bad)?
                    .ok_or_else(|| bad(Failure::Decoding("NULL multirange member")))?;
                result.append(self.read_endpoint(py, bytes, temporal_exact, convert)?)?;
            }
            fields.finish().map_err(bad)?;
            multi.bind(py).call1((result,))
        } else {
            self.decode_one(py, payload, temporal_exact, convert)
        }
    }
}
fn length(n: usize) -> PyResult<i32> {
    i32::try_from(n).map_err(|_| {
        Failure::Encoding("range field exceeds PostgreSQL wire limit").python(false, false)
    })
}
fn framed(out: &mut BytesMut, write: impl FnOnce(&mut BytesMut) -> PyResult<()>) -> PyResult<()> {
    let at = out.len();
    out.put_i32(0);
    let start = out.len();
    write(out)?;
    let size = length(out.len().wrapping_sub(start))?;
    out.get_mut(at..start)
        .expect("reserved field length")
        .copy_from_slice(&size.to_be_bytes());
    Ok(())
}
impl RangeCodec {
    fn walk(
        &self,
        value: &Bound<'_, PyAny>,
        out: &mut BytesMut,
        mut visit: impl FnMut(&Bound<'_, PyAny>, &mut BytesMut) -> PyResult<()>,
    ) -> PyResult<()> {
        if let Some(multi) = &self.multi {
            if !value.is_instance(multi.bind(value.py()))? {
                return Err(Failure::Encoding("expected MultiRange").python(false, false));
            }
            let members = value
                .getattr(pyo3::intern!(value.py(), "_ranges"))?
                .cast_into::<PyTuple>()?;
            if self.binary {
                out.put_i32(length(members.len())?);
            } else {
                out.put_u8(b'{');
            }
            for (i, r) in members.iter().enumerate() {
                if !self.binary && i != 0 {
                    out.put_u8(b',');
                }
                remaining(self.limit, out.len())?;
                visit(&r, out)?;
            }
            if !self.binary {
                out.put_u8(b'}');
            }
            return Ok(());
        }
        if !value.is_instance(self.range.bind(value.py()))? {
            return Err(Failure::Encoding("expected Range").python(false, false));
        }
        if value
            .getattr(pyo3::intern!(value.py(), "is_empty"))?
            .is_truthy()?
        {
            if self.binary {
                out.put_u8(RangeFlags::EMPTY.binary(false, false));
            } else {
                out.extend_from_slice(b"empty");
            }
            return Ok(());
        }
        let lower = value.getattr(pyo3::intern!(value.py(), "lower"))?;
        let upper = value.getattr(pyo3::intern!(value.py(), "upper"))?;
        let bounds = value.getattr(pyo3::intern!(value.py(), "bounds"))?;
        let bounds = bounds.extract::<&str>()?;
        let bad = || Failure::Encoding("invalid range bounds").python(false, false);
        let &[left, right] = bounds.as_bytes() else {
            return Err(bad());
        };
        let flags = RangeFlags::from_delimiters(left, right).ok_or_else(bad)?;
        if self.binary {
            out.put_u8(flags.binary(!lower.is_none(), !upper.is_none()));
        } else {
            out.put_u8(left);
        }
        if !lower.is_none() {
            visit(&lower, out)?;
        }
        if !self.binary {
            out.put_u8(b',');
        }
        if !upper.is_none() {
            visit(&upper, out)?;
        }
        if !self.binary {
            out.put_u8(right);
        }
        Ok(())
    }
    fn put_endpoint(
        &self,
        endpoint: &Bound<'_, PyAny>,
        convert: Option<&Bound<'_, PyAny>>,
        out: &mut BytesMut,
        scratch: &mut (String, Vec<u8>),
    ) -> PyResult<()> {
        let converted = convert.map(|f| f.call1((endpoint,))).transpose()?;
        let value = converted.as_ref().unwrap_or(endpoint);
        if value.is_none() {
            return Err(
                Failure::Encoding("finite range endpoint cannot encode as None")
                    .python(false, false),
            );
        }
        if !self.binary {
            let bytes = self.codec.text(value, &mut scratch.0)?;
            if self.multi.is_some() {
                remaining(self.limit, out.len().saturating_add(bytes.len()))?;
                out.extend_from_slice(bytes);
            } else {
                quoted(out, bytes, self.limit)?;
            }
            return Ok(());
        }
        self.codec
            .binary(value, out, scratch, remaining(self.limit, out.len())?)
    }
    fn read_endpoint<'py>(
        &self,
        py: Python<'py>,
        bytes: &[u8],
        exact: bool,
        convert: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let value = self.codec.decode(py, bytes, self.binary, exact, convert)?;
        if value.is_none() {
            return Err(
                Failure::Decoding("finite range endpoint decoded to None").python(true, false)
            );
        }
        Ok(value)
    }
    fn decode_one<'py>(
        &self,
        py: Python<'py>,
        data: &[u8],
        exact: bool,
        convert: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cls = self.range.bind(py);
        let read = |field: Option<&[u8]>| -> PyResult<_> {
            field.map_or_else(
                || Ok(py.None().into_bound(py)),
                |bytes| self.read_endpoint(py, bytes, exact, convert),
            )
        };
        let bad = |e: Failure| e.python(true, false);
        let (flags, lower, upper) = if self.binary {
            let b = Bounds::read(data).map_err(bad)?;
            if b.flags.is_empty() {
                return cls.call_method0(pyo3::intern!(py, "empty"));
            }
            (b.flags, read(b.lower)?, read(b.upper)?)
        } else {
            let (flags, mut f) = text::bounds(data).map_err(bad)?;
            if flags.is_empty() {
                return cls.call_method0(pyo3::intern!(py, "empty"));
            }
            let lo = read(f.next(false).map_err(bad)?)?;
            let hi = read(f.next(true).map_err(bad)?)?;
            f.finish().map_err(bad)?;
            (flags, lo, hi)
        };
        let bounds = match (flags.lower_inclusive(), flags.upper_inclusive()) {
            (false, false) => "()",
            (true, false) => "[)",
            (false, true) => "(]",
            (true, true) => "[]",
        };
        let kw = PyDict::new(py);
        kw.set_item("bounds", bounds)?;
        cls.call((lower, upper), Some(&kw))
    }
}

#[cfg(test)]
mod tests {
    use super::{Bounds, Failure};

    #[test]
    fn binary_range_header_precedes_endpoint_framing() {
        for flags in [0x20, 0x40, 0x80, 0x03, 0x09, 0x0A, 0x14] {
            assert!(matches!(Bounds::read(&[flags]), Err(Failure::Decoding(_))));
        }
        assert!(matches!(Bounds::read(&[1, 0]), Err(Failure::Protocol(_))));
        let empty = Bounds::read(&[1]).unwrap();
        assert!(empty.flags.is_empty());
        let unbounded = Bounds::read(&[0x18]).unwrap();
        assert!(!unbounded.flags.is_empty());
    }

    #[test]
    fn binary_range_header_distinguishes_unbounded_ends() {
        let lower = Bounds::read(&[0x12, 0, 0, 0, 1, 42]).unwrap();
        assert_eq!(lower.lower, Some([42].as_slice()));
        assert!(lower.upper.is_none());
        assert!(lower.flags.lower_inclusive());
        assert!(!lower.flags.upper_inclusive());
        assert_eq!(lower.flags.binary(true, false), 0x12);
        let upper = Bounds::read(&[0x0C, 0, 0, 0, 1, 42]).unwrap();
        assert_eq!(upper.upper, Some([42].as_slice()));
        assert!(upper.lower.is_none());
        assert!(!upper.flags.lower_inclusive());
        assert!(upper.flags.upper_inclusive());
        assert_eq!(upper.flags.binary(false, true), 0x0C);
    }
}
