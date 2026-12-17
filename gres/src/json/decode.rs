//! Decode borrowed UTF-8 directly to Python JSON values, before any adapter or column conversion.
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::simd::cmp::{SimdPartialEq as _, SimdPartialOrd as _};
use std::simd::u8x16;

use pyo3::IntoPyObjectExt as _;
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyUnicodeEncodeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyInt, PyList, PyString};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::numeric::finite_float;

/// Also callable from the array, record and adapter pipelines, where text
/// may already be a Python object. No state is shared between documents.
#[pyclass(frozen, immutable_type, module = "gres._lib")]
pub(crate) struct JsonDecoder {
    fallback: Py<PyAny>,
}

#[pymethods]
impl JsonDecoder {
    #[new]
    const fn new(fallback: Py<PyAny>) -> Self {
        Self { fallback }
    }

    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.fallback)
    }

    #[pyo3(signature=(text, /))]
    fn __call__<'py>(&self, text: &Bound<'py, PyString>) -> PyResult<Bound<'py, PyAny>> {
        let py = text.py();
        match text.to_str() {
            Ok(source) => self.parse(py, source),
            Err(error) if error.is_instance_of::<PyUnicodeEncodeError>(py) => {
                self.fallback.bind(py).call1((text,))
            },
            Err(error) => Err(error),
        }
    }
}

impl JsonDecoder {
    /// Arrays and records still own their wire buffers during projection.
    /// Only the uncomposed built-in decoder can consume UTF-8 directly.
    pub(crate) fn for_field<'a>(
        codec: crate::rows::Codec,
        convert: Option<&'a Bound<'_, PyAny>>,
    ) -> Option<(crate::json::Format, &'a Self)> {
        let crate::rows::Codec::Json(format) = codec else {
            return None;
        };
        Some((format, convert?.cast_exact::<Self>().ok()?.get()))
    }

    pub(crate) fn parse<'py>(&self, py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyAny>> {
        match Reader::parse(py, text) {
            Ok(value) => Ok(value),
            Err(Stop::Fallback) => self.fallback.bind(py).call1((text,)),
            Err(Stop::Python(error)) => Err(error),
        }
    }
}

/// Retry only a pure parse, never a Python allocation failure.
enum Stop {
    Fallback,
    Python(PyErr),
}

impl From<PyErr> for Stop {
    fn from(error: PyErr) -> Self {
        Self::Python(error)
    }
}
impl From<serde_json::Error> for Stop {
    fn from(_: serde_json::Error) -> Self {
        Self::Fallback
    }
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

enum Keys<'a, 'py> {
    Few(Vec<(Cow<'a, str>, Bound<'py, PyString>)>),
    Many(HashMap<Cow<'a, str>, Bound<'py, PyString>>),
}

struct Reader<'a, 'py> {
    rest: &'a str,
    py: Python<'py>,
    next_check: usize,
    items: Vec<Bound<'py, PyAny>>,
    keys: Keys<'a, 'py>,
    key_limit: usize,
}

impl<'a, 'py> Reader<'a, 'py> {
    // Let other Python threads run during large documents, without a clock
    // read or interpreter round trip on every element. A single token is atomic.
    const CHECK_BYTES: usize = 128 * 1024;

    fn parse(py: Python<'py>, text: &'a str) -> Result<Bound<'py, PyAny>, Stop> {
        let mut reader = Self {
            rest: text,
            py,
            next_check: text.len().saturating_sub(Self::CHECK_BYTES),
            items: Vec::new(),
            keys: Keys::Few(Vec::new()),
            // Make room for wide repeated rows, without duplicating a
            // document-sized dictionary for a stream of unrelated names.
            key_limit: (text.len() / 256).max(512),
        };
        let value = reader.value(0)?;
        reader.whitespace();
        if reader.rest.is_empty() {
            Ok(value)
        } else {
            Err(Stop::Fallback)
        }
    }

    const fn whitespace(&mut self) {
        while let Some(b' ' | b'\n' | b'\r' | b'\t') = self.rest.as_bytes().first() {
            self.rest = self.rest.split_at(1).1;
        }
    }

    fn take(&mut self, token: char) -> bool {
        self.whitespace();
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }

    fn text(&mut self) -> Result<Cow<'a, str>, Stop> {
        self.whitespace();
        let input = self.rest.strip_prefix('"').ok_or(Stop::Fallback)?;
        if let Some((text, rest)) = plain_string(input) {
            self.rest = rest;
            return Ok(Cow::Borrowed(text));
        }
        let mut parser = serde_json::Deserializer::from_str(self.rest);
        let Text(text) = Text::deserialize(&mut parser)?;
        let consumed = parser.into_iter::<serde::de::IgnoredAny>().byte_offset();
        self.rest = self.rest.split_at(consumed).1;
        Ok(text)
    }

    fn key(&mut self, text: Cow<'a, str>) -> Result<Bound<'py, PyString>, Stop> {
        // Most lists of records reuse a few keys. Never intern arbitrary
        // object names or retain the document beyond this parse.
        let keys = match &mut self.keys {
            Keys::Few(keys) => {
                if let Some((_, key)) = keys.iter().find(|(name, _)| *name == text) {
                    return Ok(key.clone());
                }
                let key = PyString::from_bytes(self.py, text.as_bytes())?;
                keys.push((text, key.clone()));
                if keys.len() > 8 {
                    self.keys = Keys::Many(std::mem::take(keys).into_iter().collect());
                }
                return Ok(key);
            },
            Keys::Many(keys) => keys,
        };
        let full = keys.len() >= self.key_limit;
        match keys.entry(text) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                let key = PyString::from_bytes(self.py, entry.key().as_bytes())?;
                if !full {
                    entry.insert(key.clone());
                }
                Ok(key)
            },
        }
    }

    fn value(&mut self, depth: u8) -> Result<Bound<'py, PyAny>, Stop> {
        self.whitespace();
        let py = self.py;
        if self.rest.len() < self.next_check {
            self.next_check = self.rest.len().saturating_sub(Self::CHECK_BYTES);
            py.detach(|| ());
            py.check_signals()?;
        }
        match self.rest.as_bytes().first() {
            // Bound native recursion, not the accepted document depth.
            Some(b'[' | b'{') if depth >= 32 => Err(Stop::Fallback),
            Some(b'[') => {
                self.rest = self.rest.split_at(1).1;
                // Transfer a batch of owned references into an exact-sized list,
                // avoiding per-item refcount and lock traffic. Bound staging
                // across all active arrays; append the tail of longer ones.
                let start = self.items.len();
                let mut tail = None;
                if !self.take(']') {
                    loop {
                        let value = self.value(depth.wrapping_add(1))?;
                        if let Some(list) = &tail {
                            PyListMethods::append(list, value)?;
                        } else if self.items.len() < 4096 {
                            self.items.push(value);
                        } else {
                            let list = PyList::new(py, self.items.drain(start..))?;
                            list.append(value)?;
                            tail = Some(list);
                        }
                        if !self.take(',') {
                            break;
                        }
                    }
                    if !self.take(']') {
                        return Err(Stop::Fallback);
                    }
                }
                match tail {
                    Some(list) => Ok(list.into_any()),
                    None => Ok(PyList::new(py, self.items.drain(start..))?.into_any()),
                }
            },
            Some(b'{') => self.object(depth),
            Some(b'"') => {
                let text = self.text()?;
                Ok(PyString::from_bytes(py, text.as_bytes())?.into_any())
            },
            Some(b't') if self.rest.starts_with("true") => {
                self.rest = self.rest.split_at(4).1;
                Ok(true.into_bound_py_any(py)?)
            },
            Some(b'f') if self.rest.starts_with("false") => {
                self.rest = self.rest.split_at(5).1;
                Ok(false.into_bound_py_any(py)?)
            },
            Some(b'n') if self.rest.starts_with("null") => {
                self.rest = self.rest.split_at(4).1;
                Ok(py.None().into_bound(py))
            },
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(Stop::Fallback),
        }
    }

    fn number(&mut self) -> Result<Bound<'py, PyAny>, Stop> {
        let py = self.py;
        if let Some((n, rest)) = integer(self.rest) {
            self.rest = rest;
            return Ok(n.into_bound_py_any(py)?);
        }
        // Keep the validated token: deserialize_any rounds large integers
        // and turns -0 into a float. JSONB can expand exponents into integers.
        let mut parser = serde_json::Deserializer::from_str(self.rest);
        let token = <&RawValue>::deserialize(&mut parser)?.get();
        self.rest = self.rest.split_at(token.len()).1;
        if !token.contains(['.', 'e', 'E']) {
            if let Ok(n) = token.parse::<i128>() {
                return Ok(n.into_bound_py_any(py)?);
            }
            return python_integer(py, token);
        }
        let n = finite_float(token).ok_or(Stop::Fallback)?;
        Ok(n.into_bound_py_any(py)?)
    }

    fn object(&mut self, depth: u8) -> Result<Bound<'py, PyAny>, Stop> {
        let py = self.py;
        self.rest = self.rest.split_at(1).1;
        let result = PyDict::new(py);
        if !self.take('}') {
            loop {
                let text = self.text()?;
                let key = if depth == 0 {
                    PyString::from_bytes(py, text.as_bytes())?
                } else {
                    self.key(text)?
                };
                if !self.take(':') {
                    return Err(Stop::Fallback);
                }
                result.set_item(key, self.value(depth.wrapping_add(1))?)?;
                if !self.take(',') {
                    break;
                }
            }
            if !self.take('}') {
                return Err(Stop::Fallback);
            }
        }
        Ok(result.into_any())
    }
}

/// A quote before any escape or control ends a borrowed string. Blocks
/// needn't be UTF-8 aligned: every possible stopping byte is ASCII.
fn plain_string(input: &str) -> Option<(&str, &str)> {
    let mut bytes = input.as_bytes();
    let i = loop {
        let Some((chunk, rest)) = bytes.split_first_chunk::<16>() else {
            break bytes
                .iter()
                .position(|b| matches!(b, b'"' | b'\\' | 0..=31))?;
        };
        let v = u8x16::from_array(*chunk);
        let stop = v.simd_eq(u8x16::splat(b'"'))
            | v.simd_eq(u8x16::splat(b'\\'))
            | v.simd_lt(u8x16::splat(32));
        if let Some(i) = stop.first_set() {
            break i;
        }
        bytes = rest;
    };
    let pos = input.len().wrapping_sub(bytes.len()).wrapping_add(i);
    let (text, rest) = input.split_at_checked(pos)?;
    Some((text, rest.strip_prefix('"')?))
}

fn python_integer<'py>(py: Python<'py>, text: &str) -> Result<Bound<'py, PyAny>, Stop> {
    // Even when the interpreter digit limit is disabled, huge int(str)
    // may call Python's _pylong. Don't run it speculatively on a duplicate.
    if text.len() > 512 {
        return Err(Stop::Fallback);
    }
    let text = PyString::from_bytes(py, text.as_bytes())?;
    py.get_type::<PyInt>().call1((text,)).map_err(|err| {
        if err.is_instance_of::<PyValueError>(py) {
            Stop::Fallback
        } else {
            Stop::Python(err)
        }
    })
}

// Small integers dominate many JSONB columns. A decimal point, exponent,
// overflow or an invalid prefix leaves the original token to serde_json.
fn integer(text: &str) -> Option<(i64, &str)> {
    let negative = text.starts_with('-');
    let digits = text.split_at(usize::from(negative)).1;
    let [first @ b'0'..=b'9', rest @ ..] = digits.as_bytes() else {
        return None;
    };
    let mut value = i64::from(first.wrapping_sub(b'0'));
    let mut len = 1_usize;
    if value != 0 {
        for digit in rest {
            if !digit.is_ascii_digit() {
                break;
            }
            value = value
                .checked_mul(10)?
                .checked_add(i64::from(digit.wrapping_sub(b'0')))?;
            len = len.wrapping_add(1);
        }
    }
    let rest = digits.split_at(len).1;
    if matches!(
        rest.as_bytes().first(),
        Some(b'.' | b'e' | b'E' | b'0'..=b'9')
    ) {
        return None;
    }
    Some((
        if negative {
            value.checked_neg()?
        } else {
            value
        },
        rest,
    ))
}
