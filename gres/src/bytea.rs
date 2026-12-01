//! PostgreSQL byte strings: snapshot Python buffers for input and decode nested server text output.
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyByteArray, PyBytes};

use crate::failure::Failure;

/// Immutable bytes can be read in place. A view may be signed, indirect, strided or writable;
/// let the built-in memoryview gather its bytes without invoking the exporter's `__bytes__`.
pub(crate) fn snapshot(value: &Bound<'_, PyAny>) -> PyResult<PyBackedBytes> {
    if let Ok(bytes) = value.cast_exact::<PyBytes>() {
        return Ok(bytes.clone().into());
    }
    if let Ok(bytes) = value.cast::<PyByteArray>() {
        return Ok(bytes.clone().into());
    }
    let view = crate::buffer::view(value).map_err(|err| {
        if err.is_instance_of::<PyTypeError>(value.py()) {
            let problem = Failure::Encoding("expected a one-byte buffer").python(false, false);
            problem.set_cause(value.py(), Some(err));
            problem
        } else {
            err
        }
    })?;
    if view.getattr("itemsize")?.extract::<usize>()? != 1 {
        return Err(Failure::Encoding("expected a one-byte buffer").python(false, false));
    }
    Ok(view.call_method0("tobytes")?.cast_into::<PyBytes>()?.into())
}

/// Decode either server output setting. The enclosing array or record has already removed its quoting.
pub(crate) fn parse_text(bytes: &[u8]) -> Result<Vec<u8>, Failure> {
    let invalid = || Failure::Decoding("invalid PostgreSQL bytea text");
    if let Some(hex) = bytes.strip_prefix(br"\x") {
        let (pairs, tail) = hex.as_chunks::<2>();
        if !tail.is_empty() {
            return Err(invalid());
        }
        return pairs
            .iter()
            .map(|&[a, b]| {
                let nibble = |x: u8| {
                    char::from(x)
                        .to_digit(16)
                        .map(|n| n as u8)
                        .ok_or_else(invalid)
                };
                Ok((nibble(a)? << 4) | nibble(b)?)
            })
            .collect();
    }
    let mut data = Vec::with_capacity(bytes.len());
    let mut rest = bytes;
    while let Some(at) = rest.iter().position(|&b| b == b'\\') {
        let (plain, escaped) = rest.split_at(at);
        data.extend_from_slice(plain);
        match escaped {
            [b'\\', b'\\', tail @ ..] => {
                data.push(b'\\');
                rest = tail;
            },
            [
                b'\\',
                a @ b'0'..=b'3',
                b @ b'0'..=b'7',
                c @ b'0'..=b'7',
                tail @ ..,
            ] => {
                data.push(
                    (a.wrapping_sub(b'0') << 6)
                        | (b.wrapping_sub(b'0') << 3)
                        | c.wrapping_sub(b'0'),
                );
                rest = tail;
            },
            _ => return Err(invalid()),
        }
    }
    data.extend_from_slice(rest);
    Ok(data)
}
