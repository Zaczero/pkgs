//! Render explicitly inlined scalar constants. Never treat a Python object's own representation as SQL.
mod arrays;
pub(crate) use arrays::element_text;

use crate::rows::bits::BitString;
use crate::rows::network::Network;
use crate::temporal::interval::Interval;
use crate::temporal::time::PgTime;
use crate::temporal::timestamp::{PgTimestamp, Timestamp};
mod deferred;
mod targets;
use std::fmt::Write as _;

pub(crate) use deferred::{Deferred, Destination, Hole, Input, Rendered, is_carrier, simple};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyString};
pub(crate) use targets::{LiteralChecks, LiteralTargets};

use crate::failure::Failure;

fn encoding(message: &'static str) -> PyErr {
    Failure::Encoding(message).python(false, false)
}

/// E-strings have the same escape semantics under both settings of standard_conforming_strings.
fn quoted(py: Python<'_>, out: &mut String, text: &str) -> PyResult<()> {
    // These are immutable UTF-8 bytes held alive by the caller, or a Rust string.
    let mut write = || crate::quote::sql(out, text);
    let result = if text.len() >= DETACH_LITERAL_BYTES {
        py.detach(write)
    } else {
        write()
    };
    result.map_err(encoding)
}

// Release the interpreter only for substantial escaping/expansion, not routine scalar literals.
const DETACH_LITERAL_BYTES: usize = 256 * 1024;

/// An explicit target consumes text through that type's PostgreSQL input routine. A buffer denotes
/// bytea, not arbitrary type-input bytes. Default float8 literals retain signed zero and infinities.
pub(crate) fn write(out: &mut String, value: &Bound<'_, PyAny>, typed: bool) -> PyResult<()> {
    out.push(' ');
    if value.is_none() {
        out.push_str("NULL");
    } else if let Ok(boolean) = value.cast::<PyBool>() {
        out.push_str(if boolean.is_true() { "TRUE" } else { "FALSE" });
    } else if let Ok(text) = value.cast::<PyString>() {
        quoted(
            value.py(),
            out,
            text.to_str()
                .map_err(|_| encoding("text literal requires UTF-8 without unpaired surrogates"))?,
        )?;
    } else if value.is_instance_of::<PyInt>() {
        // Call the built-in implementation, including for int subclasses. No user formatting hook.
        let decimal = value
            .py()
            .get_type::<PyInt>()
            .call_method1("__repr__", (value,))?;
        out.push_str(decimal.cast::<PyString>()?.to_str()?);
    } else if let Ok(float) = value.cast::<PyFloat>() {
        let number = float.value();
        out.push('\'');
        if number.is_infinite() {
            out.push_str(if number.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            });
        } else {
            write!(out, "{number:?}").expect("String formatting");
        }
        out.push('\'');
        if !typed {
            out.push_str("::pg_catalog.float8");
        }
    } else if let Ok(bytes) = value.cast::<PyBytes>() {
        bytes_literal(value.py(), out, bytes.as_bytes(), typed);
    } else if let Some(g) = crate::geometric::Geometry::extract(value) {
        quoted(value.py(), out, &g.to_string())?;
        if !typed {
            write!(out, "::pg_catalog.{}", g.kind().name()).expect("String formatting");
        }
    } else if let Ok(bits) = value.cast::<BitString>() {
        write!(out, "'{}'", bits.get()).expect("String formatting");
        if !typed {
            out.push_str("::pg_catalog.varbit");
        }
    } else if let Some(n) = Network::extract(value)? {
        write!(out, "'{n}'").expect("String formatting");
        if !typed {
            write!(out, "::pg_catalog.{}", n.kind().name()).expect("String formatting");
        }
    } else if let Some(t) = PgTimestamp::extract(value)? {
        write!(out, "'{}'", Timestamp::Finite(t)).expect("String formatting");
        if !typed {
            write!(out, "::pg_catalog.{}", t.kind().sql_name()).expect("String formatting");
        }
    } else if let Some(t) = PgTime::extract(value)? {
        write!(out, "'{t}'").expect("String formatting");
        if !typed {
            write!(out, "::pg_catalog.{}", t.kind().sql_name()).expect("String formatting");
        }
    } else if let Some(v) = Interval::extract(value, false)? {
        write!(out, "'{v}'").expect("String formatting");
        if !typed {
            out.push_str("::pg_catalog.interval");
        }
    } else if let Some(d) = crate::temporal::Date::extract(value, false)? {
        write!(out, "'{d}'").expect("String formatting");
        if !typed {
            out.push_str("::pg_catalog.date");
        }
    } else if let Some(number) = crate::numeric::DecimalText::extract(value, false)? {
        crate::numeric::literal(out, &number, typed);
    } else if let Some(id) = crate::rows::extract_uuid(value)? {
        write!(out, "'{id}'").expect("String formatting");
        if !typed {
            out.push_str("::pg_catalog.uuid");
        }
    } else if crate::json::with_explicit(value, |text| quoted(value.py(), out, &text))?
        .transpose()?
        .is_some()
    {
        if !typed {
            out.push_str("::pg_catalog.json");
        }
    } else {
        let bytes = crate::bytea::snapshot(value)?;
        bytes_literal(value.py(), out, &bytes, typed);
    }
    out.push(' ');
    Ok(())
}

/// Spell bytea's hex input, not the representation of a caller-selected binary type.
fn bytes_literal(py: Python<'_>, out: &mut String, bytes: &[u8], typed: bool) {
    // The source is immutable bytes or an owned buffer snapshot; no exporter runs here.
    let mut write = || bytea_into(out, bytes, typed);
    if bytes.len() >= DETACH_LITERAL_BYTES {
        py.detach(write);
    } else {
        write();
    }
}

fn bytea_into(out: &mut String, bytes: &[u8], typed: bool) {
    out.push_str("E'\\\\x");
    hex(out, bytes);
    out.push('\'');
    if !typed {
        out.push_str("::pg_catalog.bytea");
    }
}

fn hex(out: &mut String, bytes: &[u8]) {
    out.reserve(bytes.len().saturating_mul(2));
    let (chunks, rest) = bytes.as_chunks::<32>();
    let digit = |n: u8| {
        let base = if n < 10 { b'0' } else { b'a' - 10 };
        std::ascii::Char::from_u8(base.wrapping_add(n)).expect("hex digits are ASCII")
    };
    let pair = |byte: u8| [digit(byte >> 4), digit(byte & 15)];
    // Fixed-width digit pairs vectorize; use bounded scratch instead of a second String.
    for chunk in chunks {
        out.push_str(chunk.map(pair).as_flattened().as_str());
    }
    for &byte in rest {
        out.push_str(pair(byte).as_str());
    }
}

#[cfg(test)]
mod tests {
    use super::hex;

    #[test]
    fn hex_appends_chunk_and_tail() {
        let input = [
            0xE0, 0xE1, 0xE2, 0xE3, 0xE4, 0xE5, 0xE6, 0xE7, 0xE8, 0xE9, 0xEA, 0xEB, 0xEC, 0xED,
            0xEE, 0xEF, 0xF0, 0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8, 0xF9, 0xFA, 0xFB,
            0xFC, 0xFD, 0xFE, 0xFF, 0x0A,
        ];
        let mut out = "prefix λ:".to_owned();
        hex(&mut out, &input);
        assert_eq!(
            out,
            "prefix λ:e0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff0a"
        );
    }
}
