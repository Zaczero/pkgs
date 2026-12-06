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
    let mut write = || quote_into(out, text);
    let result = if text.len() >= DETACH_LITERAL_BYTES {
        py.detach(write)
    } else {
        write()
    };
    result.map_err(encoding)
}

// Release the interpreter only for substantial escaping/expansion, not routine scalar literals.
const DETACH_LITERAL_BYTES: usize = 256 * 1024;

fn quote_into(out: &mut String, text: &str) -> Result<(), &'static str> {
    if text.as_bytes().contains(&0) {
        return Err("PostgreSQL text literals cannot contain NUL");
    }
    out.push_str("E'");
    for c in text.chars() {
        match c {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out.push('\'');
    Ok(())
}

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
    } else if let Some(text) = crate::json::explicit(value)? {
        quoted(value.py(), out, &text)?;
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
    for &b in bytes {
        for nibble in [b >> 4, b & 15] {
            out.push(char::from_digit(u32::from(nibble), 16).expect("hexadecimal digit"));
        }
    }
}
