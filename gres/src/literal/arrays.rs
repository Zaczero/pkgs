//! PostgreSQL array text constants: the element's delimiter separates subarrays as well as leaves.
use std::fmt::Write as _;

use pyo3::prelude::*;
use pyo3::types::PyString;

use crate::array::{ArrayElement, ArrayInput};
use crate::rows::{Codec, Value};

/// Write an element's type-input text, not SQL syntax. Unimplemented element codecs accept
/// explicit PostgreSQL text only; JSON strings still mean JSON strings, not document source.
pub(crate) fn element_text(
    value: &Bound<'_, PyAny>,
    oid: u32,
    codec: Option<Codec>,
    out: &mut String,
) -> PyResult<()> {
    if !codec.is_some_and(Codec::json_document)
        && let Ok(text) = value.cast::<PyString>()
    {
        out.push_str(text.to_str()?);
        return Ok(());
    }
    let codec = codec.ok_or_else(|| {
        super::encoding("array element requires PostgreSQL text or a supported element codec")
    })?;
    let input = Value::extract(value, Some(codec))?;
    match (codec, input) {
        (Codec::Integer(kind), Value::Int(n)) => {
            kind.encode(n.into(), |_| ())
                .map_err(|e| e.python(false, false))?;
            write!(out, "{n}")
        },
        (Codec::Integer(kind), Value::UInt(n)) => {
            kind.encode(n.into(), |_| ())
                .map_err(|e| e.python(false, false))?;
            if oid == 3220 {
                write!(out, "{:X}/{:X}", n >> 32, n as u32)
            } else {
                write!(out, "{n}")
            }
        },
        (Codec::Json(_), Value::Text(v)) => {
            out.push_str(&v);
            Ok(())
        },
        (Codec::Mac(_), Value::Bytes(b)) => {
            super::hex(out, &b);
            Ok(())
        },
        (Codec::Bytea, Value::Bytes(b)) => {
            out.push_str("\\x");
            super::hex(out, &b);
            Ok(())
        },
        (Codec::Vector(_), Value::Vector(v)) => write!(out, "{v}"),
        (Codec::Sparse, Value::Sparse(v)) => write!(out, "{v}"),
        (Codec::Dense(_), Value::Dense(v)) => write!(out, "{v}"),
        (Codec::Hstore, Value::Hstore(h)) => {
            h.text(out);
            Ok(())
        },
        (Codec::BoundingBox(_), Value::BoundingBox(b)) => {
            b.text(out);
            Ok(())
        },
        (Codec::Geometry(_), Value::Geometry(v)) => write!(out, "{v}"),
        (Codec::Tid, Value::Tid(t)) => write!(out, "{t}"),
        (Codec::Bool, Value::Bool(b)) => write!(out, "{b}"),
        (Codec::Float4 | Codec::Float8, Value::Float(v)) => write!(out, "{v:?}"),
        (Codec::Numeric, Value::Decimal(d)) => {
            out.push_str(&d.0);
            Ok(())
        },
        (Codec::Interval, Value::Interval(v)) => write!(out, "{v}"),
        (Codec::Timestamp(_), Value::Timestamp(t)) => write!(out, "{t}"),
        (Codec::Bits, Value::Bits(b)) => write!(out, "{b}"),
        (Codec::Network(_), Value::Network(n)) => write!(out, "{n}"),
        (Codec::Time(_), Value::Time(t)) => write!(out, "{t}"),
        (Codec::Date, Value::Date(d)) => write!(out, "{d}"),
        (Codec::Uuid, Value::Uuid(id)) => write!(out, "{id}"),
        _ => {
            return Err(super::encoding(
                "incompatible PostgreSQL array literal element",
            ));
        },
    }
    .expect("String formatting");
    Ok(())
}
/// Return whether PostgreSQL must interpret an unquoted NULL token when parsing this constant.
pub(super) fn write(
    out: &mut String,
    value: &Bound<'_, PyAny>,
    element: &ArrayElement,
) -> PyResult<bool> {
    let input = ArrayInput::admit(value, element.tuple_axes)?;
    let mut writer = crate::array::write::TextWriter::new(&input, element.wire.delimiter, None)?;
    let mut scratch = String::new();
    input.visit(|v| {
        if v.is_none() {
            writer.push(None)?;
        } else {
            scratch.clear();
            match super::Input::admit(v.clone())? {
                super::Input::Labelled { name, text } => {
                    if name != *element.name {
                        return Err(super::encoding("PgValue type does not match array element"));
                    }
                    scratch.push_str(&text);
                },
                super::Input::Native(_) => {
                    element_text(v, element.wire.base, element.wire.codec(), &mut scratch)?;
                },
            }
            writer.push(Some(&scratch))?;
        }
        Ok(())
    })?;
    let nulls = writer.nulls;
    super::quoted(value.py(), out, &writer.finish())?;
    Ok(nulls)
}
