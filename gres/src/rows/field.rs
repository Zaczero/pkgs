//! Compiled leaf conversion inside a PostgreSQL container. A child plan supplies its own wire bytes; a scalar uses its catalog codec.
use std::borrow::Cow;

use bytes::BytesMut;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};

use super::{Codec, Value};
use crate::catalog::Entry;
use crate::failure::Failure;
/// Admit a known wire size before reserving or appending the payload.
pub(crate) fn admit_size(len: usize, limit: Option<u32>) -> Result<(), Failure> {
    if limit.is_some_and(|n| len > n as usize) {
        Err(Failure::Encoding("field exceeds max_value_bytes"))
    } else {
        Ok(())
    }
}
/// Return the remaining payload allowance after framing or appending part of a container.
pub(crate) fn remaining(limit: Option<u32>, used: usize) -> PyResult<Option<u32>> {
    limit
        .map(|n| {
            u32::try_from(used)
                .ok()
                .and_then(|u| n.checked_sub(u))
                .ok_or_else(|| {
                    Failure::Encoding("field exceeds max_value_bytes").python(false, false)
                })
        })
        .transpose()
}
/// Copy a complete segmented payload only after admitting its encoded byte length.
/// Neither the length prefix nor previously buffered fields consume this field's allowance.
pub(crate) fn append_payload<const N: usize>(
    out: &mut BytesMut,
    parts: [&[u8]; N],
    limit: Option<u32>,
) -> Result<(), Failure> {
    if let Some(limit) = limit {
        let mut remaining = limit as usize;
        for part in &parts {
            let Some(next) = remaining.checked_sub(part.len()) else {
                return Err(Failure::Encoding("field exceeds max_value_bytes"));
            };
            remaining = next;
        }
    }
    for part in parts {
        out.extend_from_slice(part);
    }
    Ok(())
}

impl Codec {
    pub(super) fn append_text(
        self,
        out: &mut BytesMut,
        text: &str,
        limit: Option<u32>,
    ) -> Result<(), Failure> {
        if let Self::Json(format) = self {
            append_payload(out, [format.prefix(), text.as_bytes()], limit)
        } else if matches!(self, Self::Xml) {
            append_payload(out, super::xml::utf8_parts(text).into(), limit)
        } else {
            append_payload(out, [text.as_bytes()], limit)
        }
    }
}

/// Encode while the caller still owns the Python value. Immutable text and bytes can be
/// read directly here; worker-side Bind instead needs a detached `Value`.
pub(crate) fn encode_python_binary(
    codec: Codec,
    value: &Bound<'_, PyAny>,
    out: &mut BytesMut,
    limit: Option<u32>,
    scratch: &mut (String, Vec<u8>),
    sent: bool,
) -> PyResult<()> {
    let error = |e: Failure| e.python(sent, false);
    if codec.json_document() {
        let mut append = |text: Cow<'_, str>| codec.append_text(out, &text, limit);
        return crate::json::with_document(value, &mut append)
            .or_else(|err| {
                super::numpy_item(value).map_or_else(
                    || Err(err),
                    |item| crate::json::with_document(&item, append),
                )
            })?
            .map_err(error);
    }
    if codec.text_payload()
        && !matches!(codec, Codec::Search(_))
        && let Ok(text) = value.cast_exact::<PyString>()
    {
        let text = text.to_str().map_err(|_| {
            Failure::Encoding("string contains an unpaired surrogate").python(false, false)
        })?;
        return codec.append_text(out, text, limit).map_err(error);
    }
    if matches!(codec, Codec::Bytea)
        && let Ok(bytes) = value.cast_exact::<PyBytes>()
    {
        return append_payload(out, [bytes.as_bytes()], limit).map_err(error);
    }
    if matches!(codec, Codec::Numeric)
        && let Some(n) = crate::numeric::exact_i64(value)
    {
        // The small-integer conversion is exact. Larger ints still go through Decimal,
        // which avoids Python's decimal string digit limit.
        crate::numeric::pack_digits(
            n.format_into(&mut std::fmt::NumBuffer::new()),
            0,
            &mut scratch.1,
        )
        .map_err(error)?;
        return append_payload(out, [&scratch.1], limit).map_err(error);
    }
    codec
        .encode_binary(&Value::extract(value, Some(codec))?, out, limit, scratch)
        .map_err(error)
}
#[derive(Clone, Copy)]
pub(crate) enum FieldCodec {
    Raw,
    Scalar { oid: u32, codec: Codec },
}
impl FieldCodec {
    pub(crate) fn compile(entry: Option<PyRef<'_, Entry>>) -> PyResult<Self> {
        let Some(e) = entry else {
            return Ok(Self::Raw);
        };
        let s = e
            .scalar
            .ok_or_else(|| Failure::Unsupported(e.oid).python(false, false))?;
        Ok(Self::Scalar {
            oid: s.oid,
            codec: s.codec().expect("catalog scalar"),
        })
    }
    pub(crate) const fn bytes(self) -> bool {
        matches!(
            self,
            Self::Raw
                | Self::Scalar {
                    codec: Codec::Bytea,
                    ..
                }
        )
    }
    pub(crate) fn binary(
        self,
        v: &Bound<'_, PyAny>,
        out: &mut BytesMut,
        scratch: &mut (String, Vec<u8>),
        limit: Option<u32>,
    ) -> PyResult<()> {
        match self {
            Self::Raw => append_payload(out, [v.cast::<PyBytes>()?.as_bytes()], limit)
                .map_err(|e| e.python(false, false))?,
            Self::Scalar { codec, .. } => {
                encode_python_binary(codec, v, out, limit, scratch, false)?;
            },
        }
        Ok(())
    }
    pub(crate) fn text<'a>(
        self,
        v: &'a Bound<'_, PyAny>,
        scratch: &'a mut String,
    ) -> PyResult<&'a [u8]> {
        match self {
            Self::Raw => Ok(v.cast::<PyBytes>()?.as_bytes()),
            Self::Scalar { oid, codec } => {
                scratch.clear();
                crate::literal::element_text(v, oid, Some(codec), scratch)?;
                Ok(scratch.as_bytes())
            },
        }
    }
    pub(crate) fn decode<'py>(
        self,
        py: Python<'py>,
        bytes: &[u8],
        binary: bool,
        exact: bool,
        convert: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Self::Scalar { codec, .. } = self
            && let Some((format, decoder)) = crate::json::JsonDecoder::for_field(codec, convert)
        {
            let text = if binary {
                format.text(bytes)
            } else {
                super::text::scalar_text(bytes)
            };
            return decoder.parse(py, text.map_err(|e| e.python(true, false))?);
        }
        let value = match self {
            Self::Raw => Ok(PyBytes::new(py, bytes).into_any()),
            Self::Scalar { oid, codec } => if binary {
                codec.decode_binary(bytes)
            } else {
                codec.decode_text(oid, bytes)
            }
            .map_err(|e| e.python(true, false))?
            .project(py, exact),
        }?;
        match convert {
            Some(f) => f.call1((value,)),
            None => Ok(value),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn oversized_payload_does_not_grow_the_wire_buffer() {
        let mut out = BytesMut::from(&b"previous"[..]);
        let capacity = out.capacity();
        let oversized = vec![1; capacity + 32];
        assert!(append_payload(&mut out, [b"v", &oversized], Some(1)).is_err());
        assert_eq!(out.capacity(), capacity);
        assert_eq!(&out[..], b"previous");
        append_payload(&mut out, [b"v", b"x"], Some(2)).unwrap();
        assert_eq!(&out[..], b"previousvx");
    }
}
