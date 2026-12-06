//! Choose one parameter format per array from qualified opaque element payloads. Never transcode them.
use bytes::{BufMut as _, BytesMut};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString, PyType};

use super::write::{TextWriter, binary_header, finish_binary};
use super::{ArrayElement, ArrayInput, input_error};
use crate::rows::field::remaining;

enum Writer<'a> {
    Binary(BytesMut, Option<u32>),
    Text(TextWriter<'a>),
}
impl<'a> Writer<'a> {
    fn new(
        input: &'a ArrayInput<'_>,
        element: &ArrayElement,
        binary: bool,
        limit: Option<u32>,
    ) -> PyResult<Self> {
        if binary && !element.io.binary_input || !binary && !element.io.text_input {
            return Err(
                crate::failure::Failure::Unsupported(element.wire.declared).python(false, false)
            );
        }
        Ok(if binary {
            {
                let out = binary_header(input, element.wire.declared, limit, None, true)?;
                remaining(limit, out.len())?;
                Self::Binary(out, limit)
            }
        } else {
            Self::Text(TextWriter::new(input, element.wire.delimiter, limit)?)
        })
    }
    fn push(&mut self, data: Option<&Bound<'_, PyAny>>) -> PyResult<()> {
        match self {
            Self::Binary(out, limit) => {
                if let Some(data) = data {
                    let bytes = data
                        .cast::<PyBytes>()
                        .map_err(|_| {
                            input_error("binary array input requires binary PgValue elements")
                        })?
                        .as_bytes();
                    remaining(
                        *limit,
                        out.len().saturating_add(4).saturating_add(bytes.len()),
                    )?;
                    out.put_i32(
                        i32::try_from(bytes.len())
                            .map_err(|_| input_error("array element exceeds wire length"))?,
                    );
                    out.extend_from_slice(bytes);
                } else {
                    remaining(*limit, out.len().saturating_add(4))?;
                    out.put_i32(-1);
                }
            },
            Self::Text(out) => out.push(
                data.map(|d| {
                    d.cast::<PyString>()
                        .map_err(|_| {
                            input_error("cannot mix text and binary PgValue elements in one array")
                        })?
                        .to_str()
                })
                .transpose()?,
            )?,
        }
        Ok(())
    }
}
/// A leading run of NULLs does not choose a format. Once a non-NULL element selects one,
/// write that prefix and continue in final wire order, checking each remaining element once.
pub(super) fn encode<'py>(
    element: &ArrayElement,
    value: &Bound<'py, PyAny>,
    carrier: &Bound<'py, PyType>,
    binary_only: bool,
    limit: Option<u32>,
) -> PyResult<(Bound<'py, PyAny>, bool, bool)> {
    let input = ArrayInput::admit(value, element.tuple_axes)?;
    input.visit(|_| Ok(()))?;
    let mut writer = if binary_only {
        Some(Writer::new(&input, element, true, limit)?)
    } else {
        None
    };
    let mut leading = 0_usize;
    let mut null = false;
    input.visit(|v| {
        if v.is_none() {
            null = true;
            if let Some(w) = &mut writer {
                w.push(None)?;
            } else {
                leading = leading.wrapping_add(1);
            }
            return Ok(());
        }
        if !v.is_instance(carrier)?
            || v.getattr(pyo3::intern!(v.py(), "type"))?
                .getattr(pyo3::intern!(v.py(), "parts"))?
                .extract::<(String, String)>()?
                != *element.name
        {
            return Err(input_error(
                "opaque array element requires PgValue of the declared element type",
            ));
        }
        let data = v.getattr(pyo3::intern!(v.py(), "data"))?;
        if writer.is_none() {
            let mut w = Writer::new(&input, element, data.is_instance_of::<PyBytes>(), limit)?;
            for _ in 0..leading {
                w.push(None)?;
            }
            writer = Some(w);
        }
        writer.as_mut().expect("selected writer").push(Some(&data))
    })?;
    let writer = if let Some(w) = writer {
        w
    } else {
        let mut w = Writer::new(&input, element, element.io.binary_input, limit)?;
        for _ in 0..leading {
            w.push(None)?;
        }
        w
    };
    Ok(match writer {
        Writer::Binary(mut out, _) => {
            finish_binary(&mut out, null);
            (PyBytes::new(value.py(), &out).into_any(), true, false)
        },
        Writer::Text(out) => (
            PyString::new(value.py(), &out.finish()).into_any(),
            false,
            null,
        ),
    })
}
