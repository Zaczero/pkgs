//! PostgreSQL json/jsonb input and wire framing. Only Python row consumers parse a JSON tree.
mod decode;

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::Write as _;

pub(crate) use decode::JsonDecoder;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyIterator, PyList, PyString, PyTuple,
    PyType,
};

use crate::failure::{Failure, label_input};
use crate::numeric::DecimalText;

#[derive(Clone, Copy)]
pub(crate) enum Format {
    Json,
    Jsonb,
    JsonPath,
}
impl Format {
    pub(crate) fn text(self, wire: &[u8]) -> Result<&str, Failure> {
        let bytes = match self {
            Self::Json => wire,
            Self::JsonPath => wire
                .strip_prefix(self.prefix())
                .ok_or(Failure::Protocol("unsupported jsonpath wire version"))?,
            Self::Jsonb => wire
                .strip_prefix(self.prefix())
                .ok_or(Failure::Protocol("unsupported jsonb wire version"))?,
        };
        str::from_utf8(bytes)
            .map_err(|_| Failure::Protocol("invalid UTF-8 in PostgreSQL JSON payload"))
    }
    pub(crate) const fn prefix(self) -> &'static [u8] {
        match self {
            Self::Json => &[],
            Self::Jsonb | Self::JsonPath => &[1],
        }
    }
}
fn encoding(message: &'static str) -> PyErr {
    Failure::Encoding(message).python(false, false)
}

/// Recognize explicit encoding intent without evaluating user string representations.
fn with_explicit<T>(
    value: &Bound<'_, PyAny>,
    mut consume: impl FnMut(Cow<'_, str>) -> T,
) -> PyResult<Option<T>> {
    static WRAPPER: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static DOCUMENT: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let py = value.py();
    if value.is_instance(DOCUMENT.import(py, "gres._json", "JsonDocument")?)? {
        return Ok(Some(consume(Cow::Borrowed(
            value
                .getattr(pyo3::intern!(py, "text"))?
                .cast::<PyString>()?
                .to_str()?,
        ))));
    }
    if value.is_instance(WRAPPER.import(py, "gres._json", "Json")?)? {
        return Ok(Some(consume(Cow::Owned(encode(
            value.getattr(pyo3::intern!(py, "value"))?,
        )?))));
    }
    Ok(None)
}
#[expect(
    clippy::redundant_closure_for_method_calls,
    reason = "Cow::into_owned as a method item fixes the input lifetime; this callback is higher-ranked"
)]
pub(crate) fn explicit(value: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    with_explicit(value, |text| text.into_owned())
}
/// Text of a json or jsonb parameter. A Python `str` is JSON text, which PostgreSQL parses,
/// as in other PostgreSQL drivers; wrap it in `Json` to send a JSON string value instead.
#[expect(
    clippy::redundant_closure_for_method_calls,
    reason = "Cow::into_owned as a method item fixes the input lifetime; this callback is higher-ranked"
)]
pub(crate) fn document(value: &Bound<'_, PyAny>) -> PyResult<String> {
    with_document(value, |text| text.into_owned())
}

/// Keep the UTF-8 owner alive while its text is consumed. In particular, do not allocate a
/// Rust string just to append an existing JSON source to a binary field.
pub(crate) fn with_document<T>(
    value: &Bound<'_, PyAny>,
    mut consume: impl FnMut(Cow<'_, str>) -> T,
) -> PyResult<T> {
    if let Ok(text) = value.cast_exact::<PyString>() {
        return Ok(consume(Cow::Borrowed(text.to_str()?)));
    }
    if let Ok(bytes) = value.cast_exact::<PyBytes>() {
        return Ok(consume(Cow::Borrowed(source_bytes(bytes.as_bytes())?)));
    }
    if let Some(text) = with_explicit(value, &mut consume)? {
        return Ok(text);
    }
    if let Ok(text) = value.cast::<PyString>() {
        return Ok(consume(Cow::Borrowed(text.to_str()?)));
    }
    // UTF-8 JSON source, as serializers such as orjson return it.
    if value.is_instance_of::<PyBytes>() || value.is_instance_of::<PyByteArray>() {
        return Ok(consume(Cow::Borrowed(source_bytes(
            &crate::bytea::snapshot(value)?,
        )?)));
    }
    Ok(consume(Cow::Owned(encode(value.clone())?)))
}
fn source_bytes(bytes: &[u8]) -> PyResult<&str> {
    str::from_utf8(bytes).map_err(|_| encoding("JSON bytes must be UTF-8 text"))
}
fn string(out: &mut String, value: &Bound<'_, PyString>) -> PyResult<()> {
    static QUOTE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let py = value.py();
    let quote = QUOTE.get_or_try_init(py, || {
        py.import("_json")?
            .getattr(pyo3::intern!(py, "encode_basestring_ascii"))
            .map(Bound::unbind)
    })?;
    out.push_str(
        quote
            .bind(py)
            .call1((value,))?
            .cast::<PyString>()?
            .to_str()?,
    );
    Ok(())
}
/// Plain sources and exact built-in trees can be encoded ahead of the server receipt.
/// Defer explicit carriers and Python-defined values, including those nested in a tree.
pub(crate) fn group_document(value: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    if let Ok(text) = value.cast_exact::<PyString>() {
        return text.to_str().map(|text| Some(text.to_owned()));
    }
    if let Ok(bytes) = value.cast_exact::<PyBytes>() {
        return source_bytes(bytes.as_bytes()).map(|text| Some(text.to_owned()));
    }
    encode_tree::<true>(value.clone())
}

/// Keep only ancestor iterators, not a parallel copy of the tree. The active set distinguishes
/// cycles from an ordinary repeated child. Iteration and Decimal conversion run on the caller.
pub(crate) fn encode(root: Bound<'_, PyAny>) -> PyResult<String> {
    encode_tree::<false>(root).map(|text| text.expect("ordinary JSON encoding never defers"))
}

fn encode_tree<const GROUP: bool>(root: Bound<'_, PyAny>) -> PyResult<Option<String>> {
    struct Frame<'py> {
        owner: Bound<'py, PyAny>,
        iter: Bound<'py, PyIterator>,
        object: bool,
        first: bool,
    }
    let py = root.py();
    let mut stack: Vec<Frame<'_>> = Vec::new();
    let mut active = HashSet::new();
    let mut current = Some(root);
    let mut out = String::new();
    loop {
        if let Some(value) = current.take() {
            if GROUP
                && !(value.is_none()
                    || value.is_exact_instance_of::<PyBool>()
                    || value.is_exact_instance_of::<PyString>()
                    || value.is_exact_instance_of::<PyInt>()
                    || value.is_exact_instance_of::<PyFloat>()
                    || value.is_exact_instance_of::<PyDict>()
                    || value.is_exact_instance_of::<PyList>()
                    || value.is_exact_instance_of::<PyTuple>())
            {
                return Ok(None);
            }
            if value.is_none() {
                out.push_str("null");
            } else if let Ok(v) = value.cast::<PyBool>() {
                out.push_str(if v.is_true() { "true" } else { "false" });
            } else if let Ok(v) = value.cast::<PyString>() {
                string(&mut out, v)?;
            } else if value.is_instance_of::<PyInt>() {
                // Decimal(int) preserves unbounded integers without calling user formatting hooks.
                if let Ok(n) = value.extract::<i64>() {
                    write!(out, "{n}").expect("String formatting");
                } else {
                    out.push_str(&DecimalText::extract(&value, true)?.expect("integer").0);
                }
            } else if let Ok(v) = value.cast::<PyFloat>() {
                let n = v.value();
                if !n.is_finite() {
                    return Err(encoding("JSON numbers must be finite"));
                }
                write!(out, "{n:?}").expect("String formatting");
            } else if value.is_instance_of::<PyDict>()
                || value.is_instance_of::<PyList>()
                || value.is_instance_of::<PyTuple>()
            {
                if !active.insert(value.as_ptr()) {
                    return Err(encoding("circular JSON container"));
                }
                let object = value.is_instance_of::<PyDict>();
                let iter = if object {
                    py.get_type::<PyDict>()
                        .call_method1(pyo3::intern!(py, "items"), (&value,))?
                        .try_iter()?
                } else if value.is_exact_instance_of::<PyList>()
                    || value.is_exact_instance_of::<PyTuple>()
                {
                    value.try_iter()?
                } else if value.is_instance_of::<PyList>() {
                    py.get_type::<PyList>()
                        .call_method1(pyo3::intern!(py, "__iter__"), (&value,))?
                        .cast_into()?
                } else {
                    py.get_type::<PyTuple>()
                        .call_method1(pyo3::intern!(py, "__iter__"), (&value,))?
                        .cast_into()?
                };
                out.push(if object { '{' } else { '[' });
                stack.push(Frame {
                    owner: value,
                    iter,
                    object,
                    first: true,
                });
            } else if let Some(decimal) = DecimalText::extract(&value, false)? {
                if decimal.0.ends_with("Infinity") || decimal.0 == "NaN" {
                    return Err(encoding("JSON numbers must be finite"));
                }
                out.push_str(&decimal.0);
            } else {
                // Parameter metadata identifies the outer input, not a nested leaf.
                return Err(label_input(encoding("unsupported JSON value"), py, |_| {
                    Ok(value.get_type().name()?.to_string_lossy().into_owned())
                }));
            }
        }
        let Some(frame) = stack.last_mut() else {
            return Ok(Some(out));
        };
        if let Some(item) = frame.iter.next().transpose()? {
            if !std::mem::take(&mut frame.first) {
                out.push(',');
            }
            if frame.object {
                let pair = item.cast::<PyTuple>()?;
                let key = pair.get_borrowed_item(0)?;
                if GROUP && !key.is_exact_instance_of::<PyString>() {
                    return Ok(None);
                }
                let key = key
                    .cast::<PyString>()
                    .map_err(|_| encoding("JSON object keys must be strings"))?;
                string(&mut out, &key)?;
                out.push(':');
                current = Some(pair.get_borrowed_item(1)?.to_owned());
            } else {
                current = Some(item);
            }
        } else {
            out.push(if frame.object { '}' } else { ']' });
            active.remove(&frame.owner.as_ptr());
            stack.pop();
        }
    }
}
