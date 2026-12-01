//! PostgreSQL hstore pairs are UTF-8 strings. SQL NULL, a missing key, an empty string and a key with a null value are distinct.
use bytes::{BufMut as _, BytesMut};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyMapping};

use super::Fields;
use crate::failure::Failure;

/// An owned snapshot; no mapping callbacks run once the request leaves the calling task.
pub(crate) struct Hstore(Vec<(String, Option<String>)>);
impl Hstore {
    /// Count framing and string lengths only; stop as soon as the allowance is exhausted.
    pub(crate) fn remaining_after(&self, allowance: usize) -> Option<usize> {
        self.0
            .iter()
            .try_fold(allowance.checked_sub(4)?, |left, (k, v)| {
                left.checked_sub(8)?
                    .checked_sub(k.len())?
                    .checked_sub(v.as_ref().map_or(0, String::len))
            })
    }

    pub(crate) fn bind(v: &Bound<'_, PyAny>) -> PyResult<Self> {
        let bad = || {
            Failure::Encoding("hstore requires a mapping of string keys to string or None values")
                .python(false, false)
        };
        let mut entries = Vec::with_capacity(v.len().map_err(|_| bad())?);
        if let Ok(d) = v.cast::<PyDict>() {
            for (k, v) in d.iter() {
                entries.push((
                    k.extract().map_err(|_| bad())?,
                    v.extract().map_err(|_| bad())?,
                ));
            }
        } else {
            let map = v.cast::<PyMapping>().map_err(|_| bad())?;
            let items = map.items()?;
            for item in items.try_iter()? {
                entries.push(item?.extract().map_err(|_| bad())?);
            }
        }
        Ok(Self(entries))
    }
    pub(crate) fn binary(&self, out: &mut BytesMut, limit: Option<u32>) -> Result<(), Failure> {
        fn len(n: usize) -> Result<i32, Failure> {
            i32::try_from(n).map_err(|_| Failure::Encoding("hstore exceeds wire field size"))
        }
        if let Some(n) = limit {
            let mut size = 4_usize;
            for (k, v) in &self.0 {
                size = size
                    .saturating_add(8)
                    .saturating_add(k.len())
                    .saturating_add(v.as_ref().map_or(0, String::len));
                super::field::admit_size(size, Some(n))?;
            }
            super::field::admit_size(size, Some(n))?;
        }
        out.put_i32(len(self.0.len())?);
        for (key, value) in &self.0 {
            pair(key, value.as_deref(), &mut |b| out.extend_from_slice(b))?;
        }
        Ok(())
    }
    pub(crate) fn unpack(data: &[u8]) -> Result<Self, Failure> {
        let mut pairs = Vec::new();
        visit(data, |k, v| {
            pairs.push((k.into(), v.map(str::to_owned)));
            Ok(())
        })?;
        Ok(Self(pairs))
    }
    pub(crate) fn parse(data: &[u8]) -> Result<Self, Failure> {
        let mut v = Vec::new();
        visit_text(data, |k, val| {
            v.push((k.into(), val.map(str::to_owned)));
            Ok(())
        })?;
        Ok(Self(v))
    }
    pub(crate) fn text(&self, out: &mut String) {
        fn quoted(v: &str, out: &mut String) {
            out.push('"');
            for c in v.chars() {
                if matches!(c, '"' | '\\') {
                    out.push('\\');
                }
                out.push(c);
            }
            out.push('"');
        }
        for (i, (k, v)) in self.0.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            quoted(k, out);
            out.push_str("=>");
            if let Some(v) = v {
                quoted(v, out);
            } else {
                out.push_str("NULL");
            }
        }
    }
}
/// Stream a server payload directly into row or Arrow ownership.
pub(crate) fn visit<'a>(
    data: &'a [u8],
    mut put: impl FnMut(&'a str, Option<&'a str>) -> Result<(), Failure>,
) -> Result<(), Failure> {
    let mut f = Fields(data);
    let bad = || Failure::Protocol("invalid hstore frame");
    let n = f.oid()? as usize;
    if n > f.0.len() / 8 {
        return Err(bad());
    }
    for _ in 0..n {
        let key = f.value()?.ok_or_else(bad)?;
        let value = f.value()?;
        put(
            str::from_utf8(key).map_err(|_| bad())?,
            value.map(str::from_utf8).transpose().map_err(|_| bad())?,
        )?;
    }
    f.finish()
}
impl<'py> IntoPyObject<'py> for Hstore {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let d = PyDict::new(py);
        for (k, v) in self.0 {
            d.set_item(k, v)?;
        }
        Ok(d)
    }
}
/// Encode one key/value pair. hstore's receiver treats NUL as a string terminator on some servers.
pub(crate) fn pair(
    key: &str,
    value: Option<&str>,
    put: &mut impl FnMut(&[u8]),
) -> Result<(), Failure> {
    for s in [Some(key), value] {
        if let Some(s) = s {
            if s.as_bytes().contains(&0) {
                return Err(Failure::Encoding("hstore strings cannot contain NUL"));
            }
            put(&i32::try_from(s.len())
                .map_err(|_| Failure::Encoding("hstore string exceeds wire limit"))?
                .to_be_bytes());
            put(s.as_bytes());
        } else {
            put(&(-1_i32).to_be_bytes());
        }
    }
    Ok(())
}
/// Parse only canonical hstore_out text: keys and non-null values are quoted, NULL is unquoted.
pub(crate) fn visit_text(
    data: &[u8],
    mut put: impl FnMut(&str, Option<&str>) -> Result<(), Failure>,
) -> Result<(), Failure> {
    use std::borrow::Cow;
    fn quoted<'a>(s: &mut &'a str) -> Option<Cow<'a, str>> {
        let mut rest = s.strip_prefix('"')?;
        let mut owned = String::new();
        loop {
            let i = rest.find(['"', '\\'])?;
            let (prefix, tail) = rest.split_at(i);
            if let Some(after) = tail.strip_prefix('"') {
                *s = after;
                if owned.is_empty() {
                    return Some(Cow::Borrowed(prefix));
                }
                owned.push_str(prefix);
                return Some(Cow::Owned(owned));
            }
            owned.push_str(prefix);
            rest = tail.strip_prefix('\\')?;
            let c = rest.chars().next()?;
            owned.push(c);
            rest = rest.strip_prefix(c)?;
        }
    }
    let bad = || Failure::Protocol("invalid hstore output text");
    let mut s = str::from_utf8(data).map_err(|_| bad())?;
    while !s.is_empty() {
        let k = quoted(&mut s).ok_or_else(bad)?;
        s = s.strip_prefix("=>").ok_or_else(bad)?;
        let v = if let Some(next) = s.strip_prefix("NULL") {
            s = next;
            None
        } else {
            Some(quoted(&mut s).ok_or_else(bad)?)
        };
        put(&k, v.as_deref())?;
        if s.is_empty() {
            break;
        }
        s = s
            .strip_prefix(", ")
            .filter(|s| !s.is_empty())
            .ok_or_else(bad)?;
    }
    Ok(())
}
