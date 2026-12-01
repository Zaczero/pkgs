//! Frame PostgreSQL arrays around already-encoded element payloads without staging rows.
use std::fmt::Write as _;

use bytes::{BufMut as _, BytesMut};
use pyo3::PyResult;

use super::ArrayInput;
use crate::rows::field::remaining;

pub(super) fn binary_header(input: &ArrayInput<'_>, oid: u32) -> BytesMut {
    let mut out = BytesMut::new();
    out.put_i32(i32::try_from(input.dimensions.len()).expect("admitted rank"));
    out.put_i32(0);
    out.put_u32(oid);
    for (&n, &lo) in input.dimensions.iter().zip(&input.bounds) {
        out.put_i32(n);
        out.put_i32(lo);
    }
    out
}
pub(super) fn finish_binary(out: &mut BytesMut, nulls: bool) {
    if nulls {
        out.get_mut(4..8)
            .expect("array header")
            .copy_from_slice(&1_i32.to_be_bytes());
    }
}
/// Array text is type-input data, not SQL. The literal renderer applies SQL quoting separately.
pub(crate) struct TextWriter<'a> {
    limit: Option<u32>,
    dims: &'a [i32],
    axes: Vec<i32>,
    opened: usize,
    delimiter: char,
    first: bool,
    text: String,
    pub(crate) nulls: bool,
}
impl<'a> TextWriter<'a> {
    pub(crate) fn new(
        input: &'a ArrayInput<'_>,
        delimiter: char,
        limit: Option<u32>,
    ) -> PyResult<Self> {
        let dims = &input.dimensions;
        let mut text = String::new();
        if dims.is_empty() || dims.contains(&0) {
            text.push_str("{}");
        } else if input.bounds.iter().any(|&n| n != 1) {
            for (&len, &lo) in dims.iter().zip(&input.bounds) {
                write!(text, "[{lo}:{}]", lo.wrapping_add(len).wrapping_sub(1))
                    .expect("String formatting");
            }
            text.push('=');
        }
        remaining(limit, text.len())?;
        Ok(Self {
            limit,
            dims,
            axes: vec![0; dims.len()],
            opened: dims.len(),
            delimiter,
            first: true,
            text,
            nulls: false,
        })
    }
    pub(crate) fn push(&mut self, value: Option<&str>) -> PyResult<()> {
        if !self.first {
            self.text.push(self.delimiter);
        }
        self.first = false;
        self.text.extend(std::iter::repeat_n('{', self.opened));
        if let Some(value) = value {
            if self.limit.is_some() {
                let base = self
                    .text
                    .len()
                    .saturating_add(2)
                    .saturating_add(value.len());
                remaining(self.limit, base)?;
                let escapes = value.bytes().filter(|b| matches!(b, b'"' | b'\\')).count();
                remaining(self.limit, base.saturating_add(escapes))?;
            }
            self.text.push('"');
            for c in value.chars() {
                if matches!(c, '"' | '\\') {
                    self.text.push('\\');
                }
                self.text.push(c);
            }
            self.text.push('"');
        } else {
            self.text.push_str("NULL");
            self.nulls = true;
        }
        self.opened = 0;
        for (axis, &len) in self.axes.iter_mut().zip(self.dims).rev() {
            *axis = axis.wrapping_add(1);
            if *axis < len {
                break;
            }
            *axis = 0;
            self.opened = self.opened.wrapping_add(1);
            self.text.push('}');
        }
        remaining(self.limit, self.text.len())?;
        Ok(())
    }
    pub(crate) fn finish(self) -> String {
        self.text
    }
}
