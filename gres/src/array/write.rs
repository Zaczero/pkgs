//! Frame PostgreSQL arrays around already-encoded element payloads without staging rows.
use std::fmt::Write as _;

use bytes::{BufMut as _, BytesMut};
use pyo3::PyResult;

use super::ArrayInput;
use crate::rows::field::remaining;

// A fixed-width hint is optional: if its upper bound does not fit, the
// general sizing pass can still admit an array with nullable elements.
pub(super) fn fixed_payload_capacity(input: &ArrayInput<'_>, width: usize) -> Option<usize> {
    let payload = input.count.checked_mul(width)?;
    binary_size(input, input.count, payload).map(|_| payload)
}
fn binary_size(input: &ArrayInput<'_>, count: usize, payload: usize) -> Option<usize> {
    let overhead = 12_usize.wrapping_add(input.wire_axes().0.len().wrapping_mul(8));
    overhead
        .checked_add(count.checked_mul(4)?)?
        .checked_add(payload)
        .filter(|&n| i32::try_from(n).is_ok())
}
pub(super) fn binary_header(
    input: &ArrayInput<'_>,
    oid: u32,
    limit: Option<u32>,
    payload_size: Option<usize>,
    binary_only: bool,
) -> PyResult<BytesMut> {
    let (dimensions, bounds) = input.wire_axes();
    // Don't charge binary framing when an adapter can choose a text parameter.
    let count = if binary_only { input.count } else { 0 };
    let total = binary_size(input, count, payload_size.unwrap_or_default())
        .ok_or_else(|| super::input_error("array exceeds PostgreSQL wire length"))?;
    if binary_only {
        remaining(limit, total)?;
    }
    let mut out = BytesMut::with_capacity(total);
    out.put_i32(i32::try_from(dimensions.len()).expect("admitted rank"));
    out.put_i32(0);
    out.put_u32(oid);
    for (&n, &lo) in dimensions.iter().zip(bounds) {
        out.put_i32(n);
        out.put_i32(lo);
    }
    Ok(out)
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
            crate::quote::check_size(self.limit, self.text.len(), value.as_bytes())?;
            crate::quote::backslash(&mut self.text, value);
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

#[test]
fn text_limit_includes_escapes_and_closing_brace() {
    use pyo3::Python;
    use pyo3::types::PyList;

    Python::initialize();
    Python::attach(|py| {
        let value = "é\"\\";
        let list = PyList::new(py, [value]).expect("one element");
        let input = ArrayInput::admit(list.as_any(), false).expect("valid array");
        let writer = |n| TextWriter::new(&input, ',', Some(n)).expect("empty writer");

        // The quoted element takes eight bytes, in addition to the braces.
        let mut short = writer(8);
        assert!(short.push(Some(value)).is_err());
        assert_eq!(short.text, "{"); // Framing only, no partial element.
        assert!(writer(9).push(Some(value)).is_err());
        let mut exact = writer(10);
        exact.push(Some(value)).expect("fits exactly");
        assert_eq!(exact.finish(), r#"{"é\"\\"}"#);
    });
}
