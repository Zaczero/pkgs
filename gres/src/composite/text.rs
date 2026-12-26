//! Canonical PostgreSQL record text. Delimiters belong to the record, not to SQL or to nested fields.
use crate::failure::Failure;

/// A present field is always quoted. No bytes at all between delimiters denotes SQL NULL.
pub(crate) fn quoted(
    out: &mut bytes::BytesMut,
    value: &[u8],
    limit: Option<u32>,
) -> pyo3::PyResult<()> {
    use bytes::BufMut as _;
    crate::quote::check_size(limit, out.len(), value)?;
    out.put_u8(b'"');
    let mut rest = value;
    while !rest.is_empty() {
        let (special, tail) = if rest.len() < crate::quote::BLOCK {
            (rest, b"".as_slice())
        } else {
            let (plain, end) = crate::quote::runs(rest, b'"');
            let (run, tail) = rest.split_at(end);
            let (plain, special) = run.split_at(plain);
            if !plain.is_empty() {
                out.extend_from_slice(plain);
            }
            (special, tail)
        };
        for &b in special {
            if matches!(b, b'"' | b'\\') {
                out.extend_from_slice(&[b, b]);
            } else {
                out.put_u8(b);
            }
        }
        rest = tail;
    }
    out.put_u8(b'"');
    Ok(())
}

/// Read PostgreSQL's own `record_out` spelling, using the expected arity to distinguish () for
/// a zero-field record from () for a one-field record whose only attribute is NULL.
pub(crate) struct Fields<'a> {
    rest: &'a [u8],
    scratch: Vec<u8>,
}
impl<'a> Fields<'a> {
    pub(crate) fn new(record: &'a [u8]) -> Result<Self, Failure> {
        let rest = record
            .strip_circumfix(b"(", b")")
            .ok_or(Failure::Protocol("invalid record text frame"))?;
        Ok(Self::contents(rest))
    }
    /// Read comma-separated fields inside a validated range or record envelope.
    pub(crate) const fn contents(rest: &'a [u8]) -> Self {
        Self {
            rest,
            scratch: Vec::new(),
        }
    }
    pub(crate) fn next(&mut self, last: bool) -> Result<Option<&[u8]>, Failure> {
        let (value, rest) = if let Some(mut bytes) = self.rest.strip_prefix(b"\"") {
            self.scratch.clear();
            loop {
                let Some(end) = bytes.iter().position(|b| matches!(b, b'"' | b'\\')) else {
                    return Err(Failure::Protocol("unterminated record quote"));
                };
                let (prefix, tail) = bytes.split_at(end);
                let (&escape, tail) = tail.split_first().expect("located delimiter");
                if escape == b'"' && !tail.starts_with(b"\"") {
                    if self.scratch.is_empty() {
                        break (Some(prefix), tail);
                    }
                    self.scratch.extend_from_slice(prefix);
                    break (Some(self.scratch.as_slice()), tail);
                }
                let Some((&b, tail)) = tail.split_first() else {
                    return Err(Failure::Protocol("truncated record escape"));
                };
                self.scratch.extend_from_slice(prefix);
                self.scratch.push(b);
                bytes = tail;
            }
        } else {
            let n = self
                .rest
                .iter()
                .position(|&b| b == b',')
                .unwrap_or(self.rest.len());
            let (field, rest) = self.rest.split_at(n);
            ((!field.is_empty()).then_some(field), rest)
        };
        self.rest = if last {
            if !rest.is_empty() {
                return Err(Failure::Protocol("invalid record text attribute"));
            }
            rest
        } else {
            let Some(next) = rest.strip_prefix(b",") else {
                return Err(Failure::Protocol("invalid record text attribute"));
            };
            next
        };
        Ok(value)
    }
    pub(crate) const fn finish(&self) -> Result<(), Failure> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(Failure::Protocol("trailing record text"))
        }
    }
}

#[test]
fn record_limit_is_checked_before_appending_the_quoted_field() {
    pyo3::Python::initialize();
    let mut out = bytes::BytesMut::from("(");
    let value = "é\"\\".as_bytes();
    assert!(quoted(&mut out, value, Some(8)).is_err());
    assert_eq!(out.as_ref(), b"(");
    quoted(&mut out, value, Some(9)).expect("fits exactly");
    assert_eq!(out.as_ref(), r#"("é""\\""#.as_bytes());
}
