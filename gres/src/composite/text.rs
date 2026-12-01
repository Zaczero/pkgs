//! Canonical PostgreSQL record text. Delimiters belong to the record, not to SQL or to nested fields.
use crate::failure::Failure;
use crate::rows::field::remaining;

/// A present field is always quoted. No bytes at all between delimiters denotes SQL NULL.
pub(crate) fn quoted(
    out: &mut bytes::BytesMut,
    value: &[u8],
    limit: Option<u32>,
) -> pyo3::PyResult<()> {
    use bytes::BufMut as _;
    if limit.is_some() {
        let base = out.len().saturating_add(2).saturating_add(value.len());
        remaining(limit, base)?;
        let escapes = value.iter().filter(|&&b| matches!(b, b'"' | b'\\')).count();
        remaining(limit, base.saturating_add(escapes))?;
    }
    out.put_u8(b'"');
    for &b in value {
        if matches!(b, b'"' | b'\\') {
            out.put_u8(b);
        }
        out.put_u8(b);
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
            .strip_prefix(b"(")
            .and_then(|s| s.strip_suffix(b")"))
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
        let bad = Failure::Protocol("invalid record text attribute");
        let (value, rest) = if let Some(mut bytes) = self.rest.strip_prefix(b"\"") {
            self.scratch.clear();
            loop {
                let end = bytes
                    .iter()
                    .position(|b| matches!(b, b'"' | b'\\'))
                    .ok_or(Failure::Protocol("unterminated record quote"))?;
                let (prefix, tail) = bytes.split_at(end);
                let (&escape, tail) = tail.split_first().expect("located delimiter");
                if escape == b'"' && !tail.starts_with(b"\"") {
                    if self.scratch.is_empty() {
                        break (Some(prefix), tail);
                    }
                    self.scratch.extend_from_slice(prefix);
                    break (Some(self.scratch.as_slice()), tail);
                }
                let (&b, tail) = tail
                    .split_first()
                    .ok_or(Failure::Protocol("truncated record escape"))?;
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
                return Err(bad);
            }
            rest
        } else {
            rest.strip_prefix(b",").ok_or(bad)?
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
