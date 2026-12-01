//! Read canonical PostgreSQL array output, not arbitrary user-authored array literals.
//! Offsets refer to the UTF-8 field; only backslash-escaped elements need a scratch copy.
use super::MAX_DIMENSIONS;
use crate::failure::Failure;

const fn invalid() -> Failure {
    Failure::Protocol("invalid PostgreSQL array text")
}

/// Shape inferred from all subarrays and, when present, verified against the explicit bounds.
pub(crate) struct TextShape {
    pub(crate) dimensions: Vec<i32>,
    pub(crate) bounds: Vec<i32>,
    pub(crate) count: usize,
}
struct Parser<'a> {
    rest: &'a [u8],
    delimiter: u8,
    dims: Vec<i32>,
    leaf_depth: Option<usize>,
    count: usize,
    scratch: Vec<u8>,
}
impl Parser<'_> {
    fn take(&mut self, b: u8) -> bool {
        if let Some(tail) = self.rest.strip_prefix(&[b]) {
            self.rest = tail;
            true
        } else {
            false
        }
    }
    fn number(&mut self, term: u8) -> Result<i32, Failure> {
        let (literal, rest) = self.rest.split_once(|&ch| ch == term).ok_or_else(invalid)?;
        self.rest = rest;
        str::from_utf8(literal)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid)
    }
    fn leaf(&mut self) -> Result<Option<&[u8]>, Failure> {
        if self.take(b'"') {
            self.scratch.clear();
            loop {
                let i = self
                    .rest
                    .iter()
                    .position(|&ch| matches!(ch, b'"' | b'\\'))
                    .ok_or_else(invalid)?;
                let (prefix, tail) = self.rest.split_at(i);
                let (&end, tail) = tail.split_first().expect("located terminator");
                self.rest = tail;
                if end == b'"' && self.scratch.is_empty() {
                    return Ok(Some(prefix));
                }
                self.scratch.extend_from_slice(prefix);
                if end == b'"' {
                    return Ok(Some(&self.scratch));
                }
                let (&ch, tail) = self.rest.split_first().ok_or_else(invalid)?;
                self.scratch.push(ch);
                self.rest = tail;
            }
        }
        let i = self
            .rest
            .iter()
            .position(|&ch| ch == self.delimiter || ch == b'}')
            .ok_or_else(invalid)?;
        let (token, rest) = self.rest.split_at(i);
        self.rest = rest;
        if token.is_empty() || token.iter().any(|b| matches!(b, b'{' | b'"' | b'\\')) {
            return Err(invalid());
        }
        Ok((token != b"NULL").then_some(token))
    }
    fn level<E>(
        &mut self,
        depth: usize,
        visit: &mut impl FnMut(Option<&[u8]>) -> Result<(), E>,
        err: &impl Fn(Failure) -> E,
    ) -> Result<(), E> {
        if depth == MAX_DIMENSIONS || !self.take(b'{') {
            return Err(err(invalid()));
        }
        if depth == self.dims.len() {
            self.dims.push(0);
        }
        let nested = self.rest.starts_with(b"{");
        let mut length = 0_i32;
        loop {
            if self.rest.starts_with(b"{") != nested {
                return Err(err(invalid()));
            }
            if nested {
                self.level(depth.wrapping_add(1), visit, err)?;
            } else {
                if *self.leaf_depth.get_or_insert(depth) != depth {
                    return Err(err(invalid()));
                }
                visit(self.leaf().map_err(err)?)?;
                self.count = self.count.wrapping_add(1);
            }
            length = length.checked_add(1).ok_or_else(|| err(invalid()))?;
            if self.take(b'}') {
                break;
            }
            if !self.take(self.delimiter) {
                return Err(err(invalid()));
            }
        }
        let known = self.dims.get_mut(depth).expect("admitted depth");
        if *known != 0 && *known != length {
            return Err(err(invalid()));
        }
        *known = length;
        Ok(())
    }
}
/// Visit flat fields in server order. Quoted `"NULL"` is data even when array input's
/// NULL recognition is disabled: `array_out` always emits unquoted `NULL` for a missing leaf.
pub(crate) fn read<E>(
    bytes: &[u8],
    delimiter: u8,
    mut visit: impl FnMut(Option<&[u8]>) -> Result<(), E>,
    err: impl Fn(Failure) -> E,
) -> Result<TextShape, E> {
    let mut p = Parser {
        rest: bytes,
        delimiter,
        dims: Vec::new(),
        leaf_depth: None,
        count: 0,
        scratch: Vec::new(),
    };
    if bytes == b"{}" {
        return Ok(TextShape {
            dimensions: Vec::new(),
            bounds: Vec::new(),
            count: 0,
        });
    }
    let mut bounds = Vec::new();
    let mut header = Vec::new();
    while p.take(b'[') {
        if bounds.len() == MAX_DIMENSIONS {
            return Err(err(invalid()));
        }
        let low = p.number(b':').map_err(&err)?;
        let high = p.number(b']').map_err(&err)?;
        let length = high
            .checked_sub(low)
            .and_then(|n| n.checked_add(1))
            .filter(|&n| n > 0)
            .ok_or_else(|| err(invalid()))?;
        bounds.push(low);
        header.push(length);
    }
    if !header.is_empty() && !p.take(b'=') {
        return Err(err(invalid()));
    }
    p.level(0, &mut visit, &err)?;
    if !p.rest.is_empty() || !header.is_empty() && p.dims != header {
        return Err(err(invalid()));
    }
    if bounds.is_empty() {
        bounds.resize(p.dims.len(), 1);
    }
    Ok(TextShape {
        dimensions: p.dims,
        bounds,
        count: p.count,
    })
}
