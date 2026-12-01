//! Parse the canonical range and multirange text emitted by PostgreSQL. Interior commas in quoted endpoints are data.
use super::{EMPTY, LOWER_INC, UPPER_INC};
use crate::composite::text::Fields;
use crate::failure::Failure;

/// An empty range has no fields. Otherwise the flags describe a pair of endpoint fields;
/// a quoted empty field is present, while an omitted field is unbounded.
pub(crate) fn bounds(data: &[u8]) -> Result<(u8, Fields<'_>), Failure> {
    if data == b"empty" {
        return Ok((EMPTY, Fields::contents(&[])));
    }
    let bad = || Failure::Decoding("invalid PostgreSQL range text");
    let (&left, rest) = data.split_first().ok_or_else(bad)?;
    let (&right, inner) = rest.split_last().ok_or_else(bad)?;
    let flags = match left {
        b'[' => LOWER_INC,
        b'(' => 0,
        _ => return Err(bad()),
    } | match right {
        b']' => UPPER_INC,
        b')' => 0,
        _ => return Err(bad()),
    };
    Ok((flags, Fields::contents(inner)))
}
/// Visit complete member ranges without unescaping their endpoint text at the multirange layer.
pub(crate) fn members<E>(
    data: &[u8],
    mut visit: impl FnMut(&[u8]) -> Result<(), E>,
    err: impl Fn(Failure) -> E,
) -> Result<usize, E> {
    let bad = || err(Failure::Decoding("invalid PostgreSQL multirange text"));
    let mut rest = data
        .strip_prefix(b"{")
        .and_then(|s| s.strip_suffix(b"}"))
        .ok_or_else(bad)?;
    let mut count = 0_usize;
    while !rest.is_empty() {
        let end = if rest.starts_with(b"empty") {
            5
        } else {
            if !matches!(rest.first(), Some(b'[' | b'(')) {
                return Err(bad());
            }
            let mut quoted = false;
            let mut chars = rest.iter().enumerate();
            loop {
                let (i, &b) = chars.next().ok_or_else(bad)?;
                match b {
                    b'\\' if quoted => {
                        chars.next().ok_or_else(bad)?;
                    },
                    b'"' => quoted = !quoted,
                    b']' | b')' if !quoted => break i.wrapping_add(1),
                    _ => {},
                }
            }
        };
        let (member, tail) = rest.split_at(end);
        visit(member)?;
        count = count.wrapping_add(1);
        if tail.is_empty() {
            break;
        }
        rest = tail
            .strip_prefix(b",")
            .filter(|r| !r.is_empty())
            .ok_or_else(bad)?;
    }
    Ok(count)
}
