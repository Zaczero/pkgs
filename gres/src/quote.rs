//! Quoting for PostgreSQL text formats. The delimiter and how to escape it
//! depend on the grammar; a backslash always needs escaping.

use crate::rows::field::remaining;

/// Record and array fields both grow by one byte per double quote or
/// backslash. Only count when the worst case could exceed the allowance.
pub(crate) fn check_size(limit: Option<u32>, used: usize, value: &[u8]) -> pyo3::PyResult<()> {
    let base = used.saturating_add(2).saturating_add(value.len());
    if remaining(limit, base)?.is_some_and(|left| (left as usize) < value.len()) {
        let escapes = value.iter().filter(|&&b| matches!(b, b'"' | b'\\')).count();
        remaining(limit, base.saturating_add(escapes))?;
    }
    Ok(())
}

pub(crate) const BLOCK: usize = 16;

/// Byte ends of a plain run followed by an escape-containing run. Group
/// adjacent hits so even a string of backslashes uses one scalar loop.
/// Leave the final partial block to that loop too.
pub(crate) fn runs(value: &[u8], quote: u8) -> (usize, usize) {
    let (chunks, _) = value.as_chunks::<BLOCK>();
    #[expect(
        clippy::needless_bitwise_bool,
        reason = "both comparisons on every byte form a vectorizable fixed-block reduction"
    )]
    let special = |chunk: &[u8; BLOCK]| {
        chunk
            .iter()
            .fold(false, |found, &b| found | (b == quote) | (b == b'\\'))
    };
    let mut groups = chunks.iter().enumerate();
    let Some((first, _)) = groups.find(|(_, bytes)| special(bytes)) else {
        return (chunks.len().wrapping_mul(BLOCK), value.len());
    };
    let plain = first.wrapping_mul(BLOCK);
    let end = groups
        .find(|(_, bytes)| !special(bytes))
        .map_or(value.len(), |(index, _)| index.wrapping_mul(BLOCK));
    (plain, end)
}

pub(crate) fn sql(out: &mut String, text: &str) -> Result<(), &'static str> {
    if text.as_bytes().contains(&0) {
        return Err("PostgreSQL text literals cannot contain NUL");
    }
    out.push_str("E'");
    escaped::<true>(out, text);
    out.push('\'');
    Ok(())
}

/// Quoted array elements and hstore keys/values use backslash escapes.
pub(crate) fn backslash(out: &mut String, value: &str) {
    out.push('"');
    escaped::<false>(out, value);
    out.push('"');
}

/// In SQL E-strings single quotes double; in type input double quotes take a backslash.
fn escaped<const SQL: bool>(out: &mut String, mut value: &str) {
    while !value.is_empty() {
        let (special, tail) = if value.len() < BLOCK {
            (value, "")
        } else {
            let (plain, end) = runs(value.as_bytes(), if SQL { b'\'' } else { b'"' });
            // Include any UTF-8 scalar crossing a block edge in the scalar run.
            let (run, tail) = value.split_at(value.ceil_char_boundary(end));
            let (plain, special) = run.split_at(run.floor_char_boundary(plain));
            if !plain.is_empty() {
                out.push_str(plain);
            }
            (special, tail)
        };
        for c in special.chars() {
            match c {
                '\'' if SQL => out.push_str("''"),
                '"' if !SQL => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                c => out.push(c),
            }
        }
        value = tail;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn sql_rejects_nul_before_appending_any_literal() {
        let mut out = String::from("SELECT ");
        assert_eq!(
            super::sql(&mut out, "0123456789abcdef'\\\0"),
            Err("PostgreSQL text literals cannot contain NUL")
        );
        assert_eq!(out, "SELECT ");
    }

    #[test]
    fn escaped_run_between_multibyte_characters() {
        // Both edges of the block containing all three punctuation marks
        // cut through a multibyte character. Keep both exactly once.
        let input = r#"0123456789abcdeé"'\123456789ab🙂abcdefghijklmnop"#;
        let mut out = String::new();
        super::backslash(&mut out, input);
        assert_eq!(
            out,
            r#""0123456789abcdeé\"'\\123456789ab🙂abcdefghijklmnop""#
        );
        out.clear();
        super::sql(&mut out, input).expect("valid SQL text");
        assert_eq!(
            out,
            r#"E'0123456789abcdeé"''\\123456789ab🙂abcdefghijklmnop'"#
        );
    }
}
