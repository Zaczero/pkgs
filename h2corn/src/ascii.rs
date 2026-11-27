//! Byte classification tables shared by the HTTP and base64 parsers.

use std::simd::Simd;
use std::simd::cmp::SimdPartialOrd as _;

pub(crate) const INVALID_VALUE: u8 = u8::MAX;

/// Admission and normalization category for an HTTP field name or token byte.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeaderNameClass {
    /// Not an HTTP token byte.
    Invalid,
    /// A valid token byte already in lowercase header-name form.
    Canonical,
    /// An ASCII uppercase letter requiring normalization.
    Uppercase,
}

#[inline]
pub(crate) const fn classify_header_name_byte(byte: u8) -> HeaderNameClass {
    *HEADER_NAME_CLASS
        .get(byte as usize)
        .expect("byte classification entry")
}

// One physical byte vector at the v2 baseline; the short-header tail uses its
// low eight lanes without reading past the input. Comparisons avoid
// swizzle_dyn, whose fast path depends on how the standard library was built.
const HEADER_NAME_LANES: usize = 16;

/// One range catalogue generates scalar admission and SIMD masks together.
macro_rules! header_name_grammar {
    (
        canonical: [$($first:literal ..= $last:literal),+ $(,)?],
        uppercase: [$($upper_first:literal ..= $upper_last:literal),+ $(,)?] $(,)?
    ) => {
        const HEADER_NAME_CLASS: [HeaderNameClass; 256] = {
            let table = [HeaderNameClass::Invalid; 256];
            $(let table = fill_constant_range(table, $first, $last, HeaderNameClass::Canonical);)+
            $(let table = fill_constant_range(table, $upper_first, $upper_last, HeaderNameClass::Uppercase);)+
            table
        };

        #[expect(
            clippy::arithmetic_side_effects,
            reason = "SIMD byte subtraction intentionally wraps for unsigned range-offset comparisons"
        )]
        fn header_name_block<const UPPERCASE: bool>(
            value: Simd<u8, HEADER_NAME_LANES>,
            active: u16,
        ) -> Option<bool> {
            let canonical = std::simd::Mask::splat(false)
                $(| (value - Simd::splat($first)).simd_le(Simd::splat($last - $first)))+;
            let uppercase = std::simd::Mask::splat(false)
                $(| (value - Simd::splat($upper_first)).simd_le(Simd::splat($upper_last - $upper_first)))+;
            let valid = if UPPERCASE { canonical | uppercase } else { canonical };
            (valid.to_bitmask() as u16 & active == active)
                .then_some(UPPERCASE && uppercase.to_bitmask() as u16 & active != 0)
        }
    };
}

header_name_grammar! {
    canonical: [
        b'!'..=b'!', b'#'..=b'\'', b'*'..=b'+', b'-'..=b'.',
        b'0'..=b'9', b'^'..=b'z', b'|'..=b'|', b'~'..=b'~',
    ],
    uppercase: [b'A'..=b'Z'],
}

/// Classify a complete nonempty HTTP field name, retaining normalization needs.
///
/// With `UPPERCASE` disabled, uppercase bytes are rejected at admission.
/// Vector comparisons derive from the same byte grammar as scalar tails.
pub(crate) fn classify_header_name<const UPPERCASE: bool>(name: &[u8]) -> HeaderNameClass {
    if name.is_empty() {
        return HeaderNameClass::Invalid;
    }
    let mut uppercase = false;
    let (chunks, mut rest) = name.as_chunks::<HEADER_NAME_LANES>();
    for chunk in chunks {
        let Some(needs_lowercase) =
            header_name_block::<UPPERCASE>(Simd::from_array(*chunk), u16::MAX)
        else {
            return HeaderNameClass::Invalid;
        };
        uppercase |= needs_lowercase;
    }
    if let Some((chunk, tail)) = rest.split_first_chunk::<8>() {
        let value = Simd::from_array(*chunk).resize::<HEADER_NAME_LANES>(0);
        let Some(needs_lowercase) = header_name_block::<UPPERCASE>(value, u16::from(u8::MAX))
        else {
            return HeaderNameClass::Invalid;
        };
        uppercase |= needs_lowercase;
        rest = tail;
    }
    for &byte in rest {
        match classify_header_name_byte(byte) {
            HeaderNameClass::Invalid => return HeaderNameClass::Invalid,
            HeaderNameClass::Uppercase if !UPPERCASE => return HeaderNameClass::Invalid,
            HeaderNameClass::Uppercase => uppercase = true,
            HeaderNameClass::Canonical => {},
        }
    }
    if uppercase {
        HeaderNameClass::Uppercase
    } else {
        HeaderNameClass::Canonical
    }
}

pub(crate) const HEX_VALUE: [u8; 256] = {
    let table = [INVALID_VALUE; 256];
    let table = fill_linear_range(table, b'0', b'9', 0);
    let table = fill_linear_range(table, b'a', b'f', 10);
    fill_linear_range(table, b'A', b'F', 10)
};
pub(crate) const BASE64_VALUE: [u8; 256] = base64_value_table(b'+', b'/');
pub(crate) const BASE64URL_VALUE: [u8; 256] = base64_value_table(b'-', b'_');

/// Trim leading RFC 9112 OWS/BWS (`SP` / `HTAB`) bytes.
///
/// Unlike `[u8]::trim_ascii_start`, this leaves illegal control characters
/// intact so downstream field-value validation still rejects them.
#[inline]
pub(crate) const fn trim_ows_start(mut value: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = value {
        value = rest;
    }
    value
}

/// Trim leading and trailing RFC 9112 OWS (`SP` / `HTAB`) bytes.
#[inline]
pub(crate) const fn trim_ows(value: &[u8]) -> &[u8] {
    let mut remaining = trim_ows_start(value);
    while let [rest @ .., b' ' | b'\t'] = remaining {
        remaining = rest;
    }
    remaining
}

/// `memchr` reads its setup cost back over a long haystack and not over a short
/// one, where a plain scan is already at the byte. Header field lists and
/// request paths are usually short, so both callers pick per input.
#[inline]
pub(crate) fn find_byte(needle: u8, haystack: &[u8]) -> Option<usize> {
    const SCAN_LIMIT: usize = 16;

    if haystack.len() <= SCAN_LIMIT {
        haystack.iter().position(|&byte| byte == needle)
    } else {
        memchr::memchr(needle, haystack)
    }
}

const fn fill_linear_range(
    mut table: [u8; 256],
    first_byte: u8,
    last_byte: u8,
    first_value: u8,
) -> [u8; 256] {
    let mut byte = first_byte as usize;
    while byte <= last_byte as usize {
        let offset = (byte as u8)
            .checked_sub(first_byte)
            .expect("ascending byte range");
        *table.get_mut(byte).expect("byte table entry") = first_value
            .checked_add(offset)
            .expect("linear lookup values fit one byte");
        byte = byte.checked_add(1).expect("byte range cursor fits usize");
    }
    table
}

const fn fill_constant_range(
    mut table: [HeaderNameClass; 256],
    first_byte: u8,
    last_byte: u8,
    value: HeaderNameClass,
) -> [HeaderNameClass; 256] {
    let mut byte = first_byte as usize;
    while byte <= last_byte as usize {
        *table.get_mut(byte).expect("byte table entry") = value;
        byte = byte.checked_add(1).expect("byte range cursor fits usize");
    }
    table
}

const fn base64_value_table(char_62: u8, char_63: u8) -> [u8; 256] {
    let table = [INVALID_VALUE; 256];
    let table = fill_linear_range(table, b'A', b'Z', 0);
    let table = fill_linear_range(table, b'a', b'z', 26);
    let mut table = fill_linear_range(table, b'0', b'9', 52);
    *table.get_mut(char_62 as usize).expect("base64 byte entry") = 62;
    *table.get_mut(char_63 as usize).expect("base64 byte entry") = 63;
    table
}

#[cfg(test)]
mod tests {
    use super::{HeaderNameClass, classify_header_name};

    #[test]
    fn header_names_match_the_rfc_token_grammar_across_vector_boundaries() {
        assert_eq!(classify_header_name::<true>(b""), HeaderNameClass::Invalid);
        assert_eq!(classify_header_name::<false>(b""), HeaderNameClass::Invalid);
        let mut name = [b'a'; 65];
        let lengths: &[usize] = if cfg!(miri) {
            &[1, 15, 16, 17, 32, 33]
        } else {
            &[1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65]
        };
        for &len in lengths {
            for position in 0..len {
                if cfg!(miri)
                    && position != 0
                    && position != 15
                    && position != 16
                    && position + 1 != len
                {
                    continue;
                }
                for byte in u8::MIN..=u8::MAX {
                    name[position] = byte;
                    let valid = byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte);
                    let request = if !valid {
                        HeaderNameClass::Invalid
                    } else if byte.is_ascii_uppercase() {
                        HeaderNameClass::Uppercase
                    } else {
                        HeaderNameClass::Canonical
                    };
                    let lowercase = if valid && !byte.is_ascii_uppercase() {
                        HeaderNameClass::Canonical
                    } else {
                        HeaderNameClass::Invalid
                    };
                    assert_eq!(
                        classify_header_name::<true>(&name[..len]),
                        request,
                        "request byte={byte}, len={len}, position={position}"
                    );
                    assert_eq!(
                        classify_header_name::<false>(&name[..len]),
                        lowercase,
                        "lowercase byte={byte}, len={len}, position={position}"
                    );
                }
                name[position] = b'a';
            }
        }
    }
}
