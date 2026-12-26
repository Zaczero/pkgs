//! Map a Unicode XML value to PostgreSQL binary input without reinterpreting UTF-8 in its source file's encoding.

/// Return the bytes before and after an XML declaration's encoding pseudo-attribute. With no
/// encoding declaration, the entire input is the second slice. PostgreSQL validates the document;
/// we remove only the byte-encoding label from an already decoded string, not its XML version or standalone flag.
pub(crate) fn utf8_parts(value: &str) -> (&[u8], &[u8]) {
    declaration(value).unwrap_or((&[], value.as_bytes()))
}
const fn space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}
fn attribute<'a>(input: &'a str, name: &str) -> Option<(&'a str, &'a str)> {
    let rest = input
        .strip_prefix(space)?
        .trim_start_matches(space)
        .strip_prefix(name)?
        .trim_start_matches(space)
        .strip_prefix('=')?
        .trim_start_matches(space);
    let quote = rest.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
    rest.strip_prefix(quote)?.split_once(quote)
}
fn declaration(value: &str) -> Option<(&[u8], &[u8])> {
    let head = value.trim_prefix('\u{feff}').strip_prefix("<?xml")?;
    let (_, after_version) = attribute(head, "version")?;
    let (enc, tail) = attribute(after_version, "encoding")?;
    if enc.eq_ignore_ascii_case("UTF-8") {
        return None;
    }
    let mut name = enc.bytes();
    if !name.next()?.is_ascii_alphabetic()
        || !name.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return None;
    }
    // Never convert a malformed declaration (such as a duplicate encoding) into a valid one.
    let remaining = if let Some((flag, rest)) = attribute(tail, "standalone") {
        if !matches!(flag, "yes" | "no") {
            return None;
        }
        rest
    } else {
        tail
    };
    if !remaining.trim_start_matches(space).starts_with("?>") {
        return None;
    }
    let prefix = value
        .as_bytes()
        .split_at(value.len().wrapping_sub(after_version.len()))
        .0;
    Some((prefix, tail.as_bytes()))
}

#[test]
fn xml_encoding_removal_recognizes_only_one_bom() {
    let doc = "\u{feff}<?xml version=\"1.0\" encoding=\"latin1\"?><p/>";
    assert_eq!(
        utf8_parts(doc),
        (
            "\u{feff}<?xml version=\"1.0\"".as_bytes(),
            b"?><p/>".as_slice()
        )
    );
    let repeated = format!("\u{feff}{doc}");
    assert_eq!(utf8_parts(&repeated), (b"".as_slice(), repeated.as_bytes()));
}
