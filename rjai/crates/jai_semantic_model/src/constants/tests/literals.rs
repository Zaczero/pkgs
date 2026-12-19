use super::*;

#[test]
fn integer_values_are_canonical_across_spellings() {
    let mut constants = ConstantInterner::new();
    let (decimal, d1) = parse_constant(b"1_024", &mut constants);
    let (hex, d2) = parse_constant(b"0x400", &mut constants);
    assert!(d1.is_empty() && d2.is_empty());
    assert_eq!(decimal, hex);
    assert!(
        matches!(constants.get(decimal), Some(ConstantValue::Integer(value)) if value == &BigInt::from(1024u32))
    );
    let (octal, diagnostics) = parse_constant(b"0o2000", &mut constants);
    assert!(diagnostics.is_empty());
    assert_eq!(octal, decimal);

    for spelling in [
        b"1__024".as_slice(),
        b"0b__100_0000_0000",
        b"0o_2__000",
        b"0x__400",
        b"0___x_4_00",
    ] {
        let (id, diagnostics) = parse_constant(spelling, &mut constants);
        assert!(diagnostics.is_empty(), "{spelling:?}: {diagnostics:?}");
        assert_eq!(id, decimal, "{spelling:?}");
    }
}

#[test]
fn original_advent_of_code_binary_constants_have_their_values() {
    let mut constants = ConstantInterner::new();
    for (spelling, expected) in [
        (
            b"0b0000000__100_101_110_111__100_101_110_111__100_101_110_111__100_101_110_111"
                .as_slice(),
            166_547_953_252_727u64,
        ),
        (b"0b_1111_0000", 240),
        (b"0b_0000_0001", 1),
        (b"0b_0000_0010", 2),
        (b"0b_0000_0100", 4),
        (b"0b_0000_1000", 8),
    ] {
        let (id, diagnostics) = parse_constant(spelling, &mut constants);
        assert!(diagnostics.is_empty(), "{spelling:?}: {diagnostics:?}");
        assert_eq!(
            constants.get(id),
            Some(&ConstantValue::Integer(BigInt::from(expected))),
            "{spelling:?}"
        );
    }
}

#[test]
fn hexadecimal_digits_do_not_make_integer_literals_float() {
    let mut constants = ConstantInterner::new();
    for spelling in [
        b"0xFFFFFFFE".as_slice(),
        b"0x0000002e".as_slice(),
        b"0x3231564e".as_slice(),
    ] {
        let (id, diagnostics) = parse_constant(spelling, &mut constants);
        assert!(diagnostics.is_empty(), "{spelling:?}: {diagnostics:?}");
        assert!(
            matches!(constants.get(id), Some(ConstantValue::Integer(_))),
            "{spelling:?}: {:?}",
            constants.get(id)
        );
    }
    for spelling in [b"0x1.fp+2".as_slice(), b"0x1.FP2".as_slice()] {
        let (id, diagnostics) = parse_constant(spelling, &mut constants);
        assert!(diagnostics.is_empty(), "{spelling:?}: {diagnostics:?}");
        assert!(matches!(
            constants.get(id),
            Some(ConstantValue::Float(FloatLiteral {
                kind: NumberKind::HexFloat,
                ..
            }))
        ));
    }
}

#[test]
fn rejects_invalid_based_digits_empty_prefixes_and_exponent_entries() {
    let mut constants = ConstantInterner::new();
    for (spelling, expected) in [
        (b"0b102".as_slice(), "invalid binary integer literal"),
        (
            b"0b___",
            "binary integer literal requires at least one digit",
        ),
        (
            b"1e_2",
            "exponent marker must be followed immediately by a digit or sign",
        ),
        (b"0h____", "invalid hexadecimal float bit pattern"),
    ] {
        let (_, diagnostics) = parse_constant(spelling, &mut constants);
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message() == expected),
            "{spelling:?}: {diagnostics:?}"
        );
    }
}

#[test]
fn lexical_literal_errors_keep_syntax_identity_and_byte_offsets() {
    let mut constants = ConstantInterner::new();
    let (invalid_string, diagnostics) = parse_constant(br#""prefix\q""#, &mut constants);
    assert_eq!(constants.get(invalid_string), Some(&ConstantValue::Error));
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].identity(),
        Some(jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::SyntaxInvalidString
        ))
    );
    assert_eq!(
        diagnostics[0].relative_range(),
        jai_base::TextRange::new(7, 9)
    );
    assert_eq!(diagnostics[0].message(), "unsupported escape \\q");

    let (invalid_number, diagnostics) = parse_constant(b"0b102", &mut constants);
    assert_eq!(constants.get(invalid_number), Some(&ConstantValue::Error));
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].identity(),
        Some(jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::SyntaxInvalidNumber
        ))
    );
    assert_eq!(
        diagnostics[0].relative_range(),
        jai_base::TextRange::new(4, 5)
    );

    let (invalid_width, diagnostics) = parse_constant(b"0h12345", &mut constants);
    assert_eq!(constants.get(invalid_width), Some(&ConstantValue::Error));
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].identity(),
        Some(jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::SyntaxInvalidNumber
        ))
    );
    assert_eq!(
        diagnostics[0].relative_range(),
        jai_base::TextRange::new(0, 7)
    );
    assert_eq!(
        diagnostics[0].message(),
        "hexadecimal float bit pattern must contain exactly 4, 8, or 16 digits"
    );

    let (invalid_character, diagnostics) = parse_constant(b"'ab'", &mut constants);
    assert_eq!(
        constants.get(invalid_character),
        Some(&ConstantValue::Error)
    );
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].identity(),
        Some(jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::SyntaxInvalidString
        ))
    );
    assert_eq!(
        diagnostics[0].relative_range(),
        jai_base::TextRange::new(0, 4)
    );
    assert_eq!(
        diagnostics[0].message(),
        "character literal must contain one Unicode scalar"
    );

    let invalid_here_string = b"#string END,\nbody\nEND";
    let (invalid_here_string_value, diagnostics) =
        parse_constant(invalid_here_string, &mut constants);
    assert_eq!(
        constants.get(invalid_here_string_value),
        Some(&ConstantValue::Error)
    );
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].identity(),
        Some(jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::SyntaxInvalidString
        ))
    );
    assert_eq!(
        diagnostics[0].relative_range(),
        jai_base::TextRange::new(0, invalid_here_string.len())
    );
    assert_eq!(
        diagnostics[0].message(),
        "#string requires a delimiter identifier"
    );
}

#[test]
fn string_constant_decoding_keeps_arbitrary_bytes() {
    let mut constants = ConstantInterner::new();
    for source in [b"\"\xff\"".as_slice(), br#""\xff""#] {
        let (value, diagnostics) = parse_constant(source, &mut constants);
        assert!(diagnostics.is_empty(), "{source:?}: {diagnostics:?}");
        assert_eq!(
            constants.get(value),
            Some(&ConstantValue::String(vec![0xFF]))
        );
    }
}

#[test]
fn float_spelling_is_preserved_until_profile_evaluation() {
    let mut constants = ConstantInterner::new();
    let (id, diagnostics) = parse_constant(b"1.0e+3", &mut constants);
    assert!(diagnostics.is_empty());
    assert!(
        matches!(constants.get(id), Some(ConstantValue::Float(FloatLiteral { lexeme, .. })) if lexeme == "1.0e+3")
    );
}

#[test]
fn decodes_jai_control_byte_and_unicode_escapes() {
    let mut constants = ConstantInterner::new();
    let (id, diagnostics) = parse_constant(br#""\e\x41\d066\u03c0\U0001F600""#, &mut constants);
    assert!(diagnostics.is_empty());
    assert_eq!(
        constants.get(id),
        Some(&ConstantValue::String(vec![
            0x1B, b'A', b'B', 0xCF, 0x80, 0xF0, 0x9F, 0x98, 0x80
        ]))
    );
}

#[test]
fn decodes_format_surviving_percent_escape() {
    let mut constants = ConstantInterner::new();
    let (id, diagnostics) = parse_constant(br#""100\%""#, &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        constants.get(id),
        Some(&ConstantValue::String(b"100\\%".to_vec()))
    );
}

#[test]
fn decodes_unicode_character_literals_and_rejects_bad_escapes() {
    let mut constants = ConstantInterner::new();
    let (character, diagnostics) = parse_constant(br#"'\u03c0'"#, &mut constants);
    assert!(diagnostics.is_empty());
    assert_eq!(
        constants.get(character),
        Some(&ConstantValue::Character(0x3C0))
    );

    let (invalid, diagnostics) = parse_constant(br#""\x0""#, &mut constants);
    assert!(
        diagnostics.iter().any(|diagnostic| {
            diagnostic.is_error()
                && diagnostic.message() == "\\x escape requires exactly two hexadecimal digits"
        }),
        "invalid hex escape diagnostics: {diagnostics:?}"
    );
    assert_eq!(constants.get(invalid), Some(&ConstantValue::Error));

    let (surrogate, diagnostics) = parse_constant(br#""\uD800""#, &mut constants);
    assert!(
        diagnostics.iter().any(|diagnostic| {
            diagnostic.is_error()
                && diagnostic.message() == "Unicode escape is not a valid Unicode scalar"
        }),
        "surrogate escape diagnostics: {diagnostics:?}"
    );
    assert_eq!(constants.get(surrogate), Some(&ConstantValue::Error));
}

#[test]
fn decodes_here_strings_and_crlf_normalization() {
    let mut constants = ConstantInterner::new();
    let (plain, diagnostics) = parse_constant(b"#string END\nline 1\n  END", &mut constants);
    assert!(diagnostics.is_empty());
    assert_eq!(
        constants.get(plain),
        Some(&ConstantValue::String(b"line 1\n".to_vec()))
    );

    let (cr, diagnostics) = parse_constant(b"#string,cr END\nline 1\nline 2\nEND", &mut constants);
    assert!(diagnostics.is_empty());
    assert_eq!(
        constants.get(cr),
        Some(&ConstantValue::String(b"line 1\r\nline 2\r\n".to_vec()))
    );

    let (unterminated, diagnostics) = parse_constant(b"#string END\nmissing", &mut constants);
    assert!(
        diagnostics.iter().any(|diagnostic| {
            diagnostic.is_error() && diagnostic.message() == "unterminated #string literal"
        }),
        "unterminated here-string diagnostics: {diagnostics:?}"
    );
    assert_eq!(constants.get(unterminated), Some(&ConstantValue::Error));
}
