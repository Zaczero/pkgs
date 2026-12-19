use super::*;

#[test]
fn constant_fit_ranks_numeric_values_and_rejects_overflow() {
    let mut types = crate::TypeInterner::new();
    let target = crate::TargetSpec::linux_x86_64();
    let s32 = types.intern(crate::Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(crate::Type::Primitive(PrimitiveType::S64));
    let f32 = types.intern(crate::Type::Primitive(PrimitiveType::F32));
    let f64 = types.intern(crate::Type::Primitive(PrimitiveType::F64));
    let five = ConstantValue::Integer(5.into());
    let overflow = ConstantValue::Integer(5_000_000_000i64.into());
    assert_eq!(
        constant_fit(
            &five,
            s32,
            crate::ConstantOrigin::Typed,
            s32,
            &types,
            &target
        ),
        crate::ConstantFit::Fits(0)
    );
    assert_eq!(
        constant_fit(
            &five,
            s32,
            crate::ConstantOrigin::Typed,
            s64,
            &types,
            &target
        ),
        crate::ConstantFit::Fits(1088)
    );
    assert_eq!(
        constant_fit(
            &five,
            s64,
            crate::ConstantOrigin::Typed,
            s32,
            &types,
            &target
        ),
        crate::ConstantFit::Fits(1056)
    );
    assert_eq!(
        constant_fit(
            &overflow,
            s64,
            crate::ConstantOrigin::Typed,
            s32,
            &types,
            &target
        ),
        crate::ConstantFit::Rejected
    );
    let float = ConstantValue::Float(FloatLiteral {
        lexeme: "1.0".into(),
        kind: NumberKind::DecimalFloat,
    });
    assert_eq!(
        constant_fit(
            &float,
            f32,
            crate::ConstantOrigin::Typed,
            f64,
            &types,
            &target
        ),
        crate::ConstantFit::Fits(1)
    );
    let untyped_float = types.intern(crate::Type::UntypedFloat);
    for (literal, expected_f32, expected_f64) in [
        (
            ConstantValue::Float(FloatLiteral {
                lexeme: "0h3c00".into(),
                kind: NumberKind::HexFloat,
            }),
            crate::ConstantFit::Fits(0),
            crate::ConstantFit::Fits(1),
        ),
        (
            ConstantValue::Float(FloatLiteral {
                lexeme: "0h3ff0000000000000".into(),
                kind: NumberKind::HexFloat,
            }),
            crate::ConstantFit::Rejected,
            crate::ConstantFit::Fits(1),
        ),
    ] {
        assert_eq!(
            constant_fit(
                &literal,
                untyped_float,
                crate::ConstantOrigin::Untyped,
                f32,
                &types,
                &target
            ),
            expected_f32
        );
        assert_eq!(
            constant_fit(
                &literal,
                untyped_float,
                crate::ConstantOrigin::Untyped,
                f64,
                &types,
                &target
            ),
            expected_f64
        );
    }
    let untyped_integer = types.intern(crate::Type::UntypedInteger);
    for float in [f32, f64] {
        assert_eq!(
            constant_fit(
                &five,
                s32,
                crate::ConstantOrigin::Typed,
                float,
                &types,
                &target
            ),
            crate::ConstantFit::NotApplicable
        );
        assert_eq!(
            constant_fit(
                &five,
                untyped_integer,
                crate::ConstantOrigin::Untyped,
                float,
                &types,
                &target
            ),
            crate::ConstantFit::Fits(256)
        );
    }
}

#[test]
fn selected_float_constant_normalization_uses_actual_width_and_apfloat_integer_rounding() {
    let mut types = TypeInterner::new();
    let target = TargetSpec::linux_x86_64();
    let untyped_integer = types.intern(crate::Type::UntypedInteger);
    let f32 = types.intern(crate::Type::Primitive(PrimitiveType::F32));
    let f64 = types.intern(crate::Type::Primitive(PrimitiveType::F64));
    let integer = ConstantValue::Integer(BigInt::from(16_777_217u32));
    let untyped_float = types.intern(crate::Type::UntypedFloat);

    let short_bit_pattern = ConstantValue::Float(FloatLiteral {
        lexeme: "0h3c00".into(),
        kind: NumberKind::HexFloat,
    });
    let ConstantValue::Float(short_widened) = normalize_float_constant(
        &short_bit_pattern,
        untyped_float,
        PrimitiveType::F64,
        &types,
        &target,
    )
    .unwrap()
    .unwrap() else {
        panic!("four-digit 0h widening did not return a float");
    };
    assert_eq!(
        short_widened.bit_pattern(),
        Ok(Some(FloatBits::F64(0x377E_0000_0000_0000)))
    );

    let ConstantValue::Float(single) = normalize_float_constant(
        &integer,
        untyped_integer,
        PrimitiveType::F32,
        &types,
        &target,
    )
    .unwrap()
    .unwrap() else {
        panic!("integer-to-f32 normalization did not return a float");
    };
    assert_eq!(single.bit_pattern(), Ok(Some(FloatBits::F32(0x4B80_0000))));

    let ConstantValue::Float(double) = normalize_float_constant(
        &integer,
        untyped_integer,
        PrimitiveType::F64,
        &types,
        &target,
    )
    .unwrap()
    .unwrap() else {
        panic!("integer-to-f64 normalization did not return a float");
    };
    assert_eq!(
        double.bit_pattern(),
        Ok(Some(FloatBits::F64(0x4170_0000_1000_0000)))
    );

    let single_one =
        ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F32(0x3F80_0000)));
    let ConstantValue::Float(widened) =
        normalize_float_constant(&single_one, f32, PrimitiveType::F64, &types, &target)
            .unwrap()
            .unwrap()
    else {
        panic!("f32-to-f64 normalization did not return a float");
    };
    assert_eq!(
        widened.bit_pattern(),
        Ok(Some(FloatBits::F64(0x3FF0_0000_0000_0000)))
    );

    let one = ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F64(
        0x3FF0_0000_0000_0000,
    )));
    let ConstantValue::Float(narrowed) =
        normalize_float_constant(&one, f64, PrimitiveType::F32, &types, &target)
            .unwrap()
            .unwrap()
    else {
        panic!("f64-to-f32 normalization did not return a float");
    };
    assert_eq!(
        narrowed.bit_pattern(),
        Ok(Some(FloatBits::F32(0x3F80_0000)))
    );

    let wide_bit_pattern = ConstantValue::Float(FloatLiteral {
        lexeme: "0h3ff0000000000000".into(),
        kind: NumberKind::HexFloat,
    });
    assert_eq!(
        normalize_float_constant(&wide_bit_pattern, f32, PrimitiveType::F64, &types, &target),
        Err(FloatLiteralError::SourceWidthMismatch {
            literal: FloatWidth::F64,
            actual: FloatWidth::F32,
        })
    );
}

#[test]
fn selected_float_constants_compare_by_their_rounded_value() {
    let mut types = TypeInterner::new();
    let untyped = types.intern(crate::Type::UntypedFloat);
    let target = TargetSpec::linux_x86_64();
    let literal = |lexeme: &str| {
        ConstantValue::Float(FloatLiteral {
            lexeme: lexeme.into(),
            kind: NumberKind::DecimalFloat,
        })
    };
    let one = literal("1.0");
    let close = literal("1.00000001");
    let normalize = |value: &ConstantValue, width| {
        normalize_float_constant(value, untyped, width, &types, &target)
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        normalize(&one, PrimitiveType::F32),
        normalize(&close, PrimitiveType::F32)
    );
    assert_ne!(
        normalize(&one, PrimitiveType::F64),
        normalize(&close, PrimitiveType::F64)
    );
    assert!(matches!(&close, ConstantValue::Float(value) if value.lexeme == "1.00000001"));
}

#[test]
fn radix_integer_fit_preserves_bits_without_relaxing_typed_or_decimal_values() {
    let mut types = TypeInterner::new();
    let target = crate::TargetSpec::linux_x86_64();
    let untyped = types.intern(crate::Type::UntypedInteger);
    let s8 = types.intern(crate::Type::Primitive(PrimitiveType::S8));
    let s64 = types.intern(crate::Type::Primitive(PrimitiveType::S64));
    for (value, destination, expected) in [
        (BigInt::from(255), s8, BigInt::from(-1)),
        (BigInt::from(128), s8, BigInt::from(-128)),
        (BigInt::from(u64::MAX), s64, BigInt::from(-1)),
        (BigInt::from(1u64 << 63), s64, BigInt::from(i64::MIN)),
    ] {
        let fit = crate::constant_fit(
            &ConstantValue::Integer(value),
            untyped,
            crate::ConstantOrigin::UntypedRadixInteger,
            destination,
            &types,
            &target,
        );
        assert_eq!(fit.fitted_integer(), Some(&expected));
    }
    for (value, actual, origin) in [
        (128, untyped, crate::ConstantOrigin::Untyped),
        (-129, untyped, crate::ConstantOrigin::Untyped),
        (511, untyped, crate::ConstantOrigin::UntypedRadixInteger),
        (255, s64, crate::ConstantOrigin::Typed),
    ] {
        assert_eq!(
            crate::constant_fit(
                &ConstantValue::Integer(BigInt::from(value)),
                actual,
                origin,
                s8,
                &types,
                &target,
            ),
            crate::ConstantFit::Rejected
        );
    }
    assert_eq!(
        crate::ConstantOrigin::for_integer_literal(NumberKind::HexFloat),
        None,
        "0h float bit patterns must not acquire integer-literal origin"
    );
}

#[test]
fn untyped_complement_fits_in_the_destination_integer_width() {
    let mut types = TypeInterner::new();
    let target = crate::TargetSpec::linux_x86_64();
    let untyped = types.intern(crate::Type::UntypedInteger);
    let s8 = types.intern(crate::Type::Primitive(PrimitiveType::S8));
    let s32 = types.intern(crate::Type::Primitive(PrimitiveType::S32));
    let u8 = types.intern(crate::Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(crate::Type::Primitive(PrimitiveType::U64));
    let all_ones_u64 = ConstantValue::Integer(BigInt::from(-1));

    let fit = constant_fit(
        &all_ones_u64,
        untyped,
        crate::ConstantOrigin::UntypedBitwiseComplement,
        u64,
        &types,
        &target,
    );
    let all_ones_value = (BigInt::from(1) << 64) - 1;
    assert_eq!(fit.fitted_integer(), Some(&all_ones_value));
    assert!(fit.cost().is_some());

    let signed = constant_fit(
        &all_ones_u64,
        untyped,
        crate::ConstantOrigin::UntypedBitwiseComplement,
        s32,
        &types,
        &target,
    );
    assert!(signed.cost().is_some());
    assert_eq!(signed.fitted_integer(), None);

    let complement_255 = ConstantValue::Integer(BigInt::from(-256));
    let narrow = constant_fit(
        &complement_255,
        untyped,
        crate::ConstantOrigin::UntypedBitwiseComplement,
        u8,
        &types,
        &target,
    );
    assert_eq!(narrow.fitted_integer(), Some(&BigInt::from(0)));

    let complement_127 = ConstantValue::Integer(BigInt::from(-128));
    let signed_narrow = constant_fit(
        &complement_127,
        untyped,
        crate::ConstantOrigin::UntypedBitwiseComplement,
        s8,
        &types,
        &target,
    );
    assert!(signed_narrow.cost().is_some());

    assert_eq!(
        constant_fit(
            &all_ones_u64,
            untyped,
            crate::ConstantOrigin::Untyped,
            u64,
            &types,
            &target,
        ),
        crate::ConstantFit::Rejected
    );
}

#[test]
fn named_constant_origin_keeps_special_cases_and_the_selected_numeric_type() {
    use crate::{ConstantOrigin as Origin, Type};
    for (name, origin, value, actual, expected) in [
        (
            "named untyped radix",
            Origin::UntypedRadixInteger,
            ConstantValue::Integer(255.into()),
            Type::UntypedInteger,
            Origin::Untyped,
        ),
        (
            "named typed radix",
            Origin::UntypedRadixInteger,
            ConstantValue::Integer(255.into()),
            Type::Primitive(PrimitiveType::S64),
            Origin::Typed,
        ),
        (
            "untyped float",
            Origin::Untyped,
            ConstantValue::Float(FloatLiteral {
                lexeme: "1.5".into(),
                kind: NumberKind::DecimalFloat,
            }),
            Type::UntypedFloat,
            Origin::Untyped,
        ),
        (
            "named literal string",
            Origin::Untyped,
            ConstantValue::String(b"x".to_vec()),
            Type::Primitive(PrimitiveType::String),
            Origin::Untyped,
        ),
        (
            "ordinary bound string",
            Origin::Typed,
            ConstantValue::String(b"x".to_vec()),
            Type::Primitive(PrimitiveType::String),
            Origin::Typed,
        ),
        (
            "untyped complement",
            Origin::UntypedBitwiseComplement,
            ConstantValue::Integer((-1).into()),
            Type::UntypedInteger,
            Origin::UntypedBitwiseComplement,
        ),
        (
            "typed complement",
            Origin::TypedBitwiseComplement,
            ConstantValue::Integer((-1).into()),
            Type::Primitive(PrimitiveType::S64),
            Origin::TypedBitwiseComplement,
        ),
        (
            "converted s8 formal",
            Origin::Typed,
            ConstantValue::Integer((-1).into()),
            Type::Primitive(PrimitiveType::S8),
            Origin::Typed,
        ),
    ] {
        assert_eq!(
            origin.on_constant_reference(&value, &actual),
            expected,
            "{name}"
        );
    }
}

#[test]
fn float_literal_zero_detection_preserves_signed_zero_and_subnormals() {
    for (lexeme, kind, expected) in [
        ("0.0", NumberKind::DecimalFloat, true),
        ("-0.0", NumberKind::DecimalFloat, true),
        ("1.25", NumberKind::DecimalFloat, false),
        ("0h00000000", NumberKind::HexFloat, true),
        ("0h00000001", NumberKind::HexFloat, false),
    ] {
        assert_eq!(
            FloatLiteral {
                lexeme: lexeme.into(),
                kind,
            }
            .is_zero(),
            Some(expected),
            "{lexeme}"
        );
    }
}

#[test]
fn unbounded_integer_spelling_is_valid_before_typed_range_fit() {
    let mut constants = ConstantInterner::new();
    let (value, diagnostics) = parse_constant(b"18446744073709551616", &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let Some(ConstantValue::Integer(value)) = constants.get(value) else {
        panic!("integer value: {:?}", constants.get(value));
    };
    assert_eq!(value, &(BigInt::from(u64::MAX) + BigInt::from(1u8)));
    assert!(!integer_literal_fits(value, 64, false));
}

#[test]
fn preserves_hex_float_bit_patterns() {
    let mut constants = ConstantInterner::new();
    for (source, expected) in [
        (b"0h7fbf_ffff".as_slice(), "0h7fbfffff"),
        (b"0__h3f80__0000_", "0h3f800000"),
        (b"0h3ff0_0000_0000_0000", "0h3ff0000000000000"),
    ] {
        let (id, diagnostics) = parse_constant(source, &mut constants);
        assert!(diagnostics.is_empty(), "{source:?}: {diagnostics:?}");
        assert!(
            matches!(constants.get(id), Some(ConstantValue::Float(FloatLiteral { lexeme, kind: NumberKind::HexFloat })) if lexeme == expected),
            "{source:?}: {:?}",
            constants.get(id)
        );
    }

    let (short, diagnostics) = parse_constant(b"0h_3c_00_", &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert!(
        matches!(constants.get(short), Some(ConstantValue::Float(FloatLiteral { lexeme, kind: NumberKind::HexFloat })) if lexeme == "0h3c00"),
        "the 4-digit spelling is admitted into the existing float literal shape: {:?}",
        constants.get(short)
    );
}

#[test]
fn source_width_owns_0h_decoding_and_numerical_width_conversion() {
    let mut constants = ConstantInterner::new();
    for (source, expected) in [
        (b"0h_3c__00_".as_slice(), FloatBits::F32(0x0000_3C00)),
        (b"0H_7F80__0001_", FloatBits::F32(0x7F80_0001)),
        (
            b"0h_7ff0__0000_0000__0001_",
            FloatBits::F64(0x7FF0_0000_0000_0001),
        ),
    ] {
        let (id, diagnostics) = parse_constant(source, &mut constants);
        assert!(diagnostics.is_empty(), "{source:?}: {diagnostics:?}");
        let Some(ConstantValue::Float(literal)) = constants.get(id) else {
            panic!("{source:?} did not parse as a float literal");
        };
        assert_eq!(literal.bit_pattern(), Ok(Some(expected)), "{source:?}");
        assert_eq!(literal.bit_pattern_width(), Ok(Some(expected.width())));
    }

    let four_digit_subnormal = FloatBits::F32(1);
    assert_eq!(four_digit_subnormal.to_f64_bits(), 0x36A0_0000_0000_0000);
    assert_eq!(
        FloatBits::F32(0x3F80_0000).to_f64_bits(),
        0x3FF0_0000_0000_0000
    );
    assert_eq!(
        FloatBits::F32(0x7F80_0001).convert_to(FloatWidth::F32),
        FloatBits::F32(0x7F80_0001),
        "same-width transport retains signaling NaN payload bits"
    );
    assert_eq!(
        FloatBits::F64(0x7FF0_0000_0000_0001).convert_to(FloatWidth::F64),
        FloatBits::F64(0x7FF0_0000_0000_0001),
        "same-width transport retains signaling NaN payload bits"
    );
    assert_eq!(FloatBits::F32(1).negated(), FloatBits::F32(0x8000_0001));
    assert_eq!(
        FloatBits::F64(0x7FF0_0000_0000_0001).negated(),
        FloatBits::F64(0xFFF0_0000_0000_0001)
    );

    let (negative, diagnostics) = parse_constant(b"-0h0001", &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let Some(ConstantValue::Float(negative)) = constants.get(negative) else {
        panic!("negative 0h literal did not parse as a float");
    };
    assert_eq!(
        negative.bit_pattern(),
        Ok(Some(FloatBits::F32(0x8000_0001)))
    );
}

#[test]
fn hexadecimal_mantissa_floats_decode_at_each_target_width() {
    let mut constants = ConstantInterner::new();
    for (source, f32_bits, f64_bits) in [
        (b"0x1._8p+1".as_slice(), 0x4040_0000, 0x4008_0000_0000_0000),
        (b"0X1.8P+1", 0x4040_0000, 0x4008_0000_0000_0000),
        (b"0x1.0p-149", 0x0000_0001, 0x36A0_0000_0000_0000),
        (b"-0x1.0p-149", 0x8000_0001, 0xB6A0_0000_0000_0000),
        (b"0x1.0p-1074", 0x0000_0000, 0x0000_0000_0000_0001),
        (b"0x1.fffffep+127", 0x7F7F_FFFF, 0x47EF_FFFF_E000_0000),
        (b"0x1.0000000000001p+0", 0x3F80_0000, 0x3FF0_0000_0000_0001),
        (b"-0x0.0p+0", 0x8000_0000, 0x8000_0000_0000_0000),
        (b"-0x1.8p+1", 0xC040_0000, 0xC008_0000_0000_0000),
    ] {
        let (id, diagnostics) = parse_constant(source, &mut constants);
        assert!(diagnostics.is_empty(), "{source:?}: {diagnostics:?}");
        let Some(ConstantValue::Float(literal)) = constants.get(id) else {
            panic!("{source:?} did not parse as a float literal");
        };
        assert_eq!(literal.bit_pattern(), Ok(None), "{source:?}");
        assert_eq!(
            literal.bits_at_width(FloatWidth::F32),
            Ok(FloatBits::F32(f32_bits)),
            "{source:?} as f32"
        );
        assert_eq!(
            literal.bits_at_width(FloatWidth::F64),
            Ok(FloatBits::F64(f64_bits)),
            "{source:?} as f64"
        );
    }
}

#[test]
fn float_literal_normalization_uses_actual_then_selected_target_width() {
    let mut constants = ConstantInterner::new();
    let (source, diagnostics) = parse_constant(b"0h3c00", &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let Some(ConstantValue::Float(source)) = constants.get(source) else {
        panic!("four-digit 0h did not parse as a float");
    };
    assert_eq!(
        source
            .converted_to_width(FloatWidth::F32, FloatWidth::F64)
            .unwrap()
            .bit_pattern(),
        Ok(Some(FloatBits::F64(0x377E_0000_0000_0000)))
    );
    assert!(matches!(
        source.converted_to_width(FloatWidth::F64, FloatWidth::F64),
        Err(FloatLiteralError::SourceWidthMismatch {
            literal: FloatWidth::F32,
            actual: FloatWidth::F64,
        })
    ));

    let (source, diagnostics) = parse_constant(b"0x1.000001p+0", &mut constants);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let Some(ConstantValue::Float(source)) = constants.get(source) else {
        panic!("hexadecimal mantissa did not parse as a float");
    };
    let rounded_from_f32 = source
        .converted_to_width(FloatWidth::F32, FloatWidth::F64)
        .unwrap();
    assert_eq!(
        rounded_from_f32.bit_pattern(),
        Ok(Some(FloatBits::F64(0x3FF0_0000_0000_0000))),
        "round the source at its checked f32 width before widening"
    );
}

#[test]
fn malformed_internal_bit_pattern_has_a_typed_error() {
    for (lexeme, expected) in [
        ("0h____", FloatBitPatternError::Empty),
        ("0h12345", FloatBitPatternError::InvalidWidth { digits: 5 }),
        ("0h12xz", FloatBitPatternError::InvalidDigit { offset: 4 }),
    ] {
        let literal = FloatLiteral {
            lexeme: lexeme.into(),
            kind: NumberKind::HexFloat,
        };
        assert_eq!(literal.bit_pattern(), Err(expected), "{lexeme}");
    }
    assert_eq!(
        FloatLiteral {
            lexeme: "0x1.fp+2".into(),
            kind: NumberKind::HexFloat,
        }
        .bit_pattern(),
        Ok(None),
        "hexadecimal mantissa literals are not 0h bit patterns"
    );
}

#[test]
fn integer_literal_fits_matches_the_inclusive_range_of_each_width() {
    for bits in 1..=17u16 {
        for signed in [false, true] {
            let (lower, upper) = if signed {
                (-(1i64 << (bits - 1)), (1i64 << (bits - 1)) - 1)
            } else {
                (0, (1i64 << bits) - 1)
            };
            for value in -(1i64 << 18)..=(1i64 << 18) {
                assert_eq!(
                    integer_literal_fits(&BigInt::from(value), bits, signed),
                    (lower..=upper).contains(&value),
                    "{value} in {}{bits}",
                    if signed { "s" } else { "u" }
                );
            }
        }
    }
    let wide = BigInt::from(u64::MAX);
    assert!(integer_literal_fits(&wide, 64, false));
    assert!(!integer_literal_fits(&wide, 64, true));
    assert!(integer_literal_fits(&BigInt::from(i64::MIN), 64, true));
    assert!(!integer_literal_fits(
        &(BigInt::from(i64::MIN) - 1),
        64,
        true
    ));
}

#[test]
fn integer_to_pointer_normalization_uses_source_signedness_and_target_width() {
    let pointer_max = (BigInt::from(1u8) << 64usize) - BigInt::from(1u8);
    let target = TargetSpec::linux_x86_64();
    for (name, value, source_bits, source_signed, expected) in [
        (
            "s8 negative",
            BigInt::from(-1),
            8,
            true,
            pointer_max.clone(),
        ),
        (
            "s32 negative",
            BigInt::from(-1),
            32,
            true,
            pointer_max.clone(),
        ),
        (
            "s64 negative",
            BigInt::from(-1),
            64,
            true,
            pointer_max.clone(),
        ),
        (
            "u32 high bit",
            BigInt::from(0xFFFF_FFFFu64),
            32,
            false,
            BigInt::from(0xFFFF_FFFFu64),
        ),
        (
            "u128 truncation",
            (BigInt::from(1u8) << 64usize) + BigInt::from(7u8),
            128,
            false,
            BigInt::from(7u8),
        ),
    ] {
        assert_eq!(
            normalize_integer_to_pointer(&value, source_bits, source_signed, &target),
            Some(expected),
            "{name}"
        );
    }

    assert_eq!(
        integer_pointer_cast(8, true, 64),
        Some(IntegerPointerCast::SignExtend)
    );
    assert_eq!(
        integer_pointer_cast(32, false, 64),
        Some(IntegerPointerCast::ZeroExtend)
    );
    assert_eq!(
        integer_pointer_cast(64, true, 64),
        Some(IntegerPointerCast::Identity)
    );
    assert_eq!(
        integer_pointer_cast(128, false, 64),
        Some(IntegerPointerCast::Truncate)
    );
    assert_eq!(integer_pointer_cast(0, false, 64), None);
}

#[test]
fn selected_integer_reinterpret_uses_source_width_bits_not_numeric_conversion() {
    for (integer, representation, width, expected) in [
        (
            0x3F80_0000i64,
            IntegerRepresentation {
                bits: 32,
                signed: false,
            },
            FloatWidth::F32,
            FloatBits::F32(0x3F80_0000),
        ),
        (
            -1,
            IntegerRepresentation {
                bits: 32,
                signed: true,
            },
            FloatWidth::F32,
            FloatBits::F32(0xFFFF_FFFF),
        ),
        (
            0x3FF0_0000_0000_0000,
            IntegerRepresentation {
                bits: 64,
                signed: false,
            },
            FloatWidth::F64,
            FloatBits::F64(0x3FF0_0000_0000_0000),
        ),
        (
            -1,
            IntegerRepresentation {
                bits: 64,
                signed: true,
            },
            FloatWidth::F64,
            FloatBits::F64(0xFFFF_FFFF_FFFF_FFFF),
        ),
    ] {
        let value = ConstantValue::Integer(integer.into());
        let source = ConstantNumericType::Integer(representation);
        let target = ConstantNumericTarget::Float(width);
        let NumericConstantCastResult::Value(ConstantValue::Float(reinterpreted)) =
            numeric_cast_result(&value, source, target, ConstantNumericCastMode::Reinterpret)
                .expect("selected reinterpretation")
        else {
            panic!("selected integer representation must materialize float bits");
        };
        assert_eq!(reinterpreted.bit_pattern(), Ok(Some(expected)));
        let NumericConstantCastResult::Value(ConstantValue::Float(converted)) =
            numeric_cast_result(&value, source, target, ConstantNumericCastMode::Checked)
                .expect("selected numeric conversion")
        else {
            panic!("numeric conversion must materialize a float");
        };
        assert_ne!(converted.bit_pattern(), Ok(Some(expected)));
    }
}

#[test]
fn float_casts_check_truncated_fit_and_reject_nonfinite_inputs() {
    let signed = ConstantNumericTarget::Integer(IntegerRepresentation {
        bits: 8,
        signed: true,
    });
    let cast = |literal: FloatLiteral, mode| {
        numeric_cast_result(
            &ConstantValue::Float(literal),
            ConstantNumericType::Float(FloatWidth::F64),
            signed,
            mode,
        )
    };
    let decimal = |s: &str| FloatLiteral {
        kind: NumberKind::DecimalFloat,
        lexeme: s.into(),
    };
    assert_eq!(
        cast(decimal("127.9"), ConstantNumericCastMode::Checked),
        Ok(NumericConstantCastResult::Value(ConstantValue::Integer(
            127.into()
        )))
    );
    assert_eq!(
        cast(decimal("128.0"), ConstantNumericCastMode::Checked),
        Err(FloatEvaluationError::CastOutOfBounds)
    );
    for mode in [
        ConstantNumericCastMode::Checked,
        ConstantNumericCastMode::Unchecked,
        ConstantNumericCastMode::Truncate,
    ] {
        assert_eq!(
            cast(
                FloatLiteral::from_bit_pattern(FloatBits::F64(0x7FF0000000000001)),
                mode
            ),
            Err(FloatEvaluationError::NonFiniteCast)
        );
    }
}
#[test]
fn selected_float_precision_controls_intermediate_rounding_and_comparison() {
    for (width, large, one, expected) in [
        (
            FloatWidth::F32,
            FloatBits::F32(0x4B800000),
            FloatBits::F32(0x3F800000),
            FloatBits::F32(0),
        ),
        (
            FloatWidth::F64,
            FloatBits::F64(0x4170000000000000),
            FloatBits::F64(0x3FF0000000000000),
            FloatBits::F64(0x3FF0000000000000),
        ),
    ] {
        let precision = ConstantFloatPrecision::Typed(width);
        let value = |bits| ConstantValue::Float(FloatLiteral::from_bit_pattern(bits));
        let a = value(large);
        let op = |op, a: &ConstantValue, b: &ConstantValue| {
            super::super::float_arithmetic::float_binary_result(op, precision, a, b)
                .unwrap()
                .unwrap()
        };
        let one = value(one);
        let sum = op(ConstantBinaryOperation::Add, &a, &one);
        let ConstantValue::Float(diff) = op(ConstantBinaryOperation::Subtract, &sum, &a) else {
            panic!("expected float")
        };
        assert_eq!(diff.bits_at_width(width), Ok(expected));
        assert_eq!(
            float_compare_result(
                ConstantBinaryOperation::Equal,
                precision,
                &a,
                &ConstantValue::Integer(16777217.into())
            ),
            Ok(Some(width == FloatWidth::F32))
        );
    }
}
#[test]
fn narrow_integer_casts_keep_the_selected_residue() {
    for mode in [
        ConstantNumericCastMode::Unchecked,
        ConstantNumericCastMode::Truncate,
    ] {
        for (input, signed, expected) in [(352, false, 96), (255, true, -1), (-1, false, 255)] {
            assert_eq!(
                numeric_cast_result(
                    &ConstantValue::Integer(input.into()),
                    ConstantNumericType::UntypedInteger,
                    ConstantNumericTarget::Integer(IntegerRepresentation { bits: 8, signed }),
                    mode
                ),
                Ok(NumericConstantCastResult::Value(ConstantValue::Integer(
                    expected.into()
                )))
            );
        }
    }
    assert_eq!(
        numeric_cast_result(
            &ConstantValue::Float(FloatLiteral {
                kind: NumberKind::DecimalFloat,
                lexeme: "1e100".into()
            }),
            ConstantNumericType::Float(FloatWidth::F64),
            ConstantNumericTarget::Integer(IntegerRepresentation {
                bits: 64,
                signed: true
            }),
            ConstantNumericCastMode::Unchecked
        ),
        Ok(NumericConstantCastResult::Value(ConstantValue::Integer(
            0.into()
        )))
    );
}
