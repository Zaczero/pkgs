use super::*;

pub(super) fn differential_case_scalar() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let four = constants.intern(ConstantValue::Integer(4.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(31), signature);
    let entry = builder.create_block();
    let left = builder.append_constant(entry, s32, seven, None).unwrap();
    let right = builder.append_constant(entry, s32, four, None).unwrap();
    let result = builder
        .append_binary(
            entry,
            s32,
            left,
            right,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();

    DifferentialCase {
        name: "scalar arithmetic".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("differential".into(), function)],
        entry: "differential",
        expectation: DifferentialExpectation::Value(11),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_scalar_matrix(selected: Option<&[&str]>) -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s64 = differential_integer_type(&mut types, "s64");
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let signature = differential_signature(Vec::new(), vec![s64]);
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(3000), signature);
    let entry = builder.create_block();
    let one = differential_integer_constant(&mut builder, &mut constants, entry, s64, 1);
    let mut verdict = one;
    let mut included = 0usize;

    let unsigned_edges: IntegerCases<'_, u128> = &[
        ("u8", 8, &[
            (200, 100),
            (128, 127),
            (255, 0),
            (255, 255),
            (0, 255),
            (1, 0),
        ]),
        ("u16", 16, &[
            (32768, 32767),
            (65535, 0),
            (65535, 65535),
            (1, 0),
        ]),
        ("u32", 32, &[
            (0x8000_0000, 0x7FFF_FFFF),
            (0xFFFF_FFFF, 0),
            (1, 0),
        ]),
        ("u64", 64, &[
            (0x8000_0000_0000_0000, 0x7FFF_FFFF_FFFF_FFFF),
            (0xFFFF_FFFF_FFFF_FFFF, 0),
            (1, 0),
        ]),
    ];
    for &(name, _bits, pairs) in unsigned_edges {
        let ty = differential_integer_type(&mut types, name);
        for &(left, right) in pairs {
            for (symbol, op, expected) in [
                ("<", CompareOp::Less, left < right),
                ("<=", CompareOp::LessEqual, left <= right),
                (">", CompareOp::Greater, left > right),
                (">=", CompareOp::GreaterEqual, left >= right),
                ("==", CompareOp::Equal, left == right),
                ("!=", CompareOp::NotEqual, left != right),
            ] {
                let case_name = format!("{name}_{left}_{symbol}_{right}");
                if !differential_selected(selected, &case_name) {
                    continue;
                }
                let left_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::try_from(left).unwrap(),
                );
                let right_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::try_from(right).unwrap(),
                );
                let result = builder
                    .append_compare(entry, bool_ty, left_value, right_value, op, None)
                    .unwrap();
                let result = differential_as_s64(&mut builder, entry, s64, bool_ty, result);
                verdict = differential_check_expected(
                    &mut builder,
                    &mut constants,
                    entry,
                    s64,
                    bool_ty,
                    verdict,
                    result,
                    i64::from(expected),
                );
                included += 1;
            }
        }
    }

    let signed_edges: IntegerCases<'_, i128> = &[
        ("s8", 8, &[
            (-128, 127),
            (-1, 1),
            (-128, -128),
            (127, -128),
            (0, -1),
        ]),
        ("s16", 16, &[(-32768, 1), (-1, 1), (32767, -32768)]),
        ("s32", 32, &[
            (i128::from(i32::MIN), 1),
            (-1, 1),
            (i128::from(i32::MAX), i128::from(i32::MIN)),
        ]),
        ("s64", 64, &[
            (i128::from(i64::MIN), 1),
            (-1, 1),
            (i128::from(i64::MAX), -1),
        ]),
    ];
    for &(name, _bits, pairs) in signed_edges {
        let ty = differential_integer_type(&mut types, name);
        for &(left, right) in pairs {
            for (symbol, op, expected) in [
                ("<", CompareOp::Less, left < right),
                (">", CompareOp::Greater, left > right),
                ("==", CompareOp::Equal, left == right),
                ("!=", CompareOp::NotEqual, left != right),
            ] {
                let case_name = format!("{name}_{left}_{symbol}_{right}");
                if !differential_selected(selected, &case_name) {
                    continue;
                }
                let left_value =
                    differential_integer_constant(&mut builder, &mut constants, entry, ty, left);
                let right_value =
                    differential_integer_constant(&mut builder, &mut constants, entry, ty, right);
                let result = builder
                    .append_compare(entry, bool_ty, left_value, right_value, op, None)
                    .unwrap();
                let result = differential_as_s64(&mut builder, entry, s64, bool_ty, result);
                verdict = differential_check_expected(
                    &mut builder,
                    &mut constants,
                    entry,
                    s64,
                    bool_ty,
                    verdict,
                    result,
                    i64::from(expected),
                );
                included += 1;
            }
        }
    }

    let unsigned_arithmetic: IntegerCases<'_, u128> = &[
        ("u8", 8, &[
            (200, 100),
            (255, 1),
            (255, 255),
            (128, 128),
            (1, 255),
        ]),
        ("u16", 16, &[(65535, 1), (32768, 32768), (1, 65535)]),
        ("u32", 32, &[
            (0xFFFF_FFFF, 1),
            (0x8000_0000, 0x8000_0000),
            (0xFFFF_FFFF, 0xFFFF_FFFF),
        ]),
        ("u64", 64, &[
            (0xFFFF_FFFF_FFFF_FFFF, 1),
            (0x8000_0000_0000_0000, 0x8000_0000_0000_0000),
        ]),
    ];
    for &(name, bits, pairs) in unsigned_arithmetic {
        let ty = differential_integer_type(&mut types, name);
        for &(left, right) in pairs {
            for (symbol, op, value) in [
                (
                    "+",
                    BinaryOp::Add,
                    differential_wrap_u(left.wrapping_add(right), bits),
                ),
                (
                    "-",
                    BinaryOp::Sub,
                    differential_wrap_u(left.wrapping_sub(right), bits),
                ),
                (
                    "*",
                    BinaryOp::Mul,
                    differential_wrap_u(left.wrapping_mul(right), bits),
                ),
                ("&", BinaryOp::And, left & right),
                ("|", BinaryOp::Or, left | right),
                ("^", BinaryOp::Xor, left ^ right),
            ] {
                let case_name = format!("{name}_{left}_{symbol}_{right}");
                if !differential_selected(selected, &case_name) {
                    continue;
                }
                let left_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::try_from(left).unwrap(),
                );
                let right_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::try_from(right).unwrap(),
                );
                let result = builder
                    .append_binary(
                        entry,
                        ty,
                        left_value,
                        right_value,
                        op,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                let result = differential_as_s64(&mut builder, entry, s64, ty, result);
                verdict = differential_check_expected(
                    &mut builder,
                    &mut constants,
                    entry,
                    s64,
                    bool_ty,
                    verdict,
                    result,
                    differential_u_as_i64(value, bits),
                );
                included += 1;
            }
            if let (Some(quotient), Some(remainder)) =
                (left.checked_div(right), left.checked_rem(right))
            {
                for (suffix, op, value) in [
                    ("div", BinaryOp::Div, quotient),
                    ("rem", BinaryOp::Rem, remainder),
                ] {
                    let case_name = format!("{name}_{left}_{suffix}_{right}");
                    if !differential_selected(selected, &case_name) {
                        continue;
                    }
                    let left_value = differential_integer_constant(
                        &mut builder,
                        &mut constants,
                        entry,
                        ty,
                        i128::try_from(left).unwrap(),
                    );
                    let right_value = differential_integer_constant(
                        &mut builder,
                        &mut constants,
                        entry,
                        ty,
                        i128::try_from(right).unwrap(),
                    );
                    let result = builder
                        .append_binary(
                            entry,
                            ty,
                            left_value,
                            right_value,
                            op,
                            OverflowMode::Wrapping,
                            None,
                        )
                        .unwrap();
                    let result = differential_as_s64(&mut builder, entry, s64, ty, result);
                    verdict = differential_check_expected(
                        &mut builder,
                        &mut constants,
                        entry,
                        s64,
                        bool_ty,
                        verdict,
                        result,
                        differential_u_as_i64(value, bits),
                    );
                    included += 1;
                }
            }
        }
        let x = pairs[0].0;
        let case_name = format!("{name}_not_{x}");
        if differential_selected(selected, &case_name) {
            let left_value = differential_integer_constant(
                &mut builder,
                &mut constants,
                entry,
                ty,
                i128::try_from(x).unwrap(),
            );
            let mask = differential_wrap_u(!0, bits);
            let mask_value = differential_integer_constant(
                &mut builder,
                &mut constants,
                entry,
                ty,
                i128::try_from(mask).unwrap(),
            );
            let result = builder
                .append_binary(
                    entry,
                    ty,
                    left_value,
                    mask_value,
                    BinaryOp::Xor,
                    OverflowMode::Wrapping,
                    None,
                )
                .unwrap();
            let result = differential_as_s64(&mut builder, entry, s64, ty, result);
            verdict = differential_check_expected(
                &mut builder,
                &mut constants,
                entry,
                s64,
                bool_ty,
                verdict,
                result,
                differential_u_as_i64(!x, bits),
            );
            included += 1;
        }
        let base = if bits == 8 { 200 } else { 1u128 << (bits - 2) };
        for amount in [0u32, 1, bits as u32 - 1, bits as u32, bits as u32 + 1] {
            for (suffix, op, value) in [
                (
                    "shl",
                    BinaryOp::Shl,
                    if amount >= bits as u32 {
                        0
                    } else {
                        differential_wrap_u(base << amount, bits)
                    },
                ),
                (
                    "shr",
                    BinaryOp::Shr,
                    if amount >= bits as u32 {
                        0
                    } else {
                        base >> amount
                    },
                ),
            ] {
                let case_name = format!("{name}_{base}_{suffix}_{amount}");
                if !differential_selected(selected, &case_name) {
                    continue;
                }
                let left_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::try_from(base).unwrap(),
                );
                let right_value = differential_integer_constant(
                    &mut builder,
                    &mut constants,
                    entry,
                    ty,
                    i128::from(amount),
                );
                let result = builder
                    .append_binary(
                        entry,
                        ty,
                        left_value,
                        right_value,
                        op,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                let result = differential_as_s64(&mut builder, entry, s64, ty, result);
                verdict = differential_check_expected(
                    &mut builder,
                    &mut constants,
                    entry,
                    s64,
                    bool_ty,
                    verdict,
                    result,
                    differential_u_as_i64(value, bits),
                );
                included += 1;
            }
        }
    }

    let signed_arithmetic: IntegerCases<'_, i128> = &[
        ("s8", 8, &[(-128, 1), (127, 1), (-1, -1), (100, -50)]),
        ("s16", 16, &[(-32768, 1), (32767, 1), (-1, -1)]),
        ("s32", 32, &[
            (i128::from(i32::MIN), 1),
            (i128::from(i32::MAX), 1),
            (-1, -1),
        ]),
        ("s64", 64, &[
            (i128::from(i64::MIN), 1),
            (i128::from(i64::MAX), 1),
            (-1, -1),
        ]),
    ];
    for &(name, bits, pairs) in signed_arithmetic {
        let ty = differential_integer_type(&mut types, name);
        for &(left, right) in pairs {
            for (symbol, op, value) in [
                (
                    "+",
                    BinaryOp::Add,
                    differential_wrap_s(left.wrapping_add(right), bits),
                ),
                (
                    "-",
                    BinaryOp::Sub,
                    differential_wrap_s(left.wrapping_sub(right), bits),
                ),
            ] {
                let case_name = format!("{name}_{left}_{symbol}_{right}");
                if !differential_selected(selected, &case_name) {
                    continue;
                }
                let left_value =
                    differential_integer_constant(&mut builder, &mut constants, entry, ty, left);
                let right_value =
                    differential_integer_constant(&mut builder, &mut constants, entry, ty, right);
                let result = builder
                    .append_binary(
                        entry,
                        ty,
                        left_value,
                        right_value,
                        op,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                let result = differential_as_s64(&mut builder, entry, s64, ty, result);
                verdict = differential_check_expected(
                    &mut builder,
                    &mut constants,
                    entry,
                    s64,
                    bool_ty,
                    verdict,
                    result,
                    value as i64,
                );
                included += 1;
            }
            if right != 0 && !(left == -(1i128 << (bits - 1)) && right == -1) {
                for (suffix, op, value) in [
                    ("div", BinaryOp::Div, left / right),
                    ("rem", BinaryOp::Rem, left % right),
                ] {
                    let case_name = format!("{name}_{left}_{suffix}_{right}");
                    if !differential_selected(selected, &case_name) {
                        continue;
                    }
                    let left_value = differential_integer_constant(
                        &mut builder,
                        &mut constants,
                        entry,
                        ty,
                        left,
                    );
                    let right_value = differential_integer_constant(
                        &mut builder,
                        &mut constants,
                        entry,
                        ty,
                        right,
                    );
                    let result = builder
                        .append_binary(
                            entry,
                            ty,
                            left_value,
                            right_value,
                            op,
                            OverflowMode::Wrapping,
                            None,
                        )
                        .unwrap();
                    let result = differential_as_s64(&mut builder, entry, s64, ty, result);
                    verdict = differential_check_expected(
                        &mut builder,
                        &mut constants,
                        entry,
                        s64,
                        bool_ty,
                        verdict,
                        result,
                        value as i64,
                    );
                    included += 1;
                }
            }
        }
        let neg = -(1i128 << (bits - 1));
        for amount in [0u32, 1, bits as u32 - 1, bits as u32, bits as u32 + 1] {
            let value = if amount >= bits as u32 {
                -1
            } else {
                neg >> amount
            };
            let case_name = format!("{name}_{neg}_ashr_{amount}");
            if !differential_selected(selected, &case_name) {
                continue;
            }
            let left_value =
                differential_integer_constant(&mut builder, &mut constants, entry, ty, neg);
            let right_value = differential_integer_constant(
                &mut builder,
                &mut constants,
                entry,
                ty,
                i128::from(amount),
            );
            let result = builder
                .append_binary(
                    entry,
                    ty,
                    left_value,
                    right_value,
                    BinaryOp::Shr,
                    OverflowMode::Wrapping,
                    None,
                )
                .unwrap();
            let result = differential_as_s64(&mut builder, entry, s64, ty, result);
            verdict = differential_check_expected(
                &mut builder,
                &mut constants,
                entry,
                s64,
                bool_ty,
                verdict,
                result,
                value as i64,
            );
            included += 1;
        }
    }

    for (case_name, ty_name, left, right, expected) in [
        ("checked_s32_add", "s32", 100i128, 200i128, 300i64),
        ("checked_u8_add", "u8", 100i128, 50i128, 150i64),
    ] {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let ty = differential_integer_type(&mut types, ty_name);
        let left = differential_integer_constant(&mut builder, &mut constants, entry, ty, left);
        let right = differential_integer_constant(&mut builder, &mut constants, entry, ty, right);
        let result = builder
            .append_binary(
                entry,
                ty,
                left,
                right,
                BinaryOp::Add,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        let result = differential_as_s64(&mut builder, entry, s64, ty, result);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            result,
            expected,
        );
        included += 1;
    }

    let cast_cases: &[(&str, &str, i128, &str, i64)] = &[
        ("cast_u8_200_to_s8", "u8", 200, "s8", -56),
        ("cast_u8_200_to_u16", "u8", 200, "u16", 200),
        ("cast_s8_-1_to_u8", "s8", -1, "u8", 255),
        ("cast_s8_-1_to_s16", "s8", -1, "s16", -1),
        ("cast_u16_65535_to_u8", "u16", 65535, "u8", 255),
        ("cast_u16_65535_to_s16", "u16", 65535, "s16", -1),
        ("cast_s16_-32768_to_u16", "s16", -32768, "u16", 32768),
        (
            "cast_u32_0x80000000_to_s32",
            "u32",
            0x8000_0000,
            "s32",
            i64::from(i32::MIN),
        ),
        ("cast_s32_-1_to_u32", "s32", -1, "u32", 0xFFFF_FFFF),
        ("cast_s32_-1_to_s64", "s32", -1, "s64", -1),
        (
            "cast_u64_0xffffffffffffffff_to_s64",
            "u64",
            0xFFFF_FFFF_FFFF_FFFF,
            "s64",
            -1,
        ),
    ];
    for &(case_name, from_name, value, to_name, expected) in cast_cases {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let from_ty = differential_integer_type(&mut types, from_name);
        let to_ty = differential_integer_type(&mut types, to_name);
        let source =
            differential_integer_constant(&mut builder, &mut constants, entry, from_ty, value);
        let cast = builder
            .append_cast(entry, to_ty, source, CastKind::Truncate, None)
            .unwrap();
        let cast = differential_as_s64(&mut builder, entry, s64, to_ty, cast);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            cast,
            expected,
        );
        included += 1;
    }

    let float32 = types.intern(Type::Primitive(PrimitiveType::F32));
    let float64 = types.intern(Type::Primitive(PrimitiveType::F64));
    let float_binary_cases: &[(&str, TypeId, &str, &str, BinaryOp, &str)] = &[
        ("f32_add", float32, "1.5", "2.25", BinaryOp::Add, "3.75"),
        ("f32_sub", float32, "3.5", "1.25", BinaryOp::Sub, "2.25"),
        ("f32_mul", float32, "2.0", "3.0", BinaryOp::Mul, "6.0"),
        ("f32_div", float32, "9.0", "2.0", BinaryOp::Div, "4.5"),
        ("f32_rem", float32, "5.5", "2.0", BinaryOp::Rem, "1.5"),
        ("f64_add", float64, "1.5", "2.25", BinaryOp::Add, "3.75"),
    ];
    for &(case_name, ty, left, right, op, expected) in float_binary_cases {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let left = differential_float_constant(&mut builder, &mut constants, entry, ty, left);
        let right = differential_float_constant(&mut builder, &mut constants, entry, ty, right);
        let actual = builder
            .append_binary(entry, ty, left, right, op, OverflowMode::Checked, None)
            .unwrap();
        let expected =
            differential_float_constant(&mut builder, &mut constants, entry, ty, expected);
        let equal = builder
            .append_compare(entry, bool_ty, actual, expected, CompareOp::Equal, None)
            .unwrap();
        let equal = differential_as_s64(&mut builder, entry, s64, bool_ty, equal);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            equal,
            1,
        );
        included += 1;
    }

    if differential_selected(selected, "f32_underflow_preserves_negative_zero") {
        let least_subnormal = differential_float_constant(
            &mut builder,
            &mut constants,
            entry,
            float32,
            "-1.401298464324817e-45",
        );
        let half = differential_float_constant(&mut builder, &mut constants, entry, float32, "0.5");
        let one = differential_float_constant(&mut builder, &mut constants, entry, float32, "1.0");
        let zero = differential_float_constant(&mut builder, &mut constants, entry, float32, "0.0");
        let underflow = builder
            .append_binary(
                entry,
                float32,
                least_subnormal,
                half,
                BinaryOp::Mul,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        let reciprocal = builder
            .append_binary(
                entry,
                float32,
                one,
                underflow,
                BinaryOp::Div,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
        let negative_infinity = builder
            .append_compare(entry, bool_ty, reciprocal, zero, CompareOp::Less, None)
            .unwrap();
        let negative_infinity =
            differential_as_s64(&mut builder, entry, s64, bool_ty, negative_infinity);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            negative_infinity,
            1,
        );
        included += 1;
    }

    let float_compare_cases: &[(&str, TypeId, &str, &str, CompareOp, i64)] = &[
        ("f32_lt", float32, "1.0", "2.0", CompareOp::Less, 1),
        ("f32_nan_lt", float32, "1.0", "nan", CompareOp::Less, 0),
        ("f32_nan_eq", float32, "nan", "nan", CompareOp::Equal, 0),
        ("f32_nan_ne", float32, "nan", "nan", CompareOp::NotEqual, 1),
    ];
    for &(case_name, ty, left, right, op, expected) in float_compare_cases {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let left = differential_float_constant(&mut builder, &mut constants, entry, ty, left);
        let right = differential_float_constant(&mut builder, &mut constants, entry, ty, right);
        let actual = builder
            .append_compare(entry, bool_ty, left, right, op, None)
            .unwrap();
        let actual = differential_as_s64(&mut builder, entry, s64, bool_ty, actual);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            actual,
            expected,
        );
        included += 1;
    }

    let f32_value =
        differential_float_constant(&mut builder, &mut constants, entry, float32, "3.75");
    if differential_selected(selected, "f32_to_s32") {
        let cast = builder
            .append_cast(
                entry,
                differential_integer_type(&mut types, "s32"),
                f32_value,
                CastKind::Explicit,
                None,
            )
            .unwrap();
        let cast = differential_as_s64(
            &mut builder,
            entry,
            s64,
            differential_integer_type(&mut types, "s32"),
            cast,
        );
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            cast,
            3,
        );
        included += 1;
    }
    if differential_selected(selected, "f64_to_s32_trunc_neg") {
        let value =
            differential_float_constant(&mut builder, &mut constants, entry, float64, "-2.9");
        let s32 = differential_integer_type(&mut types, "s32");
        let cast = builder
            .append_cast(entry, s32, value, CastKind::Explicit, None)
            .unwrap();
        let cast = differential_as_s64(&mut builder, entry, s64, s32, cast);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            cast,
            -2,
        );
        included += 1;
    }
    if differential_selected(selected, "s32_to_f32") {
        let s32 = differential_integer_type(&mut types, "s32");
        let value = differential_integer_constant(&mut builder, &mut constants, entry, s32, 42);
        let cast = builder
            .append_cast(entry, float32, value, CastKind::Explicit, None)
            .unwrap();
        let expected =
            differential_float_constant(&mut builder, &mut constants, entry, float32, "42.0");
        let equal = builder
            .append_compare(entry, bool_ty, cast, expected, CompareOp::Equal, None)
            .unwrap();
        let equal = differential_as_s64(&mut builder, entry, s64, bool_ty, equal);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            equal,
            1,
        );
        included += 1;
    }

    let bool_cases: &[(&str, bool, bool, BinaryOp, i64)] = &[
        ("bool_and_tt", true, true, BinaryOp::And, 1),
        ("bool_and_tf", true, false, BinaryOp::And, 0),
        ("bool_or_ff", false, false, BinaryOp::Or, 0),
    ];
    for &(case_name, left, right, op, expected) in bool_cases {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let left = differential_bool_constant(&mut builder, &mut constants, entry, bool_ty, left);
        let right = differential_bool_constant(&mut builder, &mut constants, entry, bool_ty, right);
        let actual = builder
            .append_binary(
                entry,
                bool_ty,
                left,
                right,
                op,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        let actual = differential_as_s64(&mut builder, entry, s64, bool_ty, actual);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            actual,
            expected,
        );
        included += 1;
    }
    for (case_name, left, right, op, expected) in [
        ("bool_not", false, false, CompareOp::Equal, 1),
        ("bool_eq", true, false, CompareOp::Equal, 0),
        ("bool_ne", true, false, CompareOp::NotEqual, 1),
    ] {
        if !differential_selected(selected, case_name) {
            continue;
        }
        let left = differential_bool_constant(&mut builder, &mut constants, entry, bool_ty, left);
        let right = differential_bool_constant(&mut builder, &mut constants, entry, bool_ty, right);
        let actual = builder
            .append_compare(entry, bool_ty, left, right, op, None)
            .unwrap();
        let actual = differential_as_s64(&mut builder, entry, s64, bool_ty, actual);
        verdict = differential_check_expected(
            &mut builder,
            &mut constants,
            entry,
            s64,
            bool_ty,
            verdict,
            actual,
            expected,
        );
        included += 1;
    }

    assert!(included > 0, "differential scalar selection is empty");
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![verdict],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: if selected.is_some() {
            "scalar backend smoke"
        } else {
            "scalar backend matrix"
        }
        .into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("scalar_matrix".into(), function)],
        entry: "scalar_matrix",
        expectation: DifferentialExpectation::Value(1),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_narrowed_binary_operands() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s8 = differential_integer_type(&mut types, "s8");
    let s64 = differential_integer_type(&mut types, "s64");
    let mut constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(3010),
        differential_signature(Vec::new(), vec![s64]),
    );
    let entry = builder.create_block();
    let wide = differential_integer_constant(&mut builder, &mut constants, entry, s64, 256);
    let divisor = differential_integer_constant(&mut builder, &mut constants, entry, s64, 2);
    let wide_narrow = builder
        .append_cast(entry, s8, wide, CastKind::Truncate, None)
        .unwrap();
    let divisor_narrow = builder
        .append_cast(entry, s8, divisor, CastKind::Truncate, None)
        .unwrap();
    let quotient = builder
        .append_binary(
            entry,
            s8,
            wide_narrow,
            divisor_narrow,
            BinaryOp::Div,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let quotient = differential_as_s64(&mut builder, entry, s64, s8, quotient);

    let divisor = differential_integer_constant(&mut builder, &mut constants, entry, s64, 3);
    let divisor_narrow = builder
        .append_cast(entry, s8, divisor, CastKind::Truncate, None)
        .unwrap();
    let remainder = builder
        .append_binary(
            entry,
            s8,
            wide_narrow,
            divisor_narrow,
            BinaryOp::Rem,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let remainder = differential_as_s64(&mut builder, entry, s64, s8, remainder);

    let amount = differential_integer_constant(&mut builder, &mut constants, entry, s64, 1);
    let amount_narrow = builder
        .append_cast(entry, s8, amount, CastKind::Truncate, None)
        .unwrap();
    let shifted = builder
        .append_binary(
            entry,
            s8,
            wide_narrow,
            amount_narrow,
            BinaryOp::Shr,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let shifted = differential_as_s64(&mut builder, entry, s64, s8, shifted);

    let hundred = differential_integer_constant(&mut builder, &mut constants, entry, s64, 100);
    let ten_thousand =
        differential_integer_constant(&mut builder, &mut constants, entry, s64, 10_000);
    let quotient = builder
        .append_binary(
            entry,
            s64,
            quotient,
            ten_thousand,
            BinaryOp::Mul,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let remainder = builder
        .append_binary(
            entry,
            s64,
            remainder,
            hundred,
            BinaryOp::Mul,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let partial = builder
        .append_binary(
            entry,
            s64,
            quotient,
            remainder,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            s64,
            partial,
            shifted,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "narrow binary operands".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("narrow_binary".into(), function)],
        entry: "narrow_binary",
        expectation: DifferentialExpectation::Value(0),
        data_image: None,
        storage: None,
    }
}

pub(super) fn differential_case_checked_overflow() -> DifferentialCase {
    let mut types = TypeInterner::new();
    let s8 = differential_integer_type(&mut types, "s8");
    let mut constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(3011),
        differential_signature(Vec::new(), vec![s8]),
    );
    let entry = builder.create_block();
    let left = differential_integer_constant(&mut builder, &mut constants, entry, s8, 127);
    let right = differential_integer_constant(&mut builder, &mut constants, entry, s8, 1);
    let result = builder
        .append_binary(
            entry,
            s8,
            left,
            right,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    DifferentialCase {
        name: "nonfatal checked arithmetic overflow".into(),
        types,
        constants,
        aggregates: AggregateStore::new(),
        functions: vec![("checked_overflow".into(), function)],
        entry: "checked_overflow",
        expectation: DifferentialExpectation::Value(-128),
        data_image: None,
        storage: None,
    }
}
