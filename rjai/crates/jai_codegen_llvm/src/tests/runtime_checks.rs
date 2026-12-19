use super::*;

#[test]
fn disabled_float_cast_checks_emit_direct_signed_conversion() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![f64_ty],
        returns: vec![s32_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(2), signature);
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, f64_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_cast(entry, s32_ty, input, CastKind::Unchecked, None)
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_cast_bounds_check(jai_base::RuntimeCheckMode::OFF)
    .emit_module(&[("cast", &function)])
    .unwrap();
    assert!(
        ir.contains("fptosi double ") && ir.contains(" to i32") && ir.contains("freeze i32 "),
        "{ir}"
    );
    assert!(!ir.contains("br i1 ") && !ir.contains("llvm.trap"), "{ir}");
}

#[test]
fn float_cast_range_reports_preserve_mode_and_128_bit_fit() {
    use jai_base::RuntimeCheckMode as Mode;
    for (mode, dest) in [
        (Mode::OFF, PrimitiveType::U64),
        (Mode::OFF, PrimitiveType::U128),
        (Mode::NONFATAL, PrimitiveType::U128),
        (Mode::FATAL, PrimitiveType::U128),
    ] {
        let mut types = TypeInterner::new();
        let from = types.intern(Type::Primitive(PrimitiveType::F64));
        let to = types.intern(Type::Primitive(dest));
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(4), ExecutableSignature {
            parameters: vec![from],
            returns: vec![to],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let entry = builder.create_block();
        let input = builder
            .add_block_parameter(entry, from, jai_jir::ValueClass::Runtime)
            .unwrap();
        let result = builder
            .append_cast(entry, to, input, CastKind::Explicit, None)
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
        if mode == jai_base::RuntimeCheckMode::NONFATAL {
            let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
            let error =
                LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                    .with_cast_bounds_check(mode)
                    .emit_module(&[("cast", &function)])
                    .unwrap_err();
            assert!(matches!(error, CodegenError::InvalidFunction(message)
                if message.contains("nonfatal cast checks require __cast_bounds_check_fail")));
        }
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_cast_bounds_check(mode)
            .with_check_hooks([jai_runtime_abi::CAST_BOUNDS_CHECK_FAIL_SYMBOL.to_owned()])
            .emit_module(&[("cast", &function)])
            .unwrap();
        if mode == jai_base::RuntimeCheckMode::OFF {
            assert!(
                if dest == PrimitiveType::U64 {
                    ir.contains("fptoui double ") && ir.contains(" to i64")
                } else {
                    !ir.contains("fptoui") && ir.contains("shl i128")
                },
                "{ir}"
            );
            assert!(
                !ir.contains("br i1 ") && !ir.contains("call void @__cast_bounds_check_fail"),
                "{ir}"
            );
        } else {
            assert!(!ir.contains("fptosi") && !ir.contains("fptoui"), "{ir}");
            assert!(
                ir.contains("i8 zeroext 1, i64 0, ptr null"),
                "domain failure is fatal in checked modes: {ir}"
            );
            assert!(
                ir.contains("fcmp ogt double ")
                    && ir.lines().any(
                        |l| l.contains("fcmp olt double ") && l.ends_with("0x47F0000000000000")
                    ),
                "check against 2^128 before conversion, not the wrapped magnitude: {ir}"
            );
            let count = ir
                .lines()
                .find(|line| line.contains(" = zext i32 ") && line.contains(" to i128"))
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap();
            for op in ["shl", "lshr"] {
                assert!(
                    ir.lines()
                        .any(|line| line.contains(&format!(" = {op} i128 "))
                            && line.ends_with(count)),
                    "both shifts must use the safe count: {ir}"
                );
            }
            let failure = ir
                .split("\n\n")
                .find(|block| {
                    block.contains("trunc i128 ")
                        && block.contains("call void @__cast_bounds_check_fail")
                })
                .unwrap();
            assert!(
                failure.contains(&format!(
                    "i32 128, i8 zeroext {}, i64 0, ptr null",
                    u8::from(mode == jai_base::RuntimeCheckMode::FATAL)
                )),
                "{failure}"
            );
            assert!(
                failure.contains("call void @__cast_bounds_check_fail(i64 0, i32 0,"),
                "an unrepresented float source has no integer payload selector: {failure}"
            );
            assert_eq!(
                failure.contains("call void @llvm.trap()"),
                mode == jai_base::RuntimeCheckMode::FATAL,
                "{failure}"
            );
            assert!(
                failure.contains("trunc i128 ") && failure.contains(" to i64"),
                "report carries the actual residue: {failure}"
            );
        }
    }
}

#[test]
fn cast_hook_flags_select_integer_payload_and_preserve_seven_arguments() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
    let constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(5), ExecutableSignature {
        parameters: vec![s32_ty, u32_ty],
        returns: vec![u8_ty, s8_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let signed_input = builder
        .add_block_parameter(entry, s32_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let unsigned_input = builder
        .add_block_parameter(entry, u32_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let signed_result = builder
        .append_cast(entry, u8_ty, signed_input, CastKind::Explicit, None)
        .unwrap();
    let unsigned_result = builder
        .append_cast(entry, s8_ty, unsigned_input, CastKind::Explicit, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![signed_result, unsigned_result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();

    for mode in [
        jai_base::RuntimeCheckMode::NONFATAL,
        jai_base::RuntimeCheckMode::FATAL,
    ] {
        let fatal = u8::from(mode == jai_base::RuntimeCheckMode::FATAL);
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_cast_bounds_check(mode)
            .with_check_hooks([jai_runtime_abi::CAST_BOUNDS_CHECK_FAIL_SYMBOL.to_owned()])
            .emit_module(&[("cast", &function)])
            .unwrap();
        let calls: Vec<_> = ir
            .lines()
            .filter(|line| line.contains("call void @__cast_bounds_check_fail("))
            .collect();
        assert_eq!(calls.len(), 2, "{ir}");
        for (call, (pre_flags, post_flags)) in calls.iter().zip([(0x40, 0x80), (0x80, 0x40)]) {
            assert!(call.contains(&format!(", i32 {pre_flags}, i64 ")), "{call}");
            assert!(
                call.contains(&format!(
                    ", i32 {post_flags}, i8 zeroext {fatal}, i64 0, ptr null)"
                )),
                "{call}"
            );
        }
        assert_eq!(ir.contains("call void @llvm.trap()"), fatal == 1, "{ir}");
    }
}

#[test]
fn emits_integer_cast_range_guard_for_checked_narrowing() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![s32_ty],
        returns: vec![u8_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(3), signature);
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, s32_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_cast(entry, u8_ty, input, CastKind::Explicit, None)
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
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("checked_cast", &function)])
    .unwrap();
    assert!(
        ir.lines()
            .any(|l| l.contains("icmp ule i32 ") && l.ends_with(", 255")),
        "IR: {ir}"
    );
    assert_eq!(ir.matches("icmp ").count(), 1, "IR: {ir}");
    assert!(
        ir.contains("guard.fail:") && ir.contains("call void @llvm.trap()"),
        "IR: {ir}"
    );
}

#[test]
fn lowers_assert_null_and_trap_checks() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let truth = constants.intern(ConstantValue::Bool(true));
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(29), signature);
    let entry = builder.create_block();
    let condition = builder
        .append_constant(entry, bool_ty, truth, None)
        .unwrap();
    builder
        .append_check(entry, CheckKind::Assert, condition, None)
        .unwrap();
    let place = builder.add_stack_place(s32, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, place, None)
        .unwrap();
    builder
        .append_check(
            entry,
            CheckKind::Null(jai_jir::NullCheckSite::Argument(
                std::num::NonZeroU32::new(3).unwrap(),
            )),
            address,
            Some(debug_source_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(13, 14),
            })),
        )
        .unwrap();
    builder
        .append_check(
            entry,
            CheckKind::Null(jai_jir::NullCheckSite::Dereference),
            address,
            Some(debug_source_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(13, 14),
            })),
        )
        .unwrap();
    let result = builder.append_constant(entry, s32, seven, None).unwrap();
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
    let trap_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut trap_builder = FunctionBuilder::new(jai_jir::SignatureId(30), trap_signature);
    let trap_entry = trap_builder.create_block();
    let trap_source = debug_source_position(jai_jir::SourceSpan {
        file: jai_base::FileId(0),
        range: jai_base::TextRange::new(0, 1),
    });
    trap_builder
        .set_terminator(
            trap_entry,
            jai_jir::Terminator::Trap {
                kind: CheckKind::Assert,
            },
            Some(trap_source),
        )
        .unwrap();
    let trap_function = trap_builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("checks", &function), ("trap", &trap_function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(ir.contains("br i1"), "IR: {ir}");
    assert!(ir.contains("icmp ne ptr"), "IR: {ir}");
    assert!(
        ir.contains("define void @trap()") && ir.contains("call void @llvm.trap()"),
        "IR: {ir}"
    );
    let reported_null_ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_check_hooks([jai_runtime_abi::NULL_POINTER_CHECK_FAIL_SYMBOL.to_owned()])
    .emit_module(&[("reported_null", &function)])
    .unwrap();
    assert!(
        reported_null_ir
            .contains("call void @__null_pointer_check_fail(i64 3, i64 2, ptr @__jai_check_file"),
        "LLVM report must retain the supplied argument ordinal and check line: {reported_null_ir}"
    );
    assert!(
        reported_null_ir
            .contains("call void @__null_pointer_check_fail(i64 0, i64 2, ptr @__jai_check_file"),
        "LLVM must preserve a plain dereference as a distinct report site: {reported_null_ir}"
    );
    for report in reported_null_ir
        .lines()
        .filter(|row| row.contains("call void @__null_pointer_check_fail("))
    {
        assert!(
            ir_attributes(&reported_null_ir, report).contains("cold"),
            "{report}"
        );
    }
    let unchecked_null_ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_null_pointer_check(false)
    .emit_module(&[("checks_unchecked_null", &function)])
    .unwrap();
    assert!(
        !unchecked_null_ir.contains("null_check"),
        "IR: {unchecked_null_ir}"
    );
    let root_dir = jai_test_support::TestRoot::new("lowers-assert-null-and-trap-checks");
    let object = root_dir.join("codegen-llvm-checks.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-checks-start.s");
    let startup_object = root_dir.join("codegen-llvm-checks-start.o");
    let executable = root_dir.join("codegen-llvm-checks");
    std::fs::write(&startup_source, jai_no_context_exit_startup("checks")).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 7);
}

#[test]
fn checked_arithmetic_branches_directly_on_overflow_at_every_integer_width() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let constants = ConstantInterner::new();
    for primitive in [
        PrimitiveType::S8,
        PrimitiveType::S16,
        PrimitiveType::S32,
        PrimitiveType::S64,
        PrimitiveType::S128,
        PrimitiveType::U8,
        PrimitiveType::U16,
        PrimitiveType::U32,
        PrimitiveType::U64,
        PrimitiveType::U128,
    ] {
        let ty = types.intern(Type::Primitive(primitive));
        for operation in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            let signature = ExecutableSignature {
                parameters: vec![ty, ty],
                returns: vec![ty],
                calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            };
            let mut builder = FunctionBuilder::new(jai_jir::SignatureId(31), signature);
            let entry = builder.create_block();
            let left = builder
                .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap();
            let right = builder
                .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap();
            let result = builder
                .append_binary(
                    entry,
                    ty,
                    left,
                    right,
                    operation,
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
            let ir = LlvmModuleEmitter::new_with_aggregates(
                &types,
                &constants,
                &aggregates,
                &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            )
            .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()])
            .emit_module(&[("checked", &function)])
            .unwrap();
            assert!(
                ir.contains("br i1 %5, label %guard.fail, label %guard.ok"),
                "{primitive:?} {operation:?}: {ir}"
            );
            assert!(
                !ir.contains("icmp eq i1"),
                "{primitive:?} {operation:?}: {ir}"
            );
        }
    }
}

#[test]
fn lowers_nonfatal_checked_integer_overflow_to_report_and_wrapped_result() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s8 = types.intern(Type::Primitive(PrimitiveType::S8));
    let mut constants = ConstantInterner::new();
    let max = constants.intern(ConstantValue::Integer(127.into()));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s8],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(31), signature);
    let entry = builder.create_block();
    let left = builder.append_constant(entry, s8, max, None).unwrap();
    let right = builder.append_constant(entry, s8, one, None).unwrap();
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
    // Three neutral additions keep the overflow value live across a dense
    // block without introducing more reports.
    let zero = builder
        .append_constant(
            entry,
            s8,
            constants.intern(ConstantValue::Integer(0.into())),
            None,
        )
        .unwrap();
    let mut result = result;
    for _ in 0..3 {
        result = builder
            .append_binary(
                entry,
                s8,
                result,
                zero,
                BinaryOp::Add,
                OverflowMode::Checked,
                None,
            )
            .unwrap();
    }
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
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()]);
    let bad = emitter.emit_module(&[(CheckHook::ArithmeticOverflow.symbol(), &function)]);
    assert!(
        matches!(bad, Err(CodegenError::SourceOperation { message }) if message.contains("incompatible signature"))
    );
    let ir = emitter
        .object_fixture(&[("overflow", &function)], &LlvmCodegenOptions::default())
        .unwrap();
    assert!(ir.contains("@llvm.sadd.with.overflow.i8"), "IR: {ir}");
    assert!(
        ir.contains("i16 zeroext 16513"),
        "signed s8 addition type_code: {ir}"
    );
    assert!(ir.contains("call void @__arithmetic_overflow("), "IR: {ir}");
    assert!(
        ir.contains("guard.fail")
            && ir.contains("call void @__arithmetic_overflow")
            && ir.contains("br label %guard.ok"),
        "nonfatal reports must continue with the wrapped result: {ir}"
    );
    assert!(!ir.contains("call void @llvm.trap()"), "IR: {ir}");
    let fatal_ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::FATAL)
    .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()])
    .emit_module(&[("overflow_fatal", &function)])
    .unwrap();
    assert!(
        fatal_ir.contains("i16 zeroext -16255"),
        "fatal type_code: {fatal_ir}"
    );
    assert!(
        fatal_ir.contains("call void @llvm.trap()"),
        "IR: {fatal_ir}"
    );
    let unchecked_ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::OFF)
    .emit_module(&[("overflow_unchecked", &function)])
    .unwrap();
    assert!(
        !unchecked_ir.contains("with.overflow"),
        "IR: {unchecked_ir}"
    );

    let root_dir = jai_test_support::TestRoot::new("lowers-nonfatal-checked-integer-overflow");
    let object = root_dir.join("codegen-llvm-overflow.o");
    std::fs::write(&object, &ir.object).unwrap();
    // Exercise the native debug backend too: two callers using the same
    // signed-add policy must share one report body and return the wrapped bits.
    let (direct, direct_ir) = super::native::standalone_object(
        &emitter.with_debug_info(true),
        &[("overflow", &function), ("other", &function)],
        &LlvmCodegenOptions::default(),
    );
    assert_eq!(
        direct_ir
            .matches("call void @__arithmetic_overflow(")
            .count(),
        1,
        "{direct_ir}"
    );
    let declaration = direct_ir
        .lines()
        .find(|line| line.starts_with("declare void @__arithmetic_overflow("))
        .unwrap();
    // No function attributes on an arbitrary provider, even in a unit
    // where its definition is unavailable. Cold applies only to the edge.
    assert_eq!(
        declaration,
        "declare void @__arithmetic_overflow(i64, i64, i16 zeroext, i64, ptr)"
    );
    let report = direct_ir
        .lines()
        .find(|line| line.contains("call void @__arithmetic_overflow("))
        .unwrap();
    assert!(report.contains("i16 zeroext 16513"), "{report}");
    assert!(ir_attributes(&direct_ir, report).contains("cold"));
    let direct_object = root_dir.join("direct.o");
    std::fs::write(&direct_object, direct).unwrap();
    let startup_source = root_dir.join("codegen-llvm-overflow-start.s");
    let startup_object = root_dir.join("codegen-llvm-overflow-start.o");
    let executable = root_dir.join("codegen-llvm-overflow");
    let startup = format!(
        ".text\n.globl __arithmetic_overflow\n__arithmetic_overflow:\n  ret\n{}",
        jai_no_context_exit_startup("overflow")
    );
    std::fs::write(&startup_source, startup).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object);
    plan.startup = Some(startup);
    for input in [object, direct_object] {
        plan.objects = vec![input];
        required_linker().link(&plan).unwrap();
        check_linux_x64_executable(&executable, 128);
    }
}

#[test]
fn guards_every_integer_division_and_remainder_against_zero() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let integer_types = [
        ("s8", PrimitiveType::S8, 8, true, "sdiv", "srem"),
        ("s16", PrimitiveType::S16, 16, true, "sdiv", "srem"),
        ("s32", PrimitiveType::S32, 32, true, "sdiv", "srem"),
        ("s64", PrimitiveType::S64, 64, true, "sdiv", "srem"),
        ("s128", PrimitiveType::S128, 128, true, "sdiv", "srem"),
        ("u8", PrimitiveType::U8, 8, false, "udiv", "urem"),
        ("u16", PrimitiveType::U16, 16, false, "udiv", "urem"),
        ("u32", PrimitiveType::U32, 32, false, "udiv", "urem"),
        ("u64", PrimitiveType::U64, 64, false, "udiv", "urem"),
        ("u128", PrimitiveType::U128, 128, false, "udiv", "urem"),
    ];
    let constants = ConstantInterner::new();

    for (name, primitive, bits, signed, div, rem) in integer_types {
        let ty = types.intern(Type::Primitive(primitive));
        for (operation, opcode) in [(BinaryOp::Div, div), (BinaryOp::Rem, rem)] {
            for overflow in [OverflowMode::Checked, OverflowMode::Wrapping] {
                let signature = ExecutableSignature {
                    parameters: vec![ty, ty],
                    returns: vec![ty],
                    calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
                    context_type: None,
                    variadic: false,
                    compile_time_only: false,
                };
                let mut builder = FunctionBuilder::new(jai_jir::SignatureId(31), signature);
                let entry = builder.create_block();
                let left = builder
                    .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                    .unwrap();
                let right = builder
                    .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                    .unwrap();
                let result = builder
                    .append_binary(entry, ty, left, right, operation, overflow, None)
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
                let symbol = format!("{name}_{opcode}_{overflow:?}");
                let ir = LlvmModuleEmitter::new_with_aggregates(
                    &types,
                    &constants,
                    &aggregates,
                    &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
                )
                .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::OFF)
                .object_fixture(
                    &[(symbol.as_str(), &function)],
                    &LlvmCodegenOptions::default(),
                )
                .unwrap();
                let guard = format!("icmp ne i{bits} %1, 0");
                let select = ir.lines().find(|line| {
                    line.contains(" = select i1 ")
                        && line.ends_with(&format!(", i{bits} 1, i{bits} %1"))
                });
                assert_eq!(select.is_some(), signed, "poison-safe divisor: {ir}");
                let divisor = select.map_or("%1", |line| line.trim().split_once(" = ").unwrap().0);
                let operation = format!("{opcode} i{bits} %0, {divisor}");
                assert!(
                    ir.find(&guard)
                        .zip(ir.find(&operation))
                        .is_some_and(|(guard, op)| guard < op),
                    "guard must precede division: {ir}"
                );
                let fail = ir
                    .split_once("guard.fail:")
                    .unwrap()
                    .1
                    .split_once("\n}")
                    .unwrap()
                    .0;
                assert!(
                    fail.contains("divq %rdx") && fail.trim_end().ends_with("unreachable"),
                    "zero guard must fault: {ir}"
                );
                let root = jai_test_support::TestRoot::new(&format!(
                    "codegen-llvm-division-zero-{symbol}"
                ));
                let object = root.join("object.o");
                std::fs::write(&object, &ir.object).unwrap();
            }
        }
    }
}

#[test]
fn division_by_zero_faults_use_the_selected_target_mechanism() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![ty, ty],
        returns: vec![ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(32), signature);
    let entry = builder.create_block();
    let left = builder
        .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let right = builder
        .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_binary(
            entry,
            ty,
            left,
            right,
            BinaryOp::Div,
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

    let arm64_artifact = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::LinuxArm64,
        None,
        jai_semantic_model::TargetDelivery::Artifact,
    )
    .unwrap();
    for (target, expected_call, uses_x86_divide, raises_signal) in [
        (
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxArm64),
            "call i32 @raise(i32 8)",
            false,
            true,
        ),
        (arm64_artifact, "call void @llvm.trap()", false, false),
        (
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsArm64),
            "call void @RaiseException(i32 -1073741676, i32 1, i32 0, ptr null)",
            false,
            false,
        ),
        (
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64),
            "call void @llvm.trap()",
            false,
            false,
        ),
        (
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
            "divq %rdx",
            true,
            false,
        ),
    ] {
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .object_fixture(&[("division", &function)], &LlvmCodegenOptions::default())
            .unwrap();
        assert!(ir.contains(expected_call), "{ir}");
        assert_eq!(ir.contains("xorq %rax"), uses_x86_divide, "{ir}");
        assert_eq!(
            ir.contains("declare i32 @raise(i32)"),
            raises_signal,
            "{ir}"
        );

        let root = jai_test_support::TestRoot::new(&format!(
            "codegen-llvm-division-zero-{}",
            target.physical().name()
        ));
        std::fs::write(root.join("division.o"), &ir.object).unwrap();
    }
}

fn check_ir(source: &SourceProgram) -> Result<EmittedLlvmModule, CodegenError> {
    let image = source.image();
    let target = FrozenTarget::with_layout(*image.target());
    LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &target,
    )
    .emit_executable_graph(&source.0)
}

#[test]
fn bounds_checks_use_only_unproven_comparisons() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            b"pick :: (v: []int, i: int) -> int #no_context {
                a: [16]int; return a[i] ^ a[1] ^ v[0] ^ v[i];
            }",
            &["pick"],
            jai_semantic_model::Target::LinuxX64,
        );
        let ir = check_ir(&source).unwrap();
        let name = format!("@{}(", source.symbol("pick"));
        let body = ir
            .split("\ndefine ")
            .find(|body| body.lines().next().unwrap().contains(&name))
            .unwrap()
            .split_once("\n}")
            .unwrap()
            .0;
        // a[1] is known good; a[i] needs one unsigned comparison. Only
        // v[i] needs a separate negative-length check, not v[0].
        assert_eq!(
            body.matches("call void @__array_bounds_check_fail(")
                .count(),
            3,
            "{body}"
        );
        assert_eq!(body.matches("icmp ult i64").count(), 2, "{body}");
        assert_eq!(body.matches("call i64 @llvm.smax.i64").count(), 1, "{body}");
        assert!(body.contains("icmp slt i64 0,"), "{body}");
        assert!(!body.contains("llvm.expect"), "{body}");
    });
}

#[test]
fn certified_emission_calls_private_wide_bounds_hook_by_debugger_name() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            b"read_index :: (i: u64) -> int #no_context { a: [2]int; return a[i]; }",
            &["read_index"],
            jai_semantic_model::Target::LinuxX64,
        );
        let ir = check_ir(&source).unwrap();
        let reader = format!("@{}(", source.symbol("read_index"));
        let body = ir
            .split("\ndefine ")
            .find(|body| body.lines().next().unwrap().contains(&reader))
            .unwrap()
            .split_once("\n}")
            .unwrap()
            .0;
        for hook in linux_hooks() {
            let name = hook.symbol();
            assert_eq!(source.symbol(name), name);
            assert!(
                ir.contains(&format!("define internal void @{name}(")),
                "{name}"
            );
            assert!(
                !source
                    .0
                    .native_inputs()
                    .unwrap()
                    .exports()
                    .iter()
                    .any(|e| e.exported_symbol == name)
            );
        }
        assert!(
            body.contains("call void @__array_bounds_check_fail_wide("),
            "{body}"
        );
    });
}

#[test]
fn check_hook_override_preserves_the_original_procedure_address() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            br#"
R :: #import "Runtime_Support";
#program_export "__array_bounds_check_fail_wide"
report :: (lo: u64, hi: u64, signed: u8, limit: s64, line: s64, file: *u8) #no_context {}
original := R.__array_bounds_check_fail_wide;
read_index :: (i: u64) -> int #no_context {
    if i == 3 original(i, 0, 0, 2, #line, #file);
    a: [2]int;
    return a[i];
}
"#,
            &["read_index"],
            jai_semantic_model::Target::LinuxX64,
        );
        let ir = check_ir(&source).unwrap();
        let hook = CheckHook::ArrayBoundsWide.symbol();
        let original = source.symbol(hook);
        assert_ne!(original, hook);
        assert!(ir.contains(&format!("ptr @{original}")));
        let alias = format!("@{hook} = alias ");
        let report = source.symbol("report");
        assert!(
            ir.lines()
                .any(|line| line.starts_with(&alias) && line.contains(report))
        );
        let report_call = ir
            .lines()
            .find(|line| line.contains(&format!("call void @{hook}(")))
            .unwrap();
        assert!(report_call.contains(", i8 0,"), "{report_call}");
    });
}

#[test]
fn check_hook_alias_uses_the_targets_c_extension_contract() {
    use jai_semantic_model::Target;
    jai_base::run_on_compiler_stack(|| {
        for (target, operand) in [
            (Target::LinuxX64, "i8 zeroext"),
            (Target::Wasm64, "i8 zeroext"),
            (Target::LinuxArm64, "i8"),
        ] {
            let source = SourceProgram::build(
                br#"#program_export "__array_bounds_check_fail_wide"
report :: (lo: u64, hi: u64, signed: u8, limit: s64, line: s64, file: *u8) #c_call {}
read_index :: (i: u64) -> int #no_context { a: [2]int; return a[i]; }"#,
                &["read_index"],
                target,
            );
            let ir = check_ir(&source).unwrap();
            let report = source.symbol("report");
            let definition = ir
                .lines()
                .find(|line| line.starts_with("define ") && line.contains(&format!("@{report}(")))
                .unwrap();
            assert!(
                definition.contains(&format!(", {operand} %")),
                "{definition}"
            );
            let call = ir
                .lines()
                .find(|line| line.contains("call void @__array_bounds_check_fail_wide("))
                .unwrap();
            assert!(call.contains(&format!(", {operand} 0,")), "{call}");
        }
    });
}

#[test]
fn wasm_shares_repeated_narrow_check_reports_not_checks_or_traps() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            br#"#program_export "__arithmetic_overflow"
report :: (a: s64, b: s64, code: u16, line: s64, file: *u8) #c_call {}
math :: (x: s8, y: s8) -> s8 #no_context {
    a := x + y;
    b := x * y;
    return a - b;
}"#,
            &["math"],
            jai_semantic_model::Target::Wasm64,
        );
        let image = source.image();
        let target = FrozenTarget::with_layout(*image.target());
        for (level, shared) in [(CodeGenLevel::None, true), (CodeGenLevel::Default, false)] {
            let ir = LlvmModuleEmitter::new_with_aggregates(
                image.types(),
                image.constants(),
                image.aggregates(),
                &target,
            )
            .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::FATAL)
            .with_optimization(&LlvmCodegenOptions {
                optimization_level: level,
                ..Default::default()
            })
            .emit_executable_graph(&source.0)
            .unwrap();
            let name = format!("@{}(", source.symbol("math"));
            let body = ir
                .split("\ndefine ")
                .find(|body| body.lines().next().unwrap().contains(&name))
                .unwrap()
                .split_once("\n}")
                .unwrap()
                .0;
            assert_eq!(body.matches("call void @llvm.trap()").count(), 3, "{body}");
            let reports = body
                .lines()
                .filter(|line| {
                    line.contains("call void @") && line.contains("__arithmetic_overflow")
                })
                .collect::<Vec<_>>();
            assert_eq!(reports.len(), 3, "{body}");
            let forwarded = reports
                .iter()
                .filter(|l| l.contains("@jai.report."))
                .count();
            if shared {
                assert!(forwarded >= 2, "{body}");
                // The shared edge passes all payloads including the original site.
                let provider = ir
                    .lines()
                    .filter(|line| {
                        line.contains("call void @__arithmetic_overflow(")
                            && line.contains("i16 zeroext %")
                    })
                    .collect::<Vec<_>>();
                assert_eq!(provider.len(), 1, "{provider:?}");
                assert!(ir_attributes(&ir, provider[0]).contains("cold"));
            } else {
                assert_eq!(forwarded, 0, "{body}");
                assert!(reports.iter().all(|l| l.contains("i16 zeroext")), "{body}");
            }
        }
    });
}

#[test]
fn check_hook_rejects_an_incompatible_public_alias_before_emission() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            br#"#program_export "__array_bounds_check_fail_wide" report :: () #c_call {}
read_index :: (i: u64) -> int #no_context { a: [2]int; return a[i]; }"#,
            &["read_index"],
            jai_semantic_model::Target::LinuxX64,
        );
        let result = check_ir(&source);
        let Err(CodegenError::SourceOperation { message }) = result else {
            panic!("expected a provider signature diagnostic");
        };
        assert!(message.contains("__array_bounds_check_fail_wide"));
        assert!(message.contains("(u64, u64, u8, s64, s64, *u8)"));
    });
}

#[test]
fn split_checks_reference_hidden_runtime_definitions() {
    use object::{Object, ObjectSymbol, SymbolScope};
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            b"read_index :: (i: u64) -> int #no_context { a: [2]int; return a[i]; }",
            &["read_index"],
            jai_semantic_model::Target::LinuxX64,
        );
        let image = source.image();
        let target = FrozenTarget::with_layout(*image.target());
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let objects = required_toolchain()
            .compile_certified_program_cgus(
                &mut emitter,
                &source.0,
                &Default::default(),
                CguOptions {
                    jobs: 3,
                    min_functions: 0,
                    ..Default::default()
                },
            )
            .unwrap();
        let mut definitions = BTreeSet::new();
        let mut crossed = false;
        for bytes in &objects.objects {
            let object = object::File::parse(bytes.as_slice()).unwrap();
            for symbol in object.symbols() {
                let name = symbol.name().unwrap();
                if CheckHook::from_symbol(name).is_some() {
                    if symbol.is_definition() {
                        assert_eq!(symbol.scope(), SymbolScope::Linkage, "{name}");
                        assert!(definitions.insert(name));
                    } else if symbol.is_undefined() {
                        crossed = true;
                    }
                }
            }
        }
        assert!(crossed);
        assert_eq!(definitions.len(), linux_hooks().count());
    });
}

// Linux signals the arithmetic fault; only wasm provides the trap hook.
fn linux_hooks() -> impl Iterator<Item = CheckHook> {
    CheckHook::ALL
        .iter()
        .copied()
        .filter(|hook| *hook != CheckHook::DivisionByZero)
}

#[test]
fn slice_failure_reports_both_operands_and_the_array_bound() {
    // ArrayViewFromArray is an IR operation, not a Jai range subscript.
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let fixed = types.intern(Type::FixedArray {
        element: int,
        length: 3,
    });
    let view = types.intern(Type::ArrayView { element: int });
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), ExecutableSignature {
        parameters: vec![int, int],
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let [offset, count] = std::array::from_fn(|_| {
        builder
            .add_block_parameter(entry, int, jai_jir::ValueClass::Runtime)
            .unwrap()
    });
    let array = builder.add_stack_place(fixed, 8);
    builder.append_alloc_stack(entry, array, None).unwrap();
    builder.mark_explicitly_uninitialized(array).unwrap();
    builder
        .append_array_view_from_array(entry, view, array, offset, count, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let body = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &ConstantInterner::new(),
        &AggregateStore::new(),
        &FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_check_hooks([CheckHook::SliceBounds.symbol().to_owned()])
    .emit_module(&[("slice", &body)])
    .unwrap();
    assert!(
        ir.contains("call void @__slice_bounds_check_fail(i64 %0, i64 %1, i64 3,"),
        "{ir}"
    );
}
