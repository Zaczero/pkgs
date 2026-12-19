use num_bigint::BigInt;

use super::*;

#[test]
fn lowers_shift_width_edges_and_rotates_without_llvm_poison() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s8 = types.intern(Type::Primitive(PrimitiveType::S8));
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(1.into()));
    let count = constants.intern(ConstantValue::Integer(8.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s8],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(901), signature);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s8, value, None).unwrap();
    let count = builder.append_constant(entry, s8, count, None).unwrap();
    let shifted = builder
        .append_binary(
            entry,
            s8,
            value,
            count,
            BinaryOp::Shr,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let rotated = builder
        .append_binary(
            entry,
            s8,
            shifted,
            count,
            BinaryOp::Rotl,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![rotated],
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
    .object_fixture(
        &[("shift_edges", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    // Overshift yields zero; llvm.fshl takes its count modulo the bit width.
    assert!(
        ir.contains("call i8 @llvm.fshl.i8(i8 0, i8 0, i8 8)"),
        "{ir}"
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-shift");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
}

#[test]
fn checked_left_shift_emits_no_arithmetic_overflow_hook() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s8 = types.intern(Type::Primitive(PrimitiveType::S8));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![s8, s8],
        returns: vec![s8],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(902), signature);
    let entry = builder.create_block();
    let left = builder
        .add_block_parameter(entry, s8, jai_jir::ValueClass::Runtime)
        .unwrap();
    let count = builder
        .add_block_parameter(entry, s8, jai_jir::ValueClass::Runtime)
        .unwrap();
    let shifted = builder
        .append_binary(
            entry,
            s8,
            left,
            count,
            BinaryOp::Shl,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![shifted],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();

    let root = jai_test_support::TestRoot::new("codegen-llvm-checked-bitvector-shift");
    for (name, mode) in [
        ("off", jai_base::RuntimeCheckMode::OFF),
        ("nonfatal", jai_base::RuntimeCheckMode::NONFATAL),
        ("fatal", jai_base::RuntimeCheckMode::FATAL),
    ] {
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &types,
            &constants,
            &aggregates,
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .with_arithmetic_overflow_check(mode)
        .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()])
        .object_fixture(&[("checked_shift", &function)], &LlvmCodegenOptions {
            optimization_level: if name == "off" {
                crate::CodeGenLevel::None
            } else {
                crate::CodeGenLevel::Default
            },
            verify_input: true,
            passes: crate::PassOptions {
                verify_each: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        assert!(
            ir.lines()
                .any(|l| l.contains("icmp sge i8 ") && l.ends_with(", 0")),
            "negative-count guard: {ir}"
        );
        assert!(
            ir.contains("shl i8 ") && ir.matches("select i1 ").count() == 1,
            "plain shl: {ir}"
        );
        assert!(
            !ir.contains("shift_width") && !ir.contains("@__arithmetic_overflow"),
            "a bitvector shift must not emit an arithmetic-overflow report: {ir}"
        );
        assert!(
            !ir.contains("shl nsw") && !ir.contains("shl nuw"),
            "the bitvector result must not depend on LLVM poison flags: {ir}"
        );

        let object = root.join(format!("{name}.o"));
        std::fs::write(&object, &ir.object).unwrap();
    }
}

#[test]
fn mixed_width_shift_classifies_the_count_before_converting_it() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
    let s8_type = types.intern(Type::Primitive(PrimitiveType::S8));
    let u64_type = types.intern(Type::Primitive(PrimitiveType::U64));
    let s64_type = types.intern(Type::Primitive(PrimitiveType::S64));
    let constants = ConstantInterner::new();

    let make_shift = |signature_id, value_type, count_type, op| {
        let signature = ExecutableSignature {
            parameters: vec![value_type, count_type],
            returns: vec![value_type],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(signature_id), signature);
        let entry = builder.create_block();
        let value = builder
            .add_block_parameter(entry, value_type, jai_jir::ValueClass::Runtime)
            .unwrap();
        let count = builder
            .add_block_parameter(entry, count_type, jai_jir::ValueClass::Runtime)
            .unwrap();
        let shifted = builder
            .append_binary(
                entry,
                value_type,
                value,
                count,
                op,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                entry,
                jai_jir::Terminator::Return {
                    values: vec![shifted],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    };

    let rotate = make_shift(908, s8_type, u64_type, BinaryOp::Rotr);
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(&[("rotate", &rotate)], &LlvmCodegenOptions::default())
    .unwrap();
    assert!(
        ir.contains("llvm.fshr.i8") && ir.contains("trunc i64"),
        "{ir}"
    );
    assert!(!ir.contains("icmp") && !ir.contains("urem"), "{ir}");

    let unsigned = make_shift(906, u8_type, u64_type, BinaryOp::Shl);
    let signed = make_shift(907, s8_type, s64_type, BinaryOp::Shr);
    let module = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("unsigned_shift", &unsigned), ("signed_shift", &signed)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        module.contains("icmp ult i64"),
        "the original wide count must be range-checked before truncation:\n{module}"
    );
    assert!(
        module.contains("icmp sge i64"),
        "negative signed counts must be checked in their source type:\n{module}"
    );
    assert!(
        module.contains("trunc i64"),
        "only a range-checked count may be converted to the shifted width:\n{module}"
    );

    let root = jai_test_support::TestRoot::new("codegen-llvm-mixed-shift-count");
    let object = root.join("object.o");
    std::fs::write(&object, &module.object).unwrap();
}

#[test]
fn checked_s128_u128_left_shifts_keep_the_native_bitvector_results() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let mut functions = Vec::new();
    for (index, (name, primitive, left, count)) in [
        ("signed_fit", PrimitiveType::S128, -1i128, 127i128),
        ("signed_lost_bit", PrimitiveType::S128, 1, 127),
        ("unsigned_top_bit", PrimitiveType::U128, 1, 127),
        ("unsigned_lost_bit", PrimitiveType::U128, 2, 127),
    ]
    .into_iter()
    .enumerate()
    {
        let ty = types.intern(Type::Primitive(primitive));
        let signature = ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![ty],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(910 + index as u32), signature);
        let entry = builder.create_block();
        let left = constants.intern(ConstantValue::Integer(BigInt::from(left)));
        let left = builder.append_constant(entry, ty, left, None).unwrap();
        let count = constants.intern(ConstantValue::Integer(BigInt::from(count)));
        let count = builder.append_constant(entry, ty, count, None).unwrap();
        let result = builder
            .append_binary(
                entry,
                ty,
                left,
                count,
                BinaryOp::Shl,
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
        functions.push((name.to_owned(), builder.finish().unwrap()));
    }

    let references = functions
        .iter()
        .map(|(name, function)| (name.as_str(), function))
        .collect::<Vec<_>>();
    let root = jai_test_support::TestRoot::new("codegen-llvm-checked-128-bitvector-shift");
    let startup_source = root.join("start.s");
    let startup_object = root.join("start.o");
    std::fs::write(
        &startup_source,
        ".text\n\
         .globl __arithmetic_overflow\n\
         __arithmetic_overflow:\n  ret\n\
         .globl _start\n\
         _start:\n\
           call signed_fit\n\
           testq %rax, %rax\n  jne .Lfail\n\
           movabsq $0x8000000000000000, %r10\n\
           cmpq %r10, %rdx\n  jne .Lfail\n\
           call signed_lost_bit\n\
           testq %rax, %rax\n  jne .Lfail\n\
           movabsq $0x8000000000000000, %r10\n\
           cmpq %r10, %rdx\n  jne .Lfail\n\
           call unsigned_top_bit\n\
           testq %rax, %rax\n  jne .Lfail\n\
           movabsq $0x8000000000000000, %r10\n\
           cmpq %r10, %rdx\n  jne .Lfail\n\
           call unsigned_lost_bit\n\
           testq %rax, %rax\n  jne .Lfail\n\
           testq %rdx, %rdx\n  jne .Lfail\n\
           xor %edi, %edi\n\
           mov $60, %eax\n\
           syscall\n\
         .Lfail:\n\
           mov $1, %edi\n\
           mov $60, %eax\n\
           syscall\n",
    )
    .unwrap();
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

    for optimization_level in [0u8, 2] {
        let ir = LlvmModuleEmitter::new_with_aggregates(
            &types,
            &constants,
            &aggregates,
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .with_arithmetic_overflow_check(jai_base::RuntimeCheckMode::FATAL)
        .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()])
        .object_fixture(&references, &LlvmCodegenOptions {
            optimization_level: optimization_level.try_into().unwrap(),
            verify_input: true,
            passes: crate::PassOptions {
                verify_each: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        assert!(
            !ir.contains("call void @__arithmetic_overflow"),
            "checked bitvector shifts must not call the arithmetic hook: {ir}"
        );
        let object = root.join(format!("shifts-o{optimization_level}.o"));
        std::fs::write(&object, &ir.object).unwrap();
        let executable = root.join(format!("shifts-o{optimization_level}"));
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            &executable,
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push(object);
        let mut startup = jai_link::StartupPlan::new("_start");
        startup.objects.push(startup_object.clone());
        plan.startup = Some(startup);
        required_linker().link(&plan).unwrap();
        assert_linux_x64_executable(&executable);
        if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            let output = Command::new(&executable).status().unwrap();
            assert_eq!(
                output.code(),
                Some(0),
                "O{optimization_level} full-width bitvector results: {output:?}"
            );
        }
    }
}

#[test]
fn emits_verified_scalar_function_ir() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let constant = constants.intern(ConstantValue::Integer(42.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), signature);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s32, constant, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("main", &function)])
        .unwrap();
    assert!(ir.contains("define void @main(ptr noalias noundef writeonly align 4 captures(none) dereferenceable(4) %0)"));
    assert!(ir.contains("store i32 42, ptr %0, align 4"));
}

#[test]
fn canonical_and_fixed_integer_ir_use_owner_widths() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let uint = types.intern(Type::Primitive(PrimitiveType::U64));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let value = constants.intern(ConstantValue::Integer(42.into()));
    let make_return = |signature_id, ty| {
        let signature = ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![ty],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder = FunctionBuilder::new(jai_jir::SignatureId(signature_id), signature);
        let entry = builder.create_block();
        let value = builder.append_constant(entry, ty, value, None).unwrap();
        builder
            .set_terminator(
                entry,
                jai_jir::Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    };
    let int_function = make_return(9003, int);
    let uint_function = make_return(9004, uint);
    let s64_function = make_return(9005, s64);

    let target = jai_semantic_model::FrozenTarget::with_layout(
        TargetSpec::with_layout(
            jai_semantic_model::Target::LinuxX64,
            TargetSpec::linux_x86_64().layout().with_int_size(4),
        )
        .unwrap(),
    );
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    assert_eq!(int, s64);
    assert_eq!(emitter.integer_bits(int), Some(64));
    assert!(emitter.is_signed_integer(int));
    assert_eq!(emitter.integer_bits(uint), Some(64));
    assert!(!emitter.is_signed_integer(uint));
    assert_eq!(emitter.integer_bits(s64), Some(64));
    assert!(emitter.is_signed_integer(s64));

    let ir = emitter
        .emit_module(&[
            ("target_int", &int_function),
            ("target_uint", &uint_function),
            ("fixed_s64", &s64_function),
        ])
        .unwrap();
    assert!(
        ir.contains("define void @target_int(ptr noalias noundef writeonly align 8 captures(none) dereferenceable(8) %0)")
            && ir.contains("store i64 42, ptr %0, align 8"),
        "int did not canonicalize to s64: {ir}"
    );
    assert!(
        ir.contains("define void @target_uint(ptr noalias noundef writeonly align 8 captures(none) dereferenceable(8) %0)")
            && ir.contains("store i64 42, ptr %0, align 8"),
        "uint did not canonicalize to u64: {ir}"
    );
    assert!(
        ir.contains("define void @fixed_s64(ptr noalias noundef writeonly align 8 captures(none) dereferenceable(8) %0)")
            && ir.contains("store i64 42, ptr %0, align 8"),
        "fixed s64 changed with target width: {ir}"
    );
}

#[test]
fn integer_to_pointer_casts_match_target_width_signedness() {
    use num_bigint::BigInt;

    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s8 = types.intern(Type::Primitive(PrimitiveType::S8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128 = types.intern(Type::Primitive(PrimitiveType::U128));
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let mut constants = ConstantInterner::new();
    let cases = [
        ("signed_s8", s8, BigInt::from(-1)),
        ("signed_s32", s32, BigInt::from(-1)),
        ("unsigned_u32", u32, BigInt::from(0xFFFF_FFFFu64)),
        ("signed_s64", s64, BigInt::from(-1)),
        (
            "truncate_u128",
            u128,
            (BigInt::from(1u8) << 64usize) + BigInt::from(7u8),
        ),
    ];
    let mut functions = Vec::new();
    for (index, (name, source_type, integer)) in cases.into_iter().enumerate() {
        let signature = ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![u64],
            calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut builder =
            FunctionBuilder::new(jai_jir::SignatureId(9100 + index as u32), signature);
        let entry = builder.create_block();
        let integer = constants.intern(ConstantValue::Integer(integer));
        let source = builder
            .append_constant(entry, source_type, integer, None)
            .unwrap();
        let pointer = builder
            .append_cast(entry, pointer, source, CastKind::Explicit, None)
            .unwrap();
        let address = builder
            .append_cast(entry, u64, pointer, CastKind::Explicit, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                jai_jir::Terminator::Return {
                    values: vec![address],
                },
                None,
            )
            .unwrap();
        functions.push((name, builder.finish().unwrap()));
    }

    let functions = functions
        .iter()
        .map(|(name, function)| (*name, function))
        .collect::<Vec<_>>();
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&functions)
        .unwrap();
    for (symbol, value) in [
        ("signed_s8", -1_i64),
        ("signed_s32", -1),
        ("signed_s64", -1),
        ("unsigned_u32", 4_294_967_295),
        ("truncate_u128", 7),
    ] {
        let body = ir
            .split_once(&format!("define void @{symbol}("))
            .unwrap()
            .1
            .split_once("\n}")
            .unwrap()
            .0;
        assert!(
            body.contains(&format!(
                "ptrtoint (ptr inttoptr (i64 {value} to ptr) to i64)"
            )),
            "{body}"
        );
    }
}

#[test]
fn same_width_float_casts_use_bitcast_not_fpext() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut constants = ConstantInterner::new();
    let (one_point_five, diagnostics) = jai_semantic_model::parse_constant(b"1.5", &mut constants);
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic.severity() != jai_base::Severity::Error)
    );
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![f32_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9001), signature);
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, f32_ty, one_point_five, None)
        .unwrap();
    // Explicit same-width cast: previously emitted `fpext float … to float`.
    let casted = builder
        .append_cast(entry, f32_ty, value, CastKind::Explicit, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![casted],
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
    .emit_module(&[("same_width_float", &function)])
    .unwrap();
    assert!(
        !ir.contains("fpext float"),
        "same-width f32 cast must not use fpext; IR:\n{ir}"
    );
    assert!(
        !ir.contains("fptrunc float"),
        "same-width f32 cast must not use fptrunc; IR:\n{ir}"
    );
    assert!(
        ir.contains("store float 1.500000e+00"),
        "same-width cast changed its value; IR:\n{ir}"
    );
    // Widening still uses fpext.
    let signature64 = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![f64_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder64 = FunctionBuilder::new(jai_jir::SignatureId(9002), signature64);
    let entry64 = builder64.create_block();
    let value64 = builder64
        .append_constant(entry64, f32_ty, one_point_five, None)
        .unwrap();
    let widen = builder64
        .append_cast(entry64, f64_ty, value64, CastKind::Explicit, None)
        .unwrap();
    builder64
        .set_terminator(
            entry64,
            jai_jir::Terminator::Return {
                values: vec![widen],
            },
            None,
        )
        .unwrap();
    let function64 = builder64.finish().unwrap();
    let ir64 = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("widen_float", &function64)])
    .unwrap();
    assert!(
        ir64.contains("store double 1.500000e+00"),
        "f32→f64 must widen the value; IR:\n{ir64}"
    );
}

#[test]
fn emits_integer_remainder_bitwise_and_shift_operations() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"probe :: (value: s64) -> s32 { return (cast(s32) ((value & 7) << 1)) % 5; }",
            &["probe"],
            jai_semantic_model::Target::LinuxX64,
        );
        let function = program.body("probe");
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let analysis_interners = program.image();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &target,
        );
        let ir = emitter.emit_module(&[("main", function)]).unwrap();
        assert!(ir.contains("and i64"));
        assert!(ir.contains("shl i64"));
        assert!(
            ir.contains("trunc i64"),
            "mixed-width operands must be narrowed before the result operation: {ir}"
        );
        assert!(ir.contains("srem i32"));
    });
}

#[test]
fn wide_and_mixed_width_shifts_match_vm_native_and_wasm() {
    jai_base::run_on_compiler_stack(|| {
        let owner = jai_semantic_model::SemanticStoreOwner::new();
        let [u8_ty, s32_ty, u64_ty, wide] = [
            PrimitiveType::U8,
            PrimitiveType::S32,
            PrimitiveType::U64,
            PrimitiveType::U128,
        ]
        .map(|p| owner.intern_type(Type::Primitive(p)));
        let mut functions = Vec::new();
        for (index, (name, params, ret)) in [
            ("exact", vec![], s32_ty),
            ("exact_typed_count", vec![], s32_ty),
            ("exact_truncated_count", vec![], s32_ty),
            ("exact_unchecked_count", vec![], s32_ty),
            ("contextual", vec![s32_ty], u64_ty),
            ("typed_s32", vec![s32_ty, s32_ty], s32_ty),
            ("explicit_count", vec![u64_ty], u8_ty),
            ("typed", vec![u8_ty, u64_ty], u8_ty),
        ]
        .into_iter()
        .enumerate()
        {
            let mut b =
                FunctionBuilder::new(jai_jir::SignatureId(index as u32), ExecutableSignature {
                    parameters: params.clone(),
                    returns: vec![ret],
                    calling_convention: ExecutableCallingConvention::C,
                    context_type: None,
                    variadic: false,
                    compile_time_only: false,
                });
            let block = b.create_block();
            let args = params
                .iter()
                .map(|&ty| {
                    b.add_block_parameter(block, ty, jai_jir::ValueClass::Runtime)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let literal = |b: &mut FunctionBuilder, ty, n: i32| {
                b.append_constant(
                    block,
                    ty,
                    owner.intern_constant(ConstantValue::Integer(n.into())),
                    None,
                )
                .unwrap()
            };
            let result = if params.is_empty() {
                // The wide operand represents the source expression before result narrowing.
                let left = literal(&mut b, wide, 1);
                let count = match name {
                    "exact" => literal(&mut b, s32_ty, 32),
                    "exact_typed_count" => literal(&mut b, s32_ty, 96),
                    _ => {
                        let v = literal(&mut b, s32_ty, 352);
                        b.append_cast(
                            block,
                            u8_ty,
                            v,
                            if name == "exact_truncated_count" {
                                CastKind::Truncate
                            } else {
                                CastKind::Unchecked
                            },
                            None,
                        )
                        .unwrap()
                    },
                };
                let shifted = b
                    .append_binary(
                        block,
                        wide,
                        left,
                        count,
                        BinaryOp::Shl,
                        OverflowMode::Checked,
                        None,
                    )
                    .unwrap();
                // Reduce the two 64-bit limbs separately: 2^64 == 1 mod 3.
                // This exercises the 128-bit shift even on bare wasm, without
                // introducing a runtime-library dependency for i128 division.
                let count = literal(&mut b, u64_ty, 64);
                let high = b
                    .append_binary(
                        block,
                        wide,
                        shifted,
                        count,
                        BinaryOp::Shr,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                let three = literal(&mut b, u64_ty, 3);
                let [lo, hi] = [shifted, high].map(|v| {
                    let v = b
                        .append_cast(block, u64_ty, v, CastKind::Truncate, None)
                        .unwrap();
                    b.append_binary(
                        block,
                        u64_ty,
                        v,
                        three,
                        BinaryOp::Rem,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap()
                });
                let sum = b
                    .append_binary(
                        block,
                        u64_ty,
                        lo,
                        hi,
                        BinaryOp::Add,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                let residue = b
                    .append_binary(
                        block,
                        u64_ty,
                        sum,
                        three,
                        BinaryOp::Rem,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap();
                b.append_cast(block, ret, residue, CastKind::Truncate, None)
                    .unwrap()
            } else {
                let left = if args.len() == 2 {
                    args[0]
                } else {
                    literal(&mut b, ret, 1)
                };
                let mut count = *args.last().unwrap();
                if name == "explicit_count" {
                    count = b
                        .append_cast(block, u8_ty, count, CastKind::Truncate, None)
                        .unwrap();
                }
                b.append_binary(
                    block,
                    ret,
                    left,
                    count,
                    BinaryOp::Shl,
                    OverflowMode::Checked,
                    None,
                )
                .unwrap()
            };
            b.set_terminator(
                block,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
            functions.push((name.to_owned(), b.finish().unwrap()));
        }
        let stores = owner.snapshot();
        let run = |name: &str, args: &[i64]| {
            let program = vm::program(stores.clone(), &functions, name, Default::default());
            let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
                unreachable!()
            };
            let args = args
                .iter()
                .map(|n| ConstantValue::Integer((*n).into()))
                .collect::<Vec<_>>();
            vm::run(
                &mut jai_vm::machine::Machine::new().unwrap(),
                program.clone(),
                entry,
                &args,
                None,
            )
        };
        for (name, args, expected) in [
            ("exact", &[][..], 1u64),
            ("typed", &[3, 1], 6),
            ("typed", &[1, 8], 0),
            ("typed", &[1, 256], 0),
            ("exact_typed_count", &[], 1),
            ("contextual", &[40], 1u64 << 40),
            ("typed_s32", &[1, 96], 0),
            ("explicit_count", &[256], 1),
            ("exact_truncated_count", &[], 1),
            ("exact_unchecked_count", &[], 1),
        ] {
            let result = run(name, args).unwrap();
            let mut values = result.iter();
            let bytes = values.next().unwrap().unwrap();
            assert_eq!(
                bytes,
                &expected.to_le_bytes()[..bytes.len()],
                "{name} {args:?}"
            );
            assert!(values.next().is_none());
        }
        let negative = run("typed_s32", &[1, -1]).expect_err("a signed negative count must fail");
        assert!(
            negative.message.contains("negative shift amount"),
            "{negative}"
        );
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let named_functions = functions
            .iter()
            .map(|(name, body)| (name.as_str(), body))
            .collect::<Vec<_>>();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            stores.constants(),
            stores.aggregates(),
            &target,
        );
        let root = jai_test_support::TestRoot::new("untyped-shift-precision");
        for optimization_level in [0u8, 2] {
            let ir = emitter
                .object_fixture(&named_functions, &LlvmCodegenOptions {
                    optimization_level: optimization_level.try_into().unwrap(),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(
                object::File::parse(ir.object.as_slice())
                    .unwrap()
                    .architecture(),
                object::Architecture::X86_64
            );
            // This C driver links against the Linux x64 host CRT and checks a Unix trap.
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            {
                let object = root.join("exact.o");
                let source = root.join("main.c");
                let executable = root.join("exact");
                std::fs::write(
                    &source,
                     "extern int exact(void), exact_typed_count(void), exact_truncated_count(void), exact_unchecked_count(void), typed_s32(int, int);\n\
                     extern unsigned long contextual(int);\n\
                     extern unsigned char typed(unsigned char, unsigned long), explicit_count(unsigned long);\n\
                      int main(int argc, char **argv) { if (argc > 1) return typed_s32(1, -1); return exact() == 1 && exact_typed_count() == 1 && exact_truncated_count() == 1 && exact_unchecked_count() == 1 && contextual(40) == (1UL << 40) && typed_s32(1, 96) == 0 && explicit_count(256) == 1 && typed(3, 1) == 6 && typed(1, 8) == 0 && typed(1, 256) == 0 ? 0 : 1; }\n",
                )
                .unwrap();
                std::fs::write(&object, &ir.object).unwrap();
                let link = std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
                    .arg(&source)
                    .arg(&object)
                    .arg("-o")
                    .arg(&executable)
                    .output()
                    .unwrap();
                assert!(
                    link.status.success(),
                    "{}",
                    String::from_utf8_lossy(&link.stderr)
                );
                let negative = std::process::Command::new(&executable)
                    .arg("negative")
                    .status()
                    .unwrap();
                use std::os::unix::process::ExitStatusExt;
                assert!(
                    negative.signal().is_some(),
                    "negative count did not trap: {negative:?}"
                );
                assert!(
                    std::process::Command::new(&executable)
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
        for target_kind in [
            jai_semantic_model::Target::LinuxArm64,
            jai_semantic_model::Target::Wasm64,
        ] {
            let cross_target = jai_semantic_model::FrozenTarget::of(target_kind);
            let module = LlvmModuleEmitter::new_with_aggregates(
                stores.types(),
                stores.constants(),
                stores.aggregates(),
                &cross_target,
            )
            .object_fixture(&named_functions, &LlvmCodegenOptions::default())
            .unwrap();
            let object = root.join(format!("{}.o", target_kind.name()));
            std::fs::write(&object, &module.object).unwrap();
            if target_kind == jai_semantic_model::Target::Wasm64 {
                let wasm = root.join("exact.wasm");
                let link = std::process::Command::new(
                    jai_test_support::resolve_external_tool("wasm-ld").expect("wasm linker"),
                )
                .args(["-mwasm64", "--no-entry", "--export-all"])
                .arg(&object)
                .arg("-o")
                .arg(&wasm)
                .output()
                .unwrap();
                assert!(
                    link.status.success(),
                    "{}",
                    String::from_utf8_lossy(&link.stderr)
                );
                let script = r#"const fs = require("node:fs");
const instance = new WebAssembly.Instance(new WebAssembly.Module(fs.readFileSync(process.argv[1])));
const f = instance.exports;
if (f.exact() !== 1 || f.exact_typed_count() !== 1 || f.exact_truncated_count() !== 1 ||
    f.exact_unchecked_count() !== 1 || f.contextual(40) !== (1n << 40n) ||
    f.typed_s32(1, 96) !== 0 || f.explicit_count(256n) !== 1 ||
    f.typed(3, 1n) !== 6 || f.typed(1, 256n) !== 0) throw new Error("wasm shift result mismatch");
"#;
                let execution = std::process::Command::new(
                    std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()),
                )
                .args(["-e", script])
                .arg(&wasm)
                .output()
                .unwrap();
                assert!(
                    execution.status.success(),
                    "{}",
                    String::from_utf8_lossy(&execution.stderr)
                );
            }
        }
    });
}

#[test]
fn signed_minimum_remainder_is_zero_without_reporting_quotient_overflow() {
    let target = FrozenTarget::default();
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let aggregates = AggregateStore::new();
    let mut constants = ConstantInterner::new();
    let min = constants.intern(ConstantValue::Integer(i32::MIN.into()));
    let minus_one = constants.intern(ConstantValue::Integer((-1).into()));
    for op in [BinaryOp::Rem, BinaryOp::Div] {
        let signature = ExecutableSignature {
            parameters: vec![],
            returns: vec![ty],
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let mut b = FunctionBuilder::new(jai_jir::SignatureId(0), signature);
        let block = b.create_block();
        let left = b.append_constant(block, ty, min, None).unwrap();
        let right = b.append_constant(block, ty, minus_one, None).unwrap();
        let result = b
            .append_binary(block, ty, left, right, op, OverflowMode::Checked, None)
            .unwrap();
        b.set_terminator(
            block,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.into()])
            .emit_module(&[("probe", &b.finish().unwrap())])
            .unwrap();
        assert_eq!(
            ir.contains("call void @__arithmetic_overflow"),
            op == BinaryOp::Div,
            "{ir}"
        );
        let wrapped = if op == BinaryOp::Div { i32::MIN } else { 0 };
        assert!(ir.contains(&format!("ret i32 {wrapped}")), "{ir}");
    }
}

#[test]
fn known_signed_divisor_rules_out_quotient_overflow_at_source_width() {
    jai_base::run_on_compiler_stack(|| {
        // The low limb looks like -1. Neither division nor remainder needs a fixup.
        let program = SourceProgram::build(
            b"probe :: (v:s128) -> s128 { d :: cast(s128) 18446744073709551615; return (v / d) % d; }",
            &["probe"],
            jai_semantic_model::Target::LinuxX64,
        );
        let image = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &FrozenTarget::default(),
        )
        .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.into()])
        .emit_module(&[("probe", program.body("probe"))])
        .unwrap();
        assert!(ir.contains("sdiv i128") && ir.contains("srem i128"), "{ir}");
        assert!(
            !ir.contains("select i1") && !ir.contains("__arithmetic_overflow"),
            "{ir}"
        );
    });
}
