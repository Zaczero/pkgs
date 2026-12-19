use super::*;

#[test]
fn folds_calls_in_both_a_nested_arm_and_its_earlier_visited_join() {
    jai_base::run_on_compiler_stack(|| {
        // Lowering creates the nested return before the outer join. By
        // taking the outer false edge we reach the join in two steps,
        // while the nested arm needs three.
        let source = SourceProgram::build(
            b"nested :: () -> s32 #no_context { return 17; }
              fallback :: () -> s32 #no_context { return 29; }
              choose :: (a: bool, b: bool, c: bool) -> s32 #no_context {
                  if a { if b { if c return nested(); } }
                  return fallback();
              }",
            &["choose"],
            jai_semantic_model::Target::LinuxX64,
        );
        let image = source.image();
        let target = FrozenTarget::with_layout(*image.target());
        // Inspect optimized lowering before LLVM can inline a missed call.
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .with_optimization(&LlvmCodegenOptions {
            optimization_level: CodeGenLevel::Default,
            ..Default::default()
        })
        .emit_executable_graph(&source.0)
        .unwrap();
        let name = format!("@{}(", source.symbol("choose"));
        let body = ir
            .split("\ndefine ")
            .find(|body| body.lines().next().unwrap().contains(&name))
            .unwrap()
            .split_once("\n}")
            .unwrap()
            .0;
        assert!(body.contains("i32 17"), "{body}");
        assert!(body.contains("i32 29"), "{body}");
        for callee in ["nested", "fallback"] {
            let symbol = format!("@{}(", source.symbol(callee));
            assert!(!body.contains(&symbol), "{body}");
        }
    });
}

#[test]
fn lowers_jai_multiple_returns_and_direct_calls_through_typed_destinations() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let number = constants.intern(ConstantValue::Integer(7.into()));
    let truth = constants.intern(ConstantValue::Bool(true));
    let pair_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32, bool_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut callee_builder = FunctionBuilder::new(jai_jir::SignatureId(12), pair_signature.clone());
    let callee_entry = callee_builder.create_block();
    let first = callee_builder
        .append_constant(callee_entry, s32, number, None)
        .unwrap();
    let second = callee_builder
        .append_constant(callee_entry, bool_ty, truth, None)
        .unwrap();
    callee_builder
        .set_terminator(
            callee_entry,
            jai_jir::Terminator::Return {
                values: vec![first, second],
            },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();
    let mut caller_builder = FunctionBuilder::new(jai_jir::SignatureId(11), pair_signature);
    caller_builder.register_signature(
        jai_jir::SignatureId(12),
        callee.signatures[&jai_jir::SignatureId(12)].clone(),
    );
    let caller_entry = caller_builder.create_block();
    let results = caller_builder
        .append_call(
            caller_entry,
            Callee::Direct {
                symbol: "pair_source".into(),
                signature: jai_jir::SignatureId(12),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            jai_jir::Terminator::Return { values: results },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("pair_source", &callee), ("pair_forward", &caller)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        ir.contains("define void @pair_source(ptr noalias noundef writeonly align 4 captures(none) dereferenceable(4) %0, ptr noalias noundef writeonly align 1 captures(none) dereferenceable(1) %1)"),
        "{ir}"
    );
    assert!(ir.contains("store i32 7, ptr %0, align 4"), "{ir}");
    assert!(ir.contains("store i8 1, ptr %1, align 1"), "{ir}");
    assert!(
        ir.contains("call void @pair_source(ptr %2, ptr %3)"),
        "{ir}"
    );
    assert!(
        ir.contains("load i32, ptr %2") && ir.contains("load i8, ptr %3"),
        "{ir}"
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-multi");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    assert!(object.is_file());
}

#[test]
fn lowers_function_references_and_indirect_calls() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: false,
    });
    let mut constants = ConstantInterner::new();
    let constant = constants.intern(ConstantValue::Integer(3.into()));
    let callee_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut callee_builder =
        FunctionBuilder::new(jai_jir::SignatureId(31), callee_signature.clone());
    let callee_entry = callee_builder.create_block();
    let value = callee_builder
        .append_constant(callee_entry, s32, constant, None)
        .unwrap();
    callee_builder
        .set_terminator(
            callee_entry,
            jai_jir::Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let callee = callee_builder.finish().unwrap();
    let mut caller_builder = FunctionBuilder::new(jai_jir::SignatureId(32), callee_signature);
    caller_builder.register_signature(
        jai_jir::SignatureId(31),
        callee.signatures[&jai_jir::SignatureId(31)].clone(),
    );
    let caller_entry = caller_builder.create_block();
    let reference = caller_builder
        .append_function_ref(
            caller_entry,
            pointer,
            "indirect_source",
            jai_jir::SignatureId(31),
            None,
            None,
        )
        .unwrap();
    let result = caller_builder
        .append_call(
            caller_entry,
            Callee::Indirect {
                value: reference,
                signature: jai_jir::SignatureId(31),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            jai_jir::Terminator::Return { values: result },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("indirect_source", &callee), ("indirect_caller", &caller)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    // LLVM folds the opaque-pointer FunctionRef directly into the callee operand.
    let call = ir
        .lines()
        .find(|line| line.contains("call void @indirect_source(ptr %"))
        .unwrap();
    assert!(ir_attributes(&ir, call).contains("nobuiltin"), "{ir}");
    let root = jai_test_support::TestRoot::new("codegen-llvm-indirect");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    assert!(object.is_file());
}

#[test]
fn void_abi_empty_results_remain_logical_values_across_targets() {
    check_empty_results(ExecutableCallingConvention::C);
    check_empty_results(ExecutableCallingConvention::Jai);
}

fn check_empty_results(source_convention: ExecutableCallingConvention) {
    let mut aggregates = AggregateStore::new();
    let empty_definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "EmptyResult".into(),
        source_fingerprint: 81001,
    });
    aggregates
        .get_mut(empty_definition)
        .unwrap()
        .publish_test_fields(Vec::new());
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        empty_definition,
    );

    let mut types = TypeInterner::new();
    let empty_ty = types.intern(Type::Aggregate {
        definition: empty_definition,
        arguments: Vec::new(),
    });
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let function_pointer_ty = types.intern(Type::Pointer {
        pointee: s32_ty,
        typed: false,
    });
    let mut constants = ConstantInterner::new();
    let empty_constant = constants.intern(ConstantValue::Aggregate {
        ty: empty_ty,
        fields: Vec::new(),
    });
    let answer = constants.intern(ConstantValue::Integer(41.into()));

    let empty_source_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![empty_ty],
        calling_convention: source_convention,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut empty_source_builder =
        FunctionBuilder::new(jai_jir::SignatureId(8101), empty_source_signature.clone());
    let empty_source_entry = empty_source_builder.create_block();
    let empty_value = empty_source_builder
        .append_constant(empty_source_entry, empty_ty, empty_constant, None)
        .unwrap();
    empty_source_builder
        .set_terminator(
            empty_source_entry,
            Terminator::Return {
                values: vec![empty_value],
            },
            None,
        )
        .unwrap();
    let empty_source_function = empty_source_builder.finish().unwrap();

    let empty_jai_signature = ExecutableSignature {
        parameters: vec![empty_ty],
        returns: vec![s32_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut empty_jai_builder =
        FunctionBuilder::new(jai_jir::SignatureId(8102), empty_jai_signature.clone());
    let empty_jai_entry = empty_jai_builder.create_block();
    let _empty_parameter = empty_jai_builder
        .add_block_parameter(empty_jai_entry, empty_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let answer_value = empty_jai_builder
        .append_constant(empty_jai_entry, s32_ty, answer, None)
        .unwrap();
    empty_jai_builder
        .set_terminator(
            empty_jai_entry,
            Terminator::Return {
                values: vec![answer_value],
            },
            None,
        )
        .unwrap();
    let empty_jai_function = empty_jai_builder.finish().unwrap();

    let main_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32_ty],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut main_builder = FunctionBuilder::new(jai_jir::SignatureId(8100), main_signature);
    main_builder.register_signature(
        jai_jir::SignatureId(8101),
        empty_source_function.signatures[&jai_jir::SignatureId(8101)].clone(),
    );
    main_builder.register_signature(
        jai_jir::SignatureId(8102),
        empty_jai_function.signatures[&jai_jir::SignatureId(8102)].clone(),
    );
    let main_entry = main_builder.create_block();
    let direct_empty = main_builder
        .append_call(
            main_entry,
            Callee::Direct {
                symbol: "empty_source".into(),
                signature: jai_jir::SignatureId(8101),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let empty_source_ref = main_builder
        .append_function_ref(
            main_entry,
            function_pointer_ty,
            "empty_source",
            jai_jir::SignatureId(8101),
            None,
            None,
        )
        .unwrap();
    let indirect_empty = main_builder
        .append_call(
            main_entry,
            Callee::Indirect {
                value: empty_source_ref,
                signature: jai_jir::SignatureId(8101),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let direct_answer = main_builder
        .append_call(
            main_entry,
            Callee::Direct {
                symbol: "empty_jai_consumer".into(),
                signature: jai_jir::SignatureId(8102),
            },
            vec![direct_empty],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let jai_consumer_ref = main_builder
        .append_function_ref(
            main_entry,
            function_pointer_ty,
            "empty_jai_consumer",
            jai_jir::SignatureId(8102),
            None,
            None,
        )
        .unwrap();
    let result = main_builder
        .append_call(
            main_entry,
            Callee::Indirect {
                value: jai_consumer_ref,
                signature: jai_jir::SignatureId(8102),
            },
            vec![indirect_empty],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    assert_ne!(direct_answer, result[0]);
    main_builder
        .set_terminator(main_entry, Terminator::Return { values: result }, None)
        .unwrap();
    let main_function = main_builder.finish().unwrap();

    let functions = [
        ("empty_source", &empty_source_function),
        ("empty_jai_consumer", &empty_jai_function),
        ("main", &main_function),
    ];
    for target in jai_semantic_model::Target::ALL {
        let frozen = jai_semantic_model::FrozenTarget::of(target);
        let emitted =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &frozen)
                .object_fixture(&functions, &LlvmCodegenOptions::default());
        // Windows x64 rejects empty C values; ARM64 elides them. Jai passes a destination
        // for the logical result, including through a function reference.
        let c_result = source_convention == ExecutableCallingConvention::C;
        if c_result && target.abi() == jai_semantic_model::TargetAbi::Win64 {
            assert!(
                matches!(emitted, Err(CodegenError::UnsupportedInstruction(message))
                if message.contains("zero-sized values cannot cross the Win64 C ABI by value"))
            );
            continue;
        }
        let ir = emitted.unwrap();
        let source = if c_result {
            "@empty_source()"
        } else {
            "@empty_source(ptr"
        };
        let definition = format!("define void {source}");
        let call = format!("call void {source}");
        let source_body = ir
            .split(definition.as_str())
            .nth(1)
            .and_then(|body| body.split("\n}\n").next())
            .expect("empty-result definition is present");
        assert!(
            source_body.contains("ret void")
                && !source_body.lines().any(|line| {
                    let line = line.trim();
                    line.starts_with("ret ") && line != "ret void"
                }),
            "empty-result definition must return void without a value on {target:?}:\n{ir}"
        );
        assert_eq!(
            ir.lines()
                .filter(|line| line.trim_start().starts_with(&call))
                .count(),
            2,
            "direct and constant-indirect calls both return void: {ir}"
        );
        let root = jai_test_support::TestRoot::new(&format!(
            "empty-result-{source_convention:?}-{}",
            target.name()
        ));
        let object = root.join("empty-result.o");
        std::fs::write(&object, &ir.object).unwrap();
        if target == jai_semantic_model::Target::HOST {
            let executable = root.join(format!("empty-result{}", std::env::consts::EXE_SUFFIX));
            assert!(
                Command::new(jai_test_support::require_llvm_tool("clang"))
                    .arg(&object)
                    .arg("-o")
                    .arg(&executable)
                    .status()
                    .unwrap()
                    .success(),
                "linking the emitted zero-sized result caller should succeed"
            );
            assert_eq!(Command::new(&executable).status().unwrap().code(), Some(41));
        }
    }
}

/// Calls retain their selected ABI even though an external symbol has one
/// module declaration. Function addresses need only the opaque pointer.
#[test]
fn emits_one_declare_for_shared_foreign_symbol_with_each_call_type() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let ptr = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero_id = constants.intern(ConstantValue::Integer(0.into()));
    let variadic_foreign = ExecutableSignature {
        parameters: vec![ptr, s32],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    };
    let fixed_foreign = ExecutableSignature {
        parameters: vec![ptr, s32],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let function_ref_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let body = ExecutableSignature {
        parameters: vec![ptr],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut a = FunctionBuilder::new(jai_jir::SignatureId(9101), body.clone());
    a.register_signature(jai_jir::SignatureId(9100), variadic_foreign);
    let a_entry = a.create_block();
    let a_path = a
        .add_block_parameter(a_entry, ptr, jai_jir::ValueClass::Runtime)
        .unwrap();
    let a_zero = a.append_constant(a_entry, s32, zero_id, None).unwrap();
    let a_result = a
        .append_call(
            a_entry,
            Callee::Direct {
                symbol: "open".into(),
                signature: jai_jir::SignatureId(9100),
            },
            vec![a_path, a_zero, a_zero],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    a.set_terminator(a_entry, Terminator::Return { values: a_result }, None)
        .unwrap();
    let a_fn = a.finish().unwrap();

    let mut b = FunctionBuilder::new(jai_jir::SignatureId(9102), body);
    // The address type and this fixed call type are both allowed to differ
    // from the first-seen declaration.
    b.register_signature(jai_jir::SignatureId(9103), fixed_foreign);
    b.register_signature(jai_jir::SignatureId(9104), function_ref_signature);
    let b_entry = b.create_block();
    let b_path = b
        .add_block_parameter(b_entry, ptr, jai_jir::ValueClass::Runtime)
        .unwrap();
    let b_zero = b.append_constant(b_entry, s32, zero_id, None).unwrap();
    b.append_function_ref(b_entry, ptr, "open", jai_jir::SignatureId(9104), None, None)
        .unwrap();
    let b_result = b
        .append_call(
            b_entry,
            Callee::Direct {
                symbol: "open".into(),
                signature: jai_jir::SignatureId(9103),
            },
            vec![b_path, b_zero],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    b.set_terminator(b_entry, Terminator::Return { values: b_result }, None)
        .unwrap();
    let b_fn = b.finish().unwrap();

    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("caller_a", &a_fn), ("caller_b", &b_fn)])
    .unwrap();
    let declarations = ir
        .lines()
        .filter(|line| line.starts_with("declare i32 @open("))
        .collect::<Vec<_>>();
    assert_eq!(
        declarations.len(),
        1,
        "expected one declare @open, IR:\n{ir}"
    );
    assert!(
        ir_attributes(&ir, declarations[0]).contains("nobuiltin"),
        "foreign endpoint declaration lacks nobuiltin:\n{ir}"
    );
    assert!(
        ir.lines()
            .filter(|line| line.contains("call i32 ") && line.contains("@open("))
            .all(|line| ir_attributes(&ir, line).contains("nobuiltin")),
        "authored call lacks its builtin boundary:\n{ir}"
    );
    assert!(
        ir.contains("call i32 (ptr, i32, ...) @open("),
        "variadic call did not retain its function type:\n{ir}"
    );
    assert!(
        ir.contains("call i32 @open("),
        "fixed call did not retain its function type:\n{ir}"
    );
    assert!(
        ir.matches("call i32 @open(ptr").count() == 1,
        "FunctionRef should use an opaque pointer:\n{ir}"
    );
}

fn lower_wasm_intrinsic_call(
    symbol: &str,
    types: &TypeInterner,
    constants: &ConstantInterner,
    target: &FrozenTarget,
    parameters: &[(TypeId, jai_semantic_model::ConstId)],
) -> Result<NativeFixture, CodegenError> {
    let s64 = types
        .iter()
        .find_map(|(id, ty)| matches!(ty, Type::Primitive(PrimitiveType::U64)).then_some(id))
        .expect("u64 type");
    let signature_id = jai_jir::SignatureId(1);
    let intrinsic_signature_id = jai_jir::SignatureId(2);
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s64],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let intrinsic_signature = ExecutableSignature {
        parameters: parameters.iter().map(|(ty, _)| *ty).collect(),
        returns: vec![s64],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(signature_id, signature);
    builder.register_signature(intrinsic_signature_id, intrinsic_signature);
    let entry = builder.create_block();
    let mut arguments = Vec::new();
    for (ty, constant) in parameters {
        let value = builder
            .append_constant(entry, *ty, *constant, None)
            .unwrap();
        arguments.push(value);
    }
    let result = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: symbol.to_owned(),
                signature: intrinsic_signature_id,
            },
            arguments,
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()
        .into_iter()
        .next()
        .expect("single-result intrinsic");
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
    let aggregates = AggregateStore::new();
    LlvmModuleEmitter::new_with_aggregates(types, constants, &aggregates, target).object_fixture(
        &[(
            if parameters.len() == 1 {
                "probe_size"
            } else {
                "probe_grow"
            },
            &function,
        )],
        &Default::default(),
    )
}

#[test]
fn lowers_wasm64_memory_intrinsics_without_jai_abi_planning() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut constants = ConstantInterner::new();
    let memory_index = constants.intern(ConstantValue::Integer(0.into()));
    let pages = constants.intern(ConstantValue::Integer(1.into()));
    let target = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let size_body =
        lower_wasm_intrinsic_call("llvm.wasm.memory.size.i64", &types, &constants, &target, &[
            (s32, memory_index),
        ])
        .unwrap();
    let grow_body =
        lower_wasm_intrinsic_call("llvm.wasm.memory.grow.i64", &types, &constants, &target, &[
            (s32, memory_index),
            (u64_ty, pages),
        ])
        .unwrap();
    assert!(matches!(
        lower_wasm_intrinsic_call(
            "llvm.wasm.memory.size.i32",
            &types,
            &constants,
            &target,
            &[(s32, memory_index)],
        ),
        Err(CodegenError::SourceOperation { message })
            if message.contains("not supported by the wasm64 target")
    ));
    assert!(
        size_body.contains("call i64 @llvm.wasm.memory.size.i64(i32 0)"),
        "{size_body}"
    );
    assert!(
        grow_body.contains("call i64 @llvm.wasm.memory.grow.i64(i32 0, i64 1)"),
        "{grow_body}"
    );

    let root = jai_test_support::TestRoot::new("wasm64-memory-intrinsic-lowering");
    let object = root.join("intrinsics.o");
    let output = root.join("intrinsics.wasm");
    std::fs::write(&object, &size_body.object).unwrap();
    let grow_object = root.join("grow.o");
    std::fs::write(&grow_object, &grow_body.object).unwrap();
    let mut plan = jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &output, target)
        .with_exports(["probe_size", "probe_grow"]);
    plan.objects.push(grow_object);
    plan.objects.push(object);
    let linker = jai_link::LldLinker::new(jai_test_support::require_llvm_tool("ld.lld"));
    let runtime = linker.runtime_link_inputs(&plan).unwrap();
    assert!(runtime.archives.is_empty(), "{:?}", runtime.archives);
    assert!(runtime.libraries.is_empty(), "{:?}", runtime.libraries);
    linker.link(&plan).unwrap();

    let execution = super::wasm_abi::run_node_wasm64(
        &output,
        r#"
const fs = require("node:fs");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
const imports = WebAssembly.Module.imports(module);
if (imports.length !== 0) {
  throw new Error(`unexpected intrinsic imports: ${JSON.stringify(imports)}`);
}
const instance = new WebAssembly.Instance(module, {});
const before = instance.exports.probe_size();
const previous = instance.exports.probe_grow();
const after = instance.exports.probe_size();
if (previous !== before || after !== before + 1n) {
  throw new Error(`size/grow results were ${before}/${previous}/${after}`);
}
console.log("passed");
"#,
        "Node wasm intrinsic execution",
    )
    .unwrap();
    assert_eq!(String::from_utf8_lossy(&execution.stdout).trim(), "passed");
}

#[test]
fn helper_declarations_are_registered_before_external_call_declarations() {
    let aggregates = AggregateStore::new();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let caller_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let external_signature = ExecutableSignature {
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        ..caller_signature.clone()
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9201), caller_signature);
    builder.register_signature(jai_jir::SignatureId(9202), external_signature);
    let entry = builder.create_block();
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "llvm.debugtrap".into(),
                signature: jai_jir::SignatureId(9202),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let caller = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("caller", &caller)])
    .unwrap();

    assert_eq!(
        ir.matches("declare void @llvm.debugtrap()").count(),
        1,
        "the helper declaration must win over the external-call projection:\n{ir}"
    );
}

#[test]
fn bool_parameter_uses_defined_byte_carrier_without_stack_reinterpretation() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: vec![boolean],
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let id = jai_jir::SignatureId(1);
    let mut builder = FunctionBuilder::new(id, signature);
    let entry = builder.create_block();
    let arg = builder
        .add_block_parameter(entry, boolean, jai_jir::ValueClass::Runtime)
        .unwrap();
    let values = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "forward".into(),
                signature: id,
            },
            vec![arg],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("forward", &function)])
        .unwrap();
    assert!(ir.contains("trunc i8 %0 to i1"), "{ir}");
    assert!(ir.contains("zext i1 ") && ir.contains(" to i8"), "{ir}");
    assert!(
        !ir.contains("alloca ") && !ir.contains("store i1 ") && !ir.contains("load i8,"),
        "{ir}"
    );
}

#[test]
fn a_library_name_does_not_replace_an_authored_effect() {
    use super::aapcs64_abi::c_forwarder;
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    // Match labs(long) on both LLP64 and LP64 hosts.
    let long = if size_of::<std::ffi::c_long>() == 4 {
        PrimitiveType::S32
    } else {
        PrimitiveType::S64
    };
    let word = [types.find(&Type::Primitive(long)).unwrap()];
    let mut callee = c_forwarder(1, 2, "observe", &word, &word);
    callee.flags.policy = jai_base::ProcedurePolicy::Ordinary(jai_base::Inlining::Never);
    let caller = c_forwarder(3, 1, "labs", &word, &word);
    let target = FrozenTarget::of(jai_semantic_model::Target::HOST);
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_bulk_memory(true)
        .object_fixture(
            &[("labs", &callee), ("forward", &caller)],
            &LlvmCodegenOptions {
                optimization_level: crate::CodeGenLevel::Default,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!ir.contains("no-builtins"), "{ir}");
    super::sysv_aggregate_abi::assert_c_checks(
        &ir,
        "extern long forward(long); static int count; long observe(long x) { ++count; return x + 1; }",
        &["forward(-7) == -6", "count == 1"],
    );
}
