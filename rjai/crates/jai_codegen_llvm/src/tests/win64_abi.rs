//! Windows x64 C aggregate ABI object-generation controls.

use jai_jir::ValueClass;

use super::*;

fn clang_windows_llvm_ir(source: &str) -> String {
    // Invoke the frontend directly so host wrappers cannot inject flags such as -fPIC.
    let mut clang = Command::new(jai_test_support::require_llvm_tool("clang"))
        .args([
            "-cc1",
            "-triple",
            "x86_64-pc-windows-msvc",
            "-emit-llvm",
            "-O0",
            "-x",
            "c",
            "-o",
            "-",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    clang
        .stdin
        .take()
        .unwrap()
        .write_all(source.as_bytes())
        .unwrap();
    let output = clang.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "Clang rejected Windows ABI probe:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn signature(
    parameters: &[TypeId],
    returns: &[TypeId],
    calling_convention: ExecutableCallingConvention,
) -> ExecutableSignature {
    ExecutableSignature {
        parameters: parameters.to_vec(),
        returns: returns.to_vec(),
        calling_convention,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

fn record_type(
    types: &mut TypeInterner,
    aggregates: &mut AggregateStore,
    name: &str,
    fingerprint: u64,
    fields: &[(&str, TypeId)],
) -> TypeId {
    let definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: fingerprint,
    });
    aggregates.get_mut(definition).unwrap().publish_test_fields(
        fields
            .iter()
            .map(|(name, ty)| {
                (
                    (*name).into(),
                    jai_semantic_model::test_fixtures::default_field(*ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(aggregates, definition);
    types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

fn mutating_callee(
    signature_id: jai_jir::SignatureId,
    parameter_ty: TypeId,
    replacement: jai_semantic_model::ConstId,
    s64: TypeId,
    zero: jai_semantic_model::ConstId,
) -> Function {
    let mut builder = FunctionBuilder::new(
        signature_id,
        signature(&[parameter_ty], &[s64], ExecutableCallingConvention::C),
    );
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, parameter_ty, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(parameter_ty, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, parameter, None).unwrap();
    let replacement = builder
        .append_constant(entry, parameter_ty, replacement, None)
        .unwrap();
    builder
        .append_store(entry, place, replacement, None)
        .unwrap();
    let result = builder.append_constant(entry, s64, zero, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn record_constant(
    constants: &mut ConstantInterner,
    ty: TypeId,
    fields: &[(&str, jai_semantic_model::ConstId)],
) -> jai_semantic_model::ConstId {
    constants.intern(ConstantValue::Aggregate {
        ty,
        fields: fields
            .iter()
            .map(|(name, value)| (Some((*name).into()), *value))
            .collect(),
    })
}

fn llvm_definition<'a>(ir: &'a str, name: &str) -> &'a str {
    let marker = format!("@{name}(");
    let symbol = ir.find(&marker).unwrap();
    let start = ir[..symbol].rfind("define ").unwrap();
    let function = &ir[start..];
    let end = function.find("\n}\n").unwrap() + 2;
    &function[..end]
}

#[test]
fn win64_resizable_c_uses_plain_pointers_and_caller_copies() {
    jai_test_support::require_llvm_tools(&["clang"]);

    const RESIZE_C: &str = r#"
struct allocator { void *proc; void *data; };
struct resize { long long count; void *data; long long capacity; struct allocator allocator; };
"#;

    let clang_definition_ir = clang_windows_llvm_ir(&format!(
        "{RESIZE_C}\nlong long win64_mutate_resize(struct resize value) {{ value.count = 0; return value.count; }}\n"
    ));
    let clang_callers_ir = clang_windows_llvm_ir(&format!(
        "{RESIZE_C}\n\
        extern long long win64_mutate_resize(struct resize value);\n\
        typedef long long (*resize_proc)(struct resize);\n\
        long long win64_direct_caller(struct resize source) {{ long long result = win64_mutate_resize(source); return source.count + result; }}\n\
        long long win64_indirect_caller(resize_proc function, struct resize source) {{ long long result = function(source); return source.count + result; }}\n"
    ));
    let clang_definition = clang_definition_ir
        .lines()
        .find(|line| line.contains("define dso_local i64 @win64_mutate_resize("))
        .expect("Clang definition");
    assert!(
        clang_definition_ir.contains("%struct.resize = type { i64, ptr, i64, %struct.allocator }"),
        "Clang descriptor layout:\n{clang_definition_ir}"
    );
    assert!(
        clang_definition_ir.contains("%struct.allocator = type { ptr, ptr }"),
        "Clang allocator layout:\n{clang_definition_ir}"
    );
    assert!(clang_definition.contains("(ptr "), "{clang_definition}");
    assert!(!clang_definition.contains("byval("), "{clang_definition}");
    assert!(
        clang_callers_ir.contains("declare dso_local i64 @win64_mutate_resize(ptr "),
        "Clang declaration:\n{clang_callers_ir}"
    );
    assert!(
        clang_callers_ir
            .lines()
            .any(|line| line.contains(" = call i64 @win64_mutate_resize(ptr ")),
        "Clang direct call:\n{clang_callers_ir}"
    );
    assert!(
        clang_callers_ir
            .lines()
            .any(|line| line.contains(" = call i64 %") && line.contains("(ptr ")),
        "Clang indirect call:\n{clang_callers_ir}"
    );
    assert!(
        !clang_callers_ir.contains("byval("),
        "Clang Win64 calls must use plain indirect pointers:\n{clang_callers_ir}"
    );
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let resizable = types.intern(Type::ResizableArray { element: s32 });
    let mut constants = ConstantInterner::new();
    let null = constants.intern(ConstantValue::Null);
    let empty_descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);

    let mutator_id = jai_jir::SignatureId(1);
    let mutator_signature = signature(&[resizable], &[s64], ExecutableCallingConvention::C);
    let mut mutator_builder = FunctionBuilder::new(mutator_id, mutator_signature.clone());
    let entry = mutator_builder.create_block();
    let parameter = mutator_builder
        .add_block_parameter(entry, resizable, ValueClass::Runtime)
        .unwrap();
    let place = mutator_builder.add_stack_place(resizable, 8);
    mutator_builder
        .append_alloc_stack(entry, place, None)
        .unwrap();
    mutator_builder
        .append_store(entry, place, parameter, None)
        .unwrap();
    let empty = mutator_builder
        .append_constant(entry, resizable, empty_descriptor, None)
        .unwrap();
    mutator_builder
        .append_store(entry, place, empty, None)
        .unwrap();
    let count = mutator_builder
        .append_array_count(entry, s64, place, None)
        .unwrap();
    mutator_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![count],
            },
            None,
        )
        .unwrap();
    let mutator = mutator_builder.finish().unwrap();

    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let mutator_body = crate::body::LlvmEmissionFunction::Standalone(
        environment
            .validate_function_for_capabilities(&mutator, JirCapabilitySet::llvm())
            .unwrap(),
    );
    let mutator_plan =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .abi_plan_for_function(&mutator_body)
            .unwrap();
    assert_eq!(
        mutator_plan.canonical().convention(),
        jai_semantic_model::CallingConvention::C
    );
    assert!(
        matches!(
            mutator_plan.canonical().parameters()[0].transport(),
            jai_abi::ParameterTransport::Indirect(indirect)
                if indirect.pointer()
                    == jai_abi::TypedAbiLocation::Register(
                        jai_abi::AbiPhysicalRegister::Win64Gpr(
                            jai_abi::Win64Gpr::new(0).unwrap()
                        )
                    )
        ),
        "Win64 ABI plan: {mutator_plan:?}"
    );

    let caller_id = jai_jir::SignatureId(2);
    let c_callee_id = jai_jir::SignatureId(3);
    let mut caller_builder = FunctionBuilder::new(
        caller_id,
        signature(&[resizable], &[s64], ExecutableCallingConvention::Jai),
    );
    caller_builder.register_signature(c_callee_id, mutator_signature);
    let entry = caller_builder.create_block();
    let parameter = caller_builder
        .add_block_parameter(entry, resizable, ValueClass::Runtime)
        .unwrap();
    let place = caller_builder.add_stack_place(resizable, 8);
    caller_builder
        .append_alloc_stack(entry, place, None)
        .unwrap();
    caller_builder
        .append_store(entry, place, parameter, None)
        .unwrap();
    let argument = caller_builder.append_load(entry, place, None).unwrap();
    let direct_result = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "win64_mutate_resize".into(),
                signature: c_callee_id,
            },
            vec![argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let function_pointer = types.intern(Type::Pointer {
        pointee: s64,
        typed: false,
    });
    let function = caller_builder
        .append_function_ref(
            entry,
            function_pointer,
            "win64_mutate_resize",
            c_callee_id,
            None,
            None,
        )
        .unwrap();
    let indirect_result = caller_builder
        .append_call(
            entry,
            Callee::Indirect {
                value: function,
                signature: c_callee_id,
            },
            vec![argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let source_count = caller_builder
        .append_array_count(entry, s64, place, None)
        .unwrap();
    let result = caller_builder
        .append_binary(
            entry,
            s64,
            direct_result,
            indirect_result,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    let result = caller_builder
        .append_binary(
            entry,
            s64,
            result,
            source_count,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    caller_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();

    let definition_ir =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .object_fixture(
                &[("win64_mutate_resize", &mutator)],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
    let caller_ir =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .object_fixture(&[("win64_caller", &caller)], &LlvmCodegenOptions::default())
            .unwrap();
    assert!(
        definition_ir.contains("target triple = \"x86_64-pc-windows-msvc\"")
            && caller_ir.contains("target triple = \"x86_64-pc-windows-msvc\""),
        "Win64 objects need the Windows target triple:\n{definition_ir}\n{caller_ir}"
    );
    assert!(
        definition_ir.contains("define i64 @win64_mutate_resize(ptr %0)"),
        "Win64 C definition must use a plain pointer:\n{definition_ir}"
    );
    assert!(
        definition_ir.contains("store { i64, ptr, i64, { ptr, ptr } } zeroinitializer, ptr %0"),
        "callee resets the incoming private descriptor: {definition_ir}"
    );
    assert!(
        caller_ir.contains("declare i64 @win64_mutate_resize(ptr)"),
        "Win64 C declaration must use a plain pointer:\n{caller_ir}"
    );
    assert!(
        !definition_ir.contains("byval(") && !caller_ir.contains("byval("),
        "Win64 C must not use the SysV byval attribute:\n{definition_ir}\n{caller_ir}"
    );
    assert_private_call_slots(&caller_ir, "win64_mutate_resize", 2);
    let last = caller_ir
        .rfind(" = call i64 @win64_mutate_resize(")
        .unwrap();
    assert!(
        caller_ir[last..].contains("load i64, ptr %0,"),
        "caller rereads original descriptor: {caller_ir}"
    );
    let root = jai_test_support::TestRoot::new("win64-resizable-c-abi");
    let mutator_object = root.join("mutator.obj");
    let caller_object = root.join("caller.obj");
    std::fs::write(&mutator_object, &definition_ir.object).unwrap();
    std::fs::write(&caller_object, &caller_ir.object).unwrap();
    for object_path in [&mutator_object, &caller_object] {
        let bytes = std::fs::read(object_path).unwrap();
        let object = object::read::File::parse(&*bytes).unwrap();
        assert_eq!(object.format(), object::BinaryFormat::Coff);
    }
}

#[test]
fn win64_c_memory_aggregate_widths_match_clang_and_copy_arguments() {
    jai_test_support::require_llvm_tools(&["clang"]);

    const C_TYPES: &str = r#"
struct string16 { void *data; long long count; };
struct triple24 { long long a; long long b; long long c; };
struct word8 { long long value; };
"#;
    let clang_definitions_ir = clang_windows_llvm_ir(&format!(
        "{C_TYPES}\n\
        long long win64_mutate_string(struct string16 value) {{ value.count = 0; return value.count; }}\n\
        long long win64_mutate_triple(struct triple24 value) {{ value.a = 0; return value.a; }}\n\
        long long win64_read_word(struct word8 value) {{ return value.value; }}\n"
    ));
    let clang_callers_ir = clang_windows_llvm_ir(&format!(
        "{C_TYPES}\n\
        extern long long win64_mutate_string(struct string16 value);\n\
        extern long long win64_mutate_triple(struct triple24 value);\n\
        extern long long win64_read_word(struct word8 value);\n\
        extern long long win64_variadic_triple(struct triple24 value, long long tag, ...);\n\
        typedef long long (*string16_proc)(struct string16);\n\
        typedef long long (*triple24_proc)(struct triple24);\n\
        long long win64_clang_caller(struct string16 source, struct triple24 wide, struct word8 small, string16_proc string_function, triple24_proc triple_function) {{\n\
            long long string_direct = win64_mutate_string(source);\n\
            long long string_indirect = string_function(source);\n\
            long long triple_direct = win64_mutate_triple(wide);\n\
            long long triple_indirect = triple_function(wide);\n\
            long long triple_variadic = win64_variadic_triple(wide, 5, 7);\n\
            long long word = win64_read_word(small);\n\
            return source.count + wide.a + small.value + string_direct + string_indirect + triple_direct + triple_indirect + triple_variadic + word;\n\
        }}\n"
    ));
    for (name, expected_parameter) in [
        ("win64_mutate_string", "(ptr "),
        ("win64_mutate_triple", "(ptr "),
        ("win64_read_word", "(i64 "),
    ] {
        let definition = clang_definitions_ir
            .lines()
            .find(|line| line.contains(&format!("define dso_local i64 @{name}(")))
            .unwrap_or_else(|| panic!("Clang definition for {name}:\n{clang_definitions_ir}"));
        assert!(definition.contains(expected_parameter), "{definition}");
        assert!(!definition.contains("byval("), "{definition}");
    }
    assert!(clang_callers_ir.contains("%struct.string16 = type { ptr, i64 }"));
    assert!(clang_callers_ir.contains("%struct.triple24 = type { i64, i64, i64 }"));
    assert!(clang_callers_ir.contains("%struct.word8 = type { i64 }"));
    assert!(clang_callers_ir.contains("declare dso_local i64 @win64_mutate_string(ptr "));
    assert!(clang_callers_ir.contains("declare dso_local i64 @win64_mutate_triple(ptr "));
    assert!(clang_callers_ir.contains("declare dso_local i64 @win64_read_word(i64)"));
    assert!(clang_callers_ir.contains("declare dso_local i64 @win64_variadic_triple(ptr "));
    assert_eq!(
        clang_callers_ir
            .lines()
            .filter(|line| {
                line.contains(" = call i64 @win64_mutate_string(ptr ")
                    || line.contains(" = call i64 @win64_mutate_triple(ptr ")
            })
            .count(),
        2,
        "Clang direct MEMORY calls:\n{clang_callers_ir}"
    );
    assert_eq!(
        clang_callers_ir
            .lines()
            .filter(|line| line.contains(" = call i64 %") && line.contains("(ptr "))
            .count(),
        2,
        "Clang indirect MEMORY calls:\n{clang_callers_ir}"
    );
    assert!(
        clang_callers_ir
            .lines()
            .any(|line| line.contains("call i64 (ptr, i64, ...) @win64_variadic_triple(ptr "))
    );
    assert!(
        clang_callers_ir
            .lines()
            .any(|line| line.contains(" = call i64 @win64_read_word(i64 "))
    );
    assert!(!clang_definitions_ir.contains("byval("));
    assert!(!clang_callers_ir.contains("byval("));

    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let mut aggregates = AggregateStore::new();
    let data_pointer_ty = types.intern(Type::Pointer {
        pointee: s32,
        typed: false,
    });
    let string_ty = record_type(&mut types, &mut aggregates, "String16", 16, &[
        ("data", data_pointer_ty),
        ("count", s64),
    ]);
    let triple_ty = record_type(&mut types, &mut aggregates, "Triple24", 24, &[
        ("a", s64),
        ("b", s64),
        ("c", s64),
    ]);
    let word_ty = record_type(&mut types, &mut aggregates, "Word8", 8, &[("value", s64)]);
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let eleven = constants.intern(ConstantValue::Integer(11.into()));
    let thirteen = constants.intern(ConstantValue::Integer(13.into()));
    let seventeen = constants.intern(ConstantValue::Integer(17.into()));
    let nineteen = constants.intern(ConstantValue::Integer(19.into()));
    let six = constants.intern(ConstantValue::Integer(6.into()));
    let five = constants.intern(ConstantValue::Integer(5.into()));
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let null = constants.intern(ConstantValue::Null);
    let string_source =
        record_constant(&mut constants, string_ty, &[("data", null), ("count", six)]);
    let string_empty = record_constant(&mut constants, string_ty, &[
        ("data", null),
        ("count", zero),
    ]);
    let triple_source = record_constant(&mut constants, triple_ty, &[
        ("a", thirteen),
        ("b", seventeen),
        ("c", nineteen),
    ]);
    let triple_empty = record_constant(&mut constants, triple_ty, &[
        ("a", zero),
        ("b", zero),
        ("c", zero),
    ]);
    let word_source = record_constant(&mut constants, word_ty, &[("value", eleven)]);
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);

    let string_signature_id = jai_jir::SignatureId(101);
    let string_mutator = mutating_callee(string_signature_id, string_ty, string_empty, s64, zero);
    let triple_signature_id = jai_jir::SignatureId(102);
    let triple_mutator = mutating_callee(triple_signature_id, triple_ty, triple_empty, s64, zero);

    let word_signature_id = jai_jir::SignatureId(103);
    let mut word_builder = FunctionBuilder::new(
        word_signature_id,
        signature(&[word_ty], &[s64], ExecutableCallingConvention::C),
    );
    let entry = word_builder.create_block();
    let parameter = word_builder
        .add_block_parameter(entry, word_ty, ValueClass::Runtime)
        .unwrap();
    let place = word_builder.add_stack_place(word_ty, 8);
    word_builder.append_alloc_stack(entry, place, None).unwrap();
    word_builder
        .append_store(entry, place, parameter, None)
        .unwrap();
    let member = word_builder
        .append_project_member(
            entry,
            place,
            jai_jir::MemberProjection::new("value", s64, 0),
            None,
        )
        .unwrap();
    let value = word_builder.append_load(entry, member, None).unwrap();
    word_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let word_reader = word_builder.finish().unwrap();
    let planner = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    for function in [&string_mutator, &triple_mutator] {
        let signature = function.signatures.get(&function.signature).unwrap();
        let body = crate::body::LlvmEmissionFunction::Standalone(
            environment
                .validate_function_for_capabilities(function, JirCapabilitySet::llvm())
                .unwrap(),
        );
        let plan = planner.abi_plan_for_function(&body).unwrap();
        assert!(
            matches!(
                plan.canonical().parameters()[0].transport(),
                jai_abi::ParameterTransport::Indirect(indirect)
                    if indirect.pointer()
                        == jai_abi::TypedAbiLocation::Register(
                            jai_abi::AbiPhysicalRegister::Win64Gpr(
                                jai_abi::Win64Gpr::new(0).unwrap()
                            )
                        )
            ),
            "Win64 MEMORY plan for {signature:?}: {plan:?}"
        );
    }
    let word_body = crate::body::LlvmEmissionFunction::Standalone(
        environment
            .validate_function_for_capabilities(&word_reader, JirCapabilitySet::llvm())
            .unwrap(),
    );
    let word_plan = planner.abi_plan_for_function(&word_body).unwrap();
    assert!(
        matches!(
            word_plan.canonical().parameters()[0].transport(),
            jai_abi::ParameterTransport::Direct(direct)
                if direct.pieces().len() == 1
                    && direct.pieces()[0].location()
                        == jai_abi::TypedAbiLocation::Register(
                            jai_abi::AbiPhysicalRegister::Win64Gpr(
                                jai_abi::Win64Gpr::new(0).unwrap()
                            )
                        )
        ),
        "Win64 eight-byte aggregate plan: {word_plan:?}"
    );

    let mut variadic_signature =
        signature(&[triple_ty, s64], &[s64], ExecutableCallingConvention::C);
    variadic_signature.variadic = true;
    let variadic_signature_id = jai_jir::SignatureId(104);
    let caller_id = jai_jir::SignatureId(100);
    let mut caller_builder = FunctionBuilder::new(
        caller_id,
        signature(&[], &[s64], ExecutableCallingConvention::Jai),
    );
    caller_builder.register_signature(
        string_signature_id,
        signature(&[string_ty], &[s64], ExecutableCallingConvention::C),
    );
    caller_builder.register_signature(
        triple_signature_id,
        signature(&[triple_ty], &[s64], ExecutableCallingConvention::C),
    );
    caller_builder.register_signature(
        word_signature_id,
        signature(&[word_ty], &[s64], ExecutableCallingConvention::C),
    );
    caller_builder.register_signature(variadic_signature_id, variadic_signature);
    let entry = caller_builder.create_block();

    let string_place = caller_builder.add_stack_place(string_ty, 8);
    caller_builder
        .append_alloc_stack(entry, string_place, None)
        .unwrap();
    let string_value = caller_builder
        .append_constant(entry, string_ty, string_source, None)
        .unwrap();
    caller_builder
        .append_store(entry, string_place, string_value, None)
        .unwrap();
    let string_argument = caller_builder
        .append_load(entry, string_place, None)
        .unwrap();

    let triple_place = caller_builder.add_stack_place(triple_ty, 8);
    caller_builder
        .append_alloc_stack(entry, triple_place, None)
        .unwrap();
    let triple_value = caller_builder
        .append_constant(entry, triple_ty, triple_source, None)
        .unwrap();
    caller_builder
        .append_store(entry, triple_place, triple_value, None)
        .unwrap();
    let triple_argument = caller_builder
        .append_load(entry, triple_place, None)
        .unwrap();

    let word_place = caller_builder.add_stack_place(word_ty, 8);
    caller_builder
        .append_alloc_stack(entry, word_place, None)
        .unwrap();
    let word_value = caller_builder
        .append_constant(entry, word_ty, word_source, None)
        .unwrap();
    caller_builder
        .append_store(entry, word_place, word_value, None)
        .unwrap();
    let word_argument = caller_builder.append_load(entry, word_place, None).unwrap();

    let direct_string = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "win64_mutate_string".into(),
                signature: string_signature_id,
            },
            vec![string_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let pointer_ty = types.intern(Type::Pointer {
        pointee: s64,
        typed: false,
    });
    let string_function = caller_builder
        .append_function_ref(
            entry,
            pointer_ty,
            "win64_mutate_string",
            string_signature_id,
            None,
            None,
        )
        .unwrap();
    let indirect_string = caller_builder
        .append_call(
            entry,
            Callee::Indirect {
                value: string_function,
                signature: string_signature_id,
            },
            vec![string_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let direct_triple = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "win64_mutate_triple".into(),
                signature: triple_signature_id,
            },
            vec![triple_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let triple_function = caller_builder
        .append_function_ref(
            entry,
            pointer_ty,
            "win64_mutate_triple",
            triple_signature_id,
            None,
            None,
        )
        .unwrap();
    let indirect_triple = caller_builder
        .append_call(
            entry,
            Callee::Indirect {
                value: triple_function,
                signature: triple_signature_id,
            },
            vec![triple_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let variadic_tag = caller_builder
        .append_constant(entry, s64, five, None)
        .unwrap();
    let variadic_extra = caller_builder
        .append_constant(entry, s32, seven, None)
        .unwrap();
    let variadic_triple = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "win64_variadic_triple".into(),
                signature: variadic_signature_id,
            },
            vec![triple_argument, variadic_tag, variadic_extra],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let word_result = caller_builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "win64_read_word".into(),
                signature: word_signature_id,
            },
            vec![word_argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];

    let string_count = caller_builder
        .append_project_member(
            entry,
            string_place,
            jai_jir::MemberProjection::new("count", s64, 8),
            None,
        )
        .unwrap();
    let string_count = caller_builder
        .append_load(entry, string_count, None)
        .unwrap();
    let triple_a = caller_builder
        .append_project_member(
            entry,
            triple_place,
            jai_jir::MemberProjection::new("a", s64, 0),
            None,
        )
        .unwrap();
    let triple_a = caller_builder.append_load(entry, triple_a, None).unwrap();
    let word_member = caller_builder
        .append_project_member(
            entry,
            word_place,
            jai_jir::MemberProjection::new("value", s64, 0),
            None,
        )
        .unwrap();
    let word_source_value = caller_builder
        .append_load(entry, word_member, None)
        .unwrap();
    let result = [
        direct_string,
        indirect_string,
        direct_triple,
        indirect_triple,
        variadic_triple,
        word_result,
        string_count,
        triple_a,
        word_source_value,
    ]
    .into_iter()
    .reduce(|left, right| {
        caller_builder
            .append_binary(
                entry,
                s64,
                left,
                right,
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap()
    })
    .unwrap();
    caller_builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();

    let definition_ir =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .object_fixture(
                &[
                    ("win64_mutate_string", &string_mutator),
                    ("win64_mutate_triple", &triple_mutator),
                    ("win64_read_word", &word_reader),
                ],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
    let caller_ir =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .object_fixture(
                &[("win64_memory_caller", &caller)],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
    let string_definition = llvm_definition(&definition_ir, "win64_mutate_string");
    let triple_definition = llvm_definition(&definition_ir, "win64_mutate_triple");
    assert!(
        string_definition.contains("define i64 @win64_mutate_string(ptr %0)")
            && triple_definition.contains("define i64 @win64_mutate_triple(ptr %0)"),
        "Win64 MEMORY definitions use plain pointers:\n{definition_ir}"
    );
    for (definition, ty) in [
        (string_definition, "{ ptr, i64 }"),
        (triple_definition, "{ i64, i64, i64 }"),
    ] {
        assert!(
            !definition.contains(&format!("load {ty}, ptr %0, align 16")),
            "Clang can pass an 8-byte-aligned copy: {definition}"
        );
        assert!(
            definition
                .lines()
                .any(|line| line.contains(&format!("store {ty} zeroinitializer, ptr %0")))
                && !definition.contains(&format!("alloca {ty}")),
            "callee must mutate its private incoming copy: {definition}"
        );
    }
    assert!(
        definition_ir.contains("define i64 @win64_read_word(i64 %0)"),
        "Win64 eight-byte aggregate remains register-passed:\n{definition_ir}"
    );
    assert!(
        caller_ir.contains("declare i64 @win64_mutate_string(ptr)")
            && caller_ir.contains("declare i64 @win64_mutate_triple(ptr)")
            && caller_ir.contains("declare i64 @win64_variadic_triple(ptr, i64, ...)")
            && caller_ir.contains("declare i64 @win64_read_word(i64)"),
        "Win64 declarations disagree with the planned parameter shapes:\n{caller_ir}"
    );
    assert_private_call_slots(&caller_ir, "win64_mutate_string", 2);
    assert_private_call_slots(&caller_ir, "win64_mutate_triple", 2);
    assert_private_call_slots(&caller_ir, "win64_variadic_triple", 1);
    assert!(
        caller_ir.contains("call i64 @win64_read_word(i64 ")
            && !caller_ir.contains("byval(")
            && !definition_ir.contains("byval("),
        "{caller_ir}"
    );
    let after = caller_ir
        .split_once("call i64 @win64_read_word(")
        .unwrap()
        .1;
    assert!(
        after.contains("getelementptr inbounds i8, ptr %1, i64 8")
            && after.contains("load i64, ptr %2,"),
        "caller rereads its original string and triple: {after}"
    );
    let root = jai_test_support::TestRoot::new("win64-memory-c-abi");
    let definition_object = root.join("definitions.obj");
    let caller_object = root.join("caller.obj");
    std::fs::write(&definition_object, &definition_ir.object).unwrap();
    std::fs::write(&caller_object, &caller_ir.object).unwrap();
    for object_path in [&definition_object, &caller_object] {
        let bytes = std::fs::read(object_path).unwrap();
        let object = object::read::File::parse(&*bytes).unwrap();
        assert_eq!(object.format(), object::BinaryFormat::Coff);
    }
}

fn assert_private_call_slots(ir: &str, callee: &str, count: usize) {
    let mut args = BTreeSet::new();
    for (i, line) in ir
        .lines()
        .enumerate()
        .filter(|(_, l)| l.contains(" = call ") && l.contains(&format!("@{callee}(")))
    {
        let slot = line
            .split_once(&format!("@{callee}(ptr "))
            .unwrap()
            .1
            .split([',', ')'])
            .next()
            .unwrap();
        assert!(
            args.insert(slot)
                && ir
                    .lines()
                    .take(i)
                    .any(|l| l.contains(&format!("{slot} = alloca ")))
                && ir
                    .lines()
                    .take(i)
                    .any(|l| l.trim_start().starts_with("store ")
                        && l.contains(&format!(", ptr {slot},"))),
            "missing distinct initialized caller copy: {line}\n{ir}"
        );
    }
    assert_eq!(args.len(), count, "{ir}");
}

#[test]
fn win64_c_i128_round_trip_uses_a_private_copy_and_vector_result() {
    let mut types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);
    let wide = types.intern(Type::Primitive(PrimitiveType::U128));
    let signature = signature(&[wide], &[wide], ExecutableCallingConvention::C);
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), signature.clone());
    let callee = jai_jir::SignatureId(2);
    builder.register_signature(callee, signature);
    let entry = builder.create_block();
    let input = builder
        .add_block_parameter(entry, wide, ValueClass::Runtime)
        .unwrap();
    let from_c = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "transform".into(),
                signature: callee,
            },
            vec![input],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let sum = builder
        .append_binary(
            entry,
            wide,
            input,
            from_c,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    let bridge = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .object_fixture(&[("bridge", &bridge)], &LlvmCodegenOptions::default())
        .unwrap();
    for expected in [
        "define <2 x i64> @bridge(ptr ",
        "call <2 x i64> @transform(ptr ",
        "bitcast <2 x i64>",
        "bitcast i128",
        "alloca i128, align 16",
    ] {
        assert!(ir.contains(expected), "missing {expected}: {ir}");
    }
    assert_private_call_slots(&ir, "transform", 1);

    // Exercise both directions with a separately compiled native C caller and
    // callee. The low half overflows into the high half during the bridge add.
    #[cfg(all(target_os = "windows", target_arch = "x86_64", target_env = "msvc"))]
    {
        let root = jai_test_support::TestRoot::new("win64-i128-roundtrip");
        let source = root.join("control.c");
        let object = root.join("bridge.obj");
        let executable = root.join("control.exe");
        std::fs::write(
            &source,
            r#"
typedef unsigned __int128 U;
extern U bridge(U);
U transform(U x) { return x + ((U)3 << 64); }
int main(void) {
    U x = ((U)7 << 64) | 0xffffffffffffffffULL;
    return bridge(x) != (((U)18 << 64) | 0xfffffffffffffffeULL);
}
"#,
        )
        .unwrap();
        std::fs::write(&object, &ir.object).unwrap();
        let link = Command::new(jai_test_support::require_llvm_tool("clang"))
            .arg(&source)
            .arg(&object)
            .arg("-o")
            .arg(&executable)
            .output()
            .unwrap();
        assert!(link.status.success(), "{link:?}");
        assert!(Command::new(executable).status().unwrap().success());
    }
}
