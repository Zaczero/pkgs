use super::*;

/// String equality Compare must not emit `icmp eq { i64, ptr }`.
#[test]
fn string_equality_compare_uses_memcmp_not_icmp_on_aggregate() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let hello = constants.intern(ConstantValue::String(b"hello".to_vec()));
    let world = constants.intern(ConstantValue::String(b"world".to_vec()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![bool_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9300), signature);
    builder.register_signature(jai_jir::SignatureId(9302), ExecutableSignature {
        parameters: vec![
            pointer_ty,
            pointer_ty,
            types.intern(Type::Primitive(PrimitiveType::S64)),
        ],
        returns: vec![s32_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder
        .append_function_ref(
            entry,
            pointer_ty,
            "memcmp",
            jai_jir::SignatureId(9302),
            None,
            None,
        )
        .unwrap();
    let left = builder
        .append_constant(entry, string_ty, hello, None)
        .unwrap();
    let right = builder
        .append_constant(entry, string_ty, world, None)
        .unwrap();
    let cmp = builder
        .append_compare(entry, bool_ty, left, right, jai_jir::CompareOp::Equal, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![cmp] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_bulk_memory(true);
    let functions = [("string_eq", &function)];
    let ir = emitter.emit_module(&functions).unwrap();
    assert!(ir.contains("@memcmp"), "expected memcmp path, IR:\n{ir}");
    assert!(
        !ir.contains("icmp eq { i64, ptr }"),
        "scalar icmp on string aggregate, IR:\n{ir}"
    );
    assert_eq!(
        ir.matches("declare i32 @memcmp(").count(),
        1,
        "the JIR foreign endpoint should have one external declaration:\n{ir}"
    );
    assert!(
        ir.lines()
            .any(|line| line.starts_with("declare i32 @memcmp(")
                && ir_attributes(&ir, line).contains("nobuiltin")),
        "the JIR foreign endpoint must retain its opaque declaration attribute:\n{ir}"
    );
    assert!(
        ir.contains("define internal i32 @__jai_internal_memcmp("),
        "compiler comparisons need an owned bytewise helper when a JIR memcmp endpoint exists:\n{ir}"
    );
    assert!(
        ir.contains("call i32 @__jai_internal_memcmp("),
        "compiler string equality reused the JIR foreign memcmp endpoint:\n{ir}"
    );
}

/// Fixed-array equality must compare elements semantically rather than
/// depending on their storage bytes.
#[test]
fn fixed_array_equality_is_recursive_not_bytewise() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let array_ty = types.intern(Type::FixedArray {
        element: s32,
        length: 2,
    });
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let two = constants.intern(ConstantValue::Integer(2.into()));
    let left = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: vec![(None, one), (None, two)],
    });
    let right = constants.intern(ConstantValue::Aggregate {
        ty: array_ty,
        fields: vec![(None, one), (None, two)],
    });
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9301), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![bool_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let left = builder
        .append_constant(entry, array_ty, left, None)
        .unwrap();
    let right = builder
        .append_constant(entry, array_ty, right, None)
        .unwrap();
    let cmp = builder
        .append_compare(entry, bool_ty, left, right, jai_jir::CompareOp::Equal, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![cmp] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("fixed_array_eq", &function)])
    .unwrap();
    assert!(
        ir.contains("icmp eq i32"),
        "expected recursive element equality, IR:\n{ir}"
    );
    assert!(
        !ir.contains("@memcmp"),
        "fixed-array equality must not use raw bytes, IR:\n{ir}"
    );
}
