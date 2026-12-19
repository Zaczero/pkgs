use super::*;

fn scalar_c_tail(types: &TypeInterner, promoted: bool) -> Function {
    let ty = |primitive| types.find(&Type::Primitive(primitive)).unwrap();
    let bool_ty = ty(PrimitiveType::Bool);
    let s32 = ty(PrimitiveType::S32);
    let f64_ty = ty(PrimitiveType::F64);
    let sources = [
        PrimitiveType::Bool,
        PrimitiveType::Bool,
        PrimitiveType::U8,
        PrimitiveType::S8,
        PrimitiveType::U16,
        PrimitiveType::S16,
        PrimitiveType::F32,
        PrimitiveType::F64,
    ]
    .map(ty);
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(9664), ExecutableSignature {
        parameters: sources.to_vec(),
        returns: vec![s32],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.register_signature(jai_jir::SignatureId(9665), ExecutableSignature {
        parameters: vec![bool_ty],
        returns: vec![s32],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let mut arguments = sources
        .into_iter()
        .map(|source| {
            builder
                .add_block_parameter(entry, source, jai_jir::ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    if promoted {
        for (argument, destination) in arguments[1..7]
            .iter_mut()
            .zip([s32, s32, s32, s32, s32, f64_ty])
        {
            *argument = builder
                .append_cast(entry, destination, *argument, CastKind::Numeric, None)
                .unwrap();
        }
    }
    let result = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "unopened_promotion_probe".into(),
                signature: jai_jir::SignatureId(9665),
            },
            arguments,
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: result }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn c_variadic_numeric_casts_emit_once_without_aggregate_metadata() {
    let aggregates = AggregateStore::new();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let function = scalar_c_tail(&types, true);
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("promotion_caller", &function)])
        .unwrap();
    assert!(
        ir.lines()
            .any(|line| line.contains(" = zext i1 %") && line.ends_with(" to i32")),
        "{ir}"
    );
    for operation in [
        "zext i8 %2 to i32",
        "sext i8 %3 to i32",
        "zext i16 %4 to i32",
        "sext i16 %5 to i32",
        "fpext float %6 to double",
    ] {
        assert!(ir.contains(operation), "missing {operation}:\n{ir}");
    }
    assert!(
        ir.contains("call i32 (i1, ...) @unopened_promotion_probe(i1 zeroext "),
        "{ir}"
    );
    assert!(!ir.contains("c_vararg_"), "{ir}");
    // Only the three default promotions. The fixed bool carries zeroext.
    assert_eq!(ir.matches(" = zext ").count(), 3, "{ir}");
    assert_eq!(ir.matches(" = sext ").count(), 2, "{ir}");
    assert_eq!(ir.matches(" = fpext ").count(), 1, "{ir}");
}

#[test]
fn c_variadic_backend_rejects_unpromoted_scalar_jir() {
    let aggregates = AggregateStore::new();
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let function = scalar_c_tail(&types, false);
    let error = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("promotion_caller", &function)])
        .unwrap_err();
    let bool_ty = types.find(&Type::Primitive(PrimitiveType::Bool)).unwrap();
    let s32 = types.find(&Type::Primitive(PrimitiveType::S32)).unwrap();
    assert_eq!(
        error,
        CodegenError::InvalidFunction(format!(
            "C variadic argument 1 is not promoted: {bool_ty:?} requires {s32:?}"
        ))
    );
}
