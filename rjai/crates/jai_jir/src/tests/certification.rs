//! Capability admission of single functions and of whole signature call graphs.

use super::*;

#[test]
fn certification_binds_stage_and_operation_capabilities() {
    let mut builder = FunctionBuilder::new(SignatureId(8126), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder.append_raw_bytes(entry, vec![0x90], None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let runtime = builder.finish().unwrap();
    let types = TypeInterner::new();
    let aggregates = AggregateStore::new();
    let constants = ConstantInterner::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let errors = environment
        .validate_function_for_capabilities(&runtime, JirCapabilitySet::llvm())
        .unwrap_err();
    assert!(errors.iter().any(
        |error| matches!(error.kind, VerifyErrorKind::CapabilityMissing {
            capability: JirCapability::RawBytes,
            ..
        })
    ));
    assert!(
        environment
            .validate_function_for_capabilities(
                &runtime,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .is_ok()
    );

    let output_type = TypeId(1);
    let output_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![output_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut output_builder = FunctionBuilder::new(SignatureId(8125), output_signature);
    let output_entry = output_builder.create_block();
    let output_resume = output_builder.create_block();
    let output_value = output_builder
        .add_block_parameter(output_resume, output_type, ValueClass::Runtime)
        .unwrap();
    output_builder
        .set_terminator(
            output_entry,
            Terminator::HostEffect(Box::new(crate::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: Vec::new(),
                    error: false,
                },
                arguments: Vec::new(),
                result: Some(output_value),
                additional_results: Vec::new(),
                resume: output_resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    output_builder
        .set_terminator(
            output_resume,
            Terminator::Return {
                values: vec![output_value],
            },
            None,
        )
        .unwrap();
    let output = output_builder.finish().unwrap();
    let errors = environment
        .validate_function_for_capabilities(&output, JirCapabilitySet::empty())
        .unwrap_err();
    assert!(errors.iter().any(
        |error| matches!(error.kind, VerifyErrorKind::CapabilityMissing {
            capability: JirCapability::NativeOutput,
            ..
        })
    ));
    assert!(
        environment
            .validate_function_for_capabilities(
                &output,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .is_ok()
    );
    let mut suspended = runtime.clone();
    suspended.flags.runtime = false;
    suspended.blocks[0].terminator = Some(Terminator::Suspend {
        dependency: "test".into(),
        resume: BlockId(1),
        resume_arguments: Vec::new(),
    });
    suspended.blocks.push(Block {
        id: BlockId(1),
        parameters: Vec::new(),
        instructions: Vec::new(),
        terminator: Some(Terminator::Return { values: Vec::new() }),
        metadata: None,
    });
    let errors = environment
        .validate_function_for_capabilities(
            &suspended,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .unwrap_err();
    assert!(errors.iter().any(
        |error| matches!(error.kind, VerifyErrorKind::CapabilityMissing {
            capability: JirCapability::Suspend,
            ..
        })
    ));

    let mut builder = FunctionBuilder::new(SignatureId(8127), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let compile_time = builder.finish().unwrap();
    let errors = environment
        .validate_function_for_capabilities(&compile_time, JirCapabilitySet::llvm())
        .unwrap_err();
    assert!(errors.iter().any(
        |error| matches!(error.kind, VerifyErrorKind::CapabilityMissing {
            capability: JirCapability::CompileTime,
            ..
        })
    ));
    assert!(
        environment
            .validate_function_for_capabilities(&compile_time, JirCapabilitySet::compile_time_vm())
            .is_ok()
    );
}

#[test]
fn compile_time_vm_certifies_inline_assembly_but_keeps_capability_rejection() {
    let mut builder = FunctionBuilder::new(SignatureId(8128), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    builder
        .append_inline_asm(
            entry,
            InlineAsmRegion {
                body_range: TextRange::new(0, 4),
                feature_range: None,
                body: " nop".into(),
                bindings: Vec::new(),
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: TextRange::new(0, 4),
                    mnemonic: Some(TextRange::new(1, 4)),
                    width: None,
                    operands: Vec::new(),
                    plan: Some(inline_asm_test_plan("nop", &[], &[])),
                }],
            },
            Vec::new(),
            Vec::new(),
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.effects.contains(Effect::InlineAsm));

    let types = TypeInterner::new();
    let aggregates = AggregateStore::new();
    let constants = ConstantInterner::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    assert!(
        environment
            .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
            .is_ok()
    );

    let errors = environment
        .validate_function_for_capabilities(&function, JirCapabilitySet::runtime_vm())
        .unwrap_err();
    let inline_assembly_error = errors
        .iter()
        .find(|error| {
            matches!(error.kind, VerifyErrorKind::CapabilityMissing {
                location: VerifyLocation::Function,
                capability: JirCapability::InlineAsm,
                ..
            })
        })
        .expect("runtime VM must reject inline assembly");
    assert_eq!(
        inline_assembly_error.to_string(),
        "inline assembly at function is not permitted by the selected capability set"
    );
}

#[test]
fn call_graph_certification_uses_transitive_effects_and_preserves_missing_targets() {
    let mut child_builder = FunctionBuilder::new(SignatureId(9009), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let child_entry = child_builder.create_block();
    child_builder
        .append_raw_bytes(child_entry, vec![0x90], None)
        .unwrap();
    child_builder
        .set_terminator(child_entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let child = child_builder.finish().unwrap();
    let caller = call_graph_function(SignatureId(9010), &[child.signature]);
    let functions = BTreeMap::from([
        (caller.signature, caller.clone()),
        (child.signature, child.clone()),
    ]);
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);

    assert!(
        environment
            .validate_function_for_capabilities(&caller, JirCapabilitySet::llvm())
            .is_ok(),
        "local admission must not claim the callee's transitive effects"
    );
    let errors = environment
        .validate_signature_call_graph(&functions, JirCapabilitySet::llvm())
        .unwrap_err();
    assert!(
        errors.iter().any(|error| {
            error.function == Some(caller.signature)
                && matches!(&error.kind, VerifyErrorKind::CapabilityMissing {
                    capability: JirCapability::RawBytes,
                    ..
                })
        }),
        "the caller must inherit the child's raw-bytes obligation: {errors:?}"
    );
    assert!(
        errors.iter().any(|error| {
            error.function == Some(child.signature)
                && matches!(&error.kind, VerifyErrorKind::CapabilityMissing {
                    capability: JirCapability::RawBytes,
                    ..
                })
        }),
        "the child must retain its own raw-bytes obligation: {errors:?}"
    );

    let missing = call_graph_function(SignatureId(9011), &[SignatureId(9012)]);
    let missing_functions = BTreeMap::from([(missing.signature, missing)]);
    let validated_functions = environment
        .validate_signature_call_graph(&missing_functions, JirCapabilitySet::llvm())
        .expect("unresolved direct calls remain a linker/provider obligation");
    assert_eq!(
        validated_functions.keys().copied().collect::<Vec<_>>(),
        vec![SignatureId(9011)]
    );
    assert!(std::ptr::eq(
        validated_functions[&SignatureId(9011)].function(),
        &missing_functions[&SignatureId(9011)]
    ));
}

#[test]
fn call_graph_certification_aggregates_member_errors_by_signature() {
    let mut first = call_graph_function(SignatureId(9013), &[]);
    first.blocks[0].terminator = None;
    let mut second = call_graph_function(SignatureId(9014), &[]);
    second.blocks[0].terminator = None;
    let functions = BTreeMap::from([(first.signature, first), (second.signature, second)]);
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let errors = environment
        .validate_signature_call_graph(
            &functions,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .unwrap_err();
    for signature in [SignatureId(9013), SignatureId(9014)] {
        assert!(
            errors.iter().any(|error| {
                error.function == Some(signature)
                    && matches!(&error.kind, VerifyErrorKind::BlockMissingTerminator { .. })
            }),
            "member {signature:?} error was not retained: {errors:?}"
        );
    }
}

#[test]
fn call_graph_certification_rejects_a_key_signature_mismatch() {
    let function_signature = SignatureId(9015);
    let map_key = SignatureId(9016);
    let function = call_graph_function(function_signature, &[]);
    let functions = BTreeMap::from([(map_key, function)]);
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);

    let errors = environment
        .validate_signature_call_graph(
            &functions,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .expect_err("a mismatched graph key must not produce a validated body");
    assert_eq!(errors.len(), 1);
    let error = &errors[0];
    assert_eq!(error.function, Some(function_signature));
    assert!(matches!(
        &error.kind,
        VerifyErrorKind::CallGraphKeyMismatch { key, function }
            if *key == map_key && *function == function_signature
    ));
    assert_eq!(
        error.identity(),
        jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::JirVerifyCallGraphKeyMismatch
        )
    );
    assert_eq!(
        error.to_string(),
        "call-graph map key 9016 does not match function signature 9015"
    );
}
