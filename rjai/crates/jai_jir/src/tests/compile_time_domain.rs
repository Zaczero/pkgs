//! Runtime/compile-time domain split: compile-time operations, suspend, and host effects.

use super::*;

#[test]
fn verifier_rejects_result_and_void_compile_time_ops_in_runtime_jir() {
    let mut builder = FunctionBuilder::new(SignatureId(13), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(true);
    let entry = builder.create_block();
    let message = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(1), None)
        .unwrap();
    let location = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(2), None)
        .unwrap();
    let mode = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    let _unused_result = builder
        .append_compile_time_value(
            entry,
            TypeId(1),
            CompileTimeOp::CompilerCurrentWorkspace,
            None,
        )
        .unwrap();
    builder
        .append_compile_time(
            entry,
            CompileTimeOp::CompilerReport {
                message,
                location,
                mode,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let errors = builder.finish().unwrap_err();
    assert!(
        errors.iter().any(|error| error
            .to_string()
            .contains("runtime function contains a compile-time-only operation")),
        "missing runtime domain rejection: {errors:?}"
    );
}

#[test]
fn runtime_domain_check_catches_void_compile_time_operation_mutation() {
    let mut builder = FunctionBuilder::new(SignatureId(15), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let message = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(1), None)
        .unwrap();
    let location = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(2), None)
        .unwrap();
    let mode = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    builder
        .append_compile_time(
            entry,
            CompileTimeOp::CompilerReport {
                message,
                location,
                mode,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();

    function.flags.runtime = true;
    assert!(
        function.verify().is_err(),
        "a no-result compile-time operation must not enter runtime JIR"
    );
    let report = function
        .instructions
        .iter_mut()
        .find(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::CompileTime(CompileTimeOp::CompilerReport { .. })
            )
        })
        .unwrap();
    report.kind = InstructionKind::DebugValue { value: message };
    assert!(
        function.verify().is_ok(),
        "the mutation removes the compile-time domain representation"
    );
}

#[test]
fn compile_time_builder_uses_explicit_domain_for_workspace_codetree_and_build_operations() {
    let mut builder = FunctionBuilder::new(SignatureId(16), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(1), None)
        .unwrap();
    let workspace = builder
        .append_compile_time_value(
            entry,
            TypeId(1),
            CompileTimeOp::CompilerCreateWorkspace { name },
            None,
        )
        .unwrap();
    builder
        .append_compile_time(
            entry,
            CompileTimeOp::CompilerDestroyWorkspace { workspace },
            None,
        )
        .unwrap();
    let root = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(2), None)
        .unwrap();
    let mode = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(3), None)
        .unwrap();
    builder
        .append_compile_time_value(
            entry,
            TypeId(1),
            CompileTimeOp::CompilerGetCode { root, scope: mode },
            None,
        )
        .unwrap();
    builder
        .append_compile_time(
            entry,
            CompileTimeOp::CompilerReport {
                message: name,
                location: root,
                mode,
            },
            None,
        )
        .unwrap();
    builder
        .append_compile_time(
            entry,
            CompileTimeOp::CompilerAddBuildString {
                target: root,
                source: name,
                workspace,
                origin: Some(Box::new(jai_base::SourceOrigin {
                    parent: jai_base::SourceOriginParent::Local(jai_base::FileId(0)),
                    call_site: jai_base::TextRange::new(0, 0),
                    definition_site: None,
                    label: "add_build_string".into(),
                })),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();

    assert!(function.instructions.iter().any(|instruction| matches!(
        instruction.kind,
        InstructionKind::CompileTime(CompileTimeOp::CompilerCreateWorkspace { .. })
    )));
    assert!(function.instructions.iter().any(|instruction| matches!(
        instruction.kind,
        InstructionKind::CompileTime(CompileTimeOp::CompilerGetCode { .. })
    )));
    assert!(function.instructions.iter().any(|instruction| matches!(
        instruction.kind,
        InstructionKind::CompileTime(CompileTimeOp::CompilerReport { .. })
            | InstructionKind::CompileTime(CompileTimeOp::CompilerAddBuildString { .. })
    )));
}

#[test]
fn rejects_runtime_suspend_and_unmapped_traps() {
    let mut builder = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let resume = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "type".into(),
                resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let errors = builder.finish().unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("suspend"))
    );
    assert!(
        !errors
            .iter()
            .any(|error| error.to_string().contains("no terminator"))
    );
}

#[test]
fn compile_time_host_effect_has_an_explicit_resume_edge() {
    let mut builder = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(crate::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: b"effect".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    assert!(builder.finish().is_ok());
}

#[test]
fn result_bearing_host_effect_uses_the_final_resume_parameter() {
    let ty = TypeId(1);
    let mut builder = FunctionBuilder::new(SignatureId(2), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    let result = builder
        .add_block_parameter(resume, ty, ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(crate::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: b"result".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: Some(result),
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    assert!(builder.finish().is_ok());
}

#[test]
fn compiler_modify_procedure_tracks_both_operands_and_has_no_result() {
    let mut builder = FunctionBuilder::new(SignatureId(17), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let workspace = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(1), None)
        .unwrap();
    let body = builder
        .append_constant(entry, TypeId(2), ConstId::Interned(2), None)
        .unwrap();
    let op = CompileTimeOp::CompilerModifyProcedure { workspace, body };
    assert_eq!(op.result_count(), 0);
    builder.append_compile_time(entry, op, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let modify = function.instructions.last().unwrap();
    assert!(modify.results.is_empty());
    let mut seen = Vec::new();
    crate::operands::instruction_operands(&modify.kind, |value| seen.push(value));
    assert_eq!(seen, [workspace, body]);
}
