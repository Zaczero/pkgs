//! Local effect derivation, call-graph effect closure, and self-contained execution admission.

use super::*;

#[test]
fn packed_effects_iterate_in_enum_order_regardless_of_insertion_order() {
    use Effect::*;
    let ordered = [
        ReadMemory,
        WriteMemory,
        Allocate,
        ForeignCall,
        CompileTimeMutation,
        ResourceManagement,
        Suspend,
        Output,
        DebugBreak,
        IndirectCall,
        UnresolvedCall,
        InlineAsm,
        RawBytes,
    ];
    let set: EffectSet = ordered.into_iter().rev().chain(ordered).collect();
    assert_eq!(size_of::<EffectSet>(), size_of::<u16>());
    assert!(set.iter().eq(ordered));
}

#[test]
fn derives_local_and_recursive_effects_without_an_effect_handoff() {
    let mut memory_builder = FunctionBuilder::new(SignatureId(8130), ExecutableSignature {
        parameters: vec![TypeId(1)],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let memory_entry = memory_builder.create_block();
    let memory_value = memory_builder
        .add_block_parameter(memory_entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let memory_place = memory_builder.add_stack_place(TypeId(1), 1);
    memory_builder
        .append_alloc_stack(memory_entry, memory_place, None)
        .unwrap();
    memory_builder
        .append_store(memory_entry, memory_place, memory_value, None)
        .unwrap();
    memory_builder
        .append_load(memory_entry, memory_place, None)
        .unwrap();
    memory_builder
        .set_terminator(
            memory_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let memory = memory_builder.finish().unwrap();
    assert!(memory.effects.contains(Effect::ReadMemory));
    assert!(memory.effects.contains(Effect::WriteMemory));
    assert!(memory.effects.contains(Effect::Allocate));

    let mut builder = FunctionBuilder::new(SignatureId(8131), ExecutableSignature {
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
                    bytes: Vec::new(),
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
    let output = builder.finish().unwrap();
    assert!(output.effects.contains(Effect::Output));
    assert!(output.derived_effects().contains(Effect::Output));

    let mut caller_builder = FunctionBuilder::new(SignatureId(8132), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    caller_builder.set_runtime(false);
    caller_builder.register_signature(
        output.signature,
        output.signatures[&output.signature].clone(),
    );
    let caller_entry = caller_builder.create_block();
    caller_builder
        .append_call(
            caller_entry,
            Callee::Direct {
                symbol: "output".into(),
                signature: output.signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller_builder
        .set_terminator(
            caller_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    let mut functions = BTreeMap::new();
    functions.insert(output.signature, output.clone());
    functions.insert(caller.signature, caller.clone());
    let summaries = EffectSummary::for_signature_call_graph(&functions);
    assert!(summaries[&caller.signature].contains(Effect::Output));

    let cycle_signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    };
    let mut cycle_a_builder = FunctionBuilder::new(SignatureId(8133), cycle_signature.clone());
    cycle_a_builder.set_runtime(false);
    cycle_a_builder.register_signature(SignatureId(8134), cycle_signature.clone());
    let cycle_a_entry = cycle_a_builder.create_block();
    cycle_a_builder
        .append_call(
            cycle_a_entry,
            Callee::Direct {
                symbol: "cycle_b".into(),
                signature: SignatureId(8134),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    cycle_a_builder
        .set_terminator(
            cycle_a_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let cycle_a = cycle_a_builder.finish().unwrap();

    let mut cycle_b_builder = FunctionBuilder::new(SignatureId(8134), cycle_signature);
    cycle_b_builder.set_runtime(false);
    cycle_b_builder.register_signature(
        cycle_a.signature,
        cycle_a.signatures[&cycle_a.signature].clone(),
    );
    let cycle_b_entry = cycle_b_builder.create_block();
    let cycle_b_resume = cycle_b_builder.create_block();
    cycle_b_builder
        .set_terminator(
            cycle_b_entry,
            Terminator::HostEffect(Box::new(crate::HostEffect {
                request: HostEffectRequest::Output {
                    bytes: Vec::new(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: cycle_b_resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    cycle_b_builder
        .append_call(
            cycle_b_resume,
            Callee::Direct {
                symbol: "cycle_a".into(),
                signature: cycle_a.signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    cycle_b_builder
        .set_terminator(
            cycle_b_resume,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let cycle_b = cycle_b_builder.finish().unwrap();
    let mut cycle_functions = functions;
    cycle_functions.insert(cycle_a.signature, cycle_a);
    cycle_functions.insert(cycle_b.signature, cycle_b);
    let summaries = EffectSummary::for_signature_call_graph(&cycle_functions);
    assert!(summaries[&SignatureId(8133)].contains(Effect::Output));
}

#[test]
fn debug_break_is_source_backed_and_not_self_contained() {
    let mut builder = FunctionBuilder::new(SignatureId(8140), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let source = SourceSpan {
        file: jai_base::FileId(8140),
        range: jai_base::TextRange::new(4, 17),
    };
    let context = jai_test_support::source_context(
        &jai_test_support::standalone_owner(source.file),
        "debug_break.jai",
        b"    debug_break();",
    );
    builder
        .append_debug_break(entry, DebugSourcePosition::buffer(source, context).unwrap())
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.effects.contains(Effect::DebugBreak));
    assert!(
        function
            .self_contained_execution_rejection()
            .is_some_and(|reason| reason.contains("debug-break")),
        "a debugger effect cannot enter the pure executable comparison lane"
    );

    let mut missing_source = function;
    missing_source.instruction_metadata_mut(InstId(0)).source = None;
    missing_source.source_map.clear();
    assert!(
        missing_source.verify().is_err(),
        "verification must reject a debugger break without its source span"
    );
}

#[test]
fn runtime_sites_retain_admitted_bytes_when_debug_rows_are_disabled() {
    let owner = jai_test_support::standalone_owner(jai_base::FileId(8141));
    let context = jai_test_support::source_context(&owner, "/project/runtime.jai", b"trap();\n");
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let span = SourceSpan {
        file: owner.file,
        range: jai_base::TextRange::new(0, 6),
    };
    let mut builder = FunctionBuilder::new(SignatureId(8141), signature);
    builder.set_debug(false);
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: CheckKind::Assert,
            },
            Some(DebugSourcePosition::buffer(span, std::sync::Arc::clone(&context)).unwrap()),
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert!(function.source_map.is_empty());
    assert!(
        function.blocks[0]
            .terminator_metadata()
            .debug_location
            .is_none()
    );
    let site = function.blocks[0]
        .terminator_metadata()
        .runtime_source
        .as_ref()
        .unwrap();
    assert_eq!(site.filename(), "/project/runtime.jai");
    assert_eq!(site.anchor().span, jai_base::TextRange::new(0, 6));
    assert_eq!(site.span().source().source.source.as_ref(), b"trap();\n");
}

#[test]
fn call_graph_preserves_a_missing_direct_call_obligation() {
    let function = call_graph_function(SignatureId(9000), &[SignatureId(9001)]);
    let mut functions = BTreeMap::new();
    functions.insert(function.signature, function);
    let summaries = EffectSummary::for_signature_call_graph(&functions);
    assert!(summaries[&SignatureId(9000)].contains(Effect::UnresolvedCall));
}

#[test]
fn call_graph_propagates_a_missing_direct_call_obligation_transitively() {
    let caller = call_graph_function(SignatureId(9002), &[SignatureId(9003)]);
    let callee = call_graph_function(SignatureId(9003), &[SignatureId(9004)]);
    let mut functions = BTreeMap::new();
    functions.insert(caller.signature, caller);
    functions.insert(callee.signature, callee);
    let summaries = EffectSummary::for_signature_call_graph(&functions);
    assert!(summaries[&SignatureId(9002)].contains(Effect::UnresolvedCall));
    assert!(summaries[&SignatureId(9003)].contains(Effect::UnresolvedCall));
}

#[test]
fn call_graph_propagates_a_missing_direct_call_obligation_through_recursive_scc() {
    let caller = call_graph_function(SignatureId(9005), &[SignatureId(9006), SignatureId(9007)]);
    let callee = call_graph_function(SignatureId(9006), &[SignatureId(9005)]);
    let mut functions = BTreeMap::new();
    functions.insert(caller.signature, caller);
    functions.insert(callee.signature, callee);
    let summaries = EffectSummary::for_signature_call_graph(&functions);
    assert!(summaries[&SignatureId(9005)].contains(Effect::UnresolvedCall));
    assert!(summaries[&SignatureId(9006)].contains(Effect::UnresolvedCall));
}

#[test]
fn call_graph_does_not_add_unresolved_obligations_to_a_closed_graph() {
    let caller = call_graph_function(SignatureId(9008), &[SignatureId(9009)]);
    let callee = call_graph_function(SignatureId(9009), &[]);
    let mut functions = BTreeMap::new();
    functions.insert(caller.signature, caller);
    functions.insert(callee.signature, callee);
    let summaries = EffectSummary::for_signature_call_graph(&functions);
    assert!(!summaries[&SignatureId(9008)].contains(Effect::UnresolvedCall));
    assert!(!summaries[&SignatureId(9009)].contains(Effect::UnresolvedCall));
}

#[test]
fn self_contained_execution_admits_pure_function_bodies() {
    let mut builder = FunctionBuilder::new(SignatureId(10), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![TypeId(1)],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, TypeId(1), ConstId::Interned(1), None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.self_contained_execution_rejection(), None);

    let mut builder = FunctionBuilder::new(SignatureId(11), signature());
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, TypeId(1), ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_eq!(function.self_contained_execution_rejection(), None);
}

#[test]
fn call_effects_close_over_cycles_and_their_callees() {
    let summary = |effects: &[Effect]| EffectSummary {
        effects: effects.iter().copied().collect(),
    };
    // 4 calls into the cycle {0, 1}, which calls 2; 3 stands alone.
    let local = [
        summary(&[Effect::ReadMemory]),
        summary(&[]),
        summary(&[Effect::Output]),
        summary(&[Effect::Allocate]),
        summary(&[Effect::ForeignCall]),
    ];
    let calls = [vec![1], vec![0, 2], vec![], vec![], vec![0]];
    let closed = close_over_calls(&local, &calls);
    let cycle = summary(&[Effect::ReadMemory, Effect::Output]);
    assert_eq!(closed[0], cycle);
    assert_eq!(closed[1], cycle);
    assert_eq!(closed[2], summary(&[Effect::Output]));
    assert_eq!(closed[3], summary(&[Effect::Allocate]));
    assert_eq!(
        closed[4],
        summary(&[Effect::ForeignCall, Effect::ReadMemory, Effect::Output])
    );
}
