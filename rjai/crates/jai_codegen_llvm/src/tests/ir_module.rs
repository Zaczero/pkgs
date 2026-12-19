use super::*;

#[test]
fn authored_llvm_intrinsics_use_llvm_symbols_on_native_and_wasm_targets() {
    jai_base::run_on_compiler_stack(|| {
        for target in [
            jai_semantic_model::Target::LinuxX64,
            jai_semantic_model::Target::Wasm64,
        ] {
            let target = jai_semantic_model::FrozenTarget::of(target);
            let source = "debug_probe :: () #no_context { #if true { debug :: () #intrinsic \"llvm.debugtrap\"; debug(); } }\n\
                           trap_probe :: () #no_context { #if true { stop :: () #intrinsic \"llvm.trap\"; stop(); } }\n\
                           population :: (value: u32) -> u32 #no_context { count :: (u32) -> u32 #intrinsic \"llvm.ctpop.i32\"; return count(value); }\n\
                           trailing :: (value: u32) -> u32 #no_context { count :: (u32, bool) -> u32 #intrinsic \"llvm.cttz.i32\"; return count(value, true); }\n\
                           overflow :: (left: s32, right: s32) -> s32 #no_context { add :: (s32, s32) -> s32, bool #intrinsic \"llvm.sadd.with.overflow.i32\"; value, did_overflow := add(left, right); if did_overflow return 0; return value; }\n\
                           mixed :: (x: u32, y: u64) -> u64 #no_context { low :: (u32) -> u32 #intrinsic \"llvm.ctpop\"; high :: (u64) -> u64 #intrinsic \"llvm.ctpop\"; return cast(u64) low(x) + high(y); }";
            let is_wasm = target.physical() == jai_semantic_model::Target::Wasm64;
            let mut source = source.to_owned();
            if is_wasm {
                source.push_str("\nmemory64 :: () -> u64 #no_context { size :: (s32) -> u64 #intrinsic \"llvm.wasm.memory.size.i64\"; return size(0); }\n");
            }
            let mut names = vec![
                "debug_probe",
                "trap_probe",
                "population",
                "trailing",
                "overflow",
                "mixed",
            ];
            if is_wasm {
                names.push("memory64");
            }
            let program = SourceProgram::build(source.as_bytes(), &names, target.physical());
            let functions = names.iter().map(|name| program.body(name));
            let stores = program.image();
            let ir = LlvmModuleEmitter::new_with_aggregates(
                stores.types(),
                stores.constants(),
                stores.aggregates(),
                &target,
            )
            .emit_module(&names.iter().copied().zip(functions).collect::<Vec<_>>())
            .unwrap();
            assert!(ir.contains("call void @llvm.debugtrap()"), "{ir}");
            assert!(ir.contains("call void @llvm.trap()"), "{ir}");
            assert!(ir.contains("call i32 @llvm.ctpop.i32(i32 "), "{ir}");
            assert!(ir.contains("call i32 @llvm.cttz.i32(i32 "), "{ir}");
            // The clean scalar operation defines cttz(0) as the operand width.
            assert!(
                ir.lines()
                    .any(|line| line.contains("call i32 @llvm.cttz.i32(")
                        && line.contains("i1 false)")),
                "{ir}"
            );
            if is_wasm {
                assert!(
                    ir.contains("call i64 @llvm.wasm.memory.size.i64(i32 0)"),
                    "{ir}"
                );
            }
            assert!(
                ir.contains("call { i32, i1 } @llvm.sadd.with.overflow.i32"),
                "{ir}"
            );
            assert!(ir.contains("call i64 @llvm.ctpop.i64(i64 "), "{ir}");
            assert!(!ir.contains("@debug("), "{ir}");
            assert!(!ir.contains("@stop("), "{ir}");
            assert!(!ir.contains("@count("), "{ir}");
        }
    });
}

#[test]
fn exact_intrinsic_call_preserves_constant_zero_is_poison_flag() {
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::U32));
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let mut constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let sig = ExecutableSignature {
        parameters: vec![int],
        returns: vec![int],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut b = FunctionBuilder::new(jai_jir::SignatureId(260), sig.clone());
    let callee = jai_jir::SignatureId(261);
    b.register_signature(callee, ExecutableSignature {
        parameters: vec![int, boolean],
        ..sig
    });
    let block = b.create_block();
    let value = b
        .add_block_parameter(block, int, jai_jir::ValueClass::Runtime)
        .unwrap();
    let flag = b
        .append_constant(
            block,
            boolean,
            constants.intern(ConstantValue::Bool(true)),
            None,
        )
        .unwrap();
    let values = b
        .append_call(
            block,
            Callee::Direct {
                symbol: "llvm.cttz.i32".into(),
                signature: callee,
            },
            vec![value, flag],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    b.set_terminator(block, Terminator::Return { values }, None)
        .unwrap();
    let f = b.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[("probe", &f)])
        .unwrap();
    assert!(
        ir.lines()
            .any(|line| line.contains("call i32 @llvm.cttz.i32(") && line.ends_with("i1 true)")),
        "{ir}"
    );
}

#[test]
fn rejects_invalid_llvm_intrinsic_overloads_and_dynamic_immediates() {
    jai_base::run_on_compiler_stack(|| {
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let mut types = TypeInterner::new();
        let [s32_ty, u32_ty, u64_ty, bool_ty, void_ty] = [
            PrimitiveType::S32,
            PrimitiveType::U32,
            PrimitiveType::U64,
            PrimitiveType::Bool,
            PrimitiveType::Void,
        ]
        .map(|p| types.intern(Type::Primitive(p)));
        let pointer = types.intern(Type::Pointer {
            pointee: void_ty,
            typed: false,
        });
        for (symbol, parameters, returns, expected) in [
            ("llvm.trap", vec![s32_ty], vec![], "intrinsic"),
            ("llvm.ctpop.i32", vec![u64_ty], vec![u32_ty], "intrinsic"),
            (
                "llvm.memcpy.p0.p0",
                vec![pointer, pointer, u64_ty, bool_ty],
                vec![],
                "malformed",
            ),
            (
                "llvm.cttz.i32",
                vec![u32_ty, bool_ty],
                vec![u32_ty],
                "immarg",
            ),
        ] {
            // Deliberately malformed backend input: a clean frontend may reject
            // bad overloads before the LLVM ABI validator can inspect them.
            let signature = ExecutableSignature {
                parameters: parameters.clone(),
                returns,
                calling_convention: ExecutableCallingConvention::C,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            };
            let callee = jai_jir::SignatureId(260);
            let mut b = FunctionBuilder::new(jai_jir::SignatureId(261), signature.clone());
            b.register_signature(callee, signature);
            let entry = b.create_block();
            let args = parameters
                .into_iter()
                .map(|ty| {
                    b.add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                        .unwrap()
                })
                .collect();
            let results = b
                .append_call(
                    entry,
                    Callee::Direct {
                        symbol: symbol.into(),
                        signature: callee,
                    },
                    args,
                    None,
                    jai_base::Inlining::Automatic,
                )
                .unwrap();
            b.set_terminator(entry, Terminator::Return { values: results }, None)
                .unwrap();
            let function = b.finish().unwrap();
            let emitted = LlvmModuleEmitter::new_with_aggregates(
                &types,
                &ConstantInterner::new(),
                &AggregateStore::new(),
                &target,
            )
            .object_fixture(&[("probe", &function)], &Default::default());
            let error = emitted.unwrap_err();
            let message = match error.cause() {
                CodegenError::UnsupportedInstruction(message)
                | CodegenError::InvalidFunction(message)
                | CodegenError::SourceOperation { message }
                | CodegenError::Llvm { message } => message,
                other => panic!("invalid intrinsic was rejected by an unrelated cause: {other:?}"),
            };
            assert!(message.to_ascii_lowercase().contains(expected), "{message}");
        }
    });
}

pub(super) mod certified;

pub(super) fn test_body_key(
    universe: jai_semantic_model::SemanticUniverseId,
    slot: u32,
    stage: jai_jir::ExecutableStage,
) -> jai_jir::ExecutableBodyKey {
    let owner = test_owner(FileId(265));
    jai_jir::ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
        universe,
        origin: jai_jir::ExecutableBodyOrigin::Declaration {
            provider: jai_semantic_model::ExecutableProviderDeclaration {
                source: jai_semantic_model::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: owner.unit,
                        instance: owner.instance_fingerprint,
                    }),
                    revision: jai_base::SourceRevision(0),
                },
                declaration_slot: slot,
                declaration_fingerprint: [1; 32],
            },
            body_slot: 0,
            body_fingerprint: [2; 32],
        },
        stage,
        specialization: None,
    })
}

fn sealed_scalar_program(stage: jai_jir::ExecutableStage) -> jai_jir::CertifiedJirProgram {
    let stores = jai_semantic_model::SemanticStoreOwner::new().snapshot();
    seal_scalar_fixture(&stores, stage, |_| {}).unwrap()
}

fn seal_scalar_fixture(
    stores: &jai_semantic_model::SemanticStoresImage,
    stage: jai_jir::ExecutableStage,
    configure_debug: impl FnOnce(&mut Function),
) -> Result<jai_jir::CertifiedJirProgram, Vec<jai_jir::VerifyError>> {
    let universe = stores.universe_id();
    let key = test_body_key(universe, 0, stage);
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(1), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(stage == jai_jir::ExecutableStage::Runtime);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut body = builder.finish().unwrap();
    configure_debug(&mut body);
    // The hand-built scalar body has no reflection or code-tree dependencies.
    let execution_owner = jai_semantic_model::MetadataOwnerId(1);
    let image = jai_jir::FrozenSemanticImage::from_functions(
        stores.clone(),
        TargetSpec::linux_x86_64(),
        execution_owner,
        std::iter::empty(),
        std::iter::empty(),
        [&body],
    )
    .unwrap();
    let graph = jai_jir::ExecutableGraph::new(
        BTreeMap::from([(key.clone(), body)]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([key.clone()]),
    )
    .unwrap();
    // Only the runtime stage can be sealed with native emission inputs.
    let native_inputs = (stage == jai_jir::ExecutableStage::Runtime).then(|| {
        jai_jir::NativeEmissionInputs::new(
            None,
            BTreeMap::new(),
            BTreeMap::from([(key.clone(), "entry".to_owned())]),
            vec![key.clone()],
            Vec::new(),
            BTreeMap::new(),
            jai_semantic_model::OutputProjectionBuilder::new(
                &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            )
            .finish(),
        )
    });
    let capabilities = if stage == jai_jir::ExecutableStage::Runtime {
        JirCapabilitySet::llvm()
    } else {
        JirCapabilitySet::compile_time_vm()
    };
    jai_jir::CertifiedJirProgram::seal(
        graph,
        image,
        jai_jir::JirRootKind::Program { entry: key.clone() },
        jai_jir::JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner,
        },
        capabilities,
        native_inputs,
    )
}

#[test]
fn certified_llvm_emission_keeps_backend_stage_rejection() {
    jai_base::run_on_compiler_stack(|| {
        for stage in [
            jai_jir::ExecutableStage::Runtime,
            jai_jir::ExecutableStage::CompileTime,
        ] {
            let program = sealed_scalar_program(stage);
            let image = program.image();
            let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
            let mut emitter = LlvmModuleEmitter::new_with_aggregates(
                image.types(),
                image.constants(),
                image.aggregates(),
                &target,
            );
            match stage {
                jai_jir::ExecutableStage::Runtime => {
                    let ir = emitter.emit_executable_graph(&program).unwrap();
                    assert!(ir.contains("define void @entry()"), "{ir}");
                    assert!(ir.contains("ret void"), "{ir}");
                },
                jai_jir::ExecutableStage::CompileTime => {
                    assert!(
                        matches!(
                            emitter.emit_executable_graph(&program),
                            Err(CodegenError::InvalidFunction(message))
                                if message == "certified native emission requires sealed native inputs"
                        ),
                        "a compile-time program has no sealed native inputs and must be rejected"
                    );
                },
            }
        }
    });
}

#[test]
fn certified_llvm_reuses_debug_rows_for_the_exact_program_and_policy() {
    use jai_jir::{
        DebugExpansionKind, DebugInlineLocation, DebugScope, DebugScopeId, DebugScopeKind,
        DebugSourceLocation, DebugSourceOwner, DebugSourcePosition, PreparedNativeDebug,
        SourceSpan,
    };
    jai_base::run_on_compiler_stack(|| {
        let file = FileId(265);
        let bytes = b"main :: () {}\n";
        let source = jai_base::SourceFile {
            id: file,
            path: format!("llvm-test/{}", file.0),
            kind: jai_base::SourceKind::Physical,
            revision: jai_base::SourceRevision(0),
            source: std::sync::Arc::from(bytes.as_slice()),
            lines: jai_base::LineIndex::new(bytes),
            origin: None,
        };
        let context = std::sync::Arc::new(
            jai_base::SourceAdmissionProjection::identity(std::sync::Arc::new(source), &[])
                .unwrap()
                .bind(test_owner(file))
                .unwrap(),
        );
        let stores = jai_semantic_model::SemanticStoreOwner::new().snapshot();
        let position = |start, end| {
            DebugSourcePosition::buffer(
                SourceSpan {
                    file,
                    range: jai_base::TextRange::new(start, end),
                },
                context.clone(),
            )
            .unwrap()
        };
        let call_site = position(0, 4);
        let implementation = position(11, 12);
        let scope = DebugScopeId(0);
        let configure = |body: &mut Function, name: &str| {
            body.flags.debug = true;
            body.debug_scopes.push(DebugScope {
                id: scope,
                parent: None,
                location: implementation.clone(),
                kind: DebugScopeKind::Expansion {
                    name: name.into(),
                    kind: DebugExpansionKind::CustomFor,
                },
                owner: DebugSourceOwner::Authored,
                inlined_at: vec![DebugInlineLocation {
                    position: call_site.clone(),
                    scope: None,
                    owner: DebugSourceOwner::Authored,
                }],
            });
            body.blocks[0].terminator_metadata_mut().debug_location = Some(DebugSourceLocation {
                position: implementation.clone(),
                scope: Some(scope),
                owner: DebugSourceOwner::Expansion(scope),
            });
        };
        let stage = jai_jir::ExecutableStage::Runtime;
        let first =
            seal_scalar_fixture(&stores, stage, |body| configure(body, "first_expansion")).unwrap();
        let second =
            seal_scalar_fixture(&stores, stage, |body| configure(body, "second_expansion"))
                .unwrap();
        assert_eq!(
            first.native_inputs().unwrap().emission_names(),
            second.native_inputs().unwrap().emission_names()
        );
        let invalid = seal_scalar_fixture(&stores, stage, |body| {
            configure(body, "invalid_expansion");
            body.debug_scopes[0].owner = DebugSourceOwner::Expansion(scope);
        })
        .unwrap_err();
        assert!(
            invalid.iter().any(|error| matches!(
                error.kind,
                jai_jir::VerifyErrorKind::DebugScopeCycle { .. }
            ))
        );
        let image = second.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let make_emitter = |debug_for| {
            LlvmModuleEmitter::new_with_aggregates(
                image.types(),
                image.constants(),
                image.aggregates(),
                &target,
            )
            .with_debug_info(true)
            .with_debug_for_expansions(debug_for)
            .with_debug_documents([jai_base::DebugSourceDocument {
                source: context.origin().clone(),
                path: "selected-companion.jai".into(),
            }])
            .unwrap()
        };
        let foreign = PreparedNativeDebug::new(&first, true).unwrap();
        let hidden = PreparedNativeDebug::new(&second, false).unwrap();
        let expanded = PreparedNativeDebug::new(&second, true).unwrap();
        let mut emitter = make_emitter(true);
        for mismatched in [&foreign, &hidden] {
            assert!(matches!(
                emitter.emit_executable_graph_with_prepared_debug(&second, mismatched),
                Err(CodegenError::InvalidFunction(message))
                    if message == "prepared native debug projection does not match the LLVM emission"
            ));
        }
        // Source custody iterates the same stored row LLVM looks up by symbol.
        for (debug_for, prepared, expected) in [
            (false, &hidden, &call_site),
            (true, &expanded, &implementation),
        ] {
            let position = prepared.positions().next().unwrap();
            let row = prepared
                .projection("entry")
                .unwrap()
                .terminator_locations
                .values()
                .next()
                .unwrap();
            assert!(std::ptr::eq(position, &row.position));
            assert_eq!(position, expected);
            let mut emitter = make_emitter(debug_for);
            let ir = emitter
                .emit_executable_graph_with_prepared_debug(&second, prepared)
                .unwrap();
            assert_eq!(ir.ir, emitter.emit_executable_graph(&second).unwrap().ir);
            assert!(ir.contains("!DILocation("), "{ir}");
            assert!(ir.contains("selected-companion.jai"), "{ir}");
            assert!(!ir.contains("first_expansion"), "{ir}");
            assert_eq!(
                ir.contains("!DISubprogram(name: \"second_expansion\""),
                debug_for,
                "{ir}"
            );
        }
        let mut debug_off = make_emitter(true).with_debug_info(false);
        assert!(
            debug_off
                .emit_executable_graph_with_prepared_debug(&second, &expanded)
                .is_err()
        );
        assert!(
            !debug_off
                .emit_executable_graph(&second)
                .unwrap()
                .contains("!llvm.dbg.cu")
        );
    });
}

#[test]
fn certified_llvm_emission_rejects_replacement_semantic_stores() {
    jai_base::run_on_compiler_stack(|| {
        let program = sealed_scalar_program(jai_jir::ExecutableStage::Runtime);
        let types = TypeInterner::new();
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let target = jai_semantic_model::FrozenTarget::with_layout(*program.image().target());
        let mut emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
        assert!(matches!(
            emitter.emit_executable_graph(&program),
            Err(CodegenError::InvalidFunction(message))
                if message == "certified JIR program does not belong to this LLVM emitter"
        ));
    });
}

#[test]
fn rejected_program_does_not_bind_the_next_programs_aggregates() {
    jai_base::run_on_compiler_stack(|| {
        let stage = jai_jir::ExecutableStage::Runtime;
        let foreign = sealed_scalar_program(stage);
        let program = sealed_scalar_program(stage);
        let image = program.image();
        let target = jai_semantic_model::FrozenTarget::with_layout(*image.target());
        let fresh = || LlvmModuleEmitter::new(image.types(), image.constants(), &target);
        let mut emitter = fresh();
        assert!(emitter.emit_executable_graph(&foreign).is_err());
        assert_eq!(
            emitter.emit_executable_graph(&program).unwrap(),
            fresh().emit_executable_graph(&program).unwrap(),
        );
    });
}

#[test]
fn verifies_and_sorts_llvm_module_functions_and_preserves_target_triple() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"zeta :: () -> s32 { return 7; }\nalpha :: () -> s32 { return 9; }",
            &["zeta", "alpha"],
            jai_semantic_model::Target::LinuxX64,
        );
        let zeta = program.body("zeta");
        let alpha = program.body("alpha");
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let analysis_interners = program.image();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &target,
        );
        let reversed = emitter
            .emit_module(&[("zeta", zeta), ("alpha", alpha)])
            .unwrap();
        let sorted = emitter
            .emit_module(&[("alpha", alpha), ("zeta", zeta)])
            .unwrap();
        assert_eq!(reversed, sorted);
        assert!(reversed.contains("target triple = \"x86_64-unknown-linux-gnu\"\n"));
        let mut malformed = alpha.clone();
        malformed.blocks[0].terminator = None;
        assert!(matches!(
            emitter.emit_module(&[("alpha", &malformed)]),
            Err(CodegenError::TypedConstantVerification { function, errors })
                if function == "alpha"
                    && errors.iter().any(|error| matches!(
                        error.kind,
                        jai_jir::VerifyErrorKind::BlockMissingTerminator { .. }
                    ))
        ));
    });
}

#[test]
fn whole_raw_functions_are_naked_and_append_only_the_authored_return_policy() {
    jai_base::run_on_compiler_stack(|| {
        let body = |policy, byte| {
            let mut b = FunctionBuilder::new(jai_jir::SignatureId(254), ExecutableSignature {
                parameters: vec![],
                returns: vec![],
                calling_convention: ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            });
            b.set_policy(policy);
            let block = b.create_block();
            b.append_raw_bytes(block, vec![byte], None).unwrap();
            b.set_terminator(block, Terminator::Return { values: vec![] }, None)
                .unwrap();
            b.finish().unwrap()
        };
        let raw = body(Default::default(), 0x90);
        let raw_no_call = body(jai_base::ProcedurePolicy::NoCall, 0xC3);
        assert_eq!(raw_no_call.flags.policy, jai_base::ProcedurePolicy::NoCall);
        let (types, constants, aggregates) = (
            TypeInterner::new(),
            ConstantInterner::new(),
            AggregateStore::new(),
        );
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .with_program_exports([(
                    "raw_no_call".to_owned(),
                    "exported_raw_no_call".to_owned(),
                )]);
        let ir = emitter
            .emit_module(&[("raw", &raw), ("raw_no_call", &raw_no_call)])
            .unwrap();
        let raw_body = function_ir(&ir, "raw");
        assert!(
            raw_body.contains("asm sideeffect \".byte 0x90\""),
            "{raw_body}"
        );
        assert!(raw_body.contains("asm sideeffect \"ret\""), "{raw_body}");
        assert!(raw_body.contains("unreachable"), "{raw_body}");
        assert!(!raw_body.contains("alloca"), "{raw_body}");
        assert!(!raw_body.contains("call void @"), "{raw_body}");

        let no_call_body = function_ir(&ir, "raw_no_call");
        assert!(
            no_call_body.contains("asm sideeffect \".byte 0xc3\""),
            "{no_call_body}"
        );
        assert!(
            !no_call_body.contains("asm sideeffect \"ret\""),
            "{no_call_body}"
        );
        assert!(no_call_body.contains("unreachable"), "{no_call_body}");
        assert!(!no_call_body.contains("alloca"), "{no_call_body}");
        assert!(
            ir.contains("@exported_raw_no_call = alias void (), ptr @raw_no_call"),
            "{ir}"
        );
        assert!(ir.contains("naked"), "{ir}");
    });
}

#[test]
fn raw_bodies_do_not_inherit_result_slot_effects() {
    let types = TypeInterner::new();
    let word = types.find(&Type::Primitive(PrimitiveType::S64)).unwrap();
    let mut b = FunctionBuilder::new(jai_jir::SignatureId(260), ExecutableSignature {
        parameters: vec![word],
        returns: vec![word, word],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = b.create_block();
    let input = b
        .add_block_parameter(entry, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    b.append_raw_bytes(entry, vec![0x90], None).unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![input, input],
        },
        None,
    )
    .unwrap();
    let body = b.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &ConstantInterner::new(),
        &AggregateStore::new(),
        &FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("raw", &body)])
    .unwrap();
    assert!(
        ir.contains("define void @raw(i64 %0, ptr %1, ptr %2)"),
        "{ir}"
    );
    assert!(ir.contains("naked"), "{ir}");
}

#[test]
fn inline_asm_instruction_retains_its_source_debug_location() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"main :: () {\n    #asm { nop; }\n}\n",
            &[],
            jai_semantic_model::Target::LinuxX64,
        );
        let function = program.body("main");
        let source = function
            .debug_definition
            .as_ref()
            .unwrap()
            .project()
            .unwrap()
            .primary
            .source()
            .clone();
        let interners = program.image();
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let ir = LlvmModuleEmitter::new_with_aggregates(
            interners.types(),
            interners.constants(),
            interners.aggregates(),
            &target,
        )
        .with_debug_info(true)
        .with_debug_documents([jai_base::DebugSourceDocument {
            source,
            path: "inline_asm.jai".into(),
        }])
        .unwrap()
        .emit_module(&[("main", function)])
        .unwrap();
        let call = ir
            .lines()
            .find(|line| line.contains("call void asm sideeffect inteldialect"))
            .expect("inline assembly call");
        let location = call
            .split("!dbg !")
            .nth(1)
            .and_then(|suffix| suffix.split_whitespace().next())
            .expect("inline assembly debug attachment");
        let location = format!("!{location} = !DILocation(");
        assert!(
            ir.lines()
                .any(|line| line.starts_with(&location) && line.contains("line: 2,")),
            "{call}\n{ir}"
        );
    });
}

#[test]
fn emits_named_program_export_alias_for_procedure() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"#program_export \"published_add\"\nadd :: () -> s32 { return 7; }",
            &["add"],
            jai_semantic_model::Target::LinuxX64,
        );
        let function = program.body("add");
        let export = program.export("add");
        let analysis_interners = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .with_program_exports([(String::from("add"), export)])
        .emit_module(&[("add", function)])
        .unwrap();
        assert!(
            ir.contains("@published_add = alias void (ptr, ptr), ptr @add"),
            "{ir}"
        );
    });
}

/// A C-ABI `i32 ()` leaf and its standalone ABI planning stores.
fn alias_leaf() -> (TypeInterner, ConstantInterner, AggregateStore, Function) {
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let answer = constants.intern(ConstantValue::Integer(42.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(0), signature);
    builder.set_runtime(true);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s32, answer, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    (
        types,
        constants,
        AggregateStore::new(),
        builder.finish().unwrap(),
    )
}

#[test]
fn program_export_aliases_keep_order_as_body_and_alias_counts_vary() {
    let (types, constants, aggregates, body) = alias_leaf();
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    for (body_count, alias_count) in [(2, 2), (128, 2), (2, 64), (128, 64)] {
        let names = (0..body_count)
            .map(|index| format!("body_{index:03}"))
            .collect::<Vec<_>>();
        let functions = names
            .iter()
            .rev()
            .map(|name| (name.as_str(), &body))
            .collect::<Vec<_>>();
        let exports = (0..alias_count)
            .rev()
            .map(|index| {
                let source = if index % 2 == 0 {
                    &names[body_count - 1]
                } else {
                    &names[0]
                };
                (source.clone(), format!("published_{index:03}"))
            })
            .collect::<Vec<_>>();
        let expected = exports
            .iter()
            .map(|(source, alias)| format!("@{alias} = alias i32 (), ptr @{source}"))
            .collect::<Vec<_>>();
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_program_exports(exports)
            .emit_module(&functions)
            .unwrap();
        assert_eq!(
            ir.lines()
                .filter(|line| line.starts_with("define i32 @body_"))
                .count(),
            body_count
        );
        assert_eq!(
            ir.lines()
                .filter(|line| line.contains(" = alias "))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn program_export_aliases_preserve_first_error_and_reject_synthesized_sources() {
    let (types, constants, aggregates, body) = alias_leaf();
    let linux = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let wasm = FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let check = |target: &FrozenTarget,
                 functions: &[(&str, &Function)],
                 exports: &[(&str, &str)],
                 expected: &str| {
        let error = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, target)
            .with_program_exports(
                exports
                    .iter()
                    .map(|&(source, export)| (source.into(), export.into())),
            )
            .emit_module(functions)
            .unwrap_err();
        assert!(
            matches!(&error, CodegenError::InvalidFunction(message) if message == expected),
            "{error:?}"
        );
    };
    check(
        &linux,
        &[("body", &body), ("body", &body)],
        &[("missing", "other")],
        "LLVM module contains duplicate function names",
    );
    check(
        &linux,
        &[("body", &body)],
        &[("missing", "body"), ("body", "body!")],
        "program export source `missing` is not an emitted function",
    );
    check(
        &linux,
        &[("body", &body), ("body_", &body)],
        &[("body", "body!"), ("missing", "other")],
        "program export symbol `body!` collides with an emitted symbol",
    );
    check(
        &linux,
        &[("body", &body)],
        &[("body", "alias!"), ("body", "alias?")],
        "program export symbol `alias?` collides with an emitted symbol",
    );

    check(
        &wasm,
        &[],
        &[("__multi3", "published")],
        "program export source `__multi3` is not an emitted function",
    );
}

#[test]
fn program_export_alias_resolves_an_in_module_foreign_call() {
    jai_base::run_on_compiler_stack(|| {
        for target in [
            jai_semantic_model::Target::LinuxX64,
            jai_semantic_model::Target::Wasm64,
        ] {
            let target = jai_semantic_model::FrozenTarget::of(target);
            let source = b"#program_export \"published\" implementation :: () -> s32 #c_call #no_context { return 42; }\n\
                           published :: () -> s32 #c_call #no_context #foreign;\n\
                           probe :: () -> s32 #c_call #no_context { return published(); }";
            let program = SourceProgram::build(source, &["probe"], target.physical());
            let functions = ["implementation", "probe"].map(|name| program.body(name));
            let stores = program.image();
            let ir = LlvmModuleEmitter::new_with_aggregates(
                stores.types(),
                stores.constants(),
                stores.aggregates(),
                &target,
            )
            .with_program_exports([(String::from("implementation"), String::from("published"))])
            .emit_module(&[("implementation", functions[0]), ("probe", functions[1])])
            .unwrap();
            assert!(
                ir.contains("@published = alias i32 (), ptr @implementation"),
                "{ir}"
            );
            assert!(!ir.contains("declare i32 @published("), "{ir}");
            assert!(ir.contains("@published()"), "{ir}");
        }
    });
}

#[test]
fn windows_wmain_replaces_only_the_hosted_main_alias() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"launch :: (argc: s32, argv: **u8) -> s32 #c_call { return argc; }",
            &["launch"],
            jai_semantic_model::Target::LinuxX64,
        );
        let image = program.image();
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);
        let emit = |wide| {
            LlvmModuleEmitter::new_with_aggregates(
                image.types(),
                image.constants(),
                image.aggregates(),
                &target,
            )
            .with_windows_wmain(wide)
            .with_program_exports([("launch".into(), "main".into())])
            .emit_module(&[("launch", program.body("launch"))])
            .unwrap()
        };
        let wide = emit(true);
        assert!(wide.contains("define i32 @wmain("), "{wide}");
        assert!(
            wide.contains("call i32 @jai_runtime_windows_main("),
            "{wide}"
        );
        assert!(!wide.contains("@main"), "{wide}");
        let narrow = emit(false);
        assert!(narrow.contains("@main = dllexport alias"), "{narrow}");
        assert!(!narrow.contains("@wmain"), "{narrow}");
    });
}

#[test]
fn marks_coff_program_exports_as_dll_exports() {
    jai_base::run_on_compiler_stack(|| {
        let program = SourceProgram::build(
            b"#program_export \"direct_export\" direct_export :: () {}\n\
              #program_export \"published_renamed\" renamed_source :: () {}",
            &["direct_export", "renamed_source"],
            jai_semantic_model::Target::LinuxX64,
        );
        let direct = program.body("direct_export");
        let renamed = program.body("renamed_source");
        let analysis_interners = program.image();
        let exports = [
            (String::from("direct_export"), String::from("direct_export")),
            (
                String::from("renamed_source"),
                String::from("published_renamed"),
            ),
        ];
        let ir = LlvmModuleEmitter::new_with_aggregates(
            analysis_interners.types(),
            analysis_interners.constants(),
            analysis_interners.aggregates(),
            &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
        )
        .with_program_exports(exports)
        .emit_module(&[("direct_export", direct), ("renamed_source", renamed)])
        .unwrap();

        assert!(ir.contains("define dllexport void @direct_export("), "{ir}");
        assert!(
            ir.contains("@published_renamed = dllexport alias void (ptr), ptr @renamed_source"),
            "{ir}"
        );
    });
}

/// JIR after selection of one baked s32. Its storage is private to the body,
/// not a runtime argument or an externally visible symbol.
fn baked_increment(constants: &mut ConstantInterner, ty: TypeId, baked: i32) -> Function {
    let mut b = FunctionBuilder::new(jai_jir::SignatureId(501), ExecutableSignature {
        parameters: vec![],
        returns: vec![ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let block = b.create_block();
    let slot = b.add_stack_place(ty, 4);
    b.append_alloc_stack(block, slot, None).unwrap();
    let v = b
        .append_constant(
            block,
            ty,
            constants.intern(ConstantValue::Integer(baked.into())),
            None,
        )
        .unwrap();
    b.append_store(block, slot, v, None).unwrap();
    let v = b.append_load(block, slot, None).unwrap();
    let one = b
        .append_constant(
            block,
            ty,
            constants.intern(ConstantValue::Integer(1.into())),
            None,
        )
        .unwrap();
    let v = b
        .append_binary(
            block,
            ty,
            v,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    b.set_terminator(block, Terminator::Return { values: vec![v] }, None)
        .unwrap();
    b.finish().unwrap()
}

#[test]
fn emits_a_specialized_compile_time_instance_with_no_runtime_parameter() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let mut constants = ConstantInterner::new();
        let function = baked_increment(&mut constants, ty, 4);
        let aggregates = AggregateStore::new();
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                .with_check_hooks([jai_runtime_abi::ARITHMETIC_OVERFLOW_SYMBOL.to_owned()]);
        let ir = emitter
            .emit_module(&[("choose_instance", &function)])
            .unwrap();
        assert!(ir.contains("define void @choose_instance(ptr"));
        assert!(
            ir.contains("store i32 4, ptr"),
            "baked value 4 was not stored in the specialized instance:\n{ir}"
        );
        assert!(
            ir.contains("@llvm.sadd.with.overflow.i32("),
            "baked checked addition lost its overflow intrinsic:\n{ir}"
        );
        assert!(
            ir.contains("call void @__arithmetic_overflow("),
            "baked checked addition lost its overflow report:\n{ir}"
        );
        assert!(!ir.contains("call void @llvm.trap()"));
    });
}

#[test]
fn emits_distinct_symbols_for_multiple_specialized_instances() {
    if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        return;
    }
    jai_base::run_on_compiler_stack(|| {
        jai_test_support::require_llvm_tools(&["clang", "ld.lld"]);
        let source = b"choose :: ($$N: s32) -> s32 #no_context { return N + 1; }\n\
              #no_context #entry_point main :: () -> s32 { return choose(3) + choose(4); }";
        use jai_semantic_model::{
            NormalizedValueKey, ProcedureSpecialization, ProcedureSpecializationSlot,
            ProcedureSpecializationValue, StorageKeyRun, StorageValueKey, ValueKeyDomain,
        };
        let owner = jai_semantic_model::SemanticStoreOwner::new();
        let ty = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let universe = owner.universe_id();
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let mut constants = ConstantInterner::new();
        let main_key = test_body_key(universe, 0, jai_jir::ExecutableStage::Runtime);
        let base = test_body_key(universe, 1, jai_jir::ExecutableStage::Runtime);
        let calls = [3i32, 4].map(|value| {
            let text = format!("choose({value})");
            let start = source
                .windows(text.len())
                .position(|w| w == text.as_bytes())
                .unwrap();
            (value, jai_base::TextRange::new(start, start + text.len()))
        });
        let mut graph = jai_jir::ExecutableGraph::builder();

        let mut names = BTreeMap::from([(main_key.clone(), "probe".to_owned())]);
        let mut b = FunctionBuilder::new(jai_jir::SignatureId(502), ExecutableSignature {
            parameters: vec![],
            returns: vec![ty],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = b.create_block();
        let mut outputs = Vec::new();
        for (value, range) in calls {
            let mut identity = base.identity().clone();
            identity.specialization = Some(jai_jir::ExecutableSpecialization {
                body_bindings: None,
                body_version: None,
                substitution: jai_semantic_model::Substitution::new(vec![]).unwrap(),
                specialization: vec![ProcedureSpecialization {
                    slot: ProcedureSpecializationSlot::Generic(0),
                    value: ProcedureSpecializationValue::Value(std::sync::Arc::new(
                        NormalizedValueKey {
                            domain: ValueKeyDomain {
                                universe,
                                target: *target.semantic(),
                            },
                            ty,
                            storage: StorageValueKey::new(
                                [StorageKeyRun::Bytes(value.to_le_bytes().to_vec())],
                                &[],
                            )
                            .unwrap(),
                        },
                    )),
                }],
            });
            let key = jai_jir::ExecutableBodyKey::from(identity);
            let symbol = String::from("choose$generic");
            let mut f = baked_increment(&mut constants, ty, value);
            f.flags.runtime = true;
            b.register_signature(f.signature, f.signatures[&f.signature].clone());
            let span = debug_source_position(jai_jir::SourceSpan {
                file: FileId(502),
                range,
            });
            let value = b
                .append_call(
                    block,
                    Callee::Direct {
                        signature: f.signature,
                        symbol: symbol.clone(),
                    },
                    vec![],
                    Some(span),
                    jai_base::Inlining::Automatic,
                )
                .unwrap()[0];
            outputs.push(value);
            let site = jai_jir::ExecutableInstructionSite::new(
                main_key.clone(),
                b.last_instruction().unwrap(),
            );
            graph
                .add_direct_call(site, jai_jir::DirectCallTarget::Body(key.clone()))
                .unwrap();
            graph.insert_function(key.clone(), f).unwrap();
            names.insert(key, symbol);
        }
        let value = b
            .append_binary(
                block,
                ty,
                outputs[0],
                outputs[1],
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        b.set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
        b.set_runtime(true);
        graph
            .insert_function(main_key.clone(), b.finish().unwrap())
            .unwrap();
        graph.add_root(main_key.clone());
        let mut graph = graph.build().unwrap();
        let output = graph
            .prepare_output(
                &target,
                std::slice::from_ref(&main_key),
                |body, _, _| Ok::<_, ()>(body.output_origin_bytes().unwrap()),
                |body, _, _| {
                    let Some(selected) = &body.identity().specialization else {
                        return Ok(vec![]);
                    };
                    let ProcedureSpecializationValue::Value(v) = &selected.specialization[0].value
                    else {
                        unreachable!()
                    };
                    let [StorageKeyRun::Bytes(bytes)] = v.storage.runs() else {
                        unreachable!()
                    };
                    Ok(bytes.clone())
                },
            )
            .unwrap();
        output.assign_names(&mut names).unwrap();
        graph.assign_emission_names(&names).unwrap();
        let main_function = graph.function(&main_key).unwrap();
        let main_for_call_sites = main_function;
        let mut selected_calls = Vec::new();
        for (value, span) in &calls {
            let instruction = main_for_call_sites
                .instructions
                .iter()
                .find(|instruction| {
                    main_for_call_sites
                        .instruction_metadata(instruction.id)
                        .source
                        .is_some_and(|source| source.range == *span)
                        && matches!(&instruction.kind, jai_jir::InstructionKind::Call {
                            callee: jai_jir::Callee::Direct { .. },
                            ..
                        })
                })
                .unwrap_or_else(|| panic!("choose({value}) has no source-owned JIR call"));
            let site = jai_jir::ExecutableInstructionSite::new(main_key.clone(), instruction.id);
            let Some(jai_jir::DirectCallTarget::Body(key)) = graph.direct_call_target(&site) else {
                panic!("choose({value}) must target an exact executable body");
            };
            let expected_storage = value.to_le_bytes();
            assert!(
                key.identity()
                    .specialization
                    .as_ref()
                    .is_some_and(|specialization| {
                        specialization.specialization.iter().any(|part| {
                            part.slot == jai_semantic_model::ProcedureSpecializationSlot::Generic(0)
                                && matches!(
                                    &part.value,
                                    jai_semantic_model::ProcedureSpecializationValue::Value(value)
                                        if matches!(
                                            value.storage.runs(),
                                            [jai_semantic_model::StorageKeyRun::Bytes(bytes)]
                                                if bytes.as_slice() == expected_storage
                                        )
                                )
                        })
                    }),
                "the selected graph target for choose({value}) must carry its baked value"
            );
            assert!(
                !selected_calls
                    .iter()
                    .any(|(_, previous): &(i32, jai_jir::ExecutableBodyKey)| previous == key),
                "choose({value}) must target a distinct executable body"
            );
            selected_calls.push((*value, key.clone()));
        }
        let references = graph
            .functions()
            .map(|(key, function)| {
                (
                    names.get(key).expect("prepared output body name").as_str(),
                    function,
                )
            })
            .collect::<Vec<_>>();
        let symbols = selected_calls
            .iter()
            .map(|(_, key)| {
                names
                    .get(key)
                    .expect("selected body has a prepared name")
                    .clone()
            })
            .collect::<Vec<_>>();
        let stores = owner.snapshot();
        let emitter = LlvmModuleEmitter::new_with_aggregates(
            stores.types(),
            &constants,
            stores.aggregates(),
            &target,
        );
        let ir = emitter
            .object_fixture(&references, &LlvmCodegenOptions::default())
            .unwrap();
        assert_eq!(symbols.len(), 2);
        assert_ne!(symbols[0], symbols[1]);
        for symbol in symbols {
            assert!(ir.contains(&format!("define void @\"{}\"", symbol)));
            assert_eq!(ir.matches(&format!("call void @\"{}\"", symbol)).count(), 1);
        }

        let root = jai_test_support::TestRoot::new("llvm-specialized-instance-native");
        let object = root.join("program.o");
        let startup_source = root.join("program-start.s");
        let startup_object = root.join("program-start.o");
        let executable = root.join("program");
        std::fs::write(&object, &ir.object).unwrap();
        std::fs::write(
            &startup_source,
            jai_no_context_exit_startup(
                names
                    .get(&main_key)
                    .expect("selected entry body has a prepared name"),
            ),
        )
        .unwrap();
        assert!(
            Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["-c"])
                .arg(&startup_source)
                .arg("-o")
                .arg(&startup_object)
                .status()
                .unwrap()
                .success(),
            "raw startup assembly must compile"
        );
        let mut plan =
            jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &executable, target);
        let mut startup = jai_link::StartupPlan::new("_start");
        startup.objects.push(startup_object);
        plan.startup = Some(startup);
        plan.objects.push(object);
        required_linker().link(&plan).unwrap();
        let native = Command::new(&executable).output().unwrap();
        assert_eq!(
            native.status.code(),
            Some(9),
            "choose(3) + choose(4) must return 9; stdout={}, stderr={}",
            String::from_utf8_lossy(&native.stdout),
            String::from_utf8_lossy(&native.stderr)
        );
    });
}

#[test]
fn native_boundary_rejects_a_nested_compile_time_operation() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(901), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![integer],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: true,
    });
    builder.set_runtime(false);
    let entry = builder.create_block();
    let value = builder
        .append_compile_time_value(
            entry,
            integer,
            jai_jir::CompileTimeOp::CompilerCurrentWorkspace,
            None,
        )
        .unwrap();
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
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let result = emitter.emit_module(&[("compile_time", &function)]);
    assert!(matches!(
        result,
        Err(CodegenError::JirVerification { function, errors })
            if function == "compile_time"
                && errors.iter().any(|error| matches!(
                    &error.kind,
                    jai_jir::VerifyErrorKind::CapabilityMissing {
                        location: jai_jir::VerifyLocation::Instruction(_),
                        capability: jai_jir::JirCapability::CompileTime,
                    }
                ))
    ));
}

#[test]
fn native_execution_resource_operations_leave_resource_ownership_local() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let integer = types.intern(Type::Primitive(PrimitiveType::U64));
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let constants = ConstantInterner::new();
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(902), ExecutableSignature {
        parameters: vec![],
        returns: vec![integer, boolean],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(true);
    let entry = builder.create_block();
    let registration = builder
        .append_execution_resource(
            entry,
            &[integer, boolean],
            jai_jir::ExecutionResourceOp::AcquirePublisherGate,
            None,
        )
        .unwrap();
    let resource = registration[0];
    let registered = registration[1];
    let owner = builder
        .append_execution_resource(
            entry,
            &[integer, boolean],
            jai_jir::ExecutionResourceOp::Owner,
            None,
        )
        .unwrap();
    builder
        .append_execution_resource(
            entry,
            &[],
            jai_jir::ExecutionResourceOp::Release {
                owner: owner[0],
                resource,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![resource, registered],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let module = emitter
        .emit_module(&[("native_resource", &function)])
        .unwrap();

    assert_eq!(module.matches("freeze i64 0").count(), 2);
    assert_eq!(module.matches("freeze i1 false").count(), 2);
}
