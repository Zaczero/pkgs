use jai_base::{SourceRevision, UnitId, UnitInstanceFingerprint};
use jai_semantic_model::{
    SemanticStoreOwner, SemanticStoresBuilder, SemanticStoresImage, SemanticUniverseId, TargetSpec,
};

use super::*;

fn key(universe: SemanticUniverseId, slot: u32, stage: ExecutableStage) -> ExecutableBodyKey {
    let source = ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: UnitId(91),
            instance: UnitInstanceFingerprint([slot as u8; 32]),
        }),
        revision: SourceRevision(1),
    };
    ExecutableBodyKey::from(ExecutableBodyIdentity {
        universe,
        origin: ExecutableBodyOrigin::Declaration {
            provider: ExecutableProviderDeclaration {
                source,
                declaration_slot: slot,
                declaration_fingerprint: [slot as u8; 32],
            },
            body_slot: slot,
            body_fingerprint: [slot as u8; 32],
        },
        stage,
        specialization: None,
    })
}

fn signature() -> ExecutableSignature {
    ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

fn function(signature_id: SignatureId, runtime: bool) -> Function {
    let mut builder = FunctionBuilder::new(signature_id, signature());
    builder.set_runtime(runtime);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn context_function(signature_id: SignatureId, context_type: TypeId) -> Function {
    let mut definition = signature();
    definition.context_type = Some(context_type);
    let mut builder = FunctionBuilder::new(signature_id, definition);
    builder.set_runtime(true);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn store_builder() -> SemanticStoresBuilder {
    SemanticStoreOwner::new().snapshot().builder()
}

fn make_image(
    stores: SemanticStoresImage,
    functions: impl IntoIterator<Item = impl Borrow<Function>>,
) -> FrozenSemanticImage {
    FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        functions,
    )
    .unwrap()
}

fn make_graph(
    first: (ExecutableBodyKey, Function),
    second: Option<(ExecutableBodyKey, Function)>,
    roots: BTreeSet<ExecutableBodyKey>,
) -> ExecutableGraph {
    let mut functions = BTreeMap::from([first]);
    if let Some(second) = second {
        functions.insert(second.0, second.1);
    }
    ExecutableGraph::new(functions, BTreeMap::new(), BTreeMap::new(), roots).unwrap()
}

fn empty_graph() -> ExecutableGraph {
    ExecutableGraph::new(
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::new(),
    )
    .unwrap()
}

fn empty_native_inputs(data_image: Option<jai_semantic_model::DataImage>) -> NativeEmissionInputs {
    NativeEmissionInputs::new(
        data_image,
        BTreeMap::new(),
        BTreeMap::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::new(),
        jai_semantic_model::OutputProjectionBuilder::new(&jai_semantic_model::FrozenTarget::of(
            jai_semantic_model::Target::LinuxX64,
        ))
        .finish(),
    )
}

#[test]
fn callable_relocation_requires_the_exact_pack_descriptor() {
    use jai_semantic_model::{
        CallingConvention, PrimitiveType, ProcedureParameter, ProcedureParameterPolicy,
    };

    let mut stores = store_builder();
    let element = stores.types.intern(Type::Primitive(PrimitiveType::S32));
    let view = stores.types.intern(Type::ArrayView { element });
    let other = stores.types.intern(Type::Primitive(PrimitiveType::S64));
    let wrong_view = stores.types.intern(Type::ArrayView { element: other });
    let source = stores.types.intern(Type::Procedure {
        parameters: vec![ProcedureParameter {
            name: None,
            ty: element,
            default_source: None,
            using: false,
            policy: ProcedureParameterPolicy::Runtime,
        }],
        returns: vec![],
        return_names: vec![],
        directives: Default::default(),
        must_returns: vec![],
        generic_parameters: vec![],
        calling_convention: CallingConvention::Jai,
        context: false,
        variadic_parameter: Some(0),
        specialization_key: vec![],
    });
    let image = FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        [],
        [],
        FrozenSemanticRoots::from_type_ids([wrong_view]).with_native_callable_signatures([source]),
        std::iter::empty::<Function>(),
    )
    .unwrap();
    for (parameter, variadic, expected) in [
        (view, false, true),
        (element, false, false),
        (wrong_view, false, false),
        (view, true, false),
    ] {
        let actual = ExecutableSignature {
            parameters: vec![parameter],
            variadic,
            ..signature()
        };
        assert_eq!(
            native_inputs::external_signature_matches(&image, source, &actual),
            expected
        );
        assert_eq!(
            image.matches_callable_signature(source, &image, &actual),
            expected
        );
    }
}

#[test]
fn native_foreign_relocations_keep_distinct_libraries_but_require_one_symbol_abi() {
    use jai_semantic_model::{
        CallingConvention, DataImage, DataImageAllocation, DataImageAllocationOrigin,
        DataImageRelocation, DataImageRelocationTarget, DataImageRoot, LinkerLibraryIdentity,
        PrimitiveType, ResolvedLibraryRequest,
    };

    for (label, second_result, accepted) in [
        ("same ABI", PrimitiveType::S32, true),
        ("different ABI", PrimitiveType::S64, false),
    ] {
        let mut stores = store_builder();
        let mut roots = Vec::new();
        let mut relocations = Vec::new();
        let mut allocations = Vec::new();
        let mut bindings = BTreeMap::new();
        for (index, result) in [PrimitiveType::S32, second_result].into_iter().enumerate() {
            let result = stores.types.intern(Type::Primitive(result));
            let ty = stores.types.intern(Type::Procedure {
                parameters: Vec::new(),
                returns: vec![result],
                return_names: vec![None],
                directives: Default::default(),
                must_returns: vec![false],
                generic_parameters: Vec::new(),
                calling_convention: CallingConvention::C,
                context: false,
                variadic_parameter: None,
                specialization_key: Vec::new(),
            });
            let callable = key(stores.universe_id(), index as u32, ExecutableStage::Runtime)
                .callable_identity()
                .unwrap();
            let jai_semantic_model::ExecutableCallableOrigin::Declaration { provider, .. } =
                &callable.origin
            else {
                unreachable!()
            };
            let provider = *provider;
            let offset = index as u64 * 8;
            let root = format!("callback_{index}");
            roots.push(DataImageRoot {
                one_past: false,
                symbol: root.clone(),
                ty,
                offset,
            });
            allocations.push(DataImageAllocation {
                carrier: None,
                symbol: root,
                offset,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::ImageOwned,
            });
            relocations.push(DataImageRelocation {
                offset,
                target: DataImageRelocationTarget::Function("shared_probe".into()),
                addend: 0,
                callable: Some(callable),
                callable_signature: Some(ty),
            });
            bindings.insert(
                NativeDataSite::ImageRelocation { index },
                NativeFunctionTarget::External(Box::new(NativeForeignAddress {
                    provider,
                    symbol: "shared_probe".into(),
                    signature: ExecutableSignature {
                        parameters: Vec::new(),
                        returns: vec![result],
                        calling_convention: ExecutableCallingConvention::C,
                        context_type: None,
                        variadic: false,
                        compile_time_only: false,
                    },
                    library: Some(ResolvedLibraryRequest::External(
                        LinkerLibraryIdentity::LogicalName(format!("provider_{index}")),
                    )),
                })),
            );
        }
        let data = DataImage {
            bytes: vec![0; 16],
            roots,
            allocations,
            relocations,
        };
        let stores = stores.finish();
        let universe = stores.universe_id();
        let target = TargetSpec::linux_x86_64();
        let image = FrozenSemanticImage::from_functions_with_roots(
            stores,
            target,
            MetadataOwnerId(1),
            [],
            [],
            crate::FrozenSemanticRoots::from_data_image(&data),
            std::iter::empty::<Function>(),
        )
        .unwrap();
        let native_inputs = NativeEmissionInputs::new(
            Some(data),
            BTreeMap::new(),
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
            bindings,
            jai_semantic_model::OutputProjectionBuilder::new(
                &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
            )
            .finish(),
        );
        let result = CertifiedJirProgram::seal(
            empty_graph(),
            image,
            JirRootKind::Artifact,
            JirCertificationIdentity {
                universe,
                target,
                execution_owner: MetadataOwnerId(1),
            },
            JirCapabilitySet::llvm(),
            Some(native_inputs),
        );
        if accepted {
            let program = result.expect(label);
            let inputs = program.native_inputs().unwrap();
            let libraries = inputs
                .function_relocations()
                .values()
                .map(|target| {
                    let NativeFunctionTarget::External(address) = target else {
                        panic!("external relocation");
                    };
                    address.library.clone()
                })
                .collect::<BTreeSet<_>>();
            assert_eq!(libraries.len(), 2, "{label}");
        } else {
            let errors = result.expect_err(label);
            assert!(
                errors.iter().any(|error| matches!(
                    &error.kind,
                    VerifyErrorKind::ExecutableGraph { message }
                        if message.contains("external data symbol `shared_probe`")
                            && message.contains("conflicting signatures")
                )),
                "{label}: {errors:?}"
            );
        }
    }
}

fn seal_program(
    graph: ExecutableGraph,
    image: FrozenSemanticImage,
    entry: ExecutableBodyKey,
    capabilities: JirCapabilitySet,
) -> Result<CertifiedJirProgram, Vec<VerifyError>> {
    CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Program {
            entry: entry.clone(),
        },
        JirCertificationIdentity {
            universe: entry.universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        capabilities,
        None,
    )
}

#[test]
fn a_modify_consumer_requires_the_complete_hook_signature() {
    let stores = store_builder().finish();
    let entry = key(stores.universe_id(), 1, ExecutableStage::CompileTime);
    let mut body = function(SignatureId(1), false);
    body.flags.ctfe_result_use = Some(CtfeResultUse::Modify);
    let image = make_image(stores, [&body]);
    let graph = make_graph((entry.clone(), body), None, BTreeSet::from([entry.clone()]));
    let errors =
        seal_program(graph, image, entry, JirCapabilitySet::compile_time_vm()).unwrap_err();
    assert!(
        errors.iter().any(|e| e
            .to_string()
            .contains("invalid compile-time result consumer")),
        "{errors:?}"
    );
}

fn direct_caller(id: SignatureId, target_signature: SignatureId) -> (Function, InstId) {
    let mut builder = FunctionBuilder::new(id, signature());
    builder.register_signature(target_signature, signature());
    let entry = builder.create_block();
    let instruction = InstId(builder.instruction_count() as u32);
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "missing".into(),
                signature: target_signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    (builder.finish().unwrap(), instruction)
}

fn foreign_callback_library(
    universe: SemanticUniverseId,
    signature: ExecutableSignature,
) -> ForeignProcedureLibrary {
    use jai_base::FileId;
    use jai_semantic_model::{
        ExecutableSourceIdentity, LinkerLibraryIdentity, ResolvedLibraryRequest,
        SelectedForeignLibrary, SelectedForeignProvider,
    };

    let file = FileId(7100);
    let owner = jai_test_support::standalone_owner(file);
    let bytes: Arc<[u8]> = Arc::from(&b"foreign_callback :: () #foreign libc;\n"[..]);
    let source_file = jai_base::SourceFile {
        id: file,
        path: "indirect-call.jai".into(),
        kind: jai_base::SourceKind::Physical,
        revision: SourceRevision(1),
        lines: jai_base::LineIndex::new(&bytes),
        source: bytes,
        origin: None,
    };
    let source = Arc::new(jai_base::SourceOriginSnapshot::new(
        owner.instance_fingerprint,
        source_file,
        &[],
    ));
    let declaration = ExecutableProviderDeclaration {
        source: ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: owner.unit,
                instance: owner.instance_fingerprint,
            }),
            revision: SourceRevision(1),
        },
        declaration_slot: 1,
        declaration_fingerprint: [71; 32],
    };
    let library = SelectedForeignLibrary::select(
        universe,
        declaration,
        Arc::clone(&source),
        None,
        ResolvedLibraryRequest::External(LinkerLibraryIdentity::LogicalName("libc".into())),
    )
    .expect("select fixture library");
    let provider = SelectedForeignProvider::select(
        universe,
        declaration,
        jai_semantic_model::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                owner.unit,
                jai_semantic_model::FileNamespaceId::Instance(owner.instance_fingerprint),
            )),
            owner.file,
        )
        .issue()
        .expect("test source has an available declaration identity")
        .declaration(),
        source,
        signature,
        library,
        "foreign_callback",
    )
    .expect("select fixture procedure");
    ForeignProcedureLibrary {
        binding: provider.bind_reference(),
        declaration: None,
    }
}

#[test]
fn sealing_keeps_a_foreign_callback_indirect_in_its_helper() {
    let mut stores = store_builder();
    let callback_type = stores.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let stores = stores.finish();
    let entry = key(stores.universe_id(), 31, ExecutableStage::CompileTime);
    let helper_key = key(stores.universe_id(), 32, ExecutableStage::CompileTime);
    let mut helper_signature = signature();
    helper_signature.parameters.push(callback_type);
    let mut callback_signature = signature();
    callback_signature.calling_convention = ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(32), helper_signature.clone());
    builder.set_runtime(false);
    builder.register_signature(SignatureId(33), callback_signature.clone());
    let block = builder.create_block();
    let callback = builder
        .add_block_parameter(block, callback_type, ValueClass::Runtime)
        .unwrap();
    let indirect = InstId(builder.instruction_count() as u32);
    builder
        .append_call(
            block,
            Callee::Indirect {
                value: callback,
                signature: SignatureId(33),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let helper = builder.finish().unwrap();

    let mut caller = FunctionBuilder::new(SignatureId(31), signature());
    caller.set_runtime(false);
    caller.register_signature(SignatureId(32), helper_signature);
    caller.register_signature(SignatureId(33), callback_signature.clone());
    let caller_block = caller.create_block();
    let reference_site = ExecutableInstructionSite::new(entry.clone(), InstId(0));
    let reference = caller
        .append_function_ref(
            caller_block,
            callback_type,
            "foreign_callback",
            SignatureId(33),
            Some(foreign_callback_library(
                stores.universe_id(),
                callback_signature,
            )),
            None,
        )
        .unwrap();
    let direct_site = ExecutableInstructionSite::new(entry.clone(), InstId(1));
    caller
        .append_call(
            caller_block,
            Callee::Direct {
                symbol: "invoke".into(),
                signature: SignatureId(32),
            },
            vec![reference],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller
        .set_terminator(
            caller_block,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let helper_target = DirectCallTarget::Body(helper_key.clone());
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (entry.clone(), caller.finish().unwrap()),
            (helper_key.clone(), helper.clone()),
        ]),
        BTreeMap::from([(direct_site.clone(), helper_target.clone())]),
        BTreeMap::from([(reference_site.clone(), FunctionRefTarget::External)]),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    let image = FrozenSemanticImage::from_graph_with_roots(
        stores.clone(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        [],
        [],
        FrozenSemanticRoots::default(),
        &graph,
    )
    .unwrap();
    let program = seal_program(
        graph,
        image,
        entry.clone(),
        JirCapabilitySet::compile_time_vm(),
    )
    .unwrap();
    assert!(program.image().layout_uses_for(program.graph()).is_some());
    assert_eq!(
        program.graph().direct_call_target(&direct_site),
        Some(&helper_target)
    );
    let activation = program.native_activation_input(&entry).unwrap();
    let [selected] = activation.uses() else {
        panic!("expected one selected reference, not a named call in the helper");
    };
    assert_eq!(
        selected.site(),
        &ForeignUseSite::Instruction(reference_site)
    );
    assert!(
        program
            .effects(&entry)
            .unwrap()
            .contains(Effect::ForeignCall)
    );
    assert!(
        program
            .effects(&entry)
            .unwrap()
            .contains(Effect::IndirectCall)
    );

    // The same exact helper can also be the entry of a separate product,
    // where its callback arrives as an argument rather than from this caller.
    let sibling_graph = make_graph(
        (helper_key.clone(), helper),
        None,
        BTreeSet::from([helper_key.clone()]),
    );
    let sibling_image = make_image(stores, sibling_graph.functions().map(|(_, body)| body));
    let sibling = seal_program(
        sibling_graph,
        sibling_image,
        helper_key.clone(),
        JirCapabilitySet::compile_time_vm(),
    )
    .unwrap();
    assert_ne!(program.incarnation(), sibling.incarnation());
    for product in [&program, &sibling] {
        let sealed = product.certified_function(&helper_key).unwrap();
        let [instruction] = sealed.instructions.as_slice() else {
            panic!("sealing changed the helper instructions");
        };
        assert_eq!(instruction.id, indirect);
        assert!(matches!(
            &instruction.kind,
            InstructionKind::Call {
                callee: Callee::Indirect { value, signature: SignatureId(33) }, ..
            } if *value == callback
        ));
        let [sealed_block] = sealed.blocks.as_slice() else {
            panic!("sealing split the helper block");
        };
        assert_eq!(sealed_block.instructions.as_slice(), [indirect]);
        assert!(matches!(
            sealed_block.terminator,
            Some(Terminator::Return { .. })
        ));
        assert!(sealed.effects().effects.iter().eq([Effect::IndirectCall]));
        assert!(sealed.selected_foreign_uses().is_empty());
    }
    let requirements = sibling.graph().execution_requirements(&helper_key).unwrap();
    assert_eq!(
        requirements.coordination,
        CoordinationRequirement::Coordinator
    );
    assert_eq!(
        requirements.native_service,
        NativeServiceRequirement::Required
    );
}

#[test]
fn empty_artifact_seals_without_creating_a_runnable_entry() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let target = TargetSpec::linux_x86_64();
    let image = FrozenSemanticImage::from_functions(
        stores,
        target,
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        std::iter::empty::<&Function>(),
    )
    .unwrap();

    let artifact = CertifiedJirProgram::seal(
        empty_graph(),
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target,
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::llvm(),
        Some(empty_native_inputs(None)),
    )
    .unwrap();

    assert!(artifact.graph().functions().next().is_none());
    assert!(artifact.graph().roots().next().is_none());
    assert_eq!(artifact.root_kind(), &JirRootKind::Artifact);
    assert!(artifact.runnable().is_none());
    assert!(artifact.effects.is_empty());
    assert!(artifact.abi_plans.is_empty());
}

#[test]
fn native_image_roots_require_the_exact_physical_allocation_extent() {
    for (label, empty, allocation_size, accepted) in [
        ("empty root", true, 1, true),
        ("empty root without storage", true, 0, false),
        ("oversized empty root", true, 2, false),
        ("scalar root", false, 8, true),
        ("scalar root without storage", false, 0, false),
        ("undersized scalar root", false, 7, false),
        ("oversized scalar root", false, 9, false),
    ] {
        let mut stores = store_builder();
        let scalar = stores
            .types
            .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
        let ty = if empty {
            stores.types.intern(Type::FixedArray {
                element: scalar,
                length: 0,
            })
        } else {
            scalar
        };
        let data_image = jai_semantic_model::DataImage {
            bytes: vec![0; allocation_size.max(1) as usize],
            roots: vec![jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "root".into(),
                ty,
                offset: 0,
            }],
            allocations: vec![jai_semantic_model::DataImageAllocation {
                carrier: None,
                symbol: "root".into(),
                offset: 0,
                size: allocation_size,
                align: 8,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            }],
            relocations: Vec::new(),
        };
        let stores = stores.finish();
        let universe = stores.universe_id();
        let target = TargetSpec::linux_x86_64();
        let image = FrozenSemanticImage::from_functions_with_roots(
            stores,
            target,
            MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            crate::FrozenSemanticRoots::from_data_image(&data_image),
            std::iter::empty::<&Function>(),
        )
        .unwrap();
        let result = CertifiedJirProgram::seal(
            empty_graph(),
            image,
            JirRootKind::Artifact,
            JirCertificationIdentity {
                universe,
                target,
                execution_owner: MetadataOwnerId(1),
            },
            JirCapabilitySet::llvm(),
            Some(empty_native_inputs(Some(data_image))),
        );
        if accepted {
            result.expect(label);
        } else {
            let errors = result.expect_err(label);
            assert!(
                errors.iter().any(|error| matches!(
                    &error.kind,
                    VerifyErrorKind::ExecutableGraph { message }
                        if message.contains("native data image root `root` has allocation size")
                )),
                "{label}: {errors:?}"
            );
        }
    }
}

#[test]
fn artifact_with_a_vm_capable_body_still_refuses_a_vm_entry() {
    let stores = store_builder();
    let mut body = FunctionBuilder::new(SignatureId(17), signature());
    body.set_runtime(true);
    let block = body.create_block();
    body.set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let body = body.finish().unwrap();
    let stores = stores.finish();
    let universe = stores.universe_id();
    let body_key = key(universe, 17, ExecutableStage::Runtime);
    let image = make_image(stores, [&body]);
    let graph = make_graph(
        (body_key.clone(), body),
        None,
        BTreeSet::from([body_key.clone()]),
    );
    let inputs = NativeEmissionInputs::new(
        None,
        BTreeMap::new(),
        BTreeMap::from([(body_key.clone(), "artifact_body".into())]),
        vec![body_key],
        Vec::new(),
        BTreeMap::new(),
        jai_semantic_model::OutputProjectionBuilder::new(&jai_semantic_model::FrozenTarget::of(
            jai_semantic_model::Target::LinuxX64,
        ))
        .finish(),
    );
    let capabilities = JirCapabilitySet::llvm().with(JirCapability::Vm);
    let mut duplicate_order = inputs.clone();
    duplicate_order
        .body_order
        .push(duplicate_order.body_order[0].clone());
    let error = CertifiedJirProgram::seal(
        graph.clone(),
        image.clone(),
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        capabilities,
        Some(duplicate_order),
    )
    .expect_err("duplicate body selections must not certify");
    assert!(
        format!("{error:?}")
            .contains("native body order must select every executable body exactly once")
    );
    let artifact = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        capabilities,
        Some(inputs),
    )
    .unwrap();

    assert!(artifact.capabilities().contains(JirCapability::Vm));
    assert!(artifact.graph().functions().next().is_some());
    assert!(artifact.runnable().is_none());
}

#[test]
fn empty_artifact_authenticates_universe_independently_of_its_image() {
    let stores = store_builder().finish();
    let target = TargetSpec::linux_x86_64();
    let image = FrozenSemanticImage::from_functions(
        stores,
        target,
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    let errors = CertifiedJirProgram::seal(
        empty_graph(),
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe: SemanticUniverseId::fresh(),
            target,
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::llvm(),
        Some(empty_native_inputs(None)),
    )
    .unwrap_err();
    assert!(errors.iter().any(|error| {
        matches!(
            &error.kind,
            VerifyErrorKind::ExecutableGraph { message }
                if message.contains("frozen semantic image does not match")
        )
    }));
}

#[test]
fn empty_artifact_authenticates_target_independently_of_its_image() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let image = FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    let errors = CertifiedJirProgram::seal(
        empty_graph(),
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target: TargetSpec::windows_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::llvm(),
        Some(empty_native_inputs(None)),
    )
    .unwrap_err();
    assert!(errors.iter().any(|error| {
        matches!(
            &error.kind,
            VerifyErrorKind::ExecutableGraph { message }
                if message.contains("frozen semantic image does not match")
        )
    }));
}

#[test]
fn empty_artifact_authenticates_metadata_owner_independently_of_its_image() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let target = TargetSpec::linux_x86_64();
    let image = FrozenSemanticImage::from_functions(
        stores,
        target,
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    let errors = CertifiedJirProgram::seal(
        empty_graph(),
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target,
            execution_owner: MetadataOwnerId(2),
        },
        JirCapabilitySet::llvm(),
        Some(empty_native_inputs(None)),
    )
    .unwrap_err();
    assert!(errors.iter().any(|error| {
        matches!(
            &error.kind,
            VerifyErrorKind::ExecutableGraph { message }
                if message.contains("frozen semantic image does not match")
        )
    }));
}

#[test]
fn empty_artifact_requires_a_native_executor_even_when_vm_is_available() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let target = TargetSpec::linux_x86_64();
    let image = FrozenSemanticImage::from_functions(
        stores,
        target,
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    let errors = CertifiedJirProgram::seal(
        empty_graph(),
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target,
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::runtime_vm().with(JirCapability::NativeOutput),
        Some(empty_native_inputs(None)),
    )
    .unwrap_err();
    assert!(errors.iter().any(|error| {
        matches!(
            &error.kind,
            VerifyErrorKind::ExecutableGraph { message }
                if message.contains("native executor")
        )
    }));
}

#[path = "tests/abi.rs"]
mod abi;

#[path = "tests/identity.rs"]
mod identity;
