use jai_semantic_model::{FrozenTarget, SemanticFingerprint, SemanticUniverseId, Target};

use super::*;
#[test]
fn callable_data_references_carry_transitive_effects_and_execution_requirements() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let message_type = owner.intern_type(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let entry = key(universe, 821, ExecutableStage::CompileTime);
    let stored = key(universe, 822, ExecutableStage::CompileTime);
    let nested = key(universe, 823, ExecutableStage::CompileTime);
    let unrelated = key(universe, 824, ExecutableStage::CompileTime);
    let waiting = compiler_message_wait_function(SignatureId(823), message_type);
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (entry.clone(), empty_function(SignatureId(821), false)),
            (stored.clone(), empty_function(SignatureId(822), false)),
            (nested.clone(), waiting),
            (unrelated.clone(), empty_function(SignatureId(824), false)),
        ]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap()
    .with_data_references(BTreeMap::from([
        (entry.clone(), BTreeSet::from([stored.clone()])),
        (stored.clone(), BTreeSet::from([nested.clone()])),
    ]))
    .unwrap();
    assert_eq!(
        graph.reachable(),
        BTreeSet::from([entry.clone(), stored, nested])
    );
    assert_eq!(
        graph.execution_requirements(&entry).unwrap().coordination,
        CoordinationRequirement::Coordinator
    );
    let effects = EffectSummary::for_executable_graph(&graph);
    assert!(effects[&entry].contains(Effect::CompileTimeMutation));
    assert!(!effects[&unrelated].contains(Effect::CompileTimeMutation));
}

#[test]
fn certified_data_references_keep_original_program_effects_for_equal_body_keys() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let message_type = owner.intern_type(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let entry = key(universe, 831, ExecutableStage::CompileTime);
    let stored = key(universe, 832, ExecutableStage::CompileTime);
    let waiting = compiler_message_wait_function(SignatureId(832), message_type);
    let seal = |function| {
        let graph = ExecutableGraph::new(
            BTreeMap::from([(stored.clone(), function)]),
            BTreeMap::new(),
            BTreeMap::new(),
            BTreeSet::from([stored.clone()]),
        )
        .unwrap();
        let target = TargetSpec::linux_x86_64();
        let image = FrozenSemanticImage::from_functions(
            owner.snapshot(),
            target,
            MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            graph.functions().map(|(_, body)| body),
        )
        .unwrap();
        std::sync::Arc::new(
            CertifiedJirProgram::seal(
                graph,
                image,
                JirRootKind::Program {
                    entry: stored.clone(),
                },
                JirCertificationIdentity {
                    universe,
                    target,
                    execution_owner: MetadataOwnerId(1),
                },
                JirCapabilitySet::compile_time_vm(),
                None,
            )
            .unwrap(),
        )
    };
    let original = seal(waiting);
    let later = seal(empty_function(SignatureId(832), false));
    let original_reference = CertifiedDataReference::new(original.clone(), stored.clone()).unwrap();
    let later_reference = CertifiedDataReference::new(later, stored.clone()).unwrap();
    assert_ne!(original_reference, later_reference);
    let issuer = CallableBodyIssuer::default();
    let issuance = issuer.certify(original_reference.clone());
    assert!(issuance.authenticates(&original_reference, &issuer));
    assert!(!issuance.authenticates(&later_reference, &issuer));
    assert!(!issuance.authenticates(&original_reference, &CallableBodyIssuer::default()));
    for (reference, coordination, mutation) in [
        (
            original_reference,
            CoordinationRequirement::Coordinator,
            true,
        ),
        (later_reference, CoordinationRequirement::Synchronous, false),
    ] {
        let graph = ExecutableGraph::new(
            BTreeMap::from([(entry.clone(), empty_function(SignatureId(831), false))]),
            BTreeMap::new(),
            BTreeMap::new(),
            BTreeSet::from([entry.clone()]),
        )
        .unwrap()
        .with_certified_data_references(BTreeMap::from([(entry.clone(), vec![reference.clone()])]))
        .unwrap();
        assert!(
            graph.function(&stored).is_none(),
            "the original body is not copied into the consumer"
        );
        assert_eq!(
            graph.execution_requirements(&entry).unwrap().coordination,
            coordination
        );
        assert_eq!(
            EffectSummary::for_executable_graph(&graph)[&entry]
                .contains(Effect::CompileTimeMutation),
            mutation
        );
        assert!(std::sync::Arc::ptr_eq(
            graph
                .certified_data_references()
                .next()
                .unwrap()
                .1
                .program(),
            reference.program(),
        ));
    }
    assert!(CertifiedDataReference::new(original, entry).is_err());
}

#[test]
fn callable_data_references_refuse_missing_and_cross_stage_targets() {
    let universe = SemanticUniverseId::fresh();
    let entry = key(universe, 825, ExecutableStage::CompileTime);
    let target = key(universe, 826, ExecutableStage::Runtime);
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (entry.clone(), empty_function(SignatureId(825), false)),
            (target.clone(), empty_function(SignatureId(826), true)),
        ]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    for target in [target, key(universe, 827, ExecutableStage::CompileTime)] {
        assert!(matches!(
            graph.clone().with_data_references(BTreeMap::from([(entry.clone(), BTreeSet::from([target.clone()]))])),
            Err(errors) if errors.iter().any(|error| matches!(error, ExecutableGraphError::InvalidDataReference { caller, target: rejected } if caller == &entry && rejected == &target))
        ));
    }
}

fn key(universe: SemanticUniverseId, slot: u32, stage: ExecutableStage) -> ExecutableBodyKey {
    let source = ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: jai_base::UnitId(71),
            instance: jai_base::UnitInstanceFingerprint([slot as u8; 32]),
        }),
        revision: jai_base::SourceRevision(1),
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

fn empty_function(id: SignatureId, runtime: bool) -> Function {
    let mut builder = FunctionBuilder::new(id, signature());
    builder.set_runtime(runtime);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn compiler_message_wait_function(
    id: SignatureId,
    result_type: jai_semantic_model::TypeId,
) -> Function {
    let mut builder = FunctionBuilder::new(id, signature());
    builder.set_runtime(false);
    let entry = builder.create_block();
    builder
        .append_compile_time_value(
            entry,
            result_type,
            CompileTimeOp::CompilerWaitForMessage,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn execution_requirements_follow_reachable_control_flow() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let message_type = owner.intern_type(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let entry = key(universe, 801, ExecutableStage::CompileTime);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(entry.clone(), empty_function(SignatureId(801), false))]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph.execution_requirements(&entry).unwrap(),
        ExecutionRequirements {
            coordination: CoordinationRequirement::Synchronous,
            native_service: NativeServiceRequirement::None,
        }
    );

    let waiting = compiler_message_wait_function(SignatureId(802), message_type);
    let waiting_key = key(universe, 802, ExecutableStage::CompileTime);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(waiting_key.clone(), waiting)]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([waiting_key.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph.execution_requirements(&waiting_key).unwrap(),
        ExecutionRequirements {
            coordination: CoordinationRequirement::Coordinator,
            native_service: NativeServiceRequirement::None,
        }
    );
}

#[test]
fn execution_requirements_follow_exact_direct_edges() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let message_type = owner.intern_type(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let caller_key = key(universe, 811, ExecutableStage::CompileTime);
    let callee_key = key(universe, 812, ExecutableStage::CompileTime);
    let (mut caller, call) = direct_caller(SignatureId(811), SignatureId(812));
    caller.flags.runtime = false;
    let callee = compiler_message_wait_function(SignatureId(812), message_type);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller), (callee_key.clone(), callee)]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(caller_key.clone(), call),
            DirectCallTarget::Body(callee_key),
        )]),
        BTreeMap::new(),
        BTreeSet::from([caller_key.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph
            .execution_requirements(&caller_key)
            .unwrap()
            .coordination,
        CoordinationRequirement::Coordinator
    );
}

#[test]
fn indirect_call_requirements_include_the_native_service_boundary() {
    let universe = SemanticUniverseId::fresh();
    let entry = key(universe, 813, ExecutableStage::CompileTime);
    let foreign_target = key(universe, 814, ExecutableStage::CompileTime);
    let foreign_signature = SignatureId(813);
    let mut foreign_signature_shape = signature();
    foreign_signature_shape.calling_convention = ExecutableCallingConvention::C;

    let mut builder = FunctionBuilder::new(SignatureId(813), signature());
    builder.set_runtime(false);
    builder.register_signature(foreign_signature, foreign_signature_shape.clone());
    let block = builder.create_block();
    let pointer = builder
        .append_function_ref(
            block,
            TypeId(1),
            "foreign_callback",
            foreign_signature,
            None,
            None,
        )
        .unwrap();
    builder
        .append_call(
            block,
            Callee::Indirect {
                value: pointer,
                signature: foreign_signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let function_ref = function
        .instructions
        .iter()
        .find(|instruction| matches!(instruction.kind, InstructionKind::FunctionRef { .. }))
        .unwrap()
        .id;
    let mut foreign_builder = FunctionBuilder::new(SignatureId(814), foreign_signature_shape);
    foreign_builder.set_runtime(false);
    let foreign_entry = foreign_builder.create_block();
    foreign_builder
        .set_terminator(
            foreign_entry,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let foreign_body = foreign_builder.finish().unwrap();
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (entry.clone(), function),
            (foreign_target.clone(), foreign_body),
        ]),
        BTreeMap::new(),
        BTreeMap::from([(
            ExecutableInstructionSite::new(entry.clone(), function_ref),
            FunctionRefTarget::Body(foreign_target),
        )]),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph.execution_requirements(&entry).unwrap(),
        ExecutionRequirements {
            coordination: CoordinationRequirement::Coordinator,
            native_service: NativeServiceRequirement::Required,
        }
    );
}

#[test]
fn execution_requirements_refuse_unclassified_external_calls() {
    let universe = SemanticUniverseId::fresh();
    let entry = key(universe, 815, ExecutableStage::CompileTime);
    let (mut function, instruction) = direct_caller(SignatureId(815), SignatureId(816));
    function.flags.runtime = false;
    let site = ExecutableInstructionSite::new(entry.clone(), instruction);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(entry.clone(), function)]),
        BTreeMap::from([(site.clone(), DirectCallTarget::External)]),
        BTreeMap::new(),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph.execution_requirements(&entry),
        Err(ExecutableGraphError::UnclassifiedExternalExecution { site })
    );
}

#[test]
fn custom_link_completion_requires_the_coordinator() {
    let universe = SemanticUniverseId::fresh();
    let entry = key(universe, 816, ExecutableStage::CompileTime);
    let mut entry_signature = signature();
    entry_signature.parameters = vec![TypeId(1), TypeId(2)];
    let mut builder = FunctionBuilder::new(SignatureId(816), entry_signature);
    builder.set_runtime(false);
    let block = builder.create_block();
    let workspace = builder
        .add_block_parameter(block, TypeId(1), ValueClass::Runtime)
        .unwrap();
    let exit_code = builder
        .add_block_parameter(block, TypeId(2), ValueClass::Runtime)
        .unwrap();
    builder
        .append_compile_time(
            block,
            CompileTimeOp::CompilerCustomLinkComplete {
                workspace,
                exit_code,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let graph = ExecutableGraph::new(
        BTreeMap::from([(entry.clone(), builder.finish().unwrap())]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([entry.clone()]),
    )
    .unwrap();
    assert_eq!(
        graph.execution_requirements(&entry).unwrap().coordination,
        CoordinationRequirement::Coordinator
    );
}

#[test]
fn entry_wrapper_output_identity_uses_issued_definitions_not_content() {
    let source = jai_semantic_model::ExecutableSourceIdentity {
        owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: jai_base::UnitId(37),
            instance: jai_base::UnitInstanceFingerprint([0x51; 32]),
        }),
        revision: jai_base::SourceRevision(79),
    };
    let wrapper = |definition, fingerprint| {
        ExecutableBodyKey::from(crate::ExecutableBodyIdentity {
            universe: SemanticUniverseId::fresh(),
            origin: ExecutableBodyOrigin::GeneratedEntryWrapper {
                source,
                declaration_slot: definition,
                declaration_fingerprint: fingerprint,
            },
            stage: ExecutableStage::CompileTime,
            specialization: None,
        })
    };
    assert_ne!(
        wrapper(13, [0xAB; 32])
            .output_origin_bytes()
            .expect("instantiated fixture has portable output identity"),
        wrapper(19, [0xAB; 32])
            .output_origin_bytes()
            .expect("instantiated fixture has portable output identity"),
        "equal generated bytes do not identify two issued definitions",
    );
    assert_eq!(
        wrapper(13, [0xAB; 32])
            .output_origin_bytes()
            .expect("instantiated fixture has portable output identity"),
        wrapper(13, [0xCD; 32])
            .output_origin_bytes()
            .expect("instantiated fixture has portable output identity"),
        "content validation is separate from a retained definition's identity",
    );
}

#[test]
fn private_template_callable_identity_round_trips_without_portable_output() {
    let universe = SemanticUniverseId::fresh();
    let physical = jai_base::UnitFingerprint([0x63; 32]);
    let first = jai_base::TemplateSourceOwnerIssuer.issue(physical);
    let second = jai_base::TemplateSourceOwnerIssuer.issue(physical);
    let template_body = |owner| {
        let mut identity = key(universe, 37, ExecutableStage::CompileTime)
            .identity()
            .clone();
        let ExecutableBodyOrigin::Declaration { provider, .. } = &mut identity.origin else {
            panic!("the fixture names a source declaration");
        };
        provider.source.owner = jai_base::SourceOwnerIdentity::Template(owner);
        ExecutableBodyKey::from(identity)
    };
    let body = template_body(first);
    let callable = body.callable_identity().unwrap();
    assert_eq!(
        ExecutableBodyKey::from_callable_identity(
            &callable,
            universe,
            ExecutableStage::CompileTime
        ),
        body,
    );
    assert_eq!(callable.origin.persistent_identity_bytes(), None);
    assert_eq!(body.output_origin_bytes(), None);
    assert_ne!(body, template_body(second));
}

#[test]
fn output_ordinals_and_names_ignore_discovery_order_local_keys_and_debug_text() {
    use jai_semantic_model::{
        AllocationIdentity, AllocationReferenceKey, FrozenTarget, NormalizedSpecialization,
        NormalizedValueKey, OutputReference, ProcedureSpecializationSlot, ReferenceValueKey,
        StorageKeyReference, StorageKeyRun, StorageValueKey, Target, ValueKeyDomain,
    };
    let prepare = |perturb: bool| {
        let universe = SemanticUniverseId::fresh();
        let local_key = |slot, local_unit| {
            let original = key(universe, slot, ExecutableStage::Runtime);
            let mut identity = original.identity().clone();
            let ExecutableBodyOrigin::Declaration { provider, .. } = &mut identity.origin else {
                unreachable!()
            };
            let jai_base::SourceOwnerIdentity::Instance(owner) = &mut provider.source.owner else {
                panic!("the fixture has an instantiated source");
            };
            owner.unit = jai_base::UnitId(local_unit);
            if perturb {
                provider.source.revision = jai_base::SourceRevision(901);
                provider.declaration_slot += 503;
            }
            ExecutableBodyKey::from(identity)
        };
        let first = local_key(13, if perturb { 79 } else { 37 });
        let second = local_key(47, if perturb { 37 } else { 79 });
        let first_born = AllocationIdentity::fresh().unwrap();
        let second_born = AllocationIdentity::fresh().unwrap();
        let (a, b) = if perturb {
            (second_born, first_born)
        } else {
            (first_born, second_born)
        };
        let normalized = |allocation| NormalizedValueKey {
            domain: ValueKeyDomain {
                universe,
                target: jai_semantic_model::TargetSpec::of(Target::LinuxX64),
            },
            ty: TypeId(if perturb { 903 } else { 507 }),
            storage: StorageValueKey::new(
                [StorageKeyRun::Reference {
                    group: 0,
                    source: 0,
                    length: 8,
                    initialized: true,
                }],
                &[StorageKeyReference {
                    interpretation: ReferenceValueKey::Storage(AllocationReferenceKey {
                        view_origin: None,
                        allocation,
                        displacement: -11,
                    }),
                    width: 8,
                }],
            )
            .unwrap(),
        };
        let first_value = normalized(a);
        let second_value = normalized(b);
        let (caller, call) = direct_caller(SignatureId(7), SignatureId(7));
        let graph = ExecutableGraph::new(
            BTreeMap::from([
                (second.clone(), empty_function(SignatureId(7), true)),
                (first.clone(), caller),
            ]),
            BTreeMap::from([(
                ExecutableInstructionSite::new(first.clone(), call),
                DirectCallTarget::Body(second.clone()),
            )]),
            BTreeMap::new(),
            BTreeSet::from([first.clone()]),
        )
        .unwrap();
        let original = graph.clone();
        let output = graph
            .prepare_output(
                &FrozenTarget::of(Target::LinuxX64),
                std::slice::from_ref(&first),
                |body, _, _| {
                    Ok::<_, ()>(
                        body.output_origin_bytes()
                            .expect("instantiated fixture has portable output identity"),
                    )
                },
                |body, builder, _| {
                    let mut identity = Vec::new();
                    if body != &first {
                        return Ok(identity);
                    }
                    let mut values = vec![
                        NormalizedSpecialization {
                            slot: ProcedureSpecializationSlot::Baked(3),
                            value: &first_value,
                        },
                        NormalizedSpecialization {
                            slot: ProcedureSpecializationSlot::Baked(7),
                            value: &second_value,
                        },
                    ];
                    if perturb {
                        values.reverse();
                    }
                    values.sort_by_key(|value| value.slot);
                    for value in values {
                        let specialization = builder
                            .append_specialization(
                                SemanticFingerprint::from_bytes(
                                    &body.output_origin_bytes().expect(
                                        "instantiated fixture has portable output identity",
                                    ),
                                ),
                                value,
                                |_, _| Ok(b"pointer".to_vec()),
                                |_, reference| match reference {
                                    ReferenceValueKey::Storage(reference) => {
                                        Ok(OutputReference::Allocation(*reference))
                                    },
                                    _ => Err(()),
                                },
                            )
                            .map_err(|_| ())?;
                        identity.extend_from_slice(&(specialization.len() as u64).to_le_bytes());
                        identity.extend_from_slice(&specialization);
                    }
                    Ok(identity)
                },
            )
            .unwrap();
        assert_eq!(graph, original);
        assert_eq!(
            output
                .projection()
                .reference(AllocationReferenceKey {
                    view_origin: None,
                    allocation: a,
                    displacement: -11,
                })
                .unwrap()
                .ordinal,
            0
        );
        assert_eq!(
            output
                .projection()
                .reference(AllocationReferenceKey {
                    view_origin: None,
                    allocation: b,
                    displacement: -11,
                })
                .unwrap()
                .ordinal,
            1
        );
        assert_eq!(output.body_order(), &[first.clone(), second.clone()]);
        let mut names = BTreeMap::from([
            (
                first.clone(),
                if perturb {
                    "entry$other-debug-label"
                } else {
                    "entry$old-label"
                }
                .into(),
            ),
            (second.clone(), "child$discovery-label".into()),
        ]);
        output.assign_names(&mut names).unwrap();
        let mut graph = graph;
        graph.assign_emission_names(&names).unwrap();
        let instruction = &graph.function(&first).unwrap().instructions[call.0 as usize];
        assert!(matches!(
            &instruction.kind,
            InstructionKind::Call { callee: Callee::Direct { symbol, .. }, .. }
                if symbol == &names[&second]
        ));
        let persisted = output
            .projection()
            .specialization_identity_bytes(
                NormalizedSpecialization {
                    slot: ProcedureSpecializationSlot::Baked(3),
                    value: &first_value,
                },
                |_| Ok::<_, ()>(b"pointer".to_vec()),
                |reference| match reference {
                    ReferenceValueKey::Storage(reference) => {
                        Ok(OutputReference::Allocation(*reference))
                    },
                    _ => Err(()),
                },
            )
            .unwrap();
        (
            output.projection().digest(),
            names[&first].clone(),
            names[&second].clone(),
            format!("{first:?}"),
            persisted,
        )
    };
    let first = prepare(false);
    let second = prepare(true);
    assert_eq!(first.0, second.0);
    assert_eq!(first.1, second.1);
    assert_eq!(first.2, second.2);
    let digest = first.0.to_hex().to_string();
    assert!(!first.1.contains(&digest));
    assert!(!first.2.contains(&digest));
    assert_ne!(first.3, second.3);
    assert_eq!(first.4, second.4);
}

#[test]
fn output_names_follow_the_whole_selected_graph_and_its_ordinals() {
    use jai_semantic_model::{
        FrozenTarget, NormalizedSpecialization, NormalizedValueKey, OutputReference,
        ProcedureSpecialization, ProcedureSpecializationSlot, ProcedureSpecializationValue,
        SemanticFingerprint, StorageKeyRun, StorageValueKey, Substitution, Target, ValueKeyDomain,
    };

    let universe = SemanticUniverseId::fresh();
    let target = FrozenTarget::of(Target::LinuxX64);
    let base = key(universe, 51, ExecutableStage::Runtime);
    let specialized = |provider_instance: u8, slot: u32, value: u8| {
        let mut identity = base.identity().clone();
        let ExecutableBodyOrigin::Declaration { provider, .. } = &mut identity.origin else {
            unreachable!()
        };
        let jai_base::SourceOwnerIdentity::Instance(owner) = &mut provider.source.owner else {
            panic!("the fixture has an instantiated source");
        };
        owner.instance.0 = [provider_instance; 32];
        identity.specialization = Some(ExecutableSpecialization {
            body_bindings: None,
            body_version: None,
            substitution: Substitution::new(Vec::new()).unwrap(),
            specialization: vec![ProcedureSpecialization {
                slot: ProcedureSpecializationSlot::Baked(slot),
                value: ProcedureSpecializationValue::Value(std::sync::Arc::new(
                    NormalizedValueKey {
                        domain: ValueKeyDomain {
                            universe,
                            target: jai_semantic_model::TargetSpec::of(Target::LinuxX64),
                        },
                        ty: TypeId(1),
                        storage: StorageValueKey::new([StorageKeyRun::Bytes(vec![value])], &[])
                            .unwrap(),
                    },
                )),
            }],
        });
        ExecutableBodyKey::from(identity)
    };
    let bodies = vec![
        specialized(0x31, 4, 17),
        specialized(0x31, 4, 18),
        specialized(0x31, 5, 17),
        specialized(0x32, 4, 17),
    ];
    let unrelated = key(universe, 93, ExecutableStage::Runtime);

    let prepare = |unrelated_first: Option<bool>| {
        let mut functions = bodies
            .iter()
            .cloned()
            .map(|body| (body, empty_function(SignatureId(7), true)))
            .collect::<BTreeMap<_, _>>();
        let mut roots = bodies.clone();
        if let Some(unrelated_first) = unrelated_first {
            functions.insert(unrelated.clone(), empty_function(SignatureId(7), true));
            if unrelated_first {
                roots.insert(0, unrelated.clone());
            } else {
                roots.push(unrelated.clone());
            }
        }
        let graph = ExecutableGraph::new(
            functions,
            BTreeMap::new(),
            BTreeMap::new(),
            roots.iter().cloned().collect(),
        )
        .unwrap();
        let output = graph
            .prepare_output(
                &target,
                &roots,
                |body, _, _| {
                    Ok::<_, ()>(
                        body.output_origin_bytes()
                            .expect("instantiated fixture has portable output identity"),
                    )
                },
                |body, builder, _| {
                    let mut identity = Vec::new();
                    if let Some(specialization) = &body.identity().specialization {
                        for selected in &specialization.specialization {
                            let ProcedureSpecializationValue::Value(value) = &selected.value else {
                                continue;
                            };
                            let projected = builder
                                .append_specialization(
                                    SemanticFingerprint::from_bytes(
                                        &body.output_origin_bytes().expect(
                                            "instantiated fixture has portable output identity",
                                        ),
                                    ),
                                    NormalizedSpecialization {
                                        slot: selected.slot,
                                        value,
                                    },
                                    |_, ty| Ok::<_, ()>(ty.0.to_le_bytes().to_vec()),
                                    |_, _| Ok::<_, ()>(OutputReference::Null),
                                )
                                .map_err(|_| ())?;
                            identity.extend_from_slice(&(projected.len() as u64).to_le_bytes());
                            identity.extend_from_slice(&projected);
                        }
                    }
                    Ok(identity)
                },
            )
            .unwrap();
        let mut names = bodies
            .iter()
            .cloned()
            .map(|body| (body, "generic$source".to_owned()))
            .collect::<BTreeMap<_, _>>();
        if unrelated_first.is_some() {
            names.insert(unrelated.clone(), "other$source".to_owned());
        }
        output.assign_names(&mut names).unwrap();
        (output.projection().digest(), names)
    };

    let first = prepare(None);
    let with_suffix = prepare(Some(false));
    let with_prefix = prepare(Some(true));
    assert_ne!(first.0, with_suffix.0);
    assert_ne!(first.0, with_prefix.0);
    for body in &bodies {
        assert_ne!(
            first.1[body], with_suffix.1[body],
            "the complete selected root set participates in internal names"
        );
        assert_ne!(
            first.1[body], with_prefix.1[body],
            "selected graph ordinal is part of internal linkage identity"
        );
    }
    let image_digest = first.0.to_hex().to_string();
    for (index, body) in bodies.iter().enumerate() {
        let name = &first.1[body];
        assert!(
            !name.contains(image_digest.as_str()),
            "internal names must not contain the whole image digest"
        );
        assert!(
            bodies[index + 1..]
                .iter()
                .all(|other| name != &first.1[other]),
            "provider instance, selected value, and formal slot distinguish names"
        );
    }
}

#[test]
fn body_names_include_the_selected_reference_graph() {
    let universe = SemanticUniverseId::fresh();
    let body = key(universe, 94, ExecutableStage::Runtime);
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(body.clone(), empty_function(SignatureId(7), true))]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([body.clone()]),
    )
    .unwrap();
    let name = |record: &[u8]| {
        graph
            .prepare_output(
                &target,
                std::slice::from_ref(&body),
                |body, _, _| Ok::<_, ()>(body.output_origin_bytes().unwrap()),
                |_, output, _| {
                    output.append_record(record);
                    // The reference ordinal is the same; only its selected
                    // backing graph record differs.
                    Ok::<_, ()>(vec![0])
                },
            )
            .unwrap()
            .symbol(&body, "selected")
            .unwrap()
    };
    assert_eq!(name(b"graph-one"), name(b"graph-one"));
    assert_ne!(name(b"graph-one"), name(b"graph-two"));
}

#[test]
fn output_origin_and_selected_values_share_the_same_code_correspondence() {
    use jai_codetree::{CodeNode, CodeNodeId, CodeNodeKind, CodeTree, CodeTreeStore};
    use jai_semantic_model::{CodeReferenceKey, CodeReferenceKind, OutputReference};

    let universe = SemanticUniverseId::fresh();
    let body = key(universe, 95, ExecutableStage::Runtime);
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(body.clone(), empty_function(SignatureId(8), true))]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([body.clone()]),
    )
    .unwrap();
    let mut node = CodeNode::unbound(CodeNodeId(0), CodeNodeKind::Ident);
    node.text = Some("actual".into());
    let tree = CodeTree::from_syntax(node.id, vec![node]).unwrap();
    let pin = CodeTreeStore::new().publish(tree).unwrap();
    let image = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
    let reference = CodeReferenceKey {
        graph: image.revision_identity(),
        node: pin.root,
        kind: CodeReferenceKind::Code,
    };
    graph
        .prepare_output(
            &target,
            std::slice::from_ref(&body),
            |_, output, _| {
                output
                    .prepare_code_node(
                        &pin,
                        pin.root,
                        |output| {
                            output.append_record(b"selected source");
                            Ok::<_, ()>(())
                        },
                        |output, node| {
                            output.append_record(node.text.as_deref().unwrap().as_bytes());
                            Ok::<_, ()>(())
                        },
                    )
                    .unwrap();
                let OutputReference::Code(bytes) = output.code_reference(&reference).unwrap()
                else {
                    panic!("the prepared root has a Code reference");
                };
                Ok::<_, ()>(bytes.into_vec())
            },
            |_, output, _| {
                let OutputReference::Code(bytes) = output.code_reference(&reference).unwrap()
                else {
                    panic!("selected values reuse the origin's Code correspondence");
                };
                Ok::<_, ()>(bytes.into_vec())
            },
        )
        .expect("origin and specialization are one selected output");
}

#[test]
fn appended_callable_roots_share_code_and_retry_as_one_attempt() {
    use jai_semantic_model::{OutputProjectionBuilder, OutputReference};

    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let target = TargetSpec::linux_x86_64();
    let first = key(universe, 811, ExecutableStage::CompileTime);
    let second = key(universe, 812, ExecutableStage::CompileTime);
    let third = key(universe, 813, ExecutableStage::CompileTime);
    let program = |body: &ExecutableBodyKey, signature| {
        let graph = ExecutableGraph::new(
            BTreeMap::from([(body.clone(), empty_function(SignatureId(signature), false))]),
            BTreeMap::new(),
            BTreeMap::new(),
            BTreeSet::from([body.clone()]),
        )
        .unwrap();
        let image = FrozenSemanticImage::from_functions(
            owner.snapshot(),
            target,
            MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            graph.functions().map(|(_, function)| function),
        )
        .unwrap();
        std::sync::Arc::new(
            CertifiedJirProgram::seal(
                graph,
                image,
                JirRootKind::Program {
                    entry: body.clone(),
                },
                JirCertificationIdentity {
                    universe,
                    target,
                    execution_owner: MetadataOwnerId(1),
                },
                JirCapabilitySet::compile_time_vm(),
                None,
            )
            .unwrap(),
        )
    };
    let first_program = program(&first, 811);
    let second_program = program(&second, 812);
    let third_program = program(&third, 813);
    let mut node = jai_codetree::CodeNode::unbound(
        jai_codetree::CodeNodeId(0),
        jai_codetree::CodeNodeKind::Ident,
    );
    node.text = Some("shared".into());
    let tree = jai_codetree::CodeTree::from_syntax(node.id, vec![node]).unwrap();
    let code = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
    let project = |refuse_second| {
        let attempt = crate::ExecutableOutputAppend::<()>::new();
        let mut output = OutputProjectionBuilder::new_exact(&FrozenTarget::of(Target::LinuxX64));
        for (program, body) in [(&first_program, &first), (&third_program, &third)] {
            let OutputReference::Procedure(reference) =
                attempt.select_program(program.clone(), body, ()).unwrap()
            else {
                panic!("selected body must produce a procedure reference");
            };
            output.append_record(&reference);
            attempt
                .append_pending(
                    &mut output,
                    |_, _, _| Ok(()),
                    |body, output, _| {
                        output
                            .prepare_code_node(
                                &code,
                                code.root,
                                |_| Ok::<_, ()>(()),
                                |output, _| {
                                    output.append_record(b"shared-code-body");
                                    let OutputReference::Procedure(reference) = attempt
                                        .select_program(second_program.clone(), &second, ())
                                        .map_err(|_| ())?
                                    else {
                                        return Err(());
                                    };
                                    output.append_record(&reference);
                                    Ok(())
                                },
                            )
                            .map_err(|_| ())?;
                        Ok(body.output_origin_bytes().unwrap())
                    },
                    |body, _, _| {
                        if refuse_second && body == &third {
                            Err(())
                        } else {
                            Ok(Vec::new())
                        }
                    },
                )
                .map_err(|_| ())?;
        }
        Ok::<_, ()>(output.finish())
    };
    assert!(project(true).is_err());
    let retried = project(false).unwrap();
    let clean = project(false).unwrap();
    assert_eq!(retried, clean);
    let material = retried.exact_material().unwrap();
    assert_eq!(
        material
            .windows(b"shared-code-body".len())
            .filter(|window| *window == b"shared-code-body")
            .count(),
        1
    );
}

#[test]
fn appended_callee_keeps_its_selecting_root_and_conflicts_are_not_missing() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let target = TargetSpec::linux_x86_64();
    let first = key(universe, 814, ExecutableStage::CompileTime);
    let helper = key(universe, 815, ExecutableStage::CompileTime);
    let later = key(universe, 816, ExecutableStage::CompileTime);
    let (mut caller, call) = direct_caller(SignatureId(814), SignatureId(815));
    caller.flags.runtime = false;
    let first_graph = ExecutableGraph::new(
        BTreeMap::from([
            (first.clone(), caller),
            (helper.clone(), empty_function(SignatureId(815), false)),
        ]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(first.clone(), call),
            DirectCallTarget::Body(helper.clone()),
        )]),
        BTreeMap::new(),
        BTreeSet::from([first.clone()]),
    )
    .unwrap();
    let single_graph = |body: &ExecutableBodyKey, signature| {
        ExecutableGraph::new(
            BTreeMap::from([(body.clone(), empty_function(SignatureId(signature), false))]),
            BTreeMap::new(),
            BTreeMap::new(),
            BTreeSet::from([body.clone()]),
        )
        .unwrap()
    };
    let seal = |graph: ExecutableGraph, entry: &ExecutableBodyKey| {
        let image = FrozenSemanticImage::from_functions(
            owner.snapshot(),
            target,
            MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            graph.functions().map(|(_, body)| body),
        )
        .unwrap();
        std::sync::Arc::new(
            CertifiedJirProgram::seal(
                graph,
                image,
                JirRootKind::Program {
                    entry: entry.clone(),
                },
                JirCertificationIdentity {
                    universe,
                    target,
                    execution_owner: MetadataOwnerId(1),
                },
                JirCapabilitySet::compile_time_vm(),
                None,
            )
            .unwrap(),
        )
    };
    let first_program = seal(first_graph, &first);
    let later_program = seal(single_graph(&later, 816), &later);
    let conflict_program = seal(single_graph(&first, 814), &first);
    let attempt = crate::ExecutableOutputAppend::<&'static str>::new();
    attempt
        .select_program(first_program.clone(), &first, "first root")
        .unwrap();
    assert!(matches!(
        attempt.select_program(conflict_program, &first, "conflicting root"),
        Err(crate::OutputBodySelectionError::Conflict(body)) if body == first
    ));

    let mut output =
        jai_semantic_model::OutputProjectionBuilder::new_exact(&FrozenTarget::of(Target::LinuxX64));
    let result = attempt.append_pending(
        &mut output,
        |_, _, _| Ok::<_, &'static str>(()),
        |body, _, selection| {
            if body == &first {
                attempt
                    .select_program(later_program.clone(), &later, "later root")
                    .unwrap();
            }
            if body == &helper {
                return Err(*selection.provenance());
            }
            Ok(Vec::new())
        },
        |_, _, _| Ok(Vec::new()),
    );
    assert!(matches!(
        result,
        Err(crate::OutputPreparationError::Origin { body, cause: "first root" })
            if body == helper
    ));
}

#[test]
fn output_origin_selects_an_actual_callable_and_its_instruction_closure() {
    let universe = SemanticUniverseId::fresh();
    let root = key(universe, 96, ExecutableStage::Runtime);
    let callable = key(universe, 97, ExecutableStage::Runtime);
    let dependency = key(universe, 98, ExecutableStage::Runtime);
    let missing = key(universe, 99, ExecutableStage::Runtime);
    let other_stage = key(universe, 99, ExecutableStage::CompileTime);
    let (caller, call) = direct_caller(SignatureId(9), SignatureId(9));
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (root.clone(), empty_function(SignatureId(9), true)),
            (callable.clone(), caller),
            (dependency.clone(), empty_function(SignatureId(9), true)),
            (other_stage.clone(), empty_function(SignatureId(9), false)),
        ]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(callable.clone(), call),
            DirectCallTarget::Body(dependency.clone()),
        )]),
        BTreeMap::new(),
        BTreeSet::from([root.clone(), other_stage.clone()]),
    )
    .unwrap();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let result = graph
        .prepare_output(
            &target,
            &[root.clone(), other_stage.clone()],
            |body, _, bodies| {
                if body == &root {
                    assert_eq!(
                        bodies.select(&missing),
                        Err(crate::OutputBodySelectionError::Missing(missing.clone()))
                    );
                    assert_eq!(
                        bodies.select(&other_stage),
                        Err(crate::OutputBodySelectionError::DifferentStage {
                            expected: ExecutableStage::Runtime,
                            body: other_stage.clone(),
                        })
                    );
                    assert_eq!(bodies.select(&callable).unwrap(), 2);
                }
                Ok::<_, ()>(body.output_origin_bytes().unwrap())
            },
            |_, _, _| Ok::<_, ()>(Vec::new()),
        )
        .expect("a selected origin retains its callable closure");
    assert!(result.symbol(&callable, "callable").is_some());
    assert!(result.symbol(&dependency, "dependency").is_some());
}

#[test]
fn output_retains_selected_origin_dependency_order() {
    let universe = SemanticUniverseId::fresh();
    let root = key(universe, 100, ExecutableStage::Runtime);
    let first = key(universe, 101, ExecutableStage::Runtime);
    let second = key(universe, 102, ExecutableStage::Runtime);
    let roots = vec![root.clone(), first.clone(), second.clone()];
    let graph = ExecutableGraph::new(
        roots
            .iter()
            .cloned()
            .map(|body| (body, empty_function(SignatureId(10), true)))
            .collect(),
        BTreeMap::new(),
        BTreeMap::new(),
        roots.iter().cloned().collect(),
    )
    .unwrap();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let name = |reverse| {
        let selected = if reverse {
            [&second, &first]
        } else {
            [&first, &second]
        };
        let output = graph
            .prepare_output(
                &target,
                &roots,
                |body, _, bodies| {
                    if body == &root {
                        for dependency in selected {
                            bodies.select(dependency).unwrap();
                        }
                    }
                    Ok::<_, ()>(body.output_origin_bytes().unwrap())
                },
                |_, _, _| Ok::<_, ()>(Vec::new()),
            )
            .unwrap();
        assert_eq!(output.body_order(), roots.as_slice());
        output.symbol(&root, "selected").unwrap()
    };
    assert_ne!(
        name(false),
        name(true),
        "ordered selected Code edges survive even for already-rooted bodies"
    );
}

#[test]
fn universe_mismatch_diagnostic_hides_process_local_ids() {
    let expected = SemanticUniverseId::fresh();
    let actual = SemanticUniverseId::fresh();
    let error = ExecutableGraphError::UniverseMismatch {
        site: None,
        expected,
        actual,
    };
    assert_eq!(
        error.to_string(),
        "executable graph contains bodies from different semantic universes"
    );
    let error = ExecutableGraphError::UniverseMismatch {
        site: Some(ExecutableInstructionSite::new(
            key(SemanticUniverseId::fresh(), 71, ExecutableStage::Runtime),
            InstId(17),
        )),
        expected,
        actual,
    };
    assert_eq!(
        error.to_string(),
        "executable graph contains bodies from different semantic universes at instruction 17"
    );
}

fn direct_caller(id: SignatureId, target_signature: SignatureId) -> (Function, InstId) {
    let mut builder = FunctionBuilder::new(id, signature());
    builder.register_signature(target_signature, signature());
    let entry = builder.create_block();
    let before = builder.instruction_count() as u32;
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "same-shape".into(),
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
    (builder.finish().unwrap(), InstId(before))
}

fn function_ref_body(id: SignatureId) -> (Function, InstId) {
    let mut builder = FunctionBuilder::new(id, signature());
    builder.register_signature(SignatureId(41), signature());
    let entry = builder.create_block();
    let instruction = InstId(builder.instruction_count() as u32);
    builder
        .append_function_ref(entry, TypeId(1), "ref", SignatureId(41), None, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    (builder.finish().unwrap(), instruction)
}

#[test]
fn exact_keys_allow_same_signature_and_symbol_to_coexist() {
    let universe = SemanticUniverseId::fresh();
    let first_key = key(universe, 1, ExecutableStage::Runtime);
    let second_key = key(universe, 2, ExecutableStage::Runtime);
    let first = empty_function(SignatureId(7), true);
    let second = empty_function(SignatureId(7), true);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(first_key.clone(), first), (second_key.clone(), second)]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([first_key.clone(), second_key.clone()]),
    )
    .unwrap();
    assert_eq!(graph.functions.len(), 2);
    assert_eq!(graph.functions[&first_key].signature, SignatureId(7));
    assert_eq!(graph.functions[&second_key].signature, SignatureId(7));
}

#[test]
fn direct_edges_are_exact_and_external_is_explicit() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 3, ExecutableStage::Runtime);
    let callee_key = key(universe, 4, ExecutableStage::Runtime);
    let (caller, instruction) = direct_caller(SignatureId(9), SignatureId(7));
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (caller_key.clone(), caller),
            (callee_key.clone(), empty_function(SignatureId(7), true)),
        ]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(caller_key.clone(), instruction),
            DirectCallTarget::Body(callee_key.clone()),
        )]),
        BTreeMap::new(),
        BTreeSet::from([caller_key]),
    )
    .unwrap();
    assert_eq!(
        graph.direct_calls().next().map(|(_, target)| target),
        Some(&DirectCallTarget::Body(callee_key))
    );

    let (external_caller, instruction) = direct_caller(SignatureId(9), SignatureId(99));
    let external_key = key(universe, 5, ExecutableStage::Runtime);
    let external = ExecutableGraph::new(
        BTreeMap::from([(external_key.clone(), external_caller)]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(external_key.clone(), instruction),
            DirectCallTarget::External,
        )]),
        BTreeMap::new(),
        BTreeSet::from([external_key]),
    );
    assert!(external.is_ok(), "explicit external edges are valid");
}

#[test]
fn missing_and_orphan_edges_are_rejected() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 6, ExecutableStage::Runtime);
    let (caller, instruction) = direct_caller(SignatureId(11), SignatureId(12));
    let missing = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller.clone())]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::new(),
    )
    .unwrap_err();
    assert!(
        missing
            .iter()
            .any(|error| matches!(error, ExecutableGraphError::MissingDirectCall { .. }))
    );

    let orphan_site = ExecutableInstructionSite::new(caller_key.clone(), InstId(99));
    let orphan = ExecutableGraph::new(
        BTreeMap::from([(caller_key, caller)]),
        BTreeMap::from([(orphan_site, DirectCallTarget::External)]),
        BTreeMap::new(),
        BTreeSet::new(),
    )
    .unwrap_err();
    assert!(
        orphan
            .iter()
            .any(|error| matches!(error, ExecutableGraphError::OrphanDirectCall { .. }))
    );
    assert_eq!(instruction, InstId(0));
}

#[test]
fn graph_sites_keep_sparse_ids_and_use_the_first_duplicate() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 600, ExecutableStage::Runtime);
    let (mut caller, id) = direct_caller(SignatureId(11), SignatureId(12));
    let sparse = InstId(u32::MAX);
    caller.instructions[id.0 as usize].id = sparse;
    let site = ExecutableInstructionSite::new(caller_key.clone(), sparse);
    let make_graph = |body| {
        ExecutableGraph::new(
            BTreeMap::from([(caller_key.clone(), body)]),
            BTreeMap::from([(site.clone(), DirectCallTarget::External)]),
            BTreeMap::new(),
            BTreeSet::new(),
        )
    };
    let graph = make_graph(caller.clone()).unwrap();
    assert_eq!(
        graph.external_instructions().next().unwrap().instruction,
        sparse
    );

    let mut earlier = caller.instructions[id.0 as usize].clone();
    earlier.kind = InstructionKind::DebugBreak;
    caller.instructions.insert(0, earlier);
    let errors = make_graph(caller).unwrap_err();
    assert!(
        matches!(errors.as_slice(), [ExecutableGraphError::OrphanDirectCall { site: actual }] if *actual == site)
    );
}

#[test]
fn missing_procedure_edges_retain_source_caller_and_callee_names() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 61, ExecutableStage::Runtime);
    let mut builder = FunctionBuilder::new(SignatureId(61), signature());
    builder.set_debug_name("main");
    builder.register_signature(SignatureId(62), signature());
    let entry = builder.create_block();

    let direct_call = InstId(builder.instruction_count() as u32);
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "Graphics::Texture$provider".into(),
                signature: SignatureId(62),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();

    let function_reference = InstId(builder.instruction_count() as u32);
    builder
        .append_function_ref(
            entry,
            TypeId(1),
            "callback$provider",
            SignatureId(62),
            None,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let caller = builder.finish().unwrap();

    let errors = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller)]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([caller_key]),
    )
    .unwrap_err();
    let missing_call = errors.iter().find_map(|error| match error {
        ExecutableGraphError::MissingDirectCall {
            caller, procedure, ..
        } => Some((caller.as_deref(), procedure.as_str())),
        _ => None,
    });
    let missing_reference = errors.iter().find_map(|error| match error {
        ExecutableGraphError::MissingFunctionRef {
            caller, procedure, ..
        } => Some((caller.as_deref(), procedure.as_str())),
        _ => None,
    });
    assert_eq!(missing_call, Some((Some("main"), "Graphics.Texture")));
    assert_eq!(missing_reference, Some((Some("main"), "callback")));
    let errors = errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(errors.contains("Graphics.Texture"), "{errors}");
    assert!(errors.contains("callback"), "{errors}");
    assert!(!errors.contains("$provider"), "{errors}");
    let missing_call = errors
        .split('\n')
        .find(|message| message.starts_with("the call to"))
        .unwrap();
    let missing_reference = errors
        .split('\n')
        .find(|message| message.starts_with("the reference to"))
        .unwrap();
    assert!(missing_call.contains("Graphics.Texture"), "{missing_call}");
    assert!(
        missing_reference.contains("callback"),
        "{missing_reference}"
    );
    assert_eq!(direct_call, InstId(0));
    assert_eq!(function_reference, InstId(1));
}

#[test]
fn function_reference_edges_are_required_and_explicit() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 7, ExecutableStage::Runtime);
    let target_key = key(universe, 8, ExecutableStage::Runtime);
    let (caller, instruction) = function_ref_body(SignatureId(41));
    let missing = ExecutableGraph::new(
        BTreeMap::from([
            (caller_key.clone(), caller.clone()),
            (target_key.clone(), empty_function(SignatureId(41), true)),
        ]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::new(),
    )
    .unwrap_err();
    assert!(
        missing
            .iter()
            .any(|error| matches!(error, ExecutableGraphError::MissingFunctionRef { .. }))
    );

    let graph = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller)]),
        BTreeMap::new(),
        BTreeMap::from([(
            ExecutableInstructionSite::new(caller_key.clone(), instruction),
            FunctionRefTarget::External,
        )]),
        BTreeSet::from([caller_key]),
    )
    .unwrap();
    assert_eq!(
        graph.function_refs().next().map(|(_, target)| target),
        Some(&FunctionRefTarget::External)
    );

    let orphan = ExecutableGraph::new(
        graph.functions.as_ref().clone(),
        BTreeMap::new(),
        BTreeMap::from([(
            ExecutableInstructionSite::new(
                graph.functions.keys().next().unwrap().clone(),
                InstId(99),
            ),
            FunctionRefTarget::External,
        )]),
        BTreeSet::new(),
    )
    .unwrap_err();
    assert!(
        orphan
            .iter()
            .any(|error| matches!(error, ExecutableGraphError::OrphanFunctionRef { .. }))
    );
}

#[test]
fn exact_function_reference_effects_follow_the_body_target() {
    let universe = SemanticUniverseId::fresh();
    let caller_key = key(universe, 15, ExecutableStage::Runtime);
    let target_key = key(universe, 16, ExecutableStage::Runtime);
    let (caller, instruction) = function_ref_body(SignatureId(61));
    let mut target = empty_function(SignatureId(62), true);
    target.blocks[0].terminator = Some(Terminator::Suspend {
        dependency: "target".into(),
        resume: BlockId(0),
        resume_arguments: Vec::new(),
    });
    let graph = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller), (target_key.clone(), target)]),
        BTreeMap::new(),
        BTreeMap::from([(
            ExecutableInstructionSite::new(caller_key.clone(), instruction),
            FunctionRefTarget::Body(target_key),
        )]),
        BTreeSet::from([caller_key.clone()]),
    )
    .unwrap();

    assert!(EffectSummary::for_executable_graph(&graph)[&caller_key].contains(Effect::Suspend));
}

#[test]
fn certification_returns_exact_keys_for_same_shape_bodies() {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let universe = owner.universe_id();
    let first_key = key(universe, 9, ExecutableStage::Runtime);
    let second_key = key(universe, 10, ExecutableStage::Runtime);
    let graph = ExecutableGraph::new(
        BTreeMap::from([
            (first_key.clone(), empty_function(SignatureId(52), true)),
            (second_key.clone(), empty_function(SignatureId(52), true)),
        ]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([first_key.clone(), second_key.clone()]),
    )
    .unwrap();
    let stores = owner.snapshot();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(
        &stores.constants,
        &stores.types,
        &stores.aggregates,
        &target,
        None,
    );
    environment
        .verify_executable_graph(&graph, JirCapabilitySet::runtime_vm())
        .unwrap();
    let expected_target = target;
    let image = FrozenSemanticImage::from_functions(
        stores,
        target,
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        graph.functions().map(|(_, body)| body),
    )
    .unwrap();
    let program = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Program {
            entry: first_key.clone(),
        },
        JirCertificationIdentity {
            universe: first_key.universe,
            target: expected_target,
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::runtime_vm(),
        None,
    )
    .unwrap();
    let keys = program
        .certified_functions()
        .map(|view| view.key().clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(keys, BTreeSet::from([first_key, second_key]));
}

#[test]
fn exact_graph_effects_follow_recursion_not_signature_collisions() {
    let universe = SemanticUniverseId::fresh();
    let first_key = key(universe, 13, ExecutableStage::Runtime);
    let second_key = key(universe, 14, ExecutableStage::Runtime);
    let (mut first, first_instruction) = direct_caller(SignatureId(20), SignatureId(20));
    let (second, second_instruction) = direct_caller(SignatureId(20), SignatureId(20));
    first.instructions[first_instruction.0 as usize].kind = InstructionKind::Call {
        inlining: jai_base::Inlining::Automatic,
        callee: Callee::Direct {
            symbol: "recursive".into(),
            signature: SignatureId(20),
        },
        context: None,
        arguments: Box::default(),
    };
    let graph = ExecutableGraph::new(
        BTreeMap::from([(first_key.clone(), first), (second_key.clone(), second)]),
        BTreeMap::from([
            (
                ExecutableInstructionSite::new(first_key.clone(), first_instruction),
                DirectCallTarget::Body(second_key.clone()),
            ),
            (
                ExecutableInstructionSite::new(second_key.clone(), second_instruction),
                DirectCallTarget::Body(first_key.clone()),
            ),
        ]),
        BTreeMap::new(),
        BTreeSet::from([first_key.clone()]),
    )
    .unwrap();
    let summaries = EffectSummary::for_executable_graph(&graph);
    assert!(summaries[&first_key].is_empty());
    assert!(summaries[&second_key].is_empty());
}
