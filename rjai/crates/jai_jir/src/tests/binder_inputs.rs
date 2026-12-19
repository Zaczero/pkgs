use super::*;

fn binder_key() -> BinderInputKey {
    BinderInputKey {
        provider: jai_semantic_model::ExecutableProviderDeclaration {
            source: jai_semantic_model::ExecutableSourceIdentity {
                owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit: jai_base::UnitId(9),
                    instance: jai_base::UnitInstanceFingerprint([31; 32]),
                }),
                revision: jai_base::SourceRevision(4),
            },
            declaration_slot: 17,
            declaration_fingerprint: [23; 32],
        },
        parameter: BinderInputIdentity::Generic(jai_semantic_model::GenericParameterId([29; 32])),
    }
}

fn reading_input(ty: TypeId, runtime: bool, allocated: bool) -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(901), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(runtime);
    let block = builder.create_block();
    let input = builder.add_binder_input_place(ty, 8, binder_key());
    if allocated {
        builder.append_alloc_stack(block, input, None).unwrap();
    }
    let value = builder.append_load(block, input, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn qualified_input_reads_require_compile_time_suspension_capability() {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let function = reading_input(ty, false, true);
    assert!(function.derived_effects().contains(Effect::Suspend));
    environment
        .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
        .unwrap();
    assert!(
        environment
            .validate_function_for_capabilities(&function, JirCapabilitySet::runtime_vm())
            .is_err()
    );
}

#[test]
fn qualified_inputs_reject_runtime_and_unallocated_storage() {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    for (runtime, allocated) in [(true, true), (false, false)] {
        let function = reading_input(ty, runtime, allocated);
        assert!(
            environment
                .validate_function(&function)
                .unwrap_err()
                .iter()
                .any(|error| matches!(error.kind, VerifyErrorKind::ExecutableGraph { .. }))
        );
    }
    let mut function = reading_input(ty, false, true);
    function.places[0].root = PlaceRoot::Global {
        key: GlobalKey::new(jai_base::UnitId(9), GlobalDeclarationId(17)),
        symbol: "not_a_local".into(),
    };
    function.places[0].address_space = AddressSpace::Global;
    assert!(environment.validate_function(&function).is_err());
}

#[test]
fn an_ordinary_uninitialized_read_does_not_gain_input_permission() {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let mut function = reading_input(ty, false, true);
    function.places[0].initialization = PlaceInitialization::Tracked;
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    assert!(
        environment
            .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
            .unwrap_err()
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::UninitializedPlace { .. }))
    );
}

#[test]
fn binder_observation_rejects_ordinary_storage() {
    let mut types = TypeInterner::new();
    let ty = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let mut function = reading_input(ty, false, true);
    function.places[0].initialization = PlaceInitialization::Tracked;
    let instruction = function
        .instructions
        .iter_mut()
        .find(|instruction| matches!(instruction.kind, InstructionKind::Load { .. }))
        .unwrap();
    instruction.kind = InstructionKind::ObserveBinder { place: PlaceId(0) };
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    assert!(
        environment
            .validate_function_for_capabilities(&function, JirCapabilitySet::compile_time_vm())
            .unwrap_err()
            .iter()
            .any(|error| matches!(
                error.kind,
                VerifyErrorKind::BinderObservationNonInput { .. }
            ))
    );
}
