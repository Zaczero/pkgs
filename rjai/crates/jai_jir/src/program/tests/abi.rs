use super::*;

#[test]
fn variadic_instruction_plans_preserve_fixed_and_promoted_tail_per_site() {
    let stores = store_builder();
    let u32_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::U32))
        .unwrap();
    let bool_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Bool))
        .unwrap();
    let s32_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let f32_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::F32))
        .unwrap();
    let f64_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::F64))
        .unwrap();

    let mut caller_signature = signature();
    caller_signature.parameters = vec![u32_ty, bool_ty, f32_ty];
    let mut builder = FunctionBuilder::new(SignatureId(21), caller_signature);
    builder.set_runtime(true);
    builder.register_signature(SignatureId(22), ExecutableSignature {
        parameters: vec![u32_ty],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    });
    let entry_block = builder.create_block();
    let fixed = builder
        .add_block_parameter(entry_block, u32_ty, ValueClass::Runtime)
        .unwrap();
    let boolean = builder
        .add_block_parameter(entry_block, bool_ty, ValueClass::Runtime)
        .unwrap();
    let float = builder
        .add_block_parameter(entry_block, f32_ty, ValueClass::Runtime)
        .unwrap();

    let first_instruction = InstId(builder.instruction_count() as u32);
    builder
        .append_call(
            entry_block,
            Callee::Direct {
                symbol: "variadic_probe".into(),
                signature: SignatureId(22),
            },
            vec![fixed, boolean],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let second_instruction = InstId(builder.instruction_count() as u32);
    builder
        .append_call(
            entry_block,
            Callee::Direct {
                symbol: "variadic_probe".into(),
                signature: SignatureId(22),
            },
            vec![fixed, float],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry_block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let caller = builder.finish().unwrap();
    let stores = stores.finish();
    let universe = stores.universe_id();
    let caller_key = key(universe, 21, ExecutableStage::Runtime);
    let first_site = ExecutableInstructionSite::new(caller_key.clone(), first_instruction);
    let second_site = ExecutableInstructionSite::new(caller_key.clone(), second_instruction);
    let image = make_image(stores, [&caller]);
    let graph = ExecutableGraph::new(
        BTreeMap::from([(caller_key.clone(), caller)]),
        BTreeMap::from([
            (first_site.clone(), DirectCallTarget::External),
            (second_site.clone(), DirectCallTarget::External),
        ]),
        BTreeMap::new(),
        BTreeSet::from([caller_key.clone()]),
    )
    .unwrap();
    let program = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Program {
            entry: caller_key.clone(),
        },
        JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::runtime_vm(),
        None,
    )
    .unwrap();

    let first = program.instruction_abi_plan(&first_site).unwrap();
    let second = program.instruction_abi_plan(&second_site).unwrap();
    assert!(!std::ptr::eq(first, second));
    assert!([first, second].iter().all(|plan| matches!(
        plan.canonical().variadic(),
        jai_abi::VariadicTransport::NativeTail(_)
    )));
    assert_eq!(first.canonical().parameters().len(), 2);
    assert_eq!(second.canonical().parameters().len(), 2);
    assert_eq!(first.canonical().parameters()[0].value().ty(), u32_ty);
    assert_eq!(second.canonical().parameters()[0].value().ty(), u32_ty);
    assert_eq!(first.canonical().parameters()[1].value().ty(), s32_ty);
    assert_eq!(second.canonical().parameters()[1].value().ty(), f64_ty);
    assert!(program.abi_plan(&caller_key).is_some());
}

#[test]
fn sealed_abi_plan_preserves_a_context_parameter() {
    let mut stores = store_builder();
    let void = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Void))
        .unwrap();
    let context_type = stores.types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let body = context_function(SignatureId(13), context_type);
    let stores = stores.finish();
    let universe = stores.universe_id();
    let entry = key(universe, 13, ExecutableStage::Runtime);
    let image = FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        [&body],
    )
    .unwrap();
    let graph = make_graph((entry.clone(), body), None, BTreeSet::from([entry.clone()]));
    let program =
        seal_program(graph, image, entry.clone(), JirCapabilitySet::runtime_vm()).unwrap();
    assert_eq!(
        program.abi_plan(&entry).unwrap().canonical().context(),
        Some(jai_abi::TypedAbiLocation::Register(
            jai_abi::AbiPhysicalRegister::SysVGpr(jai_abi::SysVGpr::new(0).unwrap())
        ))
    );
}

#[test]
fn seal_rejects_a_body_with_an_unplannable_abi_type() {
    let mut stores = store_builder();
    let untyped = stores.types.intern(Type::UntypedInteger);
    let mut definition = signature();
    definition.parameters = vec![untyped];
    let mut builder = FunctionBuilder::new(SignatureId(14), definition);
    builder.set_runtime(true);
    let block = builder.create_block();
    builder
        .add_block_parameter(block, untyped, ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let body = builder.finish().unwrap();
    let stores = stores.finish();
    let universe = stores.universe_id();
    let entry = key(universe, 14, ExecutableStage::Runtime);
    let image = FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        [&body],
    )
    .unwrap();
    let graph = make_graph((entry.clone(), body), None, BTreeSet::from([entry.clone()]));
    assert!(seal_program(graph, image, entry, JirCapabilitySet::runtime_vm()).is_err());
}

#[test]
fn seal_rejects_a_runtime_untyped_integer_result() {
    let mut stores = store_builder();
    let untyped = stores.types.intern(Type::UntypedInteger);
    let result = stores.constants.intern(ConstantValue::Integer(42.into()));
    let mut definition = signature();
    definition.returns.push(untyped);
    let mut builder = FunctionBuilder::new(SignatureId(16), definition);
    builder.set_runtime(true);
    let block = builder.create_block();
    let value = builder
        .append_constant(block, untyped, result, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let body = builder.finish().unwrap();
    let stores = stores.finish();
    let universe = stores.universe_id();
    let entry = key(universe, 16, ExecutableStage::Runtime);
    let image = FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        [&body],
    )
    .unwrap();
    let graph = make_graph((entry.clone(), body), None, BTreeSet::from([entry.clone()]));

    assert!(seal_program(graph, image, entry, JirCapabilitySet::runtime_vm()).is_err());
}

#[test]
fn compile_time_integer_results_do_not_require_a_native_abi_layout() {
    let mut stores = store_builder();
    let untyped = stores.types.intern(Type::UntypedInteger);
    let result = stores.constants.intern(ConstantValue::Integer(42.into()));
    let mut definition = signature();
    definition.returns.push(untyped);
    definition.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(15), definition);
    builder.set_runtime(false);
    let block = builder.create_block();
    let value = builder
        .append_constant(block, untyped, result, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let body = builder.finish().unwrap();
    let stores = stores.finish();
    let universe = stores.universe_id();
    let entry = key(universe, 15, ExecutableStage::CompileTime);
    let image = FrozenSemanticImage::from_functions(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        [&body],
    )
    .unwrap();
    let graph = make_graph((entry.clone(), body), None, BTreeSet::from([entry.clone()]));

    let program = seal_program(
        graph,
        image,
        entry.clone(),
        JirCapabilitySet::compile_time_vm(),
    )
    .unwrap();

    assert!(program.abi_plan(&entry).is_none());
    assert!(
        program
            .certified_function(&entry)
            .is_some_and(|function| !function.flags.runtime)
    );
}

#[test]
fn private_result_requires_only_direct_calls_to_this_body() {
    // One signature, with the same direct use of every body. Additional
    // exposures are independent of order, source labels and signature shape.
    let mut stores = store_builder();
    let int = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let pointer = stores.types.intern(Type::Pointer {
        pointee: int,
        typed: false,
    });
    let constant = stores.constants.intern(ConstantValue::Integer(3.into()));
    let universe = stores.universe_id();
    let body = |slot| key(universe, slot, ExecutableStage::Runtime);
    let callee = ExecutableSignature {
        returns: vec![int],
        ..signature()
    };
    let mut main = FunctionBuilder::new(SignatureId(0), signature());
    main.set_runtime(true);
    main.register_signature(SignatureId(1), callee.clone());
    let entry = main.create_block();
    let mut functions = BTreeMap::new();
    let mut names = BTreeMap::from([(body(0), "caller".into())]);
    let mut edges = BTreeMap::new();
    let site = |index| ExecutableInstructionSite::new(body(0), InstId(index as u32));
    for (slot, name) in [
        (1, "local"),
        (2, "escaped"),
        (3, "named"),
        (4, "data"),
        (5, "also_external"),
        (6, "code"),
        (7, "callback"),
        (8, "named_callback"),
    ] {
        let mut builder = FunctionBuilder::new(SignatureId(1), callee.clone());
        builder.set_runtime(true);
        let block = builder.create_block();
        if slot == 6 {
            builder.append_raw_bytes(block, vec![0x90], None).unwrap();
        }
        let value = builder.append_constant(block, int, constant, None).unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        functions.insert(body(slot), builder.finish().unwrap());
        names.insert(body(slot), name.to_owned());
        edges.insert(
            site(main.instruction_count()),
            DirectCallTarget::Body(body(slot)),
        );
        main.append_call(
            entry,
            Callee::Direct {
                symbol: name.into(),
                signature: SignatureId(1),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    }
    let references = BTreeMap::from([(
        site(main.instruction_count()),
        DirectCallTarget::Body(body(2)),
    )]);
    main.append_function_ref(entry, pointer, "escaped", SignatureId(1), None, None)
        .unwrap();
    let address = stores.constants.intern(ConstantValue::ProcedureAddress {
        symbol: "local".into(),
        callable: body(3).callable_identity().unwrap(),
        ty: pointer,
        callable_signature: None,
    });
    main.append_constant(entry, pointer, address, None).unwrap();
    for slot in [7, 8] {
        let pointer_value = stores.constants.intern(ConstantValue::ProcedureAddress {
            symbol: "original_name".into(),
            callable: body(slot).callable_identity().unwrap(),
            ty: pointer,
            callable_signature: None,
        });
        main.append_constant(entry, pointer, pointer_value, None)
            .unwrap();
    }
    for symbol in ["also.external", "named.callback"] {
        edges.insert(site(main.instruction_count()), DirectCallTarget::External);
        main.append_call(
            entry,
            Callee::Direct {
                symbol: symbol.into(),
                signature: SignatureId(1),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    }
    main.set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    functions.insert(body(0), main.finish().unwrap());
    let image = make_image(stores.finish(), functions.values());
    let graph = ExecutableGraph::new(
        functions,
        edges,
        references,
        BTreeSet::from([body(0), body(7), body(8)]),
    )
    .unwrap()
    .with_data_references(BTreeMap::from([(body(0), BTreeSet::from([body(4)]))]))
    .unwrap();
    let mut inputs = empty_native_inputs(None);
    inputs.body_order = names.keys().cloned().collect();
    inputs.emission_names = names;
    let program = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Program { entry: body(0) },
        JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::llvm_for(jai_semantic_model::Target::LinuxX64),
        Some(inputs),
    )
    .unwrap();
    let plan = |slot| {
        program
            .abi_plan(&body(slot))
            .unwrap()
            .canonical()
            .return_transport()
    };
    assert!(matches!(plan(1), jai_abi::ReturnTransport::Direct(_)));
    // A named external reference wins even with a different spelling. Both
    // roots still use output slots, independent of symbol visibility.
    let local = |slot| {
        program
            .certified_function(&body(slot))
            .unwrap()
            .is_module_local()
    };
    assert!(!local(0));
    assert!(local(4));
    assert!(!local(5));
    assert!(local(7));
    assert!(!local(8));
    for slot in 2..=8 {
        assert!(
            matches!(plan(slot), jai_abi::ReturnTransport::JaiOutputSlots(_)),
            "body {slot}"
        );
    }
}

#[test]
fn unmaterialized_procedure_default_is_not_a_public_symbol() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let default = key(universe, 1, ExecutableStage::Runtime);
    let unknown = key(universe, 2, ExecutableStage::Runtime);
    let first = function(SignatureId(1), true);
    let second = function(SignatureId(2), true);
    let image = make_image(stores, [&first, &second]);
    let graph = make_graph(
        (default.clone(), first),
        Some((unknown.clone(), second)),
        BTreeSet::from([default.clone(), unknown.clone()]),
    );
    let mut inputs = empty_native_inputs(None)
        .with_generated_declaration_names()
        .with_static_callables([(
            default.callable_identity().unwrap(),
            NativeFunctionTarget::Body(default.clone()),
        )])
        .unwrap();
    inputs.body_order = vec![default.clone(), unknown.clone()];
    inputs.emission_names = BTreeMap::from([
        (default.clone(), "callback".into()),
        (unknown.clone(), "other".into()),
    ]);
    let program = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Artifact,
        JirCertificationIdentity {
            universe,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        JirCapabilitySet::llvm_for(jai_semantic_model::Target::LinuxX64),
        Some(inputs),
    )
    .unwrap();
    assert!(
        program
            .certified_function(&default)
            .unwrap()
            .is_module_local()
    );
    assert!(
        !program
            .certified_function(&unknown)
            .unwrap()
            .is_module_local()
    );
}
