use super::*;

#[test]
fn same_signature_bodies_are_projected_only_by_body_key() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let first_key = key(universe, 1, ExecutableStage::Runtime);
    let second_key = key(universe, 2, ExecutableStage::Runtime);
    let first = function(SignatureId(7), true);
    let second = function(SignatureId(7), true);
    let graph = make_graph(
        (first_key.clone(), first.clone()),
        Some((second_key.clone(), second.clone())),
        BTreeSet::from([first_key.clone(), second_key.clone()]),
    );
    let image = make_image(stores, [&first, &second]);
    let program = seal_program(
        graph,
        image,
        first_key.clone(),
        JirCapabilitySet::runtime_vm(),
    )
    .unwrap();

    let first_certificate = program.certified_function(&first_key).unwrap();
    let second_certificate = program.certified_function(&second_key).unwrap();
    let temporary_key = first_key.clone();
    let temporary_lookup = program.certified_function(&temporary_key).unwrap();
    drop(temporary_key);
    assert!(std::ptr::eq(
        temporary_lookup.key(),
        first_certificate.key()
    ));
    assert!(std::ptr::eq(first_certificate.program(), &program));
    assert!(
        program
            .certified_function(&key(universe, 99, ExecutableStage::Runtime))
            .is_none()
    );
    for certificate in program.certified_functions() {
        let (canonical_key, canonical_body) =
            program.graph().function_entry(certificate.key()).unwrap();
        assert!(std::ptr::eq(certificate.key(), canonical_key));
        assert!(std::ptr::eq(certificate.function(), canonical_body));
        assert!(std::ptr::eq(
            certificate.effects(),
            program.effects(certificate.key()).unwrap()
        ));
    }
    assert_eq!(first_certificate.function().signature, SignatureId(7));
    assert_eq!(second_certificate.function().signature, SignatureId(7));
    assert!(!std::ptr::eq(
        first_certificate.function(),
        second_certificate.function()
    ));
    assert_eq!(
        program.effects(&first_key),
        Some(first_certificate.effects())
    );
    assert_eq!(
        program.effects(&second_key),
        Some(second_certificate.effects())
    );
    let first_plan = program.abi_plan(&first_key).unwrap();
    let second_plan = program.abi_plan(&second_key).unwrap();
    assert!(!std::ptr::eq(first_plan, second_plan));
    assert_eq!(first_plan.canonical().context(), None);
    assert_eq!(second_plan.canonical().context(), None);
}

#[test]
fn missing_root_or_direct_body_rejects_at_seal() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let root = key(universe, 3, ExecutableStage::Runtime);
    let missing_root = key(universe, 4, ExecutableStage::Runtime);
    let body = function(SignatureId(8), true);
    let image_stores = stores;
    let image = make_image(image_stores.clone(), [&body]);
    let missing_root_graph = ExecutableGraph::from_parts_for_test(
        BTreeMap::from([(root.clone(), body.clone())]),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeSet::from([missing_root.clone()]),
    );
    assert!(
        seal_program(
            missing_root_graph,
            image.clone(),
            root.clone(),
            JirCapabilitySet::runtime_vm(),
        )
        .is_err()
    );

    let callee = key(universe, 5, ExecutableStage::Runtime);
    let (caller, instruction) = direct_caller(SignatureId(9), SignatureId(7));
    let target = key(universe, 6, ExecutableStage::Runtime);
    let direct_graph = ExecutableGraph::from_parts_for_test(
        BTreeMap::from([(target.clone(), caller.clone())]),
        BTreeMap::from([(
            ExecutableInstructionSite::new(target.clone(), instruction),
            DirectCallTarget::Body(callee),
        )]),
        BTreeMap::new(),
        BTreeSet::from([target.clone()]),
    );
    let direct_image = make_image(image_stores, [&caller]);
    assert!(
        seal_program(
            direct_graph,
            direct_image,
            target,
            JirCapabilitySet::runtime_vm(),
        )
        .is_err()
    );
}

#[test]
fn compile_time_capability_cannot_be_reused_as_runtime() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let entry = key(universe, 7, ExecutableStage::CompileTime);
    let body = function(SignatureId(11), false);
    let graph = make_graph(
        (entry.clone(), body.clone()),
        None,
        BTreeSet::from([entry.clone()]),
    );
    let image = make_image(stores, [&body]);
    let compile_time = seal_program(
        graph.clone(),
        image.clone(),
        entry.clone(),
        JirCapabilitySet::compile_time_vm(),
    )
    .unwrap();
    assert!(
        compile_time
            .capabilities()
            .contains(JirCapability::CompileTime)
    );
    assert!(!compile_time.capabilities().contains(JirCapability::Runtime));
    assert!(compile_time.abi_plan(&entry).is_none());
    assert!(
        compile_time
            .certified_function(&entry)
            .unwrap()
            .capabilities()
            .contains(JirCapability::CompileTime)
    );
    assert!(seal_program(graph, image, entry, JirCapabilitySet::runtime_vm()).is_err());
}

#[test]
fn seal_rejects_a_foreign_target_or_execution_owner() {
    let stores = store_builder().finish();
    let universe = stores.universe_id();
    let entry = key(universe, 8, ExecutableStage::Runtime);
    let body = function(SignatureId(12), true);
    let graph = make_graph(
        (entry.clone(), body.clone()),
        None,
        BTreeSet::from([entry.clone()]),
    );
    let image = make_image(stores, [&body]);

    assert!(
        CertifiedJirProgram::seal(
            graph.clone(),
            image.clone(),
            JirRootKind::Program {
                entry: entry.clone(),
            },
            JirCertificationIdentity {
                universe,
                target: TargetSpec::windows_x86_64(),
                execution_owner: MetadataOwnerId(1),
            },
            JirCapabilitySet::runtime_vm(),
            None,
        )
        .is_err()
    );
    assert!(
        CertifiedJirProgram::seal(
            graph,
            image,
            JirRootKind::Program { entry },
            JirCertificationIdentity {
                universe,
                target: TargetSpec::linux_x86_64(),
                execution_owner: MetadataOwnerId(2),
            },
            JirCapabilitySet::runtime_vm(),
            None,
        )
        .is_err()
    );
}

#[test]
fn jointly_frozen_graph_still_verifies_deferred_bodies_at_seal() {
    for terminated in [true, false] {
        let stores = store_builder().finish();
        let root = key(stores.universe_id(), 3, ExecutableStage::Runtime);
        let mut builder = FunctionBuilder::new(SignatureId(7), signature());
        let block = builder.create_block();
        if terminated {
            builder
                .set_terminator(block, Terminator::Return { values: vec![] }, None)
                .unwrap();
        }
        let graph = make_graph(
            (root.clone(), builder.finish_for_graph()),
            None,
            BTreeSet::from([root.clone()]),
        );
        let image = FrozenSemanticImage::from_graph_with_roots(
            stores,
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(1),
            [],
            [],
            Default::default(),
            &graph,
        )
        .unwrap();
        let result = seal_program(graph, image, root, JirCapabilitySet::runtime_vm());
        if terminated {
            result.unwrap();
        } else {
            assert!(
                result
                    .unwrap_err()
                    .iter()
                    .any(|e| matches!(e.kind, VerifyErrorKind::BlockMissingTerminator { .. }))
            );
        }
    }
}

#[test]
fn jointly_frozen_demand_belongs_to_the_original_body_storage() {
    let stores = store_builder().finish();
    let caller = key(stores.universe_id(), 1, ExecutableStage::Runtime);
    let callee = key(stores.universe_id(), 2, ExecutableStage::Runtime);
    let (body, instruction) = direct_caller(SignatureId(1), SignatureId(2));
    let build = || {
        ExecutableGraph::new(
            BTreeMap::from([
                (caller.clone(), body.clone()),
                (callee.clone(), function(SignatureId(2), true)),
            ]),
            BTreeMap::from([(
                ExecutableInstructionSite::new(caller.clone(), instruction),
                DirectCallTarget::Body(callee.clone()),
            )]),
            BTreeMap::new(),
            BTreeSet::from([caller.clone()]),
        )
        .unwrap()
    };
    let mut graph = build();
    let image = FrozenSemanticImage::from_graph_with_roots(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        [],
        [],
        Default::default(),
        &graph,
    )
    .unwrap();
    assert!(image.covers_graph(&graph.clone()));
    assert!(!image.covers_graph(&build())); // Even exact keys and equal bodies aren't a receipt.
    graph
        .assign_emission_names(&BTreeMap::from([(callee, "renamed".into())]))
        .unwrap();
    assert!(!image.covers_graph(&graph)); // Last strong owner, not just clone-on-write.
    seal_program(graph, image, caller, JirCapabilitySet::runtime_vm()).unwrap();
}
