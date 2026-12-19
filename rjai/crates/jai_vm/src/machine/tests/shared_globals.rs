use super::*;

fn write_body(
    fixture: &mut Fixture,
    global: GlobalKey,
    value: i64,
    park: bool,
    fault: bool,
) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let constant = fixture.integer(value);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let local = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, local, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    let marker = builder.add_global_place(pointer, 8, stack_marker(), "stack_address");
    builder.append_store(entry, marker, address, None).unwrap();
    let place = builder.add_global_place(s64, 8, global, "shared");
    let value = builder.append_constant(entry, s64, constant, None).unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    let after = if park {
        let after = builder.create_block();
        builder
            .set_terminator(
                entry,
                Terminator::Suspend {
                    dependency: "continue".into(),
                    resume: after,
                    resume_arguments: Vec::new(),
                },
                None,
            )
            .unwrap();
        after
    } else {
        entry
    };
    let end = if fault {
        Terminator::Trap {
            kind: jai_jir::CheckKind::Assert,
        }
    } else {
        let value = builder.append_load(after, place, None).unwrap();
        Terminator::Return {
            values: vec![value],
        }
    };
    builder
        .set_terminator(
            after,
            end,
            fault.then_some(super::debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(7, 8),
            })),
        )
        .unwrap();
    builder.finish().unwrap()
}

fn global_program(fixture: &mut Fixture, global: GlobalKey) -> Bodies {
    let ty = fixture.primitive(PrimitiveType::S64);
    let initial = fixture.integer(41);
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global, Global {
        ty,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(Some(initial)),
    });
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    bodies.globals.borrow_mut().insert(stack_marker(), Global {
        ty: pointer,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    bodies
}

#[test]
fn initializer_slots_publish_independently_after_their_commit() {
    use super::super::{GlobalInitializerGroup, GlobalInitializerOutcome, GlobalInitializerValue};

    let group = GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let first = group.ticket(0);
    let second = group.ticket(1);
    let mut installed = false;
    assert!(group.publish_with(
        vec![Some(GlobalInitializerValue::Zeroed), None].into_boxed_slice(),
        || {
            assert!(first.outcome().is_none());
            assert!(second.outcome().is_none());
            installed = true;
        },
    ));
    assert!(installed);
    assert!(matches!(
        first.outcome(),
        Some(GlobalInitializerOutcome::Published(_))
    ));
    assert!(second.outcome().is_none());
    let unentered = group
        .prepare_publication(vec![None, Some(GlobalInitializerValue::Zeroed)].into_boxed_slice())
        .expect("the second result remains independently reservable");
    drop(unentered);
    assert!(
        second.outcome().is_none(),
        "an unentered reservation publishes nothing"
    );
    assert!(group.publish(vec![None, Some(GlobalInitializerValue::Zeroed)].into_boxed_slice()));
    assert!(matches!(
        second.outcome(),
        Some(GlobalInitializerOutcome::Published(_))
    ));
    let mut replayed = false;
    assert!(!group.publish_with(
        vec![Some(GlobalInitializerValue::Zeroed), None].into_boxed_slice(),
        || replayed = true,
    ));
    assert!(
        !replayed,
        "a completed slot must not replay its publication"
    );
}

#[test]
fn interrupted_initializer_publication_retains_unknown_without_replay() {
    use super::super::{
        ExecutionTermination, GlobalInitializerGroup, GlobalInitializerOutcome,
        GlobalInitializerValue,
    };

    let group = GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let first = group.ticket(0);
    let second = group.ticket(1);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        group.publish_with(
            vec![Some(GlobalInitializerValue::Zeroed), None].into_boxed_slice(),
            || panic!("interrupt the entered publication"),
        )
    }));
    assert!(outcome.is_err());
    assert!(matches!(
        first.outcome(),
        Some(GlobalInitializerOutcome::Terminated {
            reason: ExecutionTermination::OutcomeUnknown,
            ..
        })
    ));
    assert!(second.outcome().is_none());
    assert!(!group.publish(vec![Some(GlobalInitializerValue::Zeroed), None].into_boxed_slice()));
    assert!(group.publish(vec![None, Some(GlobalInitializerValue::Zeroed)].into_boxed_slice()));
    assert!(matches!(
        second.outcome(),
        Some(GlobalInitializerOutcome::Published(_))
    ));
}

#[test]
fn cancelled_initializer_stays_distinct_from_source_failure() {
    use super::super::{ExecutionTermination, GlobalInitializerGroup, GlobalInitializerOutcome};

    let group = GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let diagnostic = jai_base::Diagnostic::new(
        jai_base::Severity::Error,
        jai_base::TextRange::new(0, 0),
        "original cancellation",
    );
    assert!(group.terminate(ExecutionTermination::Cancelled, diagnostic.clone()));
    assert!(matches!(
        ticket.outcome(),
        Some(GlobalInitializerOutcome::Terminated {
            reason: ExecutionTermination::Cancelled,
            diagnostic: actual,
        }) if actual == diagnostic
    ));
}

#[test]
fn failed_initializer_settles_only_its_unpublished_slots() {
    use super::super::{GlobalInitializerGroup, GlobalInitializerOutcome, GlobalInitializerValue};

    let group = GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let first = group.ticket(0);
    let second = group.ticket(1);
    assert!(group.publish(vec![Some(GlobalInitializerValue::Zeroed), None].into_boxed_slice()));
    let cause = jai_base::SemanticCause::source(jai_base::Diagnostic::new(
        jai_base::Severity::Error,
        jai_base::TextRange::new(0, 0),
        "original failure",
    ));
    assert!(group.fail(cause.clone()));
    assert!(matches!(
        first.outcome(),
        Some(GlobalInitializerOutcome::Published(_))
    ));
    assert!(matches!(
        second.outcome(),
        Some(GlobalInitializerOutcome::Failed(actual)) if actual.same_cause(&cause)
    ));
}

#[test]
fn pending_global_load_waits_for_its_issuer_and_resumes_the_same_frame() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let global_key = GlobalKey::new(jai_base::UnitId(22), GlobalDeclarationId(9));
    let producer = jai_engine::SemanticWorkId::fresh();
    let group = super::super::GlobalInitializerGroup::new(producer);
    let ticket = group.ticket(0);
    let mut bodies = Bodies::default();
    bodies
        .globals
        .borrow_mut()
        .insert(global_key.clone(), Global {
            ty: s64,
            symbol: Some("pending_value".into()),
            initialization: super::super::GlobalInitialization::Pending(ticket.clone()),
        });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let place = builder.add_global_place(s64, 8, global_key.clone(), "pending_value");
    let result = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let start = super::start_input(Rc::clone(&inputs), key(1));
    let activation = machine.prepare_start(start.clone()).unwrap();
    let stop = machine.start(&activation, start, &[]).unwrap();
    let super::super::ActivationStop::GlobalInput(wait) = stop else {
        panic!("pending global load must suspend before reading bytes: {stop:?}");
    };
    assert_eq!(wait.key(), &global_key);
    assert!(wait.ticket().same_issuer(&ticket));

    let global = machine.memory.global_storage(global_key.clone()).unwrap();
    let initial = machine
        .memory
        .retained_domain()
        .read_reference(&global.allocation.reference, 8)
        .unwrap();
    assert!(
        initial.initialized_bytes(0..8).is_err(),
        "pending global storage must not contain a fabricated initial value"
    );
    let alias = global.allocation.reference.offset_bytes(4).unwrap();
    let (alias_key, alias_ticket, alias_allocation) = machine
        .memory
        .pending_global_access(&alias, 4)
        .unwrap()
        .unwrap();
    assert_eq!(alias_key, global_key);
    assert!(alias_ticket.same_issuer(&ticket));
    assert!(alias_allocation.same_allocation(&global.allocation.reference));

    assert!(
        group.publish(vec![Some(super::super::GlobalInitializerValue::Zeroed)].into_boxed_slice())
    );
    let resumed = machine
        .advance(&activation, super::super::ResumeRequest {
            expected_program: inputs.incarnation(),
            input: super::super::ResumeInput::GlobalInput(Box::new(
                super::super::GlobalInputReply::new(&wait),
            )),
        })
        .unwrap();
    let published = machine.memory.global_storage(global_key.clone()).unwrap();
    assert!(published.initializer_applied);
    assert!(
        machine
            .memory
            .pending_global_access(&published.allocation.reference, 8)
            .unwrap()
            .is_none(),
        "publication must remove the original ticket from all aliases"
    );
    assert_eq!(resumed, super::super::ActivationStop::Returned);
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(0)
            .unwrap(),
        &0_i64.to_le_bytes()
    );
}

// A source-bound constant crosses an already sealed read just like a published
// ticket, but it does not manufacture an initializer task or enter a guest.
fn data_only_global(
    fixture: Fixture,
    ty: TypeId,
    constant: ConstId,
) -> Arc<jai_jir::FrozenSemanticImage> {
    let stores = fixture.stores.finish();
    Arc::new(
        jai_jir::FrozenSemanticImage::from_image_records_with_roots(
            &stores.image_records(),
            fixture.target,
            jai_semantic_model::MetadataOwnerId(1),
            [],
            [],
            jai_jir::FrozenSemanticRoots::new([ty], [constant], [], []).with_layout_types([ty]),
            std::iter::empty::<&Function>(),
        )
        .unwrap(),
    )
}

#[test]
fn produced_file_slot_uses_its_own_constant_even_when_the_reader_id_conflicts() {
    use super::super::{GlobalInitialization, ProducedGlobalConstant, Registers};
    let mut issuer = Fixture::new();
    let src_ty = issuer.primitive(PrimitiveType::S32);
    let src_value = issuer.integer(42);
    let excluded = issuer.integer(119);
    let image = data_only_global(issuer, src_ty, src_value);
    assert!(
        image.constants().get(excluded).is_none(),
        "the producer retains only its selected data closure"
    );
    assert!(ProducedGlobalConstant::new(image.clone(), src_ty, excluded).is_err());
    let original = ProducedGlobalConstant::new(image, src_ty, src_value).unwrap();
    let key = GlobalKey::new(jai_base::UnitId(71), GlobalDeclarationId(1));
    for conflict in [false, true] {
        let mut reader = Fixture::new();
        let dst_ty = reader.primitive(PrimitiveType::S32);
        if conflict {
            assert_eq!(reader.integer(99), src_value);
        } else {
            assert!(reader.constants.get(src_value).is_none());
        }
        let bodies = Bodies::default();
        bodies.globals.borrow_mut().insert(key.clone(), Global {
            ty: dst_ty,
            symbol: None,
            initialization: GlobalInitialization::Produced {
                constant: src_value,
                original: original.clone(),
            },
        });
        let frozen_reader = reader.image();
        let inputs = bodies.execution_inputs(&frozen_reader);
        let mut machine = Machine::new().unwrap();
        let address = machine
            .global_address(
                &mut Registers::default(),
                &frozen_reader,
                &inputs,
                key.clone(),
                None,
            )
            .unwrap();
        assert_eq!(machine.memory.read_word(address, 4).unwrap(), 42);
        assert_eq!(
            reader.constants.get(src_value),
            conflict.then_some(&ConstantValue::Integer(99.into()))
        );
    }
}

#[test]
fn produced_file_slot_rejects_another_target_layout_or_missing_backing() {
    use super::super::{GlobalInitialization, ProducedGlobalConstant, Registers};
    let input = |primitive, value| {
        let mut source = Fixture::new();
        let ty = source.primitive(primitive);
        let id = source.constants.intern(value);
        let image = data_only_global(source, ty, id);
        (id, ProducedGlobalConstant::new(image, ty, id).unwrap())
    };
    let (constant, original) = input(PrimitiveType::S32, ConstantValue::Integer(42.into()));
    let mut reader = Fixture::new();
    let s16 = reader.primitive(PrimitiveType::S16);
    let s32 = reader.primitive(PrimitiveType::S32);
    let key = GlobalKey::new(jai_base::UnitId(71), GlobalDeclarationId(2));
    let check = |reader: &Fixture, ty, original, constant, expected| {
        let bodies = Bodies::default();
        bodies.globals.borrow_mut().insert(key.clone(), Global {
            ty,
            symbol: None,
            initialization: GlobalInitialization::Produced { constant, original },
        });
        let image = reader.image();
        let inputs = bodies.execution_inputs(&image);
        let mut machine = Machine::new().unwrap();
        let error = machine
            .global_address(
                &mut Registers::default(),
                &image,
                &inputs,
                key.clone(),
                None,
            )
            .unwrap_err();
        assert!(error.message.contains(expected), "{error:?}");
        assert!(machine.memory.global_storage(key.clone()).is_none());
    };
    check(
        &reader,
        s16,
        original.clone(),
        constant,
        "different semantic layout",
    );
    reader.target = TargetSpec::of(jai_semantic_model::Target::Wasm64);
    check(&reader, s32, original, constant, "different target");
    let mut source = Fixture::new();
    let string = source.primitive(PrimitiveType::String);
    let id = source
        .constants
        .intern(ConstantValue::String(b"owner".to_vec()));
    let image = data_only_global(source, string, id);
    assert!(
        ProducedGlobalConstant::new(image, string, id)
            .unwrap_err()
            .message
            .contains("original backing")
    );
}

#[test]
fn produced_file_array_with_a_descriptor_leaf_requires_original_storage() {
    let mut issuer = Fixture::new();
    let text = issuer.primitive(PrimitiveType::String);
    let array = issuer.types.intern(Type::FixedArray {
        element: text,
        length: 1,
    });
    let leaf = issuer
        .constants
        .intern(ConstantValue::String(b"original".to_vec()));
    let value = issuer.constants.intern(ConstantValue::Aggregate {
        ty: array,
        fields: vec![(None, leaf)],
    });
    let frozen = data_only_global(issuer, array, value);
    assert!(
        super::super::ProducedGlobalConstant::new(frozen, array, value)
            .unwrap_err()
            .message
            .contains("original backing")
    );
}

#[test]
fn produced_file_layout_is_local_to_each_image_in_one_machine() {
    use super::super::{GlobalInitialization, ProducedGlobalConstant, Registers};
    let mut issuer = Fixture::new();
    let word = issuer.primitive(PrimitiveType::S32);
    let pair = issuer.types.intern(Type::FixedArray {
        element: word,
        length: 2,
    });
    let lo = issuer.integer(13);
    let hi = issuer.integer(42);
    let id = issuer.constants.intern(ConstantValue::Aggregate {
        ty: pair,
        fields: vec![(None, lo), (None, hi)],
    });
    let original =
        ProducedGlobalConstant::new(data_only_global(issuer, pair, id), pair, id).unwrap();
    let mut reader = Fixture::new();
    let word = reader.primitive(PrimitiveType::S32);
    let narrow = reader.types.intern(Type::FixedArray {
        element: word,
        length: 1,
    });
    let wide = reader.types.intern(Type::FixedArray {
        element: word,
        length: 2,
    });
    assert_eq!(pair, narrow);
    assert_ne!(pair, wide);
    let key = GlobalKey::new(jai_base::UnitId(71), GlobalDeclarationId(3));
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(key.clone(), Global {
        ty: wide,
        symbol: None,
        initialization: GlobalInitialization::Produced {
            constant: id,
            original,
        },
    });
    let image = reader.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    assert_eq!(machine.size_of(&image, narrow).unwrap(), 4);
    let address = machine
        .global_address(&mut Registers::default(), &image, &inputs, key, None)
        .unwrap();
    assert_eq!(machine.memory.read_word(address, 4).unwrap(), 13);
    assert_eq!(machine.memory.read_word(address + 4, 4).unwrap(), 42);
    assert_eq!(machine.size_of(&image, narrow).unwrap(), 4);
}

#[test]
fn produced_file_null_needs_only_the_pointed_to_nominal() {
    use super::super::ProducedGlobalConstant;
    let mut producer = Fixture::new();
    let definition = producer
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Forward".into(),
            source_fingerprint: 443,
        });
    producer
        .aggregates
        .set_source(
            definition,
            jai_semantic_model::AggregateSourceId::compiler_abi(
                443,
                jai_base::TextRange::new(0, 7),
                jai_semantic_model::AggregateKind::Struct,
                "Forward",
            ),
        )
        .unwrap();
    let pointee = producer.types.intern(Type::Aggregate {
        definition,
        arguments: vec![],
    });
    let pointer = producer.types.intern(Type::Pointer {
        pointee,
        typed: true,
    });
    let null = producer.constants.intern(ConstantValue::Null);
    let source = data_only_global(producer, pointer, null);
    assert!(
        !source
            .demand_manifest()
            .concrete_aggregates()
            .contains(&definition)
    );
    let original = ProducedGlobalConstant::new(source.clone(), pointer, null).unwrap();
    assert_eq!(original.value(), &ConstantValue::Null);
    let image = Image::from_frozen(&source);
    assert_eq!(
        Machine::global_initializer_source_size(&image, pointer, &image, pointer).unwrap(),
        8
    );
    let mut machine = Machine::new().unwrap();
    let inputs = Bodies::default().execution_inputs(&image);
    let allocation = machine
        .materialize(
            &mut super::super::Registers::default(),
            &image,
            super::super::constants::ConstantInputs::Local(&inputs),
            original.root().value,
            pointer,
        )
        .unwrap();
    assert_eq!(
        machine.memory.read_word(allocation.address(), 8).unwrap(),
        0
    );
}

#[test]
fn produced_file_address_requires_the_explicit_target_even_after_placement() {
    use super::super::{GlobalInitialization, ProducedGlobalConstant, Registers};
    let key = |id| GlobalKey::new(jai_base::UnitId(72), GlobalDeclarationId(id));
    let mut issuer = Fixture::new();
    let void = issuer.primitive(PrimitiveType::Void);
    let pointer = issuer.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let id = issuer.constants.intern(ConstantValue::DataPointer {
        target: "leaf".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(4.into()),
    });
    let source = data_only_global(issuer, pointer, id);
    assert!(ProducedGlobalConstant::new(source.clone(), pointer, id).is_err());
    let original =
        ProducedGlobalConstant::from_initializer(source.clone(), pointer, id, Some(key(2)))
            .unwrap();
    let mut reader = Fixture::new();
    let void = reader.primitive(PrimitiveType::Void);
    let pointer = reader.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let elem = reader.primitive(PrimitiveType::U32);
    let leaf = reader.types.intern(Type::FixedArray {
        element: elem,
        length: 2,
    });
    assert!(source.get_type(leaf).is_none());
    let one = reader.integer(11);
    let two = reader.integer(42);
    let leaf_value = reader.constants.intern(ConstantValue::Aggregate {
        ty: leaf,
        fields: vec![(None, one), (None, two)],
    });
    assert!(!matches!(
        reader.constants.get(id),
        Some(ConstantValue::DataPointer { .. })
    ));
    let inputs = |granted| {
        let bodies = Bodies::default();
        bodies.globals.borrow_mut().insert(key(1), Global {
            ty: pointer,
            symbol: Some("ptr".into()),
            initialization: GlobalInitialization::Produced {
                constant: id,
                original: original.clone(),
            },
        });
        // Same linkage spelling on an unrelated File is not a storage grant.
        bodies
            .globals
            .borrow_mut()
            .insert(key(if granted { 2 } else { 3 }), Global {
                ty: leaf,
                symbol: Some("leaf".into()),
                initialization: GlobalInitialization::Ready(Some(leaf_value)),
            });
        bodies.execution_inputs(&reader.image())
    };
    let yes = inputs(true);
    let no = inputs(false);
    for first in [true, false] {
        let mut machine = Machine::new().unwrap();
        let mut placed = None;
        for allowed in [first, !first, first] {
            let input = if allowed { &yes } else { &no };
            let result = machine.global_address(
                &mut Registers::default(),
                &input.image(),
                input,
                key(1),
                Some("ptr"),
            );
            if allowed {
                let address = result.unwrap();
                assert_eq!(*placed.get_or_insert(address), address);
                let leaf_address = machine.memory.global_storage(key(2)).unwrap().address;
                assert_eq!(
                    machine.memory.read_word(address, 8).unwrap(),
                    leaf_address + 4
                );
                assert_eq!(machine.memory.read_word(leaf_address + 4, 4).unwrap(), 42);
            } else {
                assert!(result.unwrap_err().message.contains("original file target"));
                assert!(machine.memory.global_storage(key(3)).is_none());
                assert_eq!(
                    machine.memory.global_storage(key(1)).is_some(),
                    placed.is_some()
                );
            }
        }
    }
}

#[test]
fn pending_global_uses_the_original_constant_image_across_stores() {
    let mut source = Fixture::new();
    let source_type = source.primitive(PrimitiveType::S64);
    let source_constant = source.integer(37);
    let mut source_builder =
        FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![source_type]));
    let source_entry = source_builder.create_block();
    let source_value = source_builder
        .append_constant(source_entry, source_type, source_constant, None)
        .unwrap();
    source_builder
        .set_terminator(
            source_entry,
            Terminator::Return {
                values: vec![source_value],
            },
            None,
        )
        .unwrap();
    let source_function = source_builder.finish().unwrap();
    let source_image = Arc::new(
        jai_jir::FrozenSemanticImage::from_functions(
            source.stores.finish(),
            TargetSpec::linux_x86_64(),
            jai_semantic_model::MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            [&source_function],
        )
        .unwrap(),
    );

    let mut destination = Fixture::new();
    let destination_type = destination.primitive(PrimitiveType::S64);
    let unrelated = destination.integer(99);
    let remapped_constant = destination.integer(37);
    assert_eq!(
        source_constant, unrelated,
        "the control must collide by local ID"
    );
    assert_ne!(
        source_image.records().owner_id(),
        destination.stores.owner_id()
    );
    let key = GlobalKey::new(jai_base::UnitId(22), GlobalDeclarationId(92));
    let group = super::super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let remapped = super::super::GlobalInitialization::Published {
        ticket: ticket.clone(),
        constant: Some(remapped_constant),
    };
    assert_eq!(remapped.constant().unwrap(), None);
    let mut bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(key.clone(), Global {
        ty: destination_type,
        symbol: None,
        initialization: remapped.clone(),
    });
    let mut builder = FunctionBuilder::new(
        SignatureId(1),
        signature(Vec::new(), vec![destination_type]),
    );
    let entry = builder.create_block();
    let place = builder.add_global_place(destination_type, 8, key, "foreign_value");
    let result = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    bodies
        .functions
        .insert(super::key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&destination.image());
    let mut machine = Machine::new().unwrap();
    let start = super::start_input(Rc::clone(&inputs), super::key(1));
    let activation = machine.prepare_start(start.clone()).unwrap();
    let super::super::ActivationStop::GlobalInput(wait) =
        machine.start(&activation, start, &[]).unwrap()
    else {
        panic!("the original activation must wait for the foreign initializer");
    };
    assert!(
        group.publish_with(
            vec![Some(super::super::GlobalInitializerValue::Constant {
                constant: source_constant,
                ty: source_type,
                image: source_image,
            })]
            .into_boxed_slice(),
            || assert_eq!(remapped.constant().unwrap(), None),
        )
    );
    assert_eq!(remapped.constant().unwrap(), Some(remapped_constant));
    assert_eq!(
        machine
            .advance(&activation, super::super::ResumeRequest {
                expected_program: inputs.incarnation(),
                input: super::super::ResumeInput::GlobalInput(Box::new(
                    super::super::GlobalInputReply::new(&wait),
                )),
            },)
            .unwrap(),
        super::super::ActivationStop::Returned,
    );
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(0)
            .unwrap(),
        &37_i64.to_le_bytes(),
    );
    assert_eq!(
        destination.constants.get(unrelated),
        Some(&ConstantValue::Integer(99.into())),
    );
}

#[test]
fn failed_global_initializer_reaches_all_suspended_readers_without_initializing_storage() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let key = GlobalKey::new(jai_base::UnitId(22), GlobalDeclarationId(91));
    let group = super::super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let mut bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(key.clone(), Global {
        ty: s64,
        symbol: None,
        initialization: super::super::GlobalInitialization::Pending(ticket.clone()),
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let place = builder.add_global_place(s64, 8, key.clone(), "failed_value");
    let result = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    bodies
        .functions
        .insert(super::key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let start = super::start_input(Rc::clone(&inputs), super::key(1));
    let first = machine.prepare_start(start.clone()).unwrap();
    let second = machine.prepare_start(start.clone()).unwrap();
    let first_wait = machine.start(&first, start.clone(), &[]).unwrap();
    let second_wait = machine.start(&second, start, &[]).unwrap();
    let super::super::ActivationStop::GlobalInput(first_wait) = first_wait else {
        panic!("first read must wait for the initializer");
    };
    let super::super::ActivationStop::GlobalInput(second_wait) = second_wait else {
        panic!("second read must wait for the initializer");
    };
    let cause = jai_base::SemanticCause::source(jai_base::Diagnostic::new(
        jai_base::Severity::Error,
        jai_base::TextRange::new(4, 9),
        "initializer failed",
    ));
    assert!(group.fail(cause.clone()));
    assert!(matches!(
        group.ticket(1).outcome(),
        Some(super::super::GlobalInitializerOutcome::Failed(ref found))
            if found.same_cause(&cause)
    ));
    assert!(
        !group.publish(vec![Some(super::super::GlobalInitializerValue::Zeroed)].into_boxed_slice())
    );
    for (activation, wait) in [(&first, first_wait), (&second, second_wait)] {
        assert_eq!(
            machine
                .advance(activation, super::super::ResumeRequest {
                    expected_program: inputs.incarnation(),
                    input: super::super::ResumeInput::GlobalInput(Box::new(
                        super::super::GlobalInputReply::new(&wait),
                    )),
                },)
                .unwrap(),
            super::super::ActivationStop::Failed
        );
        assert!(matches!(
            activation.observe(&machine).unwrap().fault.unwrap().kind,
            super::super::FaultKind::GlobalInitializer(ref found) if **found == cause
        ));
    }
    let storage = machine.memory.global_storage(key).unwrap();
    assert!(
        machine
            .memory
            .retained_domain()
            .read_reference(&storage.allocation.reference, 8)
            .unwrap()
            .initialized_bytes(0..8)
            .is_err(),
        "a failed initializer must not turn uninitialized storage into zeroes"
    );
}

#[test]
fn pending_global_store_waits_before_mutating_its_storage() {
    check_pending_global_store(false);
}

#[test]
fn pending_global_store_through_alias_waits_before_mutating_its_storage() {
    check_pending_global_store(true);
}

fn check_pending_global_store(through_alias: bool) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let stored = fixture.integer(73);
    let global_key = GlobalKey::new(jai_base::UnitId(22), GlobalDeclarationId(10));
    let group = super::super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let mut bodies = Bodies::default();
    bodies
        .globals
        .borrow_mut()
        .insert(global_key.clone(), Global {
            ty: s64,
            symbol: None,
            initialization: super::super::GlobalInitialization::Pending(ticket.clone()),
        });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let place = builder.add_global_place(s64, 8, global_key.clone(), "pending_value");
    let destination = if through_alias {
        let address = builder
            .append_address_of(entry, pointer, place, None)
            .unwrap();
        builder
            .append_project_dereference(entry, address, s64, 8, None)
            .unwrap()
    } else {
        place
    };
    let value = builder.append_constant(entry, s64, stored, None).unwrap();
    builder
        .append_store(entry, destination, value, None)
        .unwrap();
    let result = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let start = super::start_input(Rc::clone(&inputs), key(1));
    let activation = machine.prepare_start(start.clone()).unwrap();
    let stop = machine.start(&activation, start, &[]).unwrap();
    let super::super::ActivationStop::GlobalInput(wait) = stop else {
        panic!("pending global store must wait for its initializer: {stop:?}");
    };
    let storage = machine.memory.global_storage(global_key).unwrap();
    let initial = machine
        .memory
        .retained_domain()
        .read_reference(&storage.allocation.reference, 8)
        .unwrap();
    assert!(
        initial.initialized_bytes(0..8).is_err(),
        "the store must not precede initializer publication"
    );
    assert!(
        group.publish(vec![Some(super::super::GlobalInitializerValue::Zeroed)].into_boxed_slice())
    );
    let resumed = machine
        .advance(&activation, super::super::ResumeRequest {
            expected_program: inputs.incarnation(),
            input: super::super::ResumeInput::GlobalInput(Box::new(
                super::super::GlobalInputReply::new(&wait),
            )),
        })
        .unwrap();
    assert_eq!(resumed, super::super::ActivationStop::Returned);
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(0)
            .unwrap(),
        &73_i64.to_le_bytes()
    );
}

fn stack_marker() -> GlobalKey {
    GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(4))
}

fn reused_stack_marker() -> GlobalKey {
    GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(5))
}

fn suspending_frame_pointer_body(
    fixture: &mut Fixture,
    destination: GlobalKey,
    contents: i64,
) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let contents = fixture.integer(contents);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    let local = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, local, None).unwrap();
    let contents = builder.append_constant(entry, s64, contents, None).unwrap();
    builder.append_store(entry, local, contents, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    let output = builder.add_global_place(pointer, 8, destination, "frame_address");
    builder.append_store(entry, output, address, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "continue".into(),
                resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn read_marker_body(fixture: &mut Fixture, marker: GlobalKey) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let marker = builder.add_global_place(pointer, 8, marker, "frame_address");
    let address = builder.append_load(entry, marker, None).unwrap();
    let pointee = builder
        .append_project_dereference(entry, address, s64, 8, None)
        .unwrap();
    let value = builder.append_load(entry, pointee, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn start(
    machine: &mut Machine,
    fixture: &Fixture,
    bodies: &Bodies,
    slot: u32,
) -> super::super::Outcome {
    machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &key(slot),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("run")
}

fn parked(outcome: super::super::Outcome) -> Box<super::super::Run> {
    let super::super::Outcome::Suspended { dependency, run } = outcome else {
        panic!("run must park")
    };
    assert_eq!(dependency, "continue");
    run
}

fn value(machine: &Machine, global: GlobalKey) -> i64 {
    i64::from_le_bytes(machine.global_bytes(global).unwrap().try_into().unwrap())
}

fn assert_stack_reused_once(
    machine: &mut Machine,
    fixture: &mut Fixture,
    bodies: &mut Bodies,
    released: i64,
) {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let marker = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(4));
    bodies.globals.borrow_mut().insert(marker.clone(), Global {
        ty: pointer,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let after = builder.create_block();
    let local = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, local, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    let output = builder.add_global_place(pointer, 8, marker.clone(), "stack_address");
    builder.append_store(entry, output, address, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "continue".into(),
                resume: after,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(after, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    bodies.functions.insert(key(3), builder.finish().unwrap());
    let first = parked(start(machine, fixture, bodies, 3));
    let first_address = value(machine, marker.clone());
    let second = parked(start(machine, fixture, bodies, 3));
    let second_address = value(machine, marker);
    assert_ne!(
        first_address, second_address,
        "one returned stack cannot be handed out twice"
    );
    assert!(
        first_address == released || second_address == released,
        "the ended activation's stack must be reused"
    );
    machine.abandon(first).unwrap();
    machine.abandon(second).unwrap();
}

#[test]
fn global_symbol_binding_persists_and_refuses_another_identity() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let bodies = global_program(&mut fixture, global.clone());
    bodies.globals.borrow_mut().get_mut(&global).unwrap().symbol = Some("shared".into());
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let mut registers = super::super::Registers::default();
    let address = machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();
    let storage = machine.memory.global_storage(global.clone()).unwrap();
    assert_eq!(
        storage
            .allocation
            .reference
            .static_symbol(machine.memory.domain())
            .unwrap()
            .as_deref(),
        Some("shared")
    );
    assert_eq!(
        machine
            .global_address(&mut registers, &image, &inputs, global, None)
            .unwrap(),
        address
    );
    assert!(machine.bind_global_symbol(&storage, "conflicting").is_err());
    let foreign = GlobalKey::new(jai_base::UnitId(9), GlobalDeclarationId(3));
    assert!(
        machine
            .memory
            .bind_global_symbol(&storage.allocation.reference, "shared", Some(&foreign))
            .is_err()
    );
    machine
        .memory
        .bind_global_symbol(&storage.allocation.reference, "shared", Some(&storage.key))
        .unwrap();
    assert_eq!(
        storage
            .allocation
            .reference
            .static_symbol(machine.memory.domain())
            .unwrap()
            .as_deref(),
        Some("shared")
    );
    let metadata = machine.metadata();
    assert_eq!(metadata.symbols["shared"].address(), address);
    assert!(!metadata.symbols.contains_key("conflicting"));
}

#[test]
fn loaded_data_image_and_global_key_share_the_same_storage() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(9));
    let bodies = global_program(&mut fixture, global.clone());
    bodies.globals.borrow_mut().get_mut(&global).unwrap().symbol = Some("shared".into());
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder
        .add_root("shared", s64, crate::Value::Integer(13.into()))
        .unwrap();
    let data = builder.build().unwrap();
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&data, None).unwrap();
    let mut registers = super::super::Registers::default();
    let from_image = machine
        .global_address(
            &mut registers,
            &image,
            &inputs,
            global.clone(),
            Some("shared"),
        )
        .unwrap();
    let from_key = machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();
    assert_eq!(from_image, from_key);
    assert_eq!(
        machine.global_bytes(global.clone()).unwrap(),
        13_i64.to_le_bytes()
    );
    machine.memory.fill(from_key, 8, 0).unwrap();
    assert_eq!(machine.symbol_bytes("shared", 8).unwrap(), [0; 8]);
    assert_eq!(machine.global_bytes(global.clone()).unwrap(), [0; 8]);
    machine.reset_globals(jai_base::UnitId(8), |_| false);
    assert!(machine.memory.global_storage(global.clone()).is_none());
    assert!(!machine.metadata().symbols.contains_key("shared"));
    machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();
    assert_eq!(
        machine.global_bytes(global).unwrap(),
        41_i64.to_le_bytes(),
        "reset restores the declared initializer instead of reusing the modified image"
    );
}

#[test]
fn loaded_data_image_does_not_resolve_a_pending_global_ticket() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(10));
    let bodies = global_program(&mut fixture, global.clone());
    let ticket =
        super::super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh()).ticket(0);
    let mut globals = bodies.globals.borrow_mut();
    let definition = globals.get_mut(&global).unwrap();
    definition.symbol = Some("shared".into());
    definition.initialization = super::super::GlobalInitialization::Pending(ticket.clone());
    drop(globals);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder
        .add_root("shared", s64, crate::Value::Integer(13.into()))
        .unwrap();
    let data = builder.build().unwrap();
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&data, None).unwrap();
    let mut registers = super::super::Registers::default();
    machine
        .global_address(
            &mut registers,
            &image,
            &inputs,
            global.clone(),
            Some("shared"),
        )
        .unwrap();
    let storage = machine.memory.global_storage(global.clone()).unwrap();
    let (waiting, retained, _) = machine
        .memory
        .pending_global_access(&storage.allocation.reference, 8)
        .unwrap()
        .expect("a data image must not satisfy a pending source producer");
    assert_eq!(waiting, global);
    assert!(retained.same_issuer(&ticket));
}

#[test]
fn retained_global_pointer_capture_relocates_to_the_original_global_root() {
    for data_image_place in [false, true] {
        let mut fixture = Fixture::new();
        let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
        let mut bodies = global_program(&mut fixture, global.clone());
        bodies.globals.borrow_mut().get_mut(&global).unwrap().symbol = Some("shared".into());
        let s64 = fixture.primitive(PrimitiveType::S64);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: s64,
            typed: true,
        });
        let mut builder =
            FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![pointer]));
        builder.set_runtime(false);
        let entry = builder.create_block();
        let place = if data_image_place {
            builder.add_data_image_place(s64, 8, global.clone(), "shared")
        } else {
            builder.add_global_place(s64, 8, global.clone(), "shared")
        };
        let address = builder
            .append_address_of(entry, pointer, place, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![address],
                },
                None,
            )
            .unwrap();
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let mut machine = Machine::new().unwrap();
        let super::super::Outcome::Returned(returned) = start(&mut machine, &fixture, &bodies, 1)
        else {
            panic!("global address must return");
        };
        let pointer_value = super::super::MachineValue::new(Arc::new(returned), 0).unwrap();
        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        builder
            .add_root("shared", s64, crate::Value::Integer(41.into()))
            .unwrap();
        builder
            .add_root("pointer", pointer, crate::Value::Machine {
                ty: pointer,
                value: pointer_value,
            })
            .unwrap();
        let image = builder.build().unwrap();
        assert_eq!(image.allocations.len(), 2);
        let shared = image
            .roots
            .iter()
            .find(|root| root.symbol == "shared")
            .unwrap();
        assert_eq!(
            &image.bytes[shared.offset as usize..shared.offset as usize + 8],
            &41_i64.to_le_bytes()
        );
        let pointer = image
            .roots
            .iter()
            .find(|root| root.symbol == "pointer")
            .unwrap();
        assert!(
            image.relocations.iter().any(|relocation| {
                relocation.offset == pointer.offset
                    && relocation.target
                        == jai_semantic_model::DataImageRelocationTarget::Allocation(
                            "shared".into(),
                        )
                    && relocation.addend == 0
            }),
            "{image:?}"
        );
    }
}

#[test]
fn symbolic_global_pointer_uses_the_reset_working_cell() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let mut bodies = global_program(&mut fixture, global.clone());
    bodies.globals.borrow_mut().get_mut(&global).unwrap().symbol = Some("shared".into());
    bodies
        .functions
        .insert(key(1), write_body(&mut fixture, global, 71, false, false));
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let address = fixture.constants.intern(ConstantValue::DataPointer {
        target: "shared".into(),
        addend: jai_semantic_model::ByteAddend::zero(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let address = builder
        .append_constant(entry, pointer, address, None)
        .unwrap();
    let pointee = builder
        .append_project_dereference(entry, address, s64, 8, None)
        .unwrap();
    let loaded = builder.append_load(entry, pointee, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(2), builder.finish().unwrap());

    let mut machine = Machine::new().unwrap();
    assert!(matches!(
        start(&mut machine, &fixture, &bodies, 1),
        super::super::Outcome::Returned(_)
    ));
    let super::super::Outcome::Returned(before) = start(&mut machine, &fixture, &bodies, 2) else {
        panic!("pointer read must return");
    };
    assert_eq!(
        machine
            .constant_projection(
                &Arc::new(before).projection(0).unwrap(),
                &mut fixture.constants
            )
            .unwrap(),
        Some(ConstantValue::Integer(71.into()))
    );

    machine.reset_globals(jai_base::UnitId(8), |_| false);
    let super::super::Outcome::Returned(after) = start(&mut machine, &fixture, &bodies, 2) else {
        panic!("pointer read after reset must return");
    };
    assert_eq!(
        machine
            .constant_projection(
                &Arc::new(after).projection(0).unwrap(),
                &mut fixture.constants
            )
            .unwrap(),
        Some(ConstantValue::Integer(41.into()))
    );
}

#[test]
fn fault_after_park_preserves_a_later_global_write() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let mut bodies = global_program(&mut fixture, global.clone());
    bodies.functions.insert(
        key(1),
        write_body(&mut fixture, global.clone(), 71, true, true),
    );
    bodies.functions.insert(
        key(2),
        write_body(&mut fixture, global.clone(), 83, false, false),
    );
    let mut machine = Machine::new().unwrap();
    machine
        .global_address(
            &mut super::super::Registers::default(),
            &fixture.image(),
            &bodies.execution_inputs(&fixture.image()),
            global.clone(),
            None,
        )
        .unwrap();
    let run = parked(start(&mut machine, &fixture, &bodies, 1));
    let stack = value(&machine, stack_marker());
    assert_eq!(value(&machine, global.clone()), 71);
    assert!(matches!(
        start(&mut machine, &fixture, &bodies, 2),
        super::super::Outcome::Returned(_)
    ));
    assert_eq!(value(&machine, global.clone()), 83);
    let inputs = std::sync::Arc::clone(run.inputs());
    let Err(super::super::ResumeFailure::Fault(fault)) = machine.resume(&*inputs, run, None) else {
        panic!("resumed activation must fault")
    };
    assert_eq!(fault.message, "assertion failed");
    assert_eq!(*fault.trace[0].body(), key(1));
    assert_eq!(value(&machine, global), 83);
    assert_stack_reused_once(&mut machine, &mut fixture, &mut bodies, stack);
}

#[test]
fn abandon_after_park_preserves_a_later_global_write() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let mut bodies = global_program(&mut fixture, global.clone());
    bodies.functions.insert(
        key(1),
        write_body(&mut fixture, global.clone(), 71, true, true),
    );
    bodies.functions.insert(
        key(2),
        write_body(&mut fixture, global.clone(), 83, false, false),
    );
    let mut machine = Machine::new().unwrap();
    machine
        .global_address(
            &mut super::super::Registers::default(),
            &fixture.image(),
            &bodies.execution_inputs(&fixture.image()),
            global.clone(),
            None,
        )
        .unwrap();
    let run = parked(start(&mut machine, &fixture, &bodies, 1));
    let stack = value(&machine, stack_marker());
    assert!(matches!(
        start(&mut machine, &fixture, &bodies, 2),
        super::super::Outcome::Returned(_)
    ));
    machine.abandon(run).unwrap();
    assert_eq!(value(&machine, global), 83);
    assert_stack_reused_once(&mut machine, &mut fixture, &mut bodies, stack);
}

#[test]
fn abandoned_frame_pointer_stays_expired_after_stack_address_reuse() {
    enum Retirement {
        AbandonRun,
        DropRun,
        RetireActivation,
        DropActivation,
        DropLastActivationClone,
    }
    for (retirement, action) in [
        ("explicit abandon", Retirement::AbandonRun),
        ("drop receipt", Retirement::DropRun),
        ("retire activation", Retirement::RetireActivation),
        ("drop activation", Retirement::DropActivation),
        (
            "drop last activation clone",
            Retirement::DropLastActivationClone,
        ),
    ] {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies::default();
        let s64 = fixture.primitive(PrimitiveType::S64);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: s64,
            typed: true,
        });
        for marker in [stack_marker(), reused_stack_marker()] {
            bodies.globals.borrow_mut().insert(marker, Global {
                ty: pointer,
                symbol: None,
                initialization: super::super::GlobalInitialization::Ready(None),
            });
        }
        bodies.functions.insert(
            key(1),
            suspending_frame_pointer_body(&mut fixture, stack_marker(), 0x37),
        );
        bodies.functions.insert(
            key(2),
            suspending_frame_pointer_body(&mut fixture, reused_stack_marker(), 0x69),
        );
        bodies.functions.insert(
            key(3),
            read_marker_body(&mut fixture, reused_stack_marker()),
        );
        bodies
            .functions
            .insert(key(4), read_marker_body(&mut fixture, stack_marker()));

        let mut machine = Machine::new().unwrap();
        let expired_address = match action {
            Retirement::AbandonRun | Retirement::DropRun => {
                let first = parked(start(&mut machine, &fixture, &bodies, 1));
                let address = value(&machine, stack_marker());
                match action {
                    Retirement::AbandonRun => machine.abandon(first).unwrap(),
                    Retirement::DropRun => drop(first),
                    _ => unreachable!(),
                }
                address
            },
            Retirement::RetireActivation
            | Retirement::DropActivation
            | Retirement::DropLastActivationClone => {
                let input = super::start_input(bodies.execution_inputs(&fixture.image()), key(1));
                let activation = machine.prepare_start(input.clone()).unwrap();
                assert!(matches!(
                    machine.start(&activation, input, &[]).unwrap(),
                    super::super::ActivationStop::Dependency(_)
                ));
                let address = value(&machine, stack_marker());
                match action {
                    Retirement::RetireActivation => machine.retire(&activation).unwrap(),
                    Retirement::DropActivation => {},
                    Retirement::DropLastActivationClone => {
                        let retained = activation.clone();
                        drop(activation);
                        let super::super::Outcome::Returned(current) =
                            start(&mut machine, &fixture, &bodies, 4)
                        else {
                            panic!("a retained activation clone keeps its frame readable");
                        };
                        assert_eq!(current.bytes(0).unwrap(), &0x37_i64.to_le_bytes());
                        drop(current);
                        drop(retained);
                    },
                    _ => unreachable!(),
                }
                address
            },
        };

        let second = parked(start(&mut machine, &fixture, &bodies, 2));
        assert_eq!(
            value(&machine, reused_stack_marker()),
            expired_address,
            "the new frame occupies the same native address after {retirement}"
        );

        let super::super::Outcome::Returned(current) = start(&mut machine, &fixture, &bodies, 3)
        else {
            panic!("the live frame pointer must be readable");
        };
        assert_eq!(
            i64::from_le_bytes(current.bytes(0).unwrap().try_into().unwrap()),
            0x69
        );

        let Err(fault) = machine.run(
            bodies.execution_inputs(&fixture.image()),
            &key(4),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        ) else {
            panic!("dereferencing the expired frame pointer must fault");
        };
        assert_eq!(
            fault.message, "a memory reference names expired storage",
            "{retirement}"
        );
        machine.abandon(second).unwrap();
    }
}

#[test]
fn fault_preserves_its_own_global_write_and_new_storage() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let mut bodies = global_program(&mut fixture, global.clone());
    bodies.functions.insert(
        key(1),
        write_body(&mut fixture, global.clone(), 71, false, true),
    );
    let mut machine = Machine::new().unwrap();
    let Err(fault) = machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(1),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("activation must fault")
    };
    assert_eq!(fault.message, "assertion failed");
    assert_eq!(value(&machine, global.clone()), 71);
    assert_eq!(machine.global_initializer_applied(global), Some(true));
}

#[test]
fn storage_capture_keeps_copied_padding_and_the_original_reference_after_global_mutation() {
    use jai_semantic_model::{AggregateKey, AggregateKind, StorageKeyRun};

    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Captured_Record".into(),
        source_fingerprint: 57604,
    });
    let source = jai_semantic_model::AggregateSourceId::new(57604, jai_base::TextRange::new(0, 1));
    let mut fields = jai_semantic_model::MemberProductBuilder::new();
    for (ordinal, (name, ty)) in [("tag", byte), ("data", pointer)].into_iter().enumerate() {
        fields
            .push(jai_semantic_model::AggregateMemberRecord::compiler_owned(
                jai_semantic_model::AggregateMemberId {
                    source,
                    range: jai_base::TextRange::new(0, 1),
                    ordinal: ordinal as u32,
                },
                name.into(),
                jai_semantic_model::FieldSpec {
                    ty: jai_semantic_model::FieldTypeSpec::Known(ty),
                    initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
                    union_tag: None.into(),
                    layout: jai_semantic_model::AggregateMemberLayout {
                        alignment: None,
                        placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                    },
                    exposure: jai_semantic_model::AggregateMemberExposure::Direct,
                },
            ))
            .unwrap();
    }
    let aggregate = fixture.aggregates.get_mut(definition).unwrap();
    aggregate.set_template_fields(fields.finish());
    aggregate.source_complete = true;
    let record = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(8));
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: record,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let address = machine
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    let allocation = machine.memory.allocate(8, 16).unwrap();
    let reference = allocation.reference.value_key();
    machine.memory.write(address, &[47; 16]).unwrap();
    machine.memory.write(address, &[7]).unwrap();
    let value = allocation.clone().into_representation();
    // SAFETY: the original global producer owns its pointer member in this machine.
    unsafe {
        machine
            .memory
            .write_pointer_representation(address + 8, &value)
    }
    .unwrap();
    let original = machine
        .global_projection(global.clone())
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    machine.memory.write(address + 1, &[0; 7]).unwrap();
    let changed = machine
        .global_projection(global)
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    let key = |capture: &super::super::RetainedStorageCapture| {
        capture
            .try_storage_key(|interpretation| match interpretation {
                super::super::ReferenceInterpretation::Storage(reference) => {
                    Ok(reference.value_key())
                },
                _ => Err(()),
            })
            .unwrap()
    };
    let original_key = key(&original);
    let changed_key = key(&changed);
    assert_ne!(original_key, changed_key);
    assert_eq!(original.source().ty(), record);
    assert_eq!(
        original_key.project(0..1).unwrap(),
        changed_key.project(0..1).unwrap(),
    );
    assert_eq!(
        original_key.project(8..16).unwrap(),
        changed_key.project(8..16).unwrap(),
    );
    assert_eq!(original_key.project(1..8).unwrap().runs(), &[
        StorageKeyRun::Bytes(vec![47; 7])
    ]);
    assert_eq!(changed_key.project(1..8).unwrap().runs(), &[
        StorageKeyRun::Bytes(vec![0; 7])
    ]);
    assert_eq!(original_key.references()[0].interpretation, reference);
    machine
        .memory
        .write(allocation.address(), &[31; 8])
        .unwrap();
    let selected = match &original.snapshot().references()[0].interpretation {
        super::super::ReferenceInterpretation::Storage(reference) => reference,
        _ => panic!("the global's pointer retains its storage reference"),
    };
    let selected_owned = selected.clone();
    let argument = super::super::ExecutionArgument::returned(
        super::super::MachineValue::from_projection(original.source().clone()),
    )
    .normalize(&super::super::ValueNormalizationAction::Copy)
    .unwrap()
    .capture_storage()
    .unwrap();
    let mut prepared_image = super::super::PreparedRetainedStorageFreeze::default();
    prepared_image
        .include_roots(vec![argument.clone().into(), argument.clone().into()])
        .unwrap();
    assert!(
        prepared_image
            .take_native_callable_occurrences()
            .unwrap()
            .is_empty()
    );
    let scalar = super::super::ExecutionArgument::scalar(&[3])
        .unwrap()
        .capture_storage()
        .unwrap();
    let frozen_roots = super::super::FrozenRetainedStorage::freeze_selected_joint(vec![
        original.clone().into(),
        argument.into(),
        scalar.into(),
    ])
    .unwrap();
    let frozen = &frozen_roots[0];
    let encode_backing = |backing: super::super::FrozenAllocationCapture| {
        let alignment = backing.alignment();
        let storage = backing
            .try_storage_key(|_| Err::<jai_semantic_model::OutputReference, ()>(()))
            .unwrap();
        let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let mut output = jai_semantic_model::OutputProjectionBuilder::new_exact(&target);
        output
            .prepare_allocation_storage(reference.allocation, |_| Ok::<_, ()>((alignment, storage)))
            .unwrap();
        output.finish().exact_material().unwrap().clone()
    };
    assert!(std::ptr::eq(
        frozen
            .root_reference(
                0,
                &super::super::ReferenceInterpretation::Storage(selected.clone())
                    .value_key()
                    .unwrap()
            )
            .unwrap(),
        &frozen.root().references()[0].interpretation,
    ));
    assert!(
        frozen
            .root_reference(
                1,
                &super::super::ReferenceInterpretation::Storage(selected.clone())
                    .value_key()
                    .unwrap()
            )
            .is_none()
    );
    let selected_material = encode_backing(frozen.allocation(selected).unwrap().unwrap());
    machine
        .memory
        .write(allocation.address(), &[59; 8])
        .unwrap();
    let builder = crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    let builder = builder
        .with_prepared_argument_roots(prepared_image, vec![
            ("first".into(), record, 8),
            ("second".into(), record, 8),
        ])
        .unwrap();
    let data_image = builder.build().unwrap();
    let [first, second] = data_image.relocations.as_slice() else {
        panic!("expected two pointer slots");
    };
    assert_eq!(first.offset, data_image.roots[0].offset + 8);
    assert_eq!(second.offset, data_image.roots[1].offset + 8);
    assert_eq!(first.target, second.target);
    assert_eq!(first.addend, second.addend);
    let jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) = &first.target else {
        panic!("expected one shared allocation");
    };
    let backing = data_image
        .allocations
        .iter()
        .find(|allocation| &allocation.symbol == symbol)
        .unwrap();
    assert_eq!(data_image.allocations.len(), 3);
    assert_eq!(&data_image.bytes[backing.offset as usize..][..8], &[31; 8]);
    let frozen_backing = frozen.allocation(selected).unwrap().unwrap();
    assert_eq!(frozen_backing.alignment(), 16);
    assert_eq!(
        frozen_backing
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        &[StorageKeyRun::Bytes(vec![31; 8])],
        "the selected allocation does not change when live memory is edited"
    );
    assert_eq!(
        selected_material,
        encode_backing(frozen.allocation(selected).unwrap().unwrap())
    );
    let newer = original.freeze_allocations().unwrap();
    assert_ne!(
        selected_material,
        encode_backing(newer.allocation(selected).unwrap().unwrap()),
        "a new selection observes changed backing while the old one stays frozen"
    );
    assert_eq!(
        frozen_roots[1]
            .allocation(selected)
            .unwrap()
            .unwrap()
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        frozen_backing
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        "aliased selected roots share the same frozen allocation"
    );
    assert!(
        frozen_roots[2].allocation(selected).unwrap().is_some(),
        "all roots retain the same joint allocation graph, even a scalar root"
    );
    let unrelated = machine.memory.allocate(8, 8).unwrap();
    assert!(frozen.allocation(&unrelated.reference).unwrap().is_none());
    let outside = allocation.reference.offset_bytes(9).unwrap();
    assert!(
        frozen.allocation(&outside).unwrap().is_some(),
        "pointer arithmetic preserves the same allocation even outside its bounds"
    );

    // A later root supplies the actual B-domain route even though its own
    // root lanes contain no storage reference.
    let mut other = Machine::new().unwrap();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(8));
    let scalar_global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(9));
    bodies
        .globals
        .borrow_mut()
        .insert(scalar_global.clone(), Global {
            ty: s64,
            symbol: None,
            initialization: super::super::GlobalInitialization::Ready(None),
        });
    let other_address = other
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            scalar_global.clone(),
            None,
        )
        .unwrap();
    other
        .memory
        .write(other_address, &0i64.to_le_bytes())
        .unwrap();
    let other_allocation = other.memory.allocate(8, 8).unwrap();
    other
        .memory
        .write(other_allocation.address(), &[83; 8])
        .unwrap();
    let other_reference = other_allocation.reference.clone();
    let other_route = other
        .global_projection(scalar_global)
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    // SAFETY: this test owns the pointer member and its referenced allocation.
    unsafe {
        machine.memory.write_pointer_representation(
            address + 8,
            &other_allocation.clone().into_representation(),
        )
    }
    .unwrap();
    let cross_domain = machine
        .global_projection(global)
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    let mut preparation = super::super::PreparedRetainedStorageFreeze::default();
    preparation
        .include_roots(vec![original.clone().into()])
        .unwrap();
    machine
        .memory
        .write(allocation.address(), &[91; 8])
        .unwrap();
    preparation
        .include_roots(vec![cross_domain.into()])
        .unwrap();
    assert!(!preparation.is_closed());
    preparation.resume().unwrap();
    assert!(
        !preparation.is_closed(),
        "resumption cannot invent a missing owner's custody"
    );
    let mut preparation = match preparation.finish() {
        Ok(_) => panic!("the missing actual owner prevents completion"),
        Err(preparation) => *preparation,
    };
    machine
        .memory
        .write(allocation.address(), &[97; 8])
        .unwrap();
    let mut owner_selection = super::super::PreparedRetainedStorageFreeze::default();
    owner_selection
        .include_roots(vec![other_route.into()])
        .unwrap();
    let custody = owner_selection
        .root_custody(0)
        .expect("the actual B-domain root");
    drop(owner_selection);
    drop(other_allocation);
    drop(other);
    preparation.supply_root_custody(custody).unwrap();
    preparation.resume().unwrap();
    assert!(preparation.is_closed());
    let frozen_cross = match preparation.finish() {
        Ok(roots) => roots,
        Err(_) => panic!("all actual owner routes were supplied"),
    };
    assert_eq!(
        frozen_cross[0]
            .allocation(&selected_owned)
            .unwrap()
            .unwrap()
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        &[StorageKeyRun::Bytes(vec![59; 8])],
        "adding a child must not recapture an already observed allocation"
    );
    assert_eq!(
        frozen_cross[1]
            .allocation(&other_reference)
            .unwrap()
            .unwrap()
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        &[StorageKeyRun::Bytes(vec![83; 8])],
        "the later scalar root supplies the actual cross-domain owner"
    );

    drop(allocation);
    drop(machine);
    assert_eq!(key(&original), original_key);
    drop(original);
    drop(changed);
    let detached = frozen.allocation(&selected_owned).unwrap().unwrap();
    assert_eq!(
        detached
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap()
            .runs(),
        &[StorageKeyRun::Bytes(vec![31; 8])],
        "frozen allocation observations do not need the original memory owner"
    );
}

#[test]
fn distinct_global_observations_keep_original_placement_through_aliasing_and_writes() {
    use jai_semantic_model::StorageKeyRun;
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let target = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(81));
    let root = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(82));
    let alias = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(83));
    let bodies = Bodies::default();
    for (key, ty) in [(target.clone(), s64), (root.clone(), pointer)] {
        bodies.globals.borrow_mut().insert(key, Global {
            ty,
            symbol: None,
            initialization: super::super::GlobalInitialization::Ready(None),
        });
    }
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let target_address = machine
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            target.clone(),
            None,
        )
        .unwrap();
    let root_address = machine
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            root.clone(),
            None,
        )
        .unwrap();
    machine
        .memory
        .write(target_address, &31i64.to_le_bytes())
        .unwrap();
    let placed = machine.memory.global_storage(target.clone()).unwrap();
    let target_reference = placed.allocation.reference.clone();
    // SAFETY: both global places are owned by this test and no native access overlaps.
    unsafe {
        machine.memory.write_pointer_representation(
            root_address,
            &placed.allocation.clone().into_representation(),
        )
    }
    .unwrap();
    let selected = machine
        .global_projection(root)
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    let old = selected.freeze_allocations().unwrap();
    machine
        .memory
        .write(target_address, &67i64.to_le_bytes())
        .unwrap();
    let placement = super::super::memory::GlobalPlacement {
        image: Arc::clone(&placed.image),
        ty: s64,
        size: 8,
        alignment: 8,
        initial: super::super::memory::GlobalInitialValue::Zeroed,
    };
    assert_eq!(
        machine
            .memory
            .bind_image_global(alias, &placement, &target_reference)
            .unwrap(),
        target_address,
    );
    let later = selected.freeze_allocations().unwrap();
    drop(selected);
    drop(placed);
    drop(machine);
    for (observation, expected) in [(&old, 31i64), (&later, 67i64)] {
        let allocation = observation.allocation(&target_reference).unwrap().unwrap();
        assert_eq!(allocation.global_origin(), Some(&target));
        let value = allocation
            .try_storage_key(|reference| reference.value_key().ok_or(()))
            .unwrap();
        assert_eq!(value.runs(), &[StorageKeyRun::Bytes(
            expected.to_le_bytes().to_vec()
        )]);
    }
}

#[test]
fn frozen_root_selects_distinct_equal_reference_objects_by_group() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pair = fixture.types.intern(Type::FixedArray {
        element: pointer,
        length: 2,
    });
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(9));
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: pair,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let address = machine
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    let allocation = machine.memory.allocate(8, 8).unwrap();
    for offset in [0, 8] {
        let value = jai_memory::Representation::from_reference(
            allocation.address().to_le_bytes(),
            super::super::ReferenceInterpretation::Storage(allocation.reference.clone()),
        );
        // SAFETY: each destination is a distinct pointer slot in this global.
        unsafe {
            machine
                .memory
                .write_pointer_representation(address + offset, &value)
        }
        .unwrap();
    }
    let capture = machine
        .global_projection(global)
        .unwrap()
        .unwrap()
        .capture_storage()
        .unwrap();
    let key = capture
        .try_storage_key(|reference| reference.value_key().ok_or(()))
        .unwrap();
    assert_eq!(key.references().len(), 2);
    assert_eq!(
        key.references()[0].interpretation,
        key.references()[1].interpretation
    );
    let frozen = capture.freeze_allocations().unwrap();
    let first = frozen
        .root_reference(0, &key.references()[0].interpretation)
        .unwrap();
    let second = frozen
        .root_reference(1, &key.references()[1].interpretation)
        .unwrap();
    assert!(
        !std::ptr::eq(first, second),
        "equal semantic keys retain their separate original reference objects"
    );
    assert!(
        frozen
            .root_reference(0, &jai_semantic_model::ReferenceValueKey::Null)
            .is_none(),
        "a group selector cannot authenticate a different reference"
    );
    assert!(
        frozen
            .root_reference(2, &key.references()[0].interpretation)
            .is_none()
    );
}

#[test]
fn global_projection_retains_its_actual_nonconstant_storage_and_detached_value() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(7));
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: pointer,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let coordinator = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let address = machine
        .global_address(
            &mut super::super::Registers::default(),
            &image,
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    let allocation = machine.memory.allocate(8, 16).unwrap();
    machine
        .memory
        .write(allocation.address(), &73_i64.to_le_bytes())
        .unwrap();
    let value = allocation.clone().into_representation();
    // SAFETY: the actual global producer owns this storage range in this machine.
    unsafe { machine.memory.write_pointer_representation(address, &value) }.unwrap();
    let projection = machine.global_projection(global.clone()).unwrap().unwrap();
    assert_eq!(projection.global_key(), Some(global.clone()));
    assert_eq!(projection.source_range(), address..address + 8);
    assert_eq!(projection.ty(), pointer);
    assert!(projection.belongs_to(&machine));
    assert!(
        machine
            .constant(
                &projection.image(),
                projection.ty(),
                projection.bytes().unwrap(),
                &mut ConstantInterner::default()
            )
            .unwrap()
            .is_none()
    );
    let retained = super::super::MachineValue::from_projection(projection);
    let capture = retained.capture_storage().unwrap();
    assert!(
        capture
            .try_storage_key::<jai_semantic_model::AllocationReferenceKey, _>(|_| Err(()))
            .is_err()
    );
    machine.memory.write(address, &0_u64.to_le_bytes()).unwrap();
    let captured_key = capture
        .try_storage_key(|reference| match reference {
            super::super::ReferenceInterpretation::Storage(reference) => Ok(reference.value_key()),
            _ => Err(()),
        })
        .unwrap();
    assert_eq!(
        captured_key.references()[0].interpretation,
        allocation.reference.value_key()
    );
    assert_eq!(capture.source().ty(), pointer);
    assert_eq!(machine.global_bytes(global).unwrap(), 0_u64.to_le_bytes());
    assert_eq!(
        retained.bytes().unwrap(),
        allocation.address().to_le_bytes()
    );
    let jai_memory::ReferenceObservation::Complete(super::super::ReferenceInterpretation::Storage(
        reference,
    )) = retained.representation().reference(0..8).unwrap()
    else {
        panic!("a global projection must retain the actual pointer issuer");
    };
    let reference = reference.clone();
    let domain = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    drop(allocation);
    drop(inputs);
    drop(retained);
    drop(machine);
    assert!(
        coordinator.upgrade().is_none(),
        "a retained global value needs immutable type facts, not coordinator services"
    );
    assert!(matches!(
        capture.source().image().types.get(pointer),
        Some(Type::Pointer { pointee, typed: true }) if *pointee == s64
    ));
    let domain = domain
        .upgrade()
        .expect("the storage capture retains its original projection and Memory domain");
    assert_eq!(
        capture
            .try_storage_key(|reference| match reference {
                super::super::ReferenceInterpretation::Storage(reference) => {
                    Ok(reference.value_key())
                },
                _ => Err(()),
            })
            .unwrap(),
        captured_key
    );
    let pointee = domain.read_reference(&reference, 8).unwrap();
    assert_eq!(
        pointee.initialized_bytes(0..8).unwrap(),
        &73_i64.to_le_bytes()
    );
}

#[test]
fn successful_resume_observes_a_later_global_write() {
    let mut fixture = Fixture::new();
    let global = GlobalKey::new(jai_base::UnitId(8), GlobalDeclarationId(3));
    let mut bodies = global_program(&mut fixture, global.clone());
    bodies.functions.insert(
        key(1),
        write_body(&mut fixture, global.clone(), 71, true, false),
    );
    bodies.functions.insert(
        key(2),
        write_body(&mut fixture, global.clone(), 83, false, false),
    );
    let mut machine = Machine::new().unwrap();
    let run = parked(start(&mut machine.enter_world(), &fixture, &bodies, 1));
    let world = std::sync::Arc::clone(&machine.world);
    let storage = world.memory.global_storage(global.clone()).unwrap();
    assert_eq!(
        world.memory.bytes(storage.address, storage.size).unwrap(),
        &71_i64.to_le_bytes()
    );

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut scope = machine.enter_world();
        {
            let mut nested = scope.enter_world();
            assert!(matches!(
                start(&mut nested, &fixture, &bodies, 2),
                super::super::Outcome::Returned(_)
            ));
        }
        assert_eq!(value(&scope, global.clone()), 83);
        assert!(
            std::sync::Arc::ptr_eq(&scope.world, &world),
            "nested scopes retain the same shared execution world"
        );
        panic!("the coordinator unwinds after the second run wrote its global");
    }));
    assert!(unwound.is_err(), "coordinator unwind must propagate");
    let storage = world.memory.global_storage(global.clone()).unwrap();
    assert_eq!(
        world.memory.bytes(storage.address, storage.size).unwrap(),
        &83_i64.to_le_bytes()
    );

    let super::super::Outcome::Returned(values) = {
        let inputs = std::sync::Arc::clone(run.inputs());
        machine.enter_world().resume(&*inputs, run, None)
    }
    .unwrap() else {
        panic!("resumed run returns")
    };
    assert_eq!(
        i64::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap()),
        83
    );
    assert_eq!(value(&machine.enter_world(), global), 83);
}
