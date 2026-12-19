use super::*;

#[test]
fn data_projection_does_not_require_an_initialized_view_count() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let array = fixture
        .types
        .intern(Type::FixedArray { element, length: 1 });
    let view = fixture.types.intern(Type::ArrayView { element });
    let number = fixture.integer(17);
    let contents = fixture.constants.intern(ConstantValue::Aggregate {
        ty: array,
        fields: vec![(None, number)],
    });
    let mut builder = FunctionBuilder::new(
        SignatureId(1),
        signature(Vec::new(), vec![pointer, element, element]),
    );
    builder.set_runtime(false);
    let entry = builder.create_block();
    let backing = builder.add_stack_place(array, 8);
    builder.append_alloc_stack(entry, backing, None).unwrap();
    let contents = builder
        .append_constant(entry, array, contents, None)
        .unwrap();
    builder
        .append_store(entry, backing, contents, None)
        .unwrap();
    let data = builder
        .append_array_data(entry, pointer, backing, None)
        .unwrap();
    let descriptor = builder.add_stack_place(view, 8);
    builder.mark_explicitly_uninitialized(descriptor).unwrap();
    builder.append_alloc_stack(entry, descriptor, None).unwrap();
    let field = builder
        .append_project_member(
            entry,
            descriptor,
            jai_jir::MemberProjection::new("data", pointer, 8),
            None,
        )
        .unwrap();
    builder.append_store(entry, field, data, None).unwrap();
    let data = builder
        .append_array_data(entry, pointer, descriptor, None)
        .unwrap();
    let pointed = builder
        .append_project_dereference(entry, data, element, 8, None)
        .unwrap();
    let value = builder.append_load(entry, pointed, None).unwrap();
    let index = builder
        .append_constant(entry, element, fixture.integer(0), None)
        .unwrap();
    let indexed = builder
        .append_project_index_at(entry, descriptor, index, element, 8, false, None)
        .unwrap();
    let unchecked = builder.append_load(entry, indexed, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![data, value, unchecked],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Returned(returned) = machine
        .run(
            inputs,
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("ordinary data projection returns");
    };
    let returned = Arc::new(returned);
    assert_eq!(
        i64::from_le_bytes(returned.bytes(1).unwrap().try_into().unwrap()),
        17
    );
    assert_eq!(
        i64::from_le_bytes(returned.bytes(2).unwrap().try_into().unwrap()),
        17,
        "unchecked indexing reads the initialized data pointer, not the uninitialized count"
    );
    let capture = returned.projection(0).unwrap().capture_storage().unwrap();
    let [reference] = capture.snapshot().references() else {
        panic!("one ordinary pointer");
    };
    let super::super::ReferenceInterpretation::Storage(reference) = &reference.interpretation
    else {
        panic!("ordinary storage authority remains");
    };
    assert!(
        reference.value_key().view_origin.is_none(),
        "unknown count cannot certify a parent interval"
    );
}

#[test]
fn empty_typed_view_has_no_stored_element() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::Code);
    let array = fixture
        .types
        .intern(Type::FixedArray { element, length: 0 });
    let view = fixture.types.intern(Type::ArrayView { element });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![view]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let backing = builder.add_stack_place(array, 8);
    builder.append_alloc_stack(entry, backing, None).unwrap();
    let value = builder
        .append_array_view_from_place(entry, view, backing, None)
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
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Returned(raw) = machine
        .run(
            inputs,
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("empty view returns");
    };
    let view = Arc::new(raw)
        .projection(0)
        .unwrap()
        .array_view()
        .unwrap()
        .expect("empty typed view");
    assert!(view.is_empty());
    assert!(view.element(0).unwrap().is_none());
}

#[test]
fn pointer_arithmetic_preserves_parent_bounds_and_element_alignment() {
    for (parent_length, byte_offset, length, error) in [
        (3, 1, 1, Some("not element-aligned")),
        (1, 8, 1, Some("exceed its originating parent")),
        (3, 24, 0, None),
        (3, 25, 0, Some("exceed its originating parent")),
        (3, 8, 2, None),
    ] {
        let mut fixture = Fixture::new();
        let element = fixture.primitive(PrimitiveType::S64);
        let byte = fixture.primitive(PrimitiveType::U8);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: element,
            typed: true,
        });
        let bytes = fixture.types.intern(Type::Pointer {
            pointee: byte,
            typed: true,
        });
        let array = fixture
            .types
            .intern(Type::FixedArray { element, length: 3 });
        let view = fixture.types.intern(Type::ArrayView { element });
        let fields = [17, 29, 53]
            .into_iter()
            .map(|number| (None, fixture.integer(number)))
            .collect();
        let contents = fixture
            .constants
            .intern(ConstantValue::Aggregate { ty: array, fields });
        let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![view]));
        builder.set_runtime(false);
        let entry = builder.create_block();
        let backing = builder.add_stack_place(array, 8);
        builder.append_alloc_stack(entry, backing, None).unwrap();
        let contents = builder
            .append_constant(entry, array, contents, None)
            .unwrap();
        builder
            .append_store(entry, backing, contents, None)
            .unwrap();
        let data = builder
            .append_array_data(entry, pointer, backing, None)
            .unwrap();
        let count = fixture.integer(parent_length);
        let count = builder
            .append_constant(entry, element, count, None)
            .unwrap();
        let parent = builder
            .append_array_view_from_data(entry, view, data, count, None)
            .unwrap();
        let descriptor = builder.add_stack_place(view, 8);
        builder.append_alloc_stack(entry, descriptor, None).unwrap();
        builder
            .append_store(entry, descriptor, parent, None)
            .unwrap();
        let data = builder
            .append_array_data(entry, pointer, descriptor, None)
            .unwrap();
        let data = builder
            .append_cast(entry, bytes, data, jai_jir::CastKind::Pointer, None)
            .unwrap();
        let offset = fixture.integer(byte_offset);
        let offset = builder
            .append_constant(entry, element, offset, None)
            .unwrap();
        let data = builder
            .append_pointer_offset(entry, bytes, data, offset, false, None)
            .unwrap();
        let data = builder
            .append_cast(entry, pointer, data, jai_jir::CastKind::Pointer, None)
            .unwrap();
        let count = fixture.integer(length);
        let count = builder
            .append_constant(entry, element, count, None)
            .unwrap();
        let selected = builder
            .append_array_view_from_data(entry, view, data, count, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![selected],
                },
                None,
            )
            .unwrap();
        let mut bodies = Bodies::default();
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let inputs = bodies.execution_inputs(&fixture.image());
        let mut machine = Machine::new().unwrap();
        let super::super::Outcome::Returned(returned) = machine
            .run(
                inputs,
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("pointer arithmetic returns its descriptor");
        };
        let projection = Arc::new(returned).projection(0).unwrap();
        assert_eq!(projection.array_view_count().unwrap(), length as u64);
        match error {
            Some(message) => {
                let error = projection.array_view().unwrap_err();
                assert!(error.to_string().contains(message), "{error}");
            },
            None => {
                let selected = projection.array_view().unwrap().expect("known parent");
                assert_eq!(selected.len(), length as u64);
                if length == 0 {
                    assert!(selected.element(0).unwrap().is_none());
                } else {
                    for (index, expected) in [29_i64, 53].into_iter().enumerate() {
                        let value = selected.element(index as u64).unwrap().unwrap();
                        assert_eq!(value.bytes().unwrap(), expected.to_le_bytes());
                    }
                }
            },
        }
    }
}

#[test]
fn evaluated_pointer_selection_retains_same_address_parent_bounds() {
    for (then_length, else_length, choose_then, admitted) in [
        (1, 3, false, true),
        (1, 3, true, false),
        (3, 1, true, true),
        (3, 1, false, false),
    ] {
        let mut fixture = Fixture::new();
        let element = fixture.primitive(PrimitiveType::S64);
        let boolean = fixture.primitive(PrimitiveType::Bool);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: element,
            typed: true,
        });
        let array = fixture
            .types
            .intern(Type::FixedArray { element, length: 3 });
        let view = fixture.types.intern(Type::ArrayView { element });
        let fields = [17, 29, 53]
            .into_iter()
            .map(|n| (None, fixture.integer(n)))
            .collect();
        let contents = fixture
            .constants
            .intern(ConstantValue::Aggregate { ty: array, fields });
        let mut builder = FunctionBuilder::new(
            SignatureId(1),
            signature(Vec::new(), vec![view, pointer, pointer]),
        );
        builder.set_runtime(false);
        let entry = builder.create_block();
        let backing = builder.add_stack_place(array, 8);
        builder.append_alloc_stack(entry, backing, None).unwrap();
        let contents = builder
            .append_constant(entry, array, contents, None)
            .unwrap();
        builder
            .append_store(entry, backing, contents, None)
            .unwrap();
        let data = builder
            .append_array_data(entry, pointer, backing, None)
            .unwrap();
        let mut parents = Vec::new();
        for length in [then_length, else_length] {
            let length = fixture.integer(length);
            let length = builder
                .append_constant(entry, element, length, None)
                .unwrap();
            let parent = builder
                .append_array_view_from_data(entry, view, data, length, None)
                .unwrap();
            let place = builder.add_stack_place(view, 8);
            builder.append_alloc_stack(entry, place, None).unwrap();
            builder.append_store(entry, place, parent, None).unwrap();
            parents.push(
                builder
                    .append_array_data(entry, pointer, place, None)
                    .unwrap(),
            );
        }
        let condition = fixture.constants.intern(ConstantValue::Bool(choose_then));
        let condition = builder
            .append_constant(entry, boolean, condition, None)
            .unwrap();
        let selected = builder
            .append_select(entry, pointer, condition, parents[0], parents[1], None)
            .unwrap();
        let length = fixture.integer(2);
        let length = builder
            .append_constant(entry, element, length, None)
            .unwrap();
        let selected = builder
            .append_array_view_from_data(entry, view, selected, length, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![selected, parents[0], parents[1]],
                },
                None,
            )
            .unwrap();
        let mut bodies = Bodies::default();
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let inputs = bodies.execution_inputs(&fixture.image());
        let mut machine = Machine::new().unwrap();
        let super::super::Outcome::Returned(raw) = machine
            .run(
                inputs,
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("selected view returns");
        };
        let raw = Arc::new(raw);
        assert_eq!(
            raw.bytes(1).unwrap(),
            raw.bytes(2).unwrap(),
            "parents have identical pointer bits"
        );
        let pointer_key = |slot| {
            raw.projection(slot)
                .unwrap()
                .capture_storage()
                .unwrap()
                .try_storage_key(|reference| match reference {
                    super::super::ReferenceInterpretation::Storage(reference) => {
                        Ok::<_, ()>(reference.value_key())
                    },
                    _ => Err(()),
                })
                .unwrap()
        };
        assert_ne!(
            pointer_key(1),
            pointer_key(2),
            "normalization retains different parent intervals"
        );
        let projection = raw.projection(0).unwrap();
        assert_eq!(projection.array_view_count().unwrap(), 2);
        drop(raw);
        drop(machine);
        let selected = projection.array_view();
        if admitted {
            let selected = selected.unwrap().expect("typed selected view");
            assert_eq!(selected.len(), 2);
            let first = selected.element(0).unwrap().unwrap();
            let second = selected.element(1).unwrap().unwrap();
            assert_eq!(
                i64::from_le_bytes(first.bytes().unwrap().try_into().unwrap()),
                17
            );
            assert_eq!(
                i64::from_le_bytes(second.bytes().unwrap().try_into().unwrap()),
                29
            );
            let replacement =
                jai_memory::Representation::initialized(&83_i64.to_le_bytes()).unwrap();
            let capture = projection.capture_storage().unwrap();
            let [reference] = capture.snapshot().references() else {
                panic!("one view data pointer");
            };
            let super::super::ReferenceInterpretation::Storage(reference) =
                &reference.interpretation
            else {
                panic!("view data retains storage authority");
            };
            first
                .memory()
                .with_owner(|owner| owner.write_reference(reference, &replacement))
                .unwrap();
            assert_eq!(
                i64::from_le_bytes(first.bytes().unwrap().try_into().unwrap()),
                17,
                "a loaded value is not a live alias"
            );
            assert_eq!(
                i64::from_le_bytes(
                    selected
                        .element(0)
                        .unwrap()
                        .unwrap()
                        .bytes()
                        .unwrap()
                        .try_into()
                        .unwrap()
                ),
                83,
                "a later read observes the current slot value"
            );
            let snapshot = super::super::MachineValue::from_projection(first);
            let backing = super::super::MachineValue::from_projection(projection.clone());
            let image = super::super::memory::capture_data_image(
                &[
                    super::super::memory::RetainedImageRoot {
                        symbol: "snapshot",
                        ty: element,
                        alignment: 8,
                        value: super::super::memory::RetainedImageValue::Machine(&snapshot),
                    },
                    super::super::memory::RetainedImageRoot {
                        symbol: "view",
                        ty: view,
                        alignment: 8,
                        value: super::super::memory::RetainedImageValue::Machine(&backing),
                    },
                ],
                &[],
                None,
                Default::default(),
                super::super::memory::MetadataProjection::SameUniverse,
            )
            .unwrap()
            .into_image();
            let scalar = image
                .roots
                .iter()
                .find(|root| root.symbol == "snapshot")
                .unwrap()
                .offset as usize;
            assert_eq!(
                i64::from_le_bytes(image.bytes[scalar..scalar + 8].try_into().unwrap()),
                17
            );
            let view_offset = image
                .roots
                .iter()
                .find(|root| root.symbol == "view")
                .unwrap()
                .offset;
            let data = image
                .relocations
                .iter()
                .find(|relocation| relocation.offset == view_offset + 8)
                .unwrap();
            let jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) = &data.target
            else {
                panic!("the view points into its original backing allocation");
            };
            let allocation = image
                .allocations
                .iter()
                .find(|allocation| &allocation.symbol == symbol)
                .unwrap();
            let offset =
                usize::try_from(i128::from(allocation.offset) + i128::from(data.addend)).unwrap();
            assert_eq!(
                i64::from_le_bytes(image.bytes[offset..offset + 8].try_into().unwrap()),
                83,
                "export must preserve the loaded snapshot independently of its mutable backing"
            );
            assert!(selected.element(2).unwrap().is_none());
        } else {
            let Err(error) = projection.snapshot_view(&mut jai_semantic_model::LayoutStore::new())
            else {
                panic!("a snapshot must not widen the selected parent")
            };
            assert!(
                error.to_string().contains("exceed its originating parent"),
                "{error}"
            );
            assert!(
                selected.is_err(),
                "the same bits selected from the short parent must refuse"
            );
        }
    }
}

#[test]
fn stored_code_element_reads_retain_the_original_graph_revisions() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::Code);
    let array = fixture
        .types
        .intern(Type::FixedArray { element, length: 2 });
    let view = fixture.types.intern(Type::ArrayView { element });
    let mut store = jai_codetree::CodeTreeStore::new();
    let mut fields = Vec::new();
    let mut expected = Vec::new();
    for source in [b"17".as_slice(), b"29".as_slice()] {
        let pin = store
            .publish(crate::code_fixtures::expression(
                jai_base::UnitId(905),
                jai_base::FileId(905),
                source,
            ))
            .unwrap();
        let code = crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        };
        expected.push((crate::CodeValue::Code(code), pin));
        fields.push((
            None,
            fixture.constants.intern(ConstantValue::Code {
                owner: code.owner,
                handle: code.handle,
            }),
        ));
    }
    let store = Rc::new(RefCell::new(store));
    let cells = crate::CodeCells {
        destination: Some(Rc::clone(&store)),
        stores: Rc::new(BTreeMap::from([(
            store.borrow().owner().into(),
            Rc::clone(&store),
        )])),
    };
    let expected = expected
        .into_iter()
        .map(|(code, _pin)| cells.pin(code).unwrap().value_key())
        .collect::<Vec<_>>();
    let contents = fixture
        .constants
        .intern(ConstantValue::Aggregate { ty: array, fields });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![view]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let backing = builder.add_stack_place(array, 8);
    builder.append_alloc_stack(entry, backing, None).unwrap();
    let contents = builder
        .append_constant(entry, array, contents, None)
        .unwrap();
    builder
        .append_store(entry, backing, contents, None)
        .unwrap();
    let view = builder
        .append_array_view_from_place(entry, view, backing, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![view] }, None)
        .unwrap();
    let mut bodies = Bodies {
        code_cells: Some(cells),
        ..Default::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Returned(raw) = machine
        .run(
            inputs,
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("Code backing returns");
    };
    let raw = Arc::new(raw);
    let view = raw
        .projection(0)
        .unwrap()
        .array_view()
        .unwrap()
        .expect("typed Code view");
    drop(raw);
    drop(machine);
    drop(bodies);
    drop(store);
    for (index, expected) in expected.iter().enumerate() {
        let element = view.element(index as u64).unwrap().unwrap();
        let capture = element.capture_storage().unwrap();
        let [reference] = capture.snapshot().references() else {
            panic!("one stored Code reference");
        };
        let super::super::ReferenceInterpretation::Code(code) = &reference.interpretation else {
            panic!("the element retains Code interpretation");
        };
        assert_eq!(&code.captured().value_key(), expected);
        assert_eq!(code.captured().graph().revision_identity(), expected.graph);
    }
}

#[test]
fn initializer_root_view_retains_its_allocation_until_the_last_raw_return_owner() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let array = fixture
        .types
        .intern(Type::FixedArray { element, length: 3 });
    let view = fixture.types.intern(Type::ArrayView { element });
    let fields = [17, 29, 53]
        .into_iter()
        .map(|value| (None, fixture.integer(value)))
        .collect();
    let contents = fixture
        .constants
        .intern(ConstantValue::Aggregate { ty: array, fields });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![view]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let backing = builder.add_stack_place(array, 8);
    builder.append_alloc_stack(entry, backing, None).unwrap();
    let contents = builder
        .append_constant(entry, array, contents, None)
        .unwrap();
    builder
        .append_store(entry, backing, contents, None)
        .unwrap();
    let value = builder
        .append_array_view_from_place(entry, view, backing, None)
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
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Returned(returned) = machine
        .run(
            Rc::clone(&inputs),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the view-producing initializer must return");
    };
    let returned = Arc::new(returned);
    let value = super::super::MachineValue::new(Arc::clone(&returned), 0).unwrap();
    let access = value.projection().memory().clone();
    let representation = value.representation();
    let reference = representation
        .reference_ranges()
        .unwrap()
        .into_iter()
        .find_map(|range| match representation.reference(range).unwrap() {
            jai_memory::ReferenceObservation::Complete(
                super::super::ReferenceInterpretation::Storage(reference),
            ) => Some(reference.clone()),
            _ => None,
        })
        .expect("the returned descriptor has original allocation authority");
    drop(value);
    drop(machine);
    drop(inputs);
    let expected = [17_i64, 29, 53]
        .into_iter()
        .flat_map(i64::to_le_bytes)
        .collect::<Vec<_>>();
    let contents = access
        .with_owner(|domain| domain.read_reference(&reference, 24))
        .expect("the raw return owns the initializer allocation after execution ends");
    assert_eq!(contents.initialized_bytes(0..24).unwrap(), expected);
    drop(returned);
    assert!(
        access
            .with_owner(|domain| domain.read_reference(&reference, 24))
            .is_err(),
        "the final raw-return owner retires the initializer allocation",
    );
}
