//! Definite initialization of stack places across branches, loops, elements and pointer aliases.

use super::*;

#[test]
fn acyclic_initialization_reports_in_block_order_not_traversal_order() {
    let mut sig = signature();
    sig.parameters.clear();
    sig.returns.clear();
    let mut builder = FunctionBuilder::new(SignatureId(8132), sig);
    let entry = builder.create_block();
    let last = builder.create_block();
    let middle = builder.create_block();
    let first_place = builder.add_stack_place(TypeId(1), 1);
    let second_place = builder.add_stack_place(TypeId(1), 1);
    builder
        .append_alloc_stack(entry, first_place, None)
        .unwrap();
    builder
        .append_alloc_stack(entry, second_place, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: middle,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder.append_load(middle, first_place, None).unwrap();
    builder
        .set_terminator(
            middle,
            Terminator::Branch {
                target: last,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder.append_load(last, second_place, None).unwrap();
    builder
        .set_terminator(last, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let errors = builder
        .finish()
        .unwrap()
        .verify_initialization()
        .unwrap_err();
    assert!(matches!(errors.as_slice(), [first, second]
        if matches!(first.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == second_place)
            && matches!(second.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == first_place)));
}

fn fixed_array_load(
    length: u64,
    indices: &[u64],
    dynamic: bool,
    whole: bool,
) -> (Function, ConstantInterner, TypeInterner) {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let array = types.intern(Type::FixedArray { element, length });
    let index = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let mut parameters = Vec::new();
    if whole {
        parameters.push(array);
    }
    if dynamic {
        parameters.push(index);
    }
    let mut builder = FunctionBuilder::new(SignatureId(8131), ExecutableSignature {
        parameters,
        returns: vec![array],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let whole_value = whole.then(|| {
        builder
            .add_block_parameter(entry, array, ValueClass::Runtime)
            .unwrap()
    });
    let dynamic_value = dynamic.then(|| {
        builder
            .add_block_parameter(entry, index, ValueClass::Runtime)
            .unwrap()
    });
    let place = builder.add_stack_place(array, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    if let Some(value) = whole_value {
        builder.append_store(entry, place, value, None).unwrap();
    }
    for value in indices {
        let constant = constants.intern(ConstantValue::Integer((*value).into()));
        let value = builder
            .append_constant(entry, index, constant, None)
            .unwrap();
        let child = builder
            .append_project_index_at(entry, place, value, element, 4, true, None)
            .unwrap();
        let seven = builder
            .append_constant(entry, element, seven, None)
            .unwrap();
        builder.append_store(entry, child, seven, None).unwrap();
    }
    if let Some(value) = dynamic_value {
        let child = builder
            .append_project_index_at(entry, place, value, element, 4, true, None)
            .unwrap();
        let seven = builder
            .append_constant(entry, element, seven, None)
            .unwrap();
        builder.append_store(entry, child, seven, None).unwrap();
    }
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
    (builder.finish().unwrap(), constants, types)
}

#[test]
fn certification_rejects_uninitialized_stack_reads() {
    let mut types = TypeInterner::new();
    let value_type = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let signature = ExecutableSignature {
        parameters: vec![value_type],
        returns: vec![value_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let mut builder = FunctionBuilder::new(SignatureId(8128), signature.clone());
    let entry = builder.create_block();
    builder
        .add_block_parameter(entry, value_type, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(value_type, 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let loaded = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let uninitialized = builder.finish().unwrap();
    let errors = environment
        .validate_function_for_capabilities(
            &uninitialized,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .unwrap_err();
    assert!(errors.iter().any(|error| matches!(error.kind, VerifyErrorKind::UninitializedPlace { place: actual, .. } if actual == place)));

    let mut builder = FunctionBuilder::new(SignatureId(8129), signature);
    let entry = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, value_type, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(value_type, 1);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, argument, None).unwrap();
    let loaded = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let initialized = builder.finish().unwrap();
    assert!(
        environment
            .validate_function_for_capabilities(
                &initialized,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .is_ok()
    );
    let mut wrong_space = initialized.clone();
    wrong_space.places[place.0 as usize].address_space = AddressSpace::Global;
    let errors = wrong_space.verify().unwrap_err();
    assert!(errors.iter().any(|error| matches!(error.kind, VerifyErrorKind::PlaceAddressSpaceMismatch { place: actual, .. } if actual == place)));
}

#[test]
fn certification_accepts_explicitly_uninitialized_stack_reads() {
    let mut types = TypeInterner::new();
    let value_type = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![value_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let mut builder = FunctionBuilder::new(SignatureId(8150), signature);
    let entry = builder.create_block();
    let place = builder.add_stack_place(value_type, 1);
    builder
        .mark_explicitly_uninitialized(place)
        .expect("the source `---` place exists");
    builder.append_alloc_stack(entry, place, None).unwrap();
    let loaded = builder.append_load(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();

    environment
        .validate_function_for_capabilities(
            &function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .expect("source-declared `---` storage permits reads of its unspecified contents");
}

#[test]
fn certification_rejects_a_read_initialized_on_only_one_branch() {
    let value_type = TypeId(11);
    let bool_type = TypeId(2);
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![value_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut constants = ConstantInterner::new();
    let condition = constants.intern(ConstantValue::Bool(true));
    let value = constants.intern(ConstantValue::Integer(1.into()));
    let mut builder = FunctionBuilder::new(SignatureId(8130), signature);
    let entry = builder.create_block();
    let then_block = builder.create_block();
    let else_block = builder.create_block();
    let merge = builder.create_block();
    let condition = builder
        .append_constant(entry, bool_type, condition, None)
        .unwrap();
    let place = builder.add_stack_place(value_type, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::ConditionalBranch {
                condition,
                then_target: then_block,
                then_arguments: Vec::new(),
                else_target: else_block,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let value = builder
        .append_constant(then_block, value_type, value, None)
        .unwrap();
    builder
        .append_store(then_block, place, value, None)
        .unwrap();
    builder
        .set_terminator(
            then_block,
            Terminator::Branch {
                target: merge,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            else_block,
            Terminator::Branch {
                target: merge,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let result = builder.append_load(merge, place, None).unwrap();
    builder
        .set_terminator(
            merge,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let types = TypeInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let errors = environment
        .validate_function_for_capabilities(
            &function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .unwrap_err();
    assert!(errors.iter().any(|error| matches!(error.kind, VerifyErrorKind::UninitializedPlace { place: actual, .. } if actual == place)));
}

#[test]
fn certification_rejects_a_read_after_an_uninitialized_loop_path() {
    let value_type = TypeId(11);
    let bool_type = TypeId(2);
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![value_type],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut constants = ConstantInterner::new();
    let condition_constant = constants.intern(ConstantValue::Bool(true));
    let value = constants.intern(ConstantValue::Integer(1.into()));
    let mut builder = FunctionBuilder::new(SignatureId(8140), signature);
    let entry = builder.create_block();
    let write = builder.create_block();
    let skip = builder.create_block();
    let loop_block = builder.create_block();
    let exit = builder.create_block();
    let condition = builder
        .append_constant(entry, bool_type, condition_constant, None)
        .unwrap();
    let place = builder.add_stack_place(value_type, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::ConditionalBranch {
                condition,
                then_target: write,
                then_arguments: Vec::new(),
                else_target: skip,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let value = builder
        .append_constant(write, value_type, value, None)
        .unwrap();
    builder.append_store(write, place, value, None).unwrap();
    builder
        .set_terminator(
            write,
            Terminator::Branch {
                target: loop_block,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            skip,
            Terminator::Branch {
                target: loop_block,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let condition = builder
        .append_constant(loop_block, bool_type, condition_constant, None)
        .unwrap();
    builder
        .set_terminator(
            loop_block,
            Terminator::ConditionalBranch {
                condition,
                then_target: loop_block,
                then_arguments: Vec::new(),
                else_target: exit,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let result = builder.append_load(exit, place, None).unwrap();
    builder
        .set_terminator(
            exit,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let types = TypeInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    let errors = environment
        .validate_function_for_capabilities(
            &function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .unwrap_err();
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::UninitializedPlace {
            place: actual,
            ..
        } if actual == place
    )));
}

#[test]
fn fixed_array_whole_load_requires_each_constant_element() {
    let errors = |function: &Function, constants: &ConstantInterner, types: &TypeInterner| {
        let aggregates = AggregateStore::new();
        TypedConstantEnvironment::new(
            constants,
            types,
            &aggregates,
            &TargetSpec::linux_x86_64(),
            None,
        )
        .validate_function_for_capabilities(
            function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .err()
        .unwrap_or_default()
    };
    let assert_root_uninitialized = |function: &Function, errors: &[VerifyError]| {
        let root = function
            .instructions
            .iter()
            .find_map(|instruction| match instruction.kind {
                InstructionKind::Load { place } => Some(place),
                _ => None,
            })
            .unwrap();
        assert!(errors.iter().any(|error| matches!(error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == root)), "errors: {errors:?}");
    };

    let (partial, constants, types) = fixed_array_load(4, &[0], false, false);
    let partial_errors = errors(&partial, &constants, &types);
    assert_root_uninitialized(&partial, &partial_errors);
    assert!(
        partial
            .verify_initialization_with_types(&types, &constants)
            .is_err()
    );
    // Restoring the former direct-child fallback accepts this partial root.
    assert!(partial.verify_initialization().is_err());

    for (length, indices, dynamic) in [
        (4, &[][..], false),
        (4, &[0, 0, 1, 2][..], false),
        (1, &[][..], true),
        (1 << 30, &[0][..], false),
    ] {
        let (function, constants, types) = fixed_array_load(length, indices, dynamic, false);
        assert_root_uninitialized(&function, &errors(&function, &constants, &types));
    }

    let (complete, constants, types) = fixed_array_load(4, &[3, 1, 0, 2], false, false);
    assert!(errors(&complete, &constants, &types).is_empty());
    assert!(
        complete
            .verify_initialization_with_types(&types, &constants)
            .is_ok()
    );
    let (empty, constants, types) = fixed_array_load(0, &[], false, false);
    assert!(errors(&empty, &constants, &types).is_empty());
    let (whole, constants, types) = fixed_array_load(4, &[0], false, true);
    assert!(errors(&whole, &constants, &types).is_empty());
    assert!(whole.verify_initialization().is_ok());
}

#[test]
fn stack_reallocation_invalidates_completion_only_for_its_own_array() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let array = types.intern(Type::FixedArray { element, length: 1 });
    let index = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let mut sig = signature();
    sig.parameters.clear();
    sig.returns.clear();
    let mut builder = FunctionBuilder::new(SignatureId(8133), sig);
    let entry = builder.create_block();
    let i = builder.append_constant(entry, index, zero, None).unwrap();
    let value = builder.append_constant(entry, element, zero, None).unwrap();
    let a = builder.add_stack_place(array, 4);
    let b = builder.add_stack_place(array, 4);
    for root in [a, b] {
        builder.append_alloc_stack(entry, root, None).unwrap();
        let child = builder
            .append_project_index_at(entry, root, i, element, 4, true, None)
            .unwrap();
        builder.append_store(entry, child, value, None).unwrap();
        builder.append_load(entry, root, None).unwrap();
    }
    builder.append_alloc_stack(entry, a, None).unwrap();
    builder.append_load(entry, b, None).unwrap();
    let read = builder.append_load(entry, a, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = function
        .verify_initialization_with_types(&types, &constants)
        .unwrap_err();
    assert!(
        matches!(errors.as_slice(), [error] if matches!(error.kind,
            VerifyErrorKind::UninitializedPlace { place, instruction }
            if place == a && function.instructions[instruction.0 as usize].results.as_slice() == [read]
        )),
        "{errors:?}"
    );
}

#[test]
fn addressed_dynamic_element_requires_writes_to_its_own_array() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let array = types.intern(Type::FixedArray { element, length: 2 });
    let pointer = types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let one = constants.intern(ConstantValue::Integer(1.into()));

    for complete in [true, false] {
        let mut builder = FunctionBuilder::new(SignatureId(8135), ExecutableSignature {
            parameters: vec![element, pointer],
            returns: vec![element],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = builder.create_block();
        let index = builder
            .add_block_parameter(block, element, ValueClass::Runtime)
            .unwrap();
        let opaque = builder
            .add_block_parameter(block, pointer, ValueClass::Runtime)
            .unwrap();
        let root = builder.add_stack_place(array, 4);
        let other = builder.add_stack_place(array, 4);
        for place in [root, other] {
            builder.append_alloc_stack(block, place, None).unwrap();
        }
        for (base, slot) in [(root, zero), (if complete { root } else { other }, one)] {
            let slot = builder.append_constant(block, element, slot, None).unwrap();
            let dest = builder
                .append_project_index_at(block, base, slot, element, 4, true, None)
                .unwrap();
            builder.append_store(block, dest, slot, None).unwrap();
        }
        // An unknown write is not evidence that the missing slot was initialized.
        let unknown = builder
            .append_project_dereference(block, opaque, element, 4, None)
            .unwrap();
        builder.append_store(block, unknown, index, None).unwrap();
        let selected = builder
            .append_project_index_at(block, root, index, element, 4, true, None)
            .unwrap();
        let address = builder
            .append_address_of(block, pointer, selected, None)
            .unwrap();
        let read = builder
            .append_project_dereference(block, address, element, 4, None)
            .unwrap();
        let value = builder.append_load(block, read, None).unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let checked = function.verify_initialization_with_types(&types, &constants);
        if complete {
            checked.expect("both elements of the addressed array were written");
        } else {
            let errors = checked.expect_err("slot 1 belongs to a different array");
            assert!(
                matches!(errors.as_slice(), [error] if matches!(error.kind,
                VerifyErrorKind::UninitializedPlace { place, .. } if place == read)),
                "{errors:?}"
            );
        }
    }
}

#[test]
fn a_pointer_field_load_keeps_its_target_across_reassignment() {
    let (holder, pointer, element) = (TypeId(1), TypeId(2), TypeId(3));
    let mut sig = signature();
    sig.returns.clear();
    let mut builder = FunctionBuilder::new(SignatureId(8136), sig);
    let entry = builder.create_block();
    let next = builder.create_block();
    let incoming = builder
        .add_block_parameter(entry, holder, ValueClass::Runtime)
        .unwrap();
    let local = builder.add_stack_place(holder, 8);
    let uninitialized = builder.add_stack_place(element, 4);
    for place in [local, uninitialized] {
        builder.append_alloc_stack(entry, place, None).unwrap();
    }
    builder.append_store(entry, local, incoming, None).unwrap();
    let field = builder
        .append_project_member(entry, local, MemberProjection::new("p", pointer, 0), None)
        .unwrap();
    let before = builder.append_load(entry, field, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, uninitialized, None)
        .unwrap();
    builder.append_store(entry, field, address, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: next,
                arguments: vec![],
            },
            None,
        )
        .unwrap();

    // Both dereferences execute after the store, but only the second pointer
    // load observes it. A later aggregate copy must not hide that bad read.
    let after = builder.append_load(next, field, None).unwrap();
    builder.append_store(next, local, incoming, None).unwrap();
    let mut read = |value| {
        let place = builder
            .append_project_dereference(next, value, element, 4, None)
            .unwrap();
        builder.append_load(next, place, None).unwrap();
        place
    };
    read(before);
    let bad = read(after);
    builder
        .set_terminator(next, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let errors = builder
        .finish()
        .unwrap()
        .verify_initialization()
        .unwrap_err();
    assert!(
        matches!(errors.as_slice(), [error] if matches!(error.kind,
        VerifyErrorKind::UninitializedPlace { place, .. } if place == bad)),
        "{errors:?}"
    );
}

#[test]
fn linked_pointer_writes_keep_each_load_snapshot() {
    let (weight, link, pointer) = (TypeId(1), TypeId(2), TypeId(3));
    let mut sig = signature();
    sig.returns.clear();
    let mut builder = FunctionBuilder::new(SignatureId(8137), sig);
    let entry = builder.create_block();
    let end = builder.create_block();
    let value = builder
        .add_block_parameter(entry, weight, ValueClass::Runtime)
        .unwrap();
    let head = builder.add_stack_place(link, 8);
    builder.append_alloc_stack(entry, head, None).unwrap();
    let first = builder
        .append_address_of(entry, pointer, head, None)
        .unwrap();
    let mut cursor = first;
    // Both stores in each link depend on the previous load. Searching all
    // stores recursively, or recomputing that load per store, explodes here.
    for _ in 0..24 {
        let next = builder.add_stack_place(link, 8);
        builder.append_alloc_stack(entry, next, None).unwrap();
        let address = builder
            .append_address_of(entry, pointer, next, None)
            .unwrap();
        let node = builder
            .append_project_dereference(entry, cursor, link, 8, None)
            .unwrap();
        let field = builder
            .append_project_member(entry, node, MemberProjection::new("next", pointer, 0), None)
            .unwrap();
        let data = builder
            .append_project_member(
                entry,
                node,
                MemberProjection::new("weight", weight, 8),
                None,
            )
            .unwrap();
        builder.append_store(entry, field, address, None).unwrap();
        builder.append_store(entry, data, value, None).unwrap();
        cursor = builder.append_load(entry, field, None).unwrap();
        // Redirect the link, but continue through the pointer already loaded.
        builder.append_store(entry, field, first, None).unwrap();
    }
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: end,
                arguments: vec![],
            },
            None,
        )
        .unwrap();
    let mut read = |address| {
        let node = builder
            .append_project_dereference(end, address, link, 8, None)
            .unwrap();
        let data = builder
            .append_project_member(end, node, MemberProjection::new("weight", weight, 8), None)
            .unwrap();
        builder.append_load(end, data, None).unwrap();
        data
    };
    read(first);
    let bad = read(cursor);
    builder
        .set_terminator(end, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let errors = builder
        .finish()
        .unwrap()
        .verify_initialization()
        .unwrap_err();
    assert!(
        matches!(errors.as_slice(), [error] if matches!(error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == bad)),
        "{errors:?}"
    );
}

#[test]
fn a_pointer_write_requires_a_proven_target_on_entry_and_the_back_edge() {
    enum Case {
        Same,
        Redirect,
        Incoming,
        IndirectClobber,
        ProjectedClobber,
        RetypedClobber,
    }
    let (element, pointer, boolean) = (TypeId(1), TypeId(2), TypeId(3));
    let mut constants = ConstantInterner::new();
    let no = constants.intern(ConstantValue::Bool(false));
    for case in [
        Case::Same,
        Case::Redirect,
        Case::Incoming,
        Case::IndirectClobber,
        Case::ProjectedClobber,
        Case::RetypedClobber,
    ] {
        let mut sig = signature();
        sig.parameters.push(boolean);
        let mut builder = FunctionBuilder::new(SignatureId(8138), sig);
        let entry = builder.create_block();
        let body = builder.create_block();
        let exit = builder.create_block();
        let value = builder
            .add_block_parameter(entry, element, ValueClass::Runtime)
            .unwrap();
        let first = builder
            .add_block_parameter(entry, boolean, ValueClass::Runtime)
            .unwrap();
        let repeat = builder
            .add_block_parameter(body, boolean, ValueClass::Runtime)
            .unwrap();
        let left = builder.add_stack_place(element, 8);
        let right = builder.add_stack_place(element, 8);
        let cell = builder.add_stack_place(pointer, 8);
        for place in [left, right] {
            builder.append_alloc_stack(entry, place, None).unwrap();
        }
        let initial = builder
            .append_address_of(entry, pointer, left, None)
            .unwrap();
        // With no local allocation the cell is incoming ABI storage. The
        // loop's store alone cannot give its initial contents a known target.
        if !matches!(case, Case::Incoming) {
            builder.append_alloc_stack(entry, cell, None).unwrap();
            builder.append_store(entry, cell, initial, None).unwrap();
        }
        let cell_pointer = TypeId(4);
        let alias = builder
            .append_address_of(entry, cell_pointer, cell, None)
            .unwrap();
        let carried = builder
            .add_block_parameter(body, cell_pointer, ValueClass::Runtime)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Branch {
                    target: body,
                    arguments: vec![first, alias],
                },
                None,
            )
            .unwrap();

        if matches!(
            case,
            Case::IndirectClobber | Case::ProjectedClobber | Case::RetypedClobber
        ) {
            // A block parameter is opaque to the location resolver. Skipping
            // this store would incorrectly prove a write to `left` below.
            let dest = if matches!(case, Case::IndirectClobber) {
                builder
                    .append_project_dereference(body, carried, pointer, 8, None)
                    .unwrap()
            } else {
                // A wrapper view can overwrite the entire cell at offset zero,
                // whether the base is opaque or a cast of the known address.
                let base = if matches!(case, Case::ProjectedClobber) {
                    carried
                } else {
                    alias
                };
                let view = builder
                    .append_cast(body, TypeId(5), base, CastKind::Pointer, None)
                    .unwrap();
                let wrapper = builder
                    .append_project_dereference(body, view, TypeId(6), 8, None)
                    .unwrap();
                builder
                    .append_project_member(
                        body,
                        wrapper,
                        MemberProjection::new("inner", pointer, 0),
                        None,
                    )
                    .unwrap()
            };
            let other = builder
                .append_address_of(body, pointer, right, None)
                .unwrap();
            builder.append_store(body, dest, other, None).unwrap();
        }
        let snapshot = builder.append_load(body, cell, None).unwrap();
        let next = builder
            .append_address_of(
                body,
                pointer,
                if matches!(case, Case::Redirect) {
                    right
                } else {
                    left
                },
                None,
            )
            .unwrap();
        builder.append_store(body, cell, next, None).unwrap();
        let last = builder.append_constant(body, boolean, no, None).unwrap();
        builder
            .set_terminator(
                body,
                Terminator::ConditionalBranch {
                    condition: repeat,
                    then_target: body,
                    then_arguments: vec![last, carried],
                    else_target: exit,
                    else_arguments: vec![],
                },
                None,
            )
            .unwrap();

        let target = builder
            .append_project_dereference(exit, snapshot, element, 8, None)
            .unwrap();
        builder.append_store(exit, target, value, None).unwrap();
        let result = builder.append_load(exit, left, None).unwrap();
        builder
            .set_terminator(
                exit,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let errors = builder
            .finish()
            .unwrap()
            .verify_initialization()
            .err()
            .unwrap_or_default();
        if matches!(case, Case::Same) {
            assert!(errors.is_empty(), "{errors:?}");
        } else {
            assert!(
                matches!(errors.as_slice(), [error] if matches!(error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == left)),
                "{errors:?}"
            );
        }
    }
}

fn pointer_alias_initialization_case(
    write_through_pointer: bool,
    store_pointer: bool,
    indirect_pointer_store: bool,
) -> (Function, ConstantInterner, TypeInterner, PlaceId) {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let array = types.intern(Type::FixedArray { element, length: 1 });
    let index = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let mut builder = FunctionBuilder::new(
        SignatureId(if write_through_pointer { 8133 } else { 8134 }),
        ExecutableSignature {
            parameters: Vec::new(),
            returns: vec![element],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        },
    );
    let entry = builder.create_block();
    let root = builder.add_stack_place(array, 4);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let zero_value = builder.append_constant(entry, index, zero, None).unwrap();
    let element_place = builder
        .append_project_index_at(entry, root, zero_value, element, 4, true, None)
        .unwrap();
    let address = builder
        .append_address_of(entry, pointer, element_place, None)
        .unwrap();
    let address = if store_pointer {
        let cell = builder.add_stack_place(pointer, 8);
        builder.append_alloc_stack(entry, cell, None).unwrap();
        let destination = if indirect_pointer_store {
            let cell_pointer = types.intern(Type::Pointer {
                pointee: pointer,
                typed: true,
            });
            let cell_address = builder
                .append_address_of(entry, cell_pointer, cell, None)
                .unwrap();
            builder
                .append_project_dereference(entry, cell_address, pointer, 8, None)
                .unwrap()
        } else {
            cell
        };
        builder
            .append_store(entry, destination, address, None)
            .unwrap();
        builder.append_load(entry, cell, None).unwrap()
    } else {
        address
    };
    let dereferenced = builder
        .append_project_dereference(entry, address, element, 4, None)
        .unwrap();
    if write_through_pointer {
        let seven_value = builder
            .append_constant(entry, element, seven, None)
            .unwrap();
        builder
            .append_store(entry, dereferenced, seven_value, None)
            .unwrap();
    }
    let result = builder.append_load(entry, element_place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    (builder.finish().unwrap(), constants, types, element_place)
}

#[test]
fn certification_accepts_a_write_through_an_addressed_pointer() {
    let (function, constants, types, _) = pointer_alias_initialization_case(true, false, false);
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None)
        .validate_function_for_capabilities(
            &function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .expect("a pointer store initializes its addressed place");
}

#[test]
fn certification_rejects_a_pointer_alias_read_without_a_write() {
    let (function, constants, types, element_place) =
        pointer_alias_initialization_case(false, false, false);
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let errors = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None)
        .validate_function_for_capabilities(
            &function,
            JirCapabilitySet::llvm().with(JirCapability::RawBytes),
        )
        .expect_err("an addressed place without a write remains uninitialized");
    assert!(errors.iter().any(|error| matches!(
        error.kind,
        VerifyErrorKind::UninitializedPlace {
            place,
            ..
        } if place == element_place
    )));
}

#[test]
fn certification_tracks_stored_pointer_targets_in_unaddressed_cells() {
    for write in [false, true] {
        let (function, constants, types, element_place) =
            pointer_alias_initialization_case(write, true, false);
        let aggregates = AggregateStore::new();
        let target = TargetSpec::linux_x86_64();
        let errors = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None)
            .validate_function_for_capabilities(
                &function,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .err()
            .unwrap_or_default();
        if write {
            assert!(
                errors.is_empty(),
                "a stored pointer must retain its target: {errors:?}"
            );
        } else {
            assert!(errors.iter().any(|error| matches!(
                error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == element_place
            )), "storing an address does not initialize its pointee: {errors:?}");
        }
    }
}

#[test]
fn a_pointer_snapshot_cannot_see_through_a_possible_write_to_its_cell() {
    enum Writer {
        UnrelatedCall,
        Call,
        CompareExchange,
        ArrayData,
    }
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let indirect = types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let array = types.intern(Type::FixedArray {
        element: pointer,
        length: 1,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    for writer in [
        Writer::UnrelatedCall,
        Writer::Call,
        Writer::CompareExchange,
        Writer::ArrayData,
    ] {
        let mut sig = signature();
        sig.parameters.clear();
        sig.returns.clear();
        let mut builder = FunctionBuilder::new(SignatureId(8140), sig.clone());
        let block = builder.create_block();
        let cells = builder.add_stack_place(array, 8);
        let left = builder.add_stack_place(element, 8);
        let right = builder.add_stack_place(element, 8);
        for place in [cells, left, right] {
            builder.append_alloc_stack(block, place, None).unwrap();
        }
        let value = builder.append_constant(block, element, zero, None).unwrap();
        let cell = builder
            .append_project_index_at(block, cells, value, pointer, 8, true, None)
            .unwrap();
        let initial = builder
            .append_address_of(block, pointer, left, None)
            .unwrap();
        let other = builder
            .append_address_of(block, pointer, right, None)
            .unwrap();
        builder.append_store(block, cell, initial, None).unwrap();
        match writer {
            Writer::Call | Writer::UnrelatedCall => {
                let mut arguments = Vec::new();
                if matches!(writer, Writer::Call) {
                    sig.parameters.push(indirect);
                    arguments.push(
                        builder
                            .append_address_of(block, indirect, cell, None)
                            .unwrap(),
                    );
                }
                builder.register_signature(SignatureId(8141), sig);
                builder
                    .append_call(
                        block,
                        Callee::Direct {
                            symbol: "advance".into(),
                            signature: SignatureId(8141),
                        },
                        arguments,
                        None,
                        jai_base::Inlining::Automatic,
                    )
                    .unwrap();
            },
            Writer::CompareExchange => {
                builder
                    .append_atomic_cmp_xchg(block, pointer, cell, initial, other)
                    .unwrap();
            },
            Writer::ArrayData => {
                let data = builder
                    .append_array_data(block, indirect, cells, None)
                    .unwrap();
                let dest = builder
                    .append_project_dereference(block, data, pointer, 8, None)
                    .unwrap();
                builder.append_store(block, dest, other, None).unwrap();
            },
        }
        let snapshot = builder.append_load(block, cell, None).unwrap();
        let target = builder
            .append_project_dereference(block, snapshot, element, 8, None)
            .unwrap();
        builder.append_store(block, target, value, None).unwrap();
        builder.append_load(block, left, None).unwrap();
        builder
            .set_terminator(block, Terminator::Return { values: vec![] }, None)
            .unwrap();
        let errors = builder
            .finish()
            .unwrap()
            .verify_initialization_with_types(&types, &constants)
            .err()
            .unwrap_or_default();
        if matches!(writer, Writer::UnrelatedCall) {
            assert!(errors.is_empty(), "{errors:?}");
        } else {
            assert!(
                matches!(errors.as_slice(), [error] if matches!(error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == left)),
                "{errors:?}"
            );
        }
    }
}

#[test]
fn certification_tracks_indirect_stores_into_addressed_pointer_cells() {
    for write in [false, true] {
        let (function, constants, types, element_place) =
            pointer_alias_initialization_case(write, true, true);
        let aggregates = AggregateStore::new();
        let target = TargetSpec::linux_x86_64();
        let errors = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None)
            .validate_function_for_capabilities(
                &function,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .err()
            .unwrap_or_default();
        if write {
            assert!(
                errors.is_empty(),
                "an indirect pointer-cell store must retain its target: {errors:?}"
            );
        } else {
            assert!(errors.iter().any(|error| matches!(
                error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == element_place
            )), "an indirect address store does not initialize its pointee: {errors:?}");
        }
    }
}

#[test]
fn a_dynamic_store_may_clobber_a_pointer_cell_without_proving_either_target() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let pointer = types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let array = types.intern(Type::FixedArray {
        element: pointer,
        length: 2,
    });
    let base = types.intern(Type::Pointer {
        pointee: array,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    for (indirect, dynamic) in [(false, true), (true, true), (true, false)] {
        let mut builder = FunctionBuilder::new(SignatureId(8139), ExecutableSignature {
            parameters: vec![element],
            returns: vec![],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = builder.create_block();
        let index = builder
            .add_block_parameter(block, element, ValueClass::Runtime)
            .unwrap();
        let cells = builder.add_stack_place(array, 8);
        let left = builder.add_stack_place(element, 8);
        let right = builder.add_stack_place(element, 8);
        for place in [cells, left, right] {
            builder.append_alloc_stack(block, place, None).unwrap();
        }
        let first = builder.append_constant(block, element, zero, None).unwrap();
        let cell = builder
            .append_project_index_at(block, cells, first, pointer, 8, true, None)
            .unwrap();
        let initial = builder
            .append_address_of(block, pointer, left, None)
            .unwrap();
        builder.append_store(block, cell, initial, None).unwrap();

        // The indirect form exercises the suffix filter before base resolution.
        let root = if indirect {
            let address = builder.append_address_of(block, base, cells, None).unwrap();
            builder
                .append_project_dereference(block, address, array, 8, None)
                .unwrap()
        } else {
            cells
        };
        let slot = if dynamic {
            index
        } else {
            builder.append_constant(block, element, one, None).unwrap()
        };
        let dest = builder
            .append_project_index_at(block, root, slot, pointer, 8, true, None)
            .unwrap();
        let other = builder
            .append_address_of(block, pointer, right, None)
            .unwrap();
        builder.append_store(block, dest, other, None).unwrap();
        let snapshot = builder.append_load(block, cell, None).unwrap();
        let target = builder
            .append_project_dereference(block, snapshot, element, 8, None)
            .unwrap();
        builder.append_store(block, target, index, None).unwrap();
        builder.append_load(block, left, None).unwrap();
        builder.append_load(block, right, None).unwrap();
        builder
            .set_terminator(block, Terminator::Return { values: vec![] }, None)
            .unwrap();
        let errors = builder
            .finish()
            .unwrap()
            .verify_initialization_with_types(&types, &constants)
            .unwrap_err();
        let mut expected = vec![right];
        if dynamic {
            expected.push(left);
        }
        assert_eq!(errors.len(), expected.len(), "{errors:?}");
        for target in expected {
            assert!(
                errors.iter().any(|error| matches!(
                    error.kind, VerifyErrorKind::UninitializedPlace { place, .. } if place == target
                )),
                "{errors:?}"
            );
        }
    }
}

#[test]
fn equal_constant_indices_alias_across_distinct_value_ids() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let array = types.intern(Type::FixedArray { element, length: 2 });
    let index = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let mut constants = ConstantInterner::new();
    let zero = constants.intern(ConstantValue::Integer(0.into()));
    let seven = constants.intern(ConstantValue::Integer(7.into()));
    let mut builder = FunctionBuilder::new(SignatureId(8132), ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![element],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(array, 4);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let stored_index = builder.append_constant(entry, index, zero, None).unwrap();
    let stored = builder
        .append_project_index_at(entry, place, stored_index, element, 4, true, None)
        .unwrap();
    let seven = builder
        .append_constant(entry, element, seven, None)
        .unwrap();
    builder.append_store(entry, stored, seven, None).unwrap();
    let loaded_index = builder.append_constant(entry, index, zero, None).unwrap();
    let loaded = builder
        .append_project_index_at(entry, place, loaded_index, element, 4, true, None)
        .unwrap();
    let result = builder.append_load(entry, loaded, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    assert_ne!(stored_index, loaded_index);
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let environment = TypedConstantEnvironment::new(&constants, &types, &aggregates, &target, None);
    assert!(
        environment
            .validate_function_for_capabilities(
                &function,
                JirCapabilitySet::llvm().with(JirCapability::RawBytes),
            )
            .is_ok()
    );
}

/// Build a branch join with a tag store and zero, one or two reaching payload
/// stores. Both alternatives have exactly the same size and byte offset.
/// When requested, the first arm instead copies a whole load from the entry,
/// taken before or after the source payload write.
fn tagged_payload_at_join(
    writes: [Option<&'static str>; 2],
    copy_initialized_payload: Option<bool>,
) -> (Function, PlaceId, PlaceId, ConstantInterner) {
    let value_ty = TypeId(11);
    let bool_ty = TypeId(2);
    let union_ty = TypeId(42);
    let mut constants = ConstantInterner::new();
    let first_tag = constants.intern(ConstantValue::Integer(5.into()));
    let second_tag = constants.intern(ConstantValue::Integer(9.into()));
    let payload = constants.intern(ConstantValue::Integer(87.into()));
    let mut builder = FunctionBuilder::new(SignatureId(8141), ExecutableSignature {
        parameters: vec![bool_ty],
        returns: vec![value_ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let branches = [builder.create_block(), builder.create_block()];
    let join = builder.create_block();
    let condition = builder
        .add_block_parameter(entry, bool_ty, ValueClass::Runtime)
        .unwrap();
    let root = builder.add_stack_place(union_ty, 8);
    builder.append_alloc_stack(entry, root, None).unwrap();
    let tag = builder
        .append_project_tag_at_with_size(entry, root, "tag", value_ty, 0, 8, None)
        .unwrap();
    let project = |builder: &mut FunctionBuilder, block, root, field, guard| {
        builder
            .append_project_member(
                block,
                root,
                MemberProjection::new(field, value_ty, 8)
                    .layout(8, LayoutFieldRole::Physical {
                        overlay_group: None,
                    })
                    .union_tag(guard),
                None,
            )
            .unwrap()
    };
    let copied = copy_initialized_payload.map(|initialized| {
        let source = builder.add_stack_place(union_ty, 8);
        builder.append_alloc_stack(entry, source, None).unwrap();
        let source_tag = builder
            .append_project_tag_at_with_size(entry, source, "tag", value_ty, 0, 8, None)
            .unwrap();
        let kind = builder
            .append_constant(entry, value_ty, first_tag, None)
            .unwrap();
        builder.append_store(entry, source_tag, kind, None).unwrap();
        let field = project(&mut builder, entry, source, "first", None);
        let value = builder
            .append_constant(entry, value_ty, payload, None)
            .unwrap();
        if initialized {
            builder.append_store(entry, field, value, None).unwrap();
        }
        let copied = builder.append_load(entry, source, None).unwrap();
        if !initialized {
            builder.append_store(entry, field, value, None).unwrap();
        }
        copied
    });
    builder
        .set_terminator(
            entry,
            Terminator::ConditionalBranch {
                condition,
                then_target: branches[0],
                then_arguments: Vec::new(),
                else_target: branches[1],
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    for ((branch, field), checked) in branches.into_iter().zip(writes).zip([false, true]) {
        if !checked && let Some(value) = copied {
            builder.append_store(branch, root, value, None).unwrap();
        } else {
            let tag_constant = if field == Some("second") {
                second_tag
            } else {
                first_tag
            };
            let tag_value = builder
                .append_constant(branch, value_ty, tag_constant, None)
                .unwrap();
            if checked {
                builder.append_store(branch, tag, tag_value, None).unwrap();
            }
            if let Some(field) = field {
                let place = project(
                    &mut builder,
                    branch,
                    root,
                    field,
                    checked.then_some(tag_constant),
                );
                let value = builder
                    .append_constant(branch, value_ty, payload, None)
                    .unwrap();
                builder.append_store(branch, place, value, None).unwrap();
            }
            if !checked {
                builder.append_store(branch, tag, tag_value, None).unwrap();
            }
        }
        builder
            .set_terminator(
                branch,
                Terminator::Branch {
                    target: join,
                    arguments: Vec::new(),
                },
                None,
            )
            .unwrap();
    }
    let first = project(&mut builder, join, root, "first", Some(first_tag));
    let value = builder.append_load(join, first, None).unwrap();
    builder
        .set_terminator(
            join,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    (builder.finish().unwrap(), root, first, constants)
}

#[test]
fn tagged_payload_initialization_meets_on_exact_member_regardless_of_guard() {
    use jai_semantic_model::{AggregateSourceId, LayoutOverlayGroup};

    let (mut function, _, read, _) = tagged_payload_at_join([Some("first"), Some("first")], None);
    let source = AggregateSourceId::new(1, TextRange::new(0, 4));
    // The guarded and unguarded writes need not share an allocation.
    for place in &mut function.places {
        if let [Projection::Member { member, .. }] = place.projections.as_mut_slice() {
            *member = Some(ProjectedMemberId {
                source: source.into(),
                range: source.range,
                ordinal: 1,
            });
        }
    }
    function.verify_initialization().unwrap();

    // Even identical spelling, displacement and type cannot erase provenance
    // or overlay membership from the addressed storage path.
    for different_source in [true, false] {
        let mut candidate = function.clone();
        let Projection::Member { member, role, .. } =
            &mut candidate.places[read.0 as usize].projections[0]
        else {
            unreachable!()
        };
        if different_source {
            member.as_mut().unwrap().source = AggregateSourceId::new(1, source.range).into();
        } else {
            *role = LayoutFieldRole::Physical {
                overlay_group: Some(
                    LayoutOverlayGroup {
                        anchor: "first".into(),
                        offset: 8,
                        size: 8,
                    }
                    .into(),
                ),
            };
        }
        let errors = candidate.verify_initialization().unwrap_err();
        assert!(matches!(errors.as_slice(), [error] if matches!(error.kind,
            VerifyErrorKind::UninitializedPlace { place, .. } if place == read)));
    }
}

#[test]
fn tagged_payload_requires_its_own_reaching_write_even_with_an_initialized_tag() {
    for (case, writes) in [
        ("tag only", [None, None]),
        ("missing write on one branch", [Some("first"), None]),
        ("same-size sibling selected and written on both branches", [
            Some("second"),
            Some("second"),
        ]),
        ("different alternatives written", [
            Some("first"),
            Some("second"),
        ]),
    ] {
        let (function, root, first, constants) = tagged_payload_at_join(writes, None);
        // The sibling-only case also completes the union for whole-union reads;
        // that derived fact must not become an explicit write to `first`.
        let mut requirements = vec![None; function.places.len()];
        requirements[root.0 as usize] = Some(InitializationRequirement::Union {
            members: ["first", "second"].into(),
            tag: Some("tag"),
        });
        for result in [
            function.verify_initialization(),
            verify_initialization_impl(&function, &requirements, Some(&constants)),
        ] {
            let errors = result.expect_err(case);
            assert!(
                matches!(errors.as_slice(), [error] if matches!(error.kind,
                    VerifyErrorKind::UninitializedPlace { place, .. } if place == first
                )),
                "{case}: {errors:?}"
            );
        }
    }
}

#[test]
fn tagged_copy_and_direct_write_meet_on_the_same_payload() {
    for (source_was_initialized, direct_member, expected) in [
        (true, Some("first"), true),
        (true, None, false),
        (false, Some("first"), false),
    ] {
        let (function, _, first, _) =
            tagged_payload_at_join([None, direct_member], Some(source_was_initialized));
        let verified = function.verify_initialization();
        if expected {
            verified.unwrap();
        } else {
            let errors =
                verified.expect_err("both predecessors must prove the exact payload write");
            assert!(
                matches!(errors.as_slice(), [error] if matches!(error.kind,
                VerifyErrorKind::UninitializedPlace { place, .. } if place == first)),
                "{errors:?}"
            );
        }
    }
}
