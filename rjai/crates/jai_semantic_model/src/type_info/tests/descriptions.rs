use super::*;

#[test]
fn null_literal_has_no_standalone_type_info() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let null = types.intern(Type::Null);
        let aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();

        let error = infos
            .type_info(&mut construction, null, &target)
            .unwrap_err();
        let TypeInfoError::Layout(layout) = &error else {
            panic!("null Type_Info failed for a reason other than its layout: {error:?}");
        };
        assert_eq!(
            layout.root_cause(),
            &LayoutError::UnsupportedType("null literal has no standalone storage layout".into())
        );
    });
}

#[test]
fn preserves_recursive_pointer_identity_and_struct_offsets() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Node".into(),
            source_fingerprint: 1,
        });
        let node = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let pointer = types.intern(Type::Pointer {
            pointee: node,
            typed: true,
        });
        aggregates
            .get_mut(aggregate)
            .unwrap()
            .publish_test_fields(vec![
                ("next".into(), crate::default_field(pointer), vec![
                    "@link".into(),
                ]),
                (
                    "value".into(),
                    crate::default_field(types.intern(Type::Primitive(PrimitiveType::U64))),
                    Vec::new(),
                ),
            ]);
        aggregates.get_mut(aggregate).unwrap().source_complete = true;
        let constants = ConstantInterner::new();
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let node_info = infos.type_info(&mut construction, node, &target).unwrap();
        let TypeInfoData::Struct { members, .. } = &infos.get(node_info).unwrap().data else {
            panic!("unexpected struct metadata")
        };
        assert_eq!(members[1].offset_in_bytes, 8);
        let TypeInfoData::Pointer { pointee, .. } = &infos.get(members[0].ty).unwrap().data else {
            panic!("unexpected pointer metadata")
        };
        assert_eq!(*pointee, node_info);
        assert_eq!(members[0].notes, vec!["@link"]);
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn builder_reflection_keeps_independent_child_inputs() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = crate::SemanticStoreOwner::new().snapshot().builder();
        let byte = stores.types.intern(Type::Primitive(PrimitiveType::U8));
        let default = stores.constants.intern(ConstantValue::Integer(42.into()));
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Payload".into(),
            source_fingerprint: 1,
        });
        let mut field = crate::default_field(byte);
        field.initialization = crate::FieldInitializationSpec::DeclaredDefault(default);
        let payload = stores.aggregates.get_mut(definition).unwrap();
        payload.publish_test_fields([("value".into(), field, Vec::new())]);
        payload.source_complete = true;
        let child = stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let pointer = stores.types.intern(Type::Pointer {
            pointee: child,
            typed: true,
        });
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let inputs = Default::default();
        let id = infos
            .type_info_with_applications(&mut stores, child, &target, &inputs)
            .unwrap();
        let first = infos.semantic_receipt(id, &target).unwrap().clone();
        assert!(first.matches_builder(&stores.construction()));
        let parent = infos
            .type_info_with_applications(&mut stores, pointer, &target, &inputs)
            .unwrap();
        assert_eq!(
            infos
                .type_info_with_applications(&mut stores, pointer, &target, &inputs)
                .unwrap(),
            parent
        );
        let nested = infos.semantic_receipt(id, &target).unwrap();
        assert!(first.same_facts(nested));
        assert!(nested.types().iter().all(|(ty, _)| *ty != pointer));
        for receipt in [nested, infos.semantic_receipt(parent, &target).unwrap()] {
            assert!(receipt.constants().iter().any(|(id, _)| *id == default));
        }
        // A caller-owned read must still accumulate the child's physical inputs.
        let mut construction = stores.construction();
        assert_eq!(
            infos
                .type_info(&mut construction, pointer, &target)
                .unwrap(),
            parent
        );
        assert!(
            construction
                .input_receipt()
                .aggregate_ids()
                .any(|id| id == definition)
        );
    });
}

#[test]
fn builder_reflection_reports_a_changed_child_before_a_missing_parent_default() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Status_Flags",
            &[("INCOMPLETE", 1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("NOT_INSTANTIABLE", 4)],
        );
        let opaque = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Opaque".into(),
            source_fingerprint: 8,
        });
        let child = types.intern(Type::Aggregate {
            definition: opaque,
            arguments: Vec::new(),
        });
        let pointer = types.intern(Type::Pointer {
            pointee: child,
            typed: true,
        });
        let outer = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Outer".into(),
            source_fingerprint: 9,
        });
        let missing = ConstId::Interned(999);
        let mut field = crate::default_field(pointer);
        field.initialization = crate::FieldInitializationSpec::DeclaredDefault(missing);
        let def = aggregates.get_mut(outer).unwrap();
        def.publish_test_fields([("ptr".into(), field, Vec::new())]);
        def.source_complete = true;
        let parent = types.intern(Type::Aggregate {
            definition: outer,
            arguments: Vec::new(),
        });
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let target = TargetSpec::linux_x86_64();
        let inputs = Default::default();
        let mut infos = TypeInfoStore::new();
        let id = infos
            .type_info_with_applications(&mut stores, child, &target, &inputs)
            .unwrap();
        let count = infos.len();
        assert_eq!(
            infos.type_info_with_applications(&mut stores, parent, &target, &inputs),
            Err(TypeInfoError::InvalidatedInputs(
                crate::SemanticInputError::MissingConstant(missing)
            ))
        );
        assert_eq!(infos.len(), count);
        let def = stores.aggregates.get_mut(opaque).unwrap();
        def.publish_test_fields([]);
        def.source_complete = true;
        assert!(
            !infos
                .semantic_receipt(id, &target)
                .unwrap()
                .matches_builder(&stores.construction())
        );
        let stale = infos
            .type_info_with_applications(&mut stores, pointer, &target, &inputs)
            .unwrap_err();
        assert_eq!(infos.len(), count);
        let expected = infos
            .type_info(&mut stores.construction(), parent, &target)
            .unwrap_err();
        assert_eq!(stale, expected);
        assert!(
            matches!(&expected, TypeInfoError::UnsupportedType(message) if message.contains("cached Type_Info record"))
        );
        assert_eq!(
            infos.type_info_with_applications(&mut stores, parent, &target, &inputs),
            Err(expected)
        );
        assert_eq!(infos.len(), count);
    });
}

#[test]
fn type_info_rejects_an_unbounded_type_id_chain_before_recursing() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut type_id = types.intern(Type::Primitive(PrimitiveType::U8));
        for _ in 0..crate::MAX_TYPE_NESTING {
            type_id = types.intern(Type::Pointer {
                pointee: type_id,
                typed: true,
            });
        }
        let target = TargetSpec::linux_x86_64();
        let aggregates = AggregateStore::new();
        let constants = ConstantInterner::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let mut accepted_infos = TypeInfoStore::new();
        let result = accepted_infos.type_info(&mut construction, type_id, &target);
        assert!(
            result.is_ok(),
            "type-info generation rejected the maximum supported nesting depth: {result:?}"
        );
        drop(construction);
        drop(stores);
        drop(accepted_infos);

        type_id = types.intern(Type::Pointer {
            pointee: type_id,
            typed: true,
        });
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let mut rejected_infos = TypeInfoStore::new();
        let result = rejected_infos.type_info(&mut construction, type_id, &target);
        assert!(matches!(
            result,
            Err(TypeInfoError::UnsupportedType(message))
                if message == "type nesting exceeds the compiler limit"
        ));
    });
}

#[test]
fn incomplete_definitions_publish_no_layout_and_are_not_instantiable() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Status_Flags",
            &[("INCOMPLETE", 0x1), ("LOCAL", 0x4)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("NOT_INSTANTIABLE", 0x4)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Enum_Status_Flags",
            &[("INCOMPLETE", 0x1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Enum_Type_Flags",
            &[("FLAGS", 0x1), ("COMPLETE", 0x2), ("SPECIFIED", 0x4)],
        );
        let opaque_id = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Opaque".into(),
            source_fingerprint: 8,
        });
        let opaque = types.intern(Type::Aggregate {
            definition: opaque_id,
            arguments: Vec::new(),
        });
        let enum_id = aggregates.declare(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "Forward_Enum".into(),
            source_fingerprint: 9,
        });
        aggregates.get_mut(enum_id).unwrap().underlying = Some(u8_type);
        let forward_enum = types.intern(Type::Aggregate {
            definition: enum_id,
            arguments: Vec::new(),
        });
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let opaque_info = infos.type_info(&mut construction, opaque, &target).unwrap();
        let opaque_record = infos.get(opaque_info).unwrap();
        assert_eq!(opaque_record.size, -1);
        let TypeInfoData::Struct {
            status_flags,
            nontextual_flags,
            alignment,
            members,
            ..
        } = &opaque_record.data
        else {
            panic!("incomplete struct has a struct record")
        };
        assert_eq!(*status_flags, 0x1);
        assert_eq!(*nontextual_flags, 0x4);
        assert_eq!(*alignment, -1);
        assert!(members.is_empty());
        let enum_info = infos
            .type_info(&mut construction, forward_enum, &target)
            .unwrap();
        let enum_record = infos.get(enum_info).unwrap();
        assert_eq!(enum_record.size, -1);
        let TypeInfoData::Enum {
            status_flags,
            enum_type_flags,
            names,
            ..
        } = &enum_record.data
        else {
            panic!("incomplete enum has an enum record")
        };
        assert_eq!(*status_flags, 0x1);
        assert_eq!(*enum_type_flags, 0);
        assert!(names.is_empty());
    });
}

#[test]
fn enum_values_keep_negative_and_full_width_values() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        let values = [
            BigInt::from(-1),
            BigInt::from(i64::MIN),
            BigInt::from(u64::MAX),
            BigInt::from(1u64 << 63),
            BigInt::from(7),
        ];
        let source = AggregateSourceId::new(1, TextRange::new(0, 1));
        let mut enum_values = EnumMemberBuilder::new();
        for (ordinal, (name, value)) in ["MINUS_ONE", "S64_MIN", "U64_MAX", "BIT_63", "SEVEN"]
            .into_iter()
            .zip(&values)
            .enumerate()
        {
            let value = constants.intern(ConstantValue::Integer(value.clone()));
            enum_values
                .push(synthetic_compiler_owned_enum_member(
                    source,
                    ordinal as u32,
                    name,
                    value,
                ))
                .unwrap();
        }
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "Wide".into(),
            source_fingerprint: 1,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.underlying = Some(s64);
        definition.source_complete = true;
        definition.enum_members = EnumMemberPublication::complete(enum_values);
        let wide = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let wide_info = infos
            .type_info(&mut construction, wide, &TargetSpec::linux_x86_64())
            .unwrap();
        let TypeInfoData::Enum {
            values: reflected,
            enum_type_flags,
            ..
        } = &infos.get(wide_info).unwrap().data
        else {
            panic!("unexpected enum metadata")
        };
        assert_eq!(
            reflected,
            &values.map(ConstantValue::Integer).to_vec(),
            "the values array keeps each declared value"
        );
        assert_eq!(
            *enum_type_flags, 0,
            "a plain enum sets no flag and needs no flags declaration"
        );
    });
}

#[test]
fn hidden_aggregate_retains_identity_and_layout_through_fields_and_pointers() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let (id, opaque) = reflection_struct(&owner, "Opaque", &[
            ("value", FixtureMember::Field(scalar, false)),
            ("method", FixtureMember::OwnedProcedure),
            (
                "answer",
                FixtureMember::Constant(
                    scalar,
                    owner.intern_constant(ConstantValue::Integer(42.into())),
                ),
            ),
        ]);
        let pointer = owner.intern_type(Type::Pointer {
            pointee: opaque,
            typed: true,
        });
        let (_, holder) = reflection_struct(&owner, "Holder", &[
            ("pointer", FixtureMember::Field(pointer, false)),
            ("embedded", FixtureMember::Field(opaque, false)),
        ]);
        let mut stores = owner.snapshot().builder();
        let mut def = stores.aggregates.get(id).unwrap().as_ref().clone();
        def.type_info_policy.none = true;
        stores.aggregates.restore(id, Arc::new(def));
        let SemanticSourceStores {
            aggregates,
            types,
            constants,
        } = &mut *stores;
        declare_flags(aggregates, types, constants, "Struct_Textual_Flags", &[(
            "TYPE_INFO_NONE",
            0x80,
        )]);
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut construction = stores.construction();
        let outer = infos.type_info(&mut construction, holder, &target).unwrap();
        let direct = infos.type_info(&mut construction, opaque, &target).unwrap();
        let TypeInfoData::Struct { members, .. } = &infos.get(outer).unwrap().data else {
            panic!("expected Holder metadata")
        };
        assert_eq!(members[1].ty, direct);
        assert_eq!(members[1].offset_in_bytes, 8);
        assert!(
            matches!(infos.get(members[0].ty).unwrap().data, TypeInfoData::Pointer { pointee, typed: true } if pointee == direct)
        );
        let info = infos.get(direct).unwrap();
        assert_eq!(info.name.as_deref(), Some("Opaque"));
        assert_eq!(info.kind, TypeInfoKind::Struct);
        assert_eq!(info.size, 4);
        let TypeInfoData::Struct {
            members,
            textual_flags,
            alignment,
            constant_storage,
            constant_storage_size,
            ..
        } = &info.data
        else {
            panic!("expected minimal Opaque metadata")
        };
        assert_eq!((*alignment, *textual_flags), (4, 0x80));
        assert!(members.is_empty() && constant_storage.is_empty());
        assert_eq!(*constant_storage_size, 0);
        assert_eq!(infos.len(), 3, "hidden fields must not add descriptors");
        infos.verify().unwrap();
    });
}

#[test]
fn erased_owned_procedure_needs_no_header_and_size_exemption_preserves_layout() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let (id, callbacks) = reflection_struct(&owner, "Callbacks", &[
            ("value", FixtureMember::Field(scalar, false)),
            ("method", FixtureMember::OwnedProcedure),
        ]);
        let mut stores = owner.snapshot().builder();
        let mut def = stores.aggregates.get(id).unwrap().as_ref().clone();
        def.type_info_policy.procedures_are_void_pointers = true;
        def.type_info_policy.no_size_complaint = true;
        stores.aggregates.restore(id, Arc::new(def));
        declare_procedure_flags(&mut stores);
        let SemanticSourceStores {
            aggregates,
            types,
            constants,
        } = &mut *stores;
        declare_flags(aggregates, types, constants, "Struct_Textual_Flags", &[
            ("TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS", 0x20),
            ("TYPE_INFO_NO_SIZE_COMPLAINT", 0x10),
        ]);
        let mut infos = TypeInfoStore::new();
        let mut construction = stores.construction();
        let id = infos
            .type_info(&mut construction, callbacks, &TargetSpec::linux_x86_64())
            .unwrap();
        let info = infos.get(id).unwrap();
        assert_eq!(info.size, 4);
        let TypeInfoData::Struct {
            members,
            textual_flags,
            constant_storage,
            ..
        } = &info.data
        else {
            panic!("expected Callbacks metadata")
        };
        assert_eq!(*textual_flags, 0x30);
        assert!(constant_storage.is_empty());
        let method = &members[1];
        assert_eq!(method.flags, 9);
        assert_eq!(method.offset_into_constant_storage, None);
        let TypeInfoData::Pointer {
            pointee,
            typed: false,
        } = &infos.get(method.ty).unwrap().data
        else {
            panic!("erased method must reflect as *void")
        };
        assert!(matches!(
            infos.get(*pointee).unwrap().data,
            TypeInfoData::None
        ));
        infos.verify().unwrap();
    });
}

#[test]
fn failed_generation_does_not_publish_a_placeholder_identity() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
        let source = b"N";
        let owner =
            jai_base::UnitFingerprint::physical("/type-info-test.jai", "test", "host", "type-info");
        let origin = crate::source::private_source_origin(
            std::sync::Arc::from(source.as_slice()),
            None,
            owner,
            None,
        );
        let symbolic = types.intern(Type::FixedArraySymbolic {
            element: u8,
            length: "N".into(),
            generic: None,
            extent: crate::ConstantExpression::new(
                crate::ConstantOperand::from_snapshot(
                    origin,
                    jai_base::TextRange::new(0, source.len()),
                )
                .expect("extent spans its retained source"),
                crate::ConstantExpressionKind::Name("N".into()),
            ),
        });
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let element = infos.type_info(&mut construction, u8, &target).unwrap();
        assert!(matches!(
            infos.type_info(&mut construction, symbolic, &target),
            Err(TypeInfoError::Layout(_) | TypeInfoError::UnsupportedType(_))
        ));
        assert_eq!(infos.len(), 1);
        assert_eq!(infos.record_of(symbolic, &target), None);
        assert_eq!(infos.record_of(u8, &target), Some(element));
        assert_eq!(
            infos
                .semantic_receipt(element, &target)
                .unwrap()
                .root_type(),
            u8
        );
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn verify_record_rejects_missing_non_canonical_and_misaligned_records() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let aggregates = AggregateStore::new();
    let constants = ConstantInterner::new();
    let mut stores = builder_for_test(&types, &aggregates, &constants);
    let mut construction = stores.construction();
    let mut infos = TypeInfoStore::new();
    assert!(matches!(
        infos.verify_record(TypeInfoId::Interned(0)),
        Err(TypeInfoError::MissingRecord(TypeInfoId::Interned(0)))
    ));
    let valid = infos
        .type_info(&mut construction, s32, &TargetSpec::linux_x86_64())
        .unwrap();
    assert!(infos.verify_record(valid).is_ok());
    Arc::make_mut(&mut infos.infos)[0].id = TypeInfoId::Interned(9);
    assert!(matches!(
        infos.verify_record(TypeInfoId::Interned(0)),
        Err(TypeInfoError::NonCanonicalId {
            expected: TypeInfoId::Interned(0),
            actual: TypeInfoId::Interned(9)
        })
    ));
    Arc::make_mut(&mut infos.infos)[0].id = TypeInfoId::Interned(0);
    Arc::make_mut(&mut infos.infos)[0].align = 0;
    assert!(matches!(
        infos.verify_record(TypeInfoId::Interned(0)),
        Err(TypeInfoError::InvalidAlignment {
            id: TypeInfoId::Interned(0),
            align: 0
        })
    ));
    Arc::make_mut(&mut infos.infos)[0].align = 4;
    Arc::make_mut(&mut infos.infos)[0].data = TypeInfoData::Pointer {
        pointee: TypeInfoId::Interned(99),
        typed: true,
    };
    assert!(matches!(
        infos.verify_record(TypeInfoId::Interned(0)),
        Err(TypeInfoError::MissingReference {
            id: TypeInfoId::Interned(0),
            reference: TypeInfoId::Interned(99)
        })
    ));
}

fn declare_procedure_flags(stores: &mut SemanticSourceStores) {
    let crate::SemanticSourceStores {
        aggregates,
        types,
        constants,
    } = stores;
    for (name, members) in [
        (
            "Type_Info_Struct_Member.Flags",
            &[
                ("CONSTANT", 1),
                ("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 8),
            ][..],
        ),
        (
            "Type_Info_Procedure.Flags",
            &[
                ("HAS_NO_CONTEXT", 1),
                ("IS_C_CALL", 2),
                ("IS_SYMMETRIC", 4),
                ("IS_COMPILE_TIME_ONLY", 8),
            ][..],
        ),
        (
            "Struct_Nontextual_Flags",
            &[
                ("NOT_INSTANTIABLE", 4),
                ("ALL_MEMBERS_UNINITIALIZED", 64),
                ("POLYMORPHIC", 256),
            ][..],
        ),
    ] {
        declare_flags(aggregates, types, constants, name, members);
    }
    let nontextual_flags = aggregates
        .find_canonical(AggregateKind::EnumFlags, "Struct_Nontextual_Flags")
        .and_then(|id| aggregates.get(id))
        .expect("struct flags fixture");
    assert!(
        matches!(
            nontextual_flags
                .enum_member_value("ALL_MEMBERS_UNINITIALIZED")
                .ok()
                .flatten()
                .and_then(|id| constants.get(id)),
            Some(ConstantValue::Integer(value)) if *value == BigInt::from(64)
        ),
        "struct flag enum contains ALL_MEMBERS_UNINITIALIZED",
    );
}

#[test]
fn builder_selects_compiler_owned_declarations_by_identity_even_on_reuse() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = crate::SemanticStoreOwner::new().snapshot().builder();
        declare_procedure_flags(&mut stores);
        let ty = crate::test_support::procedure_type(&mut stores.types, None, PrimitiveType::S32);
        let aggregate = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Operations".into(),
            source_fingerprint: 77,
        });
        let root = stores.types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let source = AggregateSourceId::new(77, TextRange::new(0, 3));
        let member = |ordinal| AggregateMemberId {
            source,
            range: source.range,
            ordinal,
        };
        let mut body = crate::AggregateBodyMemberBuilder::default();
        for (ordinal, name) in [(0, "pick"), (1, "pick"), (2, "Count")] {
            let record = AggregateMemberRecord::compiler_owned(
                member(ordinal),
                name.into(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Owned,
                    value: AggregateDeclarationValue::NonConstant,
                },
            );
            let kind = if ordinal == 2 {
                crate::AssociatedDeclarationKind::NonProcedure
            } else {
                crate::AssociatedDeclarationKind::Procedure { token_header: None }
            };
            body.push(u64::from(ordinal), AggregateBodyMemberRecord::Associated {
                record,
                kind,
            })
            .unwrap();
        }
        let definition = stores.aggregates.get_mut(aggregate).unwrap();
        definition.set_body_members(body.finish().unwrap());
        definition.source_complete = true;
        crate::complete_empty_member_products(definition);
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut applications = TypeInfoApplications::default();
        let header = |compile_time_only| TypeInfoAssociatedDeclarationValue::Procedure {
            ty,
            value: None,
            attributes: TypeInfoProcedureDeclarationAttributes {
                compile_time_only,
                ..Default::default()
            },
        };
        let value = stores.constants.intern(ConstantValue::Integer(42.into()));
        let count = TypeInfoAssociatedDeclarationValue::Constant {
            ty: stores.types.intern(Type::Primitive(PrimitiveType::S32)),
            value,
        };
        applications
            .select_declaration(&stores, member(2), count)
            .unwrap();
        applications
            .select_declaration(&stores, member(1), header(true))
            .unwrap();
        assert!(
            infos
                .type_info_with_applications(&mut stores, root, &target, &applications)
                .is_err()
        );
        applications
            .select_declaration(&stores, member(0), header(false))
            .unwrap();
        let id = infos
            .type_info_with_applications(&mut stores, root, &target, &applications)
            .unwrap();
        let TypeInfoData::Struct {
            members,
            constant_storage,
            ..
        } = &infos.get(id).unwrap().data
        else {
            panic!("expected a struct")
        };
        assert_eq!(constant_storage.len(), 1);
        assert_eq!(members[2].offset_into_constant_storage, Some(0));
        assert_ne!(members[0].ty, members[1].ty);
        for (ordinal, row) in members[..2].iter().enumerate() {
            assert_eq!(row.offset_into_constant_storage, None);
            let inputs = infos.generation_inputs(row.ty).unwrap();
            let key = TypeInfoAssociatedDeclarationKey::token(member(ordinal as u32), None, None);
            assert_eq!(inputs.associated_declarations.len(), 1);
            assert_eq!(
                inputs.associated_declarations[&key].value,
                header(ordinal == 1)
            );
        }
        let projection = TypeInfoStore::source_data_projection_for_stores([&infos]).unwrap();
        assert!(projection.records().constant_record(value).is_some());
        assert_eq!(
            infos
                .type_info_with_applications(&mut stores, root, &target, &applications)
                .unwrap(),
            id
        );
        let key = TypeInfoAssociatedDeclarationKey::token(member(1), None, None);
        applications
            .declarations
            .associated_declarations
            .remove(&key);
        assert!(
            infos
                .type_info_with_applications(&mut stores, root, &target, &applications)
                .is_err()
        );
        applications
            .select_declaration(&stores, member(1), header(false))
            .unwrap();
        assert!(
            infos
                .type_info_with_applications(&mut stores, root, &target, &applications)
                .is_err()
        );
    });
}

#[test]
fn token_only_procedures_keep_selected_headers_without_callable_storage() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let ty = crate::test_support::procedure_type(
            &mut owner.write().fixture_stores_mut().types,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S32,
        );
        let (_, aggregate_type) = reflection_struct(&owner, "Operations", &[
            (
                "ordinary",
                FixtureMember::Procedure(ty, Some(Default::default())),
            ),
            (
                "compile_time",
                FixtureMember::Procedure(
                    ty,
                    Some(TypeInfoProcedureDeclarationAttributes {
                        compile_time_only: true,
                        ..Default::default()
                    }),
                ),
            ),
            (
                "expand",
                FixtureMember::Procedure(
                    ty,
                    Some(TypeInfoProcedureDeclarationAttributes {
                        expand_only: true,
                        ..Default::default()
                    }),
                ),
            ),
        ]);
        let mut stores = owner.snapshot().builder();
        declare_procedure_flags(&mut stores);
        let mut construction = stores.construction();
        let mut infos = TypeInfoStore::new();
        let root = infos
            .type_info(
                &mut construction,
                aggregate_type,
                &TargetSpec::linux_x86_64(),
            )
            .expect("token procedures produce Type_Info");
        let TypeInfoData::Struct {
            members,
            constant_storage,
            ..
        } = &infos.get(root).unwrap().data
        else {
            panic!("Operations Type_Info is a struct");
        };
        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["ordinary", "compile_time", "expand"]
        );
        for member in members {
            let procedure = infos.get(member.ty).unwrap();
            assert_eq!(procedure.kind, TypeInfoKind::Procedure, "{}", member.name);
            assert_eq!(
                member.offset_into_constant_storage, None,
                "{} has no completed callable value",
                member.name
            );
        }
        assert!(constant_storage.is_empty());
        let flags = |member: &TypeInfoMember| match &infos.get(member.ty).unwrap().data {
            TypeInfoData::Procedure {
                procedure_flags, ..
            } => *procedure_flags,
            _ => panic!("{} Type_Info is a procedure", member.name),
        };
        assert_eq!(flags(&members[0]), 0);
        assert_eq!(flags(&members[1]) & 8, 8);
        assert_eq!(flags(&members[2]), 0);
        let target = TargetSpec::linux_x86_64();
        let mut graph = infos.capture_graph(root);
        assert_eq!(infos.record_of(ty, &target), None);
        assert_eq!(graph.record_of(ty, &target), None);
        assert_eq!(graph.find_source_type(ty), None);
        let selected = infos.generation_inputs(root).unwrap();
        assert_eq!(selected.associated_declarations().count(), 3);
        assert!(selected.associated_declarations().all(|(key, _)| matches!(
            key.provider,
            TypeInfoAssociatedDeclarationProvider::Token { file: None }
        )));

        let signature = infos.type_info(&mut construction, ty, &target).unwrap();
        Arc::make_mut(&mut graph)
            .merge(infos.select_records(&mut [signature].into_iter()))
            .unwrap();
        assert_eq!(graph.record_of(ty, &target), Some(signature));
        assert_eq!(graph.find_source_type(ty), Some(signature));
        assert_eq!(infos.into_frozen().record_of(ty, &target), Some(signature));
    });
}

#[test]
fn token_selected_procedure_keeps_its_row_between_token_and_generated_members() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let mut write = owner.write();
        let types = &mut write.fixture_stores_mut().types;
        let ordinary = crate::test_support::procedure_type(
            types,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S32,
        );
        let baked = crate::test_support::procedure_type(types, None, PrimitiveType::S32);
        drop(write);
        reflection_struct(&owner, "Operations", &[
            ("before", FixtureMember::Field(scalar, false)),
            (
                "ordinary",
                FixtureMember::Procedure(ordinary, Some(Default::default())),
            ),
            ("baked", FixtureMember::Procedure(baked, None)),
            ("after", FixtureMember::Field(scalar, false)),
        ]);
        let mut stores = owner.write();
        let aggregate = stores
            .aggregates
            .find_named(AggregateKind::Struct, "Operations")
            .expect("Operations aggregate");
        let aggregate_type = stores
            .types
            .find(&Type::Aggregate {
                definition: aggregate,
                arguments: Vec::new(),
            })
            .expect("Operations type");
        let s32 = stores
            .types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("s32 field type");
        let type_type = stores.intern_type(Type::Primitive(PrimitiveType::Type));
        let generated_type_constant = stores.intern_constant(ConstantValue::Type(s32));
        let original = stores
            .aggregates
            .get(aggregate)
            .unwrap()
            .body_members()
            .unwrap()
            .members()
            .to_vec();
        let baked_identity = original
            .iter()
            .find(|member| member.name() == "baked")
            .expect("token baked alias row")
            .identity();
        let aggregate_source = baked_identity.source;
        let access = original
            .iter()
            .map(|member| match member {
                AggregateBodyMemberRecord::TemplateField(member) => member.access,
                AggregateBodyMemberRecord::ConcreteField(member) => member.access,
                AggregateBodyMemberRecord::Associated { record, .. } => record.access,
            })
            .next()
            .expect("token body has lexical member access");
        let generated_identity = AggregateMemberId {
            source: aggregate_source,
            range: TextRange::new(1000, 1001),
            ordinal: 100,
        };
        let generated = AggregateBodyMemberRecord::Associated {
            record: AggregateMemberRecord::insert_generated(
                generated_identity,
                "generated".into(),
                crate::AggregateMemberSourceSite::TokenSource {
                    owner: aggregate_source,
                    file: None,
                },
                crate::AggregateInsertionOrigin::TokenSource(aggregate_source),
                generated_identity,
                access,
                Vec::new(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(type_type),
                    value: AggregateDeclarationValue::Constant(generated_type_constant),
                },
            ),
            kind: crate::AssociatedDeclarationKind::NonProcedure,
        };
        let mut body = crate::AggregateBodyMemberBuilder::default();
        let mut order = 0;
        for member in original {
            if member.name() == "after" {
                body.push(order, generated.clone()).unwrap();
                order += 1;
            }
            body.push(order, member).unwrap();
            order += 1;
        }
        let mut generated = stores.aggregates.get(aggregate).unwrap().as_ref().clone();
        generated.set_body_members(body.finish().unwrap());
        stores
            .aggregates_mut()
            .restore(aggregate, Arc::new(generated));

        let crate::SemanticSourceStores {
            aggregates,
            types,
            constants,
        } = stores.fixture_stores_mut();
        for (name, members) in [
            (
                "Type_Info_Struct_Member.Flags",
                &[
                    ("CONSTANT", 1),
                    ("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 8),
                ][..],
            ),
            (
                "Type_Info_Procedure.Flags",
                &[("HAS_NO_CONTEXT", 1), ("IS_C_CALL", 2), ("IS_SYMMETRIC", 4)][..],
            ),
            (
                "Struct_Nontextual_Flags",
                &[
                    ("NOT_INSTANTIABLE", 4),
                    ("ALL_MEMBERS_UNINITIALIZED", 64),
                    ("POLYMORPHIC", 256),
                ][..],
            ),
        ] {
            declare_flags(aggregates, types, constants, name, members);
        }
        let image = Arc::new(stores.snapshot());
        let mut construction = owner
            .construction_for_image(Arc::clone(&image))
            .expect("published token aggregate image");
        let baked_type = construction.intern_type(Type::Procedure {
            parameters: Vec::new(),
            returns: vec![s32],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: crate::CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let receipt = construction
            .records()
            .selected_values([baked_type], std::iter::empty())
            .unwrap();
        let mut selected_inputs = TypeInfoGenerationInputs::default();
        selected_inputs.insert(
            TypeInfoAssociatedDeclarationKey::token(baked_identity, None, None),
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Procedure {
                    ty: baked_type,
                    value: None,
                    attributes: TypeInfoProcedureDeclarationAttributes::default(),
                },
                constant_origin: None,
                producer_receipt: None,
                producer_data: None,
                receipt,
            },
        );
        let mut infos = TypeInfoStore::new();
        let root = infos
            .type_info_with_inputs(
                &mut construction,
                aggregate_type,
                &TargetSpec::linux_x86_64(),
                &selected_inputs,
            )
            .expect("the selected baked procedure completes the token alias row");
        let TypeInfoData::Struct {
            members,
            constant_storage,
            ..
        } = &infos.get(root).unwrap().data
        else {
            panic!("Operations Type_Info is a struct");
        };
        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["before", "ordinary", "baked", "generated", "after"]
        );
        for name in ["ordinary", "baked"] {
            let member = members.iter().find(|member| member.name == name).unwrap();
            assert_eq!(infos.get(member.ty).unwrap().kind, TypeInfoKind::Procedure);
            assert_eq!(member.offset_into_constant_storage, None);
        }
        let generated_member = members
            .iter()
            .find(|member| member.name == "generated")
            .unwrap();
        assert!(generated_member.offset_into_constant_storage.is_some());
        let generated_offset = generated_member
            .offset_into_constant_storage
            .expect("generated type value is representable");
        assert!(matches!(
            constant_storage
                .iter()
                .find(|entry| entry.offset == generated_offset)
                .map(|entry| &entry.value),
            Some(TypeInfoConstant::Type(type_info))
                if infos.get(*type_info).is_some_and(|info| info.kind == TypeInfoKind::Integer)
        ));
        let retained = infos.generation_inputs(root).unwrap();
        assert!(retained.associated_declarations().any(|(key, selected)| {
            key == &TypeInfoAssociatedDeclarationKey::token(baked_identity, None, None)
                && selected.value
                    == TypeInfoAssociatedDeclarationValue::Procedure {
                        ty: baked_type,
                        value: None,
                        attributes: TypeInfoProcedureDeclarationAttributes::default(),
                    }
        }));
    });
}

#[test]
fn token_selected_procedure_keeps_its_type_info_input() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let mut write = owner.write();
        let types = &mut write.fixture_stores_mut().types;
        let ordinary = crate::test_support::procedure_type(
            types,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S32,
        );
        let baked = crate::test_support::procedure_type(types, None, PrimitiveType::S32);
        drop(write);
        reflection_struct(&owner, "Operations", &[
            ("before", FixtureMember::Field(scalar, false)),
            (
                "ordinary",
                FixtureMember::Procedure(ordinary, Some(Default::default())),
            ),
            ("baked", FixtureMember::Procedure(baked, None)),
            ("after", FixtureMember::Field(scalar, false)),
        ]);
        let mut stores = owner.write();
        let aggregate = stores
            .aggregates
            .find_named(AggregateKind::Struct, "Operations")
            .expect("Operations aggregate");
        let aggregate_type = stores
            .types
            .find(&Type::Aggregate {
                definition: aggregate,
                arguments: Vec::new(),
            })
            .expect("Operations type");
        let s32 = stores
            .types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("s32 field type");
        let type_type = stores.intern_type(Type::Primitive(PrimitiveType::Type));
        let type_constant = stores.intern_constant(ConstantValue::Type(s32));
        let original = stores
            .aggregates
            .get(aggregate)
            .unwrap()
            .body_members()
            .unwrap()
            .members()
            .to_vec();
        let baked_identity = original
            .iter()
            .find(|member| member.name() == "baked")
            .expect("token baked alias row")
            .identity();
        let aggregate_source = baked_identity.source;
        let access = original
            .iter()
            .map(|member| match member {
                AggregateBodyMemberRecord::TemplateField(member) => member.access,
                AggregateBodyMemberRecord::ConcreteField(member) => member.access,
                AggregateBodyMemberRecord::Associated { record, .. } => record.access,
            })
            .next()
            .expect("token body has lexical member access");
        let generated_identity = AggregateMemberId {
            source: aggregate_source,
            range: TextRange::new(1000, 1001),
            ordinal: 100,
        };
        let generated = AggregateBodyMemberRecord::Associated {
            record: AggregateMemberRecord::insert_generated(
                generated_identity,
                "generated".into(),
                crate::AggregateMemberSourceSite::TokenSource {
                    owner: aggregate_source,
                    file: None,
                },
                crate::AggregateInsertionOrigin::TokenSource(aggregate_source),
                generated_identity,
                access,
                Vec::new(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(type_type),
                    value: AggregateDeclarationValue::Constant(type_constant),
                },
            ),
            kind: crate::AssociatedDeclarationKind::NonProcedure,
        };
        let mut body = crate::AggregateBodyMemberBuilder::default();
        let mut order = 0;
        for member in original {
            if member.name() == "after" {
                body.push(order, generated.clone()).unwrap();
                order += 1;
            }
            body.push(order, member).unwrap();
            order += 1;
        }
        let mut generated = stores.aggregates.get(aggregate).unwrap().as_ref().clone();
        generated.set_body_members(body.finish().unwrap());
        stores
            .aggregates_mut()
            .restore(aggregate, Arc::new(generated));

        let crate::SemanticSourceStores {
            aggregates,
            types,
            constants,
        } = stores.fixture_stores_mut();
        for (name, members) in [
            (
                "Type_Info_Struct_Member.Flags",
                &[
                    ("CONSTANT", 1),
                    ("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 8),
                ][..],
            ),
            (
                "Type_Info_Procedure.Flags",
                &[("HAS_NO_CONTEXT", 1), ("IS_C_CALL", 2), ("IS_SYMMETRIC", 4)][..],
            ),
            (
                "Struct_Nontextual_Flags",
                &[
                    ("NOT_INSTANTIABLE", 4),
                    ("ALL_MEMBERS_UNINITIALIZED", 64),
                    ("POLYMORPHIC", 256),
                ][..],
            ),
        ] {
            declare_flags(aggregates, types, constants, name, members);
        }
        let image = Arc::new(stores.snapshot());
        let mut construction = owner
            .construction_for_image(Arc::clone(&image))
            .expect("published token aggregate image");
        let baked_type = construction.intern_type(Type::Procedure {
            parameters: Vec::new(),
            returns: vec![s32],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: crate::CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let receipt = construction
            .records()
            .selected_values([baked_type], std::iter::empty())
            .unwrap();
        let mut selected_inputs = TypeInfoGenerationInputs::default();
        selected_inputs.insert(
            TypeInfoAssociatedDeclarationKey::token(baked_identity, None, None),
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Procedure {
                    ty: baked_type,
                    value: None,
                    attributes: TypeInfoProcedureDeclarationAttributes::default(),
                },
                constant_origin: None,
                producer_receipt: None,
                producer_data: None,
                receipt,
            },
        );
        let mut infos = TypeInfoStore::new();
        let root = infos
            .type_info_with_inputs(
                &mut construction,
                aggregate_type,
                &TargetSpec::linux_x86_64(),
                &selected_inputs,
            )
            .expect("the selected baked header completes the token alias row");
        let TypeInfoData::Struct {
            members,
            constant_storage,
            ..
        } = &infos.get(root).unwrap().data
        else {
            panic!("Operations Type_Info is a struct");
        };
        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["before", "ordinary", "baked", "generated", "after"]
        );
        for name in ["ordinary", "baked"] {
            let member = members.iter().find(|member| member.name == name).unwrap();
            assert_eq!(infos.get(member.ty).unwrap().kind, TypeInfoKind::Procedure);
            assert_eq!(member.offset_into_constant_storage, None);
        }
        let generated_member = members
            .iter()
            .find(|member| member.name == "generated")
            .unwrap();
        let generated_offset = generated_member
            .offset_into_constant_storage
            .expect("generated type value is representable");
        assert!(matches!(
            constant_storage
                .iter()
                .find(|entry| entry.offset == generated_offset)
                .map(|entry| &entry.value),
            Some(TypeInfoConstant::Type(type_info))
                if infos.get(*type_info).is_some_and(|info| info.kind == TypeInfoKind::Integer)
        ));
        let retained = infos.generation_inputs(root).unwrap();
        assert!(retained.associated_declarations().any(|(key, selected)| {
            key == &TypeInfoAssociatedDeclarationKey::token(baked_identity, None, None)
                && selected.value
                    == TypeInfoAssociatedDeclarationValue::Procedure {
                        ty: baked_type,
                        value: None,
                        attributes: TypeInfoProcedureDeclarationAttributes::default(),
                    }
        }));
    });
}

#[test]
fn recursive_alias_pointee_and_reflection_share_the_same_knot() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let roots = crate::test_support::source_nominal_identities::<3>([62; 32]);
        let [a, b, double] = std::array::from_fn(|i| {
            let crate::NominalDefinitionIdentity::Source(identity) = roots[i] else {
                unreachable!()
            };
            types.intern(crate::RecursivePointerAlias {
                identity,
                name: ["A", "B", "Double"][i].into(),
                depth: std::num::NonZeroU32::new(if i == 2 { 2 } else { 1 }).unwrap(),
            })
        });
        let double_inner = types.get(double).unwrap().pointer_parts().unwrap().0;
        assert_ne!(double, double_inner);
        assert_ne!(a, b);
        for (root, pointee) in [
            (a, a),
            (b, b),
            (double, double_inner),
            (double_inner, double),
        ] {
            assert_eq!(
                types.get(root).unwrap().pointer_parts(),
                Some((pointee, true))
            );
            let pointer = Type::Pointer {
                pointee,
                typed: true,
            };
            assert_eq!(types.find(&pointer), Some(root));
            assert_eq!(types.intern(pointer), root);
        }
        types.verify().unwrap();
        let mut stores = builder_for_test(&types, &AggregateStore::new(), &ConstantInterner::new());
        let mut construction = stores.construction();
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        for (root, pointee) in [
            (a, a),
            (b, b),
            (double, double_inner),
            (double_inner, double),
        ] {
            let info = infos.type_info(&mut construction, root, &target).unwrap();
            let target_info = infos
                .type_info(&mut construction, pointee, &target)
                .unwrap();
            let TypeInfoData::Pointer {
                pointee: reflected,
                typed: true,
            } = infos.get(info).unwrap().data
            else {
                panic!("recursive pointer was not reflected as a typed pointer")
            };
            assert_eq!(reflected, target_info);
        }
        infos.verify().unwrap();
    });
}
