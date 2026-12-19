use super::*;

#[test]
fn emitted_descriptor_keeps_its_inline_value_children_not_unrelated_store_values() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        let element = types.intern(Type::Primitive(PrimitiveType::S64));
        let array = types.intern(Type::FixedArray { element, length: 1 });
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("CONSTANT", 1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("ALL_MEMBERS_UNINITIALIZED", 64)],
        );

        let mut structs = Vec::new();
        for (name, value) in [("Selected", 73), ("Unrelated", 99)] {
            let child = constants.intern(ConstantValue::Integer(value.into()));
            let parent = constants.intern(ConstantValue::Aggregate {
                ty: array,
                fields: vec![(None, child)],
            });
            let id = aggregates.declare(AggregateKey {
                kind: AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: 1,
            });
            let def = aggregates.get_mut(id).unwrap();
            def.source_complete = true;
            def.publish_test_fields(Vec::new());
            let mut members = MemberProductBuilder::new();
            let range = TextRange::new(0, 1);
            members
                .push(AggregateMemberRecord::compiler_owned(
                    AggregateMemberId {
                        source: AggregateSourceId::new(id.0.into(), range),
                        range,
                        ordinal: 0,
                    },
                    "items".into(),
                    AggregateDeclaration {
                        ty: crate::AggregateDeclarationType::Final(array),
                        value: AggregateDeclarationValue::Constant(parent),
                    },
                ))
                .unwrap();
            def.set_associated_declarations(members.finish());
            def.interface_requirements =
                InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
            structs.push((
                types.intern(Type::Aggregate {
                    definition: id,
                    arguments: vec![],
                }),
                child,
                parent,
            ));
        }
        let target = TargetSpec::linux_x86_64();
        let metadata = MetadataOwnerId(317);
        let mut infos = TypeInfoStore::new();
        infos.set_metadata_owner(metadata);
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let (ty, child, parent) = structs[0];
        let root = infos.type_info(&mut construction, ty, &target).unwrap();
        let unrelated = infos
            .type_info(&mut construction, structs[1].0, &target)
            .unwrap();
        let source = infos.get(root).unwrap().source;
        let (graph, operands) = infos
            .capture_emitted_handle(metadata, root, source)
            .unwrap();
        assert!(graph.get(unrelated).is_none());
        let TypeInfoData::Struct {
            constant_storage, ..
        } = &graph.get(root).unwrap().data
        else {
            panic!("expected a struct descriptor");
        };
        assert!(constant_storage.iter().any(|entry| matches!(&entry.value, TypeInfoConstant::Value(ConstantValue::Aggregate { fields, .. }) if fields == &[(None,child)])));
        let operands = operands.expect("inline array needs its child pin");
        assert_eq!(operands.constant_ids().collect::<Vec<_>>(), [child]);
        assert!(
            !operands
                .constant_ids()
                .any(|id| id == parent || id == structs[1].1)
        );
        assert_eq!(operands.aggregate_ids().count(), 0);
        construction.authenticates(&operands).unwrap();

        let foreign = builder_for_test(&types, &aggregates, &constants);
        let decoy = TypeInfoSource {
            ty: foreign.records().type_reference(ty).unwrap(),
            target,
        };
        assert_ne!(source.ty.owner(), decoy.ty.owner());
        assert!(matches!(
            infos.capture_emitted_handle(metadata, root, decoy),
            Err(SemanticInputError::DifferentOwner)
        ));
        assert!(matches!(
            infos.capture_emitted_handle(MetadataOwnerId(318), root, source),
            Err(SemanticInputError::DifferentOwner)
        ));
        assert!(matches!(
            infos.capture_emitted_handle(metadata, root, TypeInfoSource {
                target: TargetSpec::of(crate::Target::LinuxArm64),
                ..source
            }),
            Err(SemanticInputError::DifferentImage)
        ));

        // The metadata and caller still have the same indices and the live
        // construction still owns the child. Only the issuer pin is withheld.
        infos.semantic_receipts.insert(
            (root, target),
            construction
                .type_receipt_with_constants(ty, [array, element], [])
                .unwrap(),
        );
        assert!(construction.constant_record(child).is_some());
        assert!(
            matches!(infos.capture_emitted_handle(metadata, root, source), Err(SemanticInputError::MissingConstant(id)) if id == child)
        );
    });
}
