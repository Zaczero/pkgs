use super::*;

#[test]
fn member_flags_take_their_values_from_the_declared_flags_enum() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("USING", 0x4), ("AS", 0x10), ("OVERLAY", 0x20)],
        );
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Overlaid".into(),
            source_fingerprint: 0,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.publish_test_fields(vec![
            plain_member("base", s32, None),
            plain_member("alias", s32, None),
        ]);
        definition.update_test_field("base", |field| {
            field.exposure = crate::AggregateMemberExposure::AsUsing {
                exclusions: Default::default(),
            };
        });
        definition.update_test_field("alias", |field| {
            field.layout = AggregateMemberLayout {
                alignment: None,
                placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                    path: crate::AggregateMemberPath::direct(0),
                    overlay: true,
                },
            };
        });
        let overlaid = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let info = infos
            .type_info(&mut construction, overlaid, &TargetSpec::linux_x86_64())
            .unwrap();
        let TypeInfoData::Struct { members, .. } = &infos.get(info).unwrap().data else {
            panic!("unexpected Type_Info data")
        };
        assert_eq!(
            members
                .iter()
                .map(|member| (member.name.as_str(), member.flags))
                .collect::<Vec<_>>(),
            [("base", 0x14), ("alias", 0x20)]
        );
    });
}

#[test]
fn a_flag_set_without_its_preload_declaration_is_an_error() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let procedure = types.intern(Type::Procedure {
            parameters: Vec::new(),
            returns: vec![s32],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: crate::CallingConvention::C,
            context: false,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let mut aggregates = AggregateStore::new();
        let procedure_info = aggregates.declare(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Type_Info_Procedure".into(),
            source_fingerprint: 0,
        });
        {
            let definition = aggregates
                .get_mut(procedure_info)
                .expect("procedure Type_Info layout");
            definition.set_associated_declarations(MemberProductBuilder::new().finish());
            definition.interface_requirements =
                InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
            definition.source_complete = true;
        }
        let mut constants = ConstantInterner::new();
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        assert_eq!(
            infos.type_info(&mut construction, procedure, &target),
            Err(TypeInfoError::MissingFlagSchema {
                declaration: "Type_Info_Procedure",
                nested: Some("Flags"),
            })
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Procedure.Flags",
            &[("HAS_NO_CONTEXT", 0x8), ("IS_C_CALL", 0x20)],
        );
        drop(construction);
        drop(stores);
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let info = infos
            .type_info(&mut construction, procedure, &target)
            .unwrap();
        assert!(matches!(
            infos.get(info).unwrap().data,
            TypeInfoData::Procedure {
                procedure_flags: 0x28,
                ..
            }
        ));
    });
}

#[test]
fn a_tagged_union_is_a_struct_record_listing_its_tag_first() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Textual_Flags",
            &[
                ("UNION", 0x2),
                ("UNION_IS_TAGGED", 0x40),
                ("TYPE_INFO_NONE", 0x80),
            ],
        );
        let first = constants.intern(ConstantValue::Integer(BigInt::from(-12)));
        let second = constants.intern(ConstantValue::Integer(BigInt::from(4)));
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Union,
            qualified_name: "Payload".into(),
            source_fingerprint: 0,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.union_tag = Some(UnionTag {
            name: "kind".into(),
            ty: s64,
            default: None.into(),
            inferred: false,
        });
        definition.publish_test_fields(vec![
            plain_member("small", u8_type, Some(first)),
            plain_member("wide", s64, Some(second)),
        ]);
        let member_ids = aggregates
            .get(aggregate)
            .unwrap()
            .template_fields()
            .unwrap()
            .iter()
            .map(|member| member.identity)
            .collect::<Vec<_>>();
        let payload = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let info = infos
            .type_info(&mut construction, payload, &TargetSpec::linux_x86_64())
            .unwrap();
        let record = infos.get(info).unwrap();
        assert_eq!(record.kind, TypeInfoKind::Struct);
        assert_eq!(record.kind.tag(), Some(7), "a union reflects as STRUCT");
        let TypeInfoData::Struct {
            members,
            textual_flags,
            tagged_union_bindings,
            ..
        } = &record.data
        else {
            panic!("a union must reflect as a struct record")
        };
        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["kind", "small", "wide"]
        );
        assert_eq!(*textual_flags, 0x42);
        assert_eq!(tagged_union_bindings, &vec![
            (member_ids[0], first),
            (member_ids[1], second)
        ]);

        let mut hidden = aggregates.get(aggregate).unwrap().as_ref().clone();
        hidden.type_info_policy.none = true;
        aggregates.restore(aggregate, Arc::new(hidden));
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut suppressed = TypeInfoStore::new();
        let hidden = suppressed
            .type_info(
                &mut stores.construction(),
                payload,
                &TargetSpec::linux_x86_64(),
            )
            .unwrap();
        let hidden = suppressed.get(hidden).unwrap();
        assert_eq!(hidden.size, record.size);
        assert!(matches!(&hidden.data, TypeInfoData::Struct {
            textual_flags: 0xc2, members, tagged_union_bindings, ..
        } if members.is_empty() && tagged_union_bindings.is_empty()));
        assert_eq!(suppressed.len(), 1);
    });
}

#[test]
fn enum_and_variant_flags_take_their_values_from_preload() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Enum_Type_Flags",
            &[("FLAGS", 0x1), ("SPECIFIED", 0x4)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Variant_Flags",
            &[("DISTINCT", 0x1), ("ISA", 0x2)],
        );
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::EnumFlags,
            qualified_name: "Modes".into(),
            source_fingerprint: 0,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.underlying = Some(u8_type);
        definition.specified = true;
        definition.enum_members = EnumMemberPublication::complete(EnumMemberBuilder::new());
        let modes = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let handle = types.intern(Type::Distinct {
            name: "Handle".into(),
            nominal_identity: crate::NominalDefinitionIdentity::fresh_private(),
            underlying: u8_type,
            variant_flags: Type::ISA_VARIANT,
        });
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let modes = infos.type_info(&mut construction, modes, &target).unwrap();
        let handle = infos.type_info(&mut construction, handle, &target).unwrap();
        assert!(matches!(
            infos.get(modes).unwrap().data,
            TypeInfoData::Enum {
                enum_type_flags: 0x5,
                ..
            }
        ));
        assert!(matches!(
            infos.get(handle).unwrap().data,
            TypeInfoData::Variant {
                variant_flags: 0x2,
                ..
            }
        ));
    });
}

#[test]
fn every_record_kind_publishes_as_a_listed_preload_record() {
    let kinds = [
        TypeInfoKind::Error,
        TypeInfoKind::Void,
        TypeInfoKind::Bool,
        TypeInfoKind::Integer,
        TypeInfoKind::Float,
        TypeInfoKind::String,
        TypeInfoKind::Type,
        TypeInfoKind::Any,
        TypeInfoKind::Code,
        TypeInfoKind::CodeNode,
        TypeInfoKind::Pointer,
        TypeInfoKind::Array,
        TypeInfoKind::Struct,
        TypeInfoKind::Enum,
        TypeInfoKind::EnumFlags,
        TypeInfoKind::Procedure,
        TypeInfoKind::Variant,
    ];
    let published = kinds
        .map(TypeInfoKind::record_name)
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        published,
        TYPE_INFO_RECORD_NAMES.into_iter().collect(),
        "the record list must name exactly the records the kinds publish as"
    );
}
