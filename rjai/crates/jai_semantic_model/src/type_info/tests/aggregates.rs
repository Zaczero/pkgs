use super::*;

#[test]
fn procedure_reflection_describes_member_of_binder_applied_receiver_without_layout() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Procedure.Flags",
            &[("IS_POLYMORPHIC", 1)],
        );
        let receiver = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Selector".into(),
            source_fingerprint: 0,
        });
        let binder = crate::GenericParameterId([0x81; 32]);
        let foreign = crate::GenericParameterId([0x82; 32]);
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let mut dependent_parameter = |identity| {
            let argument = types.intern(Type::Parameter {
                name: "T".into(),
                identity,
            });
            let application = types.intern(Type::Aggregate {
                definition: receiver,
                arguments: vec![AggregateArgument::Type(argument)],
            });
            types.intern(Type::DependentMember(
                crate::DependentTypeMember::for_application(application, "Selector(T)", vec![
                    "Element".into(),
                ])
                .unwrap(),
            ))
        };
        let selected = dependent_parameter(binder);
        let unowned = dependent_parameter(foreign);
        let mut procedure = |ty| {
            types.intern(Type::Procedure {
                parameters: vec![crate::ProcedureParameter {
                    name: Some("element".into()),
                    ty,
                    default_source: None,
                    using: false,
                    policy: crate::ProcedureParameterPolicy::Runtime,
                }],
                returns: Vec::new(),
                return_names: Vec::new(),
                directives: Default::default(),
                must_returns: Vec::new(),
                generic_parameters: vec![GenericParameter {
                    name: "T".into(),
                    origin: crate::GenericParameterOrigin::Named,
                    ty: Some(type_type),
                    restriction: None,
                    compile_time: true,
                    identity: Some(binder),
                    default: crate::GenericParameterDefault::Absent,
                }],
                calling_convention: crate::CallingConvention::Jai,
                context: true,
                variadic_parameter: None,
                specialization_key: Vec::new(),
            })
        };
        let owning_signature = procedure(selected);
        let unrelated_signature = procedure(unowned);
        let target = TargetSpec::linux_x86_64();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let mut infos = TypeInfoStore::new();

        assert!(matches!(
            infos.type_info(&mut construction, unrelated_signature, &target),
            Err(TypeInfoError::UnsupportedType(message)) if message.contains("unowned dependent member")
        ));
        let info = infos
            .type_info(&mut construction, owning_signature, &target)
            .unwrap();
        let TypeInfoData::Procedure { argument_types, .. } = &infos.get(info).unwrap().data else {
            panic!("expected procedure reflection");
        };
        let [parameter] = argument_types.as_slice() else {
            panic!("expected one parameter");
        };
        let parameter = infos.get(*parameter).unwrap();
        assert_eq!(parameter.kind, TypeInfoKind::PolymorphicVariable);
        assert_eq!(parameter.source.ty.type_id(), selected);
        assert_eq!(parameter.size, -1);
        let selected_type = construction.type_record(selected).unwrap();
        let Type::DependentMember(member) = selected_type.as_ref() else {
            panic!("expected dependent member type");
        };
        let crate::DependentTypeMemberBase::Application(application) = member.base() else {
            panic!("expected original receiver application");
        };
        let source = TypeInfoStore::source_data_projection_for_stores([&infos]).unwrap();
        let retained = source.records().type_record(*application).expect(
            "the source projection retains the original application without reflecting its layout",
        );
        assert!(Arc::ptr_eq(
            &retained,
            &construction.type_record(*application).unwrap()
        ));
    });
}

#[test]
fn open_type_pack_receipt_retains_nominal_identity_without_member_content() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut constants = ConstantInterner::new();
        let mut aggregates = AggregateStore::new();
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
            &[("NOT_INSTANTIABLE", 4), ("POLYMORPHIC", 0x100)],
        );
        let payload = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Payload".into(),
            source_fingerprint: 1,
        });
        let hidden = types.intern(Type::Aggregate {
            definition: payload,
            arguments: Vec::new(),
        });
        let pack = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Pack".into(),
            source_fingerprint: 2,
        });
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let declaration = aggregates.get_mut(pack).unwrap();
        declaration.variadic = true;
        let inferred = crate::GenericParameterId([3; 32]);
        let mark = crate::GenericParameterId([4; 32]);
        declaration.parameters.push(GenericParameter {
            name: "mark".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: Some(types.intern(Type::Parameter {
                name: "S".into(),
                identity: inferred,
            })),
            restriction: None,
            compile_time: true,
            identity: Some(mark),
            default: crate::GenericParameterDefault::Absent,
        });
        declaration.parameters.push(GenericParameter {
            name: "ts".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: Some(types.intern(Type::ArrayView { element: type_type })),
            restriction: None,
            compile_time: true,
            identity: Some(crate::GenericParameterId([1; 32])),
            default: crate::GenericParameterDefault::Absent,
        });
        declaration.parameters.push(GenericParameter {
            name: "S".into(),
            origin: crate::GenericParameterOrigin::ImplicitAggregate {
                occurrence: crate::ImplicitAggregateParameterOccurrence { parameter_index: 0 },
            },
            ty: Some(type_type),
            restriction: None,
            compile_time: true,
            identity: Some(inferred),
            default: crate::GenericParameterDefault::Absent,
        });
        assert_eq!(declaration.variadic_parameter_index(), Some(1));
        declaration.publish_test_fields(Vec::new());
        declaration.source_complete = true;
        let binder = types.intern(Type::Parameter {
            name: "T".into(),
            identity: crate::GenericParameterId([2; 32]),
        });
        let s16 = types.intern(Type::Primitive(PrimitiveType::S16));
        let applied = types.intern(Type::Aggregate {
            definition: pack,
            arguments: vec![
                AggregateArgument::Unfilled {
                    identity: mark,
                    ordinal: 0,
                },
                AggregateArgument::TypePack(Box::new([binder, hidden])),
                AggregateArgument::Type(s16),
            ],
        });
        let pointer = types.intern(Type::Pointer {
            pointee: applied,
            typed: true,
        });
        let target = TargetSpec::linux_x86_64();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut infos = TypeInfoStore::new();
        infos
            .type_info_with_applications(&mut stores, pointer, &target, &Default::default())
            .unwrap();
        let nested = infos.record_of(applied, &target).unwrap();
        let TypeInfoData::Struct {
            parameters,
            specified_parameters,
            constant_storage,
            ..
        } = &infos.get(nested).unwrap().data
        else {
            panic!("expected a partial application")
        };
        assert_eq!(parameters.len(), 2);
        assert_eq!(parameters[0].ty, infos.record_of(s16, &target).unwrap());
        assert_eq!(parameters[1].name, "ts");
        assert!(specified_parameters.is_empty());
        assert!(constant_storage.is_empty());
        let receipt = infos.semantic_receipt(nested, &target).unwrap();
        assert!(infos.record_of(hidden, &target).is_none());
        assert!(receipt.types().iter().any(|(id, _)| *id == hidden));
        assert!(receipt.types().iter().all(|(id, _)| *id != pointer));
        assert!(receipt.aggregates().iter().all(|(id, _)| *id != payload));
        stores
            .aggregates
            .get_mut(payload)
            .unwrap()
            .publish_test_fields(Vec::new());
        assert!(receipt.matches_builder(&stores.construction()));
        stores.aggregates.get_mut(payload).unwrap().source =
            Some(AggregateSourceId::new(7, TextRange::new(2, 4)));
        assert!(!receipt.matches_builder(&stores.construction()));
    });
}

#[test]
fn bare_and_specialized_aggregates_share_declared_parameter_source_identity() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let mut aggregates = AggregateStore::new();
        let base = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Box".into(),
            source_fingerprint: 0,
        });
        let type_identity = crate::GenericParameterId([0x11; 32]);
        let count_identity = crate::GenericParameterId([0x22; 32]);
        let definition = aggregates.get_mut(base).unwrap();
        definition.source_complete = true;
        definition.parameters = vec![
            GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: false,
                identity: Some(type_identity),
                default: crate::GenericParameterDefault::Absent,
            },
            GenericParameter {
                name: "N".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(s64),
                restriction: None,
                compile_time: true,
                identity: Some(count_identity),
                default: crate::GenericParameterDefault::Absent,
            },
        ];
        definition.publish_test_fields(vec![(
            "value".into(),
            crate::default_field(s32),
            Vec::new(),
        )]);
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("CONSTANT", 0x1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("NOT_INSTANTIABLE", 0x4), ("POLYMORPHIC", 0x100)],
        );
        let arguments = vec![
            AggregateArgument::Type(s32),
            normalized_integer_argument(&mut constants, s64, 3),
        ];
        let concrete = aggregates
            .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {})
            .unwrap();
        let concrete_type = types.intern(Type::Aggregate {
            definition: concrete,
            arguments,
        });
        let bare_type = types.intern(Type::Aggregate {
            definition: base,
            arguments: Vec::new(),
        });
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let partial_type = types.intern(Type::Aggregate {
            definition: base,
            arguments: vec![AggregateArgument::Type(s32), AggregateArgument::Unfilled {
                identity: count_identity,
                ordinal: 1,
            }],
        });
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let concrete_info = infos
            .type_info(&mut construction, concrete_type, &target)
            .unwrap();
        let TypeInfoData::Struct {
            specified_parameters,
            polymorph_source_struct,
            ..
        } = &infos.get(concrete_info).unwrap().data
        else {
            panic!("unexpected aggregate metadata")
        };
        let parameter_info = specified_parameters[0].ty;
        let source_info = *polymorph_source_struct;
        assert_eq!(specified_parameters.len(), 2);
        assert_eq!(specified_parameters[0].name, "T");
        assert_eq!(specified_parameters[0].flags, 0);
        assert_eq!(specified_parameters[0].offset_in_bytes, -1);
        assert_eq!(specified_parameters[1].name, "N");
        assert_eq!(
            specified_parameters[1].ty,
            infos.record_of(s64, &target).unwrap()
        );
        assert_eq!(specified_parameters[1].flags, 0x1);
        assert_eq!(specified_parameters[1].offset_in_bytes, -1);
        assert_eq!(
            infos.get(concrete_info).unwrap().name.as_deref(),
            Some("Box"),
            "an instance is named by its template, not by its internal key"
        );
        // The reference's source record: a name, `POLYMORPHIC`, and no size.
        let source = infos.get(source_info.unwrap()).unwrap();
        assert_eq!(source.name.as_deref(), Some("Box"));
        assert_eq!(source.size, -1);
        assert_eq!(source.align, 1);
        assert_eq!(source.source.ty.type_id(), bare_type);
        assert!(matches!(
            &source.data,
            TypeInfoData::Struct {
                nontextual_flags: 0x104,
                members,
                parameters,
                specified_parameters,
                constant_storage_size: 0,
                constant_storage,
                ..
            } if members.len() == 1
                && members[0].name == "value"
                && members[0].offset_in_bytes == -1
                && members[0].offset_into_constant_storage.is_none()
                && parameters.len() == 2
                && specified_parameters.is_empty()
                && constant_storage.is_empty()
        ));
        let TypeInfoData::Struct {
            parameters: source_parameters,
            ..
        } = &source.data
        else {
            panic!("unexpected source metadata")
        };
        assert_eq!(source_parameters[0].name, "T");
        assert_eq!(
            infos.get(source_parameters[0].ty).unwrap().kind,
            TypeInfoKind::Type
        );
        assert_eq!(source_parameters[1].name, "N");
        assert_eq!(
            infos.get(source_parameters[1].ty).unwrap().kind,
            TypeInfoKind::Integer
        );
        assert!(
            source_parameters.iter().all(|parameter| {
                parameter.offset_in_bytes == -1 && parameter.offset_into_constant_storage.is_none()
            }),
            "source parameters have no instance values"
        );
        // A type argument is a `Type` value, whatever type it names.
        assert_eq!(infos.get(parameter_info).unwrap().kind, TypeInfoKind::Type);
        let bare_info = infos
            .type_info(&mut construction, bare_type, &target)
            .unwrap();
        assert_eq!(bare_info, source_info.unwrap());
        assert!(infos.verify().is_ok());

        let mut bare_first_infos = TypeInfoStore::new();
        let bare_first_info = bare_first_infos
            .type_info(&mut construction, bare_type, &target)
            .unwrap();
        let instance_after_bare = bare_first_infos
            .type_info(&mut construction, concrete_type, &target)
            .unwrap();
        let TypeInfoData::Struct {
            polymorph_source_struct: Some(instance_source),
            ..
        } = &bare_first_infos.get(instance_after_bare).unwrap().data
        else {
            panic!("instance has no polymorph source record")
        };
        assert_eq!(*instance_source, bare_first_info);
        let partial_info = infos
            .type_info(&mut construction, partial_type, &target)
            .unwrap();
        let partial = infos.get(partial_info).unwrap();
        assert_eq!(partial.size, -1);
        let TypeInfoData::Struct {
            parameters,
            specified_parameters,
            polymorph_source_struct,
            nontextual_flags,
            alignment,
            ..
        } = &partial.data
        else {
            panic!("partial aggregate has struct Type_Info")
        };
        assert_eq!(*alignment, -1);
        assert_eq!(*nontextual_flags, 0x104);
        assert_eq!(parameters.len(), 1);
        assert_eq!(parameters[0].name, "N");
        assert_eq!(parameters[0].flags, 0x1);
        assert_eq!(specified_parameters.len(), 1);
        assert_eq!(specified_parameters[0].name, "T");
        assert_eq!(*polymorph_source_struct, source_info);
    });
}

#[test]
fn compile_time_struct_parameters_are_flagged_constant_not_as() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let mut aggregates = AggregateStore::new();
        let base = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Vector".into(),
            source_fingerprint: 0,
        });
        let inferred = crate::GenericParameterId([5; 32]);
        let definition = aggregates.get_mut(base).unwrap();
        definition.source_complete = true;
        definition.parameters = vec![
            GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: None,
                default: crate::GenericParameterDefault::Absent,
            },
            GenericParameter {
                name: "N".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(types.intern(Type::Parameter {
                    name: "S".into(),
                    identity: inferred,
                })),
                restriction: None,
                compile_time: true,
                identity: None,
                default: crate::GenericParameterDefault::Absent,
            },
            GenericParameter {
                name: "S".into(),
                origin: crate::GenericParameterOrigin::ImplicitAggregate {
                    occurrence: crate::ImplicitAggregateParameterOccurrence { parameter_index: 1 },
                },
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: Some(inferred),
                default: crate::GenericParameterDefault::Absent,
            },
        ];
        definition.publish_test_fields(vec![(
            "value".into(),
            crate::default_field(s32),
            Vec::new(),
        )]);
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("CONSTANT", 0x1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("NOT_INSTANTIABLE", 0x4), ("POLYMORPHIC", 0x100)],
        );
        let arguments = vec![
            AggregateArgument::Type(s32),
            normalized_integer_argument(&mut constants, s64, 3),
            AggregateArgument::Type(s64),
        ];
        let concrete = aggregates
            .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {})
            .unwrap();
        let concrete_type = types.intern(Type::Aggregate {
            definition: concrete,
            arguments,
        });
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let concrete_info = infos
            .type_info(
                &mut construction,
                concrete_type,
                &TargetSpec::linux_x86_64(),
            )
            .unwrap();
        let TypeInfoData::Struct {
            specified_parameters,
            constant_storage,
            ..
        } = &infos.get(concrete_info).unwrap().data
        else {
            panic!("unexpected aggregate metadata")
        };
        for parameter in specified_parameters {
            assert_eq!(
                parameter.flags, 0x1,
                "{} is a constant parameter, not an `#as` member",
                parameter.name
            );
            assert!(parameter.offset_into_constant_storage.is_some());
        }
        assert_eq!(specified_parameters.len(), 2);
        assert_eq!(
            specified_parameters[1].ty,
            infos.record_of(s64, &TargetSpec::linux_x86_64()).unwrap()
        );
        assert_eq!(constant_storage.len(), 2);
    });
}

#[test]
fn hides_procedure_member_type_info_as_an_untyped_pointer_without_changing_layout() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let procedure = types.intern(Type::Procedure {
            parameters: vec![crate::ProcedureParameter {
                name: Some("value".into()),
                ty: s32,
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            }],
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
        let mut aggregates = AggregateStore::new();
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Callbacks".into(),
            source_fingerprint: 0,
        });
        let callbacks = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.type_info_policy.procedures_are_void_pointers = true;
        definition.publish_test_fields(vec![(
            "callback".into(),
            crate::default_field(procedure),
            Vec::new(),
        )]);
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 0x8)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Textual_Flags",
            &[("TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS", 0x20)],
        );
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let info = infos
            .type_info(&mut construction, callbacks, &target)
            .unwrap();
        let TypeInfoData::Struct {
            members,
            textual_flags,
            ..
        } = &infos.get(info).unwrap().data
        else {
            panic!("unexpected Type_Info data")
        };
        assert_eq!(
            members[0].flags, 0x8,
            "procedure-with-void-pointer reflection must carry its public member flag"
        );
        assert_eq!(*textual_flags, 0x20);
        let TypeInfoData::Pointer { pointee, typed } = &infos.get(members[0].ty).unwrap().data
        else {
            panic!("procedure member was not reflected as a pointer")
        };
        assert!(!typed);
        assert!(matches!(
            infos.get(*pointee).unwrap().data,
            TypeInfoData::None
        ));
        assert_eq!(
            infos.get(info).unwrap().size,
            target.pointer_size().cast_signed()
        );
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn using_reflection_keeps_nested_members_on_their_record() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
        let s32_type = types.intern(Type::Primitive(PrimitiveType::S32));
        let s64_type = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("IMPORTED", 0x2), ("USING", 0x4)],
        );

        let nested = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Nested".into(),
            source_fingerprint: 0,
        });
        let nested_definition = aggregates.get_mut(nested).unwrap();
        nested_definition.source_complete = true;
        nested_definition.publish_test_fields(vec![
            plain_member("excluded", u8_type, None),
            plain_member("promoted", s64_type, None),
        ]);
        let nested_type = types.intern(Type::Aggregate {
            definition: nested,
            arguments: Vec::new(),
        });

        let outer = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Outer".into(),
            source_fingerprint: 0,
        });
        let outer_definition = aggregates.get_mut(outer).unwrap();
        outer_definition.source_complete = true;
        outer_definition.publish_test_fields(vec![
            plain_member("nested", nested_type, None),
            plain_member("tail", s32_type, None),
        ]);
        outer_definition.update_test_field("nested", |field| {
            field.exposure = crate::AggregateMemberExposure::Using {
                exclusions: BTreeSet::from(["excluded".to_owned()]),
            };
        });
        let outer_type = types.intern(Type::Aggregate {
            definition: outer,
            arguments: Vec::new(),
        });

        let mut infos = TypeInfoStore::new();
        let stores = crate::SemanticStoreOwner::from_fixture_stores(crate::SemanticSourceStores {
            types,
            aggregates,
            constants,
        });
        let mut construction = stores.construction();
        let info = infos
            .type_info(&mut construction, outer_type, &TargetSpec::linux_x86_64())
            .unwrap();
        let TypeInfoData::Struct { members, .. } = &infos.get(info).unwrap().data else {
            panic!("unexpected Type_Info data");
        };
        assert_eq!(
            members
                .iter()
                .map(|member| (member.name.as_str(), member.offset_in_bytes, member.flags,))
                .collect::<Vec<_>>(),
            [("nested", 0, 0x4), ("tail", 16, 0)]
        );
        assert_eq!(
            members[0].flags & 0x2,
            0,
            "using provenance is not IMPORTED"
        );
        let nested_info = infos
            .record_of(nested_type, &TargetSpec::linux_x86_64())
            .expect("nested Type_Info");
        let TypeInfoData::Struct {
            members: nested_members,
            ..
        } = &infos.get(nested_info).unwrap().data
        else {
            panic!("unexpected nested Type_Info data");
        };
        assert_eq!(
            nested_members
                .iter()
                .map(|member| (member.name.as_str(), member.offset_in_bytes))
                .collect::<Vec<_>>(),
            [("excluded", 0), ("promoted", 8)]
        );
        let nested_receipt = &infos.semantic_receipts[&(nested_info, TargetSpec::linux_x86_64())];
        assert!(
            nested_receipt
                .aggregates()
                .iter()
                .all(|(id, _)| *id == nested),
            "a nested descriptor must not depend on its enclosing aggregate"
        );
        drop(construction);
        let records = stores.records();
        records.aggregate_record(nested).unwrap();
        let inputs = records.input_receipt();
        let mut nested_draft = stores.edit_aggregate(nested, &inputs).unwrap();
        nested_draft
            .definition_mut()
            .update_test_field("promoted", |field| {
                field.ty = crate::FieldTypeSpec::Known(s64_type);
            });
        nested_draft.publish(inputs).unwrap();
        let records = stores.records();
        records.aggregate_record(outer).unwrap();
        let inputs = records.input_receipt();
        let mut outer_draft = stores.edit_aggregate(outer, &inputs).unwrap();
        outer_draft
            .definition_mut()
            .update_test_field("tail", |field| {
                field.ty = crate::FieldTypeSpec::Known(s64_type);
            });
        assert!(
            matches!(
                outer_draft.publish(inputs),
                Err(crate::AggregateWriteError::Internal { aggregate, .. }) if aggregate == outer
            ),
            "a completed parent cannot publish a different field type"
        );
        let mut construction = stores.construction();
        assert_eq!(
            infos
                .type_info(&mut construction, nested_type, &TargetSpec::linux_x86_64())
                .expect("equivalent nested records remain reusable after a refused parent edit"),
            nested_info
        );
        assert_eq!(
            infos
                .type_info(&mut construction, outer_type, &TargetSpec::linux_x86_64())
                .expect("refused edits preserve the parent's original descriptor"),
            info
        );
    });
}

#[test]
fn bare_and_partial_generic_reflection_keep_member_descriptions() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut constants = ConstantInterner::new();
        let mut aggregates = AggregateStore::new();
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let type_parameter = crate::GenericParameterId([0x51; 32]);
        let unfilled_parameter = crate::GenericParameterId([0x52; 32]);
        let type_binder = types.intern(Type::Parameter {
            name: "T".into(),
            identity: type_parameter,
        });
        let unfilled_binder = types.intern(Type::Parameter {
            name: "U".into(),
            identity: unfilled_parameter,
        });
        let aggregate = aggregates.declare(crate::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Pair".into(),
            source_fingerprint: 42,
        });
        let alias_value = constants.intern(ConstantValue::Type(type_binder));
        let alias_source = crate::AggregateSourceId::new(42, jai_base::TextRange::new(40, 45));
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.parameters = vec![
            GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: Some(type_parameter),
                default: crate::GenericParameterDefault::Absent,
            },
            GenericParameter {
                name: "U".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: Some(unfilled_parameter),
                default: crate::GenericParameterDefault::Absent,
            },
        ];
        definition.publish_test_fields(vec![
            ("left".into(), crate::default_field(type_binder), Vec::new()),
            (
                "right".into(),
                crate::default_field(unfilled_binder),
                Vec::new(),
            ),
        ]);
        let mut associated = MemberProductBuilder::new();
        associated
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source: alias_source,
                    range: jai_base::TextRange::new(40, 45),
                    ordinal: 0,
                },
                "Alias".into(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(type_type),
                    value: AggregateDeclarationValue::Constant(alias_value),
                },
            ))
            .expect("generic Type alias member");
        definition.set_associated_declarations(associated.finish());
        definition.interface_requirements =
            InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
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
            &[("NOT_INSTANTIABLE", 4), ("POLYMORPHIC", 0x100)],
        );
        let definition = aggregates.get(aggregate).unwrap();
        let unfilled = definition.parameters[1].identity.unwrap();
        let pair = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let target = TargetSpec::linux_x86_64();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let mut infos = TypeInfoStore::new();

        let bare = infos
            .type_info(&mut construction, pair, &target)
            .expect("bare generic description");
        let bare_record = infos.get(bare).unwrap();
        assert_eq!(bare_record.size, -1);
        let TypeInfoData::Struct {
            members,
            parameters,
            specified_parameters,
            alignment,
            constant_storage,
            constant_storage_size,
            ..
        } = &bare_record.data
        else {
            panic!("bare Pair has struct Type_Info")
        };
        assert_eq!(*alignment, -1);
        assert_eq!(members.len(), 3);
        assert_eq!(TypeInfoKind::PolymorphicVariable.tag(), Some(12));
        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["left", "right", "Alias"]
        );
        assert_eq!(parameters.len(), 2);
        assert!(specified_parameters.is_empty());
        assert_eq!(*constant_storage_size, 0);
        assert!(constant_storage.is_empty());
        for member in &members[..2] {
            assert_eq!(member.offset_in_bytes, -1);
            assert_eq!(
                infos.get(member.ty).map(|info| info.kind),
                Some(TypeInfoKind::PolymorphicVariable)
            );
        }
        assert_eq!(
            infos.get(members[2].ty).map(|info| info.kind),
            Some(TypeInfoKind::Type)
        );
        assert_eq!(members[2].offset_in_bytes, -1);
        assert_eq!(members[2].offset_into_constant_storage, None);

        let partial = construction.intern_type(Type::Aggregate {
            definition: aggregate,
            arguments: vec![AggregateArgument::Type(s32), AggregateArgument::Unfilled {
                identity: unfilled,
                ordinal: 1,
            }],
        });
        let partial_info = infos
            .type_info(&mut construction, partial, &target)
            .expect("partial generic description");
        let partial_record = infos.get(partial_info).unwrap();
        assert_eq!(partial_record.size, -1);
        let TypeInfoData::Struct {
            members,
            parameters,
            specified_parameters,
            alignment,
            constant_storage_size,
            constant_storage,
            ..
        } = &partial_record.data
        else {
            panic!("partial Pair has struct Type_Info")
        };
        assert_eq!(*alignment, -1);
        assert_eq!(parameters.len(), 1);
        assert_eq!(specified_parameters.len(), 1);
        assert_eq!(*constant_storage_size, 16);
        assert_eq!(members[0].offset_in_bytes, -1);
        assert_eq!(members[1].offset_in_bytes, -1);
        assert_eq!(
            infos.get(members[0].ty).map(|info| info.kind),
            Some(TypeInfoKind::Integer)
        );
        assert_eq!(
            infos.get(members[1].ty).map(|info| info.kind),
            Some(TypeInfoKind::PolymorphicVariable)
        );
        assert_eq!(
            infos.get(members[2].ty).map(|info| info.kind),
            Some(TypeInfoKind::Type)
        );
        assert_eq!(members[2].offset_into_constant_storage, Some(8));
        assert_eq!(constant_storage.len(), 2);
        assert!(matches!(
            &constant_storage[1].value,
            TypeInfoConstant::Type(type_info)
                if infos.get(*type_info).is_some_and(|info| info.size == 4)
        ));

        let mut hidden = aggregates.get(aggregate).unwrap().as_ref().clone();
        hidden.type_info_policy.none = true;
        aggregates.restore(aggregate, Arc::new(hidden));
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Textual_Flags",
            &[("TYPE_INFO_NONE", 8)],
        );
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut suppressed = TypeInfoStore::new();
        let hidden = suppressed
            .type_info(&mut stores.construction(), pair, &target)
            .unwrap();
        let hidden = suppressed.get(hidden).unwrap();
        assert_eq!(hidden.name.as_deref(), Some("Pair"));
        assert_eq!(hidden.size, -1);
        assert!(matches!(&hidden.data, TypeInfoData::Struct {
            textual_flags: 8, members, parameters, specified_parameters, constant_storage, ..
        } if members.is_empty() && parameters.is_empty() && specified_parameters.is_empty() && constant_storage.is_empty()));
        assert_eq!(suppressed.len(), 1);
    });
}

#[test]
fn partial_generic_reflection_keeps_composite_member_caches_application_specific() {
    jai_base::run_on_compiler_stack(|| {
        fn assert_partial_members(
            infos: &TypeInfoStore,
            info: TypeInfoId,
            expected_integer_size: Option<i64>,
        ) {
            let TypeInfoData::Struct { members, .. } = &infos.get(info).unwrap().data else {
                panic!("Pair has a struct Type_Info record");
            };
            assert_eq!(members.len(), 5);
            assert_eq!(
                members
                    .iter()
                    .map(|member| member.name.as_str())
                    .collect::<Vec<_>>(),
                ["left", "right", "pointer", "view", "fixed"]
            );
            let expected_kind = expected_integer_size
                .map_or(TypeInfoKind::PolymorphicVariable, |_| TypeInfoKind::Integer);
            let left = infos.get(members[0].ty).unwrap();
            assert_eq!(left.kind, expected_kind);
            if let Some(size) = expected_integer_size {
                assert_eq!(left.size, size);
            }
            assert_eq!(
                infos.get(members[1].ty).unwrap().kind,
                TypeInfoKind::PolymorphicVariable
            );
            let TypeInfoData::Pointer { pointee, typed } = &infos.get(members[2].ty).unwrap().data
            else {
                panic!("pointer member has pointer Type_Info");
            };
            assert!(*typed);
            let pointee = infos.get(*pointee).unwrap();
            assert_eq!(pointee.kind, expected_kind);
            if let Some(size) = expected_integer_size {
                assert_eq!(pointee.size, size);
            }
            let TypeInfoData::Array {
                element_type,
                count,
                array_kind,
            } = &infos.get(members[3].ty).unwrap().data
            else {
                panic!("view member has array Type_Info");
            };
            assert_eq!(*array_kind, TypeInfoArrayKind::View);
            assert_eq!(*count, None);
            let element = infos.get(*element_type).unwrap();
            assert_eq!(element.kind, expected_kind);
            if let Some(size) = expected_integer_size {
                assert_eq!(element.size, size);
            }
            let TypeInfoData::Array {
                element_type,
                count,
                array_kind,
            } = &infos.get(members[4].ty).unwrap().data
            else {
                panic!("fixed-array member has array Type_Info");
            };
            assert_eq!(*array_kind, TypeInfoArrayKind::Fixed);
            assert_eq!(*count, Some(4));
            let element = infos.get(*element_type).unwrap();
            assert_eq!(element.kind, expected_kind);
            if let Some(size) = expected_integer_size {
                assert_eq!(element.size, size);
            }
        }

        let mut types = TypeInterner::new();
        let mut constants = ConstantInterner::new();
        let mut aggregates = AggregateStore::new();
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let type_parameter = crate::GenericParameterId([0x53; 32]);
        let unfilled_parameter = crate::GenericParameterId([0x54; 32]);
        let type_binder = types.intern(Type::Parameter {
            name: "T".into(),
            identity: type_parameter,
        });
        let unfilled_binder = types.intern(Type::Parameter {
            name: "U".into(),
            identity: unfilled_parameter,
        });
        let pointer_to_t = types.intern(Type::Pointer {
            pointee: type_binder,
            typed: true,
        });
        let view_of_t = types.intern(Type::ArrayView {
            element: type_binder,
        });
        let fixed_array_of_t = types.intern(Type::FixedArray {
            element: type_binder,
            length: 4,
        });
        let aggregate = aggregates.declare(crate::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Partial_Composite_Pair".into(),
            source_fingerprint: 43,
        });
        let definition = aggregates.get_mut(aggregate).unwrap();
        definition.source_complete = true;
        definition.parameters = vec![
            GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: Some(type_parameter),
                default: crate::GenericParameterDefault::Absent,
            },
            GenericParameter {
                name: "U".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: true,
                identity: Some(unfilled_parameter),
                default: crate::GenericParameterDefault::Absent,
            },
        ];
        definition.publish_test_fields(vec![
            ("left".into(), crate::default_field(type_binder), Vec::new()),
            (
                "right".into(),
                crate::default_field(unfilled_binder),
                Vec::new(),
            ),
            (
                "pointer".into(),
                crate::default_field(pointer_to_t),
                Vec::new(),
            ),
            ("view".into(), crate::default_field(view_of_t), Vec::new()),
            (
                "fixed".into(),
                crate::default_field(fixed_array_of_t),
                Vec::new(),
            ),
        ]);
        definition.interface_requirements =
            InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Type_Info_Struct_Member.Flags",
            &[("CONSTANT", 0x1)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[("NOT_INSTANTIABLE", 0x4), ("POLYMORPHIC", 0x100)],
        );
        let bare_type = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let partial_s32_type = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: vec![AggregateArgument::Type(s32), AggregateArgument::Unfilled {
                identity: unfilled_parameter,
                ordinal: 1,
            }],
        });
        let partial_s64_type = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: vec![AggregateArgument::Type(s64), AggregateArgument::Unfilled {
                identity: unfilled_parameter,
                ordinal: 1,
            }],
        });
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let target = TargetSpec::linux_x86_64();

        let mut partial_first = TypeInfoStore::new();
        let partial_s32 = partial_first
            .type_info(&mut construction, partial_s32_type, &target)
            .expect("s32 partial Pair");
        assert_partial_members(&partial_first, partial_s32, Some(4));
        let bare = partial_first
            .type_info(&mut construction, bare_type, &target)
            .expect("bare Pair after a partial request");
        assert_partial_members(&partial_first, bare, None);
        let partial_s64 = partial_first
            .type_info(&mut construction, partial_s64_type, &target)
            .expect("s64 partial Pair after the s32 partial request");
        assert_partial_members(&partial_first, partial_s64, Some(8));

        let mut bare_first = TypeInfoStore::new();
        let bare = bare_first
            .type_info(&mut construction, bare_type, &target)
            .expect("bare Pair first");
        assert_partial_members(&bare_first, bare, None);
        let partial_s32 = bare_first
            .type_info(&mut construction, partial_s32_type, &target)
            .expect("s32 partial Pair after bare");
        assert_partial_members(&bare_first, partial_s32, Some(4));
        let partial_s64 = bare_first
            .type_info(&mut construction, partial_s64_type, &target)
            .expect("s64 partial Pair after the s32 partial request");
        assert_partial_members(&bare_first, partial_s64, Some(8));
    });
}
