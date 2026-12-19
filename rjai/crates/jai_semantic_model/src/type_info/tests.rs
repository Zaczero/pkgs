use jai_base::TextRange;
use num_bigint::BigInt;

use super::*;
use crate::test_support::synthetic_compiler_owned_enum_member;
use crate::{
    AggregateArgument, AggregateBodyMemberRecord, AggregateDeclaration, AggregateDeclarationValue,
    AggregateKey, AggregateKind, AggregateMemberId, AggregateMemberLayout, AggregateMemberRecord,
    AggregateSourceId, AggregateStore, ConstId, ConstantInterner, ConstantOrigin, ConstantValue,
    EnumMemberBuilder, EnumMemberPublication, GenericParameter, InterfaceMemberPublication,
    MemberProductBuilder, PrimitiveType, SemanticSourceStores, SemanticStoresBuilder, Type,
    TypeInterner, UnionTag,
};
mod aggregates;
mod descriptions;
mod emitted_handle;
mod flags;
mod targets;

#[test]
fn type_info_stack_termination_does_not_publish_a_record() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let mut construction = owner.construction();
        let ty = construction.intern_type(Type::Primitive(PrimitiveType::S32));
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();

        jai_base::initialize_stack_floor_with_size(0);
        let result = infos.type_info(&mut construction, ty, &target);
        jai_base::initialize_stack_floor();
        assert_eq!(result, Err(TypeInfoError::StackExhausted));
        assert!(infos.record_of(ty, &target).is_none());

        infos
            .type_info(&mut construction, ty, &target)
            .expect("retry");
        assert!(infos.record_of(ty, &target).is_some());
    });
}

#[test]
fn consuming_freeze_moves_owned_descriptor_payloads_and_preserves_receipts() {
    let owner = crate::SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let ty = construction.intern_type(Type::Primitive(PrimitiveType::S32));
    let target = TargetSpec::linux_x86_64();
    let mut infos = TypeInfoStore::new();
    let id = infos.type_info(&mut construction, ty, &target).unwrap();
    Arc::make_mut(&mut infos.infos)[0]
        .notes
        .push("retained note".into());
    let payload = infos.get(id).unwrap().notes.as_ptr();
    let identity = infos.identity();
    // Freezing a snapshot cannot take its still-live sibling's payload.
    let snapshot = infos.clone().into_frozen();
    let graph = infos.into_frozen();
    assert!(Arc::ptr_eq(&identity, &graph.identity()));
    assert_eq!(graph.get(id), snapshot.get(id));
    assert_eq!(graph.get(id).unwrap().notes.as_ptr(), payload);
    assert_eq!(graph.semantic_receipt(id, &target).unwrap().root_type(), ty);
    assert_eq!(graph.generation_inputs(id), snapshot.generation_inputs(id));
}

#[test]
fn selected_type_info_source_does_not_require_unrelated_receipts() {
    let owner = crate::SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let selected = construction.intern_type(Type::Primitive(PrimitiveType::S32));
    let unrelated = construction.intern_type(Type::Primitive(PrimitiveType::U8));
    let target = TargetSpec::linux_x86_64();
    let mut infos = TypeInfoStore::new();
    let selected_id = infos
        .type_info(&mut construction, selected, &target)
        .unwrap();
    let unrelated_id = infos
        .type_info(&mut construction, unrelated, &target)
        .unwrap();
    let mut graph = TypeInfoGraph::from(infos);
    graph
        .semantic_receipts
        .retain(|(id, _), _| *id != unrelated_id);

    let selected_data = graph
        .selected_source_data_projection(selected_id)
        .unwrap()
        .expect("the selected record is present");
    assert_eq!(
        selected_data.records().type_reference(selected),
        construction.records().type_reference(selected)
    );
    assert!(graph.source_data_projection().is_err());
}

fn normalized_integer_argument(
    constants: &mut ConstantInterner,
    ty: TypeId,
    value: i64,
) -> AggregateArgument {
    let domain = crate::ValueKeyDomain {
        universe: crate::SemanticUniverseId::fresh(),
        target: crate::TargetSpec::of(crate::Target::LinuxX64),
    };
    AggregateArgument::Value(crate::NormalizedSubstitutionValue::from_normalized_input(
        std::sync::Arc::new(crate::NormalizedValueKey {
            domain,
            ty,
            storage: crate::StorageValueKey::new(
                [crate::StorageKeyRun::Bytes(value.to_le_bytes().to_vec())],
                &[],
            )
            .unwrap(),
        }),
        crate::SubstitutionRepresentation::Constant(
            constants.intern(ConstantValue::Integer(BigInt::from(value))),
        ),
    ))
}

/// Declare the Preload flags enum `name` with the given member values, the
/// way the seeded Preload module publishes it. Tests pick values unlike any
/// real declaration so a record can only match by reading this one.
fn declare_flags(
    aggregates: &mut AggregateStore,
    types: &mut TypeInterner,
    constants: &mut ConstantInterner,
    name: &str,
    members: &[(&str, u64)],
) {
    let underlying = types.intern(Type::Primitive(PrimitiveType::U32));
    let (owner_name, enum_name) = name
        .rsplit_once('.')
        .map_or((None, name), |(owner, nested)| (Some(owner), nested));
    let aggregate = aggregates.declare(AggregateKey {
        kind: AggregateKind::EnumFlags,
        qualified_name: owner_name
            .map(|owner| format!("{owner}::{enum_name}"))
            .unwrap_or_else(|| enum_name.into()),
        source_fingerprint: 0,
    });
    let definition = aggregates.get_mut(aggregate).unwrap();
    definition.underlying = Some(underlying);
    definition.source_complete = true;
    let source = AggregateSourceId::new(u64::from(aggregate.0), TextRange::new(0, 1));
    let mut enum_values = EnumMemberBuilder::new();
    for (ordinal, (member, value)) in members.iter().enumerate() {
        let value = constants.intern(ConstantValue::Integer(BigInt::from(*value)));
        enum_values
            .push(synthetic_compiler_owned_enum_member(
                source,
                ordinal as u32,
                *member,
                value,
            ))
            .unwrap();
    }
    definition.set_associated_declarations(MemberProductBuilder::new().finish());
    definition.interface_requirements =
        InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    definition.enum_members = EnumMemberPublication::complete(enum_values);
    if let Some(owner_name) = owner_name {
        let owner = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: owner_name.into(),
            source_fingerprint: 0,
        });
        let nested_type = types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        let mut associated = MemberProductBuilder::new();
        associated
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source: AggregateSourceId::new(1, jai_base::TextRange::new(0, 1)),
                    range: jai_base::TextRange::new(0, 1),
                    ordinal: 0,
                },
                enum_name.into(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(nested_type),
                    value: AggregateDeclarationValue::NonConstant,
                },
            ))
            .expect("associated declaration");
        let mut owner_definition = aggregates.get(owner).unwrap().as_ref().clone();
        owner_definition.set_associated_declarations(associated.finish());
        owner_definition.interface_requirements =
            InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
        aggregates.restore(owner, Arc::new(owner_definition));
    }
}

fn builder_for_test(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
) -> SemanticStoresBuilder {
    SemanticStoresBuilder::from_stores_for_test(SemanticSourceStores {
        types: types.clone(),
        constants: constants.clone(),
        aggregates: aggregates.clone(),
    })
}

#[test]
fn reflection_records_retain_their_semantic_owner_and_described_target() {
    jai_base::run_on_compiler_stack(|| {
        let original = crate::SemanticStoreOwner::new();
        let foreign = crate::SemanticStoreOwner::new();
        let mut construction = original.construction();
        let ty = construction.intern_type(Type::Primitive(PrimitiveType::S32));
        let mut other = foreign.construction();
        let foreign_ty = other.intern_type(Type::Primitive(PrimitiveType::S32));
        assert_eq!(ty, foreign_ty);
        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        let id = infos.type_info(&mut construction, ty, &target).unwrap();
        let source = infos.get(id).unwrap().source;
        assert_eq!(source.ty, original.records().type_reference(ty).unwrap());
        assert_eq!(source.target, target);
        let before = infos.clone();
        assert!(matches!(
            infos.type_info(&mut other, foreign_ty, &target),
            Err(TypeInfoError::DifferentSourceOwner { expected, actual })
                if expected == original.owner_id() && actual == foreign.owner_id(),
        ));
        assert_eq!(infos.get(id), before.get(id));
        assert_eq!(infos.type_info(&mut construction, ty, &target).unwrap(), id);
    });
}

#[test]
fn captured_metadata_retains_records_and_lookups_across_generation_and_truncation() {
    let owner = crate::SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let u16_type = construction.intern_type(Type::Primitive(PrimitiveType::U16));
    let s64_type = construction.intern_type(Type::Primitive(PrimitiveType::S64));
    let target = TargetSpec::linux_x86_64();
    let mut infos = TypeInfoStore::new();
    let first = infos
        .type_info(&mut construction, u16_type, &target)
        .unwrap();
    let captured = infos.clone();
    let second = infos
        .type_info(&mut construction, s64_type, &target)
        .unwrap();
    assert_eq!(captured.get(first).unwrap().size, 2);
    assert!(captured.get(second).is_none());
    assert_eq!(captured.record_of(u16_type, &target), Some(first));
    assert_eq!(captured.record_of(s64_type, &target), None);
    let grown = infos.clone();
    infos.truncate(captured.len());
    assert_eq!(grown.get(second).unwrap().size, 8);
    assert_eq!(grown.record_of(s64_type, &target), Some(second));
    assert!(infos.get(second).is_none());
    assert_eq!(infos.record_of(s64_type, &target), None);
    assert!(Arc::ptr_eq(&captured.identity(), &infos.identity()));
    captured.verify().unwrap();
    grown.verify().unwrap();
    infos.verify().unwrap();
}

#[test]
fn associated_constant_storage_aligns_after_instantiated_parameter_values() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
        let bool_type = types.intern(Type::Primitive(PrimitiveType::Bool));
        let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Aligned".into(),
            source_fingerprint: 1,
        });
        let type_parameter = crate::GenericParameterId([0x31; 32]);
        let flag_parameter = crate::GenericParameterId([0x32; 32]);
        let source = AggregateSourceId::new(2, TextRange::new(0, 40));
        let type_binder = types.intern(Type::Parameter {
            name: "T".into(),
            identity: type_parameter,
        });
        let element_value = constants.intern(ConstantValue::Type(type_binder));
        let count = constants.intern(ConstantValue::Integer(BigInt::from(0x1337)));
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
                name: "Tag".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: Some(bool_type),
                restriction: None,
                compile_time: true,
                identity: Some(flag_parameter),
                default: crate::GenericParameterDefault::Absent,
            },
        ];
        definition.publish_test_fields(Vec::new());
        let mut associated = MemberProductBuilder::new();
        associated
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range: TextRange::new(10, 16),
                    ordinal: 0,
                },
                "Element".into(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(type_binder),
                    value: AggregateDeclarationValue::Constant(element_value),
                },
            ))
            .unwrap();
        associated
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range: TextRange::new(18, 27),
                    ordinal: 1,
                },
                "Count".into(),
                AggregateDeclaration {
                    ty: crate::AggregateDeclarationType::Final(s64),
                    value: AggregateDeclarationValue::Constant(count),
                },
            ))
            .unwrap();
        definition.set_associated_declarations(associated.finish());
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
            &[
                ("NOT_INSTANTIABLE", 0x4),
                ("ALL_MEMBERS_UNINITIALIZED", 0x40),
                ("POLYMORPHIC", 0x100),
            ],
        );
        let domain = crate::ValueKeyDomain {
            universe: crate::SemanticUniverseId::fresh(),
            target: crate::TargetSpec::of(crate::Target::LinuxX64),
        };
        let mut flag = |value: bool| {
            AggregateArgument::Value(crate::NormalizedSubstitutionValue::from_normalized_input(
                std::sync::Arc::new(crate::NormalizedValueKey {
                    domain,
                    ty: bool_type,
                    storage: crate::StorageValueKey::new(
                        [crate::StorageKeyRun::Bytes(vec![u8::from(value)])],
                        &[],
                    )
                    .unwrap(),
                }),
                crate::SubstitutionRepresentation::Constant(
                    constants.intern(ConstantValue::Bool(value)),
                ),
            ))
        };
        let first_arguments = vec![AggregateArgument::Type(s32), flag(true)];
        let second_arguments = vec![AggregateArgument::Type(s64), flag(false)];
        let first_instance = aggregates
            .instantiate(
                aggregate,
                &first_arguments,
                &mut types,
                &mut constants,
                |builder, _, constants| {
                    let ty = s32;
                    let id = builder
                        .definition()
                        .associated_declaration_record_named("Element")
                        .unwrap()
                        .unwrap()
                        .identity;
                    assert!(builder.set_associated_value(
                        id,
                        type_type,
                        constants.intern(ConstantValue::Type(ty))
                    ));
                },
            )
            .expect("first generic instance");
        let second_instance = aggregates
            .instantiate(
                aggregate,
                &second_arguments,
                &mut types,
                &mut constants,
                |builder, _, constants| {
                    let ty = s64;
                    let id = builder
                        .definition()
                        .associated_declaration_record_named("Element")
                        .unwrap()
                        .unwrap()
                        .identity;
                    assert!(builder.set_associated_value(
                        id,
                        type_type,
                        constants.intern(ConstantValue::Type(ty))
                    ));
                },
            )
            .expect("second generic instance");
        let instances = [
            (
                types.intern(Type::Aggregate {
                    definition: first_instance,
                    arguments: first_arguments,
                }),
                s32,
                true,
            ),
            (
                types.intern(Type::Aggregate {
                    definition: second_instance,
                    arguments: second_arguments,
                }),
                s64,
                false,
            ),
        ];
        let mut infos = TypeInfoStore::new();
        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        for (aggregate_type, expected_type, expected_tag) in instances {
            let info = infos
                .type_info(
                    &mut construction,
                    aggregate_type,
                    &TargetSpec::linux_x86_64(),
                )
                .unwrap();
            let TypeInfoData::Struct {
                members,
                specified_parameters,
                constant_storage_size,
                constant_storage,
                ..
            } = &infos.get(info).unwrap().data
            else {
                panic!("expected Aligned struct Type_Info")
            };
            assert_eq!(
                specified_parameters
                    .iter()
                    .map(|parameter| parameter.name.as_str())
                    .collect::<Vec<_>>(),
                ["T", "Tag"]
            );
            assert_eq!(
                members
                    .iter()
                    .map(|member| member.name.as_str())
                    .collect::<Vec<_>>(),
                ["Element", "Count"]
            );
            assert_eq!(members[0].offset_into_constant_storage, Some(16));
            assert_eq!(members[1].offset_into_constant_storage, Some(24));
            assert_eq!(*constant_storage_size, 32);
            assert_eq!(
                constant_storage
                    .iter()
                    .map(|entry| (entry.offset, entry.size))
                    .collect::<Vec<_>>(),
                [(0, 8), (8, 1), (16, 8), (24, 8)]
            );
            let reflected_parameter_type = match &constant_storage[0].value {
                TypeInfoConstant::Type(type_info) => *type_info,
                other => panic!("T parameter storage contains a Type value: {other:?}"),
            };
            assert_eq!(
                infos
                    .get(reflected_parameter_type)
                    .expect("T parameter Type_Info")
                    .source
                    .ty
                    .type_id(),
                expected_type
            );
            assert!(matches!(
                &constant_storage[1].value,
                TypeInfoConstant::Value(ConstantValue::Bool(value)) if *value == expected_tag
            ));
            assert!(matches!(
                &constant_storage[2].value,
                TypeInfoConstant::Type(type_info) if *type_info == reflected_parameter_type
            ));
            assert!(matches!(
                &constant_storage[3].value,
                TypeInfoConstant::Value(ConstantValue::Integer(value))
                    if value == &BigInt::from(0x1337)
            ));
        }
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn reflects_associated_declarations_in_source_order_with_their_constant_values() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let type_type = owner.intern_type(Type::Primitive(PrimitiveType::Type));
        let untyped = owner.intern_type(Type::UntypedInteger);
        let proc = crate::test_support::procedure_type(
            &mut owner.write().fixture_stores_mut().types,
            Some(("value", PrimitiveType::S32)),
            PrimitiveType::S32,
        );
        let (child_definition, child_type_id) = reflection_struct(&owner, "Outer", &[
            ("value", FixtureMember::Field(scalar, false)),
            (
                "Child_Count",
                FixtureMember::Constant(
                    untyped,
                    owner.intern_constant(ConstantValue::Integer(0x2468.into())),
                ),
            ),
        ]);
        let (definition, type_id) = reflection_struct(&owner, "Mixed", &[
            ("first", FixtureMember::Field(scalar, false)),
            (
                "Alias",
                FixtureMember::Constant(
                    type_type,
                    owner.intern_constant(ConstantValue::Type(child_type_id)),
                ),
            ),
            ("outer", FixtureMember::Field(child_type_id, true)),
            (
                "Count",
                FixtureMember::Constant(
                    untyped,
                    owner.intern_constant(ConstantValue::Integer(0x1337.into())),
                ),
            ),
            (
                "Callback",
                FixtureMember::Constant(
                    type_type,
                    owner.intern_constant(ConstantValue::Type(proc)),
                ),
            ),
        ]);
        let mut stores = owner.snapshot().builder();
        let source_stores = &mut *stores;
        for (name, flags) in [
            (
                "Type_Info_Struct_Member.Flags",
                &[
                    ("CONSTANT", 0x1),
                    ("IMPORTED", 0x2),
                    ("USING", 0x4),
                    ("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 0x8),
                    ("AS", 0x10),
                    ("OVERLAY", 0x20),
                ][..],
            ),
            (
                "Type_Info_Procedure.Flags",
                &[
                    ("HAS_NO_CONTEXT", 0x1),
                    ("IS_C_CALL", 0x2),
                    ("IS_SYMMETRIC", 0x4),
                ][..],
            ),
            (
                "Struct_Status_Flags",
                &[("INCOMPLETE", 0x1), ("LOCAL", 0x4)][..],
            ),
            (
                "Struct_Nontextual_Flags",
                &[
                    ("NOT_INSTANTIABLE", 0x4),
                    ("ALL_MEMBERS_UNINITIALIZED", 0x40),
                    ("POLYMORPHIC", 0x100),
                ][..],
            ),
            (
                "Struct_Textual_Flags",
                &[
                    ("FOREIGN", 0x1),
                    ("UNION", 0x2),
                    ("NO_PADDING", 0x4),
                    ("TYPE_INFO_NONE", 0x8),
                    ("TYPE_INFO_NO_SIZE_COMPLAINT", 0x10),
                    ("TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS", 0x20),
                    ("UNION_IS_TAGGED", 0x40),
                ][..],
            ),
            ("Enum_Status_Flags", &[("INCOMPLETE", 0x1)][..]),
            (
                "Enum_Type_Flags",
                &[("FLAGS", 0x1), ("COMPLETE", 0x2), ("SPECIFIED", 0x4)][..],
            ),
        ] {
            declare_flags(
                &mut source_stores.aggregates,
                &mut source_stores.types,
                &mut source_stores.constants,
                name,
                flags,
            );
        }
        let untyped_integer = source_stores.types.intern(Type::UntypedInteger);
        let s64 = source_stores
            .types
            .intern(Type::Primitive(PrimitiveType::S64));
        let count_value = source_stores
            .constants
            .intern(ConstantValue::Integer(BigInt::from(0x1337)));
        let child_count_value = source_stores
            .constants
            .intern(ConstantValue::Integer(BigInt::from(0x2468)));
        let count_member = source_stores
            .aggregates
            .get(definition)
            .expect("Mixed definition")
            .associated_declaration_record_named("Count")
            .expect("associated declaration product")
            .expect("Count declaration")
            .clone();
        let child_count_member = source_stores
            .aggregates
            .get(child_definition)
            .expect("Outer definition")
            .associated_declaration_record_named("Child_Count")
            .expect("associated declaration product")
            .expect("Child_Count declaration")
            .clone();
        let parent_source = crate::AggregateMemberSource {
            logical: crate::test_support::declaration_issuer(
                jai_base::UnitId(44),
                jai_base::FileId(44),
            )
            .issue()
            .unwrap(),
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(44)),
            file: jai_base::FileId(44),
            revision: jai_base::SourceRevision(3),
            declaration: crate::SourceDeclarationOwner(2),
            occurrence: None,
        };
        let child_source = crate::AggregateMemberSource {
            logical: crate::test_support::declaration_issuer(
                jai_base::UnitId(45),
                jai_base::FileId(45),
            )
            .issue()
            .unwrap(),
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(45)),
            file: jai_base::FileId(45),
            revision: jai_base::SourceRevision(4),
            declaration: crate::SourceDeclarationOwner(3),
            occurrence: None,
        };
        for (aggregate, target, source, ty, fingerprint) in [
            (
                child_definition,
                child_count_member.identity,
                child_source.clone(),
                s64,
                [45; 32],
            ),
            (
                definition,
                count_member.identity,
                parent_source.clone(),
                untyped_integer,
                [44; 32],
            ),
        ] {
            let existing_members = source_stores
                .aggregates
                .get(aggregate)
                .expect("source aggregate")
                .associated_declarations()
                .expect("associated declaration product");
            let mut associated = MemberProductBuilder::new();
            for member in existing_members.iter() {
                let member = if member.identity == target {
                    AggregateMemberRecord::authored(
                        member.identity,
                        member.name.clone(),
                        crate::AggregateMemberSourceSite::Source(source.clone()),
                        crate::AggregateMemberAccessPolicy::Lexical(crate::AggregateMemberAccess {
                            visibility: crate::AggregateMemberVisibility::Module,
                            origin: crate::MemberAccessOrigin::Instance {
                                physical: jai_base::UnitFingerprint(fingerprint),
                                module_root: jai_base::ModuleRootFingerprint(fingerprint),
                            },
                        }),
                        member.notes.clone(),
                        AggregateDeclaration {
                            ty: crate::AggregateDeclarationType::Final(ty),
                            value: AggregateDeclarationValue::OwnedConstant,
                        },
                    )
                } else {
                    member.clone()
                };
                associated
                    .push(member)
                    .expect("preserved associated member");
            }
            let mut adapted = source_stores
                .aggregates
                .get(aggregate)
                .unwrap()
                .as_ref()
                .clone();
            adapted.set_associated_declarations(associated.finish());
            source_stores
                .aggregates
                .restore(aggregate, Arc::new(adapted));
        }
        let mut construction = stores.construction();
        let _ = construction.finalized_aggregate_record(definition);
        let _ = construction.finalized_aggregate_record(child_definition);
        let _ = construction.type_record(s64);
        let _ = construction.type_record(child_type_id);
        let _ = construction.constant_record(count_value);
        let _ = construction.constant_record(child_count_value);
        let child_receipt = construction
            .records()
            .selected_values([s64], [child_count_value])
            .expect("child associated declaration receipt");
        let parent_receipt = construction
            .records()
            .selected_values([untyped_integer], [count_value])
            .expect("parent associated declaration receipt");
        let child_provider = crate::ExecutableProviderDeclaration {
            source: crate::ExecutableSourceIdentity {
                owner: child_source
                    .owner
                    .map_instance(|unit| jai_base::InstanceSourceOwner {
                        unit,
                        instance: jai_base::UnitInstanceFingerprint([45; 32]),
                    }),
                revision: child_source.revision,
            },
            declaration_slot: child_source.declaration.0,
            declaration_fingerprint: [46; 32],
        };
        let parent_provider = crate::ExecutableProviderDeclaration {
            source: crate::ExecutableSourceIdentity {
                owner: parent_source
                    .owner
                    .map_instance(|unit| jai_base::InstanceSourceOwner {
                        unit,
                        instance: jai_base::UnitInstanceFingerprint([41; 32]),
                    }),
                revision: parent_source.revision,
            },
            declaration_slot: parent_source.declaration.0,
            declaration_fingerprint: [42; 32],
        };
        let mut inputs = TypeInfoGenerationInputs::default();
        inputs.insert(
            TypeInfoAssociatedDeclarationKey::executable(
                child_count_member.identity,
                child_source.file,
                child_provider,
                None,
            ),
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Constant {
                    ty: s64,
                    value: child_count_value,
                },
                constant_origin: None,
                producer_receipt: None,
                producer_data: None,
                receipt: child_receipt,
            },
        );
        inputs.insert(
            TypeInfoAssociatedDeclarationKey::executable(
                count_member.identity,
                parent_source.file,
                parent_provider,
                None,
            ),
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Constant {
                    ty: untyped_integer,
                    value: count_value,
                },
                constant_origin: Some(ConstantOrigin::UntypedRadixInteger),
                producer_receipt: None,
                producer_data: None,
                receipt: parent_receipt,
            },
        );
        // Supply the exact member's description, while keeping all of its
        // sibling inputs. The concrete record must still demand its value.
        let mut description_inputs = TypeInfoGenerationInputs::default();
        let mut description_key = None;
        for (key, selected) in inputs.associated_declarations() {
            if key.member == count_member.identity {
                let key = TypeInfoAssociatedDeclarationKey {
                    demand: TypeInfoAssociatedDeclarationDemand::Description,
                    ..*key
                };
                description_key = Some(key);
                description_inputs.insert(key, SelectedTypeInfoDeclaration {
                    value: TypeInfoAssociatedDeclarationValue::Descriptive {
                        value_type: untyped_integer,
                        referred_type: None,
                    },
                    constant_origin: None,
                    producer_receipt: None,
                    producer_data: None,
                    receipt: construction
                        .records()
                        .selected_values([untyped_integer], [])
                        .unwrap(),
                });
            } else {
                description_inputs.insert(*key, selected.clone());
            }
        }
        let mut missing_inputs = TypeInfoStore::new();
        let refused = missing_inputs.type_info_with_inputs(
            &mut construction,
            type_id,
            &TargetSpec::linux_x86_64(),
            &description_inputs,
        );
        assert!(
            matches!(
                refused,
                Err(TypeInfoError::MissingSelectedAssociatedDeclaration(ref missing)) if missing.member == count_member.identity && missing.demand == TypeInfoAssociatedDeclarationDemand::Value
            ),
            "expected concrete value demand: {refused:?}"
        );
        assert!(missing_inputs.is_empty(), "failed generation is atomic");
        inputs.merge(description_inputs).unwrap();
        assert_eq!(
            inputs
                .selected_for_demand(
                    count_member.identity,
                    parent_source,
                    None,
                    TypeInfoAssociatedDeclarationDemand::Description,
                )
                .unwrap()
                .map(|(_, key)| key),
            description_key,
        );
        let mut infos = TypeInfoStore::new();
        let info = infos
            .type_info_with_inputs(
                &mut construction,
                type_id,
                &TargetSpec::linux_x86_64(),
                &inputs,
            )
            .expect("associated declarations are reflected");
        assert!(infos.generation_inputs(info).is_some_and(|inputs| {
            inputs.associated_declarations().any(|(key, selected)| {
                key.member == count_member.identity
                    && selected.value
                        == TypeInfoAssociatedDeclarationValue::Constant {
                            ty: untyped_integer,
                            value: count_value,
                        }
                    && selected.constant_origin == Some(ConstantOrigin::UntypedRadixInteger)
            })
        }));
        let child_info = infos
            .record_of(child_type_id, &TargetSpec::linux_x86_64())
            .expect("nested Outer Type_Info");
        let child_inputs = infos
            .generation_inputs(child_info)
            .expect("Outer retains its associated input");
        assert!(
            child_inputs
                .associated_declarations()
                .any(|(key, selected)| {
                    key.member == child_count_member.identity
                        && selected.value
                            == TypeInfoAssociatedDeclarationValue::Constant {
                                ty: s64,
                                value: child_count_value,
                            }
                })
        );
        assert!(
            !child_inputs
                .associated_declarations()
                .any(|(key, _)| key.member == count_member.identity)
        );
        let parent_inputs = infos
            .generation_inputs(info)
            .expect("Mixed retains its associated input");
        assert!(
            !parent_inputs
                .associated_declarations()
                .any(|(key, _)| key.member == child_count_member.identity)
        );
        let TypeInfoData::Struct {
            members,
            constant_storage_size,
            constant_storage,
            ..
        } = &infos.get(info).expect("Mixed Type_Info").data
        else {
            panic!("Mixed has a struct Type_Info record")
        };

        assert_eq!(
            members
                .iter()
                .map(|member| member.name.as_str())
                .collect::<Vec<_>>(),
            ["first", "Alias", "outer", "Count", "Callback"],
        );
        assert_eq!(members[0].offset_in_bytes, 0);
        assert!(members[0].identity.is_some());
        for (member, expected_offset) in [(&members[1], 0), (&members[3], 8), (&members[4], 16)] {
            assert_eq!(member.offset_in_bytes, -1, "{}", member.name);
            assert_ne!(
                member.flags & 0x1,
                0,
                "{} is a compile-time declaration",
                member.name
            );
            assert_eq!(
                member.offset_into_constant_storage,
                Some(expected_offset),
                "{}",
                member.name
            );
            assert!(member.identity.is_some(), "{}", member.name);
        }
        assert_eq!(*constant_storage_size, 24);
        assert_eq!(constant_storage.len(), 3);
        assert_eq!(
            infos.get(members[3].ty).map(|info| info.size),
            Some(8),
            "the untyped radix Count uses default s64 storage",
        );
        assert!(matches!(
            &constant_storage[1].value,
            TypeInfoConstant::Value(ConstantValue::Integer(value)) if value == &BigInt::from(0x1337)
        ));
        assert!(matches!(
            &constant_storage[0].value,
            TypeInfoConstant::Type(type_info)
                if infos.get(*type_info).is_some_and(|info| info.name.as_deref() == Some("Outer"))
        ));
        assert!(matches!(
            &constant_storage[2].value,
            TypeInfoConstant::Type(type_info)
                if matches!(infos.get(*type_info).map(|info| &info.data), Some(TypeInfoData::Procedure { .. }))
        ));
        assert_eq!(
            members[2].flags & 0x4,
            0x4,
            "using remains on the physical field"
        );
        assert!(
            members.iter().all(|member| member.flags & 0x2 == 0),
            "source provenance does not set IMPORTED"
        );
        assert!(infos.verify().is_ok());
    });
}

#[test]
fn exact_instances_select_their_own_constant_origins_for_storage() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        let mut constants = ConstantInterner::new();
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
            "Struct_Status_Flags",
            &[("INCOMPLETE", 1), ("LOCAL", 4)],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Nontextual_Flags",
            &[
                ("NOT_INSTANTIABLE", 4),
                ("ALL_MEMBERS_UNINITIALIZED", 0x40),
                ("POLYMORPHIC", 0x100),
            ],
        );
        declare_flags(
            &mut aggregates,
            &mut types,
            &mut constants,
            "Struct_Textual_Flags",
            &[
                ("FOREIGN", 1),
                ("UNION", 2),
                ("NO_PADDING", 4),
                ("TYPE_INFO_NONE", 8),
                ("TYPE_INFO_NO_SIZE_COMPLAINT", 0x10),
                ("TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS", 0x20),
                ("UNION_IS_TAGGED", 0x40),
            ],
        );

        let source_id = AggregateSourceId::new(901, TextRange::new(0, 40));
        let member_id = AggregateMemberId {
            source: source_id,
            range: TextRange::new(20, 25),
            ordinal: 0,
        };
        let source = crate::AggregateMemberSource {
            logical: crate::test_support::declaration_issuer(
                jai_base::UnitId(901),
                jai_base::FileId(901),
            )
            .issue()
            .unwrap(),
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(901)),
            file: jai_base::FileId(901),
            revision: jai_base::SourceRevision(1),
            declaration: crate::SourceDeclarationOwner(1),
            occurrence: Some(crate::AggregateMemberInitializerSource::TokenRange(
                member_id.range,
            )),
        };
        let provider_source = crate::ExecutableSourceIdentity {
            owner: source
                .owner
                .map_instance(|unit| jai_base::InstanceSourceOwner {
                    unit,
                    instance: jai_base::UnitInstanceFingerprint([0x91; 32]),
                }),
            revision: source.revision,
        };
        let provider = crate::ExecutableProviderDeclaration {
            source: provider_source,
            declaration_slot: source.declaration.0,
            declaration_fingerprint: [0x92; 32],
        };
        let access = crate::AggregateMemberAccessPolicy::Lexical(crate::AggregateMemberAccess {
            visibility: crate::AggregateMemberVisibility::Module,
            origin: crate::MemberAccessOrigin::Instance {
                physical: jai_base::UnitFingerprint([0x93; 32]),
                module_root: jai_base::ModuleRootFingerprint([0x94; 32]),
            },
        });
        let untyped_integer = types.intern(Type::UntypedInteger);
        let decimal_value = constants.intern(ConstantValue::Integer(BigInt::from(37)));
        let radix_value = constants.intern(ConstantValue::Integer(BigInt::from(1) << 63));
        let template = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Box".into(),
            source_fingerprint: 901,
        });
        {
            let definition = aggregates.get_mut(template).unwrap();
            definition.source_complete = true;
            definition.parameters.push(crate::GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: false,
                identity: Some(crate::generic_parameter_identity([0xA1; 32], &[], 0, "T")),
                default: crate::GenericParameterDefault::Absent,
            });
            definition.publish_test_fields(Vec::new());
            definition.interface_requirements =
                InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
            let mut associated = MemberProductBuilder::new();
            associated
                .push(AggregateMemberRecord::authored(
                    member_id,
                    "Count".into(),
                    crate::AggregateMemberSourceSite::Source(source.clone()),
                    access,
                    Vec::new(),
                    AggregateDeclaration {
                        ty: crate::AggregateDeclarationType::Final(untyped_integer),
                        value: AggregateDeclarationValue::OwnedConstant,
                    },
                ))
                .unwrap();
            definition.set_associated_declarations(associated.finish());
        }
        let mut definitions = Vec::new();
        for primitive in [PrimitiveType::S64, PrimitiveType::U64] {
            let arguments = vec![crate::AggregateArgument::Type(
                types.intern(Type::Primitive(primitive)),
            )];
            let aggregate = aggregates
                .instantiate(
                    template,
                    &arguments,
                    &mut types,
                    &mut constants,
                    |_, _, _| {},
                )
                .expect("the real empty-field instance completes");
            let Some(crate::AggregateInstanceState::Finalized(instance)) =
                aggregates.state(aggregate)
            else {
                panic!("instance identity comes from the canonical owner");
            };
            definitions.push((aggregate, instance, arguments));
        }
        let decimal_instance = definitions[0].1;
        let radix_instance = definitions[1].1;

        let mut stores = builder_for_test(&types, &aggregates, &constants);
        let mut construction = stores.construction();
        let mut selected_inputs = TypeInfoGenerationInputs::default();
        for (instance, constant, origin) in [
            // A concrete descriptor also describes its unapplied source template.
            (None, decimal_value, ConstantOrigin::Untyped),
            (
                Some(decimal_instance),
                decimal_value,
                ConstantOrigin::Untyped,
            ),
            (
                Some(radix_instance),
                radix_value,
                ConstantOrigin::UntypedRadixInteger,
            ),
        ] {
            let receipt = construction
                .records()
                .selected_values([untyped_integer], Some(constant))
                .unwrap();
            selected_inputs.insert(
                TypeInfoAssociatedDeclarationKey::executable(
                    member_id,
                    source.file,
                    provider,
                    instance,
                ),
                SelectedTypeInfoDeclaration {
                    value: TypeInfoAssociatedDeclarationValue::Constant {
                        ty: untyped_integer,
                        value: constant,
                    },
                    constant_origin: Some(origin),
                    producer_receipt: None,
                    producer_data: None,
                    receipt,
                },
            );
        }

        let target = TargetSpec::linux_x86_64();
        let mut infos = TypeInfoStore::new();
        for ((aggregate, instance, arguments), expected) in definitions
            .into_iter()
            .zip([BigInt::from(37), -(BigInt::from(1) << 63)])
        {
            let aggregate_type = construction.intern_type(Type::Aggregate {
                definition: aggregate,
                arguments,
            });
            let info = infos
                .type_info_with_inputs(&mut construction, aggregate_type, &target, &selected_inputs)
                .unwrap();
            let TypeInfoData::Struct {
                members,
                constant_storage,
                ..
            } = &infos.get(info).unwrap().data
            else {
                panic!("instance Type_Info is a struct");
            };
            let member = members
                .iter()
                .find(|member| member.name == "Count")
                .expect("Count");
            assert_eq!(infos.get(member.ty).unwrap().size, 8);
            assert!(matches!(
                constant_storage.first().map(|entry| &entry.value),
                Some(TypeInfoConstant::Value(ConstantValue::Integer(value)))
                    if value == &expected
            ));
            let retained = infos.generation_inputs(info).unwrap();
            let (retained, _) = retained
                .selected_for(member_id, source.clone(), Some(instance))
                .unwrap()
                .unwrap();
            assert_eq!(
                retained.constant_origin,
                Some(if instance == decimal_instance {
                    ConstantOrigin::Untyped
                } else {
                    ConstantOrigin::UntypedRadixInteger
                }),
            );
        }
    });
}

#[test]
fn merges_exact_producer_custody_into_a_value_only_type_info_selection() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let (ty, constant) = {
            let mut construction = owner.construction();
            (
                construction.intern_type(Type::Primitive(PrimitiveType::S32)),
                construction.intern_constant(ConstantValue::Integer(BigInt::from(37))),
            )
        };
        let source_image = Arc::new(owner.snapshot());
        let producer_construction = owner
            .construction_for_image(Arc::clone(&source_image))
            .expect("producer image construction");
        let producer_receipt = producer_construction
            .records()
            .selected_values([ty], [constant])
            .unwrap();
        let producer_image = producer_construction
            .freeze_selected(&producer_receipt)
            .unwrap();
        let producer_data = Arc::new(
            producer_image
                .project_value_data(&owner, &producer_receipt, [ty], [constant])
                .unwrap(),
        );
        let fallback_receipt = owner.records().selected_values([ty], [constant]).unwrap();
        assert!(fallback_receipt.same_value_records(&producer_receipt));

        let member = AggregateMemberId {
            source: AggregateSourceId::new(9, TextRange::new(0, 1)),
            range: TextRange::new(0, 1),
            ordinal: 0,
        };
        let key = TypeInfoAssociatedDeclarationKey::executable(
            member,
            jai_base::FileId(9),
            crate::ExecutableProviderDeclaration {
                source: crate::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(9),
                        instance: jai_base::UnitInstanceFingerprint([9; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: 0,
                declaration_fingerprint: [10; 32],
            },
            None,
        );
        let value = TypeInfoAssociatedDeclarationValue::Constant {
            ty,
            value: constant,
        };
        let mut retained = TypeInfoGenerationInputs::default();
        retained.insert(key, SelectedTypeInfoDeclaration {
            value,
            constant_origin: Some(ConstantOrigin::Typed),
            producer_receipt: None,
            producer_data: None,
            receipt: fallback_receipt,
        });
        let mut exact = TypeInfoGenerationInputs::default();
        exact.insert(key, SelectedTypeInfoDeclaration {
            value,
            constant_origin: Some(ConstantOrigin::Typed),
            producer_receipt: Some(producer_receipt.clone()),
            producer_data: Some(Arc::clone(&producer_data)),
            receipt: producer_receipt.clone(),
        });
        retained.merge(exact).unwrap();
        let selected = retained.associated_declarations().next().unwrap().1;
        assert!(
            selected
                .producer_receipt
                .as_ref()
                .is_some_and(|receipt| receipt.same_inputs(&producer_receipt))
        );
        assert!(
            selected
                .producer_data
                .as_ref()
                .is_some_and(|data| data.records().authenticates(&producer_receipt).is_ok())
        );
        assert!(selected.receipt.same_value_records(&producer_receipt));
        assert_eq!(selected.constant_origin, Some(ConstantOrigin::Typed));
        let first_producer_data = Arc::clone(selected.producer_data.as_ref().unwrap());
        let later_producer_data = Arc::new(
            producer_image
                .project_value_data(&owner, &producer_receipt, [ty], [constant])
                .unwrap(),
        );
        assert!(!Arc::ptr_eq(&first_producer_data, &later_producer_data));
        let mut compatible_consumer = TypeInfoGenerationInputs::default();
        compatible_consumer.insert(key, SelectedTypeInfoDeclaration {
            value,
            constant_origin: Some(ConstantOrigin::Typed),
            producer_receipt: Some(producer_receipt.clone()),
            producer_data: Some(later_producer_data),
            receipt: owner.records().selected_values([ty], [constant]).unwrap(),
        });
        retained.merge(compatible_consumer).unwrap();
        let selected = retained.associated_declarations().next().unwrap().1;
        assert!(
            selected
                .producer_data
                .as_ref()
                .is_some_and(|data| Arc::ptr_eq(data, &first_producer_data)),
            "compatible consumers retain the first immutable producer backing",
        );
        assert!(
            selected.receipt.same_value_records(&producer_receipt),
            "the current consumer receipt remains compatible with the producer",
        );

        let mut wrong_origin = TypeInfoGenerationInputs::default();
        wrong_origin.insert(key, SelectedTypeInfoDeclaration {
            value,
            constant_origin: Some(ConstantOrigin::Untyped),
            producer_receipt: Some(producer_receipt.clone()),
            producer_data: Some(Arc::clone(&producer_data)),
            receipt: producer_receipt.clone(),
        });
        assert!(
            retained.merge(wrong_origin).is_err(),
            "compatible consumer receipts cannot merge conflicting literal origins",
        );
        let selected = retained.associated_declarations().next().unwrap().1;
        assert_eq!(selected.constant_origin, Some(ConstantOrigin::Typed));
        assert!(
            selected
                .producer_receipt
                .as_ref()
                .is_some_and(|receipt| receipt.same_inputs(&producer_receipt)),
            "failed origin merge preserves the first producer receipt",
        );
        assert!(
            selected
                .producer_data
                .as_ref()
                .is_some_and(|data| Arc::ptr_eq(data, &first_producer_data)),
            "failed origin merge preserves the first immutable producer backing",
        );
    });
}

struct TestProducerProjection {
    receipt: SemanticInputReceipt,
    data: Arc<SemanticDataProjection>,
}

fn changed_test_producer_projections() -> (
    TypeId,
    ConstId,
    TestProducerProjection,
    TestProducerProjection,
) {
    let owner = crate::SemanticStoreOwner::new();
    let (ty, constant) = {
        let mut construction = owner.construction();
        (
            construction.intern_type(Type::Primitive(PrimitiveType::S32)),
            construction.intern_constant(ConstantValue::Integer(BigInt::from(43))),
        )
    };
    let first_image = Arc::new(owner.snapshot());
    let first_construction = owner
        .construction_for_image(Arc::clone(&first_image))
        .unwrap();
    let first_receipt = first_construction
        .records()
        .selected_values([ty], [constant])
        .unwrap();
    let first_frozen = first_construction.freeze_selected(&first_receipt).unwrap();
    let first_data = Arc::new(
        first_frozen
            .project_value_data(&owner, &first_receipt, [ty], [constant])
            .unwrap(),
    );

    owner.intern_type(Type::FixedArray {
        element: ty,
        length: 5,
    });
    let second_image = Arc::new(owner.snapshot());
    let second_construction = owner
        .construction_for_image(Arc::clone(&second_image))
        .unwrap();
    let second_receipt = second_construction
        .records()
        .selected_values([ty], [constant])
        .unwrap();
    let second_frozen = second_construction
        .freeze_selected(&second_receipt)
        .unwrap();
    let second_data = Arc::new(
        second_frozen
            .project_value_data(&owner, &second_receipt, [ty], [constant])
            .unwrap(),
    );
    assert!(!first_receipt.same_inputs(&second_receipt));
    assert!(first_receipt.same_value_records(&second_receipt));
    assert!(first_data.records().authenticates(&first_receipt).is_ok());
    assert!(second_data.records().authenticates(&second_receipt).is_ok());
    (
        ty,
        constant,
        TestProducerProjection {
            receipt: first_receipt,
            data: first_data,
        },
        TestProducerProjection {
            receipt: second_receipt,
            data: second_data,
        },
    )
}

#[test]
fn failed_associated_declaration_merge_keeps_its_original_receipt_and_producer() {
    jai_base::run_on_compiler_stack(|| {
        let (ty, constant, first, second) = changed_test_producer_projections();
        let value = TypeInfoAssociatedDeclarationValue::Constant {
            ty,
            value: constant,
        };
        let mut selected = SelectedTypeInfoDeclaration {
            value,
            constant_origin: None,
            producer_receipt: Some(first.receipt.clone()),
            producer_data: Some(Arc::clone(&first.data)),
            receipt: first.receipt.clone(),
        };
        let incoming = SelectedTypeInfoDeclaration {
            value,
            constant_origin: None,
            producer_receipt: Some(second.receipt.clone()),
            producer_data: Some(second.data),
            receipt: second.receipt.clone(),
        };

        assert!(matches!(
            selected.merge_selected(&incoming),
            Err(TypeInfoError::UnsupportedType(_))
        ));
        assert_eq!(selected.value, value);
        assert!(selected.receipt.same_inputs(&first.receipt));
        assert!(
            selected
                .producer_receipt
                .as_ref()
                .is_some_and(|receipt| receipt.same_inputs(&first.receipt))
        );
        assert!(
            selected
                .producer_data
                .as_ref()
                .is_some_and(|data| Arc::ptr_eq(data, &first.data))
        );
    });
}

#[test]
fn failed_associated_type_merge_keeps_its_original_receipt_and_producer() {
    jai_base::run_on_compiler_stack(|| {
        let (ty, _, first, second) = changed_test_producer_projections();
        let mut selected = SelectedTypeInfoDeclarationType {
            ty,
            producer_receipt: Some(first.receipt.clone()),
            producer_data: Some(Arc::clone(&first.data)),
            receipt: first.receipt.clone(),
        };
        let incoming = SelectedTypeInfoDeclarationType {
            ty,
            producer_receipt: Some(second.receipt.clone()),
            producer_data: Some(second.data),
            receipt: second.receipt.clone(),
        };

        assert!(matches!(
            selected.merge_selected(&incoming),
            Err(TypeInfoError::UnsupportedType(_))
        ));
        assert_eq!(selected.ty, ty);
        assert!(selected.receipt.same_inputs(&first.receipt));
        assert!(
            selected
                .producer_receipt
                .as_ref()
                .is_some_and(|receipt| receipt.same_inputs(&first.receipt))
        );
        assert!(
            selected
                .producer_data
                .as_ref()
                .is_some_and(|data| Arc::ptr_eq(data, &first.data))
        );
    });
}

#[test]
fn receiving_type_info_merge_authenticates_consumer_receipts_and_keeps_first_producer() {
    jai_base::run_on_compiler_stack(|| {
        let owner = crate::SemanticStoreOwner::new();
        let (ty, constant) = {
            let mut construction = owner.construction();
            (
                construction.intern_type(Type::Primitive(PrimitiveType::S32)),
                construction.intern_constant(ConstantValue::Integer(BigInt::from(41))),
            )
        };
        let producer_image = Arc::new(owner.snapshot());
        let producer_construction = owner
            .construction_for_image(Arc::clone(&producer_image))
            .unwrap();
        let producer_receipt = producer_construction
            .records()
            .selected_values([ty], [constant])
            .unwrap();
        let frozen = producer_construction
            .freeze_selected(&producer_receipt)
            .unwrap();
        let producer_data = Arc::new(
            frozen
                .project_value_data(&owner, &producer_receipt, [ty], [constant])
                .unwrap(),
        );

        let member = AggregateMemberId {
            source: AggregateSourceId::new(19, TextRange::new(0, 1)),
            range: TextRange::new(0, 1),
            ordinal: 0,
        };
        let key = TypeInfoAssociatedDeclarationKey::executable(
            member,
            jai_base::FileId(19),
            crate::ExecutableProviderDeclaration {
                source: crate::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(19),
                        instance: jai_base::UnitInstanceFingerprint([19; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: 0,
                declaration_fingerprint: [20; 32],
            },
            None,
        );
        let value = TypeInfoAssociatedDeclarationValue::Constant {
            ty,
            value: constant,
        };
        let selection = |receipt: SemanticInputReceipt,
                         with_producer: bool,
                         constant_origin: Option<crate::ConstantOrigin>| {
            let mut inputs = TypeInfoGenerationInputs::default();
            inputs.insert(key, SelectedTypeInfoDeclaration {
                value,
                constant_origin,
                producer_receipt: with_producer.then(|| producer_receipt.clone()),
                producer_data: with_producer.then(|| Arc::clone(&producer_data)),
                receipt,
            });
            inputs
        };

        // A later image exposes the same selected value records with a distinct
        // consumer receipt. The merge must retain an exact receiver proof rather
        // than compare value pins or accept a foreign owner's candidate.
        owner.intern_type(Type::FixedArray {
            element: ty,
            length: 3,
        });
        let receiving_image = Arc::new(owner.snapshot());
        let receiving = owner
            .construction_for_image(Arc::clone(&receiving_image))
            .unwrap();
        let current_receipt = receiving
            .records()
            .selected_values([ty], [constant])
            .unwrap();
        assert!(!producer_receipt.same_inputs(&current_receipt));
        assert!(producer_receipt.same_value_records(&current_receipt));
        assert!(matches!(
            receiving.authenticates(&producer_receipt),
            Err(SemanticInputError::DifferentImage)
        ));
        let live_receipt = owner.records().selected_values([ty], [constant]).unwrap();
        assert!(matches!(
            receiving.authenticates(&live_receipt),
            Err(SemanticInputError::DifferentImage)
        ));
        let projected = TypeInfoGenerationInputs::merge_for_receiving(
            [selection(live_receipt, true, None)],
            &receiving,
        )
        .expect("project the selected live values into the receiving image");
        let projected_receipt = &projected
            .associated_declarations()
            .next()
            .unwrap()
            .1
            .receipt;
        receiving.authenticates(projected_receipt).unwrap();
        assert!(projected_receipt.same_inputs(&current_receipt));

        let foreign_owner = crate::SemanticStoreOwner::new();
        let (foreign_ty, foreign_constant) = {
            let mut construction = foreign_owner.construction();
            (
                construction.intern_type(Type::Primitive(PrimitiveType::S32)),
                construction.intern_constant(ConstantValue::Integer(BigInt::from(41))),
            )
        };
        let foreign_image = Arc::new(foreign_owner.snapshot());
        let foreign_receiving = foreign_owner
            .construction_for_image(Arc::clone(&foreign_image))
            .unwrap();
        let foreign_receipt = foreign_receiving
            .records()
            .selected_values([foreign_ty], [foreign_constant])
            .unwrap();

        let merged = TypeInfoGenerationInputs::merge_for_receiving(
            [
                selection(foreign_receipt, true, None),
                selection(producer_receipt.clone(), true, None),
                selection(current_receipt.clone(), true, None),
            ],
            &receiving,
        )
        .unwrap();
        let selected = merged.associated_declarations().next().unwrap().1;
        assert!(selected.receipt.same_inputs(&current_receipt));
        assert!(
            selected
                .producer_receipt
                .as_ref()
                .is_some_and(|receipt| receipt.same_inputs(&producer_receipt))
        );
        assert!(selected.producer_data.as_ref().is_some_and(|data| {
            Arc::ptr_eq(data, &producer_data)
                && data.records().authenticates(&producer_receipt).is_ok()
        }));
        assert!(receiving.records().type_record(ty).is_some());
        assert!(receiving.records().constant_record(constant).is_some());

        let without_producer = TypeInfoGenerationInputs::merge_for_receiving(
            [
                selection(producer_receipt.clone(), false, None),
                selection(current_receipt.clone(), false, None),
            ],
            &receiving,
        );
        assert!(matches!(
            without_producer,
            Err(TypeInfoError::UnsupportedType(_))
        ));
        let before_origin_refusal = receiving.input_receipt();
        assert!(matches!(
            TypeInfoGenerationInputs::merge_for_receiving(
                [
                    selection(producer_receipt.clone(), true, None),
                    selection(
                        producer_receipt.clone(),
                        true,
                        Some(crate::ConstantOrigin::Typed),
                    ),
                ],
                &receiving,
            ),
            Err(TypeInfoError::UnsupportedType(_))
        ));
        assert!(
            receiving
                .input_receipt()
                .same_inputs(&before_origin_refusal),
            "an origin conflict must not commit partial receiving inputs"
        );

        let rival_constant = owner.intern_constant(ConstantValue::Integer(BigInt::from(42)));
        let rival_construction = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap();
        let rival_receipt = rival_construction
            .records()
            .selected_values([ty], [rival_constant])
            .unwrap();
        let rival_image = rival_construction.freeze_selected(&rival_receipt).unwrap();
        let rival_data = Arc::new(
            rival_image
                .project_value_data(&owner, &rival_receipt, [ty], [rival_constant])
                .unwrap(),
        );
        let mut rival = TypeInfoGenerationInputs::default();
        rival.insert(key, SelectedTypeInfoDeclaration {
            value: TypeInfoAssociatedDeclarationValue::Constant {
                ty,
                value: rival_constant,
            },
            constant_origin: None,
            producer_receipt: Some(rival_receipt.clone()),
            producer_data: Some(rival_data),
            receipt: rival_receipt,
        });
        let conflict = TypeInfoGenerationInputs::merge_for_receiving(
            [selection(producer_receipt.clone(), true, None), rival],
            &receiving,
        )
        .expect_err("distinct issued values for one member must conflict");
        assert!(matches!(&conflict, TypeInfoError::UnsupportedType(_)));
        assert_eq!(
            conflict.to_string(),
            "associated declaration has conflicting selected values or origins"
        );
        assert!(
            receiving
                .input_receipt()
                .same_inputs(&before_origin_refusal),
            "a producer conflict must not commit partial receiving inputs"
        );

        let type_before = foreign_receiving.records().type_record(ty);
        let constant_before = foreign_receiving.records().constant_record(constant);
        assert!(matches!(
            TypeInfoGenerationInputs::merge_for_receiving(
                [selection(producer_receipt.clone(), true, None)],
                &foreign_receiving,
            ),
            Err(TypeInfoError::InvalidatedInputs(
                SemanticInputError::DifferentOwner
            ))
        ));
        let type_after = foreign_receiving.records().type_record(ty);
        let constant_after = foreign_receiving.records().constant_record(constant);
        match (&type_before, &type_after) {
            (Some(before), Some(after)) => assert!(Arc::ptr_eq(before, after)),
            (None, None) => {},
            _ => panic!("refused receipt changed foreign type admission"),
        }
        match (&constant_before, &constant_after) {
            (Some(before), Some(after)) => assert!(Arc::ptr_eq(before, after)),
            (None, None) => {},
            _ => panic!("refused receipt changed foreign constant admission"),
        }
    });
}

fn plain_member(
    name: &str,
    ty: TypeId,
    union_tag: Option<ConstId>,
) -> (String, crate::FieldSpec, Vec<String>) {
    (
        name.into(),
        crate::FieldSpec {
            ty: crate::FieldTypeSpec::Known(ty),
            initialization: crate::FieldInitializationSpec::ImplicitDefault,
            union_tag: union_tag.into(),
            layout: AggregateMemberLayout {
                alignment: None,
                placement: crate::AggregateMemberPlacement::Absent,
            },
            exposure: crate::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    )
}

#[derive(Clone, Copy)]
enum FixtureMember {
    Field(TypeId, bool),
    Constant(TypeId, ConstId),
    Procedure(TypeId, Option<TypeInfoProcedureDeclarationAttributes>),
    OwnedProcedure,
}

/// Checked declaration rows in their original mixed body order. Reflection,
/// not a frontend fixture, selects associated values and assigns their storage.
fn reflection_struct(
    owner: &crate::SemanticStoreOwner,
    name: &str,
    members: &[(&str, FixtureMember)],
) -> (crate::AggregateId, TypeId) {
    let fingerprint = crate::AggregateSourceId::revision_fingerprint(name.as_bytes());
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        })
        .unwrap();
    let source = crate::AggregateSourceId::new(fingerprint, TextRange::new(0, members.len()));
    draft.set_source(source);
    let access = crate::AggregateMemberAccessPolicy::Lexical(crate::AggregateMemberAccess {
        visibility: crate::AggregateMemberVisibility::Export,
        origin: crate::MemberAccessOrigin::Instance {
            physical: jai_base::UnitFingerprint([1; 32]),
            module_root: crate::test_support::test_module_root(),
        },
    });
    let mut body = crate::AggregateBodyMemberBuilder::default();
    for (i, &(name, kind)) in members.iter().enumerate() {
        let id = AggregateMemberId {
            source,
            range: TextRange::new(i, i + 1),
            ordinal: i.try_into().unwrap(),
        };
        let site = crate::AggregateMemberSourceSite::TokenSource {
            owner: source,
            file: None,
        };
        let row = match kind {
            FixtureMember::OwnedProcedure => AggregateBodyMemberRecord::Associated {
                record: AggregateMemberRecord::compiler_owned(
                    id,
                    name.into(),
                    AggregateDeclaration {
                        ty: crate::AggregateDeclarationType::Owned,
                        value: AggregateDeclarationValue::NonConstant,
                    },
                ),
                kind: crate::AssociatedDeclarationKind::Procedure { token_header: None },
            },
            FixtureMember::Field(ty, using) => {
                let mut field = crate::default_field(ty);
                if using {
                    field.exposure = crate::AggregateMemberExposure::Using {
                        exclusions: Default::default(),
                    };
                }
                AggregateBodyMemberRecord::TemplateField(AggregateMemberRecord::authored(
                    id,
                    name.into(),
                    site,
                    access,
                    vec![],
                    field,
                ))
            },
            _ => {
                let (ty, value, kind) = match kind {
                    FixtureMember::Constant(ty, c) => (
                        ty,
                        AggregateDeclarationValue::Constant(c),
                        crate::AssociatedDeclarationKind::NonProcedure,
                    ),
                    FixtureMember::Procedure(ty, token_header) => (
                        ty,
                        AggregateDeclarationValue::NonConstant,
                        crate::AssociatedDeclarationKind::Procedure { token_header },
                    ),
                    FixtureMember::Field(..) | FixtureMember::OwnedProcedure => unreachable!(),
                };
                AggregateBodyMemberRecord::Associated {
                    record: AggregateMemberRecord::authored(
                        id,
                        name.into(),
                        site,
                        access,
                        vec![],
                        AggregateDeclaration {
                            ty: crate::AggregateDeclarationType::Final(ty),
                            value,
                        },
                    ),
                    kind,
                }
            },
        };
        body.push(i as u64, row).unwrap();
    }
    draft
        .definition_mut()
        .set_body_members(body.finish().unwrap());
    draft.definition_mut().interface_requirements =
        InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    draft.definition_mut().source_complete = true;
    let id = draft.publish(owner.records().input_receipt()).unwrap();
    (
        id,
        owner.intern_type(Type::Aggregate {
            definition: id,
            arguments: vec![],
        }),
    )
}
