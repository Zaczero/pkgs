use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateArgument, AggregateDeclaration, AggregateKey, AggregateKind, AggregateMemberId,
    AggregateMemberRecord, AggregateSourceId, CallingConvention, EnumMemberBuilder,
    EnumMemberPublication, EnumValue, GenericParameter, PrimitiveType, ProcedureParameter,
    SemanticSourceStores, SemanticStoreOwner, SemanticStoresBuilder, TargetSpec, Type, TypeId,
    TypeInfoData, TypeInfoKind,
};

use super::*;
use crate::{ConstantExecutionContext, ConstantProvider, DataImageBuilder, Value};

type PreloadFlagDefinition<'a> = (&'a str, TypeId, &'a [(&'a str, u64)]);

/// Preload's flag enums that these fixtures' records set bits from; the
/// fixtures build their own stores, so they declare the enums Preload would.
fn declare_preload_flags(
    (mut types, mut constants, aggregates): (
        jai_semantic_model::TypeAppend<'_>,
        jai_semantic_model::ConstantAppend<'_>,
        &mut jai_semantic_model::AggregateStore,
    ),
) {
    let u32_type = types.intern(Type::Primitive(PrimitiveType::U32));
    let u16_type = types.intern(Type::Primitive(PrimitiveType::U16));
    let definitions: &[PreloadFlagDefinition<'_>] = &[
        ("Type_Info_Struct_Member.Flags", u32_type, &[
            ("CONSTANT", 0x1),
            ("IMPORTED", 0x2),
            ("USING", 0x4),
            ("PROCEDURE_WITH_VOID_POINTER_TYPE_INFO", 0x8),
            ("AS", 0x10),
            ("OVERLAY", 0x20),
        ]),
        ("Type_Info_Procedure.Flags", u32_type, &[
            ("IS_ELSEWHERE", 0x1),
            ("IS_COMPILE_TIME_ONLY", 0x2),
            ("IS_POLYMORPHIC", 0x4),
            ("HAS_NO_CONTEXT", 0x8),
            ("IS_C_CALL", 0x20),
            ("IS_INTRINSIC", 0x80),
            ("IS_SYMMETRIC", 0x100),
            ("IS_CPP_METHOD", 0x1000_0000),
            ("HAS_CPP_NON_POD_RETURN_TYPE", 0x2000_0000),
        ]),
        ("Struct_Status_Flags", u32_type, &[
            ("INCOMPLETE", 0x1),
            ("LOCAL", 0x4),
        ]),
        ("Struct_Nontextual_Flags", u32_type, &[
            ("NOT_INSTANTIABLE", 0x4),
            ("ALL_MEMBERS_UNINITIALIZED", 0x40),
            ("POLYMORPHIC", 0x100),
        ]),
        ("Struct_Textual_Flags", u32_type, &[
            ("FOREIGN", 0x1),
            ("UNION", 0x2),
            ("NO_PADDING", 0x4),
            ("TYPE_INFO_NONE", 0x8),
            ("TYPE_INFO_NO_SIZE_COMPLAINT", 0x10),
            ("TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS", 0x20),
            ("UNION_IS_TAGGED", 0x40),
        ]),
        ("Enum_Status_Flags", u16_type, &[("INCOMPLETE", 0x1)]),
        ("Enum_Type_Flags", u16_type, &[
            ("FLAGS", 0x1),
            ("COMPLETE", 0x2),
            ("SPECIFIED", 0x4),
        ]),
        ("Type_Info_Variant_Flags", u32_type, &[
            ("DISTINCT", 0x1),
            ("ISA", 0x2),
        ]),
    ];
    for (name, underlying, members) in definitions {
        let name = *name;
        let underlying = *underlying;
        let members = *members;
        let (owner_name, member_name) = name
            .rsplit_once('.')
            .map_or((None, name), |(owner, nested)| (Some(owner), nested));
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::EnumFlags,
            qualified_name: owner_name
                .map(|owner| format!("{owner}::{member_name}"))
                .unwrap_or_else(|| member_name.into()),
            source_fingerprint: 0,
        });
        let source = AggregateSourceId::new(u64::from(aggregate.0), jai_base::TextRange::new(0, 0));
        let mut enum_values = EnumMemberBuilder::new();
        for (ordinal, (member, value)) in members.iter().enumerate() {
            let value = constants.intern(ConstantValue::Integer((*value).into()));
            enum_values
                .push(AggregateMemberRecord::compiler_owned(
                    AggregateMemberId {
                        source,
                        range: jai_base::TextRange::new(0, 0),
                        ordinal: ordinal as u32,
                    },
                    (*member).to_owned(),
                    EnumValue { value },
                ))
                .unwrap();
        }
        {
            let definition = aggregates.get_mut(aggregate).unwrap();
            definition.underlying = Some(underlying);
            definition.source_complete = true;
            definition.enum_members = EnumMemberPublication::complete(enum_values);
            definition.set_associated_declarations(
                jai_semantic_model::MemberProductBuilder::new().finish(),
            );
            definition.interface_requirements =
                jai_semantic_model::InterfaceMemberPublication::Complete(
                    jai_semantic_model::MemberProductBuilder::new().finish(),
                );
        }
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
            let mut associated = jai_semantic_model::MemberProductBuilder::new();
            associated
                .push(jai_semantic_model::AggregateMemberRecord::compiler_owned(
                    jai_semantic_model::AggregateMemberId {
                        source: jai_semantic_model::AggregateSourceId::new(
                            1,
                            jai_base::TextRange::new(0, 1),
                        ),
                        range: jai_base::TextRange::new(0, 1),
                        ordinal: 0,
                    },
                    member_name.into(),
                    AggregateDeclaration {
                        ty: jai_semantic_model::AggregateDeclarationType::Final(nested_type),
                        value: jai_semantic_model::AggregateDeclarationValue::NonConstant,
                    },
                ))
                .expect("associated declaration");
            aggregates
                .get_mut(owner)
                .unwrap()
                .set_associated_declarations(associated.finish());
            jai_semantic_model::test_fixtures::complete_empty_member_products(aggregates, owner);
        }
    }
}

fn declare_empty_type_info_layouts(stores: &mut SemanticStoresBuilder, names: &[&str]) {
    for name in names {
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: (*name).into(),
            source_fingerprint: 0,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        stores
            .aggregates
            .get_mut(definition)
            .expect("Type_Info ABI declaration")
            .source_complete = true;
        stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
    }
}

fn struct_with_one_field(
    stores: &mut SemanticStoresBuilder,
    name: &str,
    field_type: TypeId,
) -> TypeId {
    let definition = stores.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: 1,
    });
    let aggregate = stores
        .aggregates
        .get_mut(definition)
        .expect("fixture aggregate");
    aggregate.publish_test_fields(vec![(
        "value".into(),
        jai_semantic_model::test_fixtures::default_field(field_type),
        Vec::new(),
    )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        definition,
    );
    stores
        .aggregates
        .get_mut(definition)
        .expect("completed fixture aggregate")
        .source_complete = true;
    stores.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

fn publish_for_test(
    registry: &mut ImageRegistry,
    store: &TypeInfoStore,
    constants: &ConstantInterner,
    root: TypeInfoId,
) -> Option<TypeInfoId> {
    let root_info = store.get(root)?;
    let target = root_info.source.target;
    let source_owner = root_info.source.ty.owner();
    let mut reachable = BTreeSet::new();
    let mut reachable_constants = BTreeSet::new();
    collect_reachable(
        store,
        root,
        &mut reachable,
        constants,
        &mut reachable_constants,
    );
    reachable.insert(root);
    if !graph_is_complete(
        store,
        constants,
        &reachable,
        &reachable_constants,
        source_owner,
        &target,
    ) {
        return None;
    }
    publish_complete_graph(
        registry,
        store,
        constants,
        root,
        &reachable,
        &reachable_constants,
        store.identity(),
    )
}

fn shared_constant_carriers() -> (
    SemanticStoresBuilder,
    TypeInfoStore,
    [TypeInfoId; 2],
    ConstId,
) {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
    let any = stores.types.intern(Type::Primitive(PrimitiveType::Any));
    let scalar = stores.constants.intern(ConstantValue::Integer(7.into()));
    let shared_value = ConstantValue::Any {
        witness: s32,
        payload: scalar,
    };
    declare_preload_flags(stores.append_records());

    let target = TargetSpec::linux_x86_64();
    let mut type_infos = TypeInfoStore::new();
    {
        let mut construction = stores.construction();
        type_infos
            .type_info(&mut construction, s32, &target)
            .expect("the Any witness Type_Info");
    }
    let roots = ["SharedConstantCarrierA", "SharedConstantCarrierB"].map(|name| {
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 1,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        let aggregate = stores.aggregates.get_mut(definition).unwrap();
        aggregate.parameters = vec![GenericParameter {
            name: "value".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(any),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }];
        aggregate.source_complete = true;
        let root_type = stores.types.intern(Type::Aggregate {
            definition,
            arguments: vec![AggregateArgument::Constant(shared_value.clone())],
        });
        let mut construction = stores.construction();
        type_infos
            .type_info(&mut construction, root_type, &target)
            .unwrap()
    });
    (stores, type_infos, roots, scalar)
}

#[test]
fn image_publication_remaps_nested_type_info_constants() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores
            .types
            .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
        let nested = stores
            .types
            .intern(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
        let aggregate = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Enum,
            qualified_name: "NestedImageEnum".into(),
            source_fingerprint: 1,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            aggregate,
        );
        let enum_type = stores.types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        });
        stores.aggregates.get_mut(aggregate).unwrap().underlying = Some(s32);
        let mut store = TypeInfoStore::new();
        store.set_metadata_owner(jai_semantic_model::MetadataOwnerId(1));
        let nested_id = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, nested, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let nested_constant = stores.constants.intern(ConstantValue::TypeInfo {
            owner: jai_semantic_model::MetadataOwnerId(1),
            id: nested_id,
        });
        let source = AggregateSourceId::new(u64::from(aggregate.0), jai_base::TextRange::new(0, 0));
        let mut enum_values = EnumMemberBuilder::new();
        enum_values
            .push(AggregateMemberRecord::compiler_owned(
                AggregateMemberId {
                    source,
                    range: jai_base::TextRange::new(0, 0),
                    ordinal: 0,
                },
                "nested".into(),
                EnumValue {
                    value: nested_constant,
                },
            ))
            .unwrap();
        stores.aggregates.get_mut(aggregate).unwrap().enum_members =
            EnumMemberPublication::complete(enum_values);
        stores
            .aggregates
            .get_mut(aggregate)
            .unwrap()
            .source_complete = true;
        let root = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, enum_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };

        let published = publish_type_info_image(&store, &stores.constants, root).unwrap();
        assert!(matches!(published, TypeInfoId::PublishedImage(_)));
        assert_eq!(
            published,
            publish_type_info_image(&store, &stores.constants, root).unwrap(),
            "repeated publication must reuse the source graph image"
        );
        let image = lookup_type_info_image(published).unwrap();
        let TypeInfoData::Enum { values, .. } = image.data else {
            panic!("expected enum image")
        };
        let ConstantValue::TypeInfo { id: remapped, .. } = values.first().unwrap() else {
            panic!("expected nested TypeInfo constant")
        };
        assert!(is_type_info_image_id(*remapped));
        assert!(matches!(remapped, TypeInfoId::PublishedImage(_)));
        assert_ne!(*remapped, nested_id);
        assert!(
            lookup_type_info_image(*remapped).is_some(),
            "embedded TypeInfo must be published in the consumer image graph"
        );
    });
}

#[test]
fn published_any_constant_graph_retains_its_source_witness_type_info() {
    jai_base::run_on_compiler_stack(|| {
        let (mut stores, mut type_infos, roots, _) = shared_constant_carriers();
        let target = TargetSpec::linux_x86_64();
        let witness = stores
            .types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("Any witness type");
        {
            let mut construction = stores.construction();
            type_infos
                .type_info(&mut construction, witness, &target)
                .expect("source witness Type_Info");
        }
        let published = publish_type_info_image(&type_infos, &stores.constants, roots[0])
            .expect("publish Any-bearing carrier");
        let graph = lookup_type_info_image_graph(published).expect("closed published graph");
        let source_witness = graph
            .source_type_info_id(witness)
            .expect("published graph retains the source-owned Any witness");
        assert!(
            graph
                .get(source_witness)
                .is_some_and(|info| info.source.ty.type_id() == witness)
        );
        let source_root = graph
            .source_info(published)
            .expect("original source carrier record");
        assert!(
            matches!(
                &source_root.data,
                TypeInfoData::Struct { constant_storage, .. }
                    if constant_storage.iter().any(|entry| matches!(
                        &entry.value,
                        TypeInfoConstant::Value(ConstantValue::Any { witness: source, .. })
                            if *source == witness
                    ))
            ),
            "the published source record must retain the Any witness that names the pinned row"
        );
    });
}

#[test]
fn published_any_witness_uses_its_source_type_when_destination_id_collides() {
    jai_base::run_on_compiler_stack(|| {
        let target = TargetSpec::linux_x86_64();
        let source_owner = SemanticStoreOwner::new();
        let mut source_stores = source_owner.snapshot().builder();
        declare_preload_flags(source_stores.append_records());
        let source_s32 = source_stores
            .types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("source s32");
        let source_witness =
            struct_with_one_field(&mut source_stores, "Source_Witness", source_s32);
        let source_metadata_owner = jai_semantic_model::MetadataOwnerId(902);
        let mut source_infos = TypeInfoStore::new();
        source_infos.set_metadata_owner(source_metadata_owner);
        let source_root = {
            let mut construction = source_stores.construction();
            source_infos
                .type_info(&mut construction, source_witness, &target)
                .expect("source witness Type_Info")
        };
        let source_published =
            publish_type_info_image(&source_infos, &source_stores.constants, source_root)
                .expect("publish source witness Type_Info");
        let source_graph =
            lookup_type_info_image_graph(source_published).expect("source Type_Info graph");
        assert_eq!(
            source_graph.source_type_info_id(source_witness),
            Some(source_published)
        );

        let payload = source_stores
            .constants
            .intern(ConstantValue::Integer(0x1234_5678.into()));
        let payload = source_stores.constants.intern(ConstantValue::Aggregate {
            ty: source_witness,
            fields: vec![(Some("value".into()), payload)],
        });
        let any_type = source_stores
            .types
            .find(&Type::Primitive(PrimitiveType::Any))
            .expect("source Any type");
        let any_constant = source_stores.constants.intern(ConstantValue::Any {
            witness: source_witness,
            payload,
        });
        let source_image = source_stores.finish();

        let destination_owner = SemanticStoreOwner::new();
        let mut destination_stores = destination_owner.snapshot().builder();
        declare_preload_flags(destination_stores.append_records());
        let destination_bool = destination_stores
            .types
            .find(&Type::Primitive(PrimitiveType::Bool))
            .expect("destination bool");
        let destination_impostor = struct_with_one_field(
            &mut destination_stores,
            "Destination_Impostor",
            destination_bool,
        );
        assert_eq!(
            source_witness, destination_impostor,
            "independent source and destination stores intentionally reuse this TypeId ordinal"
        );
        let source_definition = match source_image.types().get(source_witness) {
            Some(Type::Aggregate { definition, .. }) => *definition,
            other => panic!("source witness is not an aggregate: {other:?}"),
        };
        let destination_definition = match destination_stores.types.get(destination_impostor) {
            Some(Type::Aggregate { definition, .. }) => *definition,
            other => panic!("destination impostor is not an aggregate: {other:?}"),
        };
        assert_ne!(
            source_image
                .aggregates()
                .get(source_definition)
                .expect("source aggregate")
                .key
                .qualified_name
                .as_str(),
            destination_stores
                .aggregates
                .get(destination_definition)
                .expect("destination aggregate")
                .key
                .qualified_name
                .as_str(),
            "the equal ordinal must name different source and destination aggregates"
        );

        let destination_metadata_owner = jai_semantic_model::MetadataOwnerId(903);
        let mut destination_infos = TypeInfoStore::new();
        destination_infos.set_metadata_owner(destination_metadata_owner);
        let destination_root = {
            let mut construction = destination_stores.construction();
            destination_infos
                .type_info(&mut construction, destination_impostor, &target)
                .expect("destination impostor Type_Info")
        };
        declare_empty_type_info_layouts(&mut destination_stores, &[
            "Type_Info",
            "Type_Info_Integer",
            "Type_Info_Struct",
            "Type_Info_Struct_Member",
            "Type_Info_Tagged_Union_Binding",
        ]);
        let destination_image = jai_jir::FrozenSemanticImage::from_functions_with_roots(
            destination_stores.finish(),
            target,
            destination_metadata_owner,
            [(destination_metadata_owner, destination_infos.into())],
            std::iter::empty(),
            jai_jir::FrozenSemanticRoots::new(
                [],
                [],
                [(destination_metadata_owner, destination_root)],
                [],
            )
            .with_published_type_info_graphs([source_graph.clone()]),
            std::iter::empty::<jai_jir::Function>(),
        )
        .expect("destination image pins its local and foreign source Type_Info");

        let context = ConstantExecutionContext {
            type_infos: &destination_image,
            execution_owner: destination_metadata_owner,
            code_trees: None,
            code_graphs: Some(destination_image.code_graphs()),
            code_cells: None,
            source_type_info_graph: Some(&source_graph),
        };
        let any = source_image
            .constants()
            .constant_with_execution_context(any_constant, &context)
            .expect("source Any constant resolves");
        let Value::Any { type_info, .. } = &any else {
            panic!("source Any constant remains an Any");
        };
        assert!(type_info.is_image());
        assert_eq!(
            type_info.id(),
            source_published,
            "the witness comes from the pinned source graph, not the destination's equal ordinal"
        );

        let mut source_builder = source_image.builder();
        let SemanticSourceStores {
            types: source_types,
            aggregates: source_aggregates,
            ..
        } = &mut *source_builder;
        let source_type_type = source_types
            .find(&Type::Primitive(PrimitiveType::Type))
            .expect("source Type type");
        let mut builder = DataImageBuilder::new(source_types, source_aggregates, target);
        let info_symbol = source_published.image_symbol();
        builder
            .add_root(info_symbol.clone(), source_type_type, Value::Null)
            .unwrap();
        builder.add_root("any", any_type, any).unwrap();
        let image = builder.build().unwrap();
        let any_root = image
            .roots
            .iter()
            .find(|root| root.symbol == "any")
            .expect("Any root");
        assert!(
            image.relocations.iter().any(|relocation| {
                relocation.offset == any_root.offset
                    && relocation.target
                        == jai_semantic_model::DataImageRelocationTarget::Allocation(
                            info_symbol.clone(),
                        )
            }),
            "the Any header points to the source Type_Info row"
        );
        // Any owns a backing allocation, not another selected image root.
        // Follow the payload pointer the destination will actually receive.
        let payload_pointer = image
            .relocations
            .iter()
            .find(|relocation| relocation.offset == any_root.offset + target.pointer_size())
            .expect("Any payload pointer relocation");
        let jai_semantic_model::DataImageRelocationTarget::Allocation(payload_symbol) =
            &payload_pointer.target
        else {
            panic!("Any payload must refer to a data allocation");
        };
        assert_eq!(payload_pointer.addend, 0);
        let source_size = {
            let mut layouts = jai_semantic_model::LayoutStore::new();
            let id = layouts
                .layout_of(
                    source_image.types(),
                    source_image.aggregates(),
                    source_witness,
                    &target,
                )
                .unwrap();
            layouts.get(id).unwrap().size
        };
        let destination_size = {
            let mut layouts = jai_semantic_model::LayoutStore::new();
            let id = layouts
                .layout_of(
                    destination_image.types(),
                    destination_image.aggregates(),
                    destination_impostor,
                    &target,
                )
                .unwrap();
            layouts.get(id).unwrap().size
        };
        assert_ne!(source_size, destination_size);
        let payload_allocation = image
            .allocations
            .iter()
            .find(|allocation| &allocation.symbol == payload_symbol)
            .expect("source payload allocation");
        assert_eq!(payload_allocation.size, source_size);
        assert_eq!(
            &image.bytes[payload_allocation.offset as usize
                ..payload_allocation.offset as usize + source_size as usize],
            &0x1234_5678i32.to_le_bytes()
        );
    });
}

#[test]
fn published_dependent_type_preserves_nominal_application_backing() {
    jai_base::run_on_compiler_stack(|| {
        let owner = SemanticStoreOwner::new();
        let mut stores = owner.snapshot().builder();
        declare_preload_flags(stores.append_records());
        let receiver = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Reflection_Receiver".into(),
            source_fingerprint: 18,
        });
        let identity = jai_semantic_model::GenericParameterId([17; 32]);
        let binder = stores.types.intern(Type::Parameter {
            name: "T".into(),
            identity,
        });
        let application = stores.types.intern(Type::Aggregate {
            definition: receiver,
            arguments: vec![AggregateArgument::Type(binder)],
        });
        let dependent = stores.types.intern(Type::DependentMember(
            jai_semantic_model::DependentTypeMember::for_application(
                application,
                "Reflection_Receiver(T)",
                vec!["Member".into()],
            )
            .unwrap(),
        ));
        let type_type = stores.types.intern(Type::Primitive(PrimitiveType::Type));
        let default_type = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let target = TargetSpec::linux_x86_64();
        let width = target.semantic_handle_size() as usize;
        let default_reference = stores.records().type_reference(default_type).unwrap();
        let normalized = jai_semantic_model::NormalizedSubstitutionValue::from_normalized_input(
            Arc::new(jai_semantic_model::NormalizedValueKey {
                domain: jai_semantic_model::ValueKeyDomain {
                    universe: owner.universe_id(),
                    target,
                },
                ty: type_type,
                storage: jai_semantic_model::StorageValueKey::new(
                    [jai_semantic_model::StorageKeyRun::Reference {
                        group: 0,
                        source: 0,
                        length: width,
                        initialized: true,
                    }],
                    &[jai_semantic_model::StorageKeyReference {
                        interpretation: jai_semantic_model::ReferenceValueKey::Type(
                            jai_semantic_model::TypeInfoSource {
                                ty: default_reference,
                                target,
                            },
                        ),
                        width,
                    }],
                )
                .unwrap(),
            }),
            jai_semantic_model::SubstitutionRepresentation::Type(default_type),
        );
        let procedure = stores.types.intern(Type::Procedure {
            parameters: Vec::new(),
            returns: vec![dependent],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: vec![GenericParameter {
                name: "T".into(),
                origin: jai_semantic_model::GenericParameterOrigin::Named,
                ty: Some(type_type),
                restriction: None,
                compile_time: false,
                identity: Some(identity),
                default: jai_semantic_model::GenericParameterDefault::NormalizedValue(normalized),
            }],
            calling_convention: CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let mut infos = jai_semantic_model::TypeInfoStore::new();
        let mut construction = stores.construction();
        let procedure_root = infos
            .type_info(&mut construction, procedure, &target)
            .unwrap();
        let selected = construction
            .records()
            .selected_values([procedure], [])
            .unwrap();
        assert!(selected.type_ids().any(|ty| ty == default_type));
        let root = infos.record_of(dependent, &target).unwrap();
        let original = construction.records().type_reference(dependent).unwrap();
        let application_record = construction.type_record(application).unwrap();
        let source =
            jai_semantic_model::TypeInfoStore::source_data_projection_for_stores([&infos]).unwrap();
        let owned =
            OwnedTypeValue::publish(source.stores().clone(), &infos, root, &target).unwrap();
        let reconstructed =
            OwnedTypeValue::from_published_graph(owned.retain_reflection_graph(), owned.root())
                .unwrap();
        for value in [owned, reconstructed] {
            assert_eq!(value.type_value().reference(), original);
            let records = value.source_stores().records();
            assert!(Arc::ptr_eq(
                &records.type_record(application).unwrap(),
                &application_record
            ));
            assert!(Arc::ptr_eq(
                &records.type_record(dependent).unwrap(),
                &construction.type_record(dependent).unwrap()
            ));
            assert_eq!(
                records.aggregate_identity(receiver),
                construction.records().aggregate_identity(receiver)
            );
            assert!(
                records.aggregate_record(receiver).is_none(),
                "nominal backing grants no layout"
            );
            let reprojected = value
                .source_stores()
                .image_records()
                .selected_stores([dependent, application, binder], [], [receiver])
                .unwrap();
            assert!(
                jai_semantic_model::LayoutStore::new()
                    .layout_of_image(&reprojected.image_records(), application, &target)
                    .is_err(),
                "the reprojected nominal input is not a layout",
            );
            let projected = reprojected.records();
            assert_eq!(
                projected.aggregate_identity(receiver),
                records.aggregate_identity(receiver)
            );
            assert!(projected.aggregate_record(receiver).is_none());
            assert!(Arc::ptr_eq(
                &projected.type_record(application).unwrap(),
                &application_record
            ));
            assert_eq!(
                value.reflection_graph().infos().len(),
                1,
                "receiver is not a reflected child"
            );
        }
        let signature =
            OwnedTypeValue::publish(source.into_stores(), &infos, procedure_root, &target)
                .expect("a generic signature's declared binder type survives publication");
        let signature = OwnedTypeValue::from_published_graph(
            signature.retain_reflection_graph(),
            signature.root(),
        )
        .expect("the emitted message graph retains the same signature inputs");
        assert_eq!(
            signature.type_value().reference(),
            construction.records().type_reference(procedure).unwrap()
        );
        assert!(Arc::ptr_eq(
            &signature
                .source_stores()
                .records()
                .type_record(type_type)
                .unwrap(),
            &construction.type_record(type_type).unwrap()
        ));
        assert!(Arc::ptr_eq(
            &signature
                .source_stores()
                .records()
                .type_record(default_type)
                .unwrap(),
            &construction.type_record(default_type).unwrap(),
        ));
        assert_eq!(
            signature.reflection_graph().infos().len(),
            2,
            "binder input is not a reflected argument or result"
        );
    });
}

#[test]
fn returned_type_value_retains_source_owned_type_info_inputs() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let type_type = stores.types.intern(Type::Primitive(PrimitiveType::Type));
        let any = stores.types.intern(Type::Primitive(PrimitiveType::Any));
        let payload = stores.constants.intern(ConstantValue::Integer(73.into()));
        let boxed = stores.constants.intern(ConstantValue::Any {
            witness: s32,
            payload,
        });
        declare_preload_flags(stores.append_records());

        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Returned_SourceOwned_Type".into(),
            source_fingerprint: 7,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        let provider_source = jai_semantic_model::ExecutableSourceIdentity {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(901),
                instance: jai_base::UnitInstanceFingerprint([0x91; 32]),
            }),
            revision: jai_base::SourceRevision(3),
        };
        let provider_file = jai_base::FileId(901);
        let provider = |identity: jai_semantic_model::AggregateMemberId| {
            jai_semantic_model::ExecutableProviderDeclaration {
                source: provider_source,
                declaration_slot: identity.ordinal + 1,
                declaration_fingerprint: [0x92 + identity.ordinal as u8; 32],
            }
        };
        let access = jai_semantic_model::AggregateMemberAccessPolicy::Lexical(
            jai_semantic_model::AggregateMemberAccess {
                visibility: jai_semantic_model::AggregateMemberVisibility::Module,
                origin: jai_semantic_model::MemberAccessOrigin::Instance {
                    physical: jai_base::UnitFingerprint([0x93; 32]),
                    module_root: jai_base::ModuleRootFingerprint([0x94; 32]),
                },
            },
        );
        let provider_owner = provider_source.owner.instance().unwrap();
        let mut issuer = jai_semantic_model::DeclarationIdentityIssuer::new(
            jai_base::SourceOwnerIdentity::Instance((
                provider_owner.unit,
                jai_semantic_model::FileNamespaceId::Instance(provider_owner.instance),
            )),
            provider_file,
        );
        let mut member_source = |ordinal: u32| jai_semantic_model::AggregateMemberSource {
            logical: issuer.issue().unwrap(),
            owner: jai_base::SourceOwnerIdentity::Instance(provider_owner.unit),
            file: provider_file,
            revision: provider_source.revision,
            declaration: jai_semantic_model::SourceDeclarationOwner(ordinal + 1),
            occurrence: Some(
                jai_semantic_model::AggregateMemberInitializerSource::TokenRange(
                    jai_base::TextRange::new((ordinal * 10) as usize, (ordinal * 10 + 5) as usize),
                ),
            ),
        };
        let source =
            jai_semantic_model::AggregateSourceId::new(901, jai_base::TextRange::new(0, 20));
        let item = jai_semantic_model::AggregateMemberId {
            source,
            range: jai_base::TextRange::new(0, 5),
            ordinal: 0,
        };
        let boxed_member = jai_semantic_model::AggregateMemberId {
            source,
            range: jai_base::TextRange::new(10, 15),
            ordinal: 1,
        };
        let mut associated = jai_semantic_model::MemberProductBuilder::new();
        for (identity, name) in [(item, "Item"), (boxed_member, "Boxed")] {
            associated
                .push(AggregateMemberRecord::authored(
                    identity,
                    name.into(),
                    jai_semantic_model::AggregateMemberSourceSite::Source(member_source(
                        identity.ordinal,
                    )),
                    access,
                    Vec::new(),
                    AggregateDeclaration {
                        ty: jai_semantic_model::AggregateDeclarationType::Final(
                            if identity == item { type_type } else { any },
                        ),
                        value: jai_semantic_model::AggregateDeclarationValue::OwnedConstant,
                    },
                ))
                .expect("SourceOwned declaration");
        }
        {
            let definition = stores.aggregates.get_mut(definition).unwrap();
            definition.set_associated_declarations(associated.finish());
            definition.source_complete = true;
        }
        let source_type = stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });

        let mut type_infos = TypeInfoStore::new();
        let (root, receipt) = {
            let mut construction = stores.construction();
            let receipt = construction
                .records()
                .selected_values([s32, any], [boxed])
                .expect("selected SourceOwned inputs");
            construction
                .authenticates(&receipt)
                .expect("the original producer receipt authenticates");
            let mut inputs = jai_semantic_model::TypeInfoGenerationInputs::default();
            inputs.insert(
                jai_semantic_model::TypeInfoAssociatedDeclarationKey::executable(
                    item,
                    provider_file,
                    provider(item),
                    None,
                ),
                jai_semantic_model::SelectedTypeInfoDeclaration {
                    value: jai_semantic_model::TypeInfoAssociatedDeclarationValue::Type(s32),
                    constant_origin: None,
                    producer_receipt: Some(receipt.clone()),
                    producer_data: None,
                    receipt: receipt.clone(),
                },
            );
            inputs.insert(
                jai_semantic_model::TypeInfoAssociatedDeclarationKey::executable(
                    boxed_member,
                    provider_file,
                    provider(boxed_member),
                    None,
                ),
                jai_semantic_model::SelectedTypeInfoDeclaration {
                    value: jai_semantic_model::TypeInfoAssociatedDeclarationValue::Constant {
                        ty: any,
                        value: boxed,
                    },
                    constant_origin: None,
                    producer_receipt: Some(receipt.clone()),
                    producer_data: None,
                    receipt: receipt.clone(),
                },
            );
            let root = type_infos
                .type_info_with_inputs(
                    &mut construction,
                    source_type,
                    &TargetSpec::linux_x86_64(),
                    &inputs,
                )
                .expect("SourceOwned reflection generation");
            (root, receipt)
        };
        let source = stores.finish();
        let owned = OwnedTypeValue::publish(source, &type_infos, root, &TargetSpec::linux_x86_64())
            .expect("runtime Type value retains its reflection image");
        let graph = owned.reflection_graph();
        let root = graph
            .infos()
            .iter()
            .find(|info| info.name.as_deref() == Some("Returned_SourceOwned_Type"))
            .expect("published aggregate Type_Info");
        let selected = graph
            .generation_inputs
            .get(&root.id)
            .expect("published reflection keeps selected SourceOwned inputs");
        assert_eq!(selected.associated_declarations().count(), 2);
        assert!(selected.associated_declarations().any(|(key, value)| {
            key.member == item
                && matches!(
                    value.value,
                    jai_semantic_model::TypeInfoAssociatedDeclarationValue::Type(ty)
                        if ty == s32
                )
                && value
                    .producer_receipt
                    .as_ref()
                    .is_some_and(|producer| producer.same_inputs(&receipt))
        }));
        assert!(selected.associated_declarations().any(|(key, value)| {
            if key.member != boxed_member {
                return false;
            }
            let jai_semantic_model::TypeInfoAssociatedDeclarationValue::Constant {
                ty,
                value: constant,
            } = value.value
            else {
                return false;
            };
            if ty != any {
                return false;
            }
            let source = owned.source_stores().records();
            let Some(source_constant) = source.constant_record(constant) else {
                return false;
            };
            let ConstantValue::Any { witness, payload } = source_constant.as_ref() else {
                return false;
            };
            *witness == s32
                && matches!(
                    source.constant_record(*payload).as_deref(),
                    Some(ConstantValue::Integer(value)) if value == &73.into()
                )
        }));
        for inputs in graph.generation_inputs.values() {
            for (_, declaration) in inputs.associated_declarations() {
                owned
                    .source_stores()
                    .records()
                    .authenticates(&declaration.receipt)
                    .expect("published declaration receipt authenticates its source image");
            }
        }
    });
}

#[test]
fn republishes_value_equivalent_type_info_receipts_without_replacing_the_graph() {
    jai_base::run_on_compiler_stack(|| {
        use jai_semantic_model::{
            AggregateDeclaration, AggregateDeclarationValue, AggregateMemberAccess,
            AggregateMemberAccessPolicy, AggregateMemberSource, AggregateMemberSourceSite,
            AggregateMemberVisibility, AggregateSourceId, ExecutableProviderDeclaration,
            ExecutableSourceIdentity, MemberProductBuilder, SelectedTypeInfoDeclaration,
            SourceDeclarationOwner, TypeInfoAssociatedDeclarationKey,
            TypeInfoAssociatedDeclarationValue, TypeInfoGenerationInputs,
        };

        fn selected_input(
            owner: &SemanticStoreOwner,
            construction: &mut jai_semantic_model::SemanticConstruction<'_>,
            ty: TypeId,
            constant: jai_semantic_model::ConstId,
        ) -> SelectedTypeInfoDeclaration {
            let producer_receipt = construction
                .records()
                .selected_values([ty], [constant])
                .expect("producer result records");
            let image = construction
                .freeze_selected(&producer_receipt)
                .expect("immutable producer image");
            let producer_data = Arc::new(
                image
                    .project_value_data(owner, &producer_receipt, [ty], [constant])
                    .expect("exact producer data projection"),
            );
            let receipt = construction
                .records()
                .selected_values([ty], [constant])
                .expect("consumer-selected records");
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Constant {
                    ty,
                    value: constant,
                },
                constant_origin: None,
                producer_receipt: Some(producer_receipt),
                producer_data: Some(producer_data),
                receipt,
            }
        }

        let owner = SemanticStoreOwner::new();
        let (
            described_type,
            value_type,
            original_value,
            alternate_value,
            member,
            provider_file,
            provider,
        ) = {
            let mut stores = owner.write();
            declare_preload_flags(stores.append_records());
            let value_type = stores.intern_type(Type::Primitive(PrimitiveType::S64));
            let original_value = stores.intern_constant(ConstantValue::Integer(0x1337.into()));
            let alternate_value = stores.intern_constant(ConstantValue::Integer(0x2468.into()));
            let definition = stores.aggregates_mut().declare(AggregateKey {
                kind: AggregateKind::Struct,
                qualified_name: "Receipt_Reselection_Type".into(),
                source_fingerprint: 0x981,
            });
            jai_semantic_model::test_fixtures::complete_empty_member_products(
                stores.aggregates_mut(),
                definition,
            );
            let member = AggregateMemberId {
                source: AggregateSourceId::new(0x981, jai_base::TextRange::new(0, 8)),
                range: jai_base::TextRange::new(2, 7),
                ordinal: 0,
            };
            let provider_file = jai_base::FileId(0x981);
            let provider_source = ExecutableSourceIdentity {
                owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit: jai_base::UnitId(0x981),
                    instance: jai_base::UnitInstanceFingerprint([0x98; 32]),
                }),
                revision: jai_base::SourceRevision(1),
            };
            let provider_owner = provider_source.owner.instance().unwrap();
            let source = AggregateMemberSource {
                logical: jai_semantic_model::DeclarationIdentityIssuer::new(
                    jai_base::SourceOwnerIdentity::Instance((
                        provider_owner.unit,
                        jai_semantic_model::FileNamespaceId::Instance(provider_owner.instance),
                    )),
                    provider_file,
                )
                .issue()
                .unwrap(),
                owner: jai_base::SourceOwnerIdentity::Instance(provider_owner.unit),
                file: provider_file,
                revision: provider_source.revision,
                declaration: SourceDeclarationOwner(0),
                occurrence: None,
            };
            let declaration_slot = source.declaration.0;
            let mut associated = MemberProductBuilder::new();
            associated
                .push(AggregateMemberRecord::authored(
                    member,
                    "Count".into(),
                    AggregateMemberSourceSite::Source(source),
                    AggregateMemberAccessPolicy::Lexical(AggregateMemberAccess {
                        visibility: AggregateMemberVisibility::Module,
                        origin: jai_semantic_model::MemberAccessOrigin::Instance {
                            physical: jai_base::UnitFingerprint([0x98; 32]),
                            module_root: jai_base::ModuleRootFingerprint([0x99; 32]),
                        },
                    }),
                    Vec::new(),
                    AggregateDeclaration {
                        ty: jai_semantic_model::AggregateDeclarationType::Final(value_type),
                        value: AggregateDeclarationValue::OwnedConstant,
                    },
                ))
                .expect("SourceOwned Count member");
            let definition_record = stores.aggregates_mut().get_mut(definition).unwrap();
            definition_record.set_associated_declarations(associated.finish());
            definition_record.source_complete = true;
            let described_type = stores.intern_type(Type::Aggregate {
                definition,
                arguments: Vec::new(),
            });
            let provider = ExecutableProviderDeclaration {
                source: provider_source,
                declaration_slot,
                declaration_fingerprint: [0x9A; 32],
            };
            (
                described_type,
                value_type,
                original_value,
                alternate_value,
                member,
                provider_file,
                provider,
            )
        };

        let image_a = Arc::new(owner.snapshot());
        let mut construction_a = owner
            .construction_for_image(Arc::clone(&image_a))
            .expect("first consumer image");
        let selection_a = selected_input(&owner, &mut construction_a, value_type, original_value);
        let mut inputs_a = TypeInfoGenerationInputs::default();
        inputs_a.insert(
            TypeInfoAssociatedDeclarationKey::executable(member, provider_file, provider, None),
            selection_a.clone(),
        );
        let mut type_infos = TypeInfoStore::new();
        let root = type_infos
            .type_info_with_inputs(
                &mut construction_a,
                described_type,
                &TargetSpec::linux_x86_64(),
                &inputs_a,
            )
            .expect("first Type_Info graph");
        let first_published =
            publish_type_info_image(&type_infos, image_a.constants(), root).unwrap();
        let first_graph =
            lookup_type_info_image_graph(first_published).expect("first published graph");

        // Advance the semantic image revision without changing any records. A
        // second consumer must authenticate its own receipt for the same values.
        drop(construction_a);
        drop(owner.write());
        let image_b = Arc::new(owner.snapshot());
        let mut construction_b = owner
            .construction_for_image(Arc::clone(&image_b))
            .expect("second consumer image");
        let mut selection_b = selection_a.clone();
        selection_b.receipt = construction_b
            .records()
            .selected_values([value_type], [original_value])
            .expect("second consumer-selected records");
        assert!(!selection_a.receipt.same_inputs(&selection_b.receipt));
        assert!(selection_a.receipt.same_value_records(&selection_b.receipt));
        assert!(
            selection_a
                .producer_receipt
                .as_ref()
                .unwrap()
                .same_inputs(selection_b.producer_receipt.as_ref().unwrap())
        );
        assert!(Arc::ptr_eq(
            selection_a.producer_data.as_ref().unwrap(),
            selection_b.producer_data.as_ref().unwrap()
        ));
        let mut inputs_b = TypeInfoGenerationInputs::default();
        inputs_b.insert(
            TypeInfoAssociatedDeclarationKey::executable(member, provider_file, provider, None),
            selection_b.clone(),
        );
        type_infos
            .type_info_with_inputs(
                &mut construction_b,
                described_type,
                &TargetSpec::linux_x86_64(),
                &inputs_b,
            )
            .expect("same values from another consumer receipt reuse Type_Info");
        let published_again = publish_type_info_image(&type_infos, image_b.constants(), root)
            .expect("value-equivalent receipt must reuse the published graph");
        assert_eq!(published_again, first_published);
        let published_graph =
            lookup_type_info_image_graph(first_published).expect("retained published graph");
        assert_eq!(published_graph.infos(), first_graph.infos());
        assert_eq!(published_graph.constants, first_graph.constants);
        let published_inputs = published_graph
            .generation_inputs
            .get(&first_published)
            .expect("first immutable graph retains its original selection");
        assert!(
            published_inputs
                .associated_declarations()
                .any(|(key, selected)| {
                    key.member == member && selected.receipt.same_inputs(&selection_a.receipt)
                })
        );

        drop(construction_b);
        drop(owner.write());
        let image_c = Arc::new(owner.snapshot());
        let mut construction_c = owner
            .construction_for_image(Arc::clone(&image_c))
            .expect("divergent consumer image");
        let divergent = selected_input(&owner, &mut construction_c, value_type, alternate_value);
        let mut divergent_inputs = TypeInfoGenerationInputs::default();
        divergent_inputs.insert(
            TypeInfoAssociatedDeclarationKey::executable(member, provider_file, provider, None),
            divergent,
        );
        assert!(
            type_infos
                .type_info_with_inputs(
                    &mut construction_c,
                    described_type,
                    &TargetSpec::linux_x86_64(),
                    &divergent_inputs,
                )
                .is_err(),
            "a divergent associated result must not reuse the source Type_Info record"
        );
        assert_eq!(
            publish_type_info_image(&type_infos, image_b.constants(), root),
            Some(first_published),
            "refused divergence must leave the original publication unchanged"
        );
        let after_refusal =
            lookup_type_info_image_graph(first_published).expect("original graph survives refusal");
        assert_eq!(after_refusal.infos(), first_graph.infos());
        assert_eq!(after_refusal.constants, first_graph.constants);
    });
}

#[test]
fn image_publication_preserves_shared_constants_across_overlapping_roots() {
    jai_base::run_on_compiler_stack(|| {
        let (mut stores, mut type_infos, [first_root, second_root], source_payload) =
            shared_constant_carriers();
        let witness = stores
            .types
            .find(&Type::Primitive(PrimitiveType::S32))
            .expect("Any witness type");
        {
            let mut construction = stores.construction();
            type_infos
                .type_info(&mut construction, witness, &TargetSpec::linux_x86_64())
                .expect("source witness Type_Info");
        }
        let local_payload = |root| {
            let TypeInfoData::Struct {
                constant_storage, ..
            } = &type_infos.get(root).expect("local carrier Type_Info").data
            else {
                panic!("expected local struct Type_Info")
            };
            let TypeInfoConstant::Value(ConstantValue::Any { payload, .. }) =
                &constant_storage[0].value
            else {
                panic!("expected local Any constant storage")
            };
            *payload
        };
        let first_local_payload = local_payload(first_root);
        assert_eq!(first_local_payload, source_payload);
        assert_eq!(
            local_payload(second_root),
            first_local_payload,
            "the source roots must share one local constant ID"
        );
        let mut registry = ImageRegistry::new();
        let first = publish_for_test(&mut registry, &type_infos, &stores.constants, first_root)
            .expect("first shared-constant image");
        let root_info = type_infos.get(first_root).expect("first carrier info");
        let witness = match &root_info.data {
            TypeInfoData::Struct {
                constant_storage, ..
            } => match &constant_storage[0].value {
                TypeInfoConstant::Value(ConstantValue::Any { witness, .. }) => *witness,
                other => panic!("expected Any witness constant: {other:?}"),
            },
            other => panic!("expected carrier struct info: {other:?}"),
        };
        let mut graph_infos = BTreeSet::new();
        let mut graph_constants = BTreeSet::new();
        assert!(
            collect_published_type_info(&registry, first, &mut graph_infos, &mut graph_constants)
                .is_some(),
            "the local published graph is closed"
        );
        assert!(
            graph_infos.iter().any(|id| {
                registry.infos.get(id).is_some_and(|info| {
                    info.source.ty.owner() == root_info.source.ty.owner()
                        && info.source.ty.type_id() == witness
                        && info.source.target == root_info.source.target
                })
            }),
            "the published graph keeps the source Type_Info for the Any witness"
        );
        let second = publish_for_test(&mut registry, &type_infos, &stores.constants, second_root)
            .expect("overlapping shared-constant image");
        let payload = |root: TypeInfoId| {
            let TypeInfoData::Struct {
                constant_storage, ..
            } = &registry.infos[&root].data
            else {
                panic!("expected struct Type_Info")
            };
            let TypeInfoConstant::Value(ConstantValue::Any { payload, .. }) =
                &constant_storage[0].value
            else {
                panic!("expected Any constant storage")
            };
            *payload
        };
        let first_payload = payload(first);
        assert_eq!(
            first_payload,
            payload(second),
            "overlapping publication must reuse the source-local constant identity"
        );
        assert!(matches!(
            registry.constants.get(&first_payload),
            Some(ConstantValue::Integer(value)) if value == &7.into()
        ));
    });
}

#[test]
fn image_id_exhaustion_refuses_before_reusing_the_maximum_id() {
    jai_base::run_on_compiler_stack(|| {
        let owner = SemanticStoreOwner::new();
        let occupied = TypeInfo {
            id: TypeInfoId::PublishedImage(u32::MAX),
            source: jai_semantic_model::TypeInfoSource {
                ty: owner
                    .records()
                    .type_reference(jai_semantic_model::TypeId(0))
                    .unwrap(),
                target: TargetSpec::linux_x86_64(),
            },
            kind: TypeInfoKind::Error,
            is_canonical: true,
            size: 0,
            align: 0,
            name: None,
            notes: Vec::new(),
            data: TypeInfoData::None,
        };
        let registry = ImageRegistry {
            infos: BTreeMap::from([(occupied.id, occupied.clone())]),
            ..ImageRegistry::new()
        };
        assert!(
            next_published_id(&registry).is_none(),
            "a live maximum image id must make publication refuse"
        );
        assert_eq!(
            registry.infos.get(&occupied.id),
            Some(&occupied),
            "exhaustion must not overwrite the live image"
        );
    });
}

#[test]
fn image_publication_type_info_exhaustion_leaves_registry_unchanged() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let mut type_infos = TypeInfoStore::new();
        let root = {
            let mut construction = stores.construction();
            type_infos
                .type_info(&mut construction, s32, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let occupied = TypeInfo {
            id: TypeInfoId::PublishedImage(u32::MAX),
            source: type_infos.get(root).unwrap().source,
            kind: TypeInfoKind::Error,
            is_canonical: true,
            size: 0,
            align: 0,
            name: None,
            notes: Vec::new(),
            data: TypeInfoData::None,
        };
        let mut registry = ImageRegistry::new();
        registry.infos.insert(occupied.id, occupied.clone());
        assert!(
            publish_for_test(&mut registry, &type_infos, &stores.constants, root).is_none(),
            "publication must refuse when no TypeInfo image id remains"
        );
        assert_eq!(registry.infos, BTreeMap::from([(occupied.id, occupied)]));
        assert!(registry.sources.is_empty());
    });
}

#[test]
fn image_publication_constant_exhaustion_leaves_registry_unchanged() {
    jai_base::run_on_compiler_stack(|| {
        let (stores, type_infos, [root, _], _) = shared_constant_carriers();
        let mut registry = ImageRegistry::new();
        registry.next_constant = None;
        registry.constants.insert(
            ConstId::PublishedImage(u32::MAX),
            ConstantValue::Integer(99.into()),
        );
        let prior_constants = registry.constants.clone();
        assert!(
            publish_for_test(&mut registry, &type_infos, &stores.constants, root).is_none(),
            "publication must refuse when no constant image id remains"
        );
        assert!(registry.infos.is_empty());
        assert_eq!(registry.constants, prior_constants);
        assert!(registry.sources.is_empty());
        assert_eq!(registry.next_constant, None);
    });
}

#[test]
fn image_publication_refuses_divergent_shared_source_without_replacing_mapping() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let u64 = stores.types.intern(Type::Primitive(PrimitiveType::U64));
        let mut original = TypeInfoStore::new();
        let original_root = {
            let mut construction = stores.construction();
            original
                .type_info(&mut construction, s32, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let mut registry = ImageRegistry::new();
        let original_published =
            publish_for_test(&mut registry, &original, &stores.constants, original_root).unwrap();
        let original_info = registry.infos[&original_published].clone();
        let source_key = Arc::as_ptr(&original.identity()) as usize;
        let original_mappings = registry.sources[&source_key].local_to_published.clone();

        let mut divergent = original.clone();
        divergent.truncate(0);
        let divergent_root = {
            let mut construction = stores.construction();
            divergent
                .type_info(&mut construction, u64, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        assert_eq!(
            divergent_root, original_root,
            "the fixture must reuse the source-local id for a different type"
        );
        assert!(
            publish_for_test(&mut registry, &divergent, &stores.constants, divergent_root)
                .is_none(),
            "a reused source-local id with different content must refuse publication"
        );
        assert_eq!(registry.infos[&original_published], original_info);
        assert_eq!(
            registry.sources[&source_key].local_to_published,
            original_mappings
        );
        assert_eq!(
            publish_for_test(&mut registry, &original, &stores.constants, original_root),
            Some(original_published),
            "refusal must leave the original source mapping usable"
        );
    });
}

#[test]
fn image_publication_keeps_equal_local_ids_from_fresh_owners_distinct() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let u64 = stores.types.intern(Type::Primitive(PrimitiveType::U64));
        let mut first_store = TypeInfoStore::new();
        let first_local = {
            let mut construction = stores.construction();
            first_store
                .type_info(&mut construction, s32, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let mut second_store = TypeInfoStore::new();
        let second_local = {
            let mut construction = stores.construction();
            second_store
                .type_info(&mut construction, u64, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        assert_eq!(first_local, TypeInfoId::Interned(0));
        assert_eq!(second_local, first_local);

        let mut registry = ImageRegistry::new();
        let first =
            publish_for_test(&mut registry, &first_store, &stores.constants, first_local).unwrap();
        let second = publish_for_test(
            &mut registry,
            &second_store,
            &stores.constants,
            second_local,
        )
        .unwrap();
        assert_ne!(first, second);
        assert!(matches!(
            &registry.infos[&first].data,
            TypeInfoData::Integer {
                width: 32,
                signed: true
            }
        ));
        assert!(matches!(
            &registry.infos[&second].data,
            TypeInfoData::Integer {
                width: 64,
                signed: false
            }
        ));
    });
}

#[test]
fn image_handles_require_published_present_registry_entries() {
    jai_base::run_on_compiler_stack(|| {
        assert!(
            lookup_type_info_handle(TypeInfoId::Interned(0)).is_none(),
            "local ids must not enter the image handle path"
        );
        assert!(
            lookup_type_info_handle(TypeInfoId::PublishedImage(u32::MAX)).is_none(),
            "missing image ids must not enter the image handle path"
        );
    });
}

#[test]
fn image_publication_preserves_semantic_types_in_constant_storage() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticSourceStores::new();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let any_type = stores.types.intern(Type::Primitive(PrimitiveType::Any));
        let procedure = stores.types.intern(Type::Procedure {
            parameters: Vec::<ProcedureParameter>::new(),
            returns: Vec::new(),
            return_names: Vec::new(),
            directives: Default::default(),
            must_returns: Vec::new(),
            generic_parameters: Vec::new(),
            calling_convention: CallingConvention::Jai,
            context: false,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let mut stores = SemanticStoreOwner::from_fixture_stores(stores)
            .snapshot()
            .builder();
        let payload_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "ImagePayload".into(),
            source_fingerprint: 1,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            payload_definition,
        );
        stores
            .aggregates
            .get_mut(payload_definition)
            .unwrap()
            .publish_test_fields(vec![
                (
                    "callback".into(),
                    jai_semantic_model::test_fixtures::default_field(procedure),
                    Vec::new(),
                ),
                (
                    "any".into(),
                    jai_semantic_model::test_fixtures::default_field(any_type),
                    Vec::new(),
                ),
            ]);
        stores
            .aggregates
            .get_mut(payload_definition)
            .unwrap()
            .source_complete = true;
        let payload_type = stores.types.intern(Type::Aggregate {
            definition: payload_definition,
            arguments: Vec::new(),
        });
        let array_type = stores.types.intern(Type::ArrayView {
            element: payload_type,
        });
        let backing_type = stores.types.intern(Type::FixedArray {
            element: payload_type,
            length: 1,
        });
        declare_preload_flags(stores.append_records());
        let scalar = stores.constants.intern(ConstantValue::Integer(7.into()));
        let nested_any = stores.constants.intern(ConstantValue::Any {
            witness: s32,
            payload: scalar,
        });
        let procedure_constant = stores.constants.intern(ConstantValue::Procedure {
            symbol: "image_fixture_proc".into(),
            ty: procedure,
            callable: jai_semantic_model::ExecutableCallableIdentity {
                origin: jai_semantic_model::ExecutableCallableOrigin::Declaration {
                    provider: jai_semantic_model::ExecutableProviderDeclaration {
                        source: jai_semantic_model::ExecutableSourceIdentity {
                            owner: jai_base::SourceOwnerIdentity::Instance(
                                jai_base::InstanceSourceOwner {
                                    unit: jai_base::UnitId(31),
                                    instance: jai_base::UnitInstanceFingerprint([31; 32]),
                                },
                            ),
                            revision: jai_base::SourceRevision(1),
                        },
                        declaration_slot: 7,
                        declaration_fingerprint: [7; 32],
                    },
                    body_slot: 7,
                    body_fingerprint: [7; 32],
                },
                specialization: None,
            },
        });
        let nested_aggregate = stores.constants.intern(ConstantValue::Aggregate {
            ty: payload_type,
            fields: vec![
                (Some("callback".into()), procedure_constant),
                (Some("any".into()), nested_any),
            ],
        });
        let backing = stores.constants.intern(ConstantValue::Aggregate {
            ty: backing_type,
            fields: vec![(None, nested_aggregate)],
        });
        let descriptor_value = ConstantValue::ArrayDescriptor {
            ty: array_type,
            data: backing,
            count: 1.into(),
            capacity: None,
        };

        let mut store = TypeInfoStore::new();
        let root_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "ImageCarrier".into(),
            source_fingerprint: 2,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            root_definition,
        );
        let mut members = vec![
            (
                "callback".into(),
                jai_semantic_model::test_fixtures::default_field(procedure),
                Vec::new(),
            ),
            (
                "any".into(),
                jai_semantic_model::test_fixtures::default_field(any_type),
                Vec::new(),
            ),
        ];
        for (index, primitive) in [
            PrimitiveType::Void,
            PrimitiveType::Bool,
            PrimitiveType::U8,
            PrimitiveType::U16,
            PrimitiveType::U32,
            PrimitiveType::U64,
            PrimitiveType::U128,
            PrimitiveType::S8,
            PrimitiveType::S16,
            PrimitiveType::S32,
            PrimitiveType::S64,
            PrimitiveType::S128,
            PrimitiveType::F32,
            PrimitiveType::F64,
            PrimitiveType::String,
            PrimitiveType::Type,
            PrimitiveType::Any,
            PrimitiveType::Code,
            PrimitiveType::CodeNode,
        ]
        .into_iter()
        .enumerate()
        {
            let pointee = stores.types.intern(Type::Primitive(primitive));
            let pointer = stores.types.intern(Type::Pointer {
                pointee,
                typed: true,
            });
            members.push((
                format!("pointer_{index}"),
                jai_semantic_model::test_fixtures::default_field(pointer),
                Vec::new(),
            ));
        }
        let root = stores.aggregates.get_mut(root_definition).unwrap();
        root.parameters = vec![GenericParameter {
            name: "values".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(array_type),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }];
        root.publish_test_fields(members);
        root.source_complete = true;
        let root_type = stores.types.intern(Type::Aggregate {
            definition: root_definition,
            arguments: vec![AggregateArgument::Constant(descriptor_value)],
        });
        let root_info = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, root_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        assert!(
            store.get(TypeInfoId::Interned(procedure.0)).is_some(),
            "fixture must collide a semantic procedure TypeId with a local TypeInfoId"
        );

        let published = publish_type_info_image(&store, &stores.constants, root_info).unwrap();
        let TypeInfoData::Struct {
            constant_storage, ..
        } = lookup_type_info_image(published).unwrap().data
        else {
            panic!("expected published struct image")
        };
        let jai_semantic_model::TypeInfoConstant::Value(ConstantValue::ArrayDescriptor {
            ty: published_array_type,
            data: published_backing,
            ..
        }) = &constant_storage[0].value
        else {
            panic!("expected array descriptor in constant storage")
        };
        assert_eq!(
            *published_array_type, array_type,
            "semantic array TypeId must not be interpreted as a TypeInfoId"
        );
        assert_ne!(*published_backing, backing);
        assert!(matches!(backing, ConstId::Interned(_)));
        assert!(matches!(published_backing, ConstId::PublishedImage(_)));
        let ConstantValue::Aggregate {
            ty: published_backing_type,
            fields,
        } = lookup_type_info_image_constant(*published_backing).unwrap()
        else {
            panic!("expected published array backing")
        };
        assert_eq!(
            published_backing_type, backing_type,
            "semantic backing TypeId must remain local"
        );
        let nested_id = fields.first().map(|(_, id)| *id).unwrap();
        assert!(matches!(nested_id, ConstId::PublishedImage(_)));
        let ConstantValue::Aggregate {
            ty: published_payload_type,
            fields,
        } = lookup_type_info_image_constant(nested_id).unwrap()
        else {
            panic!("expected published payload aggregate")
        };
        assert_eq!(
            published_payload_type, payload_type,
            "semantic aggregate TypeId must remain local"
        );
        let published_procedure = fields
            .iter()
            .find_map(|(name, id)| {
                (name.as_deref() == Some("callback"))
                    .then(|| lookup_type_info_image_constant(*id).unwrap())
            })
            .unwrap();
        let ConstantValue::Procedure {
            ty: published_procedure_type,
            ..
        } = published_procedure
        else {
            panic!("expected published procedure constant")
        };
        assert_eq!(
            published_procedure_type, procedure,
            "semantic procedure TypeId must survive publication"
        );
        let published_any = fields
            .iter()
            .find_map(|(name, id)| {
                (name.as_deref() == Some("any"))
                    .then(|| lookup_type_info_image_constant(*id).unwrap())
            })
            .unwrap();
        let ConstantValue::Any { witness, payload } = published_any else {
            panic!("expected published Any constant")
        };
        assert_eq!(witness, s32, "Any witness is a semantic TypeId");
        assert_ne!(payload, scalar);
        assert!(
            matches!(lookup_type_info_image_constant(payload), Some(ConstantValue::Integer(value)) if value == 7.into()),
            "Any payload must resolve in the published constant graph"
        );
    });
}

#[test]
fn image_publication_closes_struct_tagged_binding_constants() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let scalar = stores.constants.intern(ConstantValue::Integer(3.into()));
        let tagged_binding = stores.constants.intern(ConstantValue::Any {
            witness: s32,
            payload: scalar,
        });
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "TaggedImageCarrier".into(),
            source_fingerprint: 4,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        stores
            .aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(vec![(
                "callback".into(),
                jai_semantic_model::FieldSpec {
                    ty: jai_semantic_model::FieldTypeSpec::Known(s32),
                    initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
                    union_tag: Some(tagged_binding).into(),
                    layout: jai_semantic_model::AggregateMemberLayout {
                        alignment: None,
                        placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                    },
                    exposure: jai_semantic_model::AggregateMemberExposure::Direct,
                },
                Vec::new(),
            )]);
        stores
            .aggregates
            .get_mut(definition)
            .unwrap()
            .source_complete = true;
        let root_type = stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let mut store = TypeInfoStore::new();
        let root = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, root_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let published = publish_type_info_image(&store, &stores.constants, root).unwrap();
        let TypeInfoData::Struct {
            tagged_union_bindings,
            ..
        } = lookup_type_info_image(published).unwrap().data
        else {
            panic!("expected published tagged struct image")
        };
        let published_tag = tagged_union_bindings.first().map(|(_, id)| *id).unwrap();
        let ConstantValue::Any { witness, payload } =
            lookup_type_info_image_constant(published_tag).unwrap()
        else {
            panic!("expected published tagged binding Any constant")
        };
        assert_eq!(witness, s32);
        assert_ne!(payload, scalar);
        assert!(
            matches!(lookup_type_info_image_constant(payload), Some(ConstantValue::Integer(value)) if value == 3.into())
        );
    });
}

#[test]
fn image_publication_rejects_missing_nested_constant_edges() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let any = stores.types.intern(Type::Primitive(PrimitiveType::Any));
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "MissingImageEdge".into(),
            source_fingerprint: 3,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        stores.aggregates.get_mut(definition).unwrap().parameters = vec![GenericParameter {
            name: "value".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(any),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }];
        stores
            .aggregates
            .get_mut(definition)
            .unwrap()
            .source_complete = true;
        declare_preload_flags(stores.append_records());
        let payload = stores.constants.intern(ConstantValue::Integer(1.into()));
        let root_type = stores.types.intern(Type::Aggregate {
            definition,
            arguments: vec![AggregateArgument::Constant(ConstantValue::Any {
                witness: any,
                payload,
            })],
        });
        let mut store = TypeInfoStore::new();
        let root = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, root_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        assert!(
            publish_type_info_image(&store, &jai_semantic_model::ConstantInterner::new(), root)
                .is_none(),
            "a missing Any payload must refuse publication"
        );
    });
}

#[test]
fn image_publication_rejects_cyclic_nested_constant_edges() {
    jai_base::run_on_compiler_stack(|| {
        let mut source = SemanticSourceStores::new();
        assert_eq!(
            source.constants.intern(ConstantValue::Integer(1.into())),
            ConstId::Interned(0)
        );
        let mut stores = SemanticStoreOwner::from_fixture_stores(source)
            .snapshot()
            .builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "CyclicImageEdge".into(),
            source_fingerprint: 5,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            definition,
        );
        stores.aggregates.get_mut(definition).unwrap().parameters = vec![GenericParameter {
            name: "value".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(s32),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }];
        stores
            .aggregates
            .get_mut(definition)
            .unwrap()
            .source_complete = true;
        // Reflection authenticates the valid source graph first. Publication
        // below must independently reject a cyclic graph at the same IDs.
        let mut cyclic = jai_semantic_model::ConstantInterner::new();
        let cycle = cyclic.intern(ConstantValue::Aggregate {
            ty: s32,
            fields: vec![(None, ConstId::Interned(0))],
        });
        assert_eq!(
            cycle,
            ConstId::Interned(0),
            "the fixture must exercise a self-referential constant ID"
        );
        declare_preload_flags(stores.append_records());
        let cycle_value = cyclic.get(cycle).unwrap().clone();
        let root_type = stores.types.intern(Type::Aggregate {
            definition,
            arguments: vec![AggregateArgument::Constant(cycle_value)],
        });
        let mut store = TypeInfoStore::new();
        let root = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, root_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        assert!(
            publish_type_info_image(&store, &cyclic, root).is_none(),
            "a cyclic constant graph must refuse publication"
        );
    });
}

#[test]
fn image_publication_preserves_shared_constant_dag_edges() {
    jai_base::run_on_compiler_stack(|| {
        let mut stores = SemanticStoreOwner::new().snapshot().builder();
        let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let leaf_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "SharedLeaf".into(),
            source_fingerprint: 6,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            leaf_definition,
        );
        stores
            .aggregates
            .get_mut(leaf_definition)
            .unwrap()
            .publish_test_fields(vec![(
                "value".into(),
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            )]);
        stores
            .aggregates
            .get_mut(leaf_definition)
            .unwrap()
            .source_complete = true;
        let leaf_type = stores.types.intern(Type::Aggregate {
            definition: leaf_definition,
            arguments: Vec::new(),
        });
        let branch_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "SharedBranch".into(),
            source_fingerprint: 7,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            branch_definition,
        );
        stores
            .aggregates
            .get_mut(branch_definition)
            .unwrap()
            .publish_test_fields(vec![
                (
                    "left".into(),
                    jai_semantic_model::test_fixtures::default_field(leaf_type),
                    Vec::new(),
                ),
                (
                    "right".into(),
                    jai_semantic_model::test_fixtures::default_field(leaf_type),
                    Vec::new(),
                ),
            ]);
        stores
            .aggregates
            .get_mut(branch_definition)
            .unwrap()
            .source_complete = true;
        let branch_type = stores.types.intern(Type::Aggregate {
            definition: branch_definition,
            arguments: Vec::new(),
        });
        let root_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "SharedRoot".into(),
            source_fingerprint: 8,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            root_definition,
        );
        stores
            .aggregates
            .get_mut(root_definition)
            .unwrap()
            .publish_test_fields(vec![
                (
                    "left".into(),
                    jai_semantic_model::test_fixtures::default_field(branch_type),
                    Vec::new(),
                ),
                (
                    "right".into(),
                    jai_semantic_model::test_fixtures::default_field(branch_type),
                    Vec::new(),
                ),
            ]);
        stores
            .aggregates
            .get_mut(root_definition)
            .unwrap()
            .source_complete = true;
        let root_payload_type = stores.types.intern(Type::Aggregate {
            definition: root_definition,
            arguments: Vec::new(),
        });
        declare_preload_flags(stores.append_records());
        let scalar = stores.constants.intern(ConstantValue::Integer(9.into()));
        let leaf = stores.constants.intern(ConstantValue::Aggregate {
            ty: leaf_type,
            fields: vec![(Some("value".into()), scalar)],
        });
        let branch = stores.constants.intern(ConstantValue::Aggregate {
            ty: branch_type,
            fields: vec![(Some("left".into()), leaf), (Some("right".into()), leaf)],
        });
        let root_value = stores.constants.intern(ConstantValue::Aggregate {
            ty: root_payload_type,
            fields: vec![
                (Some("left".into()), branch),
                (Some("right".into()), branch),
            ],
        });
        let carrier_definition = stores.aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "SharedCarrier".into(),
            source_fingerprint: 9,
        });
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut stores.aggregates,
            carrier_definition,
        );
        stores
            .aggregates
            .get_mut(carrier_definition)
            .unwrap()
            .parameters = vec![GenericParameter {
            name: "value".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(root_payload_type),
            restriction: None,
            compile_time: true,
            identity: None,
            default: jai_semantic_model::GenericParameterDefault::Absent,
        }];
        stores
            .aggregates
            .get_mut(carrier_definition)
            .unwrap()
            .source_complete = true;
        let root_constant = stores.constants.get(root_value).unwrap().clone();
        let carrier_type = stores.types.intern(Type::Aggregate {
            definition: carrier_definition,
            arguments: vec![AggregateArgument::Constant(root_constant)],
        });
        let mut store = TypeInfoStore::new();
        let root = {
            let mut construction = stores.construction();
            store
                .type_info(&mut construction, carrier_type, &TargetSpec::linux_x86_64())
                .unwrap()
        };
        let published = publish_type_info_image(&store, &stores.constants, root).unwrap();
        let TypeInfoData::Struct {
            constant_storage, ..
        } = lookup_type_info_image(published).unwrap().data
        else {
            panic!("expected shared-DAG carrier image")
        };
        let jai_semantic_model::TypeInfoConstant::Value(ConstantValue::Aggregate {
            fields: root_fields,
            ..
        }) = &constant_storage[0].value
        else {
            panic!("expected shared-DAG root constant")
        };
        let published_branch_left = root_fields
            .iter()
            .find_map(|(name, id)| (name.as_deref() == Some("left")).then_some(*id))
            .unwrap();
        let published_branch_right = root_fields
            .iter()
            .find_map(|(name, id)| (name.as_deref() == Some("right")).then_some(*id))
            .unwrap();
        assert_eq!(
            published_branch_left, published_branch_right,
            "shared branch constants must retain one published identity"
        );
        let ConstantValue::Aggregate {
            fields: branch_fields,
            ..
        } = lookup_type_info_image_constant(published_branch_left).unwrap()
        else {
            panic!("expected shared branch constant")
        };
        let published_leaf_left = branch_fields
            .iter()
            .find_map(|(name, id)| (name.as_deref() == Some("left")).then_some(*id))
            .unwrap();
        let published_leaf_right = branch_fields
            .iter()
            .find_map(|(name, id)| (name.as_deref() == Some("right")).then_some(*id))
            .unwrap();
        assert_eq!(
            published_leaf_left, published_leaf_right,
            "shared leaf constants must retain one published identity"
        );
        assert!(
            matches!(lookup_type_info_image_constant(published_leaf_left), Some(ConstantValue::Aggregate { ty, .. }) if ty == leaf_type)
        );
    });
}

#[test]
fn local_handles_preserve_clone_identity_and_reject_foreign_numeric_ids() {
    jai_base::run_on_compiler_stack(|| {
        let first = TypeInfoStore::new();
        let clone = first.clone();
        let foreign = TypeInfoStore::new();
        let left = TypeInfoHandle::local(&first, TypeInfoId::Interned(7));
        assert_eq!(left, TypeInfoHandle::local(&clone, TypeInfoId::Interned(7)));
        assert!(left.belongs_to(&clone));
        assert_ne!(
            left,
            TypeInfoHandle::local(&foreign, TypeInfoId::Interned(7))
        );
        assert_eq!(
            left.child(TypeInfoId::Interned(8)),
            TypeInfoHandle::local(&clone, TypeInfoId::Interned(8))
        );
    });
}

#[test]
fn local_handles_retain_original_graph_and_semantic_receipts_after_owner_retirement() {
    jai_base::run_on_compiler_stack(|| {
        let target = TargetSpec::linux_x86_64();
        let (handle, child, pointer, element, source_owner) = {
            let owner = SemanticStoreOwner::new();
            let mut construction = owner.construction();
            let element = construction.intern_type(Type::Primitive(PrimitiveType::S32));
            let pointer = construction.intern_type(Type::Pointer {
                pointee: element,
                typed: true,
            });
            let mut infos = TypeInfoStore::new();
            let unrelated = construction.intern_type(Type::Primitive(PrimitiveType::U64));
            let unrelated_id = infos
                .type_info(&mut construction, unrelated, &target)
                .unwrap();
            let root = infos
                .type_info(&mut construction, pointer, &target)
                .unwrap();
            let handle = TypeInfoHandle::local(&infos, root);
            assert!(handle.local_graph().unwrap().get(unrelated_id).is_none());
            let TypeInfoData::Pointer {
                pointee,
                typed: true,
            } = &handle.local_record().unwrap().data
            else {
                panic!("original typed pointer record");
            };
            let child = handle.child(*pointee);
            infos.truncate(0);
            assert!(infos.is_empty());
            (handle, child, pointer, element, owner.owner_id())
        };
        let root = handle.local_record().unwrap();
        assert_eq!(root.source.ty.owner(), source_owner);
        assert_eq!(root.source.ty.type_id(), pointer);
        assert_eq!(root.source.target, target);
        let child_record = child.local_record().unwrap();
        assert_eq!(child_record.kind, TypeInfoKind::Integer);
        assert_eq!(child_record.size, 4);
        assert_eq!(child_record.source.ty.type_id(), element);
        let receipt = handle
            .local_graph()
            .unwrap()
            .semantic_receipt(handle.id(), &target)
            .unwrap();
        assert_eq!(receipt.root_type(), pointer);
        assert_eq!(receipt.owner_id(), source_owner);
        assert!(receipt.types().iter().any(|(id, record)| {
            *id == element && **record == Type::Primitive(PrimitiveType::S32)
        }));
        assert_eq!(
            child
                .local_graph()
                .unwrap()
                .semantic_receipt(child.id(), &target)
                .unwrap()
                .root_type(),
            element
        );
    });
}
