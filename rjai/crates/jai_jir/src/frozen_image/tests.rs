use std::collections::BTreeSet;

use jai_base::{FileId, UnitId};
use jai_codetree::CodeTreeStore;
use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateMemberId, AggregateMemberRecord, AggregateSourceId, EnumMemberBuilder,
    EnumMemberPublication, EnumValue, SemanticStoreOwner, SemanticStoresBuilder, TypeInfoStore,
};

use super::*;
use crate::SignatureId;

fn void_function(signature: SignatureId) -> Function {
    let mut builder =
        super::super::FunctionBuilder::new(signature, super::super::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: super::super::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    builder.finish().expect("void function")
}

fn expression_tree(unit: UnitId, file: FileId, source: &[u8]) -> jai_codetree::CodeTree {
    let (fragment, diagnostics) = jai_ir::Fragment::parse_generated_expression(
        file,
        source.into(),
        jai_ir::FragmentOrigin::Authored,
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    jai_codetree::fragment_tree(
        jai_codetree::ScopeRef {
            source: unit.into(),
            file,
            scope: 0,
        },
        &fragment,
        jai_codetree::CodeSyntaxContextId(0),
    )
    .unwrap()
    .unwrap()
}

#[test]
fn wrong_universe_diagnostic_hides_process_local_ids() {
    let error = FrozenSemanticImageError::WrongUniverse {
        expected: SemanticUniverseId::fresh(),
        actual: SemanticUniverseId::fresh(),
    };
    assert_eq!(
        error.to_string(),
        "semantic image belongs to a different universe"
    );
}

#[test]
fn frozen_executable_shares_only_its_sealed_store_backing() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let freeze = || {
        FrozenSemanticImage::from_function(
            owner.snapshot(),
            target,
            MetadataOwnerId(39),
            std::iter::empty(),
            std::iter::empty(),
            &void_function(SignatureId(39)),
        )
        .expect("freeze executable")
    };
    let image = freeze();
    let retained = image.source_stores_arc();
    assert!(std::ptr::eq(image.source_stores(), retained.as_ref()));
    assert!(image.matches_backing(
        retained.constants(),
        retained.types(),
        retained.aggregates(),
        &target,
    ));

    let independently_sealed = freeze();
    assert_eq!(
        independently_sealed.source_stores().revision(),
        retained.revision()
    );
    assert!(!independently_sealed.matches_backing(
        retained.constants(),
        retained.types(),
        retained.aggregates(),
        &target,
    ));
}

#[test]
#[ignore = "opt-in frozen semantic manifest growth control"]
fn fixed_frozen_roots_exclude_growing_unrelated_source_records() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let byte = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let array = owner.intern_type(Type::FixedArray {
        element: byte,
        length: 7,
    });
    let constant = owner.intern_constant(ConstantValue::Integer(73.into()));
    let function = void_function(SignatureId(49));
    let roots = FrozenSemanticRoots::new([array], [constant], [], []);
    let mut unrelated = Vec::new();
    let mut baseline = None;
    for count in [0, 32, 256] {
        for index in unrelated.len()..count {
            unrelated.push((
                owner.intern_type(Type::FixedArray {
                    element: byte,
                    length: 100 + index as u64,
                }),
                owner.intern_constant(ConstantValue::Integer((1000 + index as u64).into())),
            ));
        }
        let stores = owner.snapshot();
        for &(ty, value) in &unrelated {
            assert!(stores.types().get(ty).is_some());
            assert!(stores.constants().get(value).is_some());
        }
        let image = FrozenSemanticImage::from_function_with_roots(
            stores,
            target,
            MetadataOwnerId(49),
            [],
            [],
            roots.clone(),
            &function,
        )
        .expect("fixed demanded roots seal from the complete snapshot");
        let manifest = image.demand_manifest();
        assert_eq!(&*baseline.get_or_insert_with(|| manifest.clone()), manifest);
        assert!(manifest.contains_type(byte));
        assert_eq!(
            image.get_type(array),
            Some(&Type::FixedArray {
                element: byte,
                length: 7
            })
        );
        assert_eq!(
            image.get_constant(constant),
            Some(&ConstantValue::Integer(73.into()))
        );
        for &(ty, value) in &unrelated {
            assert!(image.get_type(ty).is_none());
            assert!(image.get_constant(value).is_none());
        }
        image.authorize_function(&function).unwrap();
        eprintln!(
            "fixed_frozen_roots unrelated_types={count} unrelated_constants={count} demanded_types={} demanded_constants={}",
            manifest.types().len(),
            manifest.constants().len()
        );
    }
}

#[test]
fn frozen_image_matches_the_exact_physical_target_semantics() {
    let target = TargetSpec::linux_x86_64();
    let owner = MetadataOwnerId(39);
    let stores = SemanticStoreOwner::new().snapshot();
    let image = FrozenSemanticImage::from_function(
        stores,
        target,
        owner,
        std::iter::empty(),
        std::iter::empty(),
        &void_function(SignatureId(39)),
    )
    .expect("freeze target identity");
    assert!(image.matches_target(&target));
    image
        .validate_identity(image.universe_id(), &target, owner)
        .expect("matching physical target identity");

    let other = TargetSpec::with_layout(
        jai_semantic_model::Target::LinuxX64,
        target.layout().with_int_size(4),
    )
    .unwrap();
    assert!(!image.matches_target(&other));
    assert_eq!(
        image.validate_identity(image.universe_id(), &other, owner),
        Err(FrozenSemanticImageError::WrongTarget)
    );
}

fn type_info_store(
    owner: MetadataOwnerId,
    stores: &mut SemanticStoresBuilder,
    type_id: TypeId,
    target: &TargetSpec,
) -> TypeInfoStore {
    let mut store = TypeInfoStore::new();
    store.set_metadata_owner(owner);
    let mut construction = stores.construction();
    store
        .type_info(&mut construction, type_id, target)
        .expect("TypeInfo");
    store
}

fn declare_type_info_layouts(stores: &mut SemanticStoresBuilder, names: &[&str]) {
    for name in names.iter().copied() {
        let definition = if let Some(definition) = stores
            .aggregates
            .find_canonical(jai_semantic_model::AggregateKind::Struct, name)
        {
            definition
        } else {
            let definition = stores.aggregates.declare(jai_semantic_model::AggregateKey {
                kind: jai_semantic_model::AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: 0,
            });
            jai_semantic_model::test_fixtures::complete_empty_member_products(
                &mut stores.aggregates,
                definition,
            );
            stores
                .aggregates
                .get_mut(definition)
                .expect("Type_Info layout declaration")
                .source_complete = true;
            assert_eq!(
                stores
                    .aggregates
                    .find_canonical(jai_semantic_model::AggregateKind::Struct, name),
                Some(definition),
                "Type_Info ABI fixture `{name}` must be canonically discoverable"
            );
            definition
        };
        stores.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        assert!(
            stores
                .types
                .find(&Type::Aggregate {
                    definition,
                    arguments: Vec::new(),
                })
                .is_some(),
            "Type_Info ABI fixture `{name}` needs its aggregate type"
        );
    }
}

fn declare_type_info_layouts_in_owner(owner: &SemanticStoreOwner, names: &[&str]) {
    for name in names.iter().copied() {
        let definition = {
            let mut aggregates = owner.aggregates_mut();
            if let Some(existing) =
                aggregates.find_canonical(jai_semantic_model::AggregateKind::Struct, name)
            {
                existing
            } else {
                let definition = aggregates.declare(jai_semantic_model::AggregateKey {
                    kind: jai_semantic_model::AggregateKind::Struct,
                    qualified_name: name.into(),
                    source_fingerprint: 0,
                });
                jai_semantic_model::test_fixtures::complete_empty_member_products(
                    &mut aggregates,
                    definition,
                );
                aggregates
                    .get_mut(definition)
                    .expect("Type_Info layout declaration")
                    .source_complete = true;
                definition
            }
        };
        owner.types_mut().intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
    }
}

#[test]
fn manifest_refuses_a_lost_constant_child_even_when_its_issuer_is_live() {
    let owner = SemanticStoreOwner::new();
    let element = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let ty = owner.intern_type(Type::FixedArray { element, length: 1 });
    let child = owner.intern_constant(ConstantValue::Integer(73.into()));
    let parent = owner.intern_constant(ConstantValue::Aggregate {
        ty,
        fields: vec![(None, child)],
    });
    let unrelated = owner.intern_constant(ConstantValue::Integer(99.into()));
    let issuer = owner.snapshot();
    // Both images carry the actual aggregate-valued operand. Only one has
    // its child record, which is not an explicit Program root.
    let seal = |constants: &[jai_semantic_model::ConstId]| {
        let selection = issuer
            .image_records()
            .selected_stores([element, ty], constants.iter().copied(), [])
            .unwrap();
        FrozenSemanticImage::from_image_records_with_roots(
            &selection.image_records(),
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(49),
            [],
            [],
            FrozenSemanticRoots::new([], [parent], [], []),
            [&void_function(SignatureId(49))],
        )
    };
    assert!(
        matches!(seal(&[parent]), Err(FrozenSemanticImageError::MissingConstant(id)) if id == child)
    );
    let image = seal(&[parent, child]).unwrap();
    assert_eq!(
        image.get_constant(child),
        Some(&ConstantValue::Integer(73.into()))
    );
    assert!(image.get_constant(unrelated).is_none());
}

#[test]
fn completed_construction_helpers_seal_without_unselected_live_records() {
    let owner = SemanticStoreOwner::new();
    let byte = owner.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U8));
    let unrelated_source_type = owner.intern_type(Type::FixedArray {
        element: byte,
        length: 3,
    });
    let unrelated_source_constant = owner.intern_constant(ConstantValue::Integer(31.into()));
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&source)).unwrap();
    let element = construction.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::U16));
    let hidden_type = owner.intern_type(Type::FixedArray { element, length: 5 });
    let hidden_constant = owner.intern_constant(ConstantValue::Integer(53.into()));
    let array = construction.intern_type(Type::FixedArray { element, length: 7 });
    let constant = construction.intern_constant(ConstantValue::Integer(73.into()));
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([array], [constant])
        .unwrap();
    let completed = construction.freeze_selected(&selected).unwrap();
    let later = owner.intern_constant(ConstantValue::Integer(91.into()));
    let function = void_function(SignatureId(49));
    let roots = FrozenSemanticRoots::new([array], [constant], [], []);
    let image = FrozenSemanticImage::from_image_records_with_roots(
        &completed.image_records(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(49),
        [],
        [],
        roots.clone(),
        [&function],
    )
    .expect("completed helpers are retained without a live snapshot");
    assert!(
        matches!(image.get_type(array), Some(Type::FixedArray { element: actual, length: 7 }) if *actual == element)
    );
    assert_eq!(
        image.get_constant(constant),
        Some(&ConstantValue::Integer(73.into()))
    );
    assert!(image.types().get(hidden_type).is_none());
    assert!(image.types().get(unrelated_source_type).is_none());
    assert!(image.constants().get(unrelated_source_constant).is_none());
    assert!(image.constants().get(hidden_constant).is_none());
    assert!(image.constants().get(later).is_none());
    image.types().verify().unwrap();
    image.constants().verify().unwrap();
    image.authorize_function(&function).unwrap();
    let mut layouts = jai_semantic_model::LayoutStore::new();
    let layout = layouts
        .layout_of(image.types(), image.aggregates(), array, image.target())
        .unwrap();
    assert_eq!(layouts.get(layout).unwrap().size, 14);
    assert!(matches!(
        FrozenSemanticImage::from_image_records_with_roots(
            &source.image_records(), TargetSpec::linux_x86_64(), MetadataOwnerId(49),
            [], [], roots, [&function],
        ),
        Err(FrozenSemanticImageError::MissingType(id)) if id == array
    ));
    assert!(matches!(
        FrozenSemanticImage::from_image_records_with_roots(
            &completed.image_records(), TargetSpec::linux_x86_64(), MetadataOwnerId(49),
            [], [], FrozenSemanticRoots::new([], [later], [], []), [&function],
        ),
        Err(FrozenSemanticImageError::MissingConstant(id)) if id == later
    ));
}

fn canonical_any_header(types: &mut TypeInterner, aggregates: &mut AggregateStore) -> TypeId {
    let info = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 0,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(aggregates, info);
    aggregates.get_mut(info).unwrap().source_complete = true;
    let info = types.intern(Type::Aggregate {
        definition: info,
        arguments: Vec::new(),
    });
    let metadata = types.intern(Type::Pointer {
        pointee: info,
        typed: true,
    });
    let void = types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Void))
        .unwrap();
    let payload = types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let header = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Any_Struct".into(),
        source_fingerprint: 0,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(aggregates, header);
    {
        let definition = aggregates.get_mut(header).unwrap();
        definition.publish_test_fields(
            [("type", metadata), ("value_pointer", payload)]
                .map(|(name, ty)| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(ty),
                        Vec::new(),
                    )
                })
                .into(),
        );
        definition.source_complete = true;
    }
    types.intern(Type::Aggregate {
        definition: header,
        arguments: Vec::new(),
    })
}

#[test]
fn debug_only_constant_joins_the_frozen_closure_without_executable_storage() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s64 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S64))
        .unwrap();
    let value = stores.constants.intern(ConstantValue::Integer(17.into()));
    let mut function = void_function(SignatureId(40));
    let bytes: std::sync::Arc<[u8]> = std::sync::Arc::from(b"local_constant :: 17;\n".as_slice());
    let source = std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(
        jai_base::UnitInstanceFingerprint::standalone("constant.jai", "test", "host", "user"),
        jai_base::SourceFile {
            id: FileId(40),
            path: "constant.jai".into(),
            kind: jai_base::SourceKind::Physical,
            revision: jai_base::SourceRevision(1),
            lines: jai_base::LineIndex::new(&bytes),
            source: bytes,
            origin: None,
        },
        &[],
    ));
    function.debug_variables.push(crate::DebugVariable {
        name: "local_constant".into(),
        ty: s64,
        declared_at: crate::DebugSourcePosition::source(
            jai_base::DiagnosticSourceSpan::new(source, jai_base::TextRange::new(0, 14)).unwrap(),
        ),
        scope: None,
        owner: crate::DebugSourceOwner::Authored,
        binding: crate::DebugVariableBinding::Constant { constant: value },
    });
    assert!(function.constants.is_empty());
    assert!(function.places.is_empty());
    assert!(function.instructions.is_empty());
    let image = FrozenSemanticImage::from_function(
        stores.finish(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(40),
        std::iter::empty(),
        std::iter::empty(),
        &function,
    )
    .expect("freeze debug-only constant");
    assert_eq!(
        image.get_constant(value),
        Some(&ConstantValue::Integer(17.into()))
    );
    crate::TypedConstantEnvironment::from_frozen(&image)
        .validate_function(&function)
        .expect("certify debug-only constant");
}

#[test]
fn manifest_closes_nested_any_type_info_and_aggregate_values() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    let any_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Any))
        .expect("Any");
    let definition = stores
        .aggregates
        .allocate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Nested".into(),
            source_fingerprint: 41,
        });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        definition,
    );
    stores
        .aggregates
        .get_mut(definition)
        .expect("aggregate shell")
        .publish_test_fields(vec![(
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(s32),
            Vec::new(),
        )]);
    stores
        .aggregates
        .get_mut(definition)
        .expect("aggregate definition")
        .source_complete = true;
    let aggregate_type = stores.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let payload_leaf = stores.constants.intern(ConstantValue::Integer(7.into()));
    let payload = stores.constants.intern(ConstantValue::Aggregate {
        ty: aggregate_type,
        fields: vec![(Some("value".into()), payload_leaf)],
    });
    let owner = MetadataOwnerId(41);
    let infos = type_info_store(owner, &mut stores, aggregate_type, &target);
    let any = stores.constants.intern(ConstantValue::Any {
        witness: aggregate_type,
        payload,
    });
    let mut function = void_function(SignatureId(41));
    let mut builder = super::super::FunctionBuilder::new(
        function.signature,
        function.signatures[&function.signature].clone(),
    );
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, any_type, any, None)
        .expect("Any constant");
    let _ = value;
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    function = builder.finish().expect("function with Any");

    let stores = stores.finish();
    assert!(matches!(
        FrozenSemanticImage::from_function(
            stores.clone(),
            target,
            owner,
            [(owner, infos.clone().into())],
            std::iter::empty(),
            &function,
        ),
        Err(FrozenSemanticImageError::DescriptorRecord {
            error: jai_semantic_model::DescriptorRecordError::MissingHeader("Any_Struct"),
            ..
        })
    ));
    let mut stores = stores.builder();
    let representation = {
        let stores = &mut *stores;
        canonical_any_header(&mut stores.types, &mut stores.aggregates)
    };
    declare_type_info_layouts(&mut stores, &[
        "Type_Info",
        "Type_Info_Struct",
        "Type_Info_Integer",
        "Type_Info_Struct_Member",
        "Type_Info_Tagged_Union_Binding",
    ]);
    let infos = type_info_store(owner, &mut stores, aggregate_type, &target);
    let witness_info = infos
        .find_source_type(aggregate_type)
        .expect("aggregate TypeInfo");
    let image = FrozenSemanticImage::from_function(
        stores.finish(),
        target,
        owner,
        [(owner, infos.into())],
        std::iter::empty(),
        &function,
    )
    .expect("frozen image");
    let demand = image.demand_manifest();
    assert!(demand.contains_type(representation));
    assert!(demand.contains_type(aggregate_type));
    assert!(demand.contains_type(s32));
    assert!(demand.contains_constant(any));
    assert!(demand.contains_constant(payload));
    assert!(demand.contains_constant(payload_leaf));
    assert!(demand.contains_aggregate(definition));
    assert!(demand.contains_type_info(owner, witness_info));
    assert!(image.get_type(aggregate_type).is_some());
    assert!(image.get_constant(payload).is_some());
    assert!(image.get_aggregate(definition).is_some());
    assert!(image.get_type_info(owner, witness_info).is_some());
    let environment = super::super::TypedConstantEnvironment::from_frozen(&image);
    environment
        .validate_function(&function)
        .expect("nested Any must certify");
}

#[test]
fn polymorph_source_type_info_retains_symbolic_template_members() {
    fn declare_flags(stores: &mut SemanticStoresBuilder, name: &str, entries: &[(&str, u64)]) {
        let (owner_name, enum_name) = name
            .rsplit_once('.')
            .map_or((None, name), |(owner, nested)| (Some(owner), nested));
        let id = stores.aggregates.declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::EnumFlags,
            qualified_name: owner_name
                .map(|owner| format!("{owner}::{enum_name}"))
                .unwrap_or_else(|| enum_name.into()),
            source_fingerprint: 0,
        });
        let underlying = stores.types.intern(jai_semantic_model::Type::Primitive(
            jai_semantic_model::PrimitiveType::U32,
        ));
        let source = AggregateSourceId::new(u64::from(id.0), jai_base::TextRange::new(0, 0));
        let mut values = EnumMemberBuilder::new();
        for (ordinal, (name, value)) in entries.iter().enumerate() {
            let value = stores
                .constants
                .intern(ConstantValue::Integer((*value).into()));
            values
                .push(AggregateMemberRecord::compiler_owned(
                    AggregateMemberId {
                        source,
                        range: jai_base::TextRange::new(0, 0),
                        ordinal: ordinal as u32,
                    },
                    (*name).to_owned(),
                    EnumValue { value },
                ))
                .unwrap();
        }
        let definition = stores.aggregates.get_mut(id).expect("flag definition");
        definition.underlying = Some(underlying);
        definition.enum_members = EnumMemberPublication::complete(values);
        definition.source_complete = true;
        definition
            .set_associated_declarations(jai_semantic_model::MemberProductBuilder::new().finish());
        definition.interface_requirements =
            jai_semantic_model::InterfaceMemberPublication::Complete(
                jai_semantic_model::MemberProductBuilder::new().finish(),
            );
        if let Some(owner_name) = owner_name {
            let owner = stores.aggregates.declare(jai_semantic_model::AggregateKey {
                kind: jai_semantic_model::AggregateKind::Struct,
                qualified_name: owner_name.into(),
                source_fingerprint: 0,
            });
            let nested_type = stores.types.intern(jai_semantic_model::Type::Aggregate {
                definition: id,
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
                    enum_name.into(),
                    jai_semantic_model::AggregateDeclaration {
                        ty: jai_semantic_model::AggregateDeclarationType::Final(nested_type),
                        value: jai_semantic_model::AggregateDeclarationValue::NonConstant,
                    },
                ))
                .expect("associated declaration");
            stores
                .aggregates
                .get_mut(owner)
                .unwrap()
                .set_associated_declarations(associated.finish());
            jai_semantic_model::test_fixtures::complete_empty_member_products(
                &mut stores.aggregates,
                owner,
            );
        }
    }

    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let type_type = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::Type));
    let template = stores
        .aggregates
        .allocate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Inferred".into(),
            source_fingerprint: 42,
        });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        template,
    );
    let parameter = jai_semantic_model::GenericParameterId([0x42; 32]);
    let type_binder = stores.types.intern(Type::Parameter {
        name: "T".into(),
        identity: parameter,
    });
    let definition = stores
        .aggregates
        .get_mut(template)
        .expect("aggregate template");
    // Inferred(mark: $T): T is a binding, not a second source parameter.
    definition
        .parameters
        .push(jai_semantic_model::GenericParameter {
            name: "mark".into(),
            origin: jai_semantic_model::GenericParameterOrigin::Named,
            ty: Some(type_binder),
            restriction: None,
            compile_time: true,
            identity: Some(jai_semantic_model::GenericParameterId([0x41; 32])),
            default: jai_semantic_model::GenericParameterDefault::Absent,
        });
    definition
        .parameters
        .push(jai_semantic_model::GenericParameter {
            name: "T".into(),
            origin: jai_semantic_model::GenericParameterOrigin::ImplicitAggregate {
                occurrence: jai_semantic_model::ImplicitAggregateParameterOccurrence {
                    parameter_index: 0,
                },
            },
            ty: Some(type_type),
            restriction: None,
            compile_time: true,
            identity: Some(parameter),
            default: jai_semantic_model::GenericParameterDefault::Absent,
        });
    definition.publish_test_fields(vec![(
        "x".into(),
        jai_semantic_model::FieldSpec {
            ty: jai_semantic_model::FieldTypeSpec::Known(type_binder),
            initialization: jai_semantic_model::FieldInitializationSpec::ImplicitDefault,
            union_tag: None.into(),
            layout: jai_semantic_model::AggregateMemberLayout {
                alignment: None,
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            },
            exposure: jai_semantic_model::AggregateMemberExposure::Direct,
        },
        Vec::new(),
    )]);
    definition.source_complete = true;
    declare_flags(&mut stores, "Type_Info_Struct_Member.Flags", &[(
        "CONSTANT", 0x1,
    )]);
    declare_flags(&mut stores, "Struct_Nontextual_Flags", &[
        ("NOT_INSTANTIABLE", 0x4),
        ("POLYMORPHIC", 0x100),
    ]);
    let source_type = stores.types.intern(Type::Aggregate {
        definition: template,
        arguments: Vec::new(),
    });
    let owner = MetadataOwnerId(42);
    // A view has a concrete header, but even a fully supplied application
    // of the source constructor is not a selected storage nominal.
    let argument = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::U16));
    let application = stores.types.intern(Type::Aggregate {
        definition: template,
        arguments: vec![
            jai_semantic_model::AggregateArgument::Constant(ConstantValue::Integer(18.into())),
            jai_semantic_model::AggregateArgument::Type(argument),
        ],
    });
    assert_eq!(
        jai_semantic_model::type_to_string(&stores.types, &stores.aggregates, application)
            .as_deref(),
        Some("Inferred(cast(u16) 18)")
    );
    let view = stores.types.intern(Type::ArrayView {
        element: application,
    });
    let infos = type_info_store(owner, &mut stores, view, &target);
    let view_info = infos.find_source_type(view).unwrap();
    let application_info = infos.find_source_type(application).unwrap();
    assert!(infos.get(view_info).unwrap().has_concrete_layout());
    assert!(!infos.get(application_info).unwrap().has_concrete_layout());
    let source_info = infos
        .find_source_type(source_type)
        .expect("polymorph source TypeInfo");
    let schema_names = infos
        .capture_graph(view_info)
        .iter()
        .flat_map(jai_semantic_model::TypeInfo::schema_record_names)
        .collect::<Vec<_>>();
    declare_type_info_layouts(&mut stores, &schema_names);
    assert!(
        infos
            .get(source_info)
            .expect("polymorph source record")
            .is_polymorph_source()
    );
    let jai_semantic_model::TypeInfoData::Struct {
        parameters,
        members,
        ..
    } = &infos.get(source_info).unwrap().data
    else {
        panic!("polymorph source has struct Type_Info data");
    };
    assert_eq!(members.len(), 1);
    assert_eq!(
        infos.get(members[0].ty).map(|info| info.kind),
        Some(jai_semantic_model::TypeInfoKind::PolymorphicVariable)
    );
    let symbolic_member_type = members[0].ty;
    assert_eq!(parameters.len(), 1);
    assert_eq!(parameters[0].ty, symbolic_member_type);
    let jai_semantic_model::TypeInfoData::Struct {
        specified_parameters,
        constant_storage,
        ..
    } = &infos.get(application_info).unwrap().data
    else {
        panic!("expected a symbolic application")
    };
    assert_eq!(specified_parameters.len(), 1);
    assert_eq!(
        specified_parameters[0].ty,
        infos.find_source_type(argument).unwrap()
    );
    assert_eq!(constant_storage.len(), 1);
    // Both the public count and internal row must match the nominal header.
    for (authored, bindings) in [(1, 1), (2, 2)] {
        assert!(crate::type_info_demand::requires_source_layout(
            infos.get(view_info).unwrap(),
            &infos,
            &|id| stores.types.get(id),
            &|_| Some(jai_semantic_model::AggregateArity { authored, bindings })
        ));
    }
    let type_info_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner,
        id: view_info,
    });
    let mut function = void_function(SignatureId(42));
    function.constants.insert(type_info_constant);

    let source = stores.finish();
    let image = FrozenSemanticImage::from_image_records_with_roots(
        &source.image_records(),
        target,
        owner,
        [(owner, infos.into())],
        std::iter::empty(),
        FrozenSemanticRoots::default(),
        [&function],
    )
    .expect("polymorph source metadata includes symbolic member types");
    let demand = image.demand_manifest();
    assert!(demand.contains_type_info(owner, view_info));
    assert!(demand.contains_type_info(owner, application_info));
    assert!(demand.contains_type_info(owner, source_info));
    assert!(demand.contains_type_info(owner, symbolic_member_type));
    assert!(demand.contains_type(source_type));
    assert!(demand.contains_aggregate(template));
    assert!(!demand.concrete_aggregates().contains(&template));
    assert!(image.get_aggregate(template).is_some());
    assert!(image.aggregates().get(template).is_none());
    super::super::TypedConstantEnvironment::from_frozen(&image)
        .validate_function(&function)
        .expect("descriptive source identity survives selected-image certification");

    function
        .signatures
        .get_mut(&SignatureId(42))
        .unwrap()
        .returns
        .push(view);
    let errors = image
        .authorize_function(&function)
        .expect_err("reflection does not authorize an executable view");
    assert!(errors.contains(&FrozenSemanticImageError::UndemandedAggregate(template)));
}

#[test]
fn frozen_certification_rejects_present_extra_backing() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let void = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Void))
        .expect("void");
    let extra_type = stores.types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let extra_definition = stores
        .aggregates
        .allocate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Extra".into(),
            source_fingerprint: 51,
        });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        extra_definition,
    );
    stores
        .aggregates
        .get_mut(extra_definition)
        .expect("extra aggregate")
        .source_complete = true;
    let extra_aggregate_type = stores.types.intern(Type::Aggregate {
        definition: extra_definition,
        arguments: Vec::new(),
    });
    let owner = MetadataOwnerId(51);
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Pointer"]);
    let type_ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Type))
        .expect("Type");
    let extra_infos = type_info_store(owner, &mut stores, extra_type, &target);
    let extra_info = extra_infos
        .find_source_type(extra_type)
        .expect("extra TypeInfo");
    let extra_constant = stores.constants.intern(ConstantValue::Integer(9.into()));
    let extra_type_constant = stores.constants.intern(ConstantValue::Type(extra_type));
    let function = void_function(SignatureId(51));
    let store_image = stores.finish();
    let image = FrozenSemanticImage::from_function_with_roots(
        store_image,
        target,
        owner,
        [(owner, extra_infos.clone().into())],
        std::iter::empty(),
        FrozenSemanticRoots::default().with_native_functions(),
        &function,
    )
    .expect("frozen image");
    assert!(image.get_type(extra_type).is_none());
    assert!(image.get_type(extra_aggregate_type).is_none());
    assert!(image.get_aggregate(extra_definition).is_none());
    assert!(image.get_constant(extra_constant).is_none());
    assert!(image.get_constant(extra_type_constant).is_none());
    assert!(image.get_type_info(owner, extra_info).is_none());

    let mut unauthorized = function.clone();
    unauthorized.constants.insert(extra_constant);
    unauthorized
        .signatures
        .get_mut(&SignatureId(51))
        .expect("function signature")
        .returns
        .extend([extra_type, extra_aggregate_type]);
    let errors = image
        .authorize_function(&unauthorized)
        .expect_err("present extra backing must remain unauthorized");
    assert!(
        errors.iter().any(|error| {
            matches!(
                error,
                FrozenSemanticImageError::UndemandedConstant(id)
                    if *id == extra_constant
            )
        }),
        "errors: {errors:?}"
    );
    assert!(errors.iter().any(|error| {
        matches!(
            error,
            FrozenSemanticImageError::UndemandedType(id) if *id == extra_type
        )
    }));
    assert!(errors.iter().any(|error| {
        matches!(
            error,
            FrozenSemanticImageError::UndemandedType(id)
                if *id == extra_aggregate_type
        )
    }));
    assert!(errors.iter().any(|error| {
        matches!(
            error,
            FrozenSemanticImageError::UndemandedAggregate(id)
                if *id == extra_definition
        )
    }));
    let mut builder = super::super::FunctionBuilder::new(
        function.signature,
        function.signatures[&function.signature].clone(),
    );
    let entry = builder.create_block();
    builder
        .append_constant(entry, type_ty, extra_type_constant, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let unauthorized_type = builder.finish().unwrap();
    let type_errors = image
        .authorize_function(&unauthorized_type)
        .expect_err("unselected reflection backing is unavailable");
    assert!(
        matches!(
            type_errors.as_slice(),
            [FrozenSemanticImageError::MissingTypeInfoForType { owner: actual_owner, source_type: source }]
                if *actual_owner == owner && *source == extra_type
        ),
        "errors: {type_errors:?}"
    );
    let environment = super::super::TypedConstantEnvironment::from_frozen(&image);
    assert!(environment.validate_function(&unauthorized).is_err());
    assert!(environment.validate_function(&unauthorized_type).is_err());
}

#[test]
fn hidden_context_entry_requires_authenticated_nominal_struct_header() {
    use jai_semantic_model::{
        AggregateArgument, AggregateKey, AggregateKind, GenericParameter, GenericParameterDefault,
        GenericParameterOrigin, PrimitiveType,
    };

    use crate::{
        ExecutableCallingConvention, ExecutableSignature, FunctionBuilder,
        TypedConstantEnvironment, VerifyErrorKind, VerifyTypeShapeReason,
    };

    let target = TargetSpec::linux_x86_64();
    for (kind, arity, arguments, refusal) in [
        (AggregateKind::Struct, 0, 0, None),
        (
            AggregateKind::Union,
            0,
            0,
            Some(VerifyTypeShapeReason::Unresolved),
        ),
        (
            AggregateKind::Struct,
            1,
            0,
            Some(VerifyTypeShapeReason::Unresolved),
        ),
        (
            AggregateKind::Struct,
            1,
            1,
            Some(VerifyTypeShapeReason::AggregateMissing),
        ),
    ] {
        let owner = SemanticStoreOwner::new();
        let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let definition = {
            let mut aggregates = owner.aggregates_mut();
            let id = aggregates.declare(AggregateKey {
                kind,
                qualified_name: "Context".into(),
                source_fingerprint: 0,
            });
            for _ in 0..arity {
                aggregates
                    .get_mut(id)
                    .unwrap()
                    .parameters
                    .push(GenericParameter {
                        name: "T".into(),
                        origin: GenericParameterOrigin::Named,
                        ty: None,
                        restriction: None,
                        compile_time: true,
                        identity: None,
                        default: GenericParameterDefault::Absent,
                    });
            }
            id
        };
        let context = owner.intern_type(Type::Aggregate {
            definition,
            arguments: vec![AggregateArgument::Type(s32); arguments],
        });
        let pointer = owner.intern_type(Type::Pointer {
            pointee: context,
            typed: true,
        });
        let make = |allocates_context| {
            let mut builder = FunctionBuilder::new(SignatureId(81), ExecutableSignature {
                parameters: vec![],
                returns: vec![],
                context_type: Some(pointer),
                variadic: false,
                compile_time_only: false,
                calling_convention: ExecutableCallingConvention::Jai,
            });
            builder.set_runtime(false);
            let entry = builder.create_block();
            if allocates_context {
                builder.append_context_create(entry, pointer, None).unwrap();
            }
            builder
                .set_terminator(entry, crate::Terminator::Return { values: vec![] }, None)
                .unwrap();
            builder.finish().unwrap()
        };
        let backing = owner
            .construction_for_image(Arc::new(owner.snapshot()))
            .unwrap()
            .seal()
            .unwrap();
        let selected = backing.image_records().selected_values([], []).unwrap();
        let data = backing
            .project_emitted_body_data(
                &owner,
                &selected,
                [pointer],
                [],
                BTreeSet::from([pointer]),
                BTreeSet::new(),
            )
            .unwrap();
        assert!(data.records().aggregate_record(definition).is_none());
        let freeze = |function: &Function| {
            FrozenSemanticImage::from_image_records_with_roots(
                &data.records(),
                target,
                MetadataOwnerId(81),
                [],
                [],
                FrozenSemanticRoots::default(),
                [function],
            )
        };
        let pass = make(false);
        let image = freeze(&pass).unwrap();
        assert_eq!(
            image.nominal_aggregate_header(definition),
            Some((kind, jai_semantic_model::AggregateArity {
                authored: arity,
                bindings: arity
            }))
        );
        assert!(image.get_aggregate(definition).is_none());
        let assert_refusal = |errors: Vec<crate::VerifyError>, expected| {
            assert!(
                errors.iter().any(|error| matches!(
                    &error.kind,
                    VerifyErrorKind::Context { label, source }
                        if label.starts_with("incoming Context")
                            && matches!(&source.kind, VerifyErrorKind::TypeShape {
                                type_id,
                                reason,
                                ..
                            } if *type_id == context && reason == &expected)
                )),
                "{errors:?}"
            );
        };
        let result = TypedConstantEnvironment::from_frozen(&image).validate_function(&pass);
        if let Some(refusal) = refusal {
            assert_refusal(result.unwrap_err(), refusal);
        } else {
            result.expect("only the exact nominal, non-parameterized Struct is transportable");
            assert_refusal(
                TypedConstantEnvironment::new(
                    image.constants(),
                    image.types(),
                    image.aggregates(),
                    &target,
                    None,
                )
                .validate_function(&pass)
                .unwrap_err(),
                VerifyTypeShapeReason::AggregateMissing,
            );
            assert!(matches!(freeze(&make(true)),
                Err(FrozenSemanticImageError::MissingAggregate(id)) if id == definition));
        }
    }
}

#[test]
fn emitted_preentry_layout_does_not_consume_pending_default() {
    use jai_semantic_model::{AggregateMemberInitializerOccurrence, FieldInitializationSpec};
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let number = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let aggregate = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 83,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        aggregate,
    );
    let record = stores.aggregates.get_mut(aggregate).unwrap();
    record.context_extent = Some(jai_semantic_model::ContextExtent::default());
    record.source_complete = false;
    let mut pending = jai_semantic_model::test_fixtures::default_field(number);
    pending.initialization = FieldInitializationSpec::AwaitingOwner(
        AggregateMemberInitializerOccurrence::TokenRange(jai_base::TextRange::new(10, 12)),
    );
    record.append_test_field(("marker".into(), pending, Vec::new()));
    let ty = stores.types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: vec![],
    });
    let pointer = stores.types.intern(Type::Pointer {
        pointee: ty,
        typed: true,
    });
    let stores = stores.finish();
    let mut builder = crate::FunctionBuilder::new(SignatureId(0), crate::ExecutableSignature {
        parameters: vec![],
        returns: vec![],
        calling_convention: crate::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    builder.set_runtime(false);
    let block = builder.create_block();
    builder.append_context_create(block, pointer, None).unwrap();
    builder
        .set_terminator(block, crate::Terminator::Return { values: vec![] }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let image = FrozenSemanticImage::from_function(
        stores,
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(1),
        [],
        [],
        &function,
    )
    .unwrap();
    assert!(
        crate::TypedConstantEnvironment::from_frozen(&image)
            .validate_function(&function)
            .is_err()
    );
    let selected = image.get_aggregate(aggregate).unwrap();
    let unrelated = selected.clone();
    assert!(
        image
            .clone()
            .with_emitted_preentry_layout(&unrelated)
            .is_err()
    );
    let admitted = image
        .clone()
        .with_emitted_preentry_layout(selected)
        .unwrap();
    crate::TypedConstantEnvironment::from_frozen(&admitted)
        .validate_function(&function)
        .unwrap();
}

#[test]
fn borrowed_context_base_needs_layout_but_not_its_pending_default() {
    use jai_semantic_model::{AggregateMemberInitializerOccurrence, FieldInitializationSpec};
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let number = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let base = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Context_Base".into(),
        source_fingerprint: 83,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut stores.aggregates, base);
    let mut pending = jai_semantic_model::test_fixtures::default_field(number);
    pending.initialization = FieldInitializationSpec::AwaitingOwner(
        AggregateMemberInitializerOccurrence::TokenRange(jai_base::TextRange::new(10, 12)),
    );
    stores.aggregates.get_mut(base).unwrap().append_test_field((
        "marker".into(),
        pending,
        Vec::new(),
    ));
    let base = stores.types.intern(Type::Aggregate {
        definition: base,
        arguments: vec![],
    });
    let base_pointer = stores.types.intern(Type::Pointer {
        pointee: base,
        typed: true,
    });
    let context = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 84,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        context,
    );
    stores
        .aggregates
        .get_mut(context)
        .unwrap()
        .append_test_field((
            "base".into(),
            jai_semantic_model::test_fixtures::default_field(base),
            Vec::new(),
        ));
    let context = stores.types.intern(Type::Aggregate {
        definition: context,
        arguments: vec![],
    });
    let context_pointer = stores.types.intern(Type::Pointer {
        pointee: context,
        typed: true,
    });
    let stores = stores.finish();

    for independent_use in [false, true] {
        let mut builder = crate::FunctionBuilder::new(SignatureId(0), crate::ExecutableSignature {
            parameters: vec![],
            returns: vec![],
            calling_convention: crate::ExecutableCallingConvention::Jai,
            context_type: Some(context_pointer),
            variadic: false,
            compile_time_only: false,
        });
        builder.set_runtime(false);
        let block = builder.create_block();
        let borrowed = builder
            .append_cast(
                block,
                base_pointer,
                builder.context_value().unwrap(),
                crate::CastKind::Pointer,
                None,
            )
            .unwrap();
        builder
            .append_project_dereference(block, borrowed, base, 4, None)
            .unwrap();
        if independent_use {
            builder
                .append_context_create(block, base_pointer, None)
                .unwrap();
        }
        builder
            .set_terminator(block, crate::Terminator::Return { values: vec![] }, None)
            .unwrap();
        let function = builder.finish().unwrap();
        let image = FrozenSemanticImage::from_function(
            stores.clone(),
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(1),
            [],
            [],
            &function,
        )
        .unwrap();
        let validated =
            crate::TypedConstantEnvironment::from_frozen(&image).validate_function(&function);
        if independent_use {
            let errors = validated.unwrap_err();
            assert!(
                errors.iter().any(|error| matches!(&error.kind,
                crate::VerifyErrorKind::Context { source, .. }
                if matches!(source.kind, crate::VerifyErrorKind::TypeShape {
                    type_id, reason: crate::VerifyTypeShapeReason::Unresolved, ..
                } if type_id == base))),
                "{errors:?}"
            );
        } else {
            validated.unwrap();
        }
    }
}

#[test]
fn pointer_null_comparison_is_nominal_but_stride_requires_members() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let aggregate = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "IncompletePointee".into(),
        source_fingerprint: 0,
    });
    // This is a source declaration with pending fields, not a constructing generic instance.
    let declared = stores.aggregates.get_finalized(aggregate).unwrap();
    assert!(matches!(
        declared.field_records(),
        Err(jai_semantic_model::MemberProductUnavailable::Pending)
    ));
    let pointee = stores.types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: vec![],
    });
    let pointer = stores.types.intern(Type::Pointer {
        pointee,
        typed: true,
    });
    let word = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let boolean = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::Bool));
    let null = stores.constants.intern(ConstantValue::Null);
    let stores = stores.finish();
    for stride in [false, true] {
        let mut builder = crate::FunctionBuilder::new(SignatureId(0), crate::ExecutableSignature {
            parameters: vec![pointer, word],
            returns: vec![boolean],
            calling_convention: crate::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = builder.create_block();
        let address = builder
            .add_block_parameter(block, pointer, crate::ValueClass::Runtime)
            .unwrap();
        let offset = builder
            .add_block_parameter(block, word, crate::ValueClass::Runtime)
            .unwrap();
        let address = if stride {
            builder
                .append_pointer_offset(block, pointer, address, offset, false, None)
                .unwrap()
        } else {
            address
        };
        let null = builder.append_constant(block, pointer, null, None).unwrap();
        let equal = builder
            .append_compare(block, boolean, address, null, crate::CompareOp::Equal, None)
            .unwrap();
        builder
            .set_terminator(
                block,
                crate::Terminator::Return {
                    values: vec![equal],
                },
                None,
            )
            .unwrap();
        let function = builder.finish().unwrap();
        let image = FrozenSemanticImage::from_function(
            stores.clone(),
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(1),
            [],
            [],
            &function,
        );
        if stride {
            let target = TargetSpec::linux_x86_64();
            let environment = crate::TypedConstantEnvironment::new(
                stores.constants(),
                stores.types(),
                stores.aggregates(),
                &target,
                None,
            );
            let errors = environment.validate_function(&function).unwrap_err();
            assert!(errors.iter().any(|error| matches!(&error.kind,
                crate::VerifyErrorKind::Context { source, .. } if matches!(&source.kind,
                    crate::VerifyErrorKind::TypeShape { type_id, definition: Some(id), reason: crate::VerifyTypeShapeReason::Unresolved }
                    if *type_id == pointee && *id == aggregate))), "{errors:?}");
            assert!(
                matches!(image, Err(FrozenSemanticImageError::PendingAggregateMembers(id)) if id == aggregate)
            );
        } else {
            let image = image.unwrap();
            crate::TypedConstantEnvironment::from_frozen(&image)
                .validate_function(&function)
                .expect("the nominal pointer closure must also certify");
            assert!(image.get_type(pointee).is_some());
            assert!(image.get_aggregate(aggregate).is_some());
            assert!(
                !image
                    .demand_manifest()
                    .concrete_aggregates()
                    .contains(&aggregate)
            );
        }
    }
}

#[test]
fn nested_type_names_retain_headers_without_demanding_unfinished_members() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let mut declare = |name: &str| {
        stores.aggregates.declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 0,
        })
    };
    let parent = declare("Container");
    let child = declare("Container.Destination");
    let parent_type = stores.types.intern(Type::Aggregate {
        definition: parent,
        arguments: Vec::new(),
    });
    let child_type = stores.types.intern(Type::Aggregate {
        definition: child,
        arguments: Vec::new(),
    });
    let mut associated = jai_semantic_model::MemberProductBuilder::new();
    associated
        .push(AggregateMemberRecord::compiler_owned(
            AggregateMemberId {
                source: AggregateSourceId::new(78, jai_base::TextRange::new(0, 1)),
                range: jai_base::TextRange::new(0, 1),
                ordinal: 0,
            },
            "Destination".into(),
            jai_semantic_model::AggregateDeclaration {
                ty: jai_semantic_model::AggregateDeclarationType::Final(child_type),
                value: jai_semantic_model::AggregateDeclarationValue::NonConstant,
            },
        ))
        .unwrap();
    stores
        .aggregates
        .get_mut(parent)
        .unwrap()
        .set_associated_declarations(associated.finish());
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        parent,
    );
    assert!(
        stores
            .aggregates
            .get(child)
            .unwrap()
            .field_records()
            .is_err()
    );
    let stores = stores.finish();
    let function = void_function(SignatureId(78));
    let freeze = |types: Vec<TypeId>| {
        FrozenSemanticImage::from_functions_with_roots(
            stores.clone(),
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(78),
            [],
            [],
            FrozenSemanticRoots::new(types, [], [], []),
            [&function],
        )
    };
    let image = freeze(vec![parent_type]).expect("nested type name needs only its header");
    assert!(image.get_type(child_type).is_some());
    assert_eq!(
        image.get_aggregate(child).unwrap().key.qualified_name,
        "Container.Destination"
    );
    assert_eq!(
        image.demand_manifest().concrete_aggregates(),
        &BTreeSet::from([parent])
    );
    for roots in [vec![parent_type, child_type], vec![child_type, parent_type]] {
        assert!(matches!(
            freeze(roots),
            Err(FrozenSemanticImageError::PendingAggregateMembers(id)) if id == child
        ));
    }

    let mut completed = stores.builder();
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut completed.aggregates,
        child,
    );
    let completed = completed.finish();
    let nominal = FrozenSemanticImage::from_image_records_with_roots(
        &completed.image_records(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(78),
        [],
        [],
        FrozenSemanticRoots::new([parent_type], [], [], []),
        [&function],
    )
    .expect("completed but unconsumed child still has a nominal admission");
    let mut builder = crate::FunctionBuilder::new(SignatureId(79), crate::ExecutableSignature {
        parameters: vec![child_type],
        returns: Vec::new(),
        calling_convention: crate::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    builder
        .add_block_parameter(entry, child_type, crate::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            crate::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let consumer = builder.finish().unwrap();
    assert_eq!(
        nominal.authorize_function(&consumer),
        Err(vec![FrozenSemanticImageError::UndemandedAggregate(child)]),
        "available member backing does not authorize a new concrete demand"
    );
    let concrete = FrozenSemanticImage::from_image_records_with_roots(
        &completed.image_records(),
        TargetSpec::linux_x86_64(),
        MetadataOwnerId(78),
        [],
        [],
        FrozenSemanticRoots::default(),
        [&consumer],
    )
    .expect("an original concrete demand admits the completed child");
    concrete
        .authorize_function(&consumer)
        .expect("selected content remains authorized");
}

struct ProcedureSlotFixture {
    stores: SemanticStoresImage,
    opaque: jai_semantic_model::SemanticDataProjection,
    payload: AggregateId,
    by_value: TypeId,
    procedure: TypeId,
    holder: TypeId,
}

impl ProcedureSlotFixture {
    fn new() -> Self {
        use jai_semantic_model::{
            AggregateKey, AggregateKind, CallingConvention, PrimitiveType, ProcedureParameter,
            ProcedureParameterPolicy,
        };
        let owner = SemanticStoreOwner::new();
        let field = owner.intern_type(Type::Primitive(PrimitiveType::S64));
        let record = |name: &str, fields| {
            let definition = {
                let mut aggregates = owner.aggregates_mut();
                let id = aggregates.declare(AggregateKey {
                    kind: AggregateKind::Struct,
                    qualified_name: name.into(),
                    source_fingerprint: 0,
                });
                jai_semantic_model::test_fixtures::complete_empty_member_products(
                    &mut aggregates,
                    id,
                );
                let def = aggregates.get_mut(id).unwrap();
                def.publish_test_fields(fields);
                def.source_complete = true;
                id
            };
            let ty = owner.intern_type(Type::Aggregate {
                definition,
                arguments: vec![],
            });
            (definition, ty)
        };
        let (payload, by_value) = record(
            "CallPayload",
            ["first", "second", "third"]
                .into_iter()
                .map(|name| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(field),
                        vec![],
                    )
                })
                .collect(),
        );
        let procedure = owner.intern_type(Type::Procedure {
            parameters: vec![ProcedureParameter {
                ty: by_value,
                name: Some("payload".into()),
                default_source: None,
                using: false,
                policy: ProcedureParameterPolicy::Runtime,
            }],
            returns: vec![by_value],
            return_names: vec![],
            directives: Default::default(),
            must_returns: vec![],
            generic_parameters: vec![],
            calling_convention: CallingConvention::C,
            context: false,
            variadic_parameter: None,
            specialization_key: vec![],
        });
        let (_, holder) = record("ProcSlot", vec![(
            "slot".into(),
            jai_semantic_model::test_fixtures::default_field(procedure),
            vec![],
        )]);
        let stores = owner.snapshot();
        let backing = owner
            .construction_for_image(Arc::new(stores.clone()))
            .unwrap()
            .seal()
            .unwrap();
        let selected = backing.image_records().selected_values([], []).unwrap();
        let opaque = backing
            .project_emitted_body_data(
                &owner,
                &selected,
                [holder],
                [],
                BTreeSet::from([holder]),
                BTreeSet::new(),
            )
            .unwrap();
        assert!(opaque.records().aggregate_record(payload).is_none());
        Self {
            stores,
            opaque,
            payload,
            by_value,
            procedure,
            holder,
        }
    }

    fn body(&self, runtime: bool, indirect: Option<bool>) -> Function {
        use crate::{Callee, ExecutableCallingConvention, ExecutableSignature, FunctionBuilder};
        let Self {
            procedure,
            by_value,
            ..
        } = *self;
        let signature = |parameters, returns| ExecutableSignature {
            parameters,
            returns,
            calling_convention: ExecutableCallingConvention::C,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let (parameters, returns) = if indirect.is_some() {
            (vec![procedure, by_value], vec![by_value])
        } else {
            (vec![procedure], vec![])
        };
        let mut builder = FunctionBuilder::new(SignatureId(1), signature(parameters, returns));
        builder.set_runtime(runtime);
        let entry = builder.create_block();
        let value = builder
            .add_block_parameter(entry, procedure, crate::ValueClass::Runtime)
            .unwrap();
        let results = if let Some(indirect) = indirect {
            let argument = builder
                .add_block_parameter(entry, by_value, crate::ValueClass::Runtime)
                .unwrap();
            let signature_id = SignatureId(2);
            builder.register_signature(signature_id, signature(vec![by_value], vec![by_value]));
            let callee = if indirect {
                Callee::Indirect {
                    value,
                    signature: signature_id,
                }
            } else {
                Callee::Direct {
                    symbol: "consume".into(),
                    signature: signature_id,
                }
            };
            builder
                .append_call(
                    entry,
                    callee,
                    vec![argument],
                    None,
                    jai_base::Inlining::Automatic,
                )
                .unwrap()
        } else {
            vec![]
        };
        builder
            .set_terminator(entry, crate::Terminator::Return { values: results }, None)
            .unwrap();
        builder.finish().unwrap()
    }

    fn freeze(
        records: &SemanticImageRecords<'_>,
        roots: FrozenSemanticRoots,
        functions: &[&Function],
    ) -> Result<FrozenSemanticImage, FrozenSemanticImageError> {
        FrozenSemanticImage::from_image_records_with_roots(
            records,
            TargetSpec::linux_x86_64(),
            MetadataOwnerId(80),
            [],
            [],
            roots,
            functions.iter().copied(),
        )
    }
}

#[test]
fn layout_demand_stops_at_callback_storage() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let mut callback = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    // Each result pair shares one descriptor, not two independent subtrees.
    for _ in 0..4 {
        callback = stores.types.intern(Type::Procedure {
            parameters: vec![],
            returns: vec![callback, callback],
            return_names: vec![None; 2],
            directives: Default::default(),
            must_returns: vec![false; 2],
            generic_parameters: vec![],
            calling_convention: jai_semantic_model::CallingConvention::Jai,
            context: true,
            variadic_parameter: None,
            specialization_key: vec![],
        });
    }
    let pointer = stores.types.intern(Type::Pointer {
        pointee: callback,
        typed: true,
    });
    let store = type_info_store(MetadataOwnerId(701), &mut stores, pointer, &target);
    for ty in [callback, pointer] {
        let info = store.get(store.record_of(ty, &target).unwrap()).unwrap();
        let reads = std::cell::Cell::new(0);
        assert!(crate::type_info_demand::requires_source_layout(
            info,
            &store,
            &|id| {
                reads.set(reads.get() + 1);
                stores.types.get(id)
            },
            &|_| panic!("callback storage must not read aggregate headers"),
        ));
        assert_eq!(reads.get(), 0);
    }
}

#[test]
fn stored_procedure_slot_needs_only_nominal_signature() {
    let fixture = ProcedureSlotFixture::new();
    let ProcedureSlotFixture {
        stores,
        opaque,
        payload,
        by_value,
        procedure,
        holder,
    } = &fixture;
    let (payload, by_value, procedure, holder) = (*payload, *by_value, *procedure, *holder);
    let opaque_records = opaque.records();
    let roots = FrozenSemanticRoots::from_type_ids([holder]);
    for runtime in [false, true] {
        let stored = fixture.body(runtime, None);
        let nominal =
            ProcedureSlotFixture::freeze(&opaque_records, roots.clone(), &[&stored]).unwrap();
        assert!(nominal.has_nominal_aggregate(payload));
        assert!(nominal.get_aggregate(payload).is_none());
        assert!(nominal.get_type(by_value).is_some());
        assert_eq!(nominal.get_type(procedure), stores.types().get(procedure));
        crate::TypedConstantEnvironment::from_frozen(&nominal)
            .validate_function(&stored)
            .unwrap();
        // The same type records without the admitted nominal aggregate do
        // not suffice. The verifier must read the signature, not skip it.
        let errors = crate::TypedConstantEnvironment::new(
            nominal.constants(),
            nominal.types(),
            nominal.aggregates(),
            nominal.target(),
            None,
        )
        .validate_function(&stored)
        .unwrap_err();
        assert!(
            errors.iter().any(|error| matches!(
                &error.kind,
                crate::VerifyErrorKind::Context { source, .. }
                    if matches!(&source.kind, crate::VerifyErrorKind::TypeShape {
                        definition: Some(id),
                        reason: crate::VerifyTypeShapeReason::AggregateMissing,
                        ..
                    } if *id == payload)
            )),
            "signature without its nominal identity: {errors:?}"
        );
    }
}

#[test]
fn direct_and_indirect_calls_require_physical_procedure_abi() {
    use jai_semantic_model::LayoutStore;
    let fixture = ProcedureSlotFixture::new();
    let ProcedureSlotFixture {
        stores,
        opaque,
        payload,
        by_value,
        holder,
        ..
    } = &fixture;
    let (payload, by_value, holder) = (*payload, *by_value, *holder);
    let opaque_records = opaque.records();
    let target = TargetSpec::linux_x86_64();
    let roots = FrozenSemanticRoots::from_type_ids([holder]);
    for runtime in [false, true] {
        let stored = fixture.body(runtime, None);
        for indirect in [false, true] {
            let caller = fixture.body(runtime, Some(indirect));
            for functions in [[&stored, &caller], [&caller, &stored]] {
                assert!(matches!(
                    ProcedureSlotFixture::freeze(&opaque_records, roots.clone(), &functions),
                    Err(FrozenSemanticImageError::MissingAggregate(id)) if id == payload
                ));
                let concrete = ProcedureSlotFixture::freeze(
                    &stores.image_records(),
                    roots.clone(),
                    &functions,
                )
                .unwrap();
                assert!(
                    concrete
                        .demand_manifest()
                        .concrete_aggregates()
                        .contains(&payload)
                );
                let mut layouts = LayoutStore::new();
                let id = layouts
                    .layout_of(concrete.types(), concrete.aggregates(), by_value, &target)
                    .unwrap();
                assert_eq!(layouts.get(id).unwrap().size, 24);
            }
        }
    }
}

#[test]
fn native_callable_relocation_requires_physical_procedure_abi_without_call() {
    use jai_semantic_model::{
        DataImage, DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation,
        DataImageRelocationTarget, DataImageRoot,
    };
    let ProcedureSlotFixture {
        stores,
        opaque,
        payload,
        procedure,
        holder,
        ..
    } = ProcedureSlotFixture::new();
    let opaque_records = opaque.records();
    // Test demand discovery, before seal authenticates the external provider.
    let mut data = DataImage {
        bytes: vec![0; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "slot".into(),
            ty: holder,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "slot".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: vec![],
    };
    ProcedureSlotFixture::freeze(
        &opaque_records,
        FrozenSemanticRoots::from_data_image(&data),
        &[],
    )
    .unwrap();
    data.relocations.push(DataImageRelocation {
        offset: 0,
        target: DataImageRelocationTarget::Function("consume".into()),
        addend: 0,
        callable: None,
        callable_signature: Some(procedure),
    });
    assert!(matches!(
        ProcedureSlotFixture::freeze(&opaque_records, FrozenSemanticRoots::from_data_image(&data), &[]),
        Err(FrozenSemanticImageError::MissingAggregate(id)) if id == payload
    ));
    let relocated = ProcedureSlotFixture::freeze(
        &stores.image_records(),
        FrozenSemanticRoots::from_data_image(&data),
        &[],
    )
    .unwrap();
    assert!(
        relocated
            .demand_manifest()
            .concrete_aggregates()
            .contains(&payload)
    );
}

#[test]
fn typed_product_roots_enter_the_demand_manifest() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let void = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Void))
        .expect("void");
    let root_type = stores.types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let function = void_function(SignatureId(55));
    let data_image = jai_semantic_model::DataImage {
        bytes: Vec::new(),
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "root".into(),
            ty: root_type,
            offset: 0,
        }],
        allocations: Vec::new(),
        relocations: Vec::new(),
    };
    let image = FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        MetadataOwnerId(55),
        std::iter::empty(),
        std::iter::empty(),
        FrozenSemanticRoots::from_data_image(&data_image),
        [&function],
    )
    .expect("frozen product-root image");
    assert!(image.demand_manifest().contains_type(root_type));
    assert!(image.get_type(root_type).is_some());
}

#[test]
fn selected_reflection_rejects_a_foreign_source_type_with_the_same_dense_id() {
    let target = TargetSpec::linux_x86_64();
    let original = SemanticStoreOwner::new();
    let foreign = SemanticStoreOwner::new();
    let mut construction = foreign.construction();
    let ty = construction.intern_type(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    assert!(matches!(
        original.records().type_record(ty).as_deref(),
        Some(Type::Primitive(jai_semantic_model::PrimitiveType::S32)),
    ));
    let metadata_owner = MetadataOwnerId(57);
    let mut infos = jai_semantic_model::TypeInfoStore::new();
    infos.set_metadata_owner(metadata_owner);
    let id = infos.type_info(&mut construction, ty, &target).unwrap();
    let function = void_function(SignatureId(57));
    FrozenSemanticImage::from_functions_with_roots(
        original.snapshot(),
        target,
        metadata_owner,
        [(metadata_owner, infos.clone().into())],
        [],
        FrozenSemanticRoots::default(),
        [&function],
    )
    .expect("an unselected foreign metadata graph is inert");
    let error = FrozenSemanticImage::from_functions_with_roots(
        original.snapshot(),
        target,
        metadata_owner,
        [(metadata_owner, infos.into())],
        [],
        FrozenSemanticRoots::new([], [], [(metadata_owner, id)], []),
        [&function],
    )
    .expect_err("a selected foreign source type cannot borrow the local dense id");
    assert_eq!(error, FrozenSemanticImageError::ReflectionStoreMismatch {
        owner: metadata_owner,
        id,
        expected: original.owner_id(),
        actual: foreign.owner_id(),
    });
}

#[test]
fn disjoint_metadata_records_and_revisions_compose_without_expanding_demand() {
    let target = TargetSpec::linux_x86_64();
    let mut code = CodeTreeStore::new();
    let owner = MetadataOwnerId::from(code.owner());
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let primitive = |kind| stores.types.find(&Type::Primitive(kind)).unwrap();
    let s32 = primitive(jai_semantic_model::PrimitiveType::S32);
    let u16 = primitive(jai_semantic_model::PrimitiveType::U16);
    let s64 = primitive(jai_semantic_model::PrimitiveType::S64);
    let mut infos = type_info_store(owner, &mut stores, s32, &target);
    let first = infos.record_of(s32, &target).unwrap();
    let first_records = infos.capture_graph(first);
    let second = infos
        .type_info(&mut stores.construction(), u16, &target)
        .unwrap();
    let second_records = infos.capture_graph(second);
    let unrelated = infos
        .type_info(&mut stores.construction(), s64, &target)
        .unwrap();
    let unrelated_records = infos.capture_graph(unrelated);
    let pins = [b"17", b"29", b"43"]
        .into_iter()
        .map(|source| {
            code.publish(expression_tree(UnitId(57), FileId(57), source))
                .unwrap()
        })
        .collect::<Vec<_>>();
    let image = FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        owner,
        [
            (owner, (*first_records).clone()),
            (owner, (*second_records).clone()),
            (owner, (*unrelated_records).clone()),
            (owner, (*first_records).clone()),
        ],
        code.pins().cloned().chain([pins[0].clone()]),
        FrozenSemanticRoots::new([], [], [(owner, first), (owner, second)], [
            (owner, pins[0].version()),
            (owner, pins[1].version()),
        ]),
        [&void_function(SignatureId(57))],
    )
    .expect("disjoint records and revisions from one owner compose");
    assert_eq!(image.type_info_id_for_type(owner, s64), None);
    let selected = image.type_info_store(owner).expect("selected owner");
    for (id, ty) in [(first, s32), (second, u16)] {
        assert_eq!(image.type_info_id_for_type(owner, ty), Some(id));
        assert_eq!(
            image.get_type_info(owner, id).unwrap().source.ty.type_id(),
            ty
        );
        let receipt = selected
            .semantic_receipt(id, &target)
            .expect("selected receipt");
        assert_eq!(receipt.root_type(), ty);
        assert!(image.authenticates_type_receipt(receipt));
    }
    assert!(
        image
            .type_info_store(owner)
            .unwrap()
            .get(unrelated)
            .is_none()
    );
    assert!(image.get_code_tree(owner, pins[0].version()).is_some());
    assert!(image.get_code_tree(owner, pins[1].version()).is_some());
    assert!(
        !image
            .code_graphs()
            .contains_key(&(owner, pins[2].version()))
    );
    infos.truncate(0);
    code.ensure_view(pins[0].version()).unwrap().source = b"91".to_vec().into();
    assert_eq!(
        image
            .get_type_info(owner, first)
            .unwrap()
            .source
            .ty
            .type_id(),
        s32
    );
    assert_eq!(
        image
            .get_code_tree(owner, pins[0].version())
            .unwrap()
            .source
            .as_slice(),
        b"17"
    );
}

#[test]
#[ignore = "reports isolated TypeInfo input admission and selection timings"]
fn owner_qualified_type_info_selection_scaling() {
    use std::time::Instant;

    const OWNERS: usize = 128;
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let u16 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::U16))
        .unwrap();
    let records = (0..OWNERS)
        .map(|index| {
            let owner = MetadataOwnerId(index as u64 + 1);
            let ty = if index.is_multiple_of(2) { s32 } else { u16 };
            let store = type_info_store(owner, &mut stores, ty, &target);
            let id = store.record_of(ty, &target).unwrap();
            (owner, id, ty, TypeInfoGraph::from(store))
        })
        .collect::<Vec<_>>();
    let stores = stores.finish();

    // Hold demand fixed while growing unused inputs, then reuse the full input
    // size while growing the number of selected owners.
    for (supplied, demanded) in [(1, 1), (16, 1), (OWNERS, 1), (OWNERS, 16), (OWNERS, OWNERS)] {
        let inputs = records[..supplied]
            .iter()
            .map(|(owner, _, _, graph)| (*owner, graph.clone()))
            .rev()
            .collect::<Vec<_>>();
        let expected = records[..demanded].iter();
        let demands = expected
            .clone()
            .map(|&(owner, id, ..)| (owner, id))
            .collect();

        let start = Instant::now();
        let admitted = unique_type_info_map(inputs).unwrap();
        let admission = start.elapsed();
        let start = Instant::now();
        let selected = select_type_info_records(&admitted, &demands);
        let selection = start.elapsed();

        assert_eq!(admitted.len(), supplied);
        assert_eq!(selected.len(), demanded);
        for &(owner, id, ty, _) in expected {
            let graph = &selected[&owner];
            assert_eq!(graph.metadata_owner(), Some(owner));
            assert_eq!(graph.iter().count(), 1);
            let info = graph.get(id).expect("selected owner-local record");
            assert_eq!(info.source.ty.type_id(), ty);
            let receipt = graph
                .semantic_receipt(id, &target)
                .expect("selected receipt");
            assert_eq!(receipt.root_type(), ty);
            assert!(receipt.authenticates_stores(&stores));
        }
        eprintln!(
            "input_owners={supplied} input_records={supplied} selected_owners={demanded} selected_records={demanded} admission_ns={} selection_ns={}",
            admission.as_nanos(),
            selection.as_nanos()
        );
    }
}

#[test]
fn conflicting_unused_type_info_records_are_rejected() {
    let target = TargetSpec::linux_x86_64();
    let function = void_function(SignatureId(56));
    let owner = MetadataOwnerId(56);
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let s64 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S64))
        .unwrap();
    let first_infos = type_info_store(owner, &mut stores, s32, &target);
    let mut conflicting_infos = first_infos.clone();
    conflicting_infos.truncate(0);
    conflicting_infos
        .type_info(&mut stores.construction(), s64, &target)
        .unwrap();
    let stores = stores.finish();
    let type_info_error = FrozenSemanticImage::from_function(
        stores,
        target,
        owner,
        [
            (owner, first_infos.into()),
            (owner, conflicting_infos.into()),
        ],
        std::iter::empty(),
        &function,
    )
    .expect_err("conflicting TypeInfo records must be rejected even without TypeInfo demand");
    assert!(matches!(
        type_info_error,
        FrozenSemanticImageError::ConflictingTypeInfoInput { owner: found, conflict: jai_semantic_model::TypeInfoGraphConflict::Record(_) } if found == owner
    ));
}

#[test]
fn boxed_operands_demand_the_selected_owner_and_reject_a_crossed_descriptor() {
    use jai_semantic_model::PrimitiveType as P;
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    {
        let stores = &mut *stores;
        canonical_any_header(&mut stores.types, &mut stores.aggregates);
    }
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let ty = |p| stores.types.find(&Type::Primitive(p)).unwrap();
    let (a, b, any) = (ty(P::S32), ty(P::S64), ty(P::Any));
    let (first, second, receiver) = (
        MetadataOwnerId(701),
        MetadataOwnerId(702),
        MetadataOwnerId(703),
    );
    let left = type_info_store(first, &mut stores, a, &target);
    let right = type_info_store(second, &mut stores, b, &target);
    let (i, j) = (
        left.record_of(a, &target).unwrap(),
        right.record_of(b, &target).unwrap(),
    );
    assert_eq!(i, j, "competing owner-local ordinal");
    let c = stores.constants.intern(ConstantValue::TypeInfo {
        owner: first,
        id: i,
    });
    let d = stores.constants.intern(ConstantValue::TypeInfo {
        owner: second,
        id: j,
    });
    let one = stores.constants.intern(ConstantValue::Integer(1.into()));
    let pointer = stores.types.intern(Type::Pointer {
        pointee: b,
        typed: true,
    });
    let image = stores.finish();
    let freeze = |boxed, borrowed| {
        let mut builder =
            crate::FunctionBuilder::new(SignatureId(701), crate::ExecutableSignature {
                parameters: vec![],
                returns: vec![],
                calling_convention: crate::ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            });
        let block = builder.create_block();
        let value = builder.append_constant(block, a, one, None).unwrap();
        builder
            .append_cast(block, any, value, crate::CastKind::BoxAny(boxed), None)
            .unwrap();
        let place = builder.add_stack_place(b, 8);
        builder.append_alloc_stack(block, place, None).unwrap();
        let address = builder
            .append_address_of(block, pointer, place, None)
            .unwrap();
        builder
            .append_cast(
                block,
                any,
                address,
                crate::CastKind::BorrowAny(borrowed),
                None,
            )
            .unwrap();
        builder
            .set_terminator(block, crate::Terminator::Return { values: vec![] }, None)
            .unwrap();
        let function = builder.finish().unwrap();
        FrozenSemanticImage::from_function(
            image.clone(),
            target,
            receiver,
            [(first, left.clone().into()), (second, right.clone().into())],
            [],
            &function,
        )
    };
    let valid = freeze(c, d).unwrap();
    assert_eq!(valid.type_info_id_for_type(first, a), Some(i));
    assert_eq!(valid.type_info_id_for_type(second, b), Some(j));
    assert_eq!(valid.type_info_id_for_type(second, a), None);
    assert_eq!(valid.get_type_info(first, i).unwrap().size, 4);
    assert_eq!(valid.get_type_info(second, j).unwrap().size, 8);
    assert!(valid.get_type_info(receiver, i).is_none());
    assert!(
        matches!(freeze(d, d), Err(FrozenSemanticImageError::InvalidBoxDescriptor { descriptor, .. }) if descriptor == d)
    );
    assert!(
        matches!(freeze(c, c), Err(FrozenSemanticImageError::InvalidBoxDescriptor { descriptor, .. }) if descriptor == c)
    );
}

#[test]
fn ordinary_type_info_constant_cannot_import_a_different_target_record() {
    let target = TargetSpec::linux_x86_64();
    let other = TargetSpec::with_layout(
        jai_semantic_model::Target::LinuxX64,
        target.layout().with_int_size(4),
    )
    .unwrap();
    let owner = MetadataOwnerId(714);
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let ty = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let store = type_info_store(owner, &mut stores, ty, &other);
    let id = store.record_of(ty, &other).unwrap();
    let constant = stores
        .constants
        .intern(ConstantValue::TypeInfo { owner, id });
    let receipt = stores.finish();
    let function = void_function(SignatureId(714));
    let freeze = |target| {
        FrozenSemanticImage::from_function_with_roots(
            receipt.clone(),
            target,
            owner,
            [(owner, store.clone().into())],
            [],
            FrozenSemanticRoots::new([], [constant], [], []),
            &function,
        )
    };
    assert!(freeze(other).unwrap().get_type_info(owner, id).is_some());
    assert!(matches!(
        freeze(target),
        Err(FrozenSemanticImageError::WrongTarget)
    ));
}

#[test]
fn owner_local_type_info_ids_remain_distinct() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    let first = MetadataOwnerId(61);
    let second = MetadataOwnerId(62);
    let first_infos = type_info_store(first, &mut stores, s32, &target);
    let second_infos = type_info_store(second, &mut stores, s32, &target);
    assert_eq!(
        first_infos.find_source_type(s32),
        second_infos.find_source_type(s32)
    );
    let first_info = first_infos.find_source_type(s32).expect("first info");
    let second_info = second_infos.find_source_type(s32).expect("second info");
    let first_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner: first,
        id: first_info,
    });
    let second_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner: second,
        id: second_info,
    });
    let mut builder =
        super::super::FunctionBuilder::new(SignatureId(61), super::super::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: super::super::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .append_constant(entry, s32, first_constant, None)
        .expect("first TypeInfo constant");
    builder
        .append_constant(entry, s32, second_constant, None)
        .expect("second TypeInfo constant");
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    let function = builder.finish().expect("owner collision function");
    let store_image = stores.finish();
    let image = FrozenSemanticImage::from_function(
        store_image,
        target,
        first,
        [(first, first_infos.into()), (second, second_infos.into())],
        std::iter::empty(),
        &function,
    )
    .expect("owner-local TypeInfo image");
    assert_eq!(first_info, second_info);
    assert!(image.get_type_info(first, first_info).is_some());
    assert!(image.get_type_info(second, second_info).is_some());
    assert_ne!((first, first_info), (second, second_info));
}

#[test]
fn runtime_type_constants_demand_their_type_info_record() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    let type_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Type))
        .expect("Type");
    let owner = MetadataOwnerId(65);
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let infos = type_info_store(owner, &mut stores, s32, &target);
    let info = infos.find_source_type(s32).expect("s32 TypeInfo");
    let wrong_owner = MetadataOwnerId(66);
    let wrong_infos = type_info_store(wrong_owner, &mut stores, s32, &target);
    let type_constant = stores.constants.intern(ConstantValue::Type(s32));
    let array = stores.types.intern(Type::FixedArray {
        element: type_type,
        length: 1,
    });
    let nested = stores.constants.intern(ConstantValue::Aggregate {
        ty: array,
        fields: vec![(None, type_constant)],
    });
    let mut builder =
        super::super::FunctionBuilder::new(SignatureId(65), super::super::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: super::super::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .append_constant(entry, type_type, type_constant, None)
        .expect("Type constant");
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    let function = builder.finish().expect("Type constant function");
    let store_image = stores.finish();
    let records = store_image.image_records();
    for name in ["Type_Info", "Type_Info_Integer"] {
        let definition = records
            .find_canonical_aggregate(jai_semantic_model::AggregateKind::Struct, name)
            .expect("demanded Type_Info layout declaration");
        assert!(
            records
                .find_type(&Type::Aggregate {
                    definition,
                    arguments: Vec::new(),
                })
                .is_some(),
            "demanded Type_Info layout `{name}` has a type"
        );
    }
    assert!(
        super::manifest::DemandRecords::declared_struct_type(&records, "Type_Info").is_some(),
        "the immutable record view resolves the canonical Type_Info ABI layout"
    );
    let image = FrozenSemanticImage::from_function_with_roots(
        store_image.clone(),
        target,
        owner,
        [(owner, infos.clone().into())],
        std::iter::empty(),
        FrozenSemanticRoots::default().with_native_functions(),
        &function,
    )
    .expect("frozen Type constant image");
    assert!(image.demand_manifest().contains_type_info(owner, info));
    super::super::TypedConstantEnvironment::from_frozen(&image)
        .validate_function(&function)
        .expect("runtime Type constant must certify");

    let missing = FrozenSemanticImage::from_function_with_roots(
        store_image.clone(),
        target,
        owner,
        std::iter::empty(),
        std::iter::empty(),
        FrozenSemanticRoots::default().with_native_functions(),
        &function,
    )
    .expect_err("runtime Type constant without TypeInfo must fail");
    assert!(matches!(
        missing,
        FrozenSemanticImageError::MissingTypeInfoForType {
            owner: missing_owner,
            source_type: missing_source,
        } if missing_owner == owner && missing_source == s32
    ));

    let mut ctfe = function;
    ctfe.flags.runtime = false;
    let image = FrozenSemanticImage::from_function(
        store_image.clone(),
        target,
        owner,
        std::iter::empty(),
        std::iter::empty(),
        &ctfe,
    )
    .expect("nominal CTFE Type does not require a ready TypeInfo record");
    assert!(image.get_type(s32).is_some());
    assert!(image.get_type_info(owner, info).is_none());
    super::super::TypedConstantEnvironment::from_frozen(&image)
        .validate_function(&ctfe)
        .expect("nominal CTFE Type must certify without TypeInfo");

    // A read image may retain the exact same nested constant before its
    // descriptor exists. Merging a target root upgrades the payload demand.
    let nominal_roots = FrozenSemanticRoots::new([array], [nested], [], []);
    let read_only = FrozenSemanticImage::from_functions_with_roots(
        store_image.clone(),
        target,
        owner,
        [],
        [],
        nominal_roots.clone(),
        std::iter::empty::<&super::super::Function>(),
    )
    .expect("data-only capture without TypeInfo");
    assert!(read_only.get_constant(type_constant).is_some());
    assert!(read_only.get_type_info(owner, info).is_none());
    let mut emitted_roots = nominal_roots;
    emitted_roots
        .merge(FrozenSemanticRoots::default().with_native_constants([nested]))
        .unwrap();
    let emitted = FrozenSemanticImage::from_functions_with_roots(
        store_image.clone(),
        target,
        owner,
        [(owner, infos.into())],
        [],
        emitted_roots.clone(),
        std::iter::empty::<&super::super::Function>(),
    )
    .expect("nested native Type payload");
    assert_eq!(emitted.type_info_id_for_type(owner, s32), Some(info));
    let error = FrozenSemanticImage::from_functions_with_roots(
        store_image,
        target,
        owner,
        [(wrong_owner, wrong_infos.into())],
        [],
        emitted_roots,
        std::iter::empty::<&super::super::Function>(),
    )
    .expect_err("a valid descriptor from an unrelated owner cannot back target data");
    assert!(
        matches!(error, FrozenSemanticImageError::MissingTypeInfoForType {
        owner: missing_owner, source_type: source,
    } if missing_owner == owner && source == s32)
    );
}

#[test]
fn direct_published_type_info_authorization_uses_only_demanded_pins() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let bool_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Bool))
        .expect("bool");
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    declare_type_info_layouts(&mut stores, &["Type_Info", "Type_Info_Integer"]);
    let owner = MetadataOwnerId(67);
    let mut infos = TypeInfoStore::new();
    infos.set_metadata_owner(owner);
    let (bool_info, integer_info) = {
        let mut construction = stores.construction();
        (
            infos
                .type_info(&mut construction, bool_type, &target)
                .expect("bool Type_Info"),
            infos
                .type_info(&mut construction, s32, &target)
                .expect("integer Type_Info"),
        )
    };
    let bool_published = TypeInfoId::PublishedImage(0);
    let integer_published = TypeInfoId::PublishedImage(u32::MAX - 1);
    let mut bool_source = infos.get(bool_info).unwrap().clone();
    bool_source.id = bool_published;
    let mut integer_source = infos.get(integer_info).unwrap().clone();
    integer_source.id = integer_published;
    let bool_receipt = infos.semantic_receipt(bool_info, &target).unwrap().clone();
    let integer_receipt = infos
        .semantic_receipt(integer_info, &target)
        .unwrap()
        .clone();
    let mut source_receipts = BTreeMap::from([(bool_published, bool_receipt)]);
    source_receipts.insert(integer_published, integer_receipt);
    let mut generation_inputs = BTreeMap::new();
    if let Some(inputs) = infos.generation_inputs(bool_info) {
        generation_inputs.insert(bool_published, inputs.clone());
    }
    if let Some(inputs) = infos.generation_inputs(integer_info) {
        generation_inputs.insert(integer_published, inputs.clone());
    }
    let pin = |records| {
        jai_semantic_model::PublishedTypeInfoGraph::new(
            bool_published,
            records,
            BTreeMap::new(),
            source_receipts.clone(),
            generation_inputs.clone(),
            BTreeMap::from([
                (bool_published, bool_source.clone()),
                (integer_published, integer_source.clone()),
            ]),
            BTreeMap::new(),
        )
    };
    for first in [&integer_source, &bool_source] {
        assert!(matches!(
            pin(vec![first.clone(), bool_source.clone()]),
            Err(jai_semantic_model::SemanticInputError::DifferentImage)
        ));
    }
    let pinned_graph = pin(vec![bool_source.clone(), integer_source.clone()])
        .expect("one pinned graph may retain an unrelated published record");
    assert!(pinned_graph.get(TypeInfoId::Interned(0)).is_none());
    assert!(pinned_graph.get(TypeInfoId::PublishedImage(1)).is_none());

    let type_info_definition = stores
        .aggregates
        .find_canonical(jai_semantic_model::AggregateKind::Struct, "Type_Info")
        .expect("Type_Info ABI declaration");
    let type_info_record = stores.types.intern(Type::Aggregate {
        definition: type_info_definition,
        arguments: Vec::new(),
    });
    let type_info_type = stores.types.intern(Type::Pointer {
        pointee: type_info_record,
        typed: true,
    });
    let bool_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner,
        id: bool_published,
    });
    let integer_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner,
        id: integer_published,
    });
    let absent_published = TypeInfoId::PublishedImage(u32::MAX);
    let absent_constant = stores.constants.intern(ConstantValue::TypeInfo {
        owner,
        id: absent_published,
    });
    let function_with_constant = |signature, constant| {
        let mut builder =
            super::super::FunctionBuilder::new(signature, super::super::ExecutableSignature {
                parameters: Vec::new(),
                returns: Vec::new(),
                calling_convention: super::super::ExecutableCallingConvention::Jai,
                context_type: None,
                variadic: false,
                compile_time_only: false,
            });
        let entry = builder.create_block();
        builder
            .append_constant(entry, type_info_type, constant, None)
            .expect("published Type_Info constant");
        builder
            .set_terminator(
                entry,
                super::super::Terminator::Return { values: Vec::new() },
                None,
            )
            .expect("return terminator");
        builder.finish().expect("Type_Info constant function")
    };
    let bool_function = function_with_constant(SignatureId(67), bool_constant);
    let integer_function = function_with_constant(SignatureId(68), integer_constant);
    let absent_function = function_with_constant(SignatureId(69), absent_constant);

    let image = FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        owner,
        std::iter::empty(),
        std::iter::empty(),
        FrozenSemanticRoots::default().with_published_type_info_graphs([pinned_graph]),
        [&bool_function],
    )
    .expect("direct published Type_Info function image");
    assert!(
        image
            .demand_manifest()
            .contains_published_type_info(bool_published)
    );
    assert!(
        !image
            .demand_manifest()
            .contains_published_type_info(integer_published),
        "retaining an unrelated record must not make it part of the image demand"
    );
    image.authorize_function(&bool_function).unwrap();
    super::super::TypedConstantEnvironment::from_frozen(&image)
        .validate_function(&bool_function)
        .expect("direct published Type_Info function must certify without Code capture");
    assert!(
        image
            .authorize_function(&integer_function)
            .unwrap_err()
            .contains(&FrozenSemanticImageError::UndemandedPublishedTypeInfo(
                integer_published,
            )),
        "a pinned but undemanded published ID must remain unauthorized"
    );
    assert!(
        image
            .authorize_function(&absent_function)
            .unwrap_err()
            .contains(&FrozenSemanticImageError::MissingPublishedTypeInfo(
                absent_published,
            )),
        "an absent published ID must remain rejected"
    );
}

#[test]
fn layout_only_roots_do_not_demand_runtime_type_info() {
    let target = TargetSpec::linux_x86_64();
    let stores = SemanticStoreOwner::new().snapshot().builder();
    let s32 = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    let image = FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        MetadataOwnerId(66),
        std::iter::empty(),
        std::iter::empty(),
        FrozenSemanticRoots::default().with_layout_types([s32]),
        [void_function(SignatureId(66))],
    )
    .expect("layout-only semantic root");

    assert!(image.demand_manifest().contains_type(s32));
    assert!(image.get_type(s32).is_some());
    assert!(
        image.demand_manifest().type_infos().is_empty(),
        "a layout-only root must not require runtime reflection metadata"
    );
}

#[test]
fn type_reservation_selects_only_its_descriptor_layout() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    declare_type_info_layouts(&mut stores, &["Type_Info_Integer", "Type_Info_Float"]);
    let integer = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S8))
        .unwrap();
    let layout = |name| {
        let definition = stores
            .aggregates
            .find_canonical(jai_semantic_model::AggregateKind::Struct, name)
            .unwrap();
        stores
            .types
            .find(&Type::Aggregate {
                definition,
                arguments: Vec::new(),
            })
            .unwrap()
    };
    let integer_layout = layout("Type_Info_Integer");
    let other_layout = layout("Type_Info_Float");
    let stores = stores.finish();
    let freeze = |roots| {
        FrozenSemanticImage::from_image_records_with_roots(
            &stores.image_records(),
            target,
            MetadataOwnerId(66),
            [],
            [],
            roots,
            std::iter::empty::<&Function>(),
        )
        .unwrap()
    };
    let nominal = freeze(FrozenSemanticRoots::from_type_ids([integer]));
    assert!(nominal.types().get(integer_layout).is_none());
    let reserved = freeze(
        FrozenSemanticRoots::default()
            .with_type_reservations([integer])
            .with_reservation_layouts([("Type_Info_Integer", integer_layout)]),
    );
    assert!(reserved.get_type(integer_layout).is_some());
    assert!(reserved.types().get(other_layout).is_none());
    assert!(reserved.demand_manifest().type_infos().is_empty());
    assert!(reserved.demand_manifest().published_type_infos().is_empty());
}

#[test]
fn late_type_info_publication_does_not_extend_a_frozen_image() {
    let target = TargetSpec::linux_x86_64();
    let semantic_owner = SemanticStoreOwner::new();
    declare_type_info_layouts_in_owner(&semantic_owner, &[
        "Type_Info",
        "Type_Info_Integer",
        "Type_Info_Pointer",
    ]);
    let s32 = semantic_owner
        .types()
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .expect("s32");
    let pointer = semantic_owner.types_mut().intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let owner = MetadataOwnerId(66);
    let mut source_infos = TypeInfoStore::new();
    source_infos.set_metadata_owner(owner);
    let initial_info = {
        let mut construction = semantic_owner.construction();
        source_infos
            .type_info(&mut construction, s32, &target)
            .expect("initial TypeInfo")
    };
    let constant = semantic_owner.intern_constant(ConstantValue::TypeInfo {
        owner,
        id: initial_info,
    });
    let mut builder =
        super::super::FunctionBuilder::new(SignatureId(66), super::super::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: super::super::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .append_constant(entry, s32, constant, None)
        .expect("TypeInfo constant");
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    let function = builder.finish().expect("TypeInfo function");
    let source_image = semantic_owner.snapshot();
    let image = FrozenSemanticImage::from_function(
        source_image,
        target,
        owner,
        [(owner, source_infos.clone().into())],
        std::iter::empty(),
        &function,
    )
    .expect("frozen image");
    let late_info = {
        let mut construction = semantic_owner.construction();
        source_infos
            .type_info(&mut construction, pointer, &target)
            .expect("late TypeInfo")
    };
    assert!(image.get_type_info(owner, initial_info).is_some());
    assert!(image.get_type_info(owner, late_info).is_none());
    assert!(image.get_type(pointer).is_none());
}

#[test]
fn captured_code_bindings_join_semantic_closure_without_runtime_type_info() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let code_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Code))
        .unwrap();
    let captured_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::S32))
        .unwrap();
    let type_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Type))
        .unwrap();
    let captured_value = stores.constants.intern(ConstantValue::Integer(31.into()));
    let captured_binding = |universe, constant, value: i32| {
        jai_semantic_model::SubstitutionValue::Value(
            jai_semantic_model::NormalizedSubstitutionValue::from_normalized_input(
                std::sync::Arc::new(jai_semantic_model::NormalizedValueKey {
                    domain: jai_semantic_model::ValueKeyDomain { universe, target },
                    ty: captured_type,
                    storage: jai_semantic_model::StorageValueKey::new(
                        [jai_semantic_model::StorageKeyRun::Bytes(
                            value.to_le_bytes().to_vec(),
                        )],
                        &[],
                    )
                    .unwrap(),
                }),
                jai_semantic_model::SubstitutionRepresentation::Constant(constant),
            ),
        )
    };
    let mut code_store = CodeTreeStore::new();
    let owner = MetadataOwnerId::from(code_store.owner());
    let mut tree = expression_tree(UnitId(74), FileId(74), b"1");
    let mut issuer = jai_semantic_model::DeclarationIdentityIssuer::new(
        jai_base::SourceOwnerIdentity::Instance((
            UnitId(74),
            jai_semantic_model::FileNamespaceId::Standalone {
                unit: UnitId(74),
                file: FileId(74),
            },
        )),
        FileId(74),
    );
    let declaration = issuer.issue().unwrap();
    let type_declaration = issuer.issue().unwrap();
    tree.capture_bindings =
        jai_codetree::CapturedCodeEnvironment::new(jai_semantic_model::CodeCaptureBindings {
            owner: jai_codetree::CodeSemanticOwner {
                source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit: UnitId(74),
                    instance: jai_base::UnitInstanceFingerprint([0x37; 32]),
                }),
                file: FileId(74),
                revision: jai_base::SourceRevision(1),
            },
            store_owner: stores.owner_id(),
            name_bindings: std::collections::BTreeMap::new(),
            values: std::collections::BTreeMap::from([
                (
                    declaration.clone(),
                    captured_binding(stores.universe_id(), captured_value, 31),
                ),
                (
                    type_declaration.clone(),
                    jai_semantic_model::SubstitutionValue::Type(captured_type),
                ),
            ]),
            declaration_types: std::collections::BTreeMap::from([
                (declaration.clone(), captured_type),
                (type_declaration.clone(), type_type),
            ]),
            published_type_infos: std::collections::BTreeMap::new(),
        });
    let pin = code_store.publish(tree).unwrap();
    let handle = code_store.code_handle(pin.version()).unwrap();
    let code = stores
        .constants
        .intern(ConstantValue::Code { owner, handle });
    let mut foreign = SemanticStoreOwner::new().snapshot().builder();
    let foreign_type = foreign
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::F64))
        .unwrap();
    let foreign_value = foreign.constants.intern(ConstantValue::Integer(79.into()));
    assert_eq!(captured_value, foreign_value);
    assert_ne!(
        stores.constants.get(captured_value),
        foreign.constants.get(foreign_value),
    );
    let mut foreign_tree = pin.tree().clone();
    let mut foreign_bindings = foreign_tree
        .capture_bindings
        .get::<jai_semantic_model::CodeCaptureBindings>()
        .unwrap()
        .clone();
    foreign_bindings.store_owner = foreign.owner_id();
    foreign_bindings.values.insert(
        declaration,
        captured_binding(foreign.universe_id(), foreign_value, 79),
    );
    foreign_bindings.values.insert(
        type_declaration,
        jai_semantic_model::SubstitutionValue::Type(foreign_type),
    );
    foreign_tree.capture_bindings = jai_codetree::CapturedCodeEnvironment::new(foreign_bindings);
    let foreign_pin = code_store.publish(foreign_tree).unwrap();
    let foreign_code = stores.constants.intern(ConstantValue::Code {
        owner,
        handle: code_store.code_handle(foreign_pin.version()).unwrap(),
    });
    let code_function = |constant| {
        let empty = void_function(SignatureId(74));
        let mut builder = super::super::FunctionBuilder::new(
            empty.signature,
            empty.signatures[&empty.signature].clone(),
        );
        let entry = builder.create_block();
        builder
            .append_constant(entry, code_type, constant, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                super::super::Terminator::Return { values: Vec::new() },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    };
    let function = code_function(code);
    let stores = stores.finish();
    let expected_store = stores.owner_id();
    let image = FrozenSemanticImage::from_function(
        stores.clone(),
        target,
        owner,
        std::iter::empty(),
        code_store.pins().cloned(),
        &function,
    )
    .expect("semantic capture bindings require no runtime Type_Info record");
    assert!(image.demand_manifest().contains_constant(captured_value));
    assert!(image.demand_manifest().contains_type(captured_type));
    assert!(image.demand_manifest().contains_type(type_type));
    assert!(image.get_code(owner, handle).is_some());
    let error = FrozenSemanticImage::from_function(
        stores,
        target,
        owner,
        std::iter::empty(),
        code_store.pins().cloned(),
        &code_function(foreign_code),
    )
    .expect_err("foreign capture IDs must not be reinterpreted in this store");
    assert_eq!(error, FrozenSemanticImageError::CaptureStoreMismatch {
        expected: expected_store,
        actual: foreign.owner_id(),
    },);
}

#[test]
fn late_code_publication_does_not_extend_a_frozen_image() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let code_type = stores
        .types
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Code))
        .expect("Code");
    let mut source_store = CodeTreeStore::new();
    let owner = MetadataOwnerId::from(source_store.owner());
    let source = b"1";

    let version = source_store
        .publish(expression_tree(UnitId(71), FileId(71), source))
        .expect("publish code")
        .version();
    let handle = source_store.code_handle(version).expect("code handle");
    source_store
        .ensure_view(version)
        .expect("editable code view")
        .source = b"9".to_vec().into();
    let code = stores
        .constants
        .intern(ConstantValue::Code { owner, handle });
    let mut function = void_function(SignatureId(71));
    let mut builder = super::super::FunctionBuilder::new(
        function.signature,
        function.signatures[&function.signature].clone(),
    );
    let entry = builder.create_block();
    builder
        .append_constant(entry, code_type, code, None)
        .expect("Code constant");
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    function = builder.finish().expect("function with Code");
    let image = FrozenSemanticImage::from_function(
        stores.finish(),
        target,
        owner,
        std::iter::empty(),
        source_store.pins().cloned(),
        &function,
    )
    .expect("frozen image");
    assert!(image.get_code(owner, handle).is_some());
    let source = b"2";

    let later = source_store
        .publish(expression_tree(UnitId(71), FileId(71), source))
        .expect("late publication")
        .version();
    assert_ne!(later, version);
    assert!(image.get_code_tree(owner, later).is_none());
    assert_eq!(
        image
            .get_code_tree(owner, version)
            .expect("old code")
            .source
            .as_slice(),
        b"1"
    );
}

#[test]
fn completed_program_retains_owned_code_without_extending_its_original_store() {
    let owner = SemanticStoreOwner::new();
    let source = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(source).unwrap();
    let mut code_store = CodeTreeStore::new();
    let original_code_store = code_store.clone();
    let code_owner = MetadataOwnerId::from(code_store.owner());

    let pin = code_store
        .publish(expression_tree(UnitId(72), FileId(72), b"42"))
        .unwrap();
    let handle = code_store.code_handle(pin.version()).unwrap();
    let graph = Arc::new(CodeGraphImage::close(pin, |_, _| None).unwrap());
    drop(code_store);
    let constant = construction.intern_constant(ConstantValue::Code {
        owner: code_owner,
        handle,
    });
    let selected = construction
        .record_scope()
        .unwrap()
        .selected_values([], [constant])
        .unwrap();
    let completed = construction.freeze_selected(&selected).unwrap();
    let function = void_function(SignatureId(72));
    let roots = FrozenSemanticRoots::new([], [constant], [], []);
    assert!(matches!(
        FrozenSemanticImage::from_image_records_with_roots(
            &completed.image_records(),
            TargetSpec::linux_x86_64(),
            code_owner,
            [],
            [],
            roots.clone(),
            [&function],
        ),
        Err(FrozenSemanticImageError::MissingCodeTree { owner, version })
            if owner == code_owner && version == handle.version
    ));
    let image = FrozenSemanticImage::from_image_records_with_roots(
        &completed.image_records(),
        TargetSpec::linux_x86_64(),
        code_owner,
        [],
        graph.pins().cloned(),
        roots,
        [&function],
    )
    .expect("the new program owns its produced Code graph");
    drop(graph);
    assert_eq!(
        image
            .get_code_tree(code_owner, handle.version)
            .unwrap()
            .source
            .as_slice(),
        b"42"
    );
    assert!(original_code_store.published(handle.version).is_none());
}

#[test]
fn frozen_image_rejects_stale_code_when_replacement_reuses_its_version() {
    let (stale_owner, stale_handle) = {
        let mut stale_store = CodeTreeStore::new();
        let stale_pin = stale_store
            .publish(expression_tree(UnitId(72), FileId(72), b"11"))
            .expect("publish stale source");
        (MetadataOwnerId::from(stale_store.owner()), CodeHandle {
            version: stale_pin.version(),
            root: stale_pin.root,
        })
    };

    let mut replacement_store = CodeTreeStore::new();
    let replacement_owner = MetadataOwnerId::from(replacement_store.owner());
    let replacement_pin = replacement_store
        .publish(expression_tree(UnitId(73), FileId(73), b"22"))
        .expect("publish replacement");
    assert_eq!(replacement_pin.version(), stale_handle.version);
    assert_ne!(replacement_owner, stale_owner);

    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let code_type = owner
        .types()
        .find(&Type::Primitive(jai_semantic_model::PrimitiveType::Code))
        .expect("Code");
    let stale_code = owner.constants_mut().intern(ConstantValue::Code {
        owner: stale_owner,
        handle: stale_handle,
    });
    let mut builder =
        super::super::FunctionBuilder::new(SignatureId(73), super::super::ExecutableSignature {
            parameters: Vec::new(),
            returns: Vec::new(),
            calling_convention: super::super::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
    let entry = builder.create_block();
    builder
        .append_constant(entry, code_type, stale_code, None)
        .expect("stale Code constant");
    builder
        .set_terminator(
            entry,
            super::super::Terminator::Return { values: Vec::new() },
            None,
        )
        .expect("return terminator");
    let function = builder.finish().expect("function with stale Code");

    assert_eq!(
        FrozenSemanticImage::from_function(
            owner.snapshot(),
            TargetSpec::linux_x86_64(),
            stale_owner,
            std::iter::empty(),
            replacement_store.pins().cloned(),
            &function,
        )
        .unwrap_err(),
        FrozenSemanticImageError::MissingCodeTree {
            owner: stale_owner,
            version: stale_handle.version,
        }
    );
}

#[test]
fn primitive_code_node_parameters_select_the_receiving_compiler_layout() {
    use jai_semantic_model::PrimitiveType;

    use crate::{CompileTimeOp, FunctionBuilder, Terminator, ValueClass};

    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let node = stores
        .types
        .intern(Type::Primitive(PrimitiveType::CodeNode));
    let pointer = stores.types.intern(Type::Pointer {
        pointee: node,
        typed: true,
    });
    let string = stores.types.intern(Type::Primitive(PrimitiveType::String));
    let base = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Code_Node".into(),
        source_fingerprint: 701,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut stores.aggregates, base);
    let base_type = stores.types.intern(Type::Aggregate {
        definition: base,
        arguments: vec![],
    });
    let nominal = stores.finish();
    let mut stores = nominal.builder();
    stores.aggregates.get_mut(base).unwrap().code_node_base = true;
    let compiler_layout = stores.finish();

    for parameter in [node, pointer] {
        let mut builder = FunctionBuilder::new(SignatureId(0), crate::ExecutableSignature {
            parameters: vec![parameter],
            returns: vec![string],
            calling_convention: crate::ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        builder.set_runtime(false);
        let entry = builder.create_block();
        let code = builder
            .add_block_parameter(entry, parameter, ValueClass::Runtime)
            .unwrap();
        let text = builder
            .append_compile_time_value(
                entry,
                string,
                CompileTimeOp::CompilerCodeToString { code },
                None,
            )
            .unwrap();
        builder
            .set_terminator(entry, Terminator::Return { values: vec![text] }, None)
            .unwrap();
        let function = builder.finish().unwrap();
        let freeze = |stores| {
            FrozenSemanticImage::from_function(
                stores,
                TargetSpec::linux_x86_64(),
                MetadataOwnerId(1),
                [],
                [],
                &function,
            )
        };
        assert!(
            matches!(freeze(nominal.clone()), Err(FrozenSemanticImageError::DescriptorRecord {
            ty,
            error: jai_semantic_model::DescriptorRecordError::MissingHeader("Code_Node"),
        }) if ty == node)
        );
        let frozen = freeze(compiler_layout.clone()).unwrap();
        assert_eq!(
            frozen.demand_manifest().code_layout_types(),
            &BTreeSet::from([base_type])
        );
        assert!(
            frozen
                .demand_manifest()
                .concrete_aggregates()
                .contains(&base)
        );
        crate::TypedConstantEnvironment::from_frozen(&frozen)
            .validate_function(&function)
            .unwrap();
    }
}
