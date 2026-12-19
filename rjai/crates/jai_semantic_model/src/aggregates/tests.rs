use std::collections::BTreeSet;
use std::sync::Arc;

use jai_base::TextRange;
use num_bigint::BigInt;

use super::*;
use crate::test_support::synthetic_compiler_owned_enum_member;
use crate::{ConstantInterner, PrimitiveType, Type, TypeInterner};

fn code_node_instance_records(
    finalize: bool,
) -> (crate::SemanticStoresBuilder, AggregateId, AggregateId) {
    let mut stores = crate::SemanticSourceStores::new();
    let template = stores.aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Flagged_Template".into(),
        source_fingerprint: 91,
    });
    stores
        .aggregates
        .get_mut(template)
        .expect("template")
        .publish_test_fields(Vec::new());
    let identity = generic_parameter_identity([91; 32], &[], 0, "T");
    let type_parameter = GenericParameter {
        name: "T".into(),
        origin: crate::GenericParameterOrigin::Named,
        ty: None,
        restriction: None,
        compile_time: false,
        identity: Some(identity),
        default: crate::GenericParameterDefault::Absent,
    };
    stores
        .aggregates
        .get_mut(template)
        .expect("template")
        .parameters
        .push(type_parameter);
    stores
        .aggregates
        .get_mut(template)
        .expect("template")
        .code_node_base = true;

    let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = stores
        .aggregates
        .substitution_from_arguments(template, &arguments, &stores.types)
        .expect("typed aggregate substitution");
    let request = stores
        .aggregates
        .begin_instance_with_substitution(
            template,
            &arguments,
            &substitution,
            &mut stores.types,
            &mut stores.constants,
        )
        .expect("begin concrete instance");
    let AggregateInstanceRequest::Build(instance_builder) = request else {
        panic!("first request owns the instance build");
    };
    let instance = instance_builder.id();
    if finalize {
        let mut instance_builder = instance_builder;
        instance_builder
            .complete_fields_from_template()
            .expect("the instance has an empty field product");
        assert_eq!(
            stores
                .aggregates
                .finalize_instance(instance_builder, &stores.types, &stores.constants)
                .unwrap(),
            instance
        );
    } else {
        let mut shell = stores
            .aggregates
            .get(instance)
            .expect("constructing shell")
            .as_ref()
            .clone();
        shell.code_node_base = true;
        *stores
            .aggregates
            .definitions
            .get_mut(instance.0 as usize)
            .expect("constructing shell slot") = Arc::new(shell);
        stores.aggregates.bump_revision();
        drop(instance_builder);
    }
    stores
        .aggregates
        .get_mut(template)
        .expect("template remains a source definition")
        .code_node_base = false;
    assert!(
        stores.aggregates.verify().is_ok(),
        "test store keeps a valid aggregate-instance index"
    );

    (
        crate::SemanticStoresBuilder::from_stores_for_test(stores),
        template,
        instance,
    )
}

fn parameterized_aggregate_template(
    member_type_is_missing: bool,
    member_value: i64,
) -> (
    AggregateStore,
    TypeInterner,
    ConstantInterner,
    AggregateId,
    Vec<AggregateArgument>,
) {
    let mut store = AggregateStore::new();
    let template = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Finalization_Box".into(),
        source_fingerprint: 993,
    });
    store
        .set_source(template, AggregateSourceId::new(993, TextRange::new(0, 5)))
        .unwrap();
    {
        let definition = store.get_mut(template).expect("template");
        definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
        definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
            crate::MemberProductBuilder::new().finish(),
        );
    }
    let identity = generic_parameter_identity([93; 32], &[], 0, "T");
    store
        .get_mut(template)
        .expect("template")
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });

    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let generic_type = types.intern(Type::Parameter {
        name: "T".into(),
        identity,
    });
    let mut constants = ConstantInterner::new();
    let initializer = constants.intern(ConstantValue::Integer(member_value.into()));
    crate::append_test_field(
        store.get_mut(template).expect("template"),
        (
            "value".into(),
            crate::FieldSpec {
                ty: (!member_type_is_missing).then_some(generic_type).map_or(
                    crate::FieldTypeSpec::InferFromDefault(
                        crate::AggregateMemberInitializerOccurrence::TokenRange(
                            jai_base::TextRange::new(0, 0),
                        ),
                    ),
                    crate::FieldTypeSpec::Known,
                ),
                initialization: crate::FieldInitializationSpec::DeclaredDefault(initializer),
                union_tag: None.into(),
                layout: crate::AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: crate::AggregateMemberExposure::Direct,
            },
            Vec::new(),
        ),
    );

    store.get_mut(template).unwrap().source_complete = true;
    (store, types, constants, template, vec![
        AggregateArgument::Type(s32),
    ])
}

fn begin_parameterized_instance(
    store: &mut AggregateStore,
    types: &mut TypeInterner,
    constants: &mut ConstantInterner,
    template: AggregateId,
    arguments: &[AggregateArgument],
) -> Box<AggregateInstanceBuilder> {
    let substitution = store
        .substitution_from_arguments(template, arguments, types)
        .expect("typed aggregate substitution");
    let request = store
        .begin_instance_with_substitution(template, arguments, &substitution, types, constants)
        .expect("begin aggregate instance");
    let AggregateInstanceRequest::Build(builder) = request else {
        panic!("fresh aggregate key owns a builder");
    };
    builder
}

fn owner_parameterized_builder(
    owner: &crate::SemanticStoreOwner,
    member_value: i64,
    qualified_name: &str,
    source_fingerprint: u64,
) -> (AggregateId, Box<AggregateInstanceBuilder>) {
    let mut stores = owner.write();
    let crate::SemanticSourceStores {
        types,
        constants,
        aggregates,
    } = stores.fixture_stores_mut();
    let template = aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: qualified_name.into(),
        source_fingerprint,
    });
    aggregates
        .set_source(
            template,
            AggregateSourceId::new(source_fingerprint, TextRange::new(0, 5)),
        )
        .unwrap();
    {
        let definition = aggregates.get_mut(template).expect("template");
        definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
        definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
            crate::MemberProductBuilder::new().finish(),
        );
    }
    let mut parameter_owner = [0; 32];
    parameter_owner[..8].copy_from_slice(&source_fingerprint.to_le_bytes());
    let identity = generic_parameter_identity(parameter_owner, &[], 0, "T");
    aggregates
        .get_mut(template)
        .expect("template")
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let generic_type = types.intern(Type::Parameter {
        name: "T".into(),
        identity,
    });
    let initializer = constants.intern(ConstantValue::Integer(member_value.into()));
    crate::append_test_field(
        aggregates.get_mut(template).expect("template"),
        (
            "value".into(),
            crate::FieldSpec {
                ty: crate::FieldTypeSpec::Known(generic_type),
                initialization: crate::FieldInitializationSpec::DeclaredDefault(initializer),
                union_tag: None.into(),
                layout: crate::AggregateMemberLayout {
                    alignment: None,
                    placement: crate::AggregateMemberPlacement::Absent,
                },
                exposure: crate::AggregateMemberExposure::Direct,
            },
            Vec::new(),
        ),
    );
    aggregates.get_mut(template).unwrap().source_complete = true;
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = aggregates
        .substitution_from_arguments(template, &arguments, types)
        .expect("typed aggregate substitution");
    let request = aggregates
        .begin_instance_with_substitution(template, &arguments, &substitution, types, constants)
        .expect("begin aggregate instance");
    let AggregateInstanceRequest::Build(mut builder) = request else {
        panic!("fresh aggregate key owns a builder");
    };
    builder.set_checked_test_field("value", s32);
    let id = builder.id();
    (id, builder)
}

#[test]
fn source_initialization_fields_skip_only_struct_overlays_and_keep_identity() {
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Initialization_Order".into(),
        source_fingerprint: 811,
    });
    let source = AggregateSourceId::new(811, TextRange::new(0, 20));
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let default = constants.intern(ConstantValue::Integer(BigInt::from(17)));
    let mut fields = crate::MemberProductBuilder::new();
    let mut push = |ordinal, name: &str, layout, exposure, initialization| {
        let identity = crate::AggregateMemberId {
            source,
            range: TextRange::new(ordinal, ordinal + 1),
            ordinal: 1000 + ordinal as u32,
        };
        fields
            .push(crate::AggregateMemberRecord::compiler_owned(
                identity,
                name.to_owned(),
                crate::FieldSpec {
                    ty: crate::FieldTypeSpec::Known(s32),
                    initialization,
                    union_tag: None.into(),
                    layout,
                    exposure,
                },
            ))
            .expect("unique test field");
        identity
    };
    let overlay = push(
        0,
        "overlay_alias",
        crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(0),
                overlay: true,
            },
        },
        crate::AggregateMemberExposure::Direct,
        crate::FieldInitializationSpec::ImplicitDefault,
    );
    let placed = push(
        1,
        "placed",
        crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(0),
                overlay: false,
            },
        },
        crate::AggregateMemberExposure::Direct,
        crate::FieldInitializationSpec::ImplicitDefault,
    );
    let using = push(
        2,
        "embedded",
        crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        },
        crate::AggregateMemberExposure::Using {
            exclusions: BTreeSet::new(),
        },
        crate::FieldInitializationSpec::ExplicitNoInit,
    );
    let with_default = push(
        3,
        "defaulted",
        crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Absent,
        },
        crate::AggregateMemberExposure::Direct,
        crate::FieldInitializationSpec::DeclaredDefault(default),
    );
    drop(push);
    aggregates
        .get_mut(aggregate)
        .expect("aggregate")
        .set_template_fields(fields.finish());

    let definition = aggregates.get(aggregate).expect("aggregate");
    let positional = definition
        .source_initialization_fields()
        .expect("completed initialization fields");
    assert_eq!(
        positional
            .iter()
            .map(|field| (field.physical_ordinal, field.member.identity()))
            .collect::<Vec<_>>(),
        vec![(1, placed), (2, using), (3, with_default)]
    );
    assert_eq!(
        positional
            .iter()
            .map(|field| field.member.name())
            .collect::<Vec<_>>(),
        vec!["placed", "embedded", "defaulted"]
    );
    assert!(positional[1].member.is_explicit_no_init());
    assert_eq!(positional[2].member.default_value(), Some(default));
    let named_overlay = definition
        .field_member_named("overlay_alias")
        .expect("complete physical metadata")
        .expect("named overlay remains in the physical product");
    assert_eq!(named_overlay.identity(), overlay);
    assert!(named_overlay.layout().placement.is_overlay());
    assert_ne!(
        positional[0].physical_ordinal as u32,
        positional[0].member.identity().ordinal
    );
}

#[test]
fn source_initialization_fields_preserve_pending_member_product() {
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Pending_Initialization_Order".into(),
        source_fingerprint: 812,
    });
    assert!(matches!(
        aggregates
            .get(aggregate)
            .expect("aggregate")
            .source_initialization_fields(),
        Err(crate::MemberProductUnavailable::Pending)
    ));
}

#[test]
fn code_node_base_record_accepts_a_flagged_constructing_record() {
    let (builder, template, instance) = code_node_instance_records(false);
    let records = builder.records();

    let selected = records
        .code_node_base_record()
        .expect("surface lookup accepts a constructing flagged record");
    assert_eq!(selected.id, instance);
    assert!(matches!(
        selected.instance_state(),
        Some(AggregateInstanceState::Constructing(_))
    ));
    assert!(
        records.finalized_code_node_base_record().is_none(),
        "finalized lookup skips the constructing record"
    );
    assert!(
        !records.aggregate_record(template).unwrap().code_node_base,
        "the template is not the selected flagged record"
    );
}

#[test]
fn finalized_code_node_base_record_accepts_a_finalized_instance() {
    let (builder, template, instance) = code_node_instance_records(true);
    let records = builder.records();

    let selected = records
        .finalized_code_node_base_record()
        .expect("finalized instance is eligible");
    assert_eq!(selected.id, instance);
    assert!(matches!(
        selected.instance_state(),
        Some(AggregateInstanceState::Finalized(_))
    ));
    assert!(
        !records.aggregate_record(template).unwrap().code_node_base,
        "the template is not the selected flagged record"
    );
}

#[test]
fn frozen_instance_context_survives_retirement_of_its_original_index() {
    let (builder, template, instance) = code_node_instance_records(true);
    let (selected, original_template, s32) = {
        let records = builder.records();
        (
            records.aggregate_record(instance).unwrap(),
            records.aggregate_record(template).unwrap(),
            records
                .find_type(&Type::Primitive(PrimitiveType::S32))
                .unwrap(),
        )
    };
    let context = Arc::clone(selected.instance.as_ref().unwrap().context_arc());
    drop(builder);

    let retired_index = AggregateStore::new();
    let frozen = AggregateStore::from_selected_records(
        BTreeMap::from([
            (instance, Arc::clone(&selected)),
            (template, original_template),
        ]),
        &retired_index,
    );
    let retained = frozen.instance_context(instance).unwrap();
    let substitution = retained.own_arguments();
    assert_eq!(substitution.len(), 1);
    assert!(matches!(
        &substitution.iter().next().unwrap().value,
        crate::SubstitutionValue::Type(ty) if *ty == s32
    ));
    assert!(Arc::ptr_eq(
        &context,
        frozen
            .get(instance)
            .unwrap()
            .instance
            .as_ref()
            .unwrap()
            .context_arc(),
    ));
    assert!(Arc::ptr_eq(
        &context,
        &frozen.instances.values().next().unwrap()[0].context,
    ));
    assert_eq!(selected.instance_context(), Some(retained));
    assert!(matches!(
        frozen.state(instance),
        Some(AggregateInstanceState::Finalized(_)),
    ));
}

#[test]
fn generic_parameter_path_steps_keep_structural_kinds_distinct() {
    let owner = [7; 32];
    let identity = |path: &[GenericPathStep]| generic_parameter_identity(owner, path, 0, "T");

    let indexed = identity(&[GenericPathStep::Index(u32::MAX - 1)]);
    let constraint = identity(&[GenericPathStep::Constraint]);
    let returned = identity(&[GenericPathStep::Return(1)]);
    let aggregate_parameter = identity(&[GenericPathStep::AggregateParameter(1)]);

    assert_ne!(indexed, constraint);
    assert_ne!(constraint, returned);
    assert_ne!(returned, aggregate_parameter);
    assert_ne!(indexed, aggregate_parameter);
    assert_eq!(
        indexed,
        identity(&[GenericPathStep::Index(u32::MAX - 1)]),
        "the typed path encoding remains deterministic"
    );
}

#[test]
fn implicit_aggregate_binder_identity_keeps_its_signature_route_and_formal() {
    let owner = [0x39; 32];
    let occurrence = |parameter_index| ImplicitAggregateParameterOccurrence { parameter_index };
    let root = implicit_aggregate_generic_parameter_identity(owner, &[], occurrence(0));
    let first_nested = implicit_aggregate_generic_parameter_identity(
        owner,
        &[GenericPathStep::Index(1)],
        occurrence(0),
    );
    let second_nested = implicit_aggregate_generic_parameter_identity(
        owner,
        &[GenericPathStep::Index(2)],
        occurrence(0),
    );
    let grouped_formal = implicit_aggregate_generic_parameter_identity(owner, &[], occurrence(1));

    assert_ne!(root, first_nested);
    assert_ne!(first_nested, second_nested);
    assert_ne!(root, grouped_formal);
    assert_eq!(
        first_nested,
        implicit_aggregate_generic_parameter_identity(
            owner,
            &[GenericPathStep::Index(1)],
            occurrence(0),
        ),
        "route and flattened formal slot define a deterministic binder"
    );
    assert_eq!(
        generic_parameter_identity(owner, &[], 0, "T"),
        generic_parameter_identity(owner, &[], 0, "renamed"),
        "source spelling is not part of binder identity"
    );
}

#[test]
fn definitions_are_deduplicated_and_verified() {
    let key = AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Vec2".into(),
        source_fingerprint: 7,
    };
    let mut store = AggregateStore::new();
    let first = store.declare(key.clone());
    assert_eq!(first, store.declare(key));
    crate::append_test_field(
        store.get_mut(first).unwrap(),
        ("x".into(), crate::default_field(TypeId(1)), Vec::new()),
    );
    assert_eq!(store.len(), 1);
    assert!(store.verify().is_ok());
}

#[test]
fn revision_tracks_mutation_and_preserves_rollback_identity() {
    let mut store = AggregateStore::new();
    let empty = store.revision();
    let base = store.allocate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "RevisionBase".into(),
        source_fingerprint: 1,
    });
    assert_ne!(store.revision(), empty);
    let before_access = store.revision();
    crate::append_test_field(
        store.get_mut(base).unwrap(),
        ("value".into(), crate::default_field(TypeId(1)), Vec::new()),
    );
    assert!(store.revision() > before_access);
    let saved = store.get(base).cloned().unwrap();
    let transient = store.allocate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "RevisionTransient".into(),
        source_fingerprint: 2,
    });
    let before_truncate = store.revision();
    store.truncate(transient.0 as usize);
    assert!(store.revision() > before_truncate);
    let before_restore = store.revision();
    store.restore(base, saved);
    assert!(
        store.revision() > before_restore,
        "rollback must advance rather than rewind the revision"
    );
    assert_eq!(
        store.clone().revision(),
        store.revision(),
        "immutable copies must preserve the revision"
    );
    let before_noop_truncate = store.revision();
    store.truncate(store.len() + 1);
    assert_eq!(
        store.revision(),
        before_noop_truncate,
        "a rejected/no-op truncate must not advance the revision"
    );
}

#[test]
fn mutation_after_restoring_a_whole_store_never_repeats_a_revision() {
    let key = |name: &str| AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: 1,
    };
    let mut store = AggregateStore::new();
    let saved = store.clone();
    store.allocate(key("Abandoned"));
    let abandoned = store.revision();
    store = saved;
    store.allocate(key("Replacement"));
    assert_ne!(
        store.revision(),
        abandoned,
        "a restored store must not reuse the revision of content it discarded"
    );
}

#[test]
fn source_index_ignores_diagnostic_range() {
    let owner = UnitFingerprint([7; 32]);
    let identity = crate::test_support::source_nominal_identity([9; 32]);
    let first = AggregateSourceId::with_identity(
        AggregateSourceId::owner_fingerprint(owner),
        TextRange::new(2, 8),
        identity,
    );
    let shifted = AggregateSourceId {
        range: TextRange::new(20, 26),
        ..first
    };
    assert_ne!(first.range, shifted.range);
    assert_eq!(first.identity, shifted.identity);
    let mut store = AggregateStore::new();
    let id = store.allocate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "anonymous".into(),
        source_fingerprint: first.fingerprint,
    });
    store.set_source(id, first).unwrap();
    assert_eq!(store.find_source(shifted), Some(id));
    assert!(store.verify().is_ok());
}

#[test]
fn reinstalling_identical_source_preserves_the_definition_allocation() {
    let mut store = AggregateStore::new();
    let id = store.allocate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Stable_Source".into(),
        source_fingerprint: 992,
    });
    let source = AggregateSourceId::new(992, TextRange::new(0, 12));
    assert!(store.set_source(id, source).is_ok());
    let retained = store.get(id).unwrap().clone();
    let revision = store.revision();

    assert!(store.set_source(id, source).is_ok());

    assert!(Arc::ptr_eq(store.get(id).unwrap(), &retained));
    assert_eq!(store.revision(), revision);
    assert!(store.verify().is_ok());
}

#[test]
fn specialized_aggregate_identity_uses_framed_type_fingerprints() {
    let key = AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Box".into(),
        source_fingerprint: 0,
    };
    let mut store = AggregateStore::new();
    let base = store.declare(key);
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });

    let mut types = TypeInterner::new();
    let first = types.intern(Type::Procedure {
        parameters: vec![
            crate::ProcedureParameter {
                name: Some("ab".into()),
                ty: TypeId(1),
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            },
            crate::ProcedureParameter {
                name: None,
                ty: TypeId(1),
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            },
        ],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let second = types.intern(Type::Procedure {
        parameters: vec![
            crate::ProcedureParameter {
                name: Some("a".into()),
                ty: TypeId(1),
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            },
            crate::ProcedureParameter {
                name: Some("b".into()),
                ty: TypeId(1),
                default_source: None,
                using: false,
                policy: crate::ProcedureParameterPolicy::Runtime,
            },
        ],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut constants = ConstantInterner::new();
    let first_id = store
        .instantiate(
            base,
            &[AggregateArgument::Type(first)],
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    let second_id = store
        .instantiate(
            base,
            &[AggregateArgument::Type(second)],
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    assert_ne!(first_id, second_id);
}

#[test]
fn parameterless_aggregate_keeps_declared_identity() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Directory".into(),
        source_fingerprint: 0,
    });
    {
        let directory = store.get_mut(base).unwrap();
        directory.publish_test_fields(Vec::new());
        directory.source_complete = true;
    }
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let directory_type = types.intern(Type::Aggregate {
        definition: base,
        arguments: Vec::new(),
    });
    let watcher = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Watcher".into(),
        source_fingerprint: 0,
    });
    store
        .get_mut(watcher)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });
    let directories = types.intern(Type::ResizableArray {
        element: directory_type,
    });
    crate::append_test_field(
        store.get_mut(watcher).unwrap(),
        (
            "directories".into(),
            crate::default_field(directories),
            Vec::new(),
        ),
    );
    let s32 = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    let instance = store
        .instantiate(
            watcher,
            &[AggregateArgument::Type(s32)],
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();

    let member_type = store
        .get(instance)
        .unwrap()
        .field_member_at(0)
        .unwrap()
        .unwrap()
        .ty();
    assert_eq!(member_type, Some(directories));
    assert_eq!(
        store.instantiate(base, &[], &mut types, &mut constants, |_, _, _| {}),
        Some(base)
    );
    assert!(
        store
            .find_named(super::super::AggregateKind::Struct, "Directory<>")
            .is_none(),
        "a parameterless aggregate must not acquire a synthetic <> definition"
    );
}

#[test]
fn specialized_aggregate_identity_distinguishes_same_named_struct_and_union_arguments() {
    let key = AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Box".into(),
        source_fingerprint: 0,
    };
    let mut store = AggregateStore::new();
    let base = store.declare(key);
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });

    store.get_mut(base).unwrap().source_complete = true;
    let mut types = TypeInterner::new();
    let structure_definition = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Thing".into(),
        source_fingerprint: 1,
    });
    let union_definition = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Union,
        qualified_name: "Thing".into(),
        source_fingerprint: 2,
    });
    store
        .get_mut(structure_definition)
        .unwrap()
        .publish_test_fields(Vec::new());
    store
        .get_mut(union_definition)
        .unwrap()
        .publish_test_fields(Vec::new());
    store.get_mut(structure_definition).unwrap().source_complete = true;
    store.get_mut(union_definition).unwrap().source_complete = true;
    let structure = types.intern(Type::Aggregate {
        definition: structure_definition,
        arguments: Vec::new(),
    });
    let union = types.intern(Type::Aggregate {
        definition: union_definition,
        arguments: Vec::new(),
    });
    let mut constants = ConstantInterner::new();
    let structure_id = store
        .instantiate(
            base,
            &[AggregateArgument::Type(structure)],
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    let union_id = store
        .instantiate(
            base,
            &[AggregateArgument::Type(union)],
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    assert_ne!(structure_id, union_id);
}

#[test]
fn generic_recursive_pointers_materialize_but_value_recursion_is_rejected() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    let mut constants = ConstantInterner::new();

    let mut store = AggregateStore::new();

    let node = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Node".into(),
        source_fingerprint: 0,
    });
    let node_t = generic_parameter_identity([0; 32], &[], 0, "T");
    store
        .get_mut(node)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(node_t),
            default: crate::GenericParameterDefault::Absent,
        });
    let node_type = types.intern(Type::Aggregate {
        definition: node,
        arguments: Vec::new(),
    });
    let node_unknown = types.intern(Type::Parameter {
        name: "T".into(),
        identity: node_t,
    });
    let recursive_argument = types.intern(Type::Aggregate {
        definition: node,
        arguments: vec![AggregateArgument::Type(node_unknown)],
    });
    let recursive_pointer = types.intern(Type::Pointer {
        pointee: recursive_argument,
        typed: true,
    });
    crate::append_test_field(
        store.get_mut(node).unwrap(),
        (
            "next".into(),
            crate::default_field(recursive_pointer),
            Vec::new(),
        ),
    );
    store.get_mut(node).unwrap().source_complete = true;

    let concrete = store
        .instantiate(
            node,
            &[AggregateArgument::Type(s32)],
            &mut types,
            &mut constants,
            |builder, types, _| {
                let this = types.intern(Type::Aggregate {
                    definition: builder.id(),
                    arguments: vec![AggregateArgument::Type(s32)],
                });
                let ptr = types.intern(Type::Pointer {
                    pointee: this,
                    typed: true,
                });
                builder.set_checked_test_field("next", ptr);
            },
        )
        .unwrap();
    let concrete_type = types.intern(Type::Aggregate {
        definition: concrete,
        arguments: vec![AggregateArgument::Type(s32)],
    });
    let mut layouts = super::super::LayoutStore::new();
    assert!(
        layouts
            .layout_of(
                &types,
                &store,
                concrete_type,
                &super::super::TargetSpec::linux_x86_64()
            )
            .is_ok()
    );
    assert_eq!(
        node_type,
        types.intern(Type::Aggregate {
            definition: node,
            arguments: Vec::new()
        })
    );

    let recursive_value = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Recursive_Value".into(),
        source_fingerprint: 44,
    });
    let recursive_value_type = types.intern(Type::Aggregate {
        definition: recursive_value,
        arguments: Vec::new(),
    });
    store
        .get_mut(recursive_value)
        .unwrap()
        .publish_test_fields(vec![(
            "self".into(),
            crate::default_field(recursive_value_type),
            Vec::new(),
        )]);
    assert!(matches!(
        layouts.layout_of(
            &types,
            &store,
            recursive_value_type,
            &super::super::TargetSpec::linux_x86_64()
        ),
        Err(error) if matches!(
            error.root_cause(),
            super::super::LayoutError::RecursiveType(recursive)
                if *recursive == recursive_value_type
        )
    ));
}

#[test]
fn aggregate_instances_publish_once_and_reuse_typed_identity() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Box".into(),
        source_fingerprint: 17,
    });
    store
        .set_source(base, AggregateSourceId::new(17, TextRange::new(2, 8)))
        .unwrap();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    let identity = generic_parameter_identity([17; 32], &[], 0, "T");
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });
    crate::append_test_field(
        store.get_mut(base).unwrap(),
        (
            "value".into(),
            crate::default_field(types.intern(Type::Parameter {
                name: "T".into(),
                identity,
            })),
            Vec::new(),
        ),
    );
    store.get_mut(base).unwrap().source_complete = true;
    let mut constants = ConstantInterner::new();
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = store
        .substitution_from_arguments(base, &arguments, &types)
        .unwrap();
    let before_request = store.revision();
    let request = store
        .begin_instance_with_substitution(
            base,
            &arguments,
            &substitution,
            &mut types,
            &mut constants,
        )
        .unwrap();
    assert!(
        store.revision() > before_request,
        "constructing an instance must advance the revision"
    );
    let AggregateInstanceRequest::Build(mut builder) = request else {
        panic!("first request must own the build")
    };
    builder.set_checked_test_field("value", s32);
    builder
        .complete_fields_from_template()
        .expect("the instance field product is complete");
    let instance = builder.id();
    let duplicate = builder.clone();
    assert!(matches!(
        store.state(instance),
        Some(AggregateInstanceState::Constructing(_))
    ));
    assert!(
        store.get_finalized(instance).is_none(),
        "constructing shell leaked to finalized readers"
    );
    assert!(
        store.get_mut(instance).is_err(),
        "constructing instance accepted mutation"
    );
    assert!(matches!(
        builder
            .definition()
            .field_member_at(0)
            .ok()
            .flatten()
            .and_then(|member| types.get(member.ty()?)),
        Some(Type::Primitive(super::super::PrimitiveType::S32))
    ));
    let before_finalize = store.revision();
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .unwrap(),
        instance
    );
    assert!(
        store.revision() > before_finalize,
        "finalizing an instance must advance the revision"
    );
    let duplicate = store
        .finalize_instance(duplicate, &types, &constants)
        .expect_err("an aggregate instance cannot be finalized more than once");
    assert_eq!(
        duplicate.reason,
        AggregateFinalizationInputReason::WrongState
    );
    assert!(matches!(
        store.state(instance),
        Some(AggregateInstanceState::Finalized(_))
    ));
    assert!(store.get_finalized(instance).is_some());
    let before_rejected_mutation = store.revision();
    assert!(
        store.get_mut(instance).is_err(),
        "finalized instance accepted mutation"
    );
    assert_eq!(
        store.revision(),
        before_rejected_mutation,
        "rejected mutable access must not advance the revision"
    );
    let reused = store
        .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {})
        .unwrap();
    assert_eq!(reused, instance);
    let counters = store.counters();
    assert_eq!(counters.shells, 1);
    assert_eq!(counters.finalizations, 1);
    assert_eq!(counters.reuses, 1);
    assert!(counters.rejected_mutations >= 2);
}

#[test]
fn aggregate_finalize_refusal_preserves_identical_builder_and_allows_repair() {
    let (mut store, types, mut constants, template, arguments) =
        parameterized_aggregate_template(true, 73);
    let mut types = types;
    let mut builder =
        begin_parameterized_instance(&mut store, &mut types, &mut constants, template, &arguments);
    let identity = builder.definition().template_fields().unwrap().members()[0].identity;
    assert_eq!(
        builder.complete_fields_from_template().unwrap_err(),
        crate::FieldMemberRecordError::UnresolvedType(identity)
    );
    let id = builder.id();
    let builder_address = &*builder as *const AggregateInstanceBuilder;
    let revision = store.revision();
    let counters = store.counters();
    let refusal = store
        .finalize_instance(builder, &types, &constants)
        .expect_err("a member without a type cannot be finalized");

    assert_eq!(
        refusal.reason,
        AggregateFinalizationInputReason::PendingMemberProduct
    );
    assert!(std::ptr::eq(refusal.input.as_ref(), builder_address));
    assert_eq!(store.revision(), revision);
    assert_eq!(store.counters(), counters);
    assert!(matches!(
        store.state(id),
        Some(AggregateInstanceState::Constructing(_))
    ));

    let mut builder = refusal.input;
    let AggregateArgument::Type(s32) = &arguments[0] else {
        panic!("template argument is a type");
    };
    builder.member_mut(identity).unwrap().ty = FieldTypeSpec::Known(*s32);
    builder
        .complete_fields_from_template()
        .expect("the repaired field product is complete");
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .unwrap(),
        id
    );

    let finalized = store.get_finalized(id).expect("repaired instance");
    let member = finalized.field_member_at(0).unwrap().unwrap();
    assert_eq!(member.ty(), Some(*s32));
    assert!(matches!(
        constants.get(member.default_value().unwrap()),
        Some(ConstantValue::Integer(value)) if value == &73.into()
    ));
    assert_eq!(store.counters().finalizations, 1);
    assert_eq!(store.counters().failed, 0);
}

#[test]
fn enum_instance_finalization_waits_for_builder_member_product() {
    let mut store = AggregateStore::new();
    let template = store.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Parameterized_Mode".into(),
        source_fingerprint: 994,
    });
    store
        .set_source(template, AggregateSourceId::new(994, TextRange::new(0, 18)))
        .unwrap();
    let identity = generic_parameter_identity([94; 32], &[], 0, "T");
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    {
        let definition = store.get_mut(template).expect("enum template");
        definition.parameters.push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });
        definition.underlying = Some(types.intern(Type::Primitive(PrimitiveType::U8)));
        definition.source_complete = true;
        definition.set_associated_declarations(crate::MemberProductBuilder::new().finish());
        definition.interface_requirements = crate::InterfaceMemberPublication::Complete(
            crate::MemberProductBuilder::new().finish(),
        );
        definition.enum_members = EnumMemberPublication::complete(EnumMemberBuilder::new());
    }
    let arguments = [AggregateArgument::Type(s32)];
    let mut builder =
        begin_parameterized_instance(&mut store, &mut types, &mut constants, template, &arguments);
    builder
        .replace_enum_members(EnumMemberPublication::Pending)
        .expect("the enum builder can hold a pending member product");
    let id = builder.id();
    let refusal = store
        .finalize_instance(builder, &types, &constants)
        .expect_err("pending enum members cannot be finalized");
    assert_eq!(
        refusal.reason,
        AggregateFinalizationInputReason::PendingEnumMembers
    );

    let source = AggregateSourceId::new(994, TextRange::new(10, 15));
    let value = constants.intern(ConstantValue::Integer(BigInt::from(6)));
    let mut members = EnumMemberBuilder::new();
    members
        .push(synthetic_compiler_owned_enum_member(
            source, 0, "READY", value,
        ))
        .expect("unique enum member");
    let mut builder = refusal.input;
    builder
        .replace_enum_members(EnumMemberPublication::complete(members))
        .expect("enum builder accepts its member product");
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .expect("completed enum instance"),
        id
    );
    assert_eq!(
        store
            .get_finalized(id)
            .expect("published instance")
            .enum_member_value("READY")
            .expect("complete enum product"),
        Some(value)
    );
}

#[test]
fn aggregate_finalize_rejects_changed_shell_without_revision_change() {
    let (mut store, types, mut constants, template, arguments) =
        parameterized_aggregate_template(false, 29);
    let mut types = types;
    let mut builder =
        begin_parameterized_instance(&mut store, &mut types, &mut constants, template, &arguments);
    builder
        .complete_fields_from_template()
        .expect("the instance field product is complete");
    let id = builder.id();
    let builder_address = &*builder as *const AggregateInstanceBuilder;
    let mut replaced_shell = store.get(id).expect("constructing shell").as_ref().clone();
    replaced_shell.notes.push("replacement".into());
    store.definitions[id.0 as usize] = Arc::new(replaced_shell);
    store.bump_revision();
    let revision = store.revision();
    let counters = store.counters();

    let refusal = store
        .finalize_instance(builder, &types, &constants)
        .expect_err("a replaced shell cannot accept an old builder");
    assert_eq!(
        refusal.reason,
        AggregateFinalizationInputReason::ChangedShell
    );
    assert!(std::ptr::eq(refusal.input.as_ref(), builder_address));
    assert_eq!(store.revision(), revision);
    assert_eq!(store.counters(), counters);
    assert!(matches!(
        store.state(id),
        Some(AggregateInstanceState::Constructing(_))
    ));
}

#[test]
fn aggregate_finalize_rejects_duplicate_without_revision_change() {
    let (mut store, types, mut constants, template, arguments) =
        parameterized_aggregate_template(false, 31);
    let mut types = types;
    let mut builder =
        begin_parameterized_instance(&mut store, &mut types, &mut constants, template, &arguments);
    builder
        .complete_fields_from_template()
        .expect("the instance field product is complete");
    let duplicate = builder.clone();
    let id = builder.id();
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .unwrap(),
        id
    );
    let revision = store.revision();
    let counters = store.counters();
    let duplicate_address = &*duplicate as *const AggregateInstanceBuilder;

    let refusal = store
        .finalize_instance(duplicate, &types, &constants)
        .expect_err("the duplicate builder names a retired shell");
    assert_eq!(refusal.reason, AggregateFinalizationInputReason::WrongState);
    assert!(std::ptr::eq(refusal.input.as_ref(), duplicate_address));
    assert_eq!(store.revision(), revision);
    assert_eq!(store.counters(), counters);
    assert!(matches!(
        store.state(id),
        Some(AggregateInstanceState::Finalized(_))
    ));
}

#[test]
fn owner_finalization_refusal_preserves_prepared_artifact_for_correct_owner_retry() {
    let owner = crate::SemanticStoreOwner::new();
    let (id, mut builder) = owner_parameterized_builder(&owner, 47, "Owner_Finalization_Box", 994);
    builder
        .complete_fields_from_template()
        .expect("the owner fixture has a complete field product");
    let owner_revision = owner.revision();
    let (aggregate_revision, counters) = {
        let stores = owner.read();
        (stores.aggregates.revision(), stores.aggregates.counters())
    };
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .expect("prepare owner finalization");
    assert_eq!(prepared.aggregate_id(), id);
    assert_eq!(owner.revision(), owner_revision);

    let other_owner = crate::SemanticStoreOwner::new();
    assert!(matches!(
        other_owner.admit_instance_finalization(&mut prepared),
        Err(crate::AggregateFinalizeRefusal::WrongOwner)
    ));
    {
        let stores = owner.read();
        assert_eq!(stores.aggregates.revision(), aggregate_revision);
        assert_eq!(stores.aggregates.counters(), counters);
        assert!(matches!(
            stores.aggregates.state(id),
            Some(AggregateInstanceState::Constructing(_))
        ));
    }
    let read = owner.read();
    assert!(matches!(
        owner.admit_instance_finalization(&mut prepared),
        Err(crate::AggregateFinalizeRefusal::OwnerBusy)
    ));
    drop(read);
    assert_eq!(owner.revision(), owner_revision);

    let receipt = owner
        .admit_instance_finalization(&mut prepared)
        .expect("the same prepared definition remains admissible")
        .apply()
        .release();
    assert_eq!(receipt.aggregate_id(), id);
    drop(receipt);
    drop(prepared);

    let stores = owner.read();
    let finalized = stores
        .aggregates
        .get_finalized(id)
        .expect("owner published the prepared aggregate");
    assert!(matches!(
        stores
            .types
            .get(finalized.field_member_at(0).unwrap().unwrap().ty().unwrap()),
        Some(Type::Primitive(PrimitiveType::S32))
    ));
    assert!(matches!(
        stores.constants.get(
            finalized
                .field_member_at(0)
                .unwrap()
                .unwrap()
                .default_value()
                .unwrap()
        ),
        Some(ConstantValue::Integer(value)) if value == &47.into()
    ));
    assert_eq!(stores.aggregates.counters().finalizations, 1);
}

#[test]
fn owner_selected_authentication_refusal_preserves_exact_input_at_prepare_and_admit() {
    let owner = crate::SemanticStoreOwner::new();
    let (id, mut builder) = owner_parameterized_builder(&owner, 71, "Selected_Box", 996);
    builder.complete_fields_from_template().unwrap();
    let template = builder.definition().template.unwrap();
    let records = owner.records();
    let original = records.aggregate_record(template).unwrap();
    let selected = records.input_receipt();
    drop(records);
    let address = &*builder as *const AggregateInstanceBuilder;

    // An equal copy cannot replace a selected whole-record receipt.
    owner
        .write()
        .aggregates_mut()
        .restore(template, Arc::new((*original).clone()));
    let mut refused = match owner.prepare_instance_finalization(builder, &selected) {
        Err(refused) => refused,
        Ok(_) => panic!("an equal-looking replacement must fail exact selected admission"),
    };
    assert!(std::ptr::eq(refused.input.as_ref(), address));
    let proof = refused.take_selected_authentication().unwrap();
    assert_eq!(proof.owner_id(), owner.owner_id());
    assert_eq!(
        proof.error(),
        &crate::SemanticInputError::ChangedAggregate(template)
    );
    assert!(proof.selected_inputs().same_inputs(&selected));

    let mut refused = match owner.prepare_instance_finalization(refused.input, &selected) {
        Err(refused) => refused,
        Ok(_) => panic!("unchanged replacement remains refused"),
    };
    assert!(refused.take_selected_authentication().is_some());
    owner
        .write()
        .aggregates_mut()
        .restore(template, Arc::clone(&original));
    let mut prepared = owner
        .prepare_instance_finalization(refused.input, &selected)
        .unwrap();
    owner
        .write()
        .aggregates_mut()
        .restore(template, Arc::new((*original).clone()));
    for _ in 0..2 {
        let proof = match owner.admit_instance_finalization(&mut prepared) {
            Err(crate::AggregateFinalizeRefusal::SelectedInput(proof)) => proof,
            _ => panic!("admission retains selected-authentication provenance"),
        };
        assert_eq!(proof.owner_id(), owner.owner_id());
        assert_eq!(
            proof.error(),
            &crate::SemanticInputError::ChangedAggregate(template)
        );
        assert!(proof.selected_inputs().same_inputs(&selected));
        assert_eq!(prepared.aggregate_id(), id);
    }
    let builder = prepared.into_builder();
    assert!(std::ptr::eq(builder.as_ref(), address));
    owner.write().aggregates_mut().restore(template, original);
    let mut prepared = owner
        .prepare_instance_finalization(builder, &selected)
        .unwrap();
    let receipt = owner
        .admit_instance_finalization(&mut prepared)
        .unwrap()
        .apply()
        .release();
    assert_eq!(receipt.aggregate_id(), id);
    assert_eq!(owner.read().aggregates.counters().finalizations, 1);
}

#[test]
fn owner_wrong_selected_owner_and_invalid_graph_are_terminal_refusals() {
    let owner = crate::SemanticStoreOwner::new();
    let (_, builder) = owner_parameterized_builder(&owner, 73, "Terminal_Box", 997);
    let foreign = crate::SemanticStoreOwner::new();
    let mut refused =
        match owner.prepare_instance_finalization(builder, &foreign.records().input_receipt()) {
            Err(refused) => refused,
            Ok(_) => panic!("another selected owner is not a retry capability"),
        };
    assert_eq!(
        refused.reason,
        AggregateFinalizationInputReason::WrongInputOwner
    );
    assert!(refused.take_selected_authentication().is_none());
    let mut builder = refused.input;
    let identity = builder.definition().template_fields().unwrap().members()[0].identity;
    let missing = owner.write().intern_type(Type::Aggregate {
        definition: AggregateId(u32::MAX),
        arguments: Vec::new(),
    });
    builder.member_mut(identity).unwrap().ty = FieldTypeSpec::Known(missing);
    builder.complete_fields_from_template().unwrap();
    let mut refused = match owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
    {
        Err(refused) => refused,
        Ok(_) => panic!("a missing graph aggregate cannot become a selected-input continuation"),
    };
    assert_eq!(
        refused.reason,
        AggregateFinalizationInputReason::MissingReferencedAggregate
    );
    assert!(refused.take_selected_authentication().is_none());
}

#[test]
fn owner_preparation_refusal_preserves_identical_builder_for_retry() {
    let owner = crate::SemanticStoreOwner::new();
    let (id, mut builder) = owner_parameterized_builder(&owner, 49, "Owner_Finalization_Box", 994);
    builder
        .complete_fields_from_template()
        .expect("the owner fixture has a complete field product");
    let selected = owner.records().input_receipt();
    let builder_address = &*builder as *const AggregateInstanceBuilder;
    let read = owner.read();
    let owner_revision = read.revision();
    let aggregate_revision = read.aggregates.revision();
    let counters = read.aggregates.counters();
    let refusal = match owner.prepare_instance_finalization(builder, &selected) {
        Err(refusal) => refusal,
        Ok(_) => panic!("preparation cannot acquire a busy owner"),
    };
    assert_eq!(refusal.reason, AggregateFinalizationInputReason::OwnerBusy);
    assert!(std::ptr::eq(refusal.input.as_ref(), builder_address));
    drop(read);

    assert_eq!(owner.revision(), owner_revision);
    let mut prepared = owner
        .prepare_instance_finalization(refusal.input, &selected)
        .expect("the same builder remains preparable");
    assert_eq!(prepared.aggregate_id(), id);
    let read = owner.read();
    assert!(matches!(
        owner.admit_instance_finalization(&mut prepared),
        Err(crate::AggregateFinalizeRefusal::OwnerBusy)
    ));
    drop(read);
    let builder = prepared.into_builder();
    assert!(std::ptr::eq(builder.as_ref(), builder_address));
    assert!(!builder.definition().source_complete);
    assert_eq!(builder.definition().instance_state(), None);
    let mut prepared = owner
        .prepare_instance_finalization(builder, &selected)
        .expect("recovering a refused preparation retains its original checked input");
    let receipt = owner
        .admit_instance_finalization(&mut prepared)
        .expect("admit retried preparation")
        .apply()
        .release();
    assert_eq!(receipt.aggregate_id(), id);
    drop(receipt);
    drop(prepared);

    let stores = owner.read();
    assert!(stores.aggregates.revision() > aggregate_revision);
    assert_eq!(
        stores.aggregates.counters().finalizations,
        counters.finalizations + 1
    );
}

#[test]
fn owner_finalization_accepts_unrelated_appends_without_repreparing() {
    let owner = crate::SemanticStoreOwner::new();
    let (id, mut builder) = owner_parameterized_builder(&owner, 53, "Owner_Finalization_Box", 994);
    builder
        .complete_fields_from_template()
        .expect("the owner fixture has a complete field product");
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .expect("prepare owner finalization");
    let counters = {
        let stores = owner.read();
        stores.aggregates.counters()
    };
    owner.intern_constant(ConstantValue::Integer(907.into()));
    owner.intern_type(Type::Primitive(PrimitiveType::U8));
    owner.declare_aggregate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Unrelated_Finalization_Type".into(),
        source_fingerprint: 1907,
    });
    assert_eq!(prepared.aggregate_id(), id);
    let applied = owner
        .admit_instance_finalization(&mut prepared)
        .expect("unrelated records do not invalidate this prepared input")
        .apply();
    let receipt = applied.release();
    assert_eq!(receipt.aggregate_id(), id);
    drop(receipt);
    drop(prepared);
    let stores = owner.read();
    let finalized = stores
        .aggregates
        .get_finalized(id)
        .expect("prepared aggregate");
    assert_eq!(
        stores.aggregates.counters().finalizations,
        counters.finalizations + 1
    );
    assert!(matches!(
        stores.constants.get(
            finalized
                .field_member_at(0)
                .unwrap()
                .unwrap()
                .default_value()
                .unwrap()
        ),
        Some(ConstantValue::Integer(value)) if value == &53.into()
    ));
}

#[test]
fn owner_finalization_accepts_a_prepared_builder_after_another_instance_completes() {
    let owner = crate::SemanticStoreOwner::new();
    let (first_id, mut first_builder) =
        owner_parameterized_builder(&owner, 53, "First_Finalization_Box", 994);
    first_builder
        .complete_fields_from_template()
        .expect("the first instance field product is complete");
    let mut first_prepared = owner
        .prepare_instance_finalization(first_builder, &owner.records().input_receipt())
        .expect("prepare first instance");
    let finalizations_before = owner.read().aggregates.counters().finalizations;

    let (second_id, mut second_builder) =
        owner_parameterized_builder(&owner, 67, "Second_Finalization_Box", 995);
    second_builder
        .complete_fields_from_template()
        .expect("the second instance field product is complete");
    let mut second_prepared = owner
        .prepare_instance_finalization(second_builder, &owner.records().input_receipt())
        .expect("prepare second instance");
    let second_receipt = owner
        .admit_instance_finalization(&mut second_prepared)
        .expect("an independent instance can publish after the first was prepared")
        .apply()
        .release();
    assert_eq!(second_receipt.aggregate_id(), second_id);
    drop(second_receipt);
    assert_eq!(
        owner.read().aggregates.counters().finalizations,
        finalizations_before + 1
    );

    let first_receipt = owner
        .admit_instance_finalization(&mut first_prepared)
        .expect("unrelated instance completion does not invalidate prepared inputs")
        .apply()
        .release();
    assert_eq!(first_receipt.aggregate_id(), first_id);
    drop(first_receipt);
    drop(first_prepared);
    drop(second_prepared);

    let stores = owner.read();
    assert_eq!(
        stores.aggregates.counters().finalizations,
        finalizations_before + 2,
        "each checked instance is published exactly once"
    );
    for (id, expected) in [(first_id, 53), (second_id, 67)] {
        let finalized = stores
            .aggregates
            .get_finalized(id)
            .expect("both completed definitions are published");
        assert!(matches!(
            stores.constants.get(
                finalized
                    .field_member_at(0)
                    .unwrap()
                    .unwrap()
                    .default_value()
                    .unwrap()
            ),
            Some(ConstantValue::Integer(value)) if value == &expected.into()
        ));
    }
}

#[test]
fn owner_finalization_retains_checked_value_after_selected_input_refusal() {
    let owner = crate::SemanticStoreOwner::new();
    let (id, mut builder) = owner_parameterized_builder(&owner, 59, "Owner_Finalization_Box", 994);
    let initializer = builder.definition().template_fields().unwrap().members()[0]
        .payload
        .initialization;
    let FieldInitializationSpec::DeclaredDefault(initializer) = initializer else {
        panic!("field template has a declared default");
    };
    builder
        .complete_fields_from_template()
        .expect("the owner fixture has a complete field product");
    let mut prepared = owner
        .prepare_instance_finalization(builder, &owner.records().input_receipt())
        .expect("prepare aggregate");
    {
        let mut stores = owner.write();
        stores.fixture_stores_mut().constants.truncate(0);
        assert_eq!(
            stores.intern_constant(ConstantValue::Integer(911.into())),
            initializer,
        );
    }
    let revision = owner.revision();
    assert!(matches!(
        owner.admit_instance_finalization(&mut prepared),
        Err(crate::AggregateFinalizeRefusal::InputChanged(
            AggregateFinalizationInputReason::SelectedConstantChanged,
        )),
    ));
    assert_eq!(owner.revision(), revision);
    {
        let stores = owner.read();
        assert!(matches!(
            stores.aggregates.state(id),
            Some(AggregateInstanceState::Constructing(_))
        ));
        assert_eq!(stores.aggregates.counters().finalizations, 0);
    }
    {
        let mut stores = owner.write();
        stores.fixture_stores_mut().constants.truncate(0);
        assert_eq!(
            stores.intern_constant(ConstantValue::Integer(59.into())),
            initializer,
        );
    }
    let receipt = owner
        .admit_instance_finalization(&mut prepared)
        .expect("the retained checked value is admissible after its exact input is restored")
        .apply()
        .release();
    assert_eq!(receipt.aggregate_id(), id);
    drop(receipt);
    let stores = owner.read();
    assert_eq!(stores.aggregates.counters().finalizations, 1);
}

#[test]
fn instantiate_uses_the_same_finalization_path() {
    let (mut store, mut types, mut constants, template, arguments) =
        parameterized_aggregate_template(false, 61);
    let id = store
        .instantiate(
            template,
            &arguments,
            &mut types,
            &mut constants,
            |b, _, _| b.set_checked_test_field("value", arguments[0].denoted_type().unwrap()),
        )
        .expect("context-free instance is finalized");
    let finalized = store.get_finalized(id).expect("finalized instance");
    assert!(matches!(
        types.get(finalized.field_member_at(0).unwrap().unwrap().ty().unwrap()),
        Some(Type::Primitive(PrimitiveType::S32))
    ));
    assert!(matches!(
        constants.get(
            finalized
                .field_member_at(0)
                .unwrap()
                .unwrap()
                .default_value()
                .unwrap()
        ),
        Some(ConstantValue::Integer(value)) if value == &61.into()
    ));
    assert_eq!(store.counters().finalizations, 1);

    let (
        mut invalid_store,
        mut invalid_types,
        mut invalid_constants,
        invalid_template,
        invalid_args,
    ) = parameterized_aggregate_template(false, 67);
    invalid_constants.truncate(0);
    assert_eq!(
        invalid_store.instantiate(
            invalid_template,
            &invalid_args,
            &mut invalid_types,
            &mut invalid_constants,
            |_, _, _| {},
        ),
        None
    );
    let failed_id = AggregateId((invalid_store.len() - 1) as u32);
    assert!(matches!(
        invalid_store.state(failed_id),
        Some(AggregateInstanceState::Failed(_))
    ));
    assert_eq!(invalid_store.counters().finalizations, 0);
    assert_eq!(invalid_store.counters().failed, 1);
}

#[test]
fn source_body_revision_rekeys_specializations_without_changing_nominal_slots() {
    let mut store = AggregateStore::new();
    let base = store.allocate(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Revisioned".into(),
        source_fingerprint: 42,
    });
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    let source = AggregateSourceId::new(42, TextRange::new(3, 12));
    assert!(store.set_source(base, source).is_ok());
    let original_body = b"struct { value: T; }";
    let changed_body = b"struct { value: T; extra: u8; }";

    let mut types = TypeInterner::new();
    let type_type = types.intern(Type::Primitive(PrimitiveType::Type));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let parameter_identity = generic_parameter_identity([42; 32], &[], 0, "T");
    {
        let definition = store.get_mut(base).unwrap();
        definition.source_body_fingerprint = AggregateDef::fingerprint_body_source(original_body);
        definition.parameters.push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: Some(type_type),
            restriction: None,
            compile_time: true,
            identity: Some(parameter_identity),
            default: crate::GenericParameterDefault::Absent,
        });
    }
    let parameter_slot = store.parameter_substitution_key(base, 0).unwrap();
    assert_eq!(
        parameter_slot,
        crate::SubstitutionKey::Generic(parameter_identity),
        "the source declaration owns the parameter key"
    );
    store.get_mut(base).unwrap().source_complete = true;

    let mut constants = ConstantInterner::new();
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = store
        .substitution_from_arguments(base, &arguments, &types)
        .unwrap();
    assert_eq!(
        substitution.get(&parameter_slot),
        Some(crate::SubstitutionValue::Type(s32))
    );
    let first = store
        .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {})
        .unwrap();
    assert_eq!(
        store
            .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {},)
            .unwrap(),
        first,
        "the same body revision reuses its specialization"
    );

    let mut revised = store.get(base).unwrap().as_ref().clone();
    revised.source_body_fingerprint = AggregateDef::fingerprint_body_source(changed_body);
    store.restore(base, std::sync::Arc::new(revised));
    assert_eq!(store.get(base).unwrap().source, Some(source));
    assert_eq!(
        store.parameter_substitution_key(base, 0),
        Some(parameter_slot),
        "body revisions do not change the nominal parameter owner"
    );
    let second = store
        .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {})
        .unwrap();
    assert_ne!(
        first, second,
        "a changed source body must not reuse its previous specialization"
    );
}

#[test]
fn aggregate_instance_rejects_unresolved_member_types() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Storage".into(),
        source_fingerprint: 18,
    });
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    let identity = generic_parameter_identity([18; 32], &[], 0, "T");
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(identity),
            default: crate::GenericParameterDefault::Absent,
        });
    let unresolved_allocator = types.intern(Type::Unknown {
        name: "Allocator".into(),
    });
    crate::append_test_field(
        store.get_mut(base).unwrap(),
        (
            "allocator".into(),
            crate::default_field(unresolved_allocator),
            Vec::new(),
        ),
    );
    assert!(
        !store.template_members_resolved(base, &types),
        "an unresolved named member type cannot enter context-free instantiation"
    );

    let mut constants = ConstantInterner::new();
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = store
        .substitution_from_arguments(base, &arguments, &types)
        .expect("the generic argument itself is resolved");
    assert!(
        store
            .instantiate(base, &arguments, &mut types, &mut constants, |_, _, _| {},)
            .is_none(),
        "context-free instantiation cannot preserve an unresolved source field"
    );
    let AggregateInstanceRequest::Build(mut builder) = store
        .begin_instance_with_substitution(
            base,
            &arguments,
            &substitution,
            &mut types,
            &mut constants,
        )
        .expect("the semantic owner may still prepare the instance")
    else {
        panic!("first request owns the instance build")
    };
    builder
        .complete_fields_from_template()
        .expect("the fixture preserves its unresolved type in the concrete product");
    let instance = builder.id();
    let refusal = store
        .finalize_instance(builder, &types, &constants)
        .expect_err("an instance with unresolved member storage cannot be published");
    assert_eq!(
        refusal.reason,
        AggregateFinalizationInputReason::ErrorMemberType
    );
    assert_eq!(refusal.input.id(), instance);
    assert!(store.get_finalized(instance).is_none());
}

#[test]
fn aggregate_instance_accepts_a_maximally_nested_type_argument() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = AggregateStore::new();
        let base = store.declare(AggregateKey {
            kind: super::super::AggregateKind::Struct,
            qualified_name: "Nested".into(),
            source_fingerprint: 41,
        });
        store
            .set_source(base, AggregateSourceId::new(41, TextRange::new(1, 10)))
            .unwrap();
        let identity = generic_parameter_identity([41; 32], &[], 0, "T");
        store
            .get_mut(base)
            .unwrap()
            .parameters
            .push(GenericParameter {
                name: "T".into(),
                origin: crate::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: false,
                identity: Some(identity),
                default: crate::GenericParameterDefault::Absent,
            });

        let mut types = TypeInterner::new();
        let mut member_type = types.intern(Type::Primitive(PrimitiveType::U8));
        for _ in 0..crate::MAX_TYPE_NESTING {
            member_type = types.intern(Type::Pointer {
                pointee: member_type,
                typed: true,
            });
        }
        crate::append_test_field(
            store.get_mut(base).unwrap(),
            (
                "value".into(),
                crate::default_field(types.intern(Type::Parameter {
                    name: "T".into(),
                    identity,
                })),
                Vec::new(),
            ),
        );

        store.get_mut(base).unwrap().source_complete = true;
        let instance = store
            .instantiate(
                base,
                &[AggregateArgument::Type(member_type)],
                &mut types,
                &mut ConstantInterner::new(),
                |builder, _, _| builder.set_checked_test_field("value", member_type),
            )
            .expect("maximally nested type argument should be ready");
        let definition = store.get_finalized(instance).expect("finalized instance");
        let mut resolved_type = definition
            .field_member_at(0)
            .unwrap()
            .unwrap()
            .ty()
            .expect("resolved member type");
        let mut depth = 0;
        while let Some(Type::Pointer { pointee, .. }) = types.get(resolved_type) {
            depth += 1;
            resolved_type = *pointee;
        }
        assert_eq!(depth, crate::MAX_TYPE_NESTING);
    });
}

#[test]
fn generic_aggregate_instance_preserves_using_edge_exclusions() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "GenericBase".into(),
        source_fingerprint: 43,
    });
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    store.get_mut(base).unwrap().source_complete = true;
    let box_id = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "GenericBox".into(),
        source_fingerprint: 43,
    });
    store
        .set_source(box_id, AggregateSourceId::new(43, TextRange::new(1, 10)))
        .unwrap();
    let mut types = TypeInterner::new();
    let base_type = types.intern(Type::Aggregate {
        definition: base,
        arguments: Vec::new(),
    });
    let identity = generic_parameter_identity([43; 32], &[], 0, "T");
    let definition = store.get_mut(box_id).unwrap();
    definition.parameters.push(GenericParameter {
        name: "T".into(),
        origin: crate::GenericParameterOrigin::Named,
        ty: None,
        restriction: None,
        compile_time: false,
        identity: Some(identity),
        default: crate::GenericParameterDefault::Absent,
    });
    crate::append_test_field(
        definition,
        (
            "base".into(),
            crate::default_field(types.intern(Type::Parameter {
                name: "T".into(),
                identity,
            })),
            Vec::new(),
        ),
    );
    let edge = store
        .get(box_id)
        .unwrap()
        .template_fields()
        .unwrap()
        .members()[0]
        .identity;
    store
        .get_mut(box_id)
        .unwrap()
        .update_test_field("base", |field| {
            field.exposure = AggregateMemberExposure::Using {
                exclusions: BTreeSet::from(["vtable".to_owned()]),
            };
        });

    let mut constants = ConstantInterner::new();
    store.get_mut(box_id).unwrap().source_complete = true;
    let instance = store
        .instantiate(
            box_id,
            &[AggregateArgument::Type(base_type)],
            &mut types,
            &mut constants,
            |builder, _, _| builder.set_checked_test_field("base", base_type),
        )
        .expect("GenericBox(GenericBase)");
    let instance = store.get_finalized(instance).expect("finalized instance");
    let instance_member = instance.field_member_by_identity(edge).unwrap().unwrap();
    assert_eq!(
        instance_member.exposure(),
        &AggregateMemberExposure::Using {
            exclusions: BTreeSet::from(["vtable".to_owned()])
        }
    );
    assert_eq!(instance_member.ty(), Some(base_type));
}

#[test]
fn failed_aggregate_instance_is_removed_from_key_and_can_retry() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Retry".into(),
        source_fingerprint: 18,
    });
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    store
        .set_source(base, AggregateSourceId::new(18, TextRange::new(0, 6)))
        .unwrap();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });
    let mut constants = ConstantInterner::new();
    let arguments = [AggregateArgument::Type(s32)];
    let substitution = store
        .substitution_from_arguments(base, &arguments, &types)
        .unwrap();
    let request = store
        .begin_instance_with_substitution(
            base,
            &arguments,
            &substitution,
            &mut types,
            &mut constants,
        )
        .unwrap();
    let AggregateInstanceRequest::Build(builder) = request else {
        panic!("first request must own the build")
    };
    let first = builder.id();
    types.intern(Type::Aggregate {
        definition: first,
        arguments: Vec::new(),
    });
    assert!(
        types.verify_with_aggregates(Some(&store)).is_err(),
        "a type naming an unfinished instance is dangling"
    );
    let before_abort = store.revision();
    assert!(store.abort_instance(first));
    types
        .verify_with_aggregates(Some(&store))
        .expect("a failed instance stays behind as a tombstone");
    assert!(
        store.revision() > before_abort,
        "aborting an instance must advance the revision"
    );
    assert!(matches!(
        store.state(first),
        Some(AggregateInstanceState::Failed(_))
    ));
    assert!(store.get_finalized(first).is_none());
    let retry = store
        .begin_instance_with_substitution(
            base,
            &arguments,
            &substitution,
            &mut types,
            &mut constants,
        )
        .unwrap();
    let AggregateInstanceRequest::Build(mut builder) = retry else {
        panic!("failed key was incorrectly reused")
    };
    builder
        .complete_fields_from_template()
        .expect("the empty instance field product is complete");
    let retry_id = builder.id();
    assert_ne!(retry_id, first);
    assert_eq!(
        store
            .instances
            .values()
            .flatten()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        vec![retry_id]
    );
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .unwrap(),
        retry_id
    );
    assert!(store.verify().is_ok());
}

#[test]
fn constructing_recursive_shell_is_hidden_from_layout_and_type_info() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Node".into(),
        source_fingerprint: 20,
    });
    store
        .set_source(base, AggregateSourceId::new(20, TextRange::new(0, 4)))
        .unwrap();
    let base_t = generic_parameter_identity([20; 32], &[], 0, "T");
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "T".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: false,
            identity: Some(base_t),
            default: crate::GenericParameterDefault::Absent,
        });
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(super::super::PrimitiveType::S32));
    let unknown_t = types.intern(Type::Parameter {
        name: "T".into(),
        identity: base_t,
    });
    let recursive = types.intern(Type::Aggregate {
        definition: base,
        arguments: vec![AggregateArgument::Type(unknown_t)],
    });
    let pointer = types.intern(Type::Pointer {
        pointee: recursive,
        typed: true,
    });
    crate::append_test_field(
        store.get_mut(base).unwrap(),
        ("next".into(), crate::default_field(pointer), Vec::new()),
    );
    let mut constants = ConstantInterner::new();
    let arguments = [AggregateArgument::Type(element)];
    let substitution = store
        .substitution_from_arguments(base, &arguments, &types)
        .unwrap();
    let request = store
        .begin_instance_with_substitution(
            base,
            &arguments,
            &substitution,
            &mut types,
            &mut constants,
        )
        .unwrap();
    let AggregateInstanceRequest::Build(mut builder) = request else {
        panic!("recursive instance request must own the build")
    };
    let shell = builder.id();
    let shell_type = types.intern(Type::Aggregate {
        definition: shell,
        arguments: arguments.to_vec(),
    });
    assert!(store.definition_for_type(&types, shell_type).is_none());
    assert!(
        super::super::LayoutStore::new()
            .layout_of(
                &types,
                &store,
                shell_type,
                &super::super::TargetSpec::linux_x86_64()
            )
            .is_err()
    );
    let mut type_info_stores =
        crate::SemanticStoresBuilder::from_stores_for_test(crate::SemanticSourceStores {
            types: types.clone(),
            constants: constants.clone(),
            aggregates: store.clone(),
        });
    let mut type_info_construction = type_info_stores.construction();
    assert!(
        super::super::TypeInfoStore::new()
            .type_info(
                &mut type_info_construction,
                shell_type,
                &super::super::TargetSpec::linux_x86_64()
            )
            .is_err()
    );
    builder
        .complete_fields_from_template()
        .expect("the recursive instance field product is complete");
    assert_eq!(
        store
            .finalize_instance(builder, &types, &constants)
            .unwrap(),
        shell
    );
    assert!(
        super::super::LayoutStore::new()
            .layout_of(
                &types,
                &store,
                shell_type,
                &super::super::TargetSpec::linux_x86_64()
            )
            .is_ok()
    );
}

#[test]
fn aggregate_instance_key_canonicalizes_equivalent_constant_spellings() {
    let mut store = AggregateStore::new();
    let base = store.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Counted".into(),
        source_fingerprint: 19,
    });
    store.get_mut(base).unwrap().publish_test_fields(Vec::new());
    store
        .set_source(base, AggregateSourceId::new(19, TextRange::new(0, 7)))
        .unwrap();
    store
        .get_mut(base)
        .unwrap()
        .parameters
        .push(GenericParameter {
            name: "N".into(),
            origin: crate::GenericParameterOrigin::Named,
            ty: None,
            restriction: None,
            compile_time: true,
            identity: None,
            default: crate::GenericParameterDefault::Absent,
        });
    let mut types = TypeInterner::new();
    let mut constants = ConstantInterner::new();
    let ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let domain = crate::ValueKeyDomain {
        universe: crate::SemanticUniverseId::fresh(),
        target: crate::TargetSpec::of(crate::Target::LinuxX64),
    };
    let mut argument = |value: i64, projection| {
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
            crate::SubstitutionRepresentation::Constant(constants.intern(projection)),
        ))
    };
    let first_arguments = [argument(3, ConstantValue::Integer(3.into()))];
    let second_arguments = [argument(3, ConstantValue::Character(3))];
    let arithmetic_arguments = [argument(1 + 2, ConstantValue::Integer((1 + 2).into()))];
    let distinct_arguments = [argument(4, ConstantValue::Integer(4.into()))];
    store.get_mut(base).unwrap().source_complete = true;
    let first = store
        .instantiate(
            base,
            &first_arguments,
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    let second = store
        .instantiate(
            base,
            &second_arguments,
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    let arithmetic = store
        .instantiate(
            base,
            &arithmetic_arguments,
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    let distinct = store
        .instantiate(
            base,
            &distinct_arguments,
            &mut types,
            &mut constants,
            |_, _, _| {},
        )
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(first, arithmetic);
    assert_ne!(first, distinct);
    assert_eq!(store.counters().shells, 2);
    assert_eq!(store.counters().reuses, 2);
}

#[test]
fn data_pointer_byte_addends_define_aggregate_substitution_identity() {
    use crate::{
        AllocationIdentity, AllocationReferenceKey, ByteAddend, GenericParameterId,
        NormalizedSubstitutionValue, NormalizedValueKey, ReferenceValueKey, StorageKeyReference,
        StorageKeyRun, StorageValueKey, Substitution, SubstitutionEntry, SubstitutionKey,
        SubstitutionRepresentation, SubstitutionValue, ValueKeyDomain,
    };

    let store = AggregateStore::new();
    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let mut constants = ConstantInterner::new();
    let from_elements = constants.intern(ConstantValue::DataPointer {
        target: "packed_member".into(),
        addend: ByteAddend::from_elements(&1.into(), 4),
    });
    let from_bytes = constants.intern(ConstantValue::DataPointer {
        target: "packed_member".into(),
        addend: ByteAddend::from_bytes(4.into()),
    });
    let other_byte = constants.intern(ConstantValue::DataPointer {
        target: "packed_member".into(),
        addend: ByteAddend::from_bytes(5.into()),
    });
    let key = SubstitutionKey::Generic(GenericParameterId([7; 32]));
    let allocation = AllocationIdentity::fresh().unwrap();
    let domain = ValueKeyDomain {
        universe: crate::SemanticUniverseId::fresh(),
        target: crate::TargetSpec::of(crate::Target::LinuxX64),
    };
    let substitution = |constant| {
        let Some(ConstantValue::DataPointer { target, addend }) = constants.get(constant) else {
            panic!("pointer constant");
        };
        assert_eq!(target, "packed_member");
        let storage = StorageValueKey::new(
            [StorageKeyRun::Reference {
                group: 0,
                source: 0,
                length: 8,
                initialized: true,
            }],
            &[StorageKeyReference {
                interpretation: ReferenceValueKey::Storage(AllocationReferenceKey {
                    view_origin: None,
                    allocation,
                    displacement: addend.checked_to_i64().unwrap().into(),
                }),
                width: 8,
            }],
        )
        .unwrap();
        Substitution::new(vec![SubstitutionEntry {
            key,
            value: SubstitutionValue::Value(NormalizedSubstitutionValue::from_normalized_input(
                std::sync::Arc::new(NormalizedValueKey {
                    domain,
                    ty: pointer,
                    storage,
                }),
                SubstitutionRepresentation::Constant(constant),
            )),
        }])
        .unwrap()
    };
    let from_elements_substitution = substitution(from_elements);
    let from_bytes_substitution = substitution(from_bytes);
    let other_byte_substitution = substitution(other_byte);

    assert_eq!(
        store
            .substitution_fingerprint(&from_elements_substitution, &types, &constants)
            .expect("element displacement fingerprint"),
        store
            .substitution_fingerprint(&from_bytes_substitution, &types, &constants)
            .expect("byte displacement fingerprint")
    );
    assert_ne!(
        store
            .substitution_fingerprint(&from_elements_substitution, &types, &constants)
            .expect("element displacement fingerprint"),
        store
            .substitution_fingerprint(&other_byte_substitution, &types, &constants)
            .expect("distinct byte displacement fingerprint")
    );
    assert_eq!(
        store.same_instance_substitution(
            &from_elements_substitution,
            &from_bytes_substitution,
            &types,
            &constants
        ),
        Some(true)
    );
    assert_eq!(
        store.same_instance_substitution(
            &from_elements_substitution,
            &other_byte_substitution,
            &types,
            &constants
        ),
        Some(false)
    );
    let unavailable = Substitution::new(vec![SubstitutionEntry {
        key,
        value: SubstitutionValue::Type(crate::TypeId(u32::MAX)),
    }])
    .unwrap();
    assert_eq!(
        store.same_instance_substitution(
            &from_elements_substitution,
            &unavailable,
            &types,
            &constants,
        ),
        None
    );
}

#[test]
fn bind_union_tag_member_classifies_constants_and_finalized_struct() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let mut constants = ConstantInterner::new();
    let tags = aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Enum,
        qualified_name: "Tags".into(),
        source_fingerprint: 1,
    });
    let integer = constants.intern(ConstantValue::Integer(BigInt::from(4)));
    let boolean = constants.intern(ConstantValue::Bool(true));
    let string = constants.intern(ConstantValue::String(b"x".to_vec()));
    let failed = constants.intern(ConstantValue::Error);
    let source = AggregateSourceId::new(1, TextRange::new(0, 1));
    let mut enum_members = EnumMemberBuilder::new();
    enum_members
        .push(synthetic_compiler_owned_enum_member(
            source, 0, "Int", integer,
        ))
        .unwrap();
    {
        let definition = aggregates.get_mut(tags).unwrap();
        definition.source_complete = true;
        definition.enum_members = EnumMemberPublication::complete(enum_members);
    }
    let tags_ty = types.intern(Type::Aggregate {
        definition: tags,
        arguments: Vec::new(),
    });
    let tag = UnionTag {
        name: "tag".into(),
        ty: tags_ty,
        default: None.into(),
        inferred: false,
    };
    assert!(
        matches!(bind_union_tag_member(&types, &aggregates, &constants, &tag, tags_ty, "Int", false), UnionTagMemberBinding::Valid(id) if id == integer)
    );
    assert_eq!(
        union_tag_member_value_binding(&constants, Some(boolean), false),
        UnionTagMemberBinding::Invalid
    );
    assert_eq!(
        union_tag_member_value_binding(&constants, Some(string), false),
        UnionTagMemberBinding::Invalid
    );
    assert_eq!(
        union_tag_member_value_binding(&constants, Some(failed), false),
        UnionTagMemberBinding::Invalid
    );
    assert_eq!(
        union_tag_member_value_binding(&constants, None, true),
        UnionTagMemberBinding::Pending
    );
    assert!(matches!(
        bind_union_tag_member(
            &types,
            &aggregates,
            &constants,
            &tag,
            tags_ty,
            "Missing",
            true
        ),
        UnionTagMemberBinding::Pending
    ));
    assert!(matches!(
        bind_union_tag_member(
            &types,
            &aggregates,
            &constants,
            &tag,
            tags_ty,
            "Missing",
            false
        ),
        UnionTagMemberBinding::Invalid
    ));

    let kind = aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Kind".into(),
        source_fingerprint: 2,
    });
    aggregates.get_mut(kind).unwrap().source_complete = true;
    let kind_ty = types.intern(Type::Aggregate {
        definition: kind,
        arguments: Vec::new(),
    });
    let struct_tag = UnionTag {
        name: "tag".into(),
        ty: kind_ty,
        default: None.into(),
        inferred: false,
    };
    assert!(matches!(
        bind_union_tag_member(
            &types,
            &aggregates,
            &constants,
            &struct_tag,
            kind_ty,
            "First",
            false
        ),
        UnionTagMemberBinding::Invalid
    ));
    assert!(matches!(
        bind_union_tag_member(
            &types,
            &aggregates,
            &constants,
            &struct_tag,
            kind_ty,
            "First",
            true
        ),
        UnionTagMemberBinding::Invalid
    ));
}

#[test]
fn procedure_storage_names_an_enum_but_by_value_storage_requires_its_completion() {
    let mut stores = crate::SemanticSourceStores::new();
    let mode = stores.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Mode".into(),
        source_fingerprint: 1,
    });
    let mode_ty = stores.types.intern(Type::Aggregate {
        definition: mode,
        arguments: vec![],
    });
    let callback = stores.types.intern(Type::Procedure {
        parameters: vec![crate::ProcedureParameter {
            name: None,
            ty: mode_ty,
            default_source: None,
            using: false,
            policy: crate::ProcedureParameterPolicy::Runtime,
        }],
        returns: vec![mode_ty],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: vec![],
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: vec![],
    });
    let holder = stores.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Holder".into(),
        source_fingerprint: 2,
    });
    let capture = |stores: &crate::SemanticSourceStores| {
        AggregateFinalizationInputs::capture_definition(
            stores.aggregates.get(holder).unwrap(),
            &Default::default(),
            &stores.aggregates,
            &stores.types,
            &stores.constants,
        )
    };
    let set_field = |stores: &mut crate::SemanticSourceStores, ty| {
        stores
            .aggregates
            .get_mut(holder)
            .unwrap()
            .publish_test_fields([("field".into(), crate::default_field(ty), vec![])])
    };
    set_field(&mut stores, callback);
    let input = capture(&stores).expect("storing a callback needs only the enum's identity");
    assert!(input.nominal.contains_key(&mode));
    assert!(!input.aggregates.contains_key(&mode));
    set_field(&mut stores, mode_ty);
    assert_eq!(
        capture(&stores).unwrap_err(),
        AggregateFinalizationInputReason::MissingReferencedAggregate
    );
    let enumeration = stores.aggregates.get_mut(mode).unwrap();
    crate::test_support::complete_empty_member_products(enumeration);
    enumeration.enum_members = EnumMemberPublication::complete(EnumMemberBuilder::new());
    enumeration.source_complete = true;
    input
        .authenticate(&stores.aggregates, &stores.types, &stores.constants)
        .unwrap();
    assert!(capture(&stores).unwrap().aggregates.contains_key(&mode));
}

#[test]
fn aggregate_finalization_captures_only_completed_integer_enum_members() {
    let types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let mut constants = ConstantInterner::new();
    let enum_id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Mode".into(),
        source_fingerprint: 812,
    });
    crate::test_support::complete_empty_member_products(aggregates.get_mut(enum_id).unwrap());
    let source = AggregateSourceId::new(812, TextRange::new(0, 4));
    let integer = constants.intern(ConstantValue::Integer(BigInt::from(7)));
    let boolean = constants.intern(ConstantValue::Bool(true));
    let member = |value| synthetic_compiler_owned_enum_member(source, 0, "READY", value);
    let capture_reason =
        |aggregates: &AggregateStore, types: &TypeInterner, constants: &ConstantInterner| {
            let definition = aggregates.get(enum_id).expect("Mode definition");
            AggregateFinalizationInputs::capture_definition(
                definition,
                &std::collections::BTreeMap::new(),
                aggregates,
                types,
                constants,
            )
        };

    assert_eq!(
        capture_reason(&aggregates, &types, &constants).unwrap_err(),
        AggregateFinalizationInputReason::PendingEnumMembers
    );
    let mut invalid_members = EnumMemberBuilder::new();
    invalid_members.push(member(boolean)).unwrap();
    aggregates
        .get_mut(enum_id)
        .expect("Mode definition")
        .enum_members = EnumMemberPublication::complete(invalid_members);
    assert_eq!(
        capture_reason(&aggregates, &types, &constants).unwrap_err(),
        AggregateFinalizationInputReason::InvalidEnumMemberValue
    );

    let mut completed_members = EnumMemberBuilder::new();
    completed_members.push(member(integer)).unwrap();
    aggregates
        .get_mut(enum_id)
        .expect("Mode definition")
        .enum_members = EnumMemberPublication::complete(completed_members);
    let inputs =
        capture_reason(&aggregates, &types, &constants).expect("completed enum input is captured");
    assert!(inputs.constants.contains_key(&integer));
}

#[test]
fn member_path_selection_does_not_project_enum_values_as_storage() {
    let mut stores = crate::SemanticSourceStores::new();
    let enumeration = stores.aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Enum,
        qualified_name: "Mode".into(),
        source_fingerprint: 741,
    });
    let value = stores
        .constants
        .intern(ConstantValue::Integer(BigInt::from(17)));
    let mut enum_members = EnumMemberBuilder::new();
    enum_members
        .push(synthetic_compiler_owned_enum_member(
            AggregateSourceId::new(741, TextRange::new(0, 0)),
            0,
            "Selected",
            value,
        ))
        .expect("compiler-owned enum member record");
    stores
        .aggregates
        .get_mut(enumeration)
        .expect("Mode")
        .enum_members = EnumMemberPublication::complete(enum_members);
    let mode = stores.types.intern(Type::Aggregate {
        definition: enumeration,
        arguments: Vec::new(),
    });
    let stores = crate::SemanticStoresBuilder::from_stores_for_test(stores);
    let records = stores.records();
    let origin = super::member_path::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };

    assert_eq!(
        super::member_path::MemberPath::select(&records, mode, "Selected", origin, None),
        Ok(None)
    );
}

#[test]
fn template_member_visibility_stays_in_its_issued_source_namespace() {
    let physical = jai_base::UnitFingerprint([0x53; 32]);
    let owner = jai_base::TemplateSourceOwnerIssuer.issue(physical);
    let other = jai_base::TemplateSourceOwnerIssuer.issue(physical);
    let origin = crate::MemberAccessOrigin::Template(owner);
    let foreign = crate::MemberAccessOrigin::Template(other);
    let instantiated = crate::MemberAccessOrigin::Instance {
        physical,
        module_root: jai_base::ModuleRootFingerprint([0x57; 32]),
    };
    for visibility in [
        AggregateMemberVisibility::Private,
        AggregateMemberVisibility::File,
        AggregateMemberVisibility::Module,
        AggregateMemberVisibility::Export,
    ] {
        let access = AggregateMemberAccess { visibility, origin };
        assert!(origin.can_access(&access), "{visibility:?}");
        assert!(!foreign.can_access(&access), "{visibility:?}");
        assert!(!instantiated.can_access(&access), "{visibility:?}");
    }
    assert!(origin.can_access(&AggregateMemberAccess {
        visibility: AggregateMemberVisibility::Export,
        origin: instantiated,
    }));
    assert!(!origin.can_access(&AggregateMemberAccess {
        visibility: AggregateMemberVisibility::Module,
        origin: instantiated,
    }));
    assert!(!origin.can_access(&AggregateMemberAccess {
        visibility: AggregateMemberVisibility::Private,
        origin: instantiated,
    }));
}

#[test]
fn unresolved_source_member_paths_are_pending_but_symbolic_templates_remain_readable() {
    use super::member_path::{MemberAccessOrigin, MemberPath, MemberSelectionError};
    for pointer in [false, true] {
        for (name, pending) in [("Callback", true), ("$T", false)] {
            let mut stores = crate::SemanticSourceStores::new();
            let aggregate = stores.aggregates.declare(AggregateKey {
                kind: super::super::AggregateKind::Struct,
                qualified_name: "Holder".into(),
                source_fingerprint: 743,
            });
            let mut ty = stores.types.intern(if pending {
                Type::Unknown { name: name.into() }
            } else {
                Type::Parameter {
                    name: name.into(),
                    identity: generic_parameter_identity([74; 32], &[], 0, "T"),
                }
            });
            if pointer {
                ty = stores.types.intern(Type::Pointer {
                    pointee: ty,
                    typed: true,
                });
            }
            let definition = stores.aggregates.get_mut(aggregate).expect("Holder");
            if !pending {
                definition.parameters.push(GenericParameter {
                    name: "T".into(),
                    origin: crate::GenericParameterOrigin::Named,
                    ty: None,
                    restriction: None,
                    compile_time: true,
                    identity: Some(generic_parameter_identity([74; 32], &[], 0, "T")),
                    default: crate::GenericParameterDefault::Absent,
                });
            }
            definition.source_complete = true;
            crate::append_test_field(
                definition,
                ("callback".into(), crate::default_field(ty), Vec::new()),
            );
            let member = definition.template_fields().unwrap().members()[0].identity;
            let root = stores.types.intern(Type::Aggregate {
                definition: aggregate,
                arguments: Vec::new(),
            });
            let stores = crate::SemanticStoresBuilder::from_stores_for_test(stores);
            let records = stores.records();
            let origin = MemberAccessOrigin::Instance {
                physical: jai_base::UnitFingerprint([0; 32]),
                module_root: crate::test_support::test_module_root(),
            };
            let selected = MemberPath::select(&records, root, "callback", origin, None);
            let exact =
                MemberPath::select_identity(&records, root, member, None).expect("exact identity");
            if pending {
                let expected = MemberSelectionError::PendingMember { aggregate, member };
                assert_eq!(selected, Err(expected.clone()));
                assert_eq!(exact.target_type(&records, None), Err(expected));
            } else {
                assert_eq!(selected, Ok(Some(exact.clone())));
                assert_eq!(exact.target_type(&records, None), Ok(ty));
            }
        }
    }
}

#[test]
fn pointer_member_path_requires_an_explicit_base_dereference() {
    let mut stores = crate::SemanticSourceStores::new();
    let aggregate = stores.aggregates.declare(AggregateKey {
        kind: super::super::AggregateKind::Struct,
        qualified_name: "Pointer_Target".into(),
        source_fingerprint: 742,
    });
    let s32 = stores.types.intern(Type::Primitive(PrimitiveType::S32));
    stores
        .aggregates
        .get_mut(aggregate)
        .expect("Pointer_Target")
        .publish_test_fields(vec![(
            "value".into(),
            crate::default_field(s32),
            Vec::new(),
        )]);
    let value = stores.types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    let pointer = stores.types.intern(Type::Pointer {
        pointee: value,
        typed: true,
    });
    let stores = crate::SemanticStoresBuilder::from_stores_for_test(stores);
    let records = stores.records();
    let origin = super::member_path::MemberAccessOrigin::Instance {
        physical: jai_base::UnitFingerprint([0; 32]),
        module_root: crate::test_support::test_module_root(),
    };

    assert_eq!(
        super::member_path::MemberPath::select(&records, pointer, "value", origin, None),
        Ok(None)
    );
    let dereferenced = super::member_path::MemberPath::new(pointer)
        .dereference_base_pointer(&records, None)
        .expect("the selected base is a pointer");
    let member = super::member_path::MemberPath::select(&records, value, "value", origin, None)
        .expect("field selection is unambiguous")
        .expect("the struct declares value");
    let member_id = records
        .finalized_aggregate_record(aggregate)
        .expect("Pointer_Target is complete")
        .field_member_at(0)
        .unwrap()
        .unwrap()
        .identity();
    let selected = dereferenced
        .append(&records, &member, None)
        .expect("the member path shares the pointer pointee root");

    assert_eq!(selected.steps(), &[
        super::member_path::MemberStep::DereferenceBase,
        super::member_path::MemberStep::Member(member_id),
    ]);
    assert_eq!(selected.target_type(&records, None), Ok(s32));
}
