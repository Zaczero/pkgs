//! Owner checks on demanded type-info constants.

use jai_semantic_model::SemanticStoreOwner;

use super::*;

struct EmbeddedStorageFixture {
    stores: jai_semantic_model::SemanticStoresImage,
    narrow_type: TypeId,
    record_type: TypeId,
    value: ConstantValue,
}

fn embedded_storage_fixture() -> EmbeddedStorageFixture {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let narrow_type = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let definition = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Stored_Record".into(),
        source_fingerprint: 78,
    });
    let record_type = stores.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let definition = stores
        .aggregates
        .get_mut(definition)
        .expect("Stored_Record source aggregate");
    definition.source_complete = true;
    definition.publish_test_fields(
        ["first", "second"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(narrow_type),
                    Vec::new(),
                )
            })
            .collect(),
    );
    let first = stores.constants.intern(ConstantValue::Integer(11.into()));
    let second = stores.constants.intern(ConstantValue::Integer(22.into()));
    let aggregate = ConstantValue::Aggregate {
        ty: record_type,
        fields: vec![
            (Some("first".into()), first),
            (Some("second".into()), second),
        ],
    };
    let target = TargetSpec::linux_x86_64();
    let storage = {
        let records = stores.records();
        jai_semantic_model::aggregate_constant_storage_view(
            &records,
            &target,
            record_type,
            &aggregate,
        )
        .expect("canonical typed aggregate storage")
    };
    EmbeddedStorageFixture {
        stores: stores.finish(),
        narrow_type,
        record_type,
        value: ConstantValue::Storage {
            ty: record_type,
            storage,
        },
    }
}

fn verify_embedded_storage_value(
    fixture: &EmbeddedStorageFixture,
    value: &ConstantValue,
    expected: TypeId,
) -> Result<(), VerifyError> {
    let mut constants = fixture.stores.constants().clone();
    let id = constants.intern(value.clone());
    crate::typed_constants::verify_constant_tree(
        id,
        expected,
        &constants,
        fixture.stores.types(),
        fixture.stores.aggregates(),
        &TargetSpec::linux_x86_64(),
        None,
        &mut BTreeSet::new(),
    )
}

#[test]
fn demanded_type_info_rejects_a_foreign_or_zero_owner_handle() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let integer = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let target = TargetSpec::linux_x86_64();
    let mut store = TypeInfoStore::new();
    let metadata_owner = jai_semantic_model::MetadataOwnerId(1);
    store.set_metadata_owner(metadata_owner);
    let info = store
        .type_info(&mut stores.construction(), integer, &target)
        .unwrap();
    let type_info = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        type_info,
    );
    stores
        .aggregates
        .get_mut(type_info)
        .unwrap()
        .append_test_field((
            "runtime_size".into(),
            jai_semantic_model::test_fixtures::default_field(integer),
            Vec::new(),
        ));
    let type_info_integer = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Type_Info_Integer".into(),
        source_fingerprint: 0,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        type_info_integer,
    );
    stores.types.intern(Type::Aggregate {
        definition: type_info_integer,
        arguments: Vec::new(),
    });
    let type_info_ty = stores.types.intern(Type::Aggregate {
        definition: type_info,
        arguments: Vec::new(),
    });
    let pointer = stores.types.intern(Type::Pointer {
        pointee: type_info_ty,
        typed: true,
    });
    let foreign = stores.constants.intern(ConstantValue::TypeInfo {
        owner: jai_semantic_model::MetadataOwnerId(2),
        id: info,
    });
    let zero = stores.constants.intern(ConstantValue::TypeInfo {
        owner: jai_semantic_model::MetadataOwnerId(0),
        id: info,
    });
    let stores = stores.finish();
    let resolver: &dyn TypeInfoByOwner = &store;
    for (constant, label) in [(foreign, "foreign"), (zero, "zero")] {
        let function = function_with_constant(pointer, constant);
        let errors = TypedConstantEnvironment::new(
            stores.constants(),
            stores.types(),
            stores.aggregates(),
            &target,
            Some(resolver),
        )
        .with_execution_owner(metadata_owner)
        .validate_function(&function)
        .unwrap_err();
        assert!(errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::TypeInfo { reason: VerifyTypeInfoReason::OwnerMissing | VerifyTypeInfoReason::RecordMissing, .. }) || matches!(&error.kind, VerifyErrorKind::Context { source, .. } if matches!(&source.kind, VerifyErrorKind::TypeInfo { reason: VerifyTypeInfoReason::OwnerMissing | VerifyTypeInfoReason::RecordMissing, .. }))), "{label} owner was accepted: {errors:?}");
    }
}

#[test]
fn demanded_type_info_owner_collision_keeps_source_context() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let integer = stores
        .types
        .intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let target = TargetSpec::linux_x86_64();
    let mut store = TypeInfoStore::new();
    let metadata_owner = jai_semantic_model::MetadataOwnerId(1);
    store.set_metadata_owner(metadata_owner);
    let info = store
        .type_info(&mut stores.construction(), integer, &target)
        .unwrap();
    let type_info = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        type_info,
    );
    stores
        .aggregates
        .get_mut(type_info)
        .unwrap()
        .append_test_field((
            "runtime_size".into(),
            jai_semantic_model::test_fixtures::default_field(integer),
            Vec::new(),
        ));
    let type_info_ty = stores.types.intern(Type::Aggregate {
        definition: type_info,
        arguments: Vec::new(),
    });
    let pointer = stores.types.intern(Type::Pointer {
        pointee: type_info_ty,
        typed: true,
    });
    let nested = stores.constants.intern(ConstantValue::TypeInfo {
        owner: jai_semantic_model::MetadataOwnerId(2),
        id: info,
    });
    let function = function_with_constant(pointer, nested);
    let stores = stores.finish();
    let resolver: &dyn TypeInfoByOwner = &store;
    let errors = TypedConstantEnvironment::new(
        stores.constants(),
        stores.types(),
        stores.aggregates(),
        &target,
        Some(resolver),
    )
    .with_execution_owner(metadata_owner)
    .validate_function(&function)
    .unwrap_err();
    let error = errors
        .iter()
        .find(|error| matches!(&error.kind, VerifyErrorKind::Context { label, source } if label == "type-info metadata" && matches!(&source.kind, VerifyErrorKind::TypeInfo { owner: Some(owner), id: Some(id), reason: VerifyTypeInfoReason::OwnerMissing } if *owner == jai_semantic_model::MetadataOwnerId(2) && *id == info)))
        .unwrap_or_else(|| panic!("owner collision with source context: {errors:?}"));
    assert_eq!(
        error.identity(),
        jai_base::DiagnosticIdentity::from_kind(
            jai_base::DiagnosticIdentityKind::JirVerifyTypeInfo
        )
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::operation("type-info metadata"))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::operation("owner"))
    );
    assert!(
        error
            .arguments()
            .contains(&DiagnosticArgument::text("MetadataOwnerId(<opaque>)"))
    );
    assert!(error.to_string().contains("type-info metadata"));
}

#[test]
fn embedded_type_info_accepts_a_typed_storage_value() {
    let fixture = embedded_storage_fixture();
    assert!(matches!(
        &fixture.value,
        ConstantValue::Storage { ty, .. } if *ty == fixture.record_type
    ));
    verify_embedded_storage_value(&fixture, &fixture.value, fixture.record_type)
        .expect("valid embedded Storage verifies its typed source pieces");
}

#[test]
fn embedded_type_info_rejects_storage_larger_than_its_declared_type() {
    let fixture = embedded_storage_fixture();
    let ConstantValue::Storage { storage, .. } = &fixture.value else {
        unreachable!("the fixture holds typed Storage");
    };
    let wrong_extent = ConstantValue::Storage {
        ty: fixture.narrow_type,
        storage: storage.clone(),
    };
    let error = verify_embedded_storage_value(&fixture, &wrong_extent, fixture.narrow_type)
        .expect_err("Storage pieces cannot extend past the declared value extent");
    assert!(matches!(
        error.kind,
        VerifyErrorKind::Constant {
            expected: Some(expected),
            reason: VerifyConstantReason::Storage(
                jai_semantic_model::ConstantStorageError::Extent
            ),
            ..
        } if expected == fixture.narrow_type
    ));
}

#[test]
fn embedded_type_info_rejects_storage_with_a_missing_source() {
    let fixture = embedded_storage_fixture();
    let ConstantValue::Storage { storage, .. } = &fixture.value else {
        unreachable!("the fixture holds typed Storage");
    };
    let missing = ConstId::Interned(999);
    let wrong_source = ConstantValue::Storage {
        ty: fixture.record_type,
        storage: storage.map_sources(|ty| ty, |_| missing),
    };
    let error = verify_embedded_storage_value(&fixture, &wrong_source, fixture.record_type)
        .expect_err("Storage pieces must name canonical source constants");
    assert!(matches!(
        error.kind,
        VerifyErrorKind::Constant {
            expected: Some(expected),
            reason: VerifyConstantReason::Storage(
                jai_semantic_model::ConstantStorageError::MissingValue
            ),
            ..
        } if expected == fixture.record_type
    ));
}

#[test]
fn embedded_type_info_preserves_storage_source_cycles() {
    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let node = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Storage_Node".into(),
        source_fingerprint: 79,
    });
    let node_type = stores.types.intern(Type::Aggregate {
        definition: node,
        arguments: Vec::new(),
    });
    let node_pointer = stores.types.intern(Type::Pointer {
        pointee: node_type,
        typed: true,
    });
    let definition = stores
        .aggregates
        .get_mut(node)
        .expect("Storage_Node source aggregate");
    definition.source_complete = true;
    definition.publish_test_fields(vec![(
        "next".into(),
        jai_semantic_model::test_fixtures::default_field(node_pointer),
        Vec::new(),
    )]);
    let target = TargetSpec::linux_x86_64();
    assert!(stores.constants.is_empty());
    let cycle_id = ConstId::Interned(jai_base::PRIVATE_SEMANTIC_RECORD_BIT);
    let recursive_storage = {
        let records = stores.records();
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let layout_id = layouts
            .layout_of_records(&records, node_type, &target)
            .expect("Storage_Node layout");
        let layout = layouts.get(layout_id).expect("Storage_Node layout record");
        let mut storage = jai_semantic_model::ConstantStorageBuilder::from_layout(layout)
            .expect("Storage_Node layout identity");
        storage
            .write_slice(0, cycle_id, layout, 0, layout.size)
            .expect("self source fits its declared layout");
        storage.finish()
    };
    assert_eq!(stores.constants.intern(recursive_storage.clone()), cycle_id);
    let stores = stores.finish();
    let error = crate::typed_constants::verify_constant_tree(
        cycle_id,
        node_type,
        stores.constants(),
        stores.types(),
        stores.aggregates(),
        &target,
        None,
        &mut BTreeSet::new(),
    )
    .expect_err("a Storage piece cannot recursively source itself");
    assert!(matches!(
        error.kind,
        VerifyErrorKind::Constant {
            constant,
            reason: VerifyConstantReason::Cyclic,
            ..
        } if constant == cycle_id
    ));
}
use jai_semantic_model::TypeInfoStore;
