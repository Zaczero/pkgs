mod dependencies;
use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{
    AggregateKey as SemanticAggregateKey, AggregateKind, PrimitiveType, Type, TypeInfoStore,
};
use num_bigint::BigInt;
use num_traits::Zero;

use super::*;
use crate::TypeInfoHandle;

#[test]
fn constant_any_payload_is_reached_from_its_selected_root() {
    use jai_semantic_model::{ConstantValue, MetadataOwnerId, SemanticStoreOwner};

    let mut stores = jai_semantic_model::SemanticSourceStores::new();
    let mut record = |name: &str| {
        let id = stores.aggregates.declare(SemanticAggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 0,
        });
        (
            id,
            stores.types.intern(Type::Aggregate {
                definition: id,
                arguments: Vec::new(),
            }),
        )
    };
    let (_, info) = record("Type_Info");
    let (definition, _) = record("Any_Struct");
    let info_ptr = stores.types.intern(Type::Pointer {
        pointee: info,
        typed: true,
    });
    let void = stores.types.intern(Type::Primitive(PrimitiveType::Void));
    let ptr = stores.types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut stores.aggregates,
        definition,
    );
    let header = stores.aggregates.get_mut(definition).unwrap();
    header.publish_test_fields(vec![
        (
            "type".into(),
            jai_semantic_model::test_fixtures::default_field(info_ptr),
            vec![],
        ),
        (
            "value_pointer".into(),
            jai_semantic_model::test_fixtures::default_field(ptr),
            vec![],
        ),
    ]);
    header.source_complete = true;
    let owner = SemanticStoreOwner::from_fixture_stores(stores);
    let target = TargetSpec::linux_x86_64();
    let any = owner.intern_type(Type::Primitive(PrimitiveType::Any));
    let witness = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let type_type = owner.intern_type(Type::Primitive(PrimitiveType::Type));
    let payload = owner.intern_constant(ConstantValue::Integer(37.into()));
    let value = owner.intern_constant(ConstantValue::Any { witness, payload });

    let metadata_owner = MetadataOwnerId(81);
    let mut type_infos = TypeInfoStore::new();
    type_infos.set_metadata_owner(metadata_owner);
    let type_info = type_infos
        .type_info(&mut owner.construction(), witness, &target)
        .unwrap();
    let context = crate::ConstantExecutionContext {
        type_infos: &type_infos,
        execution_owner: metadata_owner,
        code_trees: None,
        code_graphs: None,
        code_cells: None,
        source_type_info_graph: None,
    };
    let stores = owner.snapshot();
    let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    builder
        .add_root(type_info.image_symbol(), type_type, Value::Null)
        .unwrap();
    builder
        .add_constant_root("any", any, value, &stores.records(), Some(&context))
        .unwrap();
    let image = builder.build().unwrap();
    assert!(
        image
            .roots
            .iter()
            .all(|root| !root.symbol.ends_with(".__payload"))
    );
    let payload = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol.ends_with(".__payload"))
        .unwrap();
    assert!(image.relocations.iter().any(|relocation| {
        relocation.target == DataImageRelocationTarget::Allocation(payload.symbol.clone())
    }));
}

#[test]
fn constant_descriptor_backing_keeps_storage_elements_and_shared_allocation_identity() {
    use jai_semantic_model::{ConstantStorageBuilder, ConstantValue, SemanticStoreOwner};
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let word = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    owner.intern_type(Type::Primitive(PrimitiveType::S64));
    owner.intern_type(Type::Pointer {
        pointee: word,
        typed: true,
    });
    let array = owner.intern_type(Type::FixedArray {
        element: word,
        length: 2,
    });
    let view = owner.intern_type(Type::ArrayView { element: word });
    let original = owner.intern_constant(ConstantValue::Integer(0x0102030405060708u64.into()));
    let replacement = owner.intern_constant(ConstantValue::Integer(90.into()));
    let mut storage = ConstantStorageBuilder::zeroed(&owner.records(), &target, word).unwrap();
    storage
        .write(&owner.records(), &target, 0, word, original)
        .unwrap();
    storage
        .write(&owner.records(), &target, 0, byte, replacement)
        .unwrap();
    let child = owner.intern_constant(storage.finish());
    let data = owner.intern_constant(ConstantValue::ArrayStorage {
        ty: array,
        fields: vec![(None, child), (None, original)],
        trailing_bytes: vec![33, 47],
    });
    let first = owner.intern_constant(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 2.into(),
        capacity: None,
    });
    let second = owner.intern_constant(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 1.into(),
        capacity: None,
    });
    let stores = owner.snapshot();
    let records = stores.records();
    let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    builder
        .add_constant_root("first", view, first, &records, None)
        .unwrap();
    builder
        .add_constant_root("second", view, second, &records, None)
        .unwrap();
    let image = builder.build().unwrap();
    let targets = image
        .roots
        .iter()
        .map(|root| {
            image
                .relocations
                .iter()
                .find(|relocation| relocation.offset == root.offset + 8)
                .unwrap()
                .target
                .clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(targets[0], targets[1]);
    let DataImageRelocationTarget::Allocation(symbol) = &targets[0] else {
        unreachable!()
    };
    let allocation = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == *symbol)
        .unwrap();
    let offset = allocation.offset as usize;
    assert_eq!(
        &image.bytes[offset..offset + 8],
        &0x010203040506075Au64.to_le_bytes()
    );
    assert_eq!(
        &image.bytes[offset + 8..offset + 16],
        &0x0102030405060708u64.to_le_bytes()
    );
    assert_eq!(&image.bytes[offset + 16..offset + 18], &[33, 47]);

    let mut backing = ConstantStorageBuilder::zeroed(&owner.records(), &target, array).unwrap();
    backing
        .write(&owner.records(), &target, 0, word, child)
        .unwrap();
    backing
        .write(&owner.records(), &target, 8, word, original)
        .unwrap();
    let data = owner.intern_constant(backing.finish());
    let descriptor = owner.intern_constant(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 2.into(),
        capacity: None,
    });
    let stores = owner.snapshot();
    let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    builder
        .add_constant_root("stored_backing", view, descriptor, &stores.records(), None)
        .unwrap();
    let image = builder.build().unwrap();
    let DataImageRelocationTarget::Allocation(symbol) = &image.relocations[0].target else {
        unreachable!()
    };
    let allocation = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == *symbol)
        .unwrap();
    let offset = allocation.offset as usize;
    assert_eq!(
        &image.bytes[offset..offset + 8],
        &0x010203040506075Au64.to_le_bytes()
    );
    assert_eq!(
        &image.bytes[offset + 8..offset + 16],
        &0x0102030405060708u64.to_le_bytes()
    );
}

#[test]
fn constant_storage_preserves_numeric_slices_and_whole_symbolic_relocations() {
    use jai_semantic_model::{ConstantStorageBuilder, ConstantValue, SemanticStoreOwner};
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let word = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let pointer = owner.intern_type(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let original = owner.intern_constant(ConstantValue::Integer(0x0102030405060708u64.into()));
    let replacement = owner.intern_constant(ConstantValue::Integer(90.into()));
    let reference = owner.intern_constant(ConstantValue::DataPointer {
        target: "payload".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(0.into()),
    });
    let records = owner.records();
    let mut numeric = ConstantStorageBuilder::zeroed(&records, &target, word).unwrap();
    numeric.write(&records, &target, 0, word, original).unwrap();
    numeric
        .write(&records, &target, 0, byte, replacement)
        .unwrap();
    let mut symbolic = ConstantStorageBuilder::zeroed(&records, &target, pointer).unwrap();
    symbolic
        .write(&records, &target, 0, pointer, reference)
        .unwrap();
    let symbolic = symbolic.finish();
    let stores = owner.snapshot();
    let records = stores.records();
    let make_fragment = || {
        let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
        builder
            .add_aggregate_constant_root("symbolic", pointer, &symbolic, &records, None)
            .unwrap();
        builder
    };
    assert!(
        make_fragment().build().is_err(),
        "closed image owes the payload"
    );
    let fragment = make_fragment().build_allocation_fragment().unwrap();
    assert_eq!(
        fragment.allocations.len(),
        1,
        "no placeholder target allocation"
    );
    assert!(matches!(fragment.relocations.as_slice(), [relocation]
        if relocation.target == DataImageRelocationTarget::Allocation("payload".into())));
    let mut builder = DataImageBuilder::new(&stores.types, &stores.aggregates, target);
    builder
        .add_root("payload", byte, Value::Integer(71.into()))
        .unwrap();
    builder
        .add_aggregate_constant_root("numeric", word, &numeric.finish(), &records, None)
        .unwrap();
    builder
        .add_aggregate_constant_root("symbolic", pointer, &symbolic, &records, None)
        .unwrap();
    let image = builder.build().unwrap();
    let numeric = image
        .roots
        .iter()
        .find(|root| root.symbol == "numeric")
        .unwrap();
    assert_eq!(
        &image.bytes[numeric.offset as usize..numeric.offset as usize + 8],
        &0x010203040506075Au64.to_le_bytes()
    );
    let symbolic = image
        .roots
        .iter()
        .find(|root| root.symbol == "symbolic")
        .unwrap();
    assert!(
        image
            .relocations
            .iter()
            .any(|relocation| relocation.offset == symbolic.offset
                && relocation.target == DataImageRelocationTarget::Allocation("payload".into()))
    );
}

#[test]
fn constant_storage_rejects_partial_symbolic_static_relocations() {
    use jai_semantic_model::{ConstantStorageBuilder, ConstantValue, SemanticStoreOwner};
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let pointer = owner.intern_type(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let reference = owner.intern_constant(ConstantValue::DataPointer {
        target: "payload".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(0.into()),
    });
    let replacement = owner.intern_constant(ConstantValue::Integer(90.into()));
    let records = owner.records();
    let mut symbolic = ConstantStorageBuilder::zeroed(&records, &target, pointer).unwrap();
    symbolic
        .write(&records, &target, 0, pointer, reference)
        .unwrap();
    symbolic
        .write(&records, &target, 0, byte, replacement)
        .unwrap();
    let symbolic = symbolic.finish();
    let fragment = owner.intern_constant(symbolic.clone());
    let stores = owner.snapshot();
    let records = stores.records();
    let mut discovery = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    discovery
        .add_aggregate_constant_root("fragment", pointer, &symbolic, &records, None)
        .unwrap();
    assert!(
        matches!(discovery.discover_native_dependencies(), Err(DataImageError::StaticSymbolicStorage { path, .. }) if path == "fragment")
    );
    let mut builder = DataImageBuilder::new(&stores.types, &stores.aggregates, target);
    builder
        .add_root("payload", byte, Value::Integer(71.into()))
        .unwrap();
    builder
        .add_aggregate_constant_root("fragment", pointer, &symbolic, &records, None)
        .unwrap();
    assert!(
        matches!(builder.build_allocation_fragment(), Err(DataImageError::StaticSymbolicStorage { path, .. }) if path == "fragment")
    );
    let array = owner.intern_type(Type::FixedArray {
        element: pointer,
        length: 1,
    });
    let view = owner.intern_type(Type::ArrayView { element: pointer });
    let data = owner.intern_constant(ConstantValue::Aggregate {
        ty: array,
        fields: vec![(None, fragment)],
    });
    let descriptor = owner.intern_constant(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 1.into(),
        capacity: None,
    });
    let stores = owner.snapshot();
    let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    builder
        .add_root("payload", byte, Value::Integer(71.into()))
        .unwrap();
    builder
        .add_constant_root("nested_fragment", view, descriptor, &stores.records(), None)
        .unwrap();
    assert!(
        matches!(builder.build(), Err(DataImageError::StaticSymbolicStorage { path, .. }) if path == "nested_fragment")
    );
}

#[test]
fn serializes_roots_using_target_layout_and_deterministic_alignment() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let aggregate = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 1,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(aggregate)
        .unwrap()
        .publish_test_fields(vec![
            (
                "small".into(),
                jai_semantic_model::test_fixtures::default_field(u8_ty),
                Vec::new(),
            ),
            (
                "large".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
        ]);
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("z", u8_ty, Value::Integer(9.into()))
        .unwrap();
    builder
        .add_root(
            "pair",
            pair_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: pair_ty,
                fields: BTreeMap::from([
                    (
                        AggregateKey::Member("small".into()),
                        Value::Integer(7.into()),
                    ),
                    (
                        AggregateKey::Member("large".into()),
                        Value::Integer(0x0102_0304_0506_0708u64.into()),
                    ),
                ]),
            }),
        )
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(
        image
            .roots
            .iter()
            .map(|root| root.symbol.as_str())
            .collect::<Vec<_>>(),
        vec!["z", "pair"]
    );
    assert_eq!(image.roots[0].offset, 0);
    assert_eq!(image.roots[1].offset, 8);
    assert_eq!(image.bytes[0], 9);
    assert_eq!(&image.bytes[8..9], &[7]);
    assert_eq!(
        &image.bytes[16..24],
        &0x0102_0304_0506_0708u64.to_le_bytes()
    );
}

#[test]
fn selected_root_order_survives_retained_and_ordinary_capture() {
    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("z", byte, Value::Integer(7.into()))
        .unwrap();
    builder
        .add_argument_root(
            "a",
            byte,
            crate::machine::ExecutionArgument::scalar(&[9]).unwrap(),
        )
        .unwrap();
    builder
        .add_root("m", byte, Value::Integer(3.into()))
        .unwrap();
    assert!(matches!(
        builder.add_root("z", byte, Value::Integer(99.into())),
        Err(DataImageError::DuplicateRoot(symbol)) if symbol == "z"
    ));

    let image = builder.build().unwrap();
    assert_eq!(
        image
            .roots
            .iter()
            .map(|root| (root.symbol.as_str(), image.bytes[root.offset as usize]))
            .collect::<Vec<_>>(),
        [("z", 7), ("a", 9), ("m", 3)]
    );
}

#[test]
fn empty_array_roots_have_distinct_aligned_physical_storage() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let empty_ty = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 0,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    for symbol in ["first_empty", "second_empty"] {
        builder
            .add_root(
                symbol,
                empty_ty,
                Value::Aggregate(crate::AggregateValue {
                    ty: empty_ty,
                    fields: BTreeMap::new(),
                }),
            )
            .unwrap();
    }
    builder
        .add_root("value", u64_ty, Value::Integer(73.into()))
        .unwrap();
    let image = builder.build().unwrap();
    image.validate_structure(8).unwrap();
    let mut allocations = image.allocations.iter().collect::<Vec<_>>();
    allocations.sort_by_key(|allocation| allocation.offset);
    let mut end = 0;
    for allocation in allocations {
        assert!(allocation.size > 0, "{allocation:?}");
        assert!(allocation.offset >= end, "{allocation:?}");
        assert_eq!(allocation.offset % allocation.align, 0, "{allocation:?}");
        end = allocation.offset + allocation.size;
    }
    let value_offset = image
        .roots
        .iter()
        .find(|root| root.symbol == "value")
        .unwrap()
        .offset as usize;
    assert_eq!(
        &image.bytes[value_offset..value_offset + 8],
        &73_u64.to_le_bytes()
    );
}

#[test]
fn aggregate_materialization_rejects_unknown_names_and_keeps_positionals() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut aggregates = AggregateStore::new();
    let record = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Record".into(),
        source_fingerprint: 2,
    });
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    let mut overlay = jai_semantic_model::test_fixtures::default_field(s32);
    overlay.layout.placement = jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
        path: jai_semantic_model::AggregateMemberPath::direct(0),
        overlay: true,
    };
    aggregates
        .get_mut(record)
        .unwrap()
        .publish_test_fields(vec![
            (
                "first".into(),
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            ),
            ("alias".into(), overlay, Vec::new()),
            (
                "second".into(),
                jai_semantic_model::test_fixtures::default_field(s32),
                Vec::new(),
            ),
        ]);

    let mut positional = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    positional
        .add_root(
            "record",
            record_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: record_ty,
                fields: BTreeMap::from([
                    (
                        AggregateKey::Member("first".into()),
                        Value::Integer(10.into()),
                    ),
                    (AggregateKey::Positional(1), Value::Integer(20.into())),
                ]),
            }),
        )
        .unwrap();
    let image = positional.build().unwrap();
    assert_eq!(&image.bytes[..4], &10_i32.to_le_bytes());
    assert_eq!(&image.bytes[4..8], &20_i32.to_le_bytes());

    let mut invalid = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    invalid
        .add_root(
            "record",
            record_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: record_ty,
                fields: BTreeMap::from([(
                    AggregateKey::Member("missing".into()),
                    Value::Integer(10.into()),
                )]),
            }),
        )
        .unwrap();
    let error = invalid
        .build()
        .expect_err("unknown aggregate field was ignored");
    assert!(matches!(
        error,
        DataImageError::InvalidValue { ref message, .. }
            if message == "aggregate `Record` has no direct member `missing`"
    ));
}

#[test]
fn canonical_integer_alias_images_follow_owner_signedness_and_fixed_widths() {
    let mut types = TypeInterner::new();
    let int_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let uint_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let s64_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let aggregates = AggregateStore::new();
    let target = TargetSpec::with_layout(
        jai_semantic_model::Target::LinuxX64,
        TargetSpec::linux_x86_64().layout().with_int_size(4),
    )
    .unwrap();
    let mut builder = DataImageBuilder::new(&types, &aggregates, target);
    builder
        .add_root("int", int_ty, Value::Integer(BigInt::from(-2_i32)))
        .unwrap();
    builder
        .add_root(
            "uint",
            uint_ty,
            Value::Integer(BigInt::from(0x8000_0001_u64)),
        )
        .unwrap();
    builder
        .add_root("s64", s64_ty, Value::Integer(BigInt::from(-2_i32)))
        .unwrap();
    builder
        .add_root("u64", u64_ty, Value::Integer(BigInt::from(1_u64 << 63)))
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(int_ty, s64_ty);
    assert_eq!(uint_ty, u64_ty);
    assert_eq!(
        image
            .allocations
            .iter()
            .find(|allocation| allocation.symbol == "int")
            .unwrap()
            .size,
        8
    );
    assert_eq!(
        image
            .allocations
            .iter()
            .find(|allocation| allocation.symbol == "uint")
            .unwrap()
            .size,
        8
    );
    assert_eq!(
        image
            .allocations
            .iter()
            .find(|allocation| allocation.symbol == "s64")
            .unwrap()
            .size,
        8
    );
    assert_eq!(
        image
            .allocations
            .iter()
            .find(|allocation| allocation.symbol == "u64")
            .unwrap()
            .size,
        8
    );
}

#[test]
fn serializes_pointer_aliases_and_cycles_as_relocations() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let a = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "A".into(),
        source_fingerprint: 1,
    });
    let b = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "B".into(),
        source_fingerprint: 2,
    });
    let a_ty = types.intern(Type::Aggregate {
        definition: a,
        arguments: Vec::new(),
    });
    let b_ty = types.intern(Type::Aggregate {
        definition: b,
        arguments: Vec::new(),
    });
    let pointer_a_ty = types.intern(Type::Pointer {
        pointee: a_ty,
        typed: true,
    });
    let pointer_b_ty = types.intern(Type::Pointer {
        pointee: b_ty,
        typed: true,
    });
    aggregates.get_mut(a).unwrap().publish_test_fields(vec![(
        "to_b".into(),
        jai_semantic_model::test_fixtures::default_field(pointer_b_ty),
        Vec::new(),
    )]);
    aggregates.get_mut(b).unwrap().publish_test_fields(vec![(
        "to_a".into(),
        jai_semantic_model::test_fixtures::default_field(pointer_a_ty),
        Vec::new(),
    )]);
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "a",
            a_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: a_ty,
                fields: BTreeMap::from([(
                    AggregateKey::Member("to_b".into()),
                    Value::DataPointer {
                        target: "b".into(),
                        addend: jai_semantic_model::ByteAddend::zero(),
                    },
                )]),
            }),
        )
        .unwrap();
    builder
        .add_root(
            "b",
            b_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: b_ty,
                fields: BTreeMap::from([(
                    AggregateKey::Member("to_a".into()),
                    Value::DataPointer {
                        target: "a".into(),
                        addend: jai_semantic_model::ByteAddend::zero(),
                    },
                )]),
            }),
        )
        .unwrap();
    builder
        .add_root("alias", pointer_a_ty, Value::DataPointer {
            target: "a".into(),
            addend: jai_semantic_model::ByteAddend::zero(),
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations, vec![
        DataImageRelocation {
            offset: 0,
            target: DataImageRelocationTarget::Allocation("b".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        },
        DataImageRelocation {
            offset: 8,
            target: DataImageRelocationTarget::Allocation("a".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        },
        DataImageRelocation {
            offset: 16,
            target: DataImageRelocationTarget::Allocation("a".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        },
    ]);
    assert!(image.bytes.iter().all(|byte| *byte == 0));
}

#[test]
fn rejects_data_image_pointer_with_unknown_target() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("pointer", pointer_ty, Value::DataPointer {
            target: "missing".into(),
            addend: jai_semantic_model::ByteAddend::zero(),
        })
        .unwrap();
    let error = builder.build().unwrap_err();
    assert!(
        matches!(error, DataImageError::InvalidValue { message, .. } if message.contains("not a data-image allocation"))
    );
}

#[test]
fn emits_durable_any_with_type_info_and_payload_relocations() {
    let mut types = TypeInterner::new();
    let any_ty = types.intern(Type::Primitive(PrimitiveType::Any));
    let witness = types.intern(Type::Primitive(PrimitiveType::S64));
    let type_info_ty = types.intern(Type::Primitive(PrimitiveType::Type));
    let any_array_ty = types.intern(Type::FixedArray {
        element: any_ty,
        length: 1,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let type_infos = TypeInfoStore::new();
    let type_info_id = jai_semantic_model::TypeInfoId::Interned(0);
    let type_info = TypeInfoHandle::local(&type_infos, type_info_id);
    let type_info_symbol = type_info_id.image_symbol();
    builder
        .add_root(type_info_symbol.clone(), type_info_ty, Value::Null)
        .unwrap();
    builder
        .add_root("any", any_ty, Value::Any {
            type_info: type_info.clone(),
            witness,
            value: Box::new(Value::Integer(7.into())),
        })
        .unwrap();
    builder
        .add_root(
            "any-array",
            any_array_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: any_array_ty,
                fields: BTreeMap::from([(AggregateKey::Index(0), Value::Any {
                    type_info,
                    witness,
                    value: Box::new(Value::Integer(9.into())),
                })]),
            }),
        )
        .unwrap();
    let image = builder.build().unwrap();
    let any_offset = image
        .roots
        .iter()
        .find(|root| root.symbol == "any")
        .unwrap()
        .offset;
    let payload = image
        .allocations
        .iter()
        .find(|root| root.symbol == "any.__payload")
        .unwrap();
    assert!(
        image.relocations.iter().any(|relocation| {
            relocation.offset == any_offset
                && relocation.target
                    == crate::DataImageRelocationTarget::Allocation(type_info_symbol.clone())
        }),
        "Any data should relocate its Type_Info pointer"
    );
    assert!(
        image.relocations.iter().any(|relocation| {
            relocation.offset == any_offset + 8
                && relocation.target
                    == crate::DataImageRelocationTarget::Allocation("any.__payload".into())
        }),
        "Any data should relocate its payload pointer"
    );
    let any_array_offset = image
        .roots
        .iter()
        .find(|root| root.symbol == "any-array")
        .unwrap()
        .offset;
    assert!(
        image
            .allocations
            .iter()
            .any(|root| root.symbol == "any-array[0].__payload"),
        "an Any nested in an array needs its own payload allocation"
    );
    assert!(
        image
            .roots
            .iter()
            .all(|root| !root.symbol.contains(".__payload")),
        "Any payloads are reached by their owning values, not selected as roots"
    );
    assert!(
        image.relocations.iter().any(|relocation| {
            relocation.offset == any_array_offset + 8
                && relocation.target
                    == crate::DataImageRelocationTarget::Allocation("any-array[0].__payload".into())
        }),
        "nested Any data should relocate its payload pointer"
    );
    let payload_bytes = &image.bytes[payload.offset as usize..payload.offset as usize + 8];
    assert_eq!(payload_bytes, &7u64.to_le_bytes());
}

#[test]
fn emits_byte_addend_for_element_pointer() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let array_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u32_ty,
        typed: true,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "array",
            array_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: array_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            }),
        )
        .unwrap();
    builder
        .add_root("element", pointer_ty, Value::DataPointer {
            target: "array".into(),
            addend: jai_semantic_model::ByteAddend::from_elements(&BigInt::from(1), 4),
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations, vec![DataImageRelocation {
        offset: 8,
        target: DataImageRelocationTarget::Allocation("array".into()),
        addend: 4,
        callable: None,
        callable_signature: None,
    }]);
}

#[test]
fn registered_reflection_roots_separate_handles_from_retyped_pointers() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let mut aggregates = AggregateStore::new();
    let mut definitions = Vec::new();
    for name in [
        "base_one",
        "base_two",
        "runtime_record",
        "same_shape",
        "Type_Info_Lookalike",
        "X_Type_Info",
        "Type_Info_Struct",
    ] {
        let aggregate = aggregates.declare(SemanticAggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 1,
        });
        definitions.push(aggregate);
        aggregates
            .get_mut(aggregate)
            .unwrap()
            .publish_test_fields(vec![(
                "value".into(),
                jai_semantic_model::test_fixtures::default_field(u8_ty),
                Vec::new(),
            )]);
    }
    let [
        base_one,
        base_two,
        runtime_record,
        structural_lookalike,
        type_info_lookalike,
        prefixed_lookalike,
        genuine_lookalike,
    ] = definitions.as_slice()
    else {
        unreachable!()
    };
    let base_one_ty = types.intern(Type::Aggregate {
        definition: *base_one,
        arguments: Vec::new(),
    });
    let base_two_ty = types.intern(Type::Aggregate {
        definition: *base_two,
        arguments: Vec::new(),
    });
    let runtime_ty = types.intern(Type::Aggregate {
        definition: *runtime_record,
        arguments: Vec::new(),
    });
    let structural_lookalike_ty = types.intern(Type::Aggregate {
        definition: *structural_lookalike,
        arguments: Vec::new(),
    });
    let type_info_lookalike_ty = types.intern(Type::Aggregate {
        definition: *type_info_lookalike,
        arguments: Vec::new(),
    });
    let prefixed_lookalike_ty = types.intern(Type::Aggregate {
        definition: *prefixed_lookalike,
        arguments: Vec::new(),
    });
    let genuine_lookalike_ty = types.intern(Type::Aggregate {
        definition: *genuine_lookalike,
        arguments: Vec::new(),
    });
    let base_one_pointer_ty = types.intern(Type::Pointer {
        pointee: base_one_ty,
        typed: true,
    });
    let value = |ty| {
        Value::Aggregate(crate::AggregateValue {
            ty,
            fields: BTreeMap::from([(
                AggregateKey::Member("value".into()),
                Value::Integer(7.into()),
            )]),
        })
    };
    let build = |symbol: &str, ty: TypeId, registration: Option<TypeId>| {
        let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
        if let Some(base_ty) = registration {
            builder
                .add_type_info_root(symbol, ty, base_ty, value(ty))
                .unwrap();
        } else {
            builder.add_root(symbol, ty, value(ty)).unwrap();
        }
        builder
            .add_root("pointer", base_one_pointer_ty, Value::DataPointer {
                target: symbol.into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            })
            .unwrap();
        builder.build()
    };

    assert!(build("opaque_registered_root", runtime_ty, Some(base_one_ty)).is_ok());
    assert!(
        build("retyped_registered_root", runtime_ty, Some(base_two_ty)).is_ok(),
        "ordinary pointer retyping preserves the target address"
    );
    assert!(
        build("plain_type_info_lookalike", type_info_lookalike_ty, None).is_ok(),
        "DataImageBuilder emits the address; Machine::constant owns reflection authentication"
    );
    assert!(build("plain_prefixed_lookalike", prefixed_lookalike_ty, None).is_ok());
    assert!(build("plain_same_shape", structural_lookalike_ty, None).is_ok());
    assert!(build("ordinary_genuine_root", genuine_lookalike_ty, None).is_ok());

    let type_handle = types.intern(Type::Primitive(PrimitiveType::Type));
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_type_info_root(
            "registered_type",
            runtime_ty,
            base_one_ty,
            value(runtime_ty),
        )
        .unwrap();
    builder
        .add_root("handle", type_handle, Value::DataPointer {
            target: "registered_type".into(),
            addend: jai_semantic_model::ByteAddend::zero(),
        })
        .unwrap();
    assert!(builder.build().is_ok());

    let byte_pointer = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_type_info_root(
            "registered_record",
            runtime_ty,
            base_two_ty,
            value(runtime_ty),
        )
        .unwrap();
    builder
        .add_root("retyped_interior", byte_pointer, Value::DataPointer {
            target: "registered_record".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes(1.into()),
        })
        .unwrap();
    assert_eq!(builder.build().unwrap().relocations[0].addend, 1);

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "unregistered_type",
            type_info_lookalike_ty,
            value(type_info_lookalike_ty),
        )
        .unwrap();
    builder
        .add_root("handle", type_handle, Value::DataPointer {
            target: "unregistered_type".into(),
            addend: jai_semantic_model::ByteAddend::zero(),
        })
        .unwrap();
    assert!(matches!(
        builder.build(),
        Err(DataImageError::InvalidValue { message, .. })
            if message.contains("not a registered Type_Info root")
    ));
}

#[test]
fn keeps_zero_fixed_array_data_image_storage_sparse_and_explicit_bytes_exact() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let array_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 3,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "zeros",
            array_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: array_ty,
                fields: BTreeMap::new(),
            }),
        )
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.bytes, vec![0; 12]);

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "explicit",
            array_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: array_ty,
                fields: BTreeMap::from([(
                    AggregateKey::Index(1),
                    Value::Integer(0x0102_0304u32.into()),
                )]),
            }),
        )
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(&image.bytes, &[0, 0, 0, 0, 4, 3, 2, 1, 0, 0, 0, 0]);
}

#[test]
fn one_past_pointer_formation_is_preserved_without_an_access() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let array_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u32_ty,
        typed: true,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "array",
            array_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: array_ty,
                fields: BTreeMap::new(),
            }),
        )
        .unwrap();
    builder
        .add_root("element", pointer_ty, Value::DataPointer {
            target: "array".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes(8.into()),
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations, vec![DataImageRelocation {
        offset: 8,
        target: DataImageRelocationTarget::Allocation("array".into()),
        addend: 8,
        callable: None,
        callable_signature: None,
    }]);
}

#[test]
fn non_array_interior_and_negative_pointer_addends_are_bytes() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let aggregates = AggregateStore::new();

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "word",
            u64_ty,
            Value::Integer(0x1122_3344_5566_7788u64.into()),
        )
        .unwrap();
    builder
        .add_root("interior", pointer_ty, Value::DataPointer {
            target: "word".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes(3.into()),
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations[0].addend, 3);

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "word",
            u64_ty,
            Value::Integer(0x1122_3344_5566_7788u64.into()),
        )
        .unwrap();
    builder
        .add_root("before", pointer_ty, Value::DataPointer {
            target: "word".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes((-3).into()),
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations[0].addend, -3);
}

#[test]
fn packed_member_byte_offset_is_preserved_in_its_data_pointer() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let prefix_ty = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 3,
    });
    let mut aggregates = AggregateStore::new();
    let definition = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Packed_member_offset".into(),
        source_fingerprint: 1,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(definition).unwrap();
    definition.no_padding = true;
    definition.publish_test_fields(vec![
        (
            "prefix".into(),
            jai_semantic_model::test_fixtures::default_field(prefix_ty),
            Vec::new(),
        ),
        (
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);

    let target = TargetSpec::linux_x86_64();
    let mut layouts = jai_semantic_model::LayoutStore::new();
    let layout_id = layouts
        .layout_of(&types, &aggregates, aggregate, &target)
        .unwrap();
    let member_offset = layouts
        .get(layout_id)
        .unwrap()
        .fields
        .iter()
        .find(|field| field.name == "value")
        .unwrap()
        .offset;
    assert_eq!(member_offset, 3);

    let array = |values: [i32; 3]| {
        Value::Aggregate(crate::AggregateValue {
            ty: prefix_ty,
            fields: values
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    (
                        AggregateKey::Index(index as u64),
                        Value::Integer(value.into()),
                    )
                })
                .collect(),
        })
    };
    let aggregate_value = Value::Aggregate(crate::AggregateValue {
        ty: aggregate,
        fields: BTreeMap::from([
            (AggregateKey::Member("prefix".into()), array([11, 22, 33])),
            (
                AggregateKey::Member("value".into()),
                Value::Integer(44.into()),
            ),
        ]),
    });
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u64_ty,
        typed: true,
    });
    let mut builder = DataImageBuilder::new(&types, &aggregates, target);
    builder
        .add_root("packed", aggregate, aggregate_value)
        .unwrap();
    builder
        .add_root("member", pointer_ty, Value::DataPointer {
            target: "packed".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes(member_offset.into()),
        })
        .unwrap();

    assert_eq!(builder.build().unwrap().relocations[0].addend, 3);
}

#[test]
fn data_image_rejects_byte_addends_outside_the_relocation_field() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("word", u64_ty, Value::Integer(1.into()))
        .unwrap();
    builder
        .add_root("far", pointer_ty, Value::DataPointer {
            target: "word".into(),
            addend: jai_semantic_model::ByteAddend::from_bytes(BigInt::from(1u8) << 70usize),
        })
        .unwrap();
    assert!(matches!(
        builder.build(),
        Err(DataImageError::Overflow { .. })
    ));
}

#[test]
fn descriptor_backing_extent_uses_byte_addend_and_element_stride_once() {
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let bytes_ty = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 4,
    });
    let view_ty = types.intern(Type::ArrayView { element: u8_ty });
    let aggregates = AggregateStore::new();
    let add_root = |builder: &mut DataImageBuilder<'_>| {
        builder
            .add_root(
                "backing",
                bytes_ty,
                Value::Aggregate(crate::AggregateValue {
                    ty: bytes_ty,
                    fields: BTreeMap::from([
                        (AggregateKey::Index(0), Value::Integer(11.into())),
                        (AggregateKey::Index(1), Value::Integer(22.into())),
                        (AggregateKey::Index(2), Value::Integer(33.into())),
                        (AggregateKey::Index(3), Value::Integer(44.into())),
                    ]),
                }),
            )
            .unwrap();
    };

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    add_root(&mut builder);
    builder
        .add_root("tail", view_ty, Value::ArrayDescriptor {
            ty: view_ty,
            data: Box::new(Value::DataPointer {
                target: "backing".into(),
                addend: jai_semantic_model::ByteAddend::from_bytes(2.into()),
            }),
            count: 2.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    assert_eq!(builder.build().unwrap().relocations[0].addend, 2);

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    add_root(&mut builder);
    builder
        .add_root("past_end", view_ty, Value::ArrayDescriptor {
            ty: view_ty,
            data: Box::new(Value::DataPointer {
                target: "backing".into(),
                addend: jai_semantic_model::ByteAddend::from_bytes(3.into()),
            }),
            count: 2.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    let error = builder.build().unwrap_err();
    assert!(matches!(
        error,
        DataImageError::InvalidValue { message, .. }
            if message.contains("extent exceeds its backing allocation")
    ));

    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    add_root(&mut builder);
    builder
        .add_root("empty_at_end", view_ty, Value::ArrayDescriptor {
            ty: view_ty,
            data: Box::new(Value::DataPointer {
                target: "backing".into(),
                addend: jai_semantic_model::ByteAddend::from_bytes(4.into()),
            }),
            count: 0.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    assert_eq!(builder.build().unwrap().relocations[0].addend, 4);
}

#[test]
fn serializes_string_descriptor_and_backing_allocation() {
    let mut types = TypeInterner::new();
    let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("message", string_ty, Value::String(b"hello".to_vec()))
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.roots, vec![DataImageRoot {
        one_past: false,
        symbol: "message".into(),
        ty: string_ty,
        offset: 0
    }]);
    assert_eq!(image.allocations, vec![
        DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "message".into(),
            offset: 0,
            size: 16,
            align: 8,
        },
        DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "message.__bytes".into(),
            offset: 16,
            size: 6,
            align: 1,
        },
    ]);
    assert_eq!(image.relocations, vec![DataImageRelocation {
        offset: 8,
        target: DataImageRelocationTarget::Allocation("message.__bytes".into()),
        addend: 0,
        callable: None,
        callable_signature: None,
    }]);
    assert_eq!(&image.bytes[0..8], &5u64.to_le_bytes());
    assert_eq!(&image.bytes[16..], b"hello\0");
}

#[test]
fn serializes_string_lengths_wider_than_a_u64() {
    let mut types = TypeInterner::new();
    let string_ty = types.intern(Type::Primitive(PrimitiveType::String));
    let aggregates = AggregateStore::new();
    let target = TargetSpec::with_layout(
        jai_semantic_model::Target::LinuxX64,
        TargetSpec::linux_x86_64()
            .layout()
            .with_int_size(16)
            .with_string_size(32),
    )
    .unwrap();
    let mut builder = DataImageBuilder::new(&types, &aggregates, target);
    builder
        .add_root("message", string_ty, Value::String(b"hello".to_vec()))
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(
        image.bytes.len(),
        32 + 6,
        "a 32-byte descriptor, five payload bytes, and a terminator"
    );
    assert_eq!(&image.bytes[..16], &5u128.to_le_bytes());
    assert_eq!(image.relocations.len(), 1);
    assert_eq!(image.relocations[0].offset, 16);
}

#[test]
fn declared_string_array_preserves_counts_and_terminates_each_owned_backing() {
    use jai_semantic_model::{ConstantValue, SemanticStoreOwner, descriptor_field_offset};

    let owner = SemanticStoreOwner::new();
    let string = owner.intern_type(Type::Primitive(PrimitiveType::String));
    let items = [b"light".as_slice(), b"stone", b"", b"x\0y", b"z\0"];
    let array = owner.intern_type(Type::FixedArray {
        element: string,
        length: items.len() as u64,
    });
    let fields = items
        .iter()
        .map(|&bytes| {
            (
                None,
                owner.intern_constant(ConstantValue::String(bytes.to_vec())),
            )
        })
        .collect();
    let initializer = owner.intern_constant(ConstantValue::Aggregate { ty: array, fields });
    let stores = owner.snapshot();

    for target in [TargetSpec::linux_x86_64(), TargetSpec::windows_x86_64()] {
        let mut builder = DataImageBuilder::new(stores.types(), stores.aggregates(), target);
        builder
            .add_constant_root("names", array, initializer, &stores.records(), None)
            .unwrap();
        let image = builder.build().unwrap();
        let root = image
            .roots
            .iter()
            .find(|root| root.symbol == "names")
            .unwrap();
        assert_eq!(image.relocations.len(), 4);
        assert_eq!(image.allocations.len(), 5);
        for (index, bytes) in items.iter().copied().enumerate() {
            let offset = root.offset + target.string_size() * index as u64;
            let start = offset as usize;
            let (count, pointer) = image.bytes[start..start + target.string_size() as usize]
                .split_at(target.int_size() as usize);
            assert_eq!(
                BigInt::from_signed_bytes_le(count),
                BigInt::from(bytes.len())
            );
            assert!(pointer.iter().all(|&byte| byte == 0));
            let relocation = image.relocations.iter().find(|relocation| {
                relocation.offset == offset + descriptor_field_offset(&target, "data").unwrap()
            });
            if bytes.is_empty() {
                assert!(relocation.is_none());
                continue;
            }
            let relocation = relocation.unwrap();
            assert_eq!(relocation.addend, 0);
            let DataImageRelocationTarget::Allocation(symbol) = &relocation.target else {
                panic!("a nonempty string must name its byte backing");
            };
            let allocation = image
                .allocations
                .iter()
                .find(|value| &value.symbol == symbol)
                .unwrap();
            assert_eq!(allocation.align, 1);
            assert_eq!(allocation.size as usize, bytes.len() + 1);
            let start = allocation.offset as usize;
            let (terminator, payload) = image.bytes[start..start + allocation.size as usize]
                .split_last()
                .unwrap();
            assert_eq!(payload, bytes);
            assert_eq!(*terminator, 0);
        }
    }
}

#[test]
fn serializes_view_and_resizable_array_descriptors() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let values_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let view_ty = types.intern(Type::ArrayView { element: u32_ty });
    let resizable_ty = types.intern(Type::ResizableArray { element: u32_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    // Explicit root order fixes the descriptor offsets asserted below.
    builder
        .add_root("resizable", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::DataPointer {
                target: "values".into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            }),
            count: BigInt::from(2),
            capacity: Some(BigInt::from(2)),
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    builder
        .add_root(
            "values",
            values_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: values_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            }),
        )
        .unwrap();
    builder
        .add_root("view", view_ty, Value::ArrayDescriptor {
            ty: view_ty,
            data: Box::new(Value::DataPointer {
                target: "values".into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            }),
            count: BigInt::from(2),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert_eq!(image.relocations, vec![
        DataImageRelocation {
            offset: 8,
            target: DataImageRelocationTarget::Allocation("values".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        },
        DataImageRelocation {
            offset: 56,
            target: DataImageRelocationTarget::Allocation("values".into()),
            addend: 0,
            callable: None,
            callable_signature: None,
        },
    ]);
    assert_eq!(&image.bytes[0..8], &2u64.to_le_bytes());
    assert_eq!(&image.bytes[16..24], &2u64.to_le_bytes());
    assert_eq!(&image.bytes[48..56], &2u64.to_le_bytes());
}

#[test]
fn serializes_inline_array_descriptor_backing_as_an_allocation() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let view_ty = types.intern(Type::ArrayView { element: u32_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("view", view_ty, Value::ArrayDescriptor {
            ty: view_ty,
            data: Box::new(Value::Aggregate(crate::AggregateValue {
                ty: u32_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            })),
            count: BigInt::from(2),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
    let image = builder.build().unwrap();
    let backing = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == "view.__data")
        .expect("inline descriptor backing allocation");
    assert_eq!(backing.size, 8);
    assert_eq!(backing.align, 4);
    assert_eq!(image.relocations, vec![DataImageRelocation {
        offset: 8,
        target: DataImageRelocationTarget::Allocation("view.__data".into()),
        addend: 0,
        callable: None,
        callable_signature: None,
    }]);
    assert_eq!(
        &image.bytes[backing.offset as usize..(backing.offset + backing.size) as usize],
        &[10, 0, 0, 0, 20, 0, 0, 0]
    );
}

#[test]
fn rejects_resizable_capacity_past_symbolic_backing_extent() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let values_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let resizable_ty = types.intern(Type::ResizableArray { element: u32_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root(
            "items",
            values_ty,
            Value::Aggregate(crate::AggregateValue {
                ty: values_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            }),
        )
        .unwrap();
    builder
        .add_root("resizable", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::DataPointer {
                target: "items".into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            }),
            count: BigInt::from(2),
            capacity: Some(BigInt::from(3)),
            allocator: None,
            backing_tail: None,
        })
        .unwrap();

    let error = builder.build().unwrap_err();
    assert!(
        matches!(
            error,
            DataImageError::InvalidValue {
                ref message,
                ..
            }
                if message.contains("extent exceeds its backing allocation")
        ),
        "{error:?}",
    );
}

#[test]
fn rejects_inline_backing_tail_shorter_than_declared_capacity() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let resizable_ty = types.intern(Type::ResizableArray { element: u32_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("values", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::Aggregate(crate::AggregateValue {
                ty: u32_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            })),
            count: BigInt::from(2),
            capacity: Some(BigInt::from(8)),
            allocator: None,
            backing_tail: Some(vec![0xA5]),
        })
        .unwrap();

    let error = builder.build().unwrap_err();
    assert!(
        matches!(
            error,
            DataImageError::InvalidValue {
                ref message,
                ..
            } if message.contains("backing tail does not cover its declared capacity")
        ),
        "{error:?}",
    );
}

#[test]
fn rejects_null_resizable_backing_with_nonzero_capacity() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let resizable_ty = types.intern(Type::ResizableArray { element: u32_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("values", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::Null),
            count: BigInt::zero(),
            capacity: Some(BigInt::from(1)),
            allocator: None,
            backing_tail: None,
        })
        .unwrap();

    let error = builder.build().unwrap_err();
    assert!(
        matches!(
            error,
            DataImageError::InvalidValue {
                ref message,
                ..
            }
                if message.contains("nonzero extent has a null data pointer")
        ),
        "{error:?}",
    );
}

#[test]
fn serializes_inline_resizable_backing_tail_at_its_allocation_extent() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let resizable_ty = types.intern(Type::ResizableArray { element: u32_ty });
    let aggregates = AggregateStore::new();
    let trailing_bytes = (0..24).collect::<Vec<u8>>();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("values", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::Aggregate(crate::AggregateValue {
                ty: u32_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            })),
            count: BigInt::from(2),
            capacity: Some(BigInt::from(8)),
            allocator: None,
            backing_tail: Some(trailing_bytes.clone()),
        })
        .unwrap();
    builder
        .add_root("values_exact", resizable_ty, Value::ArrayDescriptor {
            ty: resizable_ty,
            data: Box::new(Value::Aggregate(crate::AggregateValue {
                ty: u32_ty,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), Value::Integer(10.into())),
                    (AggregateKey::Index(1), Value::Integer(20.into())),
                ]),
            })),
            count: BigInt::from(2),
            capacity: Some(BigInt::from(2)),
            allocator: None,
            backing_tail: Some(Vec::new()),
        })
        .unwrap();

    let image = builder.build().unwrap();
    let backing = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == "values.__data")
        .expect("inline descriptor backing allocation");
    assert_eq!(backing.size, 32);
    let start = backing.offset as usize;
    assert_eq!(&image.bytes[start..start + 8], &[10, 0, 0, 0, 20, 0, 0, 0]);
    assert_eq!(&image.bytes[start + 8..start + 32], trailing_bytes);
    let exact_backing = image
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == "values_exact.__data")
        .expect("zero-tail allocation backing");
    assert_eq!(exact_backing.size, 8);
}

#[test]
fn serializes_nested_inline_array_descriptor_backing() {
    let mut types = TypeInterner::new();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let inner_ty = types.intern(Type::ArrayView { element: u32_ty });
    let outer_ty = types.intern(Type::ArrayView { element: inner_ty });
    let aggregates = AggregateStore::new();
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("nested", outer_ty, Value::ArrayDescriptor {
            ty: outer_ty,
            data: Box::new(Value::Aggregate(crate::AggregateValue {
                ty: inner_ty,
                fields: BTreeMap::from([(AggregateKey::Index(0), Value::ArrayDescriptor {
                    ty: inner_ty,
                    data: Box::new(Value::Aggregate(crate::AggregateValue {
                        ty: u32_ty,
                        fields: BTreeMap::from([(
                            AggregateKey::Index(0),
                            Value::Integer(30.into()),
                        )]),
                    })),
                    count: BigInt::from(1),
                    capacity: None,
                    allocator: None,
                    backing_tail: None,
                })]),
            })),
            count: BigInt::from(1),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();

    let image = builder.build().unwrap();
    let allocation_symbols = image
        .allocations
        .iter()
        .map(|allocation| allocation.symbol.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(allocation_symbols.contains("nested.__data"));
    assert!(allocation_symbols.contains("nested.__data[0].__data"));
    let relocation_targets = image
        .relocations
        .iter()
        .filter_map(|relocation| match &relocation.target {
            DataImageRelocationTarget::Allocation(symbol) => Some(symbol.as_str()),
            DataImageRelocationTarget::Function(_) => None,
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert!(relocation_targets.contains("nested.__data"));
    assert!(relocation_targets.contains("nested.__data[0].__data"));
}

#[test]
fn serializes_and_materializes_symbolic_function_relocations() {
    let mut types = TypeInterner::new();
    let void_ty = types.intern(Type::Primitive(PrimitiveType::Void));
    let procedure_ty = types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![void_ty],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![true],
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let aggregates = AggregateStore::new();
    let build = || {
        let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
        builder
            .add_root("initializer", procedure_ty, Value::FunctionRef {
                symbol: "__jai_initializer_Box".into(),
                callable: Box::new(jai_semantic_model::ExecutableCallableIdentity {
                    origin: jai_semantic_model::ExecutableCallableOrigin::GeneratedInitializer {
                        source: jai_semantic_model::InitializerSource::Authored(
                            jai_semantic_model::ExecutableSourceIdentity {
                                owner: jai_base::SourceOwnerIdentity::Instance(
                                    jai_base::InstanceSourceOwner {
                                        unit: jai_base::UnitId(1),
                                        instance: jai_base::UnitInstanceFingerprint([1; 32]),
                                    },
                                ),
                                revision: jai_base::SourceRevision(1),
                            },
                        ),
                        target: TypeId(1),
                        target_fingerprint: jai_semantic_model::SemanticFingerprint([1; 32]),
                        initializer_fingerprint: jai_semantic_model::SemanticFingerprint([2; 32]),
                    },
                    specialization: None,
                }),
                signature: Some(procedure_ty),
            })
            .unwrap();
        builder
    };
    let edges = build().discover_native_dependencies().unwrap();
    let [edge] = edges.as_slice() else {
        panic!("expected one callable dependency")
    };
    assert_eq!(edge.allocation, "initializer");
    let image = build().build().unwrap();
    assert_eq!(image.relocations, std::slice::from_ref(&edge.relocation));
    assert_eq!(image.relocations, vec![DataImageRelocation {
        offset: 0,
        target: DataImageRelocationTarget::Function("__jai_initializer_Box".into()),
        addend: 0,
        callable: Some(jai_semantic_model::ExecutableCallableIdentity {
            origin: jai_semantic_model::ExecutableCallableOrigin::GeneratedInitializer {
                source: jai_semantic_model::InitializerSource::Authored(
                    jai_semantic_model::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: jai_base::UnitId(1),
                                instance: jai_base::UnitInstanceFingerprint([1; 32])
                            }
                        ),
                        revision: jai_base::SourceRevision(1),
                    }
                ),
                target: TypeId(1),
                target_fingerprint: jai_semantic_model::SemanticFingerprint([1; 32]),
                initializer_fingerprint: jai_semantic_model::SemanticFingerprint([2; 32]),
            },
            specialization: None,
        }),
        callable_signature: Some(procedure_ty),
    }]);
}

#[test]
fn absolute_pointer_data_image_roots_write_bits_without_relocations() {
    let mut types = TypeInterner::new();
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let procedure = types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut aggregates = AggregateStore::new();
    let pointer_box = aggregates.declare(SemanticAggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "AbsolutePointerBox".into(),
        source_fingerprint: 18001,
    });
    aggregates
        .get_mut(pointer_box)
        .unwrap()
        .publish_test_fields(vec![(
            "address".into(),
            jai_semantic_model::test_fixtures::default_field(pointer),
            Vec::new(),
        )]);
    let pointer_box = types.intern(Type::Aggregate {
        definition: pointer_box,
        arguments: Vec::new(),
    });
    let u8_type = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer_view = types.intern(Type::ArrayView { element: u8_type });
    let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    builder
        .add_root("absolute_pointer", pointer, Value::AbsolutePointer {
            address: BigInt::from(u64::MAX),
        })
        .unwrap();
    builder
        .add_root(
            "absolute_pointer_view",
            pointer_view,
            Value::ArrayDescriptor {
                ty: pointer_view,
                data: Box::new(Value::AbsolutePointer {
                    address: BigInt::from(8192u64),
                }),
                count: BigInt::from(1),
                capacity: None,
                allocator: None,
                backing_tail: None,
            },
        )
        .unwrap();
    builder
        .add_root("absolute_procedure", procedure, Value::AbsolutePointer {
            address: BigInt::from(1u8),
        })
        .unwrap();
    builder
        .add_root(
            "nested_absolute_pointer",
            pointer_box,
            Value::Aggregate(crate::AggregateValue {
                ty: pointer_box,
                fields: BTreeMap::from([(
                    AggregateKey::Member("address".into()),
                    Value::AbsolutePointer {
                        address: BigInt::from(4096u64),
                    },
                )]),
            }),
        )
        .unwrap();

    let image = builder.build().unwrap();
    assert!(image.relocations.is_empty());
    let pointer_root = image
        .roots
        .iter()
        .find(|root| root.symbol == "absolute_pointer")
        .unwrap();
    let procedure_root = image
        .roots
        .iter()
        .find(|root| root.symbol == "absolute_procedure")
        .unwrap();
    assert_eq!(
        &image.bytes[pointer_root.offset as usize..pointer_root.offset as usize + 8],
        &u64::MAX.to_le_bytes()
    );
    assert_eq!(
        &image.bytes[procedure_root.offset as usize..procedure_root.offset as usize + 8],
        &1u64.to_le_bytes()
    );
    let nested_root = image
        .roots
        .iter()
        .find(|root| root.symbol == "nested_absolute_pointer")
        .unwrap();
    assert_eq!(
        &image.bytes[nested_root.offset as usize..nested_root.offset as usize + 8],
        &4096u64.to_le_bytes()
    );
    let view_root = image
        .roots
        .iter()
        .find(|root| root.symbol == "absolute_pointer_view")
        .unwrap();
    let data_offset =
        jai_semantic_model::descriptor_field_offset(&TargetSpec::linux_x86_64(), "data").unwrap();
    let view_data_offset = (view_root.offset + data_offset) as usize;
    assert_eq!(
        &image.bytes[view_data_offset..view_data_offset + 8],
        &8192u64.to_le_bytes()
    );
}
