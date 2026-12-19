use crate::{
    ByteAddend, ConstantInterner, ConstantStorageBuilder, ConstantValue, PrimitiveType,
    SemanticStoreOwner, TargetSpec, Type, TypeId,
};

#[test]
fn embedded_descriptor_storage_orders_named_fields_by_target_position() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let string = owner.intern_type(Type::Primitive(PrimitiveType::String));
    let integer = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    owner.intern_type(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let pointer = owner.intern_constant(ConstantValue::Null);
    let count = owner.intern_constant(ConstantValue::Integer(37.into()));
    let value = ConstantValue::Aggregate {
        ty: string,
        fields: vec![
            (Some("data".into()), pointer),
            (Some("count".into()), count),
        ],
    };
    let storage =
        crate::aggregate_constant_storage_view(&owner.records(), &target, string, &value).unwrap();
    storage.verify(16, |_, _| Ok(8)).unwrap();
    assert_eq!(
        storage.verify(16, |_, _| Err(crate::ConstantStorageError::MissingValue)),
        Err(crate::ConstantStorageError::MissingValue)
    );
    assert_eq!(
        storage
            .project(0, 8)
            .unwrap()
            .scalar_value(&owner.records(), &target, integer)
            .unwrap(),
        Some(ConstantValue::Integer(37.into())),
    );
}

#[test]
fn descriptor_numeric_regions_project_without_inventing_symbolic_addresses() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let string = owner.intern_type(Type::Primitive(PrimitiveType::String));
    let integer = owner.intern_type(Type::Primitive(PrimitiveType::S64));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    owner.intern_type(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let source = owner.intern_constant(ConstantValue::String(b"retained".to_vec()));
    let records = owner.records();
    let mut builder = ConstantStorageBuilder::zeroed(&records, &target, string).unwrap();
    builder.write(&records, &target, 0, string, source).unwrap();
    let ConstantValue::Storage { storage, .. } = builder.finish() else {
        unreachable!()
    };
    assert_eq!(
        storage
            .project(0, 8)
            .unwrap()
            .scalar_value(&records, &target, integer)
            .unwrap(),
        Some(ConstantValue::Integer(8.into()))
    );
    assert_eq!(
        storage
            .project(8, 8)
            .unwrap()
            .scalar_value(&records, &target, integer)
            .unwrap(),
        None
    );
}

#[test]
fn overlapping_writes_project_the_final_target_bits() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let word = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let original = owner.intern_constant(ConstantValue::Integer(0x0102030405060708u64.into()));
    let replacement = owner.intern_constant(ConstantValue::Integer(90.into()));
    let records = owner.records();
    let mut builder = ConstantStorageBuilder::zeroed(&records, &target, word).unwrap();
    builder.write(&records, &target, 0, word, original).unwrap();
    builder
        .write(&records, &target, 0, byte, replacement)
        .unwrap();
    let ConstantValue::Storage { storage, .. } = builder.finish() else {
        unreachable!()
    };
    assert_eq!(
        storage.scalar_value(&records, &target, word).unwrap(),
        Some(ConstantValue::Integer(0x010203040506075Au64.into()))
    );
    assert_eq!(
        storage
            .project(3, 1)
            .unwrap()
            .scalar_value(&records, &target, byte)
            .unwrap(),
        Some(ConstantValue::Integer(5.into()))
    );
}

#[test]
fn partial_reference_overwrites_retain_symbolic_source_offsets() {
    let owner = SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let void = owner.intern_type(Type::Primitive(PrimitiveType::Void));
    let pointer = owner.intern_type(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
    let source = owner.intern_constant(ConstantValue::DataPointer {
        target: "payload".into(),
        addend: ByteAddend::from_bytes(13.into()),
    });
    let replacement = owner.intern_constant(ConstantValue::Integer(90.into()));
    let records = owner.records();
    let mut builder = ConstantStorageBuilder::zeroed(&records, &target, pointer).unwrap();
    builder
        .write(&records, &target, 0, pointer, source)
        .unwrap();
    builder
        .write(&records, &target, 2, byte, replacement)
        .unwrap();
    let value = builder.finish();
    assert!(value.child_constants().any(|child| child == source));
    let ConstantValue::Storage { storage, .. } = value else {
        unreachable!()
    };
    let surviving = storage
        .pieces()
        .iter()
        .filter(|piece| piece.source() == source)
        .map(|piece| (piece.destination(), piece.source_offset(), piece.size()))
        .collect::<Vec<_>>();
    assert_eq!(surviving, [(0, 0, 2), (3, 3, 5)]);
    let projected = storage.project(4, 2).unwrap();
    let piece = &projected.pieces()[0];
    assert_eq!(
        (
            piece.source(),
            piece.destination(),
            piece.source_offset(),
            piece.size()
        ),
        (source, 0, 4, 2)
    );
    storage.verify(8, |_, _| Ok(8)).unwrap();
}

#[test]
fn array_storage_exposes_ordinary_constant_children_and_nested_procedure_values() {
    let mut constants = ConstantInterner::new();
    let number = constants.intern(ConstantValue::Integer(17.into()));
    let scalar = constants.intern(ConstantValue::Any {
        witness: TypeId(1),
        payload: number,
    });
    let callable = crate::ExecutableCallableIdentity {
        origin: crate::ExecutableCallableOrigin::Declaration {
            provider: crate::ExecutableProviderDeclaration {
                source: crate::ExecutableSourceIdentity {
                    owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                        unit: jai_base::UnitId(2),
                        instance: jai_base::UnitInstanceFingerprint([2; 32]),
                    }),
                    revision: jai_base::SourceRevision(1),
                },
                declaration_slot: 2,
                declaration_fingerprint: [2; 32],
            },
            body_slot: 2,
            body_fingerprint: [2; 32],
        },
        specialization: None,
    };
    let procedure = constants.intern(ConstantValue::Procedure {
        symbol: "increment".into(),
        ty: TypeId(2),
        callable: callable.clone(),
    });
    let callback = constants.intern(ConstantValue::Any {
        witness: TypeId(2),
        payload: procedure,
    });
    let storage = constants.intern(ConstantValue::ArrayStorage {
        ty: TypeId(3),
        fields: vec![(None, scalar), (None, callback)],
        trailing_bytes: vec![0xA5],
    });
    let descriptor = constants.intern(ConstantValue::ArrayDescriptor {
        ty: TypeId(4),
        data: storage,
        count: 2.into(),
        capacity: Some(4.into()),
    });

    assert_eq!(
        constants
            .get(storage)
            .expect("allocation-backed array storage")
            .child_constants()
            .collect::<Vec<_>>(),
        [scalar, callback]
    );
    assert_eq!(
        constants
            .get(descriptor)
            .expect("array descriptor")
            .child_constants()
            .collect::<Vec<_>>(),
        [storage]
    );
    assert_eq!(
        constants
            .procedure_references([descriptor])
            .iter()
            .cloned()
            .collect::<Vec<_>>(),
        vec![crate::ProcedureConstantReference::Procedure(callable)]
    );
    assert_eq!(
        constants
            .get(scalar)
            .expect("Any scalar")
            .child_constants()
            .collect::<Vec<_>>(),
        [number]
    );
}
