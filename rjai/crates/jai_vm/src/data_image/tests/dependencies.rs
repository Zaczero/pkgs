//! The selected root's edges can elect another root without already having its value.
use super::*;

#[test]
fn discovers_cyclic_file_pointers_without_opening_unreached_storage() {
    use std::collections::{HashSet, VecDeque};
    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let pointer = types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let pair = types.intern(Type::FixedArray {
        element: pointer,
        length: 2,
    });
    let aggregates = AggregateStore::new();
    let fresh = || DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let ptr = |target: &str, addend: i64| Value::DataPointer {
        target: target.into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(addend.into()),
    };
    let definition = |name: &str| match name {
        "entry" => (
            pair,
            Value::Aggregate(crate::AggregateValue {
                ty: pair,
                fields: BTreeMap::from([
                    (AggregateKey::Index(0), ptr("table", 0)),
                    (AggregateKey::Index(1), ptr("table", 2)),
                ]),
            }),
        ),
        "table" => (pointer, ptr("entry", 1)),
        _ => panic!("unreferenced definition was demanded: {name}"),
    };
    let mut reached = HashSet::from([String::from("entry")]);
    let mut pending = VecDeque::from([String::from("entry")]);
    let mut emitted = fresh();
    let mut observed = Vec::new();
    while let Some(name) = pending.pop_front() {
        let (ty, value) = definition(&name);
        let mut batch = fresh();
        batch.add_root(&name, ty, value.clone()).unwrap();
        for edge in batch.discover_native_dependencies().unwrap() {
            let DataImageRelocationTarget::Allocation(target) = edge.relocation.target else {
                panic!("file pointer is not callable")
            };
            assert_eq!(edge.allocation, name);
            observed.push((
                name.clone(),
                edge.relocation.offset,
                target.clone(),
                edge.relocation.addend,
            ));
            if reached.insert(target.clone()) {
                pending.push_back(target);
            }
        }
        emitted.add_root(name, ty, value).unwrap();
    }
    assert_eq!(observed, [
        ("entry".into(), 0, "table".into(), 0),
        ("entry".into(), 8, "table".into(), 2),
        ("table".into(), 0, "entry".into(), 1),
    ]);
    let image = emitted.build().unwrap();
    assert_eq!(
        image
            .allocations
            .iter()
            .map(|a| a.symbol.as_str())
            .collect::<Vec<_>>(),
        ["entry", "table"]
    );
    for (edge, (owner, offset, target, addend)) in image.relocations.iter().zip(&observed) {
        let base = image
            .allocations
            .iter()
            .find(|allocation| allocation.symbol == *owner)
            .unwrap()
            .offset;
        assert_eq!(
            (edge.offset, &edge.target, edge.addend),
            (
                base + *offset,
                &DataImageRelocationTarget::Allocation(target.clone()),
                *addend
            )
        );
    }
    assert_eq!(image.relocations.len(), observed.len());
}

#[test]
fn discovered_descriptor_target_does_not_authorize_an_invalid_extent() {
    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let view = types.intern(Type::ArrayView { element: byte });
    let empty = types.intern(Type::FixedArray {
        element: byte,
        length: 0,
    });
    let aggregates = AggregateStore::new();
    let setup = || {
        let mut b = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
        b.add_root("selected", view, Value::ArrayDescriptor {
            ty: view,
            data: Box::new(Value::DataPointer {
                target: "backing".into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            }),
            count: 1.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
        .unwrap();
        b
    };
    let edges = setup().discover_native_dependencies().unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(
        edges[0].relocation.target,
        DataImageRelocationTarget::Allocation("backing".into())
    );
    assert!(
        matches!(setup().build(), Err(DataImageError::InvalidValue {message, ..}) if message.contains("not a data-image allocation"))
    );
    let mut closed = setup();
    closed
        .add_root("backing", empty, Value::RawBytes {
            bytes: Vec::new(),
            relocations: Vec::new(),
        })
        .unwrap();
    assert!(
        matches!(closed.build(), Err(DataImageError::InvalidValue {message, ..}) if message.contains("extent exceeds"))
    );
}

#[test]
fn discovering_a_type_edge_does_not_register_an_ordinary_allocation_as_reflection() {
    let mut types = TypeInterner::new();
    let byte = types.intern(Type::Primitive(PrimitiveType::U8));
    let ty = types.intern(Type::Primitive(PrimitiveType::Type));
    let aggregates = AggregateStore::new();
    let setup = || {
        let mut builder = DataImageBuilder::new(&types, &aggregates, TargetSpec::linux_x86_64());
        builder
            .add_root("handle", ty, Value::DataPointer {
                target: "ordinary".into(),
                addend: jai_semantic_model::ByteAddend::zero(),
            })
            .unwrap();
        builder
    };
    let edges = setup().discover_native_dependencies().unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(
        edges[0].relocation.target,
        DataImageRelocationTarget::Allocation("ordinary".into())
    );
    let mut closed = setup();
    closed
        .add_root("ordinary", byte, Value::Integer(29.into()))
        .unwrap();
    assert!(
        matches!(closed.build(), Err(DataImageError::InvalidValue {message, ..}) if message.contains("not a registered Type_Info root"))
    );
}
