use std::collections::BTreeMap;

use jai_semantic_model::TypeId;
use num_bigint::BigInt;

use super::{AggregateKey, AggregateValue, Value, ValueChild};

#[test]
fn ordinary_children_cover_aggregates_descriptors_and_any_payloads() {
    let aggregate = Value::Aggregate(AggregateValue {
        ty: TypeId(1),
        fields: BTreeMap::from([(
            AggregateKey::Member("answer".into()),
            Value::Integer(37.into()),
        )]),
    });
    let mut children = aggregate.children();
    assert!(matches!(
        children.next(),
        Some(ValueChild::Field {
            key: AggregateKey::Member(name),
            value: Value::Integer(value),
        }) if name == "answer" && value == &BigInt::from(37)
    ));
    assert!(children.next().is_none());
    assert!(children.next().is_none());

    let array = Value::ArrayDescriptor {
        ty: TypeId(2),
        data: Box::new(Value::Integer(41.into())),
        count: 1.into(),
        capacity: Some(3.into()),
        allocator: Some(Box::new(Value::String(b"allocator child".to_vec()))),
        backing_tail: None,
    };
    let mut children = array.children();
    assert!(matches!(
        children.next(),
        Some(ValueChild::ArrayData(Value::Integer(value))) if value == &41.into()
    ));
    assert!(matches!(
        children.next(),
        Some(ValueChild::ArrayAllocator(Value::String(value)))
            if value == b"allocator child"
    ));
    assert!(children.next().is_none());
    assert!(children.next().is_none());

    let view_without_allocator = Value::ArrayDescriptor {
        ty: TypeId(2),
        data: Box::new(Value::Integer(43.into())),
        count: 1.into(),
        capacity: None,
        allocator: None,
        backing_tail: None,
    };
    let mut children = view_without_allocator.children();
    assert!(matches!(
        children.next(),
        Some(ValueChild::ArrayData(Value::Integer(value))) if value == &BigInt::from(43)
    ));
    assert!(children.next().is_none());
    assert!(children.next().is_none());

    let any = Value::Any {
        type_info: super::TypeInfoHandle::image(jai_semantic_model::TypeInfoId::Interned(0)),
        witness: TypeId(3),
        value: Box::new(Value::Integer(53.into())),
    };
    let mut children = any.children();
    assert!(matches!(
        children.next(),
        Some(ValueChild::AnyPayload(Value::Integer(value))) if value == &53.into()
    ));
    assert!(children.next().is_none());
    assert!(children.next().is_none());
}
