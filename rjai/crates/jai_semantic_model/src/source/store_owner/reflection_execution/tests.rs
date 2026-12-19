use super::*;

#[test]
fn reflection_supplies_an_absent_record_but_refuses_a_same_id_conflict() {
    let owner = SemanticStoreOwner::new();
    let absent = owner.snapshot();
    let mut draft = owner
        .reserve_aggregate(crate::AggregateKey {
            kind: crate::AggregateKind::Struct,
            qualified_name: "Subject".into(),
            source_fingerprint: 29,
        })
        .unwrap();
    let id = draft.id();
    crate::test_support::complete_empty_member_products(draft.definition_mut());
    draft.definition_mut().source_complete = true;
    draft.publish(owner.records().input_receipt()).unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let full = owner.snapshot();
    let source = full.image_records().type_reference(ty).unwrap();
    let issuer = owner
        .construction()
        .type_receipt_with_constants(ty, [], [])
        .unwrap();
    let original = full.image_records().aggregate_record(id).unwrap();

    let image = owner
        .construction_for_image(Arc::new(absent))
        .unwrap()
        .seal()
        .unwrap();
    let caller = image.image_records();
    let mut inputs = ReflectionExecutionInputs::new(&caller);
    inputs.select(source, &issuer, true).unwrap();
    assert!(Arc::ptr_eq(
        &inputs.aggregate_record(id).unwrap(),
        &original
    ));
    let prefix = caller.selected_values([], []).unwrap();
    let receipt = inputs.into_receipt().unwrap();
    let (joined, _) = image
        .extend_selected(&owner, &prefix, [], [&receipt])
        .unwrap();
    assert!(Arc::ptr_eq(
        &joined.image_records().aggregate_record(id).unwrap(),
        &original
    ));

    let mut conflicting = full;
    let mut different = original.as_ref().clone();
    different.notes.push("independent selection".into());
    Arc::make_mut(&mut conflicting.stores).aggregates = AggregateStore::from_selected_records(
        [(id, Arc::new(different))].into_iter().collect(),
        conflicting.aggregates(),
    );
    let caller = conflicting.image_records();
    assert!(
        matches!(ReflectionExecutionInputs::new(&caller).select(source, &issuer, true),
        Err(SemanticInputError::ChangedAggregate(actual)) if actual == id)
    );
    let mut descriptive = ReflectionExecutionInputs::new(&caller);
    descriptive.select(source, &issuer, false).unwrap();
    assert!(descriptive.contains_nominal(id));
    assert!(descriptive.aggregate_record(id).is_none());
}

#[test]
fn reached_declaration_transfers_only_its_consumer_value_operands() {
    use crate::{
        AggregateMemberId, AggregateSourceId, SelectedTypeInfoDeclaration,
        TypeInfoAssociatedDeclarationKey, TypeInfoAssociatedDeclarationValue,
        TypeInfoGenerationInputs,
    };
    let owner = SemanticStoreOwner::new();
    let absent = owner.snapshot();
    let scalar = owner.intern_type(Type::Primitive(crate::PrimitiveType::S32));
    let ty = owner.intern_type(Type::FixedArray {
        element: scalar,
        length: 1,
    });
    let child = owner.intern_constant(ConstantValue::Integer(42.into()));
    let value = owner.intern_constant(ConstantValue::Aggregate {
        ty,
        fields: vec![(None, child)],
    });
    let other = owner.intern_constant(ConstantValue::Integer(43.into()));
    let selection = |receipt| {
        let range = jai_base::TextRange::new(1, 2);
        let mut inputs = TypeInfoGenerationInputs::default();
        inputs.insert(
            TypeInfoAssociatedDeclarationKey::token(
                AggregateMemberId {
                    source: AggregateSourceId::new(1, range),
                    range,
                    ordinal: 0,
                },
                None,
                None,
            ),
            SelectedTypeInfoDeclaration {
                value: TypeInfoAssociatedDeclarationValue::Constant { ty, value },
                constant_origin: None,
                receipt,
                producer_receipt: None,
                producer_data: None,
            },
        );
        inputs
    };
    let caller = absent.image_records();
    assert!(caller.constant_record(value).is_none());
    let records = owner.records();
    let mut batch = ReflectionExecutionInputs::new(&caller);
    batch
        .select_declaration_operands(&selection(
            records.selected_values([ty], [value, other]).unwrap(),
        ))
        .unwrap();
    for id in [value, child] {
        assert!(Arc::ptr_eq(
            &batch.constant_record(id).unwrap(),
            &records.constant_record(id).unwrap()
        ));
    }
    assert!(batch.constant_record(other).is_none());
    let selected = batch.into_receipt().unwrap();
    let image = owner
        .construction_for_image(Arc::new(absent))
        .unwrap()
        .seal()
        .unwrap();
    let prefix = image.image_records().selected_values([], []).unwrap();
    let (joined, _) = image
        .extend_selected(&owner, &prefix, [], [&selected])
        .unwrap();
    let caller = joined.image_records();
    assert!(Arc::ptr_eq(
        &caller.constant_record(child).unwrap(),
        &records.constant_record(child).unwrap()
    ));
    // Even when the caller owns the right value, a declaration whose consumer
    // did not select it cannot use that value by numeric ID.
    let missing = selection(records.selected_values([ty], [other]).unwrap());
    let result = ReflectionExecutionInputs::new(&caller).select_declaration_operands(&missing);
    assert!(matches!(result, Err(SemanticInputError::MissingConstant(id)) if id == value));
}
