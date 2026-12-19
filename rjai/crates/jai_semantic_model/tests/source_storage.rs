// Inspecting the recursive semantic image's auto traits exceeds rustc's default limit.
#![recursion_limit = "256"]

use std::sync::Arc;

use jai_semantic_model::{
    ConstantValue, PrimitiveType, SemanticStoreOwner, Type, type_to_string_with_image_records,
};
use jai_test_allocator::{AllocationCounts, CountingAllocator, observe_thread};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();

#[test]
fn immutable_construction_reads_nested_helpers_after_producer_drop_without_allocating_pins() {
    let owner = SemanticStoreOwner::new();
    let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
    let base = Arc::new(owner.snapshot());
    let mut construction = owner.construction_for_image(Arc::clone(&base)).unwrap();
    let pointer = construction.intern_type(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let nested = construction.intern_type(Type::FixedArray {
        element: pointer,
        length: 3,
    });
    let leaf = construction.intern_constant(ConstantValue::Integer(73.into()));
    let array = construction.intern_type(Type::FixedArray {
        element: s32,
        length: 1,
    });
    let parent = construction.intern_constant(ConstantValue::ArrayStorage {
        ty: array,
        fields: vec![(Some("0".into()), leaf)],
        trailing_bytes: Vec::new(),
    });
    let selected_type = construction.type_record(nested).unwrap();
    let selected_constant = construction.constant_record(parent).unwrap();
    let sealed = construction.seal().unwrap();
    drop(owner);

    assert!(base.image_records().type_record(pointer).is_none());
    assert!(base.image_records().type_record(nested).is_none());
    assert!(base.image_records().constant_record(parent).is_none());
    let ((ty, value, child), allocations) = observe_thread(|| {
        let records = sealed.image_records();
        let ty = records.type_record(nested).unwrap();
        let value = records.constant_record(parent).unwrap();
        let ConstantValue::ArrayStorage { fields, .. } = value.as_ref() else {
            panic!("captured array constant");
        };
        let child = records.constant_record(fields[0].1).unwrap();
        (ty, value, child)
    });
    assert_eq!(allocations, AllocationCounts::default());
    assert!(Arc::ptr_eq(&ty, &selected_type));
    assert!(Arc::ptr_eq(&value, &selected_constant));
    assert_eq!(child.as_ref(), &ConstantValue::Integer(73.into()));
    assert_eq!(
        type_to_string_with_image_records(&sealed.image_records(), nested).as_deref(),
        Some("[3] *s32")
    );
}

#[test]
fn interner_snapshot_cost_does_not_scale_with_the_number_of_values() {
    fn capture_allocations(entries: u64) -> AllocationCounts {
        let owner = SemanticStoreOwner::new();
        let element = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        for length in 0..entries {
            owner.intern_type(Type::FixedArray { element, length });
            owner.intern_constant(ConstantValue::Integer(length.into()));
        }
        let (image, counts) = observe_thread(|| owner.snapshot());
        let ty = Type::FixedArray {
            element,
            length: entries,
        };
        let val = ConstantValue::Integer(entries.into());
        let new_ty = owner.intern_type(ty.clone());
        let new_val = owner.intern_constant(val.clone());
        assert!(image.types().find(&ty).is_none());
        assert!(image.constants().find(&val).is_none());
        assert!(image.types().get(new_ty).is_none());
        assert!(image.constants().get(new_val).is_none());
        counts
    }
    assert_eq!(capture_allocations(128), capture_allocations(4096));
}

#[test]
fn builder_rollback_does_not_discard_live_value_records() {
    use jai_semantic_model::SemanticStoresBuilder;
    let owner = SemanticStoreOwner::new();
    let inherited = ConstantValue::Integer(19.into());
    let inherited_id = owner.intern_constant(inherited.clone());
    let base = Arc::new(owner.snapshot());
    let mut builder = SemanticStoresBuilder::from_image(Arc::clone(&base));
    let checkpoint = builder.checkpoint_value_records();
    assert_eq!(builder.constants.intern(inherited), inherited_id);
    let element = base
        .types()
        .find(&Type::Primitive(PrimitiveType::S32))
        .unwrap();
    let detached_ty = Type::FixedArray {
        element,
        length: 42,
    };
    let live_ty = Type::FixedArray {
        element,
        length: 17,
    };
    let detached_const = ConstantValue::Integer(42.into());
    let live_const = ConstantValue::Integer(17.into());
    let private_type_slot = builder.construction().intern_type(detached_ty.clone());
    let private_const_slot = builder
        .construction()
        .intern_constant(detached_const.clone());
    let live_type_slot = owner.intern_type(live_ty.clone());
    let live_const_slot = owner.intern_constant(live_const.clone());
    assert!(private_type_slot.is_private() && private_const_slot.is_private());
    assert!(!live_type_slot.is_private() && !live_const_slot.is_private());
    assert!(owner.current_type(private_type_slot).is_none());
    assert!(owner.current_constant(private_const_slot).is_none());
    assert!(builder.types.get(live_type_slot).is_none());
    assert!(builder.constants.get(live_const_slot).is_none());
    assert_eq!(builder.types.len(), base.types().len() + 1);
    assert_eq!(builder.constants.len(), base.constants().len() + 1);
    builder.rollback_value_records(checkpoint);
    assert!(builder.types.find(&detached_ty).is_none());
    assert!(builder.constants.find(&detached_const).is_none());
    assert_eq!(owner.types().get(live_type_slot), Some(&live_ty));
    assert_eq!(owner.constants().get(live_const_slot), Some(&live_const));
    assert_eq!(builder.types.intern(detached_ty), private_type_slot);
    assert_eq!(builder.constants.intern(detached_const), private_const_slot);
}

#[test]
#[should_panic(expected = "foreign builder checkpoint")]
fn builder_rollback_refuses_another_builders_checkpoint() {
    let owner = SemanticStoreOwner::new();
    let image = owner.snapshot();
    let checkpoint = image.builder().checkpoint_value_records();
    image.builder().rollback_value_records(checkpoint);
}

#[test]
fn a_live_writer_can_decode_literals_without_lending_interner_mutation() {
    let owner = SemanticStoreOwner::new();
    let existing = owner.intern_constant(ConstantValue::Integer(42.into()));
    let snapshot = owner.snapshot();
    let (observed, diagnostics) =
        jai_semantic_model::parse_constant(b"0x2a", &mut owner.constants_mut());
    assert!(diagnostics.is_empty());
    assert_eq!(observed, existing);
    let (appended, diagnostics) =
        jai_semantic_model::parse_constant(b"-7", &mut owner.constants_mut());
    assert!(diagnostics.is_empty());
    assert_eq!(
        owner.constants().get(appended),
        Some(&ConstantValue::Integer((-7).into()))
    );
    assert!(snapshot.constants().get(appended).is_none());
}
