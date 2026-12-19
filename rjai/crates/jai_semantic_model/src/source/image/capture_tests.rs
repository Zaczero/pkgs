//! Ownership and allocation guarantees of immutable source images.
use std::sync::Arc;

use jai_test_allocator::{AllocationCounts, CountingAllocator, observe_thread};

use crate::*;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new();
fn fixture(
    owner: &SemanticStoreOwner,
    name: &str,
    field: &str,
    primitive: PrimitiveType,
) -> LiveSemanticSource {
    let scalar = owner.intern_type(Type::Primitive(primitive));
    let (_, ty) = test_fixtures::struct_record(
        owner,
        name,
        vec![(field.into(), crate::default_field(scalar), vec![])],
        true,
    );
    let mut source = test_fixtures::source_projection(owner, None, TargetSpec::linux_x86_64());
    source.edit().declarations.push(SemanticDeclaration {
        compiler_abi_birth: None,
        id: SemanticDeclId(0),
        owner: None,
        name: name.into(),
        kind: SemanticDeclKind::Aggregate(AggregateKind::Struct),
        span: jai_base::TextRange::new(0, name.len()),
        ty: Some(ty),
        value: None,
        constant_origin: None,
    });
    source
}
#[test]
fn captured_declaration_records_keep_their_revision_after_owner_replacement_and_drop() {
    let owner = SemanticStoreOwner::new();
    let live = fixture(&owner, "Original", "retained", PrimitiveType::S32);
    let image = live.snapshot().expect("capture valid source");
    let declaration = image
        .declarations
        .iter()
        .find(|d| d.name == "Original")
        .unwrap();
    let ty = declaration.ty.unwrap();
    let selected = image.aggregate_for_declaration(declaration.id).unwrap();
    let records = owner.records();
    records.aggregate_record(selected.id).unwrap();
    let mut replacement = selected.as_ref().clone();
    let mut fields = replacement.template_fields().unwrap().members().to_vec();
    fields[0].name = "changed".into();
    let mut product = MemberProductBuilder::new();
    for field in fields {
        product.push(field).unwrap();
    }
    replacement.set_template_fields(product.finish());
    owner
        .aggregates_mut()
        .restore(selected.id, Arc::new(replacement));
    drop(records);
    drop(live);
    drop(owner);

    let ((aggregate, name), allocations) = observe_thread(|| {
        let records = image.image_records();
        (
            records.aggregate_record(selected.id).unwrap(),
            records.type_record(ty).unwrap(),
        )
    });
    assert_eq!(allocations, AllocationCounts::default());
    assert!(Arc::ptr_eq(&aggregate, &selected));
    assert!(
        matches!(name.as_ref(), Type::Aggregate { definition, .. } if *definition == selected.id)
    );
    let from_declaration = image.aggregate_for_declaration(declaration.id).unwrap();
    assert!(Arc::ptr_eq(&from_declaration, &selected));
    assert_eq!(
        from_declaration.template_fields().unwrap().members()[0].name,
        "retained"
    );
    assert_eq!(
        type_to_string_with_image_records(&image.image_records(), ty).as_deref(),
        Some("Original")
    );
}

#[test]
fn source_images_distinguish_selections_on_the_same_owner() {
    let owner = SemanticStoreOwner::new();
    let first = fixture(&owner, "First", "a", PrimitiveType::S32);
    let second = fixture(&owner, "Second", "b", PrimitiveType::S64);
    let first_image = first.snapshot().unwrap();
    let second_image = second.snapshot().unwrap();
    assert!(first_image.same_selection(&first_image.clone()));
    assert!(!first_image.same_selection(&second_image));
    assert_eq!(first_image.declarations[0].name, "First");
    assert_eq!(second_image.declarations[0].name, "Second");
}
