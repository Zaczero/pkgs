use super::*;
use crate::{
    AggregateKey, AggregateKind, AggregateStore, PrimitiveType, Type, TypeInterner, UnionTag,
};

#[test]
fn struct_layout_aligns_members_and_arrays() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let array = types.intern(Type::FixedArray {
        element: u8,
        length: 3,
    });
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "S".into(),
        source_fingerprint: 1,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![
        ("bytes".into(), crate::default_field(array), Vec::new()),
        ("value".into(), crate::default_field(u64), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!((layout.size, layout.align), (16, 8));
    assert_eq!(layout.fields[1].offset, 8);
    // catches dropping or swapping declaration identities.
    let identities = aggregates
        .get_finalized(id)
        .unwrap()
        .template_fields()
        .unwrap()
        .members()
        .iter()
        .map(|member| member.identity)
        .collect::<Vec<_>>();
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| field.origin)
            .collect::<Vec<_>>(),
        vec![
            LayoutFieldOrigin::Member(identities[0]),
            LayoutFieldOrigin::Member(identities[1]),
        ]
    );
    let prefix = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "value",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(prefix.origin, LayoutFieldOrigin::Member(identities[1]));
    assert_eq!(prefix.offset, 8);
    assert!(layouts.verify().is_ok());
}

#[test]
fn any_layout_is_a_two_pointer_descriptor() {
    let mut types = TypeInterner::new();
    let any = types.intern(Type::Primitive(PrimitiveType::Any));
    let aggregates = AggregateStore::new();
    let mut layouts = LayoutStore::new();

    let layout = layouts
        .layout_of(&types, &aggregates, any, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();

    assert_eq!((layout.size, layout.align), (16, 8));
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.offset))
            .collect::<Vec<_>>(),
        [("type", 0), ("value_pointer", 8)]
    );
    assert!(
        layout
            .fields
            .iter()
            .all(|field| layouts.identity(field.layout) == Some(&LayoutIdentity::Pointer))
    );
    assert!(layouts.verify().is_ok());
}

#[test]
fn default_float_is_four_bytes_in_struct_layout() {
    let mut types = TypeInterner::new();
    let float = types.intern(Type::Primitive(PrimitiveType::F32));
    let mut aggregate = AggregateStore::new();
    let aggregate_id = aggregate.declare(crate::AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "FloatRecord".into(),
        source_fingerprint: 0,
    });
    let record = types.intern(Type::Aggregate {
        definition: aggregate_id,
        arguments: Vec::new(),
    });
    crate::append_test_field(
        aggregate.get_mut(aggregate_id).unwrap(),
        ("value".into(), crate::default_field(float), Vec::new()),
    );
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &aggregate, record, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!(layout.size, 4);
    assert_eq!(layout.fields[0].offset, 0);
}

#[test]
fn union_layout_exposes_all_members_at_zero_offset() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "U".into(),
        source_fingerprint: 4,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![
        ("small".into(), crate::default_field(u8), Vec::new()),
        ("large".into(), crate::default_field(u64), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!((layout.size, layout.align), (8, 8));
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        vec!["small", "large"]
    );
    assert!(layout.fields.iter().all(|field| field.offset == 0));
    assert!(layouts.verify().is_ok());
}

#[test]
fn overlay_layout_keeps_source_aliases_but_selects_primary_storage() {
    let mut types = TypeInterner::new();
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let view = types.intern(Type::FixedArray {
        element: u32,
        length: 2,
    });
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "OverlayRecord".into(),
        source_fingerprint: 7,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("left".into(), crate::default_field(u32), Vec::new()),
        ("right".into(), crate::default_field(u32), Vec::new()),
        ("row".into(), crate::default_field(view), Vec::new()),
    ]);
    assert!(definition.has_independent_struct_field_storage());
    definition.update_test_field("row", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(0),
                overlay: true,
            },
        };
    });
    let fields = definition.field_records().unwrap();
    assert!(matches!(
        fields.get(0).unwrap().layout().placement,
        crate::AggregateMemberPlacement::Absent
    ));
    // The later write can cover the plain anchor and the next direct field.
    assert!(!definition.has_independent_struct_field_storage());
    let mut layouts = LayoutStore::new();
    let layout_id = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout_id).unwrap();
    assert_eq!((layout.size, layout.align), (8, 4));
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.offset))
            .collect::<Vec<_>>(),
        vec![("left", 0), ("right", 4), ("row", 0)]
    );
    assert_eq!(
        layout
            .physical_fields()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        vec!["left", "right"]
    );
    assert!(
        matches!(&layout.fields[0].role, LayoutFieldRole::Physical { overlay_group: Some(group) } if group.anchor == "left" && group.offset == 0 && group.size == 8)
    );
    assert!(
        matches!(&layout.fields[1].role, LayoutFieldRole::Physical { overlay_group: Some(group) } if group.anchor == "left" && group.offset == 0 && group.size == 8)
    );
    assert!(
        matches!(&layout.fields[2].role, LayoutFieldRole::OverlayAlias { overlay_group: group, backing: super::OverlayBacking::Typed } if group.anchor == "left" && group.offset == 0 && group.size == 8)
    );
    let anchor = layout.fields[0].role.overlay_group().unwrap();
    assert!(
        layout
            .fields
            .iter()
            .all(|field| std::ptr::eq(anchor, field.role.overlay_group().unwrap()))
    );
    // aliases retain their own identity, not the anchor's.
    let identities = aggregates
        .get_finalized(id)
        .unwrap()
        .template_fields()
        .unwrap()
        .members()
        .iter()
        .map(|member| member.identity)
        .collect::<Vec<_>>();
    assert_eq!(
        layout.fields[0].origin,
        LayoutFieldOrigin::Member(identities[0])
    );
    assert_eq!(
        layout.fields[1].origin,
        LayoutFieldOrigin::Member(identities[1])
    );
    assert_eq!(
        layout.fields[2].origin,
        LayoutFieldOrigin::Member(identities[2])
    );
    assert!(layouts.verify().is_ok());
}

#[test]
fn overlay_inference_counts_distinct_covering_anchors() {
    let mut types = TypeInterner::new();
    let half = types.intern(Type::Primitive(PrimitiveType::U16));
    let word = types.intern(Type::Primitive(PrimitiveType::U32));
    let pair = types.intern(Type::FixedArray {
        element: word,
        length: 2,
    });
    let row = types.intern(Type::FixedArray {
        element: word,
        length: 4,
    });
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "IntersectingViews".into(),
        source_fingerprint: 12,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("a".into(), crate::default_field(word), Vec::new()),
        ("b".into(), crate::default_field(word), Vec::new()),
        ("both".into(), crate::default_field(word), Vec::new()),
        ("only_a".into(), crate::default_field(word), Vec::new()),
        ("middle".into(), crate::default_field(pair), Vec::new()),
        ("all".into(), crate::default_field(row), Vec::new()),
        ("also_all".into(), crate::default_field(row), Vec::new()),
        ("lo".into(), crate::default_field(half), Vec::new()),
        ("hi".into(), crate::default_field(half), Vec::new()),
    ]);
    definition.update_test_field("lo", |field| {
        field.layout.placement = crate::AggregateMemberPlacement::ResolvedSemantic {
            path: crate::AggregateMemberPath::direct(0),
            overlay: false,
        };
    });
    for (name, owner) in [("middle", 1), ("all", 0), ("also_all", 0)] {
        definition.update_test_field(name, |field| {
            field.layout.placement = crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(owner),
                overlay: true,
            };
        });
    }
    let mut layouts = LayoutStore::new();
    let target = TargetSpec::linux_x86_64();
    let layout_id = layouts
        .layout_of(&types, &aggregates, aggregate, &target)
        .unwrap();
    let fields = &layouts.get(layout_id).unwrap().fields;
    let group = |index: usize| fields[index].role.overlay_group();
    assert_eq!(group(1).unwrap().anchor, "b");
    assert_eq!(group(1).unwrap().size, 8);
    assert!(group(2).is_none());
    // After rewinding to a, hi ends before the alias anchored at b starts.
    assert_eq!(fields[8].offset, 2);
    assert_eq!(group(8).unwrap().anchor, "a");
    for (field, anchor) in [(3, 0), (4, 1), (5, 0), (6, 0)] {
        assert!(std::ptr::eq(group(field).unwrap(), group(anchor).unwrap()));
    }
    assert_eq!(group(0).unwrap().size, 16);
    let prefix = layouts
        .member_layout_of(&types, &aggregates, aggregate, "only_a", &target)
        .unwrap();
    assert!(prefix.role.overlay_group().is_none());
}

#[test]
fn place_group_span_includes_its_larger_anchor() {
    let mut types = TypeInterner::new();
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "LargePlaceAnchor".into(),
        source_fingerprint: 9,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("anchor".into(), crate::default_field(u64), Vec::new()),
        ("placed".into(), crate::default_field(u32), Vec::new()),
    ]);
    definition.update_test_field("placed", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(0),
                overlay: false,
            },
        };
    });
    assert!(!definition.has_independent_struct_field_storage());
    let mut layouts = LayoutStore::new();
    let layout_id = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout_id).unwrap();
    assert!(layout.fields.iter().all(|field| matches!(&field.role, LayoutFieldRole::Physical { overlay_group: Some(group) } if group.anchor == "anchor" && group.offset == 0 && group.size == 8)));
    assert!(layouts.verify().is_ok());
}

#[test]
fn overlay_layout_rejects_an_alias_larger_than_primary_storage() {
    let mut types = TypeInterner::new();
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let view = types.intern(Type::FixedArray {
        element: u32,
        length: 2,
    });
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "ShortOverlay".into(),
        source_fingerprint: 8,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("value".into(), crate::default_field(u32), Vec::new()),
        ("row".into(), crate::default_field(view), Vec::new()),
    ]);
    definition.update_test_field("row", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(0),
                overlay: true,
            },
        };
    });
    let mut layouts = LayoutStore::new();
    assert!(
        matches!(layouts.layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64()), Err(error) if matches!(error.root_cause(), LayoutError::OverlayOutOfBounds { member, storage_size: 4, .. } if member == "row"))
    );
}

#[test]
fn layout_rejects_an_unresolved_authored_placement() {
    let mut types = TypeInterner::new();
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "SeededOverlay".into(),
        source_fingerprint: 9,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("value".into(), crate::default_field(u32), Vec::new()),
        ("row".into(), crate::default_field(u32), Vec::new()),
    ]);
    definition.update_test_field("row", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::Authored(crate::SourceAggregateLayout {
                range: jai_base::TextRange::new(0, 1),
                value_range: None,
                anchor: Some(crate::SourceAggregateMemberPath {
                    owner: Some(0),
                    members: Vec::new(),
                }),
                anchor_declaration: None,
                overlay: true,
            }),
        };
    });
    let mut layouts = LayoutStore::new();
    let error = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap_err();
    assert!(matches!(
        error.failure(&types, &aggregates, aggregate).cause,
        LayoutFailureCause::UnresolvedPlacement { member } if member == "row"
    ));
}

#[test]
fn resizable_array_layout_publishes_the_descriptor_fields() {
    let mut types = TypeInterner::new();
    let element = types.intern(Type::Primitive(PrimitiveType::S32));
    let array = types.intern(Type::ResizableArray { element });
    let aggregates = AggregateStore::new();
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &aggregates, array, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!(layout.size, 40);
    assert_eq!(
        layout
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.offset))
            .collect::<Vec<_>>(),
        vec![
            ("count", 0),
            ("data", 8),
            ("allocated", 16),
            ("allocator", 24)
        ]
    );
    assert!(layouts.verify().is_ok());
}

#[test]
fn member_layout_can_project_a_valid_prefix_of_an_incomplete_struct() {
    let mut types = TypeInterner::new();
    let value = types.intern(Type::Primitive(PrimitiveType::U32));
    let broken = types.intern(Type::Error);
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Context".into(),
        source_fingerprint: 1,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![
        ("value".into(), crate::default_field(value), Vec::new()),
        ("broken".into(), crate::default_field(broken), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    assert!(
        layouts
            .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
            .is_err()
    );
    let field = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "value",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(field.offset, 0);
    assert_eq!(layouts.get(field.layout).unwrap().size, 4);
    assert!(
        layouts
            .member_layout_of(
                &types,
                &aggregates,
                aggregate,
                "broken",
                &TargetSpec::linux_x86_64()
            )
            .is_err()
    );
}

#[test]
fn physical_descriptor_fields_ignore_interner_provider_order() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let pointer_a = types.intern(Type::Pointer {
        pointee: u8,
        typed: true,
    });
    let pointer_b = types.intern(Type::Pointer {
        pointee: u64,
        typed: true,
    });
    let array = types.intern(Type::ResizableArray { element: u8 });
    let mut aggregates = AggregateStore::new();
    let allocator_a_id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Allocator_1".into(),
        source_fingerprint: 1,
    });
    let allocator_b_id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Allocator_2".into(),
        source_fingerprint: 2,
    });
    let allocator_a = types.intern(Type::Aggregate {
        definition: allocator_a_id,
        arguments: Vec::new(),
    });
    let allocator_b = types.intern(Type::Aggregate {
        definition: allocator_b_id,
        arguments: vec![crate::AggregateArgument::Type(u64)],
    });
    for (id, ty) in [(allocator_a_id, allocator_a), (allocator_b_id, allocator_b)] {
        crate::append_test_field(
            aggregates.get_mut(id).unwrap(),
            ("value".into(), crate::default_field(ty), Vec::new()),
        );
    }
    let mut layouts = LayoutStore::new();
    let root = layouts
        .layout_of(&types, &aggregates, array, &TargetSpec::linux_x86_64())
        .unwrap();
    let root_layout = layouts.get(root).unwrap();
    assert_eq!(layouts.type_of(root), Some(array));
    assert!(matches!(
        layouts.identity(root_layout.fields[0].layout),
        Some(LayoutIdentity::TargetInteger)
    ));
    assert!(matches!(
        layouts.identity(root_layout.fields[1].layout),
        Some(LayoutIdentity::Pointer)
    ));
    assert!(matches!(
        layouts.identity(root_layout.fields[3].layout),
        Some(LayoutIdentity::PhysicalAggregate(
            PhysicalAggregateKind::Allocator
        ))
    ));
    assert!(
        root_layout
            .fields
            .iter()
            .all(|field| layouts.type_of(field.layout).is_none()),
        "physical leaves must not reverse-map to an arbitrary source provider"
    );
    assert_ne!(pointer_a, pointer_b);
    assert_ne!(allocator_a, allocator_b);
    assert!(layouts.verify().is_ok());
}

#[test]
fn tagged_union_layout_separates_tag_from_payload() {
    let mut types = TypeInterner::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Tagged".into(),
        source_fingerprint: 5,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.union_tag = Some(UnionTag {
        name: "kind".into(),
        ty: tag_ty,
        default: None.into(),
        inferred: false,
    });
    definition.publish_test_fields(vec![
        ("small".into(), crate::default_field(u8), Vec::new()),
        ("large".into(), crate::default_field(u64), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let layout = layouts.get(layout).unwrap();
    assert_eq!((layout.size, layout.align), (16, 8));
    assert_eq!(layout.fields[0].name, "kind");
    assert_eq!(layout.fields[0].offset, 0);
    assert!(layout.fields[1..].iter().all(|field| field.offset == 8));
    // the tag is not payload ordinal zero.
    let identities = aggregates
        .get_finalized(id)
        .unwrap()
        .template_fields()
        .unwrap()
        .members()
        .iter()
        .map(|member| member.identity)
        .collect::<Vec<_>>();
    assert_eq!(layout.fields[0].origin, LayoutFieldOrigin::UnionTag(id));
    assert_eq!(
        layout.fields[1].origin,
        LayoutFieldOrigin::Member(identities[0])
    );
    assert_eq!(
        layout.fields[2].origin,
        LayoutFieldOrigin::Member(identities[1])
    );
}

#[test]
fn member_layout_of_tagged_union_uses_full_overlay() {
    let mut types = TypeInterner::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u16 = types.intern(Type::Primitive(PrimitiveType::U16));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Payload".into(),
        source_fingerprint: 11,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.union_tag = Some(UnionTag {
        name: "tag".into(),
        ty: tag_ty,
        default: None.into(),
        inferred: false,
    });
    definition.publish_test_fields(vec![
        ("first".into(), crate::default_field(u8), Vec::new()),
        ("second".into(), crate::default_field(u16), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let tag = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "tag",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let first = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "first",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let second = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "second",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(tag.offset, 0);
    assert_eq!(layouts.get(tag.layout).unwrap().size, 1);
    assert_eq!(first.offset, 2);
    assert_eq!(second.offset, 2);
    assert_eq!(layouts.get(second.layout).unwrap().size, 2);
    let union = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    let union = layouts.get(union).unwrap();
    assert_eq!((union.size, union.align), (4, 2));
    assert!(
        layouts
            .member_layout_of(
                &types,
                &aggregates,
                aggregate,
                "missing",
                &TargetSpec::linux_x86_64()
            )
            .is_err()
    );
}

#[test]
fn member_layout_of_untagged_union_overlaps_at_zero() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Overlap".into(),
        source_fingerprint: 12,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![
        ("small".into(), crate::default_field(u8), Vec::new()),
        ("large".into(), crate::default_field(u64), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let small = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "small",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let large = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "large",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(small.offset, 0);
    assert_eq!(large.offset, 0);
    assert_eq!(layouts.get(large.layout).unwrap().size, 8);
}

#[test]
fn member_layout_of_tagged_union_uses_widest_payload_alignment() {
    let mut types = TypeInterner::new();
    let tag_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Wide".into(),
        source_fingerprint: 13,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.union_tag = Some(UnionTag {
        name: "kind".into(),
        ty: tag_ty,
        default: None.into(),
        inferred: false,
    });
    definition.publish_test_fields(vec![
        ("small".into(), crate::default_field(u8), Vec::new()),
        ("large".into(), crate::default_field(u64), Vec::new()),
    ]);
    let mut layouts = LayoutStore::new();
    let kind = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "kind",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let small = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "small",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let large = layouts
        .member_layout_of(
            &types,
            &aggregates,
            aggregate,
            "large",
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(kind.offset, 0);
    assert_eq!(small.offset, 8);
    assert_eq!(large.offset, 8);
    let union = layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .unwrap();
    assert_eq!(
        (
            layouts.get(union).unwrap().size,
            layouts.get(union).unwrap().align
        ),
        (16, 8)
    );
}

#[test]
fn direct_recursion_is_rejected_but_pointer_recursion_is_legal() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Node".into(),
        source_fingerprint: 2,
    });
    let node = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let pointer = types.intern(Type::Pointer {
        pointee: node,
        typed: true,
    });
    aggregates.get_mut(id).unwrap().publish_test_fields(vec![(
        "next".into(),
        crate::default_field(pointer),
        Vec::new(),
    )]);
    let mut layouts = LayoutStore::new();
    assert!(
        layouts
            .layout_of(&types, &aggregates, node, &TargetSpec::linux_x86_64())
            .is_ok()
    );
    let bad_id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Bad".into(),
        source_fingerprint: 3,
    });
    let bad = types.intern(Type::Aggregate {
        definition: bad_id,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(bad_id)
        .unwrap()
        .publish_test_fields(vec![("self".into(), crate::default_field(bad), Vec::new())]);
    assert!(matches!(
        layouts.layout_of(&types, &aggregates, bad, &TargetSpec::linux_x86_64()),
        Err(error) if matches!(error.root_cause(), LayoutError::RecursiveType(recursive) if *recursive == bad)
    ));
}

#[test]
fn layout_rejects_an_unbounded_type_id_chain_before_recursing() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let mut type_id = types.intern(Type::Primitive(PrimitiveType::U8));
        for _ in 0..crate::MAX_TYPE_NESTING {
            type_id = types.intern(Type::FixedArray {
                element: type_id,
                length: 1,
            });
        }
        let mut layouts = LayoutStore::new();
        let too_deep = types.intern(Type::FixedArray {
            element: type_id,
            length: 1,
        });
        let aggregates = AggregateStore::new();
        layouts
            .layout_of(&types, &aggregates, type_id, &TargetSpec::linux_x86_64())
            .unwrap();
        // A warm child must not bypass the limit at a deeper use site.
        assert!(
            matches!(layouts.layout_of(&types, &aggregates, too_deep, &TargetSpec::linux_x86_64()), Err(error) if matches!(error.root_cause(), LayoutError::TypeNestingLimit))
        );
    });
}

#[test]
fn rejects_invalid_target_alignment_before_layout() {
    let invalid = TargetSpec::linux_x86_64()
        .layout()
        .with_pointer_layout(8, 3);
    assert!(
        TargetSpec::with_layout(crate::Target::LinuxX64, invalid)
            .unwrap_err()
            .contains("alignment")
    );
}

#[test]
fn synthetic_target_layout_preserves_i128_alignment() {
    let target = TargetSpec::with_layout(
        crate::Target::LinuxX64,
        TargetSpec::linux_x86_64().layout().with_i128_align(8),
    )
    .unwrap();
    let mut types = TypeInterner::new();
    let i128_type = types.intern(Type::Primitive(PrimitiveType::S128));
    let mut layouts = LayoutStore::new();
    let layout = layouts
        .layout_of(&types, &AggregateStore::new(), i128_type, &target)
        .unwrap();
    assert_eq!(layouts.get(layout).unwrap().size, 16);
    assert_eq!(layouts.get(layout).unwrap().align, 8);
}

#[test]
fn rejects_misaligned_manual_placement_without_packed_mode() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let mut aggregates = AggregateStore::new();
    let id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Manual".into(),
        source_fingerprint: 6,
    });
    let aggregate = types.intern(Type::Aggregate {
        definition: id,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(id).unwrap();
    definition.publish_test_fields(vec![
        ("first".into(), crate::default_field(u8), Vec::new()),
        ("anchor".into(), crate::default_field(u8), Vec::new()),
        ("value".into(), crate::default_field(u32), Vec::new()),
    ]);
    definition.update_test_field("anchor", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: Some(2),
            placement: crate::AggregateMemberPlacement::Absent,
        };
    });
    definition.update_test_field("value", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: None,
            placement: crate::AggregateMemberPlacement::ResolvedSemantic {
                path: crate::AggregateMemberPath::direct(1),
                overlay: false,
            },
        };
    });
    let mut layouts = LayoutStore::new();
    let result = layouts.layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64());
    assert!(
        matches!(result, Err(error) if matches!(error.root_cause(), LayoutError::MisalignedPlacement { member, offset: 2, alignment: 4 } if member == "value"))
    );

    aggregates
        .get_mut(id)
        .unwrap()
        .update_test_field("anchor", |field| {
            field.layout = crate::AggregateMemberLayout {
                alignment: Some(4),
                placement: crate::AggregateMemberPlacement::Absent,
            };
        });
    let mut aligned_layouts = LayoutStore::new();
    let aligned = aligned_layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .expect("an aligned manual placement should succeed");
    assert_eq!(
        aligned_layouts
            .get(aligned)
            .and_then(|layout| layout.fields.last())
            .map(|field| field.offset),
        Some(4)
    );

    let definition = aggregates.get_mut(id).unwrap();
    definition.no_padding = true;
    definition.update_test_field("anchor", |field| {
        field.layout = crate::AggregateMemberLayout {
            alignment: Some(2),
            placement: crate::AggregateMemberPlacement::Absent,
        };
    });
    let mut packed_layouts = LayoutStore::new();
    let packed = packed_layouts
        .layout_of(&types, &aggregates, aggregate, &TargetSpec::linux_x86_64())
        .expect("packed mode should allow the misaligned manual placement");
    assert_eq!(
        packed_layouts
            .get(packed)
            .and_then(|layout| layout.fields.last())
            .map(|field| field.offset),
        Some(2)
    );
}

#[test]
fn stable_layout_fingerprints_ignore_session_ids_and_track_target() {
    let mut first_types = TypeInterner::new();
    let first_ty = first_types.intern(Type::Primitive(PrimitiveType::U64));
    let mut first_layouts = LayoutStore::new();
    let first_id = first_layouts
        .layout_of(
            &first_types,
            &AggregateStore::new(),
            first_ty,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();

    let mut second_types = TypeInterner::new();
    second_types.intern(Type::Primitive(PrimitiveType::U8));
    let second_ty = second_types.intern(Type::Primitive(PrimitiveType::U64));
    let mut second_layouts = LayoutStore::new();
    let second_id = second_layouts
        .layout_of(
            &second_types,
            &AggregateStore::new(),
            second_ty,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    assert_eq!(
        first_layouts.stable_fingerprint(first_id, &first_types, &AggregateStore::new()),
        second_layouts.stable_fingerprint(second_id, &second_types, &AggregateStore::new())
    );

    let alternate = TargetSpec::with_layout(
        crate::Target::LinuxX64,
        TargetSpec::linux_x86_64()
            .layout()
            .with_pointer_layout(4, 4),
    )
    .unwrap();
    let alternate_id = second_layouts
        .layout_of(&second_types, &AggregateStore::new(), second_ty, &alternate)
        .unwrap();
    assert_ne!(
        second_layouts.stable_fingerprint(second_id, &second_types, &AggregateStore::new()),
        second_layouts.stable_fingerprint(alternate_id, &second_types, &AggregateStore::new())
    );
}

#[test]
fn nominal_pointer_layout_fingerprints_retain_definition_provenance() {
    fn fingerprint(shift_ids: bool, identity: u8) -> crate::SemanticFingerprint {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        if shift_ids {
            types.intern(Type::Primitive(PrimitiveType::U8));
            aggregates.allocate(AggregateKey {
                kind: AggregateKind::Union,
                qualified_name: "Unrelated".into(),
                source_fingerprint: 99,
            });
        }
        let definition = aggregates.allocate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Record".into(),
            source_fingerprint: 7,
        });
        aggregates
            .set_source(
                definition,
                crate::AggregateSourceId::with_identity(
                    7,
                    jai_base::TextRange::new(10, 20),
                    crate::test_support::source_nominal_identity([identity; 32]),
                ),
            )
            .unwrap();
        let record = types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let pointer = types.intern(Type::Pointer {
            pointee: record,
            typed: true,
        });
        let mut layouts = LayoutStore::new();
        let layout = layouts
            .layout_of(&types, &aggregates, pointer, &TargetSpec::linux_x86_64())
            .unwrap();
        layouts
            .stable_fingerprint(layout, &types, &aggregates)
            .expect("a nominal pointer has a provenance-qualified layout identity")
    }
    assert_eq!(fingerprint(false, 42), fingerprint(true, 42));
    assert_ne!(fingerprint(false, 42), fingerprint(true, 43));
}

#[test]
fn repeated_children_compute_one_shape_per_type() {
    let mut types = TypeInterner::new();
    let mut aggregates = AggregateStore::new();
    let mut ty = types.intern(Type::Primitive(PrimitiveType::U8));
    for i in 1..=16 {
        let id = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: format!("Pair{i}"),
            source_fingerprint: i,
        });
        aggregates
            .set_source(
                id,
                crate::AggregateSourceId::with_identity(
                    i,
                    jai_base::TextRange::new(0, 1),
                    crate::test_support::source_nominal_identity([i as u8; 32]),
                ),
            )
            .unwrap();
        aggregates.get_mut(id).unwrap().publish_test_fields(vec![
            ("a".into(), crate::default_field(ty), vec![]),
            ("b".into(), crate::default_field(ty), vec![]),
        ]);
        ty = types.intern(Type::Aggregate {
            definition: id,
            arguments: vec![],
        });
    }
    let mut layouts = LayoutStore::new();
    let root = layouts
        .layout_of(&types, &aggregates, ty, &TargetSpec::linux_x86_64())
        .unwrap();
    assert_eq!(layouts.get(root).unwrap().size, 1 << 16);
    let fingerprint = layouts
        .stable_fingerprint(root, &types, &aggregates)
        .unwrap();
    // Byte-for-byte output of the original tree walk for this ordered DAG.
    assert_eq!(fingerprint.0, [
        0x92, 0xA5, 0x29, 0xD4, 0x5A, 0xDF, 0x53, 0x95, 0x31, 0x96, 0xB6, 0x01, 0xC0, 0xDB, 0x45,
        0x72, 0x1C, 0x6C, 0xF6, 0x45, 0xF1, 0x91, 0xB0, 0xBB, 0x5C, 0x26, 0xE2, 0xF5, 0x5D, 0x87,
        0x8F, 0x62
    ]);
    let hashed = std::cell::Cell::new(0);
    assert_eq!(
        layouts.fingerprint_with(root, &|ty| {
            hashed.set(hashed.get() + 1);
            types.stable_fingerprint_with_aggregates(ty, &aggregates)
        }),
        Some(fingerprint)
    );
    assert_eq!(hashed.get(), 17);
    assert_eq!(layouts.compute_visits, 17);
}

#[test]
fn same_type_id_from_another_graph_cannot_supply_a_layout() {
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    let mut layouts = LayoutStore::new();
    let mut array = |length| {
        let mut types = TypeInterner::new();
        let element = types.intern(Type::Primitive(PrimitiveType::U8));
        let ty = types.intern(Type::FixedArray { element, length });
        (
            ty,
            layouts.layout_of(&types, &aggregates, ty, &target).unwrap(),
        )
    };
    let (a, first) = array(1);
    let (b, second) = array(8);
    assert_eq!(a, b);
    assert_eq!(layouts.get(first).unwrap().size, 1);
    assert_eq!(layouts.get(second).unwrap().size, 8);
}
