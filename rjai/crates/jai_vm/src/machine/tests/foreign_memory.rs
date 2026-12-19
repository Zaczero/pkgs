use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;

use super::*;

#[test]
fn native_aggregate_marshalling_checks_payload_and_zeros_only_abi_padding() {
    let (fixture, ty, layout) = padded_foreign_fixture(false);
    let signature = jai_ffi::NativeSignature::prepare(
        &fixture.types,
        &fixture.aggregates,
        &fixture.target,
        "padded aggregate",
        &jai_ffi::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![ty],
            result: Some(ty),
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .unwrap();
    let mut value = Representation::<super::super::ReferenceInterpretation>::uninitialized(
        layout.size as usize,
    )
    .unwrap();
    drop(value.write_initialized(0..1, &[19]).unwrap());
    let marshal = |padding| {
        super::super::foreign_values::marshal_aggregate(value.len(), padding, |payload| {
            value.initialized_bytes(payload)
        })
    };
    assert!(matches!(marshal(signature.argument_padding(0)), Err(fault)
        if fault.message == "read of memory that is not initialized"));

    drop(
        value
            .write_initialized(8..16, &42_i64.to_le_bytes())
            .unwrap(),
    );
    let mut expected = [0; 16];
    expected[0] = 19;
    expected[8..].copy_from_slice(&42_i64.to_le_bytes());
    for padding in [signature.argument_padding(0), signature.result_padding()] {
        assert_eq!(
            super::super::foreign_values::marshal_aggregate(value.len(), padding, |payload| {
                value.initialized_bytes(payload)
            })
            .unwrap(),
            expected
        );
    }
}

fn padded_foreign_fixture(with_overlay: bool) -> (Fixture, TypeId, jai_semantic_model::Layout) {
    let mut fixture = Fixture::new();
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let s64_type = fixture.primitive(PrimitiveType::S64);
    let mut fields = vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(u8_type),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(s64_type),
            Vec::new(),
        ),
    ];
    if with_overlay {
        let bytes = fixture.types.intern(Type::FixedArray {
            element: u8_type,
            length: 16,
        });
        let mut alias = jai_semantic_model::test_fixtures::default_field(bytes);
        alias.layout.placement = jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
            path: jai_semantic_model::AggregateMemberPath::direct(0),
            overlay: true,
        };
        fields.push(("bytes".into(), alias, Vec::new()));
    }
    let definition = fixture
        .aggregates
        .allocate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Foreign_Field_Probe".into(),
            source_fingerprint: 0x1022,
        });
    let aggregate = fixture.aggregates.get_mut(definition).unwrap();
    aggregate.publish_test_fields(fields);
    aggregate.source_complete = true;
    let ty = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut layouts = jai_semantic_model::LayoutStore::new();
    let layout = layouts
        .layout_of(&fixture.types, &fixture.aggregates, ty, &fixture.target)
        .unwrap();
    let layout = layouts.get(layout).unwrap().clone();
    (fixture, ty, layout)
}

fn foreign_union_fixture(tagged: bool) -> (Fixture, TypeId, jai_semantic_model::Layout) {
    let mut fixture = Fixture::new();
    let small = fixture.primitive(PrimitiveType::U8);
    let large = fixture.primitive(PrimitiveType::U64);
    let small_tag = fixture.integer(3);
    let large_tag = fixture.integer(9);
    let definition = fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Union,
            qualified_name: "Foreign_Payload_Probe".into(),
            source_fingerprint: 0x1030,
        });
    let aggregate = fixture.aggregates.get_mut(definition).unwrap();
    aggregate.source_complete = true;
    if tagged {
        aggregate.union_tag = Some(jai_semantic_model::UnionTag {
            name: "kind".into(),
            ty: small,
            default: None.into(),
            inferred: false,
        });
    }
    let mut small_field = jai_semantic_model::test_fixtures::default_field(small);
    small_field.union_tag = tagged.then_some(small_tag).into();
    let mut large_field = jai_semantic_model::test_fixtures::default_field(large);
    large_field.union_tag = tagged.then_some(large_tag).into();
    aggregate.publish_test_fields(vec![
        ("small".into(), small_field, Vec::new()),
        ("large".into(), large_field, Vec::new()),
    ]);
    let ty = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut layouts = jai_semantic_model::LayoutStore::new();
    let layout = layouts
        .layout_of(&fixture.types, &fixture.aggregates, ty, &fixture.target)
        .unwrap();
    (fixture, ty, layouts.get(layout).unwrap().clone())
}

#[test]
fn foreign_tagged_union_promotes_only_the_selected_payload() {
    let (fixture, ty, layout) = foreign_union_fixture(true);
    let payload = layout
        .fields
        .iter()
        .find(|field| field.name == "small")
        .unwrap()
        .offset as usize;
    let mut lanes = vec![std::mem::MaybeUninit::uninit(); layout.size as usize];
    lanes[0].write(3);
    lanes[payload].write(0x6D);
    let mut value = jai_memory::Representation::foreign_opaque(&lanes).unwrap();
    // SAFETY: the tag and its selected u8 payload are initialized. The inactive
    // u64 payload's other bytes and alignment padding remain indeterminate.
    unsafe {
        super::super::foreign_values::mark_foreign_data_fields(fixture.image(), ty, &mut value)
            .unwrap()
    };
    assert_eq!(value.initialized_bytes(0..1).unwrap(), &[3]);
    assert_eq!(value.initialized_bytes(payload..payload + 1).unwrap(), &[
        0x6D
    ]);
    assert!(value.initialized_bytes(1..payload).is_err());
    assert!(value.initialized_bytes(payload + 1..payload + 8).is_err());
}

#[test]
fn foreign_untagged_union_does_not_guess_an_initialized_member() {
    let (fixture, ty, layout) = foreign_union_fixture(false);
    let mut lanes = vec![std::mem::MaybeUninit::uninit(); layout.size as usize];
    lanes[0].write(0xA7);
    let mut value = jai_memory::Representation::foreign_opaque(&lanes).unwrap();
    // SAFETY: this live union has an initialized u8 member. Without an active
    // tag its whole-value copy supplies no proof for another member's lanes.
    unsafe {
        super::super::foreign_values::mark_foreign_data_fields(fixture.image(), ty, &mut value)
            .unwrap()
    };
    assert!(value.initialized_bytes(0..1).is_err());
    assert!(value.initialized_bytes(0..value.len()).is_err());
}

#[test]
fn pointer_fields_follow_tagged_union_and_keep_array_shapes_compact() {
    let mut fixture = Fixture::new();
    let tag_type = fixture.primitive(PrimitiveType::U8);
    let value_type = fixture.primitive(PrimitiveType::S64);
    let pointer_type = fixture.types.intern(Type::Pointer {
        pointee: value_type,
        typed: true,
    });
    let pointer_tag = fixture.integer(3);
    let integer_tag = fixture.integer(9);
    let definition = fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Union,
            qualified_name: "Pointer_Or_Integer".into(),
            source_fingerprint: 0x1031,
        });
    let aggregate = fixture.aggregates.get_mut(definition).unwrap();
    aggregate.source_complete = true;
    aggregate.union_tag = Some(jai_semantic_model::UnionTag {
        name: "kind".into(),
        ty: tag_type,
        default: None.into(),
        inferred: false,
    });
    let mut pointer_field = jai_semantic_model::test_fixtures::default_field(pointer_type);
    pointer_field.union_tag = Some(pointer_tag).into();
    let mut integer_field = jai_semantic_model::test_fixtures::default_field(value_type);
    integer_field.union_tag = Some(integer_tag).into();
    aggregate.publish_test_fields(vec![
        ("pointer".into(), pointer_field, Vec::new()),
        ("integer".into(), integer_field, Vec::new()),
    ]);
    let union = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let array = fixture.types.intern(Type::FixedArray {
        element: union,
        length: 1_000_000,
    });
    let shapes = super::super::foreign_values::pointer_shapes(fixture.image(), array).unwrap();
    assert_eq!(
        shapes.len(),
        1,
        "one repeated shape, not one million records"
    );
    let mut visited = 0;
    shapes[0]
        .for_each(&mut |_, _| {
            visited += 1;
            Ok(false)
        })
        .unwrap();
    assert_eq!(visited, 1, "a consumer can stop without walking the array");

    let mut layouts = jai_semantic_model::LayoutStore::new();
    let id = layouts
        .layout_of(&fixture.types, &fixture.aggregates, union, &fixture.target)
        .unwrap();
    let layout = layouts.get(id).unwrap();
    let tag = layout
        .fields
        .iter()
        .find(|field| field.name == "kind")
        .unwrap();
    let mut bytes = vec![0; layout.size as usize];
    bytes[tag.offset as usize] = 9;
    let integer = jai_memory::Representation::initialized(&bytes).unwrap();
    let fields =
        super::super::foreign_values::pointer_fields(fixture.image(), union, Some(&integer))
            .unwrap();
    assert!(
        fields.is_empty(),
        "the inactive pointer member has no native input"
    );
    bytes[tag.offset as usize] = 3;
    let pointer = jai_memory::Representation::initialized(&bytes).unwrap();
    let fields =
        super::super::foreign_values::pointer_fields(fixture.image(), union, Some(&pointer))
            .unwrap();
    assert_eq!(fields.len(), 1);
    assert!(
        matches!(fields[0].target, super::super::foreign_values::PointerTarget::Typed(ty) if ty == value_type)
    );

    // Reuse the same layout across two observations. Tags are native data too:
    // initialize them before checking guards, and never reuse their selection.
    let payload = fields[0].range.clone();
    let tag = tag.offset as usize;
    let mut read =
        super::super::foreign_values::ForeignLayout::new(fixture.image(), &mut layouts, union)
            .unwrap();
    for (kind, is_pointer) in [(3, true), (9, false)] {
        let mut lanes = vec![std::mem::MaybeUninit::uninit(); read.size()];
        lanes[tag].write(kind);
        for (lane, byte) in lanes[payload.clone()].iter_mut().zip(42u64.to_ne_bytes()) {
            lane.write(byte);
        }
        let mut value = Representation::foreign_opaque(&lanes).unwrap();
        // SAFETY: the tag and selected 8-byte payload are initialized above.
        unsafe { read.decode(&mut value).unwrap() };
        assert_eq!(
            value.initialized_bytes(payload.clone()).unwrap(),
            &42u64.to_ne_bytes()
        );
        assert!(value.initialized_bytes(tag + 1..payload.start).is_err());
        let reference = value.reference(payload.clone()).unwrap();
        if is_pointer {
            assert!(matches!(
                reference,
                jai_memory::ReferenceObservation::Complete(
                    super::super::ReferenceInterpretation::NativePointer
                )
            ));
        } else {
            assert!(matches!(
                reference,
                jai_memory::ReferenceObservation::Absent
            ));
        }
    }
}

#[test]
fn foreign_array_load_distinguishes_mixed_native_and_imported_pointers() {
    use jai_memory::ReferenceObservation::{Absent, Complete};

    use super::super::ReferenceInterpretation::{NativePointer, OpaqueAddress, Storage};
    use super::super::foreign_values::{ForeignLayout, import_value};

    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let array = fixture.types.intern(Type::FixedArray {
        element: pointer,
        length: 3,
    });
    let machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(8, 8).unwrap();
    let address = allocation.address().to_ne_bytes();
    let bytes = [address, address, [0; 8]].concat();
    let mut value = Representation::foreign_bytes(&bytes).unwrap();
    let copied = Representation::foreign_opaque(&address.map(std::mem::MaybeUninit::new)).unwrap();
    drop(value.replace(8..16, &copied, 0..8).unwrap());
    drop(value.write_initialized(8..9, &address[..1]).unwrap());
    let mut layouts = jai_semantic_model::LayoutStore::new();
    let mut read = ForeignLayout::new(fixture.image(), &mut layouts, array).unwrap();
    // SAFETY: every lane is initialized. Rewriting the low byte with its own
    // bits above changes provenance but not the observed address.
    unsafe { read.decode(&mut value).unwrap() };
    assert!(matches!(
        value.reference(0..8).unwrap(),
        Complete(NativePointer)
    ));
    assert!(matches!(
        value.reference(8..16).unwrap(),
        Complete(OpaqueAddress)
    ));
    assert!(matches!(value.reference(16..24).unwrap(), Absent));

    let imported = import_value(&machine, &fixture.image(), array, &bytes).unwrap();
    for range in [0..8, 8..16] {
        assert!(
            matches!(imported.representation().reference(range).unwrap(), Complete(Storage(reference)) if reference.address() == allocation.address())
        );
    }
    assert!(matches!(
        imported.representation().reference(16..24).unwrap(),
        Absent
    ));
}

#[test]
fn pointer_fields_preserve_string_any_and_growable_array_roles() {
    use super::super::foreign_values::{PointerTarget, pointer_fields};
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let string = fixture.primitive(PrimitiveType::String);
    let any = fixture.primitive(PrimitiveType::Any);
    let array = fixture.types.intern(Type::ResizableArray { element: byte });
    let strings = pointer_fields(fixture.image(), string, None).unwrap();
    assert_eq!(strings.len(), 1);
    assert!(matches!(strings[0].target, PointerTarget::Bytes(Some(ty)) if ty == byte));
    // Selected semantic images need not retain an otherwise unused primitive.
    let mut selected = jai_semantic_model::TypeInterner::default();
    let selected_string = selected.intern(Type::Primitive(PrimitiveType::String));
    let selected_layout = super::super::foreign_values::ValueLayout {
        types: &selected,
        aggregates: &fixture.aggregates,
        constants: &fixture.constants,
        target: &fixture.target,
    };
    let selected_fields = pointer_fields(selected_layout, selected_string, None).unwrap();
    assert!(matches!(
        selected_fields[0].target,
        PointerTarget::Bytes(None)
    ));
    let anys = pointer_fields(fixture.image(), any, None).unwrap();
    assert_eq!(anys.len(), 2);
    assert!(
        anys.iter()
            .all(|field| matches!(field.target, PointerTarget::Dynamic))
    );
    let arrays = pointer_fields(fixture.image(), array, None).unwrap();
    assert_eq!(arrays.len(), 3);
    assert_eq!(
        arrays
            .iter()
            .filter(|field| matches!(field.target, PointerTarget::Typed(ty) if ty == byte))
            .count(),
        1,
    );
    assert_eq!(
        arrays
            .iter()
            .filter(|field| matches!(field.target, PointerTarget::Opaque))
            .count(),
        2,
    );
}

#[test]
fn native_descriptor_counts_use_the_source_integer_width() {
    use super::super::foreign_values::decode_pointer_count;
    assert_eq!(decode_pointer_count(&[0, 0, 0, 0]).unwrap(), 0);
    assert_eq!(decode_pointer_count(&[0xFF, 0, 0, 0]).unwrap(), 255);
    assert!(decode_pointer_count(&[0xFF, 0xFF, 0xFF, 0xFF]).is_err());
    let mut too_large = [0_u8; 16];
    too_large[8] = 1;
    assert!(decode_pointer_count(&too_large).is_err());
}

#[test]
fn foreign_overlay_alias_cannot_promote_primary_storage_padding() {
    let (fixture, ty, layout) = padded_foreign_fixture(true);
    let alias = layout
        .fields
        .iter()
        .find(|field| field.name == "bytes")
        .unwrap();
    assert_eq!(alias.offset, 0);
    let mut lanes = [std::mem::MaybeUninit::uninit(); 16];
    lanes[0].write(0x3B);
    for (lane, byte) in lanes[8..].iter_mut().zip(0x1234_5678_i64.to_le_bytes()) {
        lane.write(byte);
    }
    let mut value = jai_memory::Representation::foreign_opaque(&lanes).unwrap();
    // SAFETY: primary fields are initialized. The byte overlay is an alias, not
    // a proof that the primary struct's seven padding lanes have a byte value.
    unsafe {
        super::super::foreign_values::mark_foreign_data_fields(fixture.image(), ty, &mut value)
            .unwrap()
    };
    assert_eq!(value.initialized_bytes(0..1).unwrap(), &[0x3B]);
    assert_eq!(
        value.initialized_bytes(8..16).unwrap(),
        &0x1234_5678_i64.to_le_bytes()
    );
    assert!(value.initialized_bytes(1..8).is_err());
}

#[test]
fn foreign_aggregate_load_initializes_declared_fields_but_not_padding() {
    let (fixture, ty, layout) = padded_foreign_fixture(false);
    let first = layout
        .fields
        .iter()
        .find(|field| field.name == "first")
        .unwrap();
    let second = layout
        .fields
        .iter()
        .find(|field| field.name == "second")
        .unwrap();

    let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
    let allocation = memory.allocate(layout.size, layout.align).unwrap();
    assert!(matches!(
        memory
            .prepare_native_visibility(vec![allocation.reference.clone()])
            .unwrap(),
        super::super::memory::NativeVisibilityPreparation::Ready(_)
    ));
    let first_address = allocation.address() + first.offset;
    let second_address = allocation.address() + second.offset;
    // SAFETY: native code writes the two declared fields of this live allocation.
    unsafe {
        (first_address as *mut u8).write(0x5A);
        (second_address as *mut i64).write(0x1234_5678);
    }

    let image = fixture.image();
    let mut value = memory
        .retained_domain()
        .read_reference(&allocation.reference, layout.size)
        .unwrap();
    // SAFETY: both declared fields were written above, and native access ended.
    unsafe {
        super::super::foreign_values::mark_foreign_data_fields(image, ty, &mut value).unwrap()
    };

    let first_range = first.offset as usize..first.offset as usize + 1;
    let second_range = second.offset as usize..second.offset as usize + 8;
    assert_eq!(value.initialized_bytes(first_range).unwrap(), &[0x5A]);
    assert_eq!(
        value.initialized_bytes(second_range).unwrap(),
        &0x1234_5678_i64.to_le_bytes()
    );
    if first.offset + 1 < second.offset {
        assert!(matches!(
            value.initialized_bytes(first.offset as usize + 1..second.offset as usize),
            Err(jai_memory::RepresentationError::Uninitialized(_))
        ));
    }
}

#[test]
fn external_aggregate_transfer_preserves_unknown_padding_and_declared_fields() {
    #[repr(C)]
    struct Padded {
        first: u8,
        second: i64,
    }
    let (fixture, ty, layout) = padded_foreign_fixture(false);
    assert_eq!(layout.size as usize, std::mem::size_of::<Padded>());
    let mut source = Box::new(std::mem::MaybeUninit::<Padded>::uninit());
    let mut destination = Box::new(std::mem::MaybeUninit::<Padded>::uninit());
    let source_pointer = source.as_mut_ptr();
    let destination_pointer = destination.as_mut_ptr();
    let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
    memory.mark_foreign();
    // SAFETY: both allocations stay live and exclusively owned. Only the two
    // fields are initialized: no operation observes the intervening padding.
    unsafe {
        (&raw mut (*source_pointer).first).write(0x63);
        (&raw mut (*source_pointer).second).write(0x1122_3344_5566_7788);
        let opaque = memory
            .read_pointer_representation(source_pointer as u64, layout.size as usize)
            .unwrap();
        assert!(opaque.is_foreign_origin(0..opaque.len()).unwrap());
        assert!(opaque.initialized_bytes(0..opaque.len()).is_err());
        memory
            .write_pointer_representation(destination_pointer as u64, &opaque)
            .unwrap();
        let mut copied = memory
            .read_pointer_representation(destination_pointer as u64, layout.size as usize)
            .unwrap();
        super::super::foreign_values::mark_foreign_data_fields(fixture.image(), ty, &mut copied)
            .unwrap();
        assert_eq!(copied.initialized_bytes(0..1).unwrap(), &[0x63]);
        assert_eq!(
            copied.initialized_bytes(8..16).unwrap(),
            &0x1122_3344_5566_7788_i64.to_le_bytes()
        );
        assert!(copied.initialized_bytes(1..8).is_err());
        assert_eq!((&raw const (*destination_pointer).first).read(), 0x63);
        assert_eq!(
            (&raw const (*destination_pointer).second).read(),
            0x1122_3344_5566_7788
        );
        // The scalar path requests only the initialized field, not its padding.
        let mut first = [0; 1];
        memory
            .read_pointer(source_pointer as u64, &mut first)
            .unwrap();
        assert_eq!(first, [0x63]);
    }
}

#[test]
fn external_initialized_byte_buffer_has_an_explicit_byte_read_proof() {
    let source = [0x35, 0x79, 0xAC, 0xEF];
    let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
    memory.mark_foreign();
    let mut output = [0; 4];
    // SAFETY: this is an initialized byte buffer, alive and immutable throughout.
    unsafe {
        memory
            .read_pointer(source.as_ptr() as u64, &mut output)
            .unwrap()
    };
    assert_eq!(output, source);
}

#[test]
fn native_padded_array_deserialization_reads_fields_without_observing_padding() {
    #[repr(C)]
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Padded {
        first: u8,
        second: i64,
    }
    let (mut fixture, ty, _) = padded_foreign_fixture(false);
    let view = fixture.types.intern(Type::ArrayView { element: ty });
    let mut source = Box::new([const { std::mem::MaybeUninit::<Padded>::uninit() }; 2]);
    let pointer = source.as_mut_ptr().cast::<Padded>();
    // SAFETY: each field of these live elements is initialized independently;
    // the array's padding remains uninitialized and no native access overlaps.
    unsafe {
        (&raw mut (*pointer).first).write(0x37);
        (&raw mut (*pointer).second).write(0x1234_5678);
        (&raw mut (*pointer.add(1)).first).write(0xA9);
        (&raw mut (*pointer.add(1)).second).write(-0x7654_3210);
    }
    let image = fixture.image();
    let mut machine = Machine::new().unwrap();
    machine.memory.mark_foreign();
    let (data, count) = machine.descriptor_fields(&image, view).unwrap();
    let mut descriptor = vec![0; machine.size_of(&image, view).unwrap() as usize];
    descriptor[data..data + 8].copy_from_slice(&(pointer as u64).to_le_bytes());
    descriptor[count..count + 8].copy_from_slice(&2_i64.to_le_bytes());
    let decoded: Vec<Padded> = machine.decode_serde(&image, view, &descriptor).unwrap();
    assert_eq!(decoded, [
        Padded {
            first: 0x37,
            second: 0x1234_5678
        },
        Padded {
            first: 0xA9,
            second: -0x7654_3210
        },
    ]);
}

#[test]
fn interpreting_foreign_pointer_origin_does_not_initialize_opaque_lanes() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let mut value =
        jai_memory::Representation::foreign_opaque(&[std::mem::MaybeUninit::uninit(); 8]).unwrap();
    assert!(
        super::super::foreign_values::interpret_pointers(fixture.image(), pointer, &mut value,)
            .is_err()
    );
    assert!(value.initialized_bytes(0..8).is_err());
}

#[test]
fn a_foreign_marker_view_is_not_pointer_authority() {
    use jai_semantic_model::test_fixtures::default_field;
    let mut fixture = Fixture::new();
    let marker = fixture.primitive(PrimitiveType::Void);
    let integer = fixture.primitive(PrimitiveType::U64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: integer,
        typed: true,
    });
    let definition = fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "ForeignViews".into(),
            source_fingerprint: 0x1032,
        });
    let record = fixture.aggregates.get_mut(definition).unwrap();
    record.source_complete = true;
    let view = |ty| {
        let mut field = default_field(ty);
        field.layout.placement = jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
            path: jai_semantic_model::AggregateMemberPath::direct(0),
            overlay: true,
        };
        field
    };
    record.publish_test_fields(vec![
        ("start".into(), default_field(marker), Vec::new()),
        ("integer".into(), view(integer), Vec::new()),
        ("pointer".into(), view(pointer), Vec::new()),
    ]);
    let ty = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut value = Representation::foreign_bytes(&42_u64.to_ne_bytes()).unwrap();
    super::super::foreign_values::interpret_pointers(fixture.image(), ty, &mut value).unwrap();
    assert!(matches!(
        value.reference(0..8).unwrap(),
        jai_memory::ReferenceObservation::Absent
    ));
}

fn capture_views(
    machine: &Machine,
    fixture: &Fixture,
    payload: &Representation<super::super::ReferenceInterpretation>,
    views: &[(&str, TypeId, i128, i64)],
) -> DataImage {
    let storage = machine.memory.allocate(payload.len() as u64, 8).unwrap();
    machine
        .memory
        .domain()
        .write_reference(&storage.reference, payload)
        .unwrap();
    capture_storage_views(machine, fixture, &storage.reference, views)
}

fn capture_storage_views(
    machine: &Machine,
    fixture: &Fixture,
    storage: &StorageReference,
    views: &[(&str, TypeId, i128, i64)],
) -> DataImage {
    use super::super::memory::{
        MetadataProjection, RetainedImageRoot, RetainedImageValue, capture_data_image,
    };
    let image = fixture.image();
    let (ptr, count) = super::super::constants::builtin_descriptor_fields(&image);
    let descriptors: Vec<_> = views
        .iter()
        .map(|&(_, _, offset, len)| {
            let data = storage.offset_bytes(offset).unwrap();
            let mut value = Representation::uninitialized(16).unwrap();
            drop(
                value
                    .replace(ptr..ptr + 8, &data.pointer_representation(), 0..8)
                    .unwrap(),
            );
            drop(
                value
                    .write_initialized(count..count + 8, &len.to_le_bytes())
                    .unwrap(),
            );
            super::super::ExecutionArgument::encoded(value, machine)
        })
        .collect();
    let roots: Vec<_> = views
        .iter()
        .zip(&descriptors)
        .map(|(&(symbol, ty, ..), value)| RetainedImageRoot {
            symbol,
            ty,
            alignment: 8,
            value: RetainedImageValue::Argument {
                value,
                image: image.into(),
            },
        })
        .collect();
    capture_data_image(
        &roots,
        &[],
        None,
        Default::default(),
        MetadataProjection::SameUniverse,
    )
    .unwrap()
    .into_image()
}

#[test]
fn retained_byte_views_copy_each_native_range_without_adjacent_padding() {
    use std::mem::MaybeUninit;
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let view = fixture.types.intern(Type::ArrayView { element: byte });
    let text = fixture.primitive(PrimitiveType::String);
    let machine = Machine::new().unwrap();
    let mut lanes = [MaybeUninit::uninit(); 17];
    lanes[1].write(b'a');
    lanes[5].write(b'd');
    let mut payload = Representation::foreign_opaque(&lanes).unwrap();
    drop(payload.write_initialized(2..3, b"b").unwrap());
    drop(payload.write_initialized(4..5, b"c").unwrap());
    let target = machine.memory.allocate(1, 1).unwrap();
    drop(
        payload
            .replace(8..16, &target.reference.pointer_representation(), 0..8)
            .unwrap(),
    );
    // A later byte alias crossing an existing relocation must not restore
    // any compiler address bits to the image.
    let result = capture_views(&machine, &fixture, &payload, &[
        ("first", view, 1, 2),
        ("second", text, 4, 2),
        ("alias", view, 10, 2),
    ]);
    let allocation = result
        .allocations
        .iter()
        .find(|allocation| allocation.size == 17)
        .unwrap();
    let start = allocation.offset as usize;
    assert_eq!(&result.bytes[start..start + 8], b"\0ab\0cd\0\0");
    assert!(
        result
            .relocations
            .iter()
            .any(|r| r.offset == allocation.offset + 8)
    );
    assert_eq!(&result.bytes[start + 8..start + 16], &[0; 8]);
}

#[test]
fn retained_struct_view_does_not_type_the_disjoint_pointer_after_it() {
    use std::mem::MaybeUninit;
    let (mut fixture, record, layout) = padded_foreign_fixture(false);
    assert_eq!(layout.size, 16);
    let records = fixture.types.intern(Type::ArrayView { element: record });
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let pointers = fixture.types.intern(Type::ArrayView { element: pointer });
    let machine = Machine::new().unwrap();
    let mut lanes = [MaybeUninit::uninit(); 24];
    lanes[0].write(37);
    lanes[8..16].fill(MaybeUninit::new(21));
    let mut payload = Representation::foreign_opaque(&lanes).unwrap();
    let target = machine.memory.allocate(1, 1).unwrap();
    drop(
        payload
            .replace(16..24, &target.reference.pointer_representation(), 0..8)
            .unwrap(),
    );
    // Capture in both orders. The first view must check even disjoint
    // symbolic references; the second must preserve allocation-relative offsets.
    for views in [[("record", records, 0, 1), ("pointer", pointers, 16, 1)], [
        ("pointer", pointers, 16, 1),
        ("record", records, 0, 1),
    ]] {
        let result = capture_views(&machine, &fixture, &payload, &views);
        let allocation = result
            .allocations
            .iter()
            .find(|allocation| allocation.size == 24)
            .unwrap();
        let at = allocation.offset as usize;
        assert_eq!(&result.bytes[at..at + 8], &[37, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&result.bytes[at + 8..at + 16], &[21; 8]);
        assert_eq!(&result.bytes[at + 16..at + 24], &[0; 8]);
        assert_eq!(result.relocations.len(), 3);
        assert!(
            result
                .relocations
                .iter()
                .any(|r| r.offset == allocation.offset + 16)
        );
    }
}

#[test]
fn retained_pointer_alias_resolves_the_same_live_target_at_an_interior_offset() {
    use super::super::ReferenceInterpretation::NativePointer;
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let pointers = fixture.types.intern(Type::ArrayView { element: pointer });
    let machine = Machine::new().unwrap();
    let target = machine.memory.allocate(1, 1).unwrap();
    for exposed in [true, false] {
        let storage = machine.memory.allocate(24, 8).unwrap();
        let mut payload = Representation::initialized(&[0; 24]).unwrap();
        drop(
            payload
                .write_reference(16..24, &target.address().to_ne_bytes(), NativePointer)
                .unwrap(),
        );
        assert!(!payload.has_foreign_origin(16..24).unwrap());
        machine
            .memory
            .domain()
            .write_reference(&storage.reference, &payload)
            .unwrap();
        if exposed {
            assert!(matches!(
                machine
                    .memory
                    .prepare_native_visibility(vec![storage.reference.clone()])
                    .unwrap(),
                super::super::memory::NativeVisibilityPreparation::Ready(_)
            ));
        }
        let result = capture_storage_views(&machine, &fixture, &storage.reference, &[
            ("whole", pointers, 0, 3),
            ("last", pointers, 16, 1),
        ]);
        let backing = result
            .allocations
            .iter()
            .find(|allocation| allocation.size == 24)
            .unwrap();
        let selected = result
            .allocations
            .iter()
            .find(|allocation| allocation.size == 1)
            .unwrap();
        assert_eq!(result.relocations.len(), 3);
        assert!(
            result
                .relocations
                .iter()
                .any(|r| r.offset == backing.offset + 16
                    && r.target
                        == jai_semantic_model::DataImageRelocationTarget::Allocation(
                            selected.symbol.clone()
                        ))
        );
    }
}

#[test]
fn retained_primitive_and_nested_array_views_share_one_backing() {
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::U32);
    let pair = fixture.types.intern(Type::FixedArray {
        element: word,
        length: 2,
    });
    let pairs = fixture.types.intern(Type::FixedArray {
        element: pair,
        length: 2,
    });
    let words = fixture.types.intern(Type::ArrayView { element: word });
    let groups = fixture.types.intern(Type::ArrayView { element: pairs });
    let machine = Machine::new().unwrap();
    let bytes = *b"first---untouched!!!last............";
    let payload = Representation::foreign_opaque(&bytes.map(std::mem::MaybeUninit::new)).unwrap();
    let result = capture_views(&machine, &fixture, &payload, &[
        ("words", words, 0, 2),
        ("groups", groups, 20, 1),
    ]);
    let allocation = result
        .allocations
        .iter()
        .find(|a| a.size == bytes.len() as u64)
        .unwrap();
    let at = allocation.offset as usize;
    assert_eq!(&result.bytes[at..at + 8], &bytes[..8]);
    assert_eq!(&result.bytes[at + 8..at + 20], &[0; 12]);
    assert_eq!(&result.bytes[at + 20..at + 36], &bytes[20..]);
    assert_eq!(result.relocations.len(), 2);
}

#[test]
fn mixed_pointer_load_transports_a_private_hole_without_interpreting_it() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let address = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![address], vec![pointer]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let addr = builder
        .add_block_parameter(entry, address, jai_jir::ValueClass::Runtime)
        .unwrap();
    let slot = builder
        .append_project_dereference(entry, addr, pointer, 8, None)
        .unwrap();
    let loaded = builder.append_load(entry, slot, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let storage = machine.memory.allocate(8, 8).unwrap();
    let native = Representation::foreign_opaque(&[std::mem::MaybeUninit::new(1); 7]).unwrap();
    let mut value = Representation::uninitialized(8).unwrap();
    drop(value.replace(1..8, &native, 0..7).unwrap());
    machine
        .memory
        .domain()
        .write_reference(&storage.reference, &value)
        .unwrap();
    let argument = super::super::ExecutionArgument::encoded(
        storage.reference.pointer_representation(),
        &machine,
    );
    let super::super::Outcome::Returned(result) = machine
        .run(
            inputs,
            &key(1),
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::FATAL,
        )
        .unwrap()
    else {
        panic!("the pointer is copied, never used");
    };
    assert_eq!(
        result.value_initialization(0).unwrap(),
        jai_memory::InitializationState::PartiallyInitialized
    );
    assert!(result.bytes(0).is_err());
}

#[test]
fn indirect_foreign_signature_uses_issuing_types_not_slot_width_or_local_numbers() {
    use jai_semantic_model::ExecutableCallingConvention;

    use crate::machine::reference::ForeignSignature;

    let mut issuer = Fixture::new();
    let mut caller = Fixture::new();
    let integer = issuer.primitive(PrimitiveType::S64);
    let float = caller.primitive(PrimitiveType::F64);
    let pointer = |pointee| Type::Pointer {
        pointee,
        typed: true,
    };
    let actual = issuer.types.intern(pointer(integer));
    let collision = caller.types.intern(pointer(float));
    let relocated = caller.primitive(PrimitiveType::S64);
    let compatible = caller.types.intern(pointer(relocated));
    assert_eq!(actual, collision);
    assert_ne!(actual, compatible);
    let shape = |arg| ExecutableSignature {
        calling_convention: ExecutableCallingConvention::C,
        variadic: true,
        ..signature(vec![arg], Vec::new())
    };
    let selected = ForeignSignature::new(&issuer.image(), &shape(actual)).unwrap();
    drop(issuer);
    let accepts =
        |expected| selected.matches(&ForeignSignature::new(&caller.image(), &expected).unwrap());
    assert!(!accepts(shape(collision)));
    assert!(accepts(shape(compatible)));
    assert!(!accepts(ExecutableSignature {
        variadic: false,
        ..shape(compatible)
    }));
    assert!(!accepts(ExecutableSignature {
        calling_convention: ExecutableCallingConvention::CxxNonPod,
        ..shape(compatible)
    }));
    assert!(!accepts(ExecutableSignature {
        returns: vec![float],
        ..shape(compatible)
    }));
}

#[test]
fn indirect_foreign_call_rejects_retyped_dispatch_before_native_execution() {
    use jai_semantic_model::ExecutableCallingConvention;

    use crate::machine::reference::ForeignSignature;
    use crate::machine::{FaultKind, ProgramBehaviorKind};

    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::S64);
    let shape = |args, results, variadic| {
        ForeignSignature::new(&fixture.image(), &ExecutableSignature {
            calling_convention: ExecutableCallingConvention::C,
            variadic,
            ..signature(args, results)
        })
        .unwrap()
    };
    let site = shape(vec![word, word], vec![word], false);
    site.check_call("dispatch", Some(&site)).unwrap();
    for declaration in [
        shape(vec![], vec![], false),
        shape(vec![word, word], vec![word], true),
    ] {
        let fault = declaration.check_call("dispatch", Some(&site)).unwrap_err();
        assert_eq!(
            fault.kind,
            FaultKind::ProgramBehavior(ProgramBehaviorKind::ForeignSignature)
        );
        assert!(fault.message.contains("#run cannot call `dispatch`"));
        assert!(fault.message.contains("declared #foreign signature"));
    }
    assert!(site.check_call("dispatch", None).is_err());
}
