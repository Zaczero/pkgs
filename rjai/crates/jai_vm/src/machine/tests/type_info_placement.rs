use super::*;
use crate::machine::memory::TypeValueAuthority;
use crate::machine::{ReflectionRecord, TypeInfoImage};

fn interior_reflection_roots(
    fixture: &mut Fixture,
) -> (TypeInfoImage, jai_base::HashMap<String, TypeValueAuthority>) {
    let first = fixture.primitive(PrimitiveType::U32);
    let second = fixture.primitive(PrimitiveType::U64);
    let mut infos = TypeInfoStore::new();
    infos.set_metadata_owner(jai_semantic_model::MetadataOwnerId(391));
    let mut described = Vec::new();
    let mut authorities = jai_base::HashMap::default();
    let mut roots = Vec::new();
    for (symbol, ty, offset) in [("first-record", first, 0), ("second-record", second, 8)] {
        let id = infos
            .type_info(&mut fixture.stores.construction(), ty, &fixture.target)
            .unwrap();
        let source = infos.get(id).unwrap().source;
        let record = crate::TypeInfoHandle::local(&infos, id);
        described.push((symbol.to_owned(), ReflectionRecord {
            is_canonical: true,
            source,
            handle: record.clone(),
        }));
        authorities.insert(symbol.to_owned(), TypeValueAuthority::Static {
            record,
            source,
            receipt: infos.semantic_receipt(id, &fixture.target).unwrap().clone(),
        });
        roots.push(DataImageRoot {
            one_past: false,
            symbol: symbol.to_owned(),
            ty,
            offset,
        });
    }
    (
        TypeInfoImage {
            image: DataImage {
                bytes: vec![0x43; 24],
                roots,
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    symbol: "record-storage".into(),
                    offset: 0,
                    size: 24,
                    align: 8,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                }],
                relocations: Vec::new(),
            },
            described,
        },
        authorities,
    )
}

#[test]
fn rejected_reflection_authority_does_not_publish_new_storage_or_types() {
    let mut fixture = Fixture::new();
    let (records, authorities) = interior_reflection_roots(&mut fixture);
    let mut machine = Machine::new().unwrap();
    let prefix = machine.memory.reserve(3, 1).unwrap();
    let next = (prefix + 3 + 15) & !15;
    assert!(
        machine
            .load_bound_type_info_image(&records, &authorities, false, None)
            .is_err(),
        "an interior pointer cannot acquire root type authority",
    );
    assert!(machine.metadata().type_infos.is_empty());
    assert!(machine.metadata().symbols.is_empty());
    assert_eq!(machine.memory.allocation_extent(next), None);

    let retry = DataImage {
        bytes: vec![0x5C; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "retry".into(),
            ty: fixture.primitive(PrimitiveType::U8),
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "retry".into(),
            offset: 0,
            size: 8,
            align: 1,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: Vec::new(),
    };
    machine.load_data_image(&retry, None).unwrap();
    assert_eq!(machine.metadata().symbols["retry"].address(), next);
    assert_eq!(machine.symbol_bytes("retry", 8).unwrap(), [0x5C; 8]);
}

#[test]
fn rejected_reflection_batch_does_not_authorize_earlier_existing_roots() {
    let mut fixture = Fixture::new();
    let (records, authorities) = interior_reflection_roots(&mut fixture);
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&records.image, None).unwrap();
    let first = machine.metadata().symbols["first-record"].clone();
    let second = machine.metadata().symbols["second-record"].clone();
    assert!(
        first
            .storage
            .type_value_authority(machine.memory.domain())
            .is_none()
    );
    assert!(
        machine
            .load_bound_type_info_image(&records, &authorities, true, None)
            .is_err(),
        "all existing root authorities must prepare before any binds",
    );
    assert!(machine.metadata().type_infos.is_empty());
    assert!(
        first
            .storage
            .type_value_authority(machine.memory.domain())
            .is_none()
    );
    assert!(
        second
            .storage
            .type_value_authority(machine.memory.domain())
            .is_none()
    );
    assert_eq!(machine.symbol_bytes("first-record", 8).unwrap(), [0x43; 8]);
}

#[test]
fn compatible_reflection_aliases_share_one_authority_binding() {
    let mut fixture = Fixture::new();
    let (mut records, mut authorities) = interior_reflection_roots(&mut fixture);
    records.image.roots[1].offset = 0;
    records.image.roots[1].ty = records.image.roots[0].ty;
    records.described[1].1 = records.described[0].1.clone();
    authorities.insert("second-record".into(), authorities["first-record"].clone());
    let mut machine = Machine::new().unwrap();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, false, None)
        .unwrap();
    let first = &placed["first-record"];
    let second = &placed["second-record"];
    assert_eq!(first.address(), second.address());
    assert!(first.storage.same_allocation(&second.storage));
    assert_eq!(machine.metadata().type_infos.len(), 1);
    for placement in [first, second] {
        let authority = placement
            .storage
            .type_value_authority(machine.memory.domain())
            .unwrap();
        assert!(
            authority
                .reflection_receipt()
                .expect("placed reflection retains its completed receipt")
                .compatible_facts(
                    authorities["first-record"]
                        .reflection_receipt()
                        .expect("the supplied static authority is complete"),
                ),
        );
    }
}

#[test]
fn prepared_native_pointer_retains_the_original_metadata_binding() {
    let mut fixture = Fixture::new();
    let (mut records, mut authorities) = interior_reflection_roots(&mut fixture);
    records.image.roots.truncate(1);
    records.described.truncate(1);
    authorities.remove("second-record");
    let mut machine = Machine::new().unwrap();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, false, None)
        .unwrap();
    let original = &records.described[0].1.handle;
    let ty = fixture.types.intern(Type::Pointer {
        pointee: records.image.roots[0].ty,
        typed: true,
    });
    let argument = crate::machine::ExecutionArgument::encoded(
        std::sync::Arc::new(
            placed["first-record"]
                .representation(crate::machine::ReflectionReferenceKind::TypeInfo)
                .unwrap(),
        ),
        &machine,
    );
    let mut prepared = crate::machine::PreparedRetainedStorageFreeze::default();
    prepared
        .include_roots(vec![argument.capture_storage().unwrap().into()])
        .unwrap();
    assert!(
        prepared
            .take_native_callable_occurrences()
            .unwrap()
            .is_empty()
    );
    let [captured] = prepared.native_metadata() else {
        panic!("expected one descriptor handle");
    };
    assert_eq!(captured.id(), original.id());
    assert!(std::ptr::eq(
        captured.local_graph().unwrap(),
        original.local_graph().unwrap()
    ));
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    let remapped = jai_base::TypeInfoId::PublishedImage(91);
    assert_ne!(original.id(), remapped);
    let source = original.local_record().unwrap().source;
    builder.bind_metadata(
        [
            (crate::RetainedMetadata::Pending(source), original.id()),
            (
                crate::RetainedMetadata::Issued(source, original.id()),
                remapped,
            ),
        ]
        .into_iter()
        .collect(),
    );
    let symbol = remapped.image_symbol();
    builder
        .add_root(
            symbol.clone(),
            records.image.roots[0].ty,
            crate::Value::Integer(23.into()),
        )
        .unwrap();
    let native = builder
        .with_prepared_argument_roots(prepared, vec![("descriptor-pointer".into(), ty, 8)])
        .unwrap()
        .build_native()
        .unwrap();
    let image = native.image().unwrap();
    assert_eq!(
        image.relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(symbol)
    );
}

#[test]
fn placed_reflection_refuses_a_same_numbered_type_from_another_universe() {
    let (records, authorities) = separate_reflection_aliases(&mut Fixture::new());
    let (_, foreign_authorities) = separate_reflection_aliases(&mut Fixture::new());
    let root = "first-record";
    let actual = authorities[root].reflection_receipt().unwrap();
    let foreign = foreign_authorities[root].reflection_receipt().unwrap();
    assert_eq!(actual.root_type(), foreign.root_type());
    assert_ne!(actual.universe_id(), foreign.universe_id());

    let mut machine = Machine::new().unwrap();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, false, None)
        .unwrap();
    let address = placed[root].address();
    machine.verify_type_info_receipt(address, actual).unwrap();
    assert!(machine.verify_type_info_receipt(address, foreign).is_err());

    // Refusal leaves the canonical allocation and its original authority intact.
    let reused = machine
        .load_bound_type_info_image(&records, &authorities, false, None)
        .unwrap();
    assert_eq!(reused[root].address(), address);
}

fn separate_reflection_aliases(
    fixture: &mut Fixture,
) -> (TypeInfoImage, jai_base::HashMap<String, TypeValueAuthority>) {
    let (mut records, mut authorities) = interior_reflection_roots(fixture);
    records.image.bytes.truncate(16);
    records.image.roots[1].ty = records.image.roots[0].ty;
    records.described[1].1 = records.described[0].1.clone();
    authorities.insert("second-record".into(), authorities["first-record"].clone());
    records.image.allocations = ["first-record", "second-record"]
        .into_iter()
        .enumerate()
        .map(|(index, symbol)| DataImageAllocation {
            carrier: None,
            symbol: symbol.into(),
            offset: index as u64 * 8,
            size: 8,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        })
        .collect();
    (records, authorities)
}

#[test]
fn separately_allocated_reflection_aliases_share_one_canonical_address() {
    let mut fixture = Fixture::new();
    let (records, authorities) = separate_reflection_aliases(&mut fixture);
    let mut machine = Machine::new().unwrap();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, false, None)
        .unwrap();
    assert_eq!(
        placed["first-record"].address(),
        placed["second-record"].address()
    );
    assert_eq!(machine.metadata().type_infos.len(), 1);
}

#[test]
fn published_declaration_pointers_have_distinct_keys_for_the_same_source_type() {
    use super::super::ReflectionReferenceKind;
    let (mut records, mut authorities) = separate_reflection_aliases(&mut Fixture::new());
    for (i, (symbol, descriptor)) in records.described.iter_mut().enumerate() {
        descriptor.is_canonical = false;
        descriptor.handle = crate::TypeInfoHandle::image(TypeInfoId::PublishedImage(i as u32));
        let TypeValueAuthority::Static { record, .. } = authorities.get_mut(symbol).unwrap() else {
            unreachable!();
        };
        *record = descriptor.handle.clone();
    }
    let mut machine = Machine::new().unwrap();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, true, None)
        .unwrap();
    let keys = |kind| {
        ["first-record", "second-record"]
            .map(|symbol| placed[symbol].interpretation(kind).value_key().unwrap())
    };
    let [a, b] = keys(ReflectionReferenceKind::TypeInfo);
    assert_ne!(a, b);
    let [a, b] = keys(ReflectionReferenceKind::Type);
    assert_eq!(a, b);
}

#[test]
fn reflection_aliases_reuse_an_existing_later_symbol() {
    let mut fixture = Fixture::new();
    let (mut records, authorities) = separate_reflection_aliases(&mut fixture);
    records.image.bytes.fill(0x51);
    let existing = DataImage {
        bytes: vec![0x43; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "second-record".into(),
            ty: records.image.roots[1].ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "second-record".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: Vec::new(),
    };
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&existing, None).unwrap();
    let address = machine.metadata().symbols["second-record"].address();
    let placed = machine
        .load_bound_type_info_image(&records, &authorities, true, None)
        .unwrap();
    assert_eq!(placed["first-record"].address(), address);
    assert_eq!(placed["second-record"].address(), address);
    assert_eq!(machine.memory.bytes(address, 8).unwrap(), [0x43; 8]);
    machine
        .verify_type_info_receipt(
            address,
            authorities["second-record"].reflection_receipt().unwrap(),
        )
        .unwrap();
}

#[test]
fn reflection_aliases_refuse_distinct_published_storage() {
    let mut fixture = Fixture::new();
    let (records, authorities) = separate_reflection_aliases(&mut fixture);
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&records.image, None).unwrap();
    let first = machine.metadata().symbols["first-record"].address();
    let second = machine.metadata().symbols["second-record"].address();
    assert_ne!(first, second);
    assert!(
        machine
            .load_bound_type_info_image(&records, &authorities, true, None)
            .is_err()
    );
    assert!(machine.metadata().type_infos.is_empty());
    assert_eq!(machine.metadata().symbols["first-record"].address(), first);
    assert_eq!(
        machine.metadata().symbols["second-record"].address(),
        second
    );
}

#[test]
fn incompatible_reflection_alias_allocations_publish_nothing() {
    let mut fixture = Fixture::new();
    let (mut records, mut authorities) = interior_reflection_roots(&mut fixture);
    records.image.roots[1].ty = records.image.roots[0].ty;
    records.described[1].1 = records.described[0].1.clone();
    authorities.insert("second-record".into(), authorities["first-record"].clone());
    records.image.allocations = vec![
        DataImageAllocation {
            carrier: None,
            symbol: "first-record".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        },
        DataImageAllocation {
            carrier: None,
            symbol: "second-record".into(),
            offset: 8,
            size: 16,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        },
    ];
    let mut machine = Machine::new().unwrap();
    assert!(
        machine
            .load_bound_type_info_image(&records, &authorities, false, None)
            .is_err()
    );
    assert!(machine.metadata().type_infos.is_empty());
    assert!(machine.metadata().symbols.is_empty());
}

#[test]
fn runtime_keeps_two_incompatible_views_readable_and_reuses_compatible_aliases() {
    use jai_semantic_model::{AggregateKey, AggregateKind, MemberProductBuilder};

    let mut fixture = Fixture::new();
    let target = fixture.target;
    let aggregate = fixture.stores.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Historical".into(),
        source_fingerprint: 1,
    });
    let ty = fixture.stores.types.intern(Type::Aggregate {
        definition: aggregate,
        arguments: vec![],
    });
    let common = fixture.stores.finish();
    let view = |symbol: &str, byte: u8| {
        let mut stores = common.clone().builder();
        let definition = stores.aggregates.get_mut(aggregate).unwrap();
        definition.set_template_fields(MemberProductBuilder::new().finish());
        definition.set_associated_declarations(MemberProductBuilder::new().finish());
        definition.interface_requirements =
            jai_semantic_model::InterfaceMemberPublication::Complete(
                MemberProductBuilder::new().finish(),
            );
        definition.source_complete = true;
        let frozen = stores.finish();
        let mut builder = frozen.clone().builder();
        let construction = builder.construction();
        let source = jai_semantic_model::TypeInfoSource {
            ty: frozen.image_records().type_reference(ty).unwrap(),
            target,
        };
        let record =
            crate::TypeInfoHandle::image(jai_base::TypeInfoId::PublishedImage(u32::from(byte)));
        let authority = TypeValueAuthority::Static {
            record: record.clone(),
            source,
            receipt: construction
                .type_receipt_with_constants(ty, [ty], [])
                .unwrap(),
        };
        let records = TypeInfoImage {
            image: DataImage {
                bytes: vec![byte; 8],
                roots: vec![DataImageRoot {
                    one_past: false,
                    symbol: symbol.into(),
                    ty,
                    offset: 0,
                }],
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    symbol: symbol.into(),
                    offset: 0,
                    size: 8,
                    align: 8,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                }],
                relocations: vec![],
            },
            described: vec![(symbol.into(), ReflectionRecord {
                is_canonical: true,
                source,
                handle: record,
            })],
        };
        (
            records,
            jai_base::HashMap::from_iter([(symbol.to_owned(), authority)]),
        )
    };
    let (first, a) = view("first-view", 0x13);
    let (second, b) = view("second-view", 0x24);
    assert!(
        !a["first-view"]
            .reflection_receipt()
            .unwrap()
            .compatible_facts(b["second-view"].reflection_receipt().unwrap())
    );
    let mut machine = Machine::new().unwrap();
    let canonical = machine
        .load_bound_type_info_image(&first, &a, false, None)
        .unwrap();
    let first_address = canonical["first-view"].address();
    let place = |machine: &mut Machine, records, authorities| {
        machine
            .load_bound_type_info_image(records, authorities, false, None)
            .unwrap()
    };
    assert_eq!(
        place(&mut machine, &first, &a)["first-view"].address(),
        first_address
    );
    let second_address = place(&mut machine, &second, &b)["second-view"].address();
    assert_ne!(first_address, second_address);
    let mut alias = second.clone();
    alias.image.roots[0].symbol = "second-alias".into();
    alias.image.allocations[0].symbol = "second-alias".into();
    alias.described[0].0 = "second-alias".into();
    let alias_authority =
        jai_base::HashMap::from_iter([("second-alias".into(), b["second-view"].clone())]);
    assert_eq!(
        place(&mut machine, &alias, &alias_authority)["second-alias"].address(),
        second_address
    );
    for (address, byte, authority) in [
        (first_address, 0x13, &a["first-view"]),
        (second_address, 0x24, &b["second-view"]),
    ] {
        assert_eq!(machine.memory.bytes(address, 8).unwrap(), [byte; 8]);
        machine
            .verify_type_info_receipt(address, authority.reflection_receipt().unwrap())
            .unwrap();
    }
    assert_eq!(
        machine
            .metadata()
            .type_infos
            .values()
            .next()
            .unwrap()
            .root()
            .address(),
        first_address
    );
}

#[test]
fn independently_issued_context_layouts_keep_their_runtime_addresses() {
    use jai_semantic_model::{
        AggregateKey, AggregateKind, AggregateMemberExposure, AggregateMemberLayout,
        AggregateMemberPlacement, FieldInitializationSpec, FieldSpec, FieldTypeSpec,
        InterfaceMemberPublication, MemberProductBuilder,
    };

    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let narrow = owner.intern_type(Type::Primitive(PrimitiveType::U32));
    let wide = owner.intern_type(Type::Primitive(PrimitiveType::U64));
    let mut draft = owner
        .reserve_aggregate(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Context".into(),
            source_fingerprint: 1,
        })
        .unwrap();
    let ty = owner.intern_type(Type::Aggregate {
        definition: draft.id(),
        arguments: vec![],
    });
    let range = jai_base::TextRange::new(0, 1);
    let source = AggregateSourceId::new(1, range);
    draft.set_source(source);
    let fields = |extension: Option<TypeId>| {
        let mut fields = MemberProductBuilder::new();
        for (ordinal, field) in std::iter::once(narrow).chain(extension).enumerate() {
            fields
                .push(AggregateMemberRecord::compiler_owned(
                    AggregateMemberId {
                        source,
                        range,
                        ordinal: ordinal as u32,
                    },
                    if ordinal == 0 { "value" } else { "extension" }.to_owned(),
                    FieldSpec {
                        ty: FieldTypeSpec::Known(field),
                        initialization: FieldInitializationSpec::ImplicitDefault,
                        union_tag: None.into(),
                        layout: AggregateMemberLayout {
                            alignment: None,
                            placement: AggregateMemberPlacement::Absent,
                        },
                        exposure: AggregateMemberExposure::Direct,
                    },
                ))
                .unwrap();
        }
        fields.finish()
    };
    let definition = draft.definition_mut();
    definition.set_template_fields(fields(None));
    definition.set_associated_declarations(MemberProductBuilder::new().finish());
    definition.interface_requirements =
        InterfaceMemberPublication::Complete(MemberProductBuilder::new().finish());
    definition.source_complete = true;
    let context = draft.id();
    draft.publish(owner.records().input_receipt()).unwrap();
    let inputs = owner
        .records()
        .selected_values([ty, narrow, wide], [])
        .unwrap();
    let source = owner
        .edit_source_members(context, &inputs)
        .unwrap()
        .selected_member_shape(ty, &inputs)
        .unwrap();

    let issue = |size: u8| {
        let mut infos = TypeInfoStore::new();
        let id = infos
            .type_info(&mut owner.construction(), ty, &target)
            .unwrap();
        assert_eq!(infos.get(id).unwrap().size, i64::from(size));
        let record = record_image(&infos, ty, size, None);
        (infos, id, record)
    };
    let (a_infos, a_id, a_record) = issue(4);
    let mut composition = owner.compose_member_shape(&source).unwrap();
    composition.set_template_fields(fields(Some(wide)));
    let shape = composition.finish([&inputs]).unwrap();
    let mut definition = shape.definition().as_ref().clone();
    definition.source_complete = true;
    owner
        .publish_composed_members(&shape, Arc::new(definition), || Ok::<_, ()>(()), |_, ()| {})
        .unwrap();
    let (b_infos, b_id, b_record) = issue(16);
    let (alias_infos, _, alias_record) = issue(16);
    assert_eq!(
        a_record.described[0].1.source,
        b_record.described[0].1.source
    );
    assert_ne!(
        b_record.described[0].1.handle,
        alias_record.described[0].1.handle
    );
    let a_receipt = a_infos.semantic_receipt(a_id, &target).unwrap();
    let b_receipt = b_infos.semantic_receipt(b_id, &target).unwrap();
    assert!(!a_receipt.compatible_facts(b_receipt));

    let snapshot = owner.snapshot();
    let image = Image {
        owner: owner.owner_id(),
        types: snapshot.types(),
        aggregates: snapshot.aggregates(),
        constants: snapshot.constants(),
        target: &target,
        type_infos: None,
        semantic: None,
    };
    let a_image = Image {
        type_infos: Some(&a_infos),
        ..image
    };
    let b_image = Image {
        type_infos: Some(&b_infos),
        ..image
    };
    let alias_image = Image {
        type_infos: Some(&alias_infos),
        ..image
    };
    let views = [
        (&a_image, &a_record, a_receipt, 4),
        (&b_image, &b_record, b_receipt, 16),
    ];
    for order in [[0, 1], [1, 0]] {
        // A box names an issuance, unlike a type-only query. Exercise the
        // actual placement mode with two incompatible descriptions of *one*
        // nominal type, then a different issuer with compatible facts.
        let mut boxed = Machine::new().unwrap();
        let place_box = |machine: &mut Machine, records: &TypeInfoImage| {
            let (symbol, record) = &records.described[0];
            let receipt = record
                .handle
                .local_graph()
                .unwrap()
                .semantic_receipt(record.handle.id(), &target)
                .unwrap();
            let authorities =
                jai_base::HashMap::from_iter([(symbol.clone(), TypeValueAuthority::Static {
                    record: record.handle.clone(),
                    source: record.source,
                    receipt: receipt.clone(),
                })]);
            let placements = machine
                .place_bound_type_info_image(
                    records,
                    &authorities,
                    super::super::image_placement::ReflectionPlacement::SelectedRecords({
                        let store = record.handle.local_graph().unwrap();
                        let canonical = Machine::execution_selects_record(
                            &b_image,
                            &Records(RefCell::new(vec![])),
                            store,
                            record.handle.id(),
                            record.source,
                            receipt,
                        )
                        .unwrap();
                        canonical.then(|| symbol.clone()).into_iter().collect()
                    }),
                    None,
                )
                .unwrap();
            assert_eq!(
                placements[symbol].reflection.as_ref().unwrap().handle,
                record.handle
            );
            placements[symbol].address()
        };
        let mut selected = [0; 2];
        for index in order {
            selected[index] = place_box(&mut boxed, views[index].1);
        }
        assert_ne!(selected[0], selected[1]);
        for (index, (_, record, _, size)) in views.iter().enumerate() {
            assert_eq!(boxed.memory.bytes(selected[index], 1).unwrap(), [*size]);
            assert_eq!(place_box(&mut boxed, record), selected[index]);
        }
        assert_ne!(place_box(&mut boxed, &alias_record), selected[1]);
        let key = (image.owner, ty, target);
        assert_eq!(
            boxed.metadata().type_infos[&key].ready().unwrap().address(),
            selected[1]
        );
        assert!(
            boxed.metadata().alternate_type_infos[&key]
                .iter()
                .all(|other| other.address() != selected[1])
        );
        let mut machine = Machine::new().unwrap();
        let mut addresses = [0; 2];
        for index in order {
            let (image, records, ..) = views[index];
            let program = Records(RefCell::new(vec![records.clone()]));
            addresses[index] = machine.type_info_address(image, &program, ty).unwrap();
        }
        assert_ne!(addresses[0], addresses[1]);
        let no_new_records = Records(RefCell::new(vec![]));
        assert_eq!(
            machine
                .type_info_address(&alias_image, &no_new_records, ty)
                .unwrap(),
            addresses[1]
        );
        assert_eq!(
            machine
                .type_info_address(&image, &no_new_records, ty)
                .unwrap(),
            addresses[order[0]]
        );
        for (index, (image, _, receipt, size)) in views.iter().enumerate() {
            let address = addresses[index];
            assert_eq!(
                machine
                    .type_info_address(image, &no_new_records, ty)
                    .unwrap(),
                address
            );
            assert_eq!(machine.memory.bytes(address, 1).unwrap(), [*size]);
            machine.verify_type_info_receipt(address, receipt).unwrap();
        }
        let (symbol, record) = &a_record.described[0];
        let wrong = jai_base::HashMap::from_iter([(symbol.clone(), TypeValueAuthority::Static {
            record: record.handle.clone(),
            source: record.source,
            receipt: b_receipt.clone(),
        })]);
        assert!(
            machine
                .load_bound_type_info_image(&a_record, &wrong, false, None)
                .is_err()
        );
        assert!(machine.metadata().symbols.is_empty());
    }
}

fn integer_type_reservation() -> (jai_jir::FrozenSemanticImage, Bodies, TypeId, TypeId) {
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;

    let mut fixture = Fixture::new();
    let described = fixture.primitive(PrimitiveType::S64);
    let ty = fixture.primitive(PrimitiveType::Type);
    let constant = fixture.constants.intern(ConstantValue::Type(described));
    let definition = fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Type_Info_Integer".into(),
            source_fingerprint: 0,
        });
    // This is a VM layout-consumer fixture, not a model of stock Preload.
    fixture
        .aggregates
        .get_mut(definition)
        .unwrap()
        .publish_test_fields(vec![(
            "size_witness".into(),
            jai_semantic_model::test_fixtures::default_field(described),
            Vec::new(),
        )]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut fixture.aggregates,
        definition,
    );
    fixture
        .aggregates
        .get_mut(definition)
        .unwrap()
        .source_complete = true;
    let layout = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![ty]));
    let entry = builder.create_block();
    let result = builder.append_constant(entry, ty, constant, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.flags.runtime = false;
    let stores = fixture.stores.finish();
    let image = jai_jir::FrozenSemanticImage::from_image_records_with_roots(
        &stores.image_records(),
        fixture.target,
        jai_semantic_model::MetadataOwnerId(1),
        [],
        [],
        jai_jir::FrozenSemanticRoots::default()
            .with_type_reservations([described])
            .with_reservation_layouts([("Type_Info_Integer", layout)]),
        [&function],
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), function);
    (image, bodies, described, ty)
}

#[test]
fn selected_descriptor_completes_only_its_canonical_reservation() {
    let (base, bodies, ty, _) = integer_type_reservation();
    let target = *base.target();
    let mut stores = base.source_stores().clone().builder();
    let d = stores.aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "Type_Info".into(),
        source_fingerprint: 0,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(&mut stores.aggregates, d);
    stores.aggregates.get_mut(d).unwrap().source_complete = true;
    stores.types.intern(Type::Aggregate {
        definition: d,
        arguments: vec![],
    });
    let mut issue = |owner, tag| {
        let mut infos = TypeInfoStore::new();
        infos.set_metadata_owner(owner);
        let id = infos
            .type_info(&mut stores.construction(), ty, &target)
            .unwrap();
        let mut record = record_image(&infos, ty, tag, None);
        // The layout-consumer fixture reserves one s64 field, not stock Preload.
        record.image.bytes.truncate(8);
        record.image.allocations[0].size = 8;
        (id, infos.capture_graph(id), record)
    };
    let primary = base.execution_owner();
    let rival = jai_semantic_model::MetadataOwnerId(primary.0 + 1);
    let (id, canonical, primary_record) = issue(primary, 0x32);
    let (other, alternate, alternate_record) = issue(rival, 0x71);
    assert_eq!(id, other);
    let layout = base
        .demand_manifest()
        .descriptor_layout("Type_Info_Integer")
        .unwrap();
    let frozen = jai_jir::FrozenSemanticImage::from_function_with_roots(
        stores.finish(),
        target,
        primary,
        [
            (primary, (*canonical).clone()),
            (rival, (*alternate).clone()),
        ],
        [],
        jai_jir::FrozenSemanticRoots::new([], [], [(primary, id), (rival, other)], [])
            .with_type_reservations([ty])
            .with_reservation_layouts([("Type_Info_Integer", layout)]),
        &bodies.functions[&key(1)],
    )
    .unwrap();
    let image = Image::from_frozen(&frozen);
    let k = (image.owner, ty, target);
    for rival_first in [true, false] {
        let program = Records(RefCell::new(vec![
            primary_record.clone(),
            alternate_record.clone(),
        ]));
        let mut m = Machine::new().unwrap();
        let mut rival_address = None;
        if rival_first {
            rival_address = Some(
                m.record_placement(&image, &program, rival, other)
                    .unwrap()
                    .address(),
            );
            assert!(!m.metadata().type_infos.contains_key(&k));
        }
        let nominal = m.reserve_type_value(&image, ty, None).unwrap();
        let reserved = m.metadata().type_infos[&k].root().address();
        assert_eq!(
            nominal.initialized_bytes(0..8).unwrap(),
            &reserved.to_le_bytes()
        );
        if !rival_first {
            rival_address = Some(
                m.record_placement(&image, &program, rival, other)
                    .unwrap()
                    .address(),
            );
        }
        let alternate = rival_address.unwrap();
        assert_ne!(alternate, reserved);
        assert!(m.metadata().type_infos[&k].ready().is_none());
        let boxed = m
            .selected_record_placement(&image, &program, primary, id)
            .unwrap()
            .address();
        assert_eq!(boxed, reserved);
        assert_eq!(
            m.metadata().type_infos[&k].ready().unwrap().address(),
            reserved
        );
        assert_eq!(m.type_info_address(&image, &program, ty).unwrap(), reserved);
        assert_eq!(
            m.record_placement(&image, &program, primary, id)
                .unwrap()
                .address(),
            reserved
        );
        assert_eq!(
            m.selected_record_placement(&image, &program, rival, other)
                .unwrap()
                .address(),
            alternate
        );
        assert_eq!(m.memory.bytes(reserved, 8).unwrap(), [
            0x32, 0, 0, 0, 0, 0, 0, 0
        ]);
        assert_eq!(m.memory.bytes(alternate, 8).unwrap(), [
            0x71, 0, 0, 0, 0, 0, 0, 0
        ]);
        assert_eq!(m.metadata().alternate_type_infos[&k].len(), 1);
        assert!(program.0.borrow().is_empty());
    }
}

#[test]
fn executable_type_constant_reserves_without_publishing_reflection() {
    let (image, bodies, described, _) = integer_type_reservation();
    let mut machine = Machine::new().unwrap();
    let super::super::Outcome::Returned(returned) = machine
        .run(
            bodies.execution_inputs(&Image::from_frozen(&image)),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("Type constant must return");
    };
    let projection = Arc::new(returned).projection(0).unwrap();
    assert_eq!(
        projection
            .type_value()
            .unwrap()
            .unwrap()
            .reference()
            .type_id(),
        described
    );
    let metadata = machine.metadata();
    assert_eq!(metadata.type_infos.len(), 1);
    assert!(
        metadata
            .type_infos
            .values()
            .all(|placement| placement.ready().is_none())
    );
}

#[test]
fn checked_type_leaf_copies_replace_and_split_with_the_original_reference() {
    use crate::machine::reference::retained_type_value;
    use crate::machine::{ProducedValueInput, ProducedValuePlacement};
    let (image, _, described, ty) = integer_type_reservation();
    let image = Arc::new(image);
    let source = jai_semantic_model::TypeInfoSource {
        ty: image
            .source_stores()
            .records()
            .type_reference(described)
            .unwrap(),
        target: *image.target(),
    };
    let code_owner = jai_codetree::CodeSemanticOwner {
        source: jai_base::SourceOwnerIdentity::Template(
            jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([33; 32])),
        ),
        file: jai_base::FileId(1),
        revision: jai_base::SourceRevision(1),
    };
    let first = crate::CheckedTypeLeaf {
        issuer: jai_semantic_model::OriginalResultIdentity::fresh().unwrap(),
        store_owner: source.ty.owner(),
        source: code_owner,
        expression_slot: 2,
    };
    let neighbor = crate::CheckedTypeLeaf {
        expression_slot: 3,
        ..first
    };
    let other = crate::CheckedTypeLeaf {
        issuer: jai_semantic_model::OriginalResultIdentity::fresh().unwrap(),
        ..first
    };
    let mut machine = Machine::new().unwrap();
    let mut place = |leaf| {
        ProducedValuePlacement::new(Arc::clone(&image), ty, ProducedValueInput::CheckedType {
            source,
            leaf,
        })
        .unwrap()
        .advance(&mut machine)
        .unwrap()
    };
    let a = place(first);
    for (key, b) in [(neighbor, place(neighbor)), (other, place(other))] {
        // Equal nominal Types share actual descriptor bytes, not original uses.
        assert_eq!(a.bytes().unwrap(), b.bytes().unwrap());
        let mut copy = a.representation().project(0..8).unwrap();
        assert_eq!(
            retained_type_value(&copy).unwrap().unwrap().checked_leaf(),
            Some(first)
        );
        let prefix = copy.project(0..4).unwrap();
        assert!(retained_type_value(&prefix).unwrap().is_none());
        drop(copy.replace(0..4, b.representation(), 0..4).unwrap());
        assert!(retained_type_value(&copy).is_err());
        assert_eq!(a.type_value().unwrap().unwrap().checked_leaf(), Some(first));
        drop(copy.replace(0..8, b.representation(), 0..8).unwrap());
        assert_eq!(
            retained_type_value(&copy).unwrap().unwrap().checked_leaf(),
            Some(key)
        );
        let plain = jai_memory::Representation::initialized(a.bytes().unwrap()).unwrap();
        drop(copy.replace(0..8, &plain, 0..8).unwrap());
        assert!(retained_type_value(&copy).unwrap().is_none());
    }
    let (other_image, _, other_type, _) = integer_type_reservation();
    let crossed = crate::CheckedTypeLeaf {
        store_owner: other_image
            .source_stores()
            .records()
            .type_reference(other_type)
            .unwrap()
            .owner(),
        ..first
    };
    assert_ne!(crossed.store_owner, first.store_owner);
    assert!(
        machine
            .reserve_type_value(
                &Image::from_frozen(&image),
                described,
                Some((source, crossed))
            )
            .is_err()
    );
    let unstamped = machine
        .reserve_type_value(&Image::from_frozen(&image), described, None)
        .unwrap();
    assert!(
        retained_type_value(&unstamped)
            .unwrap()
            .unwrap()
            .checked_leaf()
            .is_none()
    );
}

#[test]
fn produced_selected_reflection_authenticates_and_reuses_exact_issuance() {
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;

    use crate::Value;
    use crate::machine::{
        Fault, ProducedValueInput, ProducedValuePlacement, ReferenceInterpretation,
    };

    let mut fixture = Fixture::new();
    let ty = fixture.primitive(PrimitiveType::S64);
    let [base, _integer] = ["Type_Info", "Type_Info_Integer"].map(|name| {
        let definition = fixture
            .aggregates
            .declare(jai_semantic_model::AggregateKey {
                kind: jai_semantic_model::AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: 0,
            });
        fixture
            .aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(vec![(
                "witness".into(),
                jai_semantic_model::test_fixtures::default_field(ty),
                Vec::new(),
            )]);
        jai_semantic_model::test_fixtures::complete_empty_member_products(
            &mut fixture.aggregates,
            definition,
        );
        fixture
            .aggregates
            .get_mut(definition)
            .unwrap()
            .source_complete = true;
        fixture.types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    });
    let ptr = fixture.types.intern(Type::Pointer {
        pointee: base,
        typed: true,
    });
    let [a, b, impostor] = [1, 2, 1].map(|owner| {
        let mut infos = TypeInfoStore::new();
        infos.set_metadata_owner(jai_semantic_model::MetadataOwnerId(owner));
        infos
            .type_info(&mut fixture.stores.construction(), ty, &fixture.target)
            .unwrap();
        infos
    });
    let [a_handle, b_handle, wrong_handle] = [&a, &b, &impostor].map(|store| {
        crate::TypeInfoHandle::local(store, store.record_of(ty, &fixture.target).unwrap())
    });
    assert_eq!(a_handle.id(), wrong_handle.id());
    assert_eq!(a_handle.owner_id(), wrong_handle.owner_id());
    assert_eq!(
        a_handle.local_record().unwrap().source,
        wrong_handle.local_record().unwrap().source
    );
    let roots = jai_jir::FrozenSemanticRoots::new(
        [ptr],
        [],
        [&a_handle, &b_handle].map(|handle| (handle.owner_id().unwrap(), handle.id())),
        [],
    )
    .with_layout_types([ptr]);
    let image = Arc::new(
        jai_jir::FrozenSemanticImage::from_functions_with_roots(
            fixture.stores.finish(),
            fixture.target,
            a_handle.owner_id().unwrap(),
            [&a, &b].map(|store| {
                (
                    store.metadata_owner().unwrap(),
                    jai_semantic_model::TypeInfoGraph::from((*store).clone()),
                )
            }),
            [],
            roots,
            std::iter::empty::<&Function>(),
        )
        .unwrap(),
    );
    let placement = |handle| {
        ProducedValuePlacement::new(
            Arc::clone(&image),
            ptr,
            ProducedValueInput::Value(Value::TypeInfo(handle)),
        )
        .unwrap()
    };
    let mut machine = Machine::new().unwrap();
    let mut first = placement(a_handle.clone());
    assert!(
        first
            .advance_with_selected_reflection(&mut machine, None, |_, _| {
                Err(Fault::new("encoder refused before placement"))
            })
            .is_err()
    );
    let first = first
        .advance_with_selected_reflection(&mut machine, None, |_, selected| {
            assert_eq!(selected, &a_handle);
            Ok(record_image(&a, ty, 0x11, None))
        })
        .unwrap();
    let second = placement(b_handle.clone())
        .advance_with_selected_reflection(&mut machine, None, |_, selected| {
            assert_eq!(selected, &b_handle);
            Ok(record_image(&b, ty, 0x22, None))
        })
        .unwrap();
    let again = placement(a_handle.clone())
        .advance_with_selected_reflection(&mut machine, None, |_, _| {
            panic!("the exact descriptor should already be placed")
        })
        .unwrap();
    let wrong =
        placement(wrong_handle).advance_with_selected_reflection(&mut machine, None, |_, _| {
            panic!("a wrong issuer must be refused even with a ready matching nominal")
        });
    assert!(matches!(
        wrong,
        Err(crate::machine::ProducedValueError::Storage(_))
    ));
    assert_ne!(first.bytes().unwrap(), second.bytes().unwrap());
    assert_eq!(first.bytes().unwrap(), again.bytes().unwrap());
    let copy_image = Arc::new(
        jai_jir::FrozenSemanticImage::from_functions_with_roots(
            image.source_stores().clone(),
            *image.target(),
            a_handle.owner_id().unwrap(),
            [],
            [],
            jai_jir::FrozenSemanticRoots::default().with_layout_types([ptr]),
            std::iter::empty::<&Function>(),
        )
        .unwrap(),
    );
    assert!(
        copy_image
            .get_type_info(a_handle.owner_id().unwrap(), a_handle.id())
            .is_none()
    );
    let argument = crate::machine::ExecutionArgument::returned(
        crate::machine::MachineValue::from_projection(first.clone()),
    )
    .normalize(&crate::machine::ValueNormalizationAction::Project(0..8))
    .unwrap();
    let copied =
        ProducedValuePlacement::new(copy_image, ptr, ProducedValueInput::Argument(argument))
            .unwrap()
            .advance(&mut machine)
            .unwrap();
    assert_eq!(first.bytes().unwrap(), copied.bytes().unwrap());
    for (placed, expected) in [
        (first, &a_handle),
        (second, &b_handle),
        (again, &a_handle),
        (copied, &a_handle),
    ] {
        let mut fragments = placed.representation().interpretations(0..8).unwrap();
        let Some((ReferenceInterpretation::Reflection(reference), range)) = fragments.next() else {
            panic!("placement lost the reflection reference")
        };
        assert_eq!(range, 0..8);
        assert_eq!(reference.handle(), expected);
        assert!(std::ptr::eq(
            reference.selected_image().unwrap(),
            image.as_ref()
        ));
        assert!(fragments.next().is_none());
    }
}

fn fixture_record(
    fixture: &mut Fixture,
    name: &str,
    source_fingerprint: u64,
    compiler_abi: bool,
    fields: &[(&str, TypeId)],
) -> TypeId {
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
    use jai_semantic_model::{AggregateKey, AggregateKind, AggregateSourceId};

    let kind = AggregateKind::Struct;
    let definition = fixture.aggregates.declare(AggregateKey {
        kind,
        qualified_name: name.into(),
        source_fingerprint,
    });
    let range = jai_base::TextRange::new(0, 0);
    let source = if compiler_abi {
        AggregateSourceId::compiler_abi(source_fingerprint, range, kind, name)
    } else {
        AggregateSourceId::new(source_fingerprint, range)
    };
    fixture.aggregates.set_source(definition, source).unwrap();
    fixture
        .aggregates
        .get_mut(definition)
        .unwrap()
        .publish_test_fields(
            fields
                .iter()
                .map(|&(name, ty)| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(ty),
                        Vec::new(),
                    )
                })
                .collect(),
        );
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut fixture.aggregates,
        definition,
    );
    fixture
        .aggregates
        .get_mut(definition)
        .unwrap()
        .source_complete = true;
    fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

fn sealed_fixture_product(
    fixture: Fixture,
    function: Function,
    roots: jai_jir::FrozenSemanticRoots,
    infos: Option<jai_semantic_model::TypeInfoGraph>,
) -> crate::machine::ExecutableInputProduct {
    use jai_jir::{
        CertifiedJirProgram, ExecutableGraph, FrozenSemanticImage, JirCapabilitySet,
        JirCertificationIdentity, JirRootKind,
    };

    let target = fixture.target;
    let owner = jai_semantic_model::MetadataOwnerId(1);
    let entry = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
        universe: fixture.stores.universe_id(),
        ..key(1).identity().clone()
    });
    let image = FrozenSemanticImage::from_function_with_roots(
        fixture.stores.finish(),
        target,
        owner,
        infos.map(|infos| (owner, infos)),
        [],
        roots,
        &function,
    )
    .unwrap();
    let graph = ExecutableGraph::new(
        BTreeMap::from([(entry.clone(), function)]),
        Default::default(),
        Default::default(),
        [entry.clone()].into(),
    )
    .unwrap();
    let program = CertifiedJirProgram::seal(
        graph,
        image,
        JirRootKind::Program {
            entry: entry.clone(),
        },
        JirCertificationIdentity {
            universe: entry.universe,
            target,
            execution_owner: owner,
        },
        JirCapabilitySet::compile_time_vm(),
        None,
    )
    .unwrap();
    crate::machine::ExecutableInputProduct::new(Arc::new(program), None, target, None, entry, None)
}

#[test]
fn a_frozen_product_returns_only_concrete_compiler_message_layouts() {
    let make = |compiler_abi, fingerprint| {
        let mut f = Fixture::new();
        let word = f.primitive(PrimitiveType::S64);
        let message = fixture_record(&mut f, "Message", fingerprint, compiler_abi, &[(
            "workspace",
            word,
        )]);
        let file = fixture_record(&mut f, "Message_File", 0, true, &[("m", message)]);
        let nominal_only = fixture_record(&mut f, "Message_Phase", 0, true, &[("m", message)]);
        let nominal_pointer = f.types.intern(Type::Pointer {
            pointee: nominal_only,
            typed: true,
        });
        let mut b = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
        b.set_runtime(false);
        let entry = b.create_block();
        b.set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        let roots = jai_jir::FrozenSemanticRoots::new([nominal_pointer], [], [], [])
            .with_layout_types([message, file]);
        (
            sealed_fixture_product(f, b.finish().unwrap(), roots, None),
            message,
            file,
        )
    };
    let (canonical, message, file) = make(true, 0);
    assert_eq!(canonical.record_type("Message"), Some(message));
    assert_eq!(canonical.record_type("Message_File"), Some(file));
    assert_eq!(canonical.record_type("Message_Phase"), None);

    for fingerprint in [7, 0] {
        let (ordinary, message, file) = make(false, fingerprint);
        assert!(
            ordinary.certifies_type(message),
            "the user struct is retained but grants no Compiler layout"
        );
        assert_eq!(ordinary.record_type("Message"), None);
        assert_eq!(ordinary.record_type("Message_File"), Some(file));
    }
}

#[test]
fn certified_type_argument_reads_its_bound_descriptor_bytes() {
    use jai_jir::{FrozenSemanticRoots, MemberProjection, ValueClass};
    use jai_semantic_model::MetadataOwnerId;

    use crate::machine::{ExecutionInputs, Outcome};

    let mut f = Fixture::new();
    let word = f.primitive(PrimitiveType::S64);
    let tag = f.primitive(PrimitiveType::U32);
    let type_value = f.primitive(PrimitiveType::Type);
    let signed = f.primitive(PrimitiveType::Bool);
    let header = fixture_record(&mut f, "Type_Info", 0, true, &[
        ("type", tag),
        ("runtime_size", word),
    ]);
    let integer = fixture_record(&mut f, "Type_Info_Integer", 0, true, &[
        ("info", header),
        ("signed", signed),
    ]);
    let pointer = f.types.intern(Type::Pointer {
        pointee: header,
        typed: true,
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![type_value], vec![word]));
    b.set_runtime(false);
    let block = b.create_block();
    let denotation = b
        .add_block_parameter(block, type_value, ValueClass::Runtime)
        .unwrap();
    let pointer = b
        .append_cast(block, pointer, denotation, CastKind::Pointer, None)
        .unwrap();
    let parent = b
        .append_project_dereference(block, pointer, header, 8, None)
        .unwrap();
    let size = b
        .append_project_member(
            block,
            parent,
            MemberProjection::new("runtime_size", word, 8),
            None,
        )
        .unwrap();
    let size = b.append_load(block, size, None).unwrap();
    b.set_terminator(block, Terminator::Return { values: vec![size] }, None)
        .unwrap();
    let function = b.finish().unwrap();

    let owner = MetadataOwnerId(1);
    let mut infos = TypeInfoStore::new();
    infos.set_metadata_owner(owner);
    let id = infos
        .type_info(&mut f.stores.construction(), word, &f.target)
        .unwrap();
    let omitted = infos
        .type_info(&mut f.stores.construction(), tag, &f.target)
        .unwrap();
    let symbol = id.image_symbol();
    // Use the ordinary lowering encoder but publish a deliberately distinct
    // size witness: this test must read the attached bytes, not recompute 8.
    let byte = f.primitive(PrimitiveType::U8);
    let literal = f.types.intern(Type::FixedArray {
        element: byte,
        length: 8,
    });
    let mut encoded = crate::DataImageBuilder::new(&f.types, &f.aggregates, f.target);
    let aggregate = |ty, fields: Vec<_>| {
        crate::Value::Aggregate(crate::AggregateValue {
            ty,
            fields: fields.into_iter().collect(),
        })
    };
    let member = |name: &str, value| (crate::AggregateKey::Member(name.into()), value);
    let witness = 57_i64;
    encoded
        .add_type_info_root(
            symbol.clone(),
            integer,
            header,
            aggregate(integer, vec![
                member(
                    "info",
                    aggregate(header, vec![
                        member(
                            "type",
                            crate::Value::Integer(
                                i64::from(infos.get(id).unwrap().kind.tag().unwrap()).into(),
                            ),
                        ),
                        member("runtime_size", crate::Value::Integer(witness.into())),
                    ]),
                ),
                member("signed", crate::Value::Bool(true)),
            ]),
        )
        .unwrap();
    encoded
        .add_root(
            jai_jir::ctfe_literal_symbol(owner, 17),
            literal,
            crate::Value::RawBytes {
                bytes: vec![7; 8],
                relocations: Vec::new(),
            },
        )
        .unwrap();
    let data = Arc::new(encoded.build().unwrap());
    let roots = FrozenSemanticRoots::from_data_image(&data);
    let mut selection = FrozenSemanticRoots::new([], [], [(owner, id), (owner, omitted)], [])
        .with_type_reservations([word, tag])
        .with_reservation_layouts([("Type_Info", header), ("Type_Info_Integer", integer)]);
    selection.merge(roots).unwrap();
    let product = sealed_fixture_product(f, function, selection, Some(infos.into()))
        .with_type_info_data(Arc::clone(&data));
    check_sealed_literal_images(&product, data, literal);
    let entry = product.body().clone();
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(product.clone());
    let mut machine = Machine::new().unwrap();
    let mut execute = |ty| {
        let argument = machine
            .arguments(&product.image(), &inputs, &entry, &[ConstantValue::Type(
                ty,
            )])
            .unwrap();
        machine.run(
            Rc::clone(&inputs),
            &entry,
            &argument,
            None,
            jai_engine::RuntimeCheckMode::FATAL,
        )
    };
    let Outcome::Returned(value) = execute(word).unwrap() else {
        panic!("the certified descriptor is readable")
    };
    assert_eq!(value.bytes(0).unwrap(), &witness.to_le_bytes());
    // The second Type was selected and can be reserved, but has no bytes.
    let fault = execute(tag).err().unwrap();
    assert_eq!(
        fault.message,
        format!("this program makes no Type_Info records (type {})", tag.0)
    );

    let image = product.image();
    let issuer = image.type_infos.unwrap();
    let import = crate::CtfeTypeInfoImport {
        owner,
        id,
        source: issuer.get(id).unwrap().source,
        issuer: issuer.identity(),
    };
    let global = "selected-global";
    let ordinary_data = "selected-ordinary";
    let ordinary = DataImage {
        bytes: vec![0x67; 8],
        roots: Vec::new(),
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: ordinary_data.into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: Vec::new(),
    };
    machine.load_data_image(&ordinary, None).unwrap();
    let data = DataImage {
        bytes: vec![0; 16],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: global.into(),
            ty: type_value,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: global.into(),
            offset: 0,
            size: 16,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: [(0, symbol.as_str()), (8, ordinary_data)]
            .into_iter()
            .map(|(offset, target)| jai_semantic_model::DataImageRelocation {
                offset,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation(target.into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            })
            .collect(),
    };
    let mut wrong_target = import.clone();
    wrong_target.source.target = TargetSpec::of(jai_semantic_model::Target::LinuxArm64);
    let mut foreign_issuer = import.clone();
    foreign_issuer.issuer = TypeInfoStore::new().identity();
    for wrong in [wrong_target, foreign_issuer.clone()] {
        let fault = machine
            .load_ctfe_global_data(&data, &[wrong], &product)
            .unwrap_err();
        assert!(
            fault
                .message
                .contains("outside its original owner or target")
        );
        assert!(!machine.metadata().symbols.contains_key(global));
    }
    for _ in 0..2 {
        machine
            .load_ctfe_global_data(&data, std::slice::from_ref(&import), &product)
            .unwrap();
    }
    let fault = machine
        .load_ctfe_global_data(&data, &[foreign_issuer], &product)
        .unwrap_err();
    assert!(
        fault
            .message
            .contains("outside its original owner or target")
    );
    let metadata = machine.metadata();
    let expected = metadata.type_infos[&(image.owner, word, *image.target)]
        .root()
        .address();
    let ordinary = metadata.symbols[ordinary_data].address();
    assert!(!metadata.symbols.contains_key(&symbol));
    drop(metadata);
    assert_eq!(
        machine.symbol_bytes(global, 16).unwrap(),
        [expected.to_le_bytes(), ordinary.to_le_bytes()].concat()
    );
}

fn seal_fixture_initializers(
    product: &crate::machine::ExecutableInputProduct,
    globals: Arc<DataImage>,
    data: Arc<DataImage>,
    arrays: Vec<(u32, TypeId)>,
    providers: &jai_base::HashMap<
        jai_semantic_model::ExecutableCallableIdentity,
        Arc<jai_semantic_model::SelectedForeignProvider>,
    >,
) -> Result<jai_jir::CertifiedJirProgram, Vec<jai_jir::VerifyError>> {
    let issuer = product.certified_reference().unwrap();
    let program = issuer.program();
    let image = program.image();
    jai_jir::CertifiedJirProgram::seal_ctfe_with_globals(
        program.graph().clone(),
        image.clone(),
        program.root_kind().clone(),
        jai_jir::JirCertificationIdentity {
            universe: image.universe_id(),
            target: *image.target(),
            execution_owner: image.execution_owner(),
        },
        jai_jir::CtfeGlobalImages {
            globals,
            descriptors: Some(jai_jir::CtfeDescriptorImage {
                image: data,
                arrays,
            }),
        },
        providers,
        std::num::NonZeroU8::MIN,
    )
}

fn check_sealed_literal_images(
    product: &crate::machine::ExecutableInputProduct,
    data: Arc<DataImage>,
    ty: TypeId,
) {
    let issuer = product.certified_reference().unwrap();
    let program = issuer.program();
    let image = program.image();
    let owner = image.execution_owner();
    let name = jai_jir::ctfe_literal_symbol(owner, 17);
    let mut builder =
        crate::DataImageBuilder::new(image.types(), image.aggregates(), *image.target());
    builder
        .add_root(name.clone(), ty, crate::Value::RawBytes {
            bytes: vec![7; 8],
            relocations: Vec::new(),
        })
        .unwrap();
    let mut duplicate = builder.build().unwrap();
    let seal = |globals| {
        seal_fixture_initializers(
            product,
            globals,
            Arc::clone(&data),
            vec![(17, ty)],
            &Default::default(),
        )
    };
    // Equal shape, different initializer. Neither a changed byte nor a new
    // relocation can manufacture a second owner for the same site.
    duplicate.bytes[0] = 8;
    assert!(seal(Arc::new(duplicate.clone())).is_err());
    duplicate.bytes[0] = 7;
    duplicate
        .relocations
        .push(jai_semantic_model::DataImageRelocation {
            offset: 0,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation(name.clone()),
            addend: 0,
            callable: None,
            callable_signature: None,
        });
    assert!(seal(Arc::new(duplicate.clone())).is_err());
    let globals = Arc::new(DataImage {
        bytes: Vec::new(),
        allocations: Vec::new(),
        roots: Vec::new(),
        relocations: Vec::new(),
    });
    let certified = seal(Arc::clone(&globals)).unwrap();
    let paired = crate::machine::ExecutableInputProduct::new(
        Arc::new(certified),
        None,
        *image.target(),
        None,
        product.body().clone(),
        None,
    )
    .with_type_info_data(Arc::clone(&data));
    let mut machine = Machine::new().unwrap();
    let record = image
        .execution_type_infos()
        .unwrap()
        .iter()
        .find(|info| {
            data.roots
                .iter()
                .any(|root| root.symbol == info.id.image_symbol())
        })
        .unwrap()
        .id;
    assert!(
        machine
            .selected_record_placement(&paired.image(), &paired, owner, record)
            .is_err()
    );
    let other = paired
        .clone()
        .with_type_info_data(Arc::new((*data).clone()));
    assert!(
        machine
            .load_ctfe_global_data(&globals, &[], &other)
            .is_err()
    );
    assert!(
        machine
            .load_ctfe_global_data(&(*globals).clone(), &[], &paired)
            .is_err()
    );
    assert!(machine.image_backing(&name).is_none());
    // An untyped image allocation of exactly the right size is not a literal.
    duplicate.relocations.clear();
    let mut conflict = Machine::new().unwrap();
    conflict.load_data_image(&duplicate, None).unwrap();
    assert!(
        conflict
            .load_ctfe_global_data(&globals, &[], &paired)
            .is_err()
    );
    // The same declared workspace site may have been placed by
    // an earlier ordinary CTFE entry. Reuse its lifetime, never replay bytes.
    let mut prior = Machine::new().unwrap();
    prior
        .load_ctfe_global_data(&duplicate, &[], product)
        .unwrap();
    let address = prior.metadata().symbols[&name].address();
    prior.memory.write(address, &[9]).unwrap();
    prior.load_ctfe_global_data(&globals, &[], &paired).unwrap();
    assert_eq!(prior.metadata().symbols[&name].address(), address);
    assert_eq!(prior.symbol_bytes(&name, 1).unwrap(), [9]);
    machine
        .load_ctfe_global_data(&globals, &[], &paired)
        .unwrap();
    let address = machine.metadata().symbols[&name].address();
    machine.memory.write(address, &[9]).unwrap();
    let marker = machine.memory.reserve(1, 1).unwrap();
    machine
        .load_ctfe_global_data(&globals, &[], &paired)
        .unwrap();
    assert_eq!(machine.memory.reserve(1, 1).unwrap(), marker + 1);
    assert_eq!(machine.metadata().symbols[&name].address(), address);
    assert_eq!(machine.symbol_bytes(&name, 1).unwrap(), [9]);
    machine
        .selected_record_placement(&paired.image(), &paired, owner, record)
        .unwrap();
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn exact_paired_reflection_reuses_private_foreign_slots_without_a_loader() {
    run_isolated(
        &jai_test_support::child_test_path!(
            exact_paired_reflection_reuses_private_foreign_slots_without_a_loader
        ),
        check_paired_private_foreign_slots,
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn check_paired_private_foreign_slots() {
    use jai_jir::{FrozenSemanticRoots, ValueClass};
    use jai_memory::ReferenceObservation::Complete;
    use jai_semantic_model::{
        CallingConvention, DataImageRelocation, DataImageRelocationTarget,
        ExecutableCallingConvention, MetadataOwnerId,
    };

    use crate::machine::{
        ExecutableInputProduct, ExecutionArgument, ExecutionInputs, Outcome,
        ReferenceInterpretation,
    };
    use crate::{AggregateKey, AggregateValue, Value};

    let temp = jai_test_support::TestRoot::new("paired-private-foreign");
    let library = super::cold_load::compile_shared(
        &temp,
        "descriptor",
        "#include <stdint.h>\nEXPORT uint64_t op(void) { return 73; }\n",
        false,
    );
    let mut f = Fixture::new();
    let word = f.primitive(PrimitiveType::U64);
    let byte = f.primitive(PrimitiveType::U8);
    let pointer = f.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let procedure = f.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![word],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let header = fixture_record(&mut f, "Type_Info", 0, true, &[("runtime_size", word)]);
    // Only the VM image seam is under test; the CLI fixtures cover the frontend
    // layout. Both child allocations are reached from one described record.
    let record_ty = fixture_record(&mut f, "Type_Info_Integer", 0, true, &[
        ("info", header),
        ("constant_storage", pointer),
        ("literal", pointer),
    ]);
    let owner = MetadataOwnerId(1);
    let mut infos = TypeInfoStore::new();
    infos.set_metadata_owner(owner);
    let record = infos
        .type_info(&mut f.stores.construction(), word, &f.target)
        .unwrap();
    let name = record.image_symbol();
    let private = format!("{name}.constant_storage");
    let literal = jai_jir::ctfe_literal_symbol(owner, 17);
    let literal_ty = f.types.intern(Type::FixedArray {
        element: byte,
        length: 8,
    });
    let private_ty = f.types.intern(Type::FixedArray {
        element: byte,
        length: 16,
    });
    let abi = ExecutableSignature {
        calling_convention: ExecutableCallingConvention::C,
        ..signature(Vec::new(), vec![word])
    };
    let provider = |file| {
        super::cold_load::fixture_provider(
            &library,
            "op",
            abi.clone(),
            file,
            f.stores.universe_id(),
        )
    };
    let selected = provider(451);
    let unselected = provider(452);
    let included = selected.callable_identity();
    let omitted = unselected.callable_identity();
    assert_ne!(included, omitted);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![procedure], vec![word]));
    builder.set_runtime(false);
    builder.register_signature(SignatureId(2), abi);
    let block = builder.create_block();
    let parameter = builder
        .add_block_parameter(block, procedure, ValueClass::Runtime)
        .unwrap();
    let values = builder
        .append_call(
            block,
            Callee::Indirect {
                value: parameter,
                signature: SignatureId(2),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values }, None)
        .unwrap();
    let mut encoder = crate::DataImageBuilder::new(&f.types, &f.aggregates, f.target);
    let aggregate = |ty, fields: Vec<(&str, Value)>| {
        Value::Aggregate(AggregateValue {
            ty,
            fields: fields
                .into_iter()
                .map(|(name, value)| (AggregateKey::Member(name.into()), value))
                .collect(),
        })
    };
    let data_pointer = |target: &str| Value::DataPointer {
        target: target.into(),
        addend: Default::default(),
    };
    encoder
        .add_type_info_root(
            name.clone(),
            record_ty,
            header,
            aggregate(record_ty, vec![
                (
                    "info",
                    aggregate(header, vec![("runtime_size", Value::Integer(8_i64.into()))]),
                ),
                ("constant_storage", data_pointer(&private)),
                ("literal", data_pointer(&literal)),
            ]),
        )
        .unwrap();
    encoder
        .add_root(literal.clone(), literal_ty, Value::RawBytes {
            bytes: vec![7; 8],
            relocations: Vec::new(),
        })
        .unwrap();
    encoder
        .add_root_with_alignment(
            private.clone(),
            private_ty,
            Value::RawBytes {
                bytes: vec![0; 16],
                relocations: [(0, included.clone()), (8, omitted)]
                    .into_iter()
                    .map(|(offset, callable)| DataImageRelocation {
                        offset,
                        target: DataImageRelocationTarget::Function("op".into()),
                        addend: 0,
                        callable: Some(callable),
                        callable_signature: Some(procedure),
                    })
                    .collect(),
            },
            8,
        )
        .unwrap();
    let data = Arc::new(encoder.build().unwrap());
    assert!(
        data.allocations
            .iter()
            .all(|allocation| allocation.carrier.is_none())
    );
    let mut roots = FrozenSemanticRoots::new([], [], [(owner, record)], [])
        .with_reservation_layouts([("Type_Info", header), ("Type_Info_Integer", record_ty)]);
    roots
        .merge(FrozenSemanticRoots::from_data_image(&data))
        .unwrap();
    let product = sealed_fixture_product(f, builder.finish().unwrap(), roots, Some(infos.into()));
    let globals = Arc::new(DataImage {
        bytes: Vec::new(),
        allocations: Vec::new(),
        roots: Vec::new(),
        relocations: Vec::new(),
    });
    let certified = seal_fixture_initializers(
        &product,
        Arc::clone(&globals),
        Arc::clone(&data),
        vec![(17, literal_ty)],
        &[(included, Arc::clone(&selected))].into_iter().collect(),
    )
    .unwrap();
    let paired = ExecutableInputProduct::new(
        Arc::new(certified),
        None,
        *product.image().target,
        None,
        product.body().clone(),
        None,
    )
    .with_type_info_data(data);

    let mut cold = Machine::new().unwrap();
    let fault = cold
        .load_ctfe_global_data(&globals, &[], &paired)
        .unwrap_err();
    assert!(
        fault
            .message
            .contains("cannot initialize foreign procedure `op` during a read-only query")
    );
    assert!(cold.native_libraries().symbols.is_empty());
    assert!(cold.metadata().type_infos.is_empty());
    assert!(cold.metadata().symbols.is_empty());

    let mut machine = Machine::new().unwrap();
    // This parameterized raw VM entry is not a #run result consumer. Test
    // placement directly; the fixture has no constructor or callback resources.
    assert!(
        machine
            .place_ctfe_global_data(
                &globals,
                &[],
                &paired,
                None,
                Some(|_, _| { panic!("the native fixture must not emit loader output") })
            )
            .unwrap()
            .is_none()
    );
    let root = machine
        .selected_record_placement(&paired.image(), &paired, owner, record)
        .unwrap();
    assert!(!machine.metadata().symbols.contains_key(&private));
    assert!(machine.image_backing(&literal).is_some());
    let contents = machine
        .memory
        .domain()
        .read_reference(&root.storage, 24)
        .unwrap();
    let Complete(ReferenceInterpretation::Storage(storage)) = contents.reference(8..16).unwrap()
    else {
        panic!("the record must refer to the private constant storage")
    };
    let read = |machine: &Machine, offset| {
        machine
            .memory
            .domain()
            .read_reference(&storage.offset_bytes(offset).unwrap(), 8)
            .unwrap()
    };
    // This fixture has no constructors or callbacks, so the raw typed entry
    // suffices to check invocation without involving CTFE result publication.
    let invoke = |machine: &mut Machine, value| {
        let argument = ExecutionArgument::encoded(value, machine);
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(paired.clone());
        machine.run(
            inputs,
            paired.body(),
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
    };
    let value = read(&machine, 0);
    let Complete(ReferenceInterpretation::ForeignProcedure(binding)) =
        value.reference(0..8).unwrap()
    else {
        panic!("the selected private scalar must retain a real foreign binding")
    };
    assert!(Arc::ptr_eq(&binding.provider, &selected));
    let Outcome::Returned(result) = invoke(&mut machine, value).unwrap() else {
        panic!("the selected scalar must be callable")
    };
    assert_eq!(result.bytes(0).unwrap(), &73_u64.to_le_bytes());

    let marker = machine.memory.reserve(1, 1).unwrap();
    machine
        .load_ctfe_global_data(&globals, &[], &paired)
        .unwrap();
    assert_eq!(machine.memory.reserve(1, 1).unwrap(), marker + 1);
    let reused = machine
        .selected_record_placement(&paired.image(), &paired, owner, record)
        .unwrap();
    assert_eq!(reused.address(), root.address());
    assert!(!machine.metadata().symbols.contains_key(&private));
    let value = read(&machine, 8);
    assert!(matches!(
        value.reference(0..8).unwrap(),
        Complete(ReferenceInterpretation::UnavailableProcedure(_))
    ));
    let Err(fault) = invoke(&mut machine, value) else {
        panic!("an unselected identity cannot borrow the already loaded symbol")
    };
    assert!(
        fault
            .message
            .contains("no admitted body for data procedure `op`")
    );
}
