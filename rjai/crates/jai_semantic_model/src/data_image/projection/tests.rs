use std::collections::BTreeSet;

use super::*;
use crate::{SemanticUniverseId, StorageKeyReference, Target, ValueKeyDomain};

fn local(allocation: AllocationIdentity, displacement: i128) -> AllocationReferenceKey {
    AllocationReferenceKey {
        allocation,
        displacement,
        view_origin: None,
    }
}

fn value<R: Clone>(references: &[R]) -> StorageValueKey<R> {
    StorageValueKey::new(
        references
            .iter()
            .enumerate()
            .map(|(group, _)| StorageKeyRun::Reference {
                group,
                source: 0,
                length: 8,
                initialized: true,
            }),
        &references
            .iter()
            .map(|reference| StorageKeyReference {
                interpretation: reference.clone(),
                width: 8,
            })
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

fn project(reference: &AllocationReferenceKey) -> Result<OutputReference, ()> {
    Ok(OutputReference::Allocation(*reference))
}

fn typed_value(
    universe: SemanticUniverseId,
    ty: u32,
    first: AllocationReferenceKey,
    second: AllocationReferenceKey,
) -> NormalizedValueKey<u32, AllocationReferenceKey> {
    NormalizedValueKey {
        domain: ValueKeyDomain {
            universe,
            target: TargetSpec::of(Target::LinuxX64),
        },
        ty,
        storage: value(&[first, second, first]),
    }
}

fn type_identity(ty: &u32) -> Result<Vec<u8>, ()> {
    match ty {
        11 | 41 => Ok(b"record".to_vec()),
        13 => Ok(b"pointer".to_vec()),
        _ => Err(()),
    }
}

#[test]
fn value_projection_selects_each_equal_reference_object_by_its_group() {
    let allocation = AllocationIdentity::fresh().unwrap();
    let reference = local(allocation, 0);
    let selected = typed_value(SemanticUniverseId::fresh(), 11, reference, reference);
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut output = OutputProjectionBuilder::new_exact(&target);
    let mut groups = Vec::new();
    output
        .value_identity_bytes(
            &selected,
            |_, ty| type_identity(ty),
            |_, group, actual| {
                assert_eq!(*actual, reference);
                groups.push(group);
                Ok::<_, ()>(OutputReference::Absolute(group.into()))
            },
        )
        .unwrap();
    assert_eq!(groups, [0, 1, 2]);
}

fn projected_type(
    records: &crate::SemanticRecords<'_>,
    output: &mut OutputProjectionBuilder,
    ty: TypeId,
) -> Result<Vec<u8>, ()> {
    records
        .type_fingerprint_with_values(ty, |selected| {
            output
                .value_identity_bytes(
                    selected,
                    |output, ty| projected_type(records, output, *ty),
                    |_, _, reference| match reference {
                        ReferenceValueKey::Storage(reference) => {
                            Ok(OutputReference::Allocation(*reference))
                        },
                        _ => Err(()),
                    },
                )
                .ok()
        })
        .map(|identity| identity.0.to_vec())
        .ok_or(())
}

#[test]
fn allocation_preparation_preserves_aliases_and_rolls_back_nested_records() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let root = AllocationIdentity::fresh().unwrap();
    let nested = AllocationIdentity::fresh().unwrap();
    let mut output = OutputProjectionBuilder::new_exact(&target);
    assert_eq!(output.allocation_ordinal(root), 0);

    let refused: Result<u64, &str> = output.prepare_allocation(root, |output| {
        output.append_record(b"discarded root");
        output.prepare_allocation(nested, |output| {
            output.append_record(b"discarded nested");
            Ok(())
        })?;
        Err("backing unavailable")
    });
    assert_eq!(refused, Err("backing unavailable"));
    assert_eq!(
        output.prepare_allocation(root, |output| {
            output.append_record(b"root");
            assert_eq!(
                output.prepare_allocation(root, |_| -> Result<(), ()> {
                    panic!("a back-reference must not prepare the same allocation again")
                })?,
                0
            );
            assert_eq!(
                output.prepare_allocation(nested, |output| {
                    output.append_record(b"nested");
                    Ok(())
                })?,
                1
            );
            Ok::<_, ()>(())
        }),
        Ok(0)
    );
    let actual = output.finish();

    let mut expected = OutputProjectionBuilder::new_exact(&target);
    assert_eq!(expected.allocation_ordinal(root), 0);
    expected
        .prepare_allocation(root, |output| {
            output.append_record(b"root");
            output.prepare_allocation(nested, |output| {
                output.append_record(b"nested");
                Ok::<_, ()>(())
            })?;
            Ok::<_, ()>(())
        })
        .unwrap();
    let expected = expected.finish();
    assert_eq!(actual.exact_material(), expected.exact_material());
    assert_eq!(actual.digest(), expected.digest());

    let mut siblings = OutputProjectionBuilder::new_exact(&target);
    siblings
        .prepare_allocation(root, |output| {
            output.append_record(b"root");
            Ok::<_, ()>(())
        })
        .unwrap();
    siblings
        .prepare_allocation(nested, |output| {
            output.append_record(b"nested");
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_ne!(actual.exact_material(), siblings.finish().exact_material());
}

#[test]
fn selected_allocation_material_contains_backing_and_is_independent_of_local_identity() {
    fn projected(byte: u8) -> Arc<[u8]> {
        let target = FrozenTarget::of(Target::LinuxX64);
        let allocation = AllocationIdentity::fresh().unwrap();
        let storage =
            StorageValueKey::<OutputReference>::new([StorageKeyRun::Bytes(vec![byte, 7])], &[])
                .unwrap();
        let mut output = OutputProjectionBuilder::new_exact(&target);
        output
            .prepare_allocation_storage(allocation, |_| Ok::<_, ()>((8, storage)))
            .unwrap();
        output.finish().exact_material().unwrap().clone()
    }

    assert_eq!(projected(3), projected(3));
    assert_ne!(projected(3), projected(4));
}

#[test]
fn source_material_is_shared_and_refusal_rolls_back_its_output_ordinal() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let source = |path: &str| jai_base::UnitInstanceKey {
        template: jai_base::UnitFingerprint::physical(path, "test", "test", "user"),
        parent: None,
        namespace_owner: None,
        file_namespace_owner: None,
        site: None,
        module_parameters: jai_base::ModuleParameterSetKey::empty(),
        profile: "test".into(),
        target: "test".into(),
        provenance: "user".into(),
    };
    let refused_source = source("/refused.jai");
    let selected_source = source("/selected.jai");
    let mut output = OutputProjectionBuilder::new_exact(&target);
    let refused: Result<(), &str> = output.transaction(|output| {
        assert_eq!(output.prepare_source_identity(&refused_source), 0);
        Err("selected reference is unavailable")
    });
    assert_eq!(refused, Err("selected reference is unavailable"));
    assert_eq!(output.prepare_source_identity(&selected_source), 0);
    assert_eq!(output.prepare_source_identity(&selected_source), 0);
    let selected = output.finish();
    let mut ordinary = OutputProjectionBuilder::new_exact(&target);
    assert_eq!(ordinary.prepare_source_identity(&selected_source), 0);
    let ordinary = ordinary.finish();
    assert_eq!(selected.digest(), ordinary.digest());
    assert_eq!(
        selected.exact_material(),
        ordinary.exact_material(),
        "refusal must roll back source records with the hash and correspondence map"
    );
}

#[test]
fn value_specialized_types_share_the_enclosing_output_allocation_namespace() {
    let owner = crate::SemanticStoreOwner::new();
    let mut construction = owner.construction();
    let records = owner.records();
    let target = FrozenTarget::of(Target::LinuxX64);
    let byte = construction.intern_type(crate::Type::Primitive(crate::PrimitiveType::U8));
    let pointer = construction.intern_type(crate::Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let original = AllocationIdentity::fresh().unwrap();
    let counter = AllocationIdentity::fresh().unwrap();
    let selected = NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: construction.universe_id(),
            target: *target.semantic(),
        },
        ty: pointer,
        storage: value(&[ReferenceValueKey::Storage(local(original, 13))]),
    };
    let procedure = construction.intern_type(crate::Type::Procedure {
        parameters: Vec::new(),
        returns: vec![byte],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: crate::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: [
            ProcedureSpecializationSlot::Generic(0),
            ProcedureSpecializationSlot::Baked(0),
        ]
        .into_iter()
        .map(|slot| crate::ProcedureSpecialization {
            slot,
            value: crate::ProcedureSpecializationValue::Value(std::sync::Arc::new(
                selected.clone(),
            )),
        })
        .collect(),
    });
    let shapes = [
        procedure,
        construction.intern_type(crate::Type::Pointer {
            pointee: procedure,
            typed: true,
        }),
        construction.intern_type(crate::Type::ArrayView { element: procedure }),
        construction.intern_type(crate::Type::FixedArray {
            element: procedure,
            length: 3,
        }),
    ];
    for ty in shapes {
        assert!(records.stable_type_fingerprint(ty).is_none());
        for (ordinary_first, include_ordinary) in [(false, false), (true, true), (false, true)] {
            let mut output = OutputProjectionBuilder::new(&target);
            let ordinary = |output: &mut OutputProjectionBuilder| {
                output
                    .append_storage(
                        SemanticFingerprint([0x53; 32]),
                        &value(&[local(counter, 13), local(original, 13)]),
                        project,
                    )
                    .unwrap();
            };
            if ordinary_first {
                ordinary(&mut output);
            }
            let identity = projected_type(&records, &mut output, ty).unwrap();
            output.append_record(&identity);
            if include_ordinary && !ordinary_first {
                ordinary(&mut output);
            }
            let output = output.finish();
            assert_eq!(
                output.reference(local(original, 13)).unwrap().ordinal,
                u64::from(ordinary_first)
            );
            if include_ordinary {
                assert_ne!(
                    output.reference(local(original, 13)).unwrap().ordinal,
                    output.reference(local(counter, 13)).unwrap().ordinal,
                );
            } else {
                assert!(output.reference(local(counter, 13)).is_none());
            }
        }
    }
    assert_eq!(
        records.type_fingerprint_with_values(pointer, |_| None),
        records.stable_type_fingerprint(pointer),
    );
}

#[test]
fn refused_type_projection_discards_its_nested_allocation_assignments() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let allocation = AllocationIdentity::fresh().unwrap();
    let selected = NormalizedValueKey::<_, ()> {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: *target.semantic(),
        },
        ty: "selected-type",
        storage: StorageValueKey::new([StorageKeyRun::Bytes(vec![53])], &[]).unwrap(),
    };
    let mut output = OutputProjectionBuilder::new(&target);
    output.append_record(b"committed-prefix");
    let result = output.append_value(
        SemanticFingerprint([0x67; 32]),
        &selected,
        |output, _| {
            output.append_storage(
                SemanticFingerprint([0x71; 32]),
                &value(&[local(allocation, 19)]),
                project,
            )?;
            Err(())
        },
        |_, _| Err(()),
    );
    assert_eq!(result, Err(ValueProjectionError::Type(())));
    let output = output.finish();
    assert!(output.reference(local(allocation, 19)).is_none());
    let mut expected = OutputProjectionBuilder::new(&target);
    expected.append_record(b"committed-prefix");
    assert_eq!(output, expected.finish());
}

fn code_revision() -> jai_codetree::CodeGraphImage {
    let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(jai_base::FileId(83), [].into()));
    let tree = jai_codetree::project_source_code(jai_base::UnitId(97), &parsed, b"capture.jai")
        .unwrap()
        .expect("empty authored file");
    let pin = jai_codetree::CodeTreeStore::default()
        .publish(tree)
        .unwrap();
    jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap()
}

fn code_key(graph: &jai_codetree::CodeGraphImage) -> crate::CodeReferenceKey {
    crate::CodeReferenceKey {
        graph: graph.revision_identity(),
        node: graph.primary().root,
        kind: crate::CodeReferenceKind::Code,
    }
}

#[test]
fn code_context_correspondence_preserves_aliases_without_persisting_source_handles() {
    let store = crate::SemanticStoreOwner::new();
    let other_store = crate::SemanticStoreOwner::new();
    let source = jai_codetree::CodeSemanticOwner {
        source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
            unit: jai_base::UnitId(37),
            instance: jai_base::UnitInstanceFingerprint([0x53; 32]),
        }),
        file: jai_base::FileId(79),
        revision: jai_base::SourceRevision(3),
    };
    let other_source = jai_codetree::CodeSemanticOwner {
        source: source
            .source
            .map_instance(|owner| jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(61),
                ..owner
            }),
        file: jai_base::FileId(97),
        revision: jai_base::SourceRevision(11),
    };
    let key = |store, source, id| CodeOutputContextIdentity {
        store,
        source,
        context: CodeOutputContext::Syntax(jai_codetree::CodeSyntaxContextId(id)),
    };
    let digest = |contexts: [CodeOutputContextIdentity; 2]| {
        let mut output = OutputProjectionBuilder::new(&FrozenTarget::of(Target::LinuxX64));
        for context in contexts {
            let ordinal = output
                .prepare_code_context(context, |output| {
                    output.append_record(b"same-original-context-shape");
                    Ok::<_, ()>(())
                })
                .unwrap();
            output.append_record(&ordinal.to_le_bytes());
        }
        output.finish().digest()
    };
    let first = key(store.owner_id(), source, 5);
    let second = key(store.owner_id(), source, 7);
    let rehomed_first = key(other_store.owner_id(), other_source, 73);
    let rehomed_second = key(other_store.owner_id(), other_source, 41);
    assert_ne!(digest([first, first]), digest([first, second]));
    assert_eq!(
        digest([first, second]),
        digest([rehomed_first, rehomed_second])
    );
    assert_eq!(
        digest([first, first]),
        digest([rehomed_first, rehomed_first])
    );
}

fn prepare_code(output: &mut OutputProjectionBuilder, graph: &jai_codetree::CodeGraphImage) {
    output
        .prepare_code_node(
            graph.primary(),
            graph.primary().root,
            |output| {
                output.append_record(b"original-capture-context");
                Ok::<_, ()>(())
            },
            |output, _| {
                output.append_record(b"empty-block");
                Ok(())
            },
        )
        .unwrap();
}

#[test]
fn retaining_a_code_source_does_not_select_its_original_syntax_nodes() {
    let graph = code_revision();
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut output = OutputProjectionBuilder::new_exact(&target);
    assert_eq!(
        output
            .prepare_code_revision(graph.primary(), |output| {
                output.append_record(b"retained-capture");
                Ok::<_, ()>(())
            })
            .unwrap(),
        0
    );
    assert!(output.code_reference(&code_key(&graph)).is_none());
    // A later selected node reuses the retained revision, without repeating its
    // capture or importing the rest of its old syntax graph.
    output
        .prepare_code_node(
            graph.primary(),
            graph.primary().root,
            |_| Err::<(), _>("capture already prepared"),
            |output, _| {
                output.append_record(b"selected-node");
                Ok(())
            },
        )
        .unwrap();
    assert!(output.code_reference(&code_key(&graph)).is_some());
    let material = output.finish().exact_material().unwrap().clone();
    for record in [b"retained-capture".as_slice(), b"selected-node".as_slice()] {
        assert_eq!(
            material
                .windows(record.len())
                .filter(|bytes| *bytes == record)
                .count(),
            1
        );
    }
}

#[test]
fn exact_material_includes_graph_records_missing_from_a_root_reference() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x63; 32]);
    let project = |capture: &[u8]| {
        let graph = code_revision();
        let mut output = OutputProjectionBuilder::new_exact(&target);
        output
            .prepare_code_node(
                graph.primary(),
                graph.primary().root,
                |output| {
                    output.append_record(capture);
                    Ok::<_, ()>(())
                },
                |output, _| {
                    output.append_record(b"empty-block");
                    Ok(())
                },
            )
            .unwrap();
        let reference = output.code_reference(&code_key(&graph)).unwrap();
        output
            .append_storage(
                origin,
                &value(std::slice::from_ref(&reference)),
                |reference| Ok::<_, ()>(reference.clone()),
            )
            .unwrap();
        (reference, output.finish())
    };
    let (first_reference, first) = project(b"captured-value-37");
    let (changed_reference, changed) = project(b"captured-value-41");
    let (_, equivalent) = project(b"captured-value-37");
    // The root ordinals are equal in these separately selected outputs. They
    // cannot stand in for the records their enclosing projections contain.
    assert_eq!(first_reference, changed_reference);
    assert_ne!(first.exact_material(), changed.exact_material());
    assert_eq!(first.exact_material(), equivalent.exact_material());
    let material = first.exact_material().expect("exact retention requested");
    assert_eq!(
        first.digest(),
        SemanticFingerprint(*blake3::hash(material).as_bytes())
    );
    assert!(
        OutputProjectionBuilder::new(&target)
            .finish()
            .exact_material()
            .is_none()
    );
}

#[test]
fn code_output_distinguishes_aliases_from_equal_content_recaptures() {
    let first = code_revision();
    let second = code_revision();
    let rehomed_first = code_revision();
    let rehomed_second = code_revision();
    let digest = |first: &jai_codetree::CodeGraphImage, second: &jai_codetree::CodeGraphImage| {
        let mut output = OutputProjectionBuilder::new_exact(&FrozenTarget::of(Target::LinuxX64));
        for graph in [first, second] {
            prepare_code(&mut output, graph);
            let reference = output.code_reference(&code_key(graph)).unwrap();
            output
                .append_storage(
                    SemanticFingerprint([0x73; 32]),
                    &value(&[reference]),
                    |reference| Ok::<_, ()>(reference.clone()),
                )
                .unwrap();
        }
        let output = output.finish();
        (
            output.digest(),
            output
                .exact_material()
                .expect("exact retention requested")
                .to_vec(),
        )
    };
    assert_ne!(digest(&first, &first), digest(&first, &second));
    assert_eq!(
        digest(&first, &second),
        digest(&rehomed_first, &rehomed_second)
    );
    assert_eq!(
        digest(&first, &first),
        digest(&rehomed_first, &rehomed_first)
    );
    let mut output = OutputProjectionBuilder::new(&FrozenTarget::of(Target::LinuxX64));
    prepare_code(&mut output, &first);
    let prepared = output.code_reference(&code_key(&first)).unwrap();
    let sealed = output.finish();
    assert_eq!(sealed.code_reference(&code_key(&first)), Some(prepared));
    assert_eq!(sealed.code_reference(&code_key(&second)), None);
    let mut node_key = code_key(&first);
    node_key.kind = crate::CodeReferenceKind::Node;
    assert_ne!(
        sealed.code_reference(&node_key),
        sealed.code_reference(&code_key(&first))
    );
}

#[test]
fn code_capture_and_ordinary_formal_share_output_allocation_correspondence() {
    let graph = code_revision();
    let captured = AllocationIdentity::fresh().unwrap();
    let separate = AllocationIdentity::fresh().unwrap();
    let rehomed = AllocationIdentity::fresh().unwrap();
    let digest = |captured, formal| {
        let mut output = OutputProjectionBuilder::new(&FrozenTarget::of(Target::LinuxX64));
        output
            .prepare_code_node(
                graph.primary(),
                graph.primary().root,
                |output| {
                    output.append_storage(
                        SemanticFingerprint([0x79; 32]),
                        &value(&[local(captured, 5)]),
                        project,
                    )
                },
                |output, _| {
                    output.append_record(b"empty-block");
                    Ok::<_, ()>(())
                },
            )
            .unwrap();
        output
            .append_storage(
                SemanticFingerprint([0x83; 32]),
                &value(&[local(formal, 7)]),
                project,
            )
            .unwrap();
        output.finish().digest()
    };
    assert_ne!(digest(captured, captured), digest(captured, separate));
    assert_eq!(digest(captured, captured), digest(rehomed, rehomed));
}

#[test]
fn refused_value_discards_code_graphs_prepared_by_earlier_reference_facets() {
    let graph = code_revision();
    let allocation = AllocationIdentity::fresh().unwrap();
    let target = FrozenTarget::of(Target::LinuxX64);
    let selected = NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: *target.semantic(),
        },
        ty: 13u32,
        storage: value(&[1u8, 2]),
    };
    let mut output = OutputProjectionBuilder::new_exact(&target);
    output.append_record(b"committed-prefix");
    let result = output.append_value(
        SemanticFingerprint([0x97; 32]),
        &selected,
        |_, ty| type_identity(ty),
        |output, reference| {
            if *reference == 2 {
                return Err(());
            }
            prepare_code(output, &graph);
            output.append_storage(
                SemanticFingerprint([0x99; 32]),
                &value(&[local(allocation, 13)]),
                project,
            )?;
            Ok(output.code_reference(&code_key(&graph)).unwrap())
        },
    );
    assert_eq!(result, Err(ValueProjectionError::Reference(())));
    let refused = output.finish();
    assert!(refused.code_reference(&code_key(&graph)).is_none());
    assert!(refused.reference(local(allocation, 13)).is_none());
    let mut expected = OutputProjectionBuilder::new_exact(&target);
    expected.append_record(b"committed-prefix");
    assert_eq!(refused, expected.finish());
}

#[test]
fn refused_code_preparation_preserves_hash_and_all_correspondence_for_retry() {
    let first = code_revision();
    let refused = code_revision();
    let allocation = AllocationIdentity::fresh().unwrap();
    let context = CodeOutputContextIdentity {
        store: crate::SemanticStoreOwner::new().owner_id(),
        source: jai_codetree::CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(83),
                instance: jai_base::UnitInstanceFingerprint([0x61; 32]),
            }),
            file: jai_base::FileId(97),
            revision: jai_base::SourceRevision(5),
        },
        context: CodeOutputContext::Syntax(jai_codetree::CodeSyntaxContextId(7)),
    };
    let prepare_context = |output: &mut OutputProjectionBuilder| {
        output.append_record(b"original-context");
        Ok::<_, ()>(())
    };
    let mut output = OutputProjectionBuilder::new_exact(&FrozenTarget::of(Target::LinuxX64));
    prepare_code(&mut output, &first);
    let result = output.prepare_code_node(
        refused.primary(),
        refused.primary().root,
        |output| {
            output.append_storage(
                SemanticFingerprint([0x89; 32]),
                &value(&[local(allocation, 11)]),
                project,
            )
        },
        |output, _| {
            assert!(output.code_reference(&code_key(&refused)).is_some());
            output
                .prepare_code_context(context, prepare_context)
                .unwrap();
            prepare_code(output, &code_revision());
            output.append_record(b"tentative-node");
            Err(())
        },
    );
    assert_eq!(result, Err(CodeOutputProjectionError::Preparation(())));
    assert!(output.code_reference(&code_key(&first)).is_some());
    assert!(output.code_reference(&code_key(&refused)).is_none());
    assert_eq!(
        output
            .prepare_code_context(context, prepare_context)
            .unwrap(),
        0
    );
    prepare_code(&mut output, &refused);
    let retried = output.finish();
    assert!(retried.reference(local(allocation, 11)).is_none());
    let mut clean = OutputProjectionBuilder::new_exact(&FrozenTarget::of(Target::LinuxX64));
    prepare_code(&mut clean, &first);
    clean
        .prepare_code_context(context, prepare_context)
        .unwrap();
    prepare_code(&mut clean, &refused);
    assert_eq!(retried, clean.finish());
}

#[test]
fn code_occurrence_roles_share_aliases_and_retry_without_leaking_reservations() {
    use jai_codetree::CodeOccurrenceRole;

    let graph = code_revision();
    let tree = graph.primary();
    let root = tree.root;
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut output = OutputProjectionBuilder::new_exact(&target);
    let failed =
        output.prepare_code_occurrence(tree, root, CodeOccurrenceRole::Expression, |out| {
            prepare_code(out, &graph);
            out.append_record(b"discarded-occurrence");
            Err::<Box<[u8]>, _>(())
        });
    assert_eq!(failed, Err(()));
    assert!(output.code_reference(&code_key(&graph)).is_none());

    let prepare = |out: &mut OutputProjectionBuilder| {
        prepare_code(out, &graph);
        let Some(OutputReference::Code(reference)) = out.code_node_reference(tree, root) else {
            panic!("prepared node must have its Code reference");
        };
        Ok::<_, ()>(reference)
    };
    output
        .prepare_code_occurrence(tree, root, CodeOccurrenceRole::Expression, prepare)
        .unwrap();
    output
        .prepare_code_occurrence(
            tree,
            root,
            CodeOccurrenceRole::Expression,
            |_| -> Result<Box<[u8]>, ()> { panic!("an alias must reuse its occurrence") },
        )
        .unwrap();
    output
        .prepare_code_occurrence(tree, root, CodeOccurrenceRole::SyntaxName, prepare)
        .unwrap();

    let mut clean = OutputProjectionBuilder::new_exact(&target);
    clean
        .prepare_code_occurrence(tree, root, CodeOccurrenceRole::Expression, prepare)
        .unwrap();
    clean
        .prepare_code_occurrence(tree, root, CodeOccurrenceRole::SyntaxName, prepare)
        .unwrap();
    assert_eq!(output.finish(), clean.finish());
}

#[test]
fn output_keeps_padding_and_whole_value_reference_correlations() {
    let universe = SemanticUniverseId::fresh();
    let key = |padding: Option<u8>, second_group| {
        let padding = padding.map_or(StorageKeyRun::Uninitialized(2), |byte| {
            StorageKeyRun::Bytes(vec![byte; 2])
        });
        let storage = StorageValueKey::new(
            [
                StorageKeyRun::Reference {
                    group: 0,
                    source: 0,
                    length: 4,
                    initialized: true,
                },
                padding,
                StorageKeyRun::Reference {
                    group: second_group,
                    source: 4,
                    length: 4,
                    initialized: true,
                },
            ],
            &[
                StorageKeyReference {
                    interpretation: 31u8,
                    width: 8,
                },
                StorageKeyReference {
                    interpretation: 31u8,
                    width: 8,
                },
            ],
        )
        .unwrap();
        NormalizedValueKey {
            domain: ValueKeyDomain {
                universe,
                target: TargetSpec::of(Target::LinuxX64),
            },
            ty: 11u32,
            storage,
        }
    };
    let digest = |value: NormalizedValueKey<u32, u8>| {
        let mut output = OutputProjectionBuilder::new(&FrozenTarget::of(Target::LinuxX64));
        output
            .append_value(
                SemanticFingerprint([0x87; 32]),
                &value,
                |_, ty| type_identity(ty),
                |_, reference| Ok::<_, ()>(OutputReference::Absolute((*reference).into())),
            )
            .unwrap();
        output.finish().digest()
    };
    let original = key(Some(47), 0);
    let expected = digest(original.clone());
    for changed in [key(Some(48), 0), key(None, 0), key(Some(47), 1)] {
        assert_ne!(expected, digest(changed));
    }
    let mut rehomed = original
        .try_map(|ty| Ok::<_, ()>(ty + 30), |reference| Ok(*reference))
        .unwrap();
    rehomed.domain.universe = SemanticUniverseId::fresh();
    assert_eq!(expected, digest(rehomed));
}

#[test]
fn output_distinguishes_null_and_signed_absolute_reference_values() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let universe = SemanticUniverseId::fresh();
    let mut digests = BTreeSet::new();
    for reference in [
        OutputReference::Null,
        OutputReference::Absolute(17.into()),
        OutputReference::Absolute((-17).into()),
        OutputReference::Absolute(256.into()),
    ] {
        let value = NormalizedValueKey {
            domain: ValueKeyDomain {
                universe,
                target: *target.semantic(),
            },
            ty: 13u32,
            storage: value(&[reference]),
        };
        let mut output = OutputProjectionBuilder::new(&target);
        output
            .append_value(
                SemanticFingerprint([0x91; 32]),
                &value,
                |_, ty| type_identity(ty),
                |_, reference| Ok::<_, ()>(reference.clone()),
            )
            .unwrap();
        assert!(digests.insert(output.finish().digest()));
    }
}

#[test]
fn output_preserves_selected_view_origins_without_persisting_allocation_ids() {
    use crate::ArrayViewOriginKey::{Interval, OutsideParent};

    let target = FrozenTarget::of(Target::LinuxX64);
    let universe = SemanticUniverseId::fresh();
    let digest = |allocation, view_origin| {
        let selected = NormalizedValueKey {
            domain: ValueKeyDomain {
                universe,
                target: *target.semantic(),
            },
            ty: 13u32,
            storage: value(&[AllocationReferenceKey {
                allocation,
                displacement: 0,
                view_origin,
            }]),
        };
        let mut output = OutputProjectionBuilder::new(&target);
        output
            .append_value(
                SemanticFingerprint([0x94; 32]),
                &selected,
                |_, ty| type_identity(ty),
                |_, reference| project(reference),
            )
            .unwrap();
        output.finish().digest()
    };
    let allocation = AllocationIdentity::fresh().unwrap();
    let mut digests = BTreeSet::new();
    for origin in [
        None,
        Some(OutsideParent),
        Some(Interval {
            start: 0,
            element_size: 8,
            length: 1,
        }),
        Some(Interval {
            start: 0,
            element_size: 8,
            length: 3,
        }),
        Some(Interval {
            start: 1,
            element_size: 8,
            length: 1,
        }),
        Some(Interval {
            start: 0,
            element_size: 4,
            length: 2,
        }),
        Some(Interval {
            start: 0,
            element_size: 0,
            length: 1,
        }),
        Some(Interval {
            start: 0,
            element_size: 0,
            length: 3,
        }),
    ] {
        let expected = digest(allocation, origin);
        assert!(
            digests.insert(expected),
            "distinct originating views need distinct output identities"
        );
        assert_eq!(
            expected,
            digest(AllocationIdentity::fresh().unwrap(), origin)
        );
    }
}

#[test]
fn output_preserves_reflection_kind_for_the_same_described_source() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let source = b"original-owner/header-type/target";
    let mut digests = BTreeSet::new();
    for reference in [
        OutputReference::Type(source.as_slice().into()),
        OutputReference::TypeInfo(source.as_slice().into()),
        OutputReference::AnyWitness(source.as_slice().into()),
    ] {
        let value = NormalizedValueKey {
            domain: ValueKeyDomain {
                universe: SemanticUniverseId::fresh(),
                target: *target.semantic(),
            },
            ty: 13u32,
            storage: value(&[reference]),
        };
        let mut output = OutputProjectionBuilder::new(&target);
        output
            .append_value(
                SemanticFingerprint([0x95; 32]),
                &value,
                |_, ty| type_identity(ty),
                |_, reference| Ok::<_, ()>(reference.clone()),
            )
            .unwrap();
        assert!(digests.insert(output.finish().digest()));
    }
}

#[test]
fn native_callback_projection_preserves_entry_aliases_without_persisting_local_ids() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x93; 32]);
    let data = AllocationIdentity::fresh().unwrap();
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let rehomed_second = AllocationIdentity::fresh().unwrap();
    let rehomed_data = AllocationIdentity::fresh().unwrap();
    let rehomed_first = AllocationIdentity::fresh().unwrap();
    let key = |data, first, second, callable: &[u8]| NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: *target.semantic(),
        },
        ty: 11u32,
        storage: value(&[
            OutputReference::Allocation(local(data, -3)),
            OutputReference::NativeCallback {
                entry: first,
                callable: callable.into(),
            },
            OutputReference::NativeCallback {
                entry: second,
                callable: callable.into(),
            },
            OutputReference::NativeCallback {
                entry: first,
                callable: callable.into(),
            },
        ]),
    };
    let project = |key: NormalizedValueKey<u32, OutputReference>| {
        let mut output = OutputProjectionBuilder::new(&target);
        output
            .append_value(
                origin,
                &key,
                |_, ty| type_identity(ty),
                |_, reference| Ok::<_, ()>(reference.clone()),
            )
            .unwrap();
        output.finish()
    };
    let original = project(key(data, first, second, b"original-callable"));
    let rehomed = project(key(
        rehomed_data,
        rehomed_first,
        rehomed_second,
        b"original-callable",
    ));
    assert_eq!(original.digest(), rehomed.digest());
    for (allocation, ordinal) in [(data, 0), (first, 1), (second, 2)] {
        assert_eq!(
            original.reference(local(allocation, 0)).unwrap().ordinal,
            ordinal
        );
    }
    assert!(original.reference(local(rehomed_first, 0)).is_none());
    assert_ne!(
        original.digest(),
        project(key(data, first, first, b"original-callable")).digest(),
    );
    assert_ne!(
        original.digest(),
        project(key(data, first, second, b"different-callable")).digest(),
    );
}

#[test]
fn typed_projection_excludes_local_domains_and_visits_storage_aliases_in_order() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let other_second = AllocationIdentity::fresh().unwrap();
    let other_first = AllocationIdentity::fresh().unwrap();
    let a = typed_value(
        SemanticUniverseId::fresh(),
        11,
        local(first, -5),
        local(second, 7),
    );
    let b = typed_value(
        SemanticUniverseId::fresh(),
        41,
        local(other_first, -5),
        local(other_second, 7),
    );
    assert_ne!(a, b);
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x43; 32]);
    let mut left = OutputProjectionBuilder::new(&target);
    left.append_value(
        origin,
        &a,
        |_, ty| type_identity(ty),
        |_, reference| project(reference),
    )
    .unwrap();
    let left = left.finish();
    let mut right = OutputProjectionBuilder::new(&target);
    right
        .append_value(
            origin,
            &b,
            |_, ty| type_identity(ty),
            |_, reference| project(reference),
        )
        .unwrap();
    assert_eq!(left.digest(), right.finish().digest());
    assert_eq!(left.reference(local(first, -5)).unwrap().ordinal, 0);
    assert_eq!(left.reference(local(second, 7)).unwrap().ordinal, 1);

    let changed = typed_value(a.domain.universe, 11, local(first, -5), local(first, 7));
    let mut distinct = OutputProjectionBuilder::new(&target);
    distinct
        .append_value(
            origin,
            &changed,
            |_, ty| type_identity(ty),
            |_, reference| project(reference),
        )
        .unwrap();
    assert_ne!(left.digest(), distinct.finish().digest());
}

#[test]
fn specialization_projection_keeps_slots_and_exposes_original_allocation_aliases() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let original = typed_value(
        SemanticUniverseId::fresh(),
        11,
        local(first, -5),
        local(second, 7),
    );
    let key = original
        .try_map(
            |ty| Ok::<_, ()>(TypeId(*ty)),
            |reference| Ok(ReferenceValueKey::Storage(*reference)),
        )
        .unwrap();
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut identities = BTreeSet::new();
    for slot in [
        ProcedureSpecializationSlot::Baked(0),
        ProcedureSpecializationSlot::Baked(1),
        ProcedureSpecializationSlot::Generic(0),
    ] {
        let selected = NormalizedSpecialization { slot, value: &key };
        assert_eq!(
            selected
                .value
                .storage
                .references()
                .iter()
                .map(|reference| &reference.interpretation)
                .collect::<Vec<_>>(),
            [
                &ReferenceValueKey::Storage(local(first, -5)),
                &ReferenceValueKey::Storage(local(second, 7)),
                &ReferenceValueKey::Storage(local(first, -5)),
            ],
        );
        let mut output = OutputProjectionBuilder::new(&target);
        output
            .append_specialization(
                SemanticFingerprint([0x73; 32]),
                selected,
                |_, ty| type_identity(&ty.0),
                |_, reference| match reference {
                    ReferenceValueKey::Storage(reference) => project(reference),
                    _ => Err(()),
                },
            )
            .unwrap();
        let output = output.finish();
        assert_eq!(output.reference(local(first, -5)).unwrap().ordinal, 0);
        assert_eq!(output.reference(local(second, 7)).unwrap().ordinal, 1);
        assert!(identities.insert(output.digest()));
    }
}

#[test]
fn refused_specialization_projection_preserves_hash_and_allocation_order() {
    let allocation = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let committed = AllocationIdentity::fresh().unwrap();
    let key = NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: TargetSpec::of(Target::LinuxX64),
        },
        ty: TypeId(13),
        storage: value(&[
            ReferenceValueKey::Storage(local(allocation, 7)),
            ReferenceValueKey::Storage(local(second, 11)),
        ]),
    };
    let selected = NormalizedSpecialization {
        slot: ProcedureSpecializationSlot::Baked(3),
        value: &key,
    };
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x53; 32]);
    let mut actual = OutputProjectionBuilder::new(&target);
    assert_eq!(
        actual.append_specialization(
            origin,
            selected,
            |_, ty| type_identity(&ty.0),
            |_, reference| match reference {
                ReferenceValueKey::Storage(reference) if reference.allocation == allocation => {
                    project(reference)
                },
                _ => Err(()),
            },
        ),
        Err(ValueProjectionError::Reference(())),
    );
    let mut expected = OutputProjectionBuilder::new(&target);
    for output in [&mut actual, &mut expected] {
        output
            .append_storage(
                SemanticFingerprint([0x79; 32]),
                &value(&[local(committed, -13)]),
                project,
            )
            .unwrap();
        output
            .append_specialization(
                origin,
                selected,
                |_, ty| type_identity(&ty.0),
                |_, reference| match reference {
                    ReferenceValueKey::Storage(reference) => project(reference),
                    _ => Err(()),
                },
            )
            .unwrap();
    }
    let actual = actual.finish();
    assert_eq!(actual.digest(), expected.finish().digest());
    assert_eq!(actual.reference(local(committed, -13)).unwrap().ordinal, 0);
    assert_eq!(actual.reference(local(allocation, 7)).unwrap().ordinal, 1);
    assert_eq!(actual.reference(local(second, 11)).unwrap().ordinal, 2);
}

#[test]
fn refused_typed_projection_retries_after_another_commit_without_partial_hash_or_ordinals() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let committed = AllocationIdentity::fresh().unwrap();
    let universe = SemanticUniverseId::fresh();
    let a = typed_value(universe, 11, local(first, 5), local(second, 7));
    let b = typed_value(universe, 11, local(committed, -9), local(committed, 11));
    let target = FrozenTarget::of(Target::LinuxX64);
    let a_origin = SemanticFingerprint([0x79; 32]);
    let b_origin = SemanticFingerprint([0xAB; 32]);
    for refusal in [
        ValueProjectionError::Type(()),
        ValueProjectionError::Reference(()),
    ] {
        let mut actual = OutputProjectionBuilder::new(&target);
        let result = actual.append_value(
            a_origin,
            &a,
            |_, ty| {
                if matches!(refusal, ValueProjectionError::Type(())) {
                    Err(())
                } else {
                    type_identity(ty)
                }
            },
            |_, reference| {
                if reference.allocation == second
                    && matches!(refusal, ValueProjectionError::Reference(()))
                {
                    Err(())
                } else {
                    project(reference)
                }
            },
        );
        assert_eq!(result, Err(refusal));
        actual
            .append_value(
                b_origin,
                &b,
                |_, ty| type_identity(ty),
                |_, reference| project(reference),
            )
            .unwrap();
        actual
            .append_value(
                a_origin,
                &a,
                |_, ty| type_identity(ty),
                |_, reference| project(reference),
            )
            .unwrap();
        let actual = actual.finish();
        let mut expected = OutputProjectionBuilder::new(&target);
        expected
            .append_value(
                b_origin,
                &b,
                |_, ty| type_identity(ty),
                |_, reference| project(reference),
            )
            .unwrap();
        expected
            .append_value(
                a_origin,
                &a,
                |_, ty| type_identity(ty),
                |_, reference| project(reference),
            )
            .unwrap();
        assert_eq!(actual.digest(), expected.finish().digest());
        assert_eq!(actual.reference(local(committed, -9)).unwrap().ordinal, 0);
        assert_eq!(actual.reference(local(first, 5)).unwrap().ordinal, 1);
        assert_eq!(actual.reference(local(second, 7)).unwrap().ordinal, 2);
    }
}

#[test]
fn typed_projection_refuses_a_different_target_without_committing_a_record() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut builder = OutputProjectionBuilder::new(&target);
    let value = NormalizedValueKey::<u32, ()> {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: TargetSpec::of(Target::Wasm64),
        },
        ty: 37,
        storage: StorageValueKey::new([StorageKeyRun::Bytes(vec![79])], &[]).unwrap(),
    };
    assert_eq!(
        builder.append_value(
            SemanticFingerprint([0x51; 32]),
            &value,
            |_, _| Ok::<_, ()>(b"integer".to_vec()),
            |_, _| Err(()),
        ),
        Err(ValueProjectionError::Target {
            expected: Box::new(TargetSpec::of(Target::LinuxX64)),
            actual: Box::new(TargetSpec::of(Target::Wasm64)),
        })
    );
    assert_eq!(
        builder.finish().digest(),
        OutputProjectionBuilder::new(&target).finish().digest()
    );
}

#[test]
fn typed_projection_retains_signed_zero_and_nan_payload_bits() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let universe = SemanticUniverseId::fresh();
    let digest = |bits: u32| {
        let value = NormalizedValueKey::<_, ()> {
            domain: ValueKeyDomain {
                universe,
                target: *target.semantic(),
            },
            ty: "float32",
            storage: StorageValueKey::new([StorageKeyRun::Bytes(bits.to_le_bytes().to_vec())], &[])
                .unwrap(),
        };
        let mut builder = OutputProjectionBuilder::new(&target);
        builder
            .append_value(
                SemanticFingerprint([0x37; 32]),
                &value,
                |_, ty| Ok::<_, ()>(ty.as_bytes().to_vec()),
                |_, _| Err(()),
            )
            .unwrap();
        builder.finish().digest()
    };
    assert_ne!(digest(0x0000_0000), digest(0x8000_0000));
    assert_ne!(digest(0x7FC0_0037), digest(0x7FC0_0079));
}

#[test]
fn typed_projection_distinguishes_semantic_types_with_equal_destination_storage() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let domain = ValueKeyDomain {
        universe: SemanticUniverseId::fresh(),
        target: *target.semantic(),
    };
    let digest = |ty: &str| {
        let value = NormalizedValueKey::<_, ()> {
            domain,
            ty,
            storage: StorageValueKey::new([StorageKeyRun::Bytes(79u32.to_le_bytes().to_vec())], &[
            ])
            .unwrap(),
        };
        let mut builder = OutputProjectionBuilder::new(&target);
        builder
            .append_value(
                SemanticFingerprint([0x51; 32]),
                &value,
                |_, ty| Ok::<_, ()>(ty.as_bytes().to_vec()),
                |_, _| Err(()),
            )
            .unwrap();
        builder.finish().digest()
    };
    assert_ne!(digest("s32"), digest("u32"));
}

#[test]
fn persistent_projection_follows_visits_instead_of_local_identity_order() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let other_second = AllocationIdentity::fresh().unwrap();
    let other_first = AllocationIdentity::fresh().unwrap();
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x37; 32]);

    let mut left = OutputProjectionBuilder::new(&target);
    left.append_storage(
        origin,
        &value(&[local(first, 3), local(second, -7), local(first, 11)]),
        project,
    )
    .unwrap();
    let left = left.finish();
    let mut right = OutputProjectionBuilder::new(&target);
    right
        .append_storage(
            origin,
            &value(&[
                local(other_first, 3),
                local(other_second, -7),
                local(other_first, 11),
            ]),
            project,
        )
        .unwrap();
    let right = right.finish();

    assert_eq!(left.digest(), right.digest());
    assert_eq!(left.reference(local(first, 3)).unwrap().ordinal, 0);
    assert_eq!(left.reference(local(first, 11)).unwrap().ordinal, 0);
    assert_eq!(left.reference(local(second, -7)).unwrap().ordinal, 1);
    assert_eq!(right.reference(local(other_first, 3)).unwrap().ordinal, 0);
    assert!(left.reference(local(other_first, 3)).is_none());
}

#[test]
fn sealed_value_encoding_reuses_graph_ordinals_and_refuses_new_allocations() {
    let target = FrozenTarget::of(Target::LinuxX64);
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let make = |allocation| NormalizedValueKey {
        domain: ValueKeyDomain {
            universe: SemanticUniverseId::fresh(),
            target: *target.semantic(),
        },
        ty: "pointer",
        storage: value(&[local(allocation, -7)]),
    };
    let mut left = OutputProjectionBuilder::new(&target);
    left.append_value(
        SemanticFingerprint([0x37; 32]),
        &make(first),
        |_, ty| Ok::<_, ()>(ty.as_bytes().to_vec()),
        |_, reference| project(reference),
    )
    .unwrap();
    let left = left.finish();
    let mut right = OutputProjectionBuilder::new(&target);
    right
        .append_value(
            SemanticFingerprint([0x37; 32]),
            &make(second),
            |_, ty| Ok::<_, ()>(ty.as_bytes().to_vec()),
            |_, reference| project(reference),
        )
        .unwrap();
    let right = right.finish();
    assert_eq!(left.digest(), right.digest());
    let encode = |projection: &PreparedAllocationProjection, allocation| {
        projection.value_identity_bytes(
            &make(allocation),
            |ty| Ok::<_, ()>(ty.as_bytes().to_vec()),
            project,
        )
    };
    let encoded = encode(&left, first).unwrap();
    assert_eq!(encoded, encode(&right, second).unwrap());
    assert!(encoded.windows(32).any(|bytes| bytes == left.digest().0));
    assert_eq!(
        encode(&left, second),
        Err(ValueProjectionError::UnpreparedAllocation(second)),
    );
    assert_eq!(left.reference(local(first, -7)).unwrap().ordinal, 0);
    assert!(left.reference(local(second, -7)).is_none());
}

#[test]
fn persistent_projection_distinguishes_aliases_from_distinct_lifetimes() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let target = FrozenTarget::of(Target::LinuxX64);
    let origin = SemanticFingerprint([0x51; 32]);
    let mut alias = OutputProjectionBuilder::new(&target);
    alias
        .append_storage(origin, &value(&[local(first, 0), local(first, 0)]), project)
        .unwrap();
    let mut distinct = OutputProjectionBuilder::new(&target);
    distinct
        .append_storage(
            origin,
            &value(&[local(first, 0), local(second, 0)]),
            project,
        )
        .unwrap();
    assert_ne!(alias.finish().digest(), distinct.finish().digest());
}

#[test]
fn refused_value_can_retry_after_another_value_commits_without_stale_ordinals() {
    let first = AllocationIdentity::fresh().unwrap();
    let second = AllocationIdentity::fresh().unwrap();
    let committed = AllocationIdentity::fresh().unwrap();
    let a = value(&[local(first, 5), local(second, 7)]);
    let b = value(&[local(committed, -9)]);
    let a_origin = SemanticFingerprint([0x79; 32]);
    let b_origin = SemanticFingerprint([0xAB; 32]);
    let target = FrozenTarget::of(Target::LinuxX64);
    let mut actual = OutputProjectionBuilder::new(&target);
    assert!(
        actual
            .append_storage(a_origin, &a, |reference| {
                if reference.allocation == second {
                    Err(())
                } else {
                    project(reference)
                }
            })
            .is_err()
    );
    actual.append_storage(b_origin, &b, project).unwrap();
    actual.append_storage(a_origin, &a, project).unwrap();
    let actual = actual.finish();

    let mut expected = OutputProjectionBuilder::new(&target);
    expected.append_storage(b_origin, &b, project).unwrap();
    expected.append_storage(a_origin, &a, project).unwrap();
    assert_eq!(actual.digest(), expected.finish().digest());
    assert_eq!(actual.reference(local(committed, -9)).unwrap().ordinal, 0);
    assert_eq!(actual.reference(local(first, 5)).unwrap().ordinal, 1);
    assert_eq!(actual.reference(local(second, 7)).unwrap().ordinal, 2);
}
