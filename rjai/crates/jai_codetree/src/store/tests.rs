use jai_base::{FileId, SourceRevision, UnitId, UnitInstanceFingerprint};

use super::*;
use crate::test_fixtures::expression;
use crate::test_support::stamped_expression_tree;
use crate::{
    CodeCaptureId, CodeCaptureOrigin, CodeChildRole, CodeGraphImage, CodeNodeChildHandle,
    CodeNodeReference, CodeSemanticOwner,
};

#[test]
fn immutable_published_pins_survive_store_retirement_and_clone_mutation() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"answer", 80);
        let mut original = CodeTreeStore::new();
        let pin = original.publish(tree.clone()).unwrap();
        let mut branch = original.clone();
        let branch_pin = branch
            .published(pin.version())
            .expect("cloned store retains the exact pin");

        assert!(pin.same_revision(&branch_pin));
        assert_eq!(pin.owner(), original.owner());

        let mut replacement = CodeNode {
            text: Some("changed".into()),
            ..tree.nodes[tree.root.0 as usize].clone()
        };
        replacement.source = pin.syntax_source(tree.root).unwrap();
        let next = branch.edit(pin.version(), tree.root, replacement).unwrap();
        assert_ne!(next, pin.version());
        assert!(branch.live(pin.version()).is_none());
        assert_eq!(
            branch
                .published(pin.version())
                .expect("retirement does not invalidate a retained snapshot")
                .nodes[tree.root.0 as usize]
                .text
                .as_deref(),
            tree.nodes[tree.root.0 as usize].text.as_deref()
        );
        assert_eq!(
            original
                .published(pin.version())
                .expect("editing a clone does not retire the source store")
                .tree()
                .node_text(tree.root)
                .unwrap(),
            pin.tree().node_text(tree.root).unwrap()
        );
        assert_eq!(
            branch
                .published(next)
                .expect("the new revision is published")
                .nodes[tree.root.0 as usize]
                .text
                .as_deref(),
            Some("changed")
        );
    });
}

#[test]
fn prepared_group_is_invisible_and_drop_leaves_publication_unchanged() {
    jai_base::run_on_compiler_stack(|| {
        let store = CodeTreeStore::new();
        let reservation = store.reserve_versions(1).unwrap();
        let version = reservation.versions()[0];
        let mut tree = stamped_expression_tree(b"answer", 807);
        tree.version = version;
        let prepared = store.prepare_group(reservation, vec![tree]).unwrap();
        let pin = prepared.pin(version).expect("authenticated prepared pin");
        let graph = CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
        assert!(graph.primary().same_revision(&pin));
        assert!(store.published(version).is_none());
        assert!(store.live(version).is_none());
        assert!(store.is_empty());
        let next_version = store.next_version();

        drop(prepared);

        assert!(store.published(version).is_none());
        assert!(store.live(version).is_none());
        assert!(store.is_empty());
        assert_eq!(store.next_version(), next_version);
        assert_eq!(pin.tree().version, version);
    });
}

#[test]
fn group_commit_publishes_the_exact_prepared_pins() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let reservation = store.reserve_versions(1).unwrap();
        let version = reservation.versions()[0];
        let mut tree = stamped_expression_tree(b"answer", 808);
        tree.version = version;
        let prepared = store.prepare_group(reservation, vec![tree]).unwrap();
        let pin = prepared.pin(version).unwrap();
        assert!(store.published(version).is_none());

        let committed = store.commit_group(prepared).unwrap();

        assert_eq!(committed.len(), 1);
        assert!(pin.same_revision(&committed[0]));
        assert!(pin.same_revision(&store.published(version).unwrap()));
        assert!(store.live(version).is_some());
    });
}

#[test]
fn prepared_groups_close_and_commit_exact_cross_references() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let first_reservation = store.reserve_versions(1).unwrap();
        let first_version = first_reservation.versions()[0];
        let mut first_tree = stamped_expression_tree(b"first", 811);
        first_tree.version = first_version;
        let first_group = store
            .prepare_group(first_reservation, vec![first_tree])
            .unwrap();
        let first_pin = first_group.pin(first_version).unwrap();

        let second_reservation = store.reserve_versions(1).unwrap();
        let second_version = second_reservation.versions()[0];
        let mut second_tree = stamped_expression_tree(b"second", 812);
        second_tree.version = second_version;
        second_tree.nodes[second_tree.root.0 as usize].enclosing_load =
            Some(CodeNodeReference::Owned {
                owner: store.owner(),
                handle: first_pin.tree().handle(first_pin.tree().root),
            });
        let second_group = store
            .prepare_group_with_prepared_references(second_reservation, vec![second_tree], &[
                &first_group,
            ])
            .unwrap();
        let second_pin = second_group.pin(second_version).unwrap();
        let graph = CodeGraphImage::close(second_pin.clone(), |owner, version| {
            (owner == first_pin.owner() && version == first_version)
                .then(|| first_group.pin(version))
                .flatten()
        })
        .unwrap();

        assert_eq!(graph.len(), 2);
        assert!(
            graph
                .tree(first_pin.owner(), first_version)
                .is_some_and(|pin| pin.same_revision(&first_pin))
        );
        assert!(
            graph
                .tree(second_pin.owner(), second_version)
                .is_some_and(|pin| pin.same_revision(&second_pin))
        );
        assert!(store.published(first_version).is_none());
        assert!(store.published(second_version).is_none());

        let committed = store
            .prepare_commit_groups(&[&first_group, &second_group])
            .unwrap()
            .commit();
        assert_eq!(committed.len(), 2);
        assert!(committed.iter().any(|pin| pin.same_revision(&first_pin)));
        assert!(committed.iter().any(|pin| pin.same_revision(&second_pin)));
        assert!(
            store
                .published(first_version)
                .is_some_and(|pin| pin.same_revision(&first_pin))
        );
        assert!(
            store
                .published(second_version)
                .is_some_and(|pin| pin.same_revision(&second_pin))
        );
    });
}

#[test]
fn group_commit_refuses_a_dependency_removed_after_preparation() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let checkpoint = store.checkpoint();
        let target = store
            .publish(stamped_expression_tree(b"target", 809))
            .unwrap();
        let reservation = store.reserve_versions(1).unwrap();
        let version = reservation.versions()[0];
        let mut tree = stamped_expression_tree(b"source", 810);
        tree.version = version;
        tree.nodes[tree.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
            owner: target.owner(),
            handle: CodeNodeHandle {
                version: target.version(),
                node: target.tree().root,
            },
        });
        let prepared = store.prepare_group(reservation, vec![tree]).unwrap();
        let pin = prepared.pin(version).unwrap();
        store.rollback(&checkpoint);

        assert!(matches!(
            store.prepare_commit_groups(&[&prepared]),
            Err(CodeTreeError::StaleHandle(missing)) if missing == target.version()
        ));
        assert!(store.is_empty());
        assert!(store.published(version).is_none());
        assert!(
            prepared.pin(version).is_some(),
            "refusal preserves the group"
        );
        assert_eq!(pin.version(), version);
    });
}

#[test]
fn prepared_group_batch_refusal_preserves_foreign_and_duplicate_groups() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let first_reservation = store.reserve_versions(1).unwrap();
        let first_version = first_reservation.versions()[0];
        let mut first_tree = stamped_expression_tree(b"first", 813);
        first_tree.version = first_version;
        let first = store
            .prepare_group(first_reservation, vec![first_tree])
            .unwrap();
        let first_pin = first.pin(first_version).unwrap();

        let second_reservation = store.reserve_versions(1).unwrap();
        let second_version = second_reservation.versions()[0];
        let mut second_tree = stamped_expression_tree(b"second", 814);
        second_tree.version = second_version;
        let second = store
            .prepare_group(second_reservation, vec![second_tree])
            .unwrap();
        let second_pin = second.pin(second_version).unwrap();
        let next_version = store.next_version();

        assert!(matches!(
            store.prepare_commit_groups(&[&first, &first]),
            Err(CodeTreeError::DuplicateVersion(version)) if version == first_version
        ));
        assert!(matches!(
            store.prepare_commit_groups(&[&first, &second, &first]),
            Err(CodeTreeError::DuplicateVersion(version)) if version == first_version
        ));
        assert!(store.is_empty());
        assert_eq!(store.next_version(), next_version);
        assert!(first.pin(first_version).is_some());
        assert!(second.pin(second_version).is_some());

        let foreign_store = CodeTreeStore::new();
        let foreign_reservation = foreign_store.reserve_versions(1).unwrap();
        let foreign_version = foreign_reservation.versions()[0];
        let mut foreign_tree = stamped_expression_tree(b"foreign", 815);
        foreign_tree.version = foreign_version;
        let foreign = foreign_store
            .prepare_group(foreign_reservation, vec![foreign_tree])
            .unwrap();
        let foreign_pin = foreign.pin(foreign_version).unwrap();
        let expected_owner = store.owner();
        assert!(matches!(
            store.prepare_commit_groups(&[&first, &foreign]),
            Err(CodeTreeError::ReservationAllocatorMismatch { owner })
                if owner == expected_owner
        ));
        assert!(store.is_empty());
        assert!(foreign_store.is_empty());
        assert_eq!(store.next_version(), next_version);
        assert!(first.pin(first_version).is_some());
        assert!(second.pin(second_version).is_some());
        assert!(foreign.pin(foreign_version).is_some());
        assert!(first_pin.same_revision(&first.pin(first_version).unwrap()));
        assert!(second_pin.same_revision(&second.pin(second_version).unwrap()));
        assert!(foreign_pin.same_revision(&foreign.pin(foreign_version).unwrap()));
    });
}

#[test]
fn invalid_trees_cannot_be_published_or_prepared() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let mut invalid = stamped_expression_tree(b"invalid", 800);
        invalid.root = CodeNodeId(u32::MAX);
        assert!(matches!(
            store.publish(invalid.clone()),
            Err(CodeTreeError::UnknownNode(node)) if node == invalid.root
        ));
        assert!(store.is_empty());

        let reservation = store.reserve_versions(2).unwrap();
        let versions = reservation.versions().to_vec();
        let mut valid = stamped_expression_tree(b"valid", 801);
        valid.version = versions[0];
        invalid.version = versions[1];
        assert!(matches!(
            store.prepare_group(reservation, vec![valid, invalid.clone()]),
            Err(CodeTreeError::UnknownNode(node)) if node == invalid.root
        ));
        assert!(store.is_empty());
        assert!(store.published(versions[0]).is_none());
        assert!(store.published(versions[1]).is_none());
    });
}

#[test]
fn publication_group_is_atomic_and_reserved_versions_are_never_reused() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let owner = store.owner();
        let forged_reservation = CodeTreeVersionReservation {
            allocator: Arc::new(CodeTreeVersionAllocator {
                owner,
                next: AtomicU64::new(1),
            }),
            versions: vec![CodeTreeVersion(1)].into_boxed_slice(),
        };
        assert!(matches!(
            store.publish_group(
                forged_reservation,
                vec![stamped_expression_tree(b"forged", 800)]
            ),
            Err(CodeTreeError::ReservationAllocatorMismatch {
                owner: found
            }) if found == owner
        ));
        assert!(store.is_empty());
        assert_eq!(store.next_version(), 1);

        let reservation = store.reserve_versions(2).unwrap();
        let versions = reservation.versions().to_vec();
        let source = b"1";
        let mut first = expression(UnitId(801), FileId(801), source);
        let second = expression(UnitId(802), FileId(802), source);
        first.version = versions[0];

        assert!(matches!(
            store.publish_group(reservation, vec![first.clone(), second]),
            Err(CodeTreeError::ReservationVersionMismatch { expected, actual })
                if expected == versions[1] && actual == CodeTreeVersion(0)
        ));
        assert!(store.is_empty());
        assert_eq!(store.next_version(), versions[1].0 + 1);

        let next = store.publish(first).unwrap();
        assert!(next.version().0 > versions[1].0);
        assert!(store.published(versions[0]).is_none());
    });
}

#[test]
fn owner_versions_are_unique_across_stores_and_retained_pins() {
    jai_base::run_on_compiler_stack(|| {
        let mut original = CodeTreeStore::new();
        let owner = original.owner();
        let first_pin = original
            .publish(stamped_expression_tree(b"first", 805))
            .unwrap();
        let mut independent = original.empty_same_owner();
        assert_eq!(independent.owner(), owner);
        assert!(independent.is_empty());
        assert_eq!(independent.next_version(), first_pin.version().0 + 1);
        let second_pin = independent
            .publish(stamped_expression_tree(b"second", 806))
            .unwrap();
        assert_ne!(first_pin.version(), second_pin.version());
        assert!(original.published(second_pin.version()).is_none());

        let mut clone = independent.clone();
        assert_eq!(clone.owner(), owner);
        let third_pin = clone
            .publish(stamped_expression_tree(b"third", 807))
            .unwrap();
        assert_ne!(first_pin.version(), third_pin.version());
        assert_ne!(second_pin.version(), third_pin.version());
        assert!(independent.published(third_pin.version()).is_none());

        drop(first_pin);
        drop(second_pin);
        drop(third_pin);
        drop(clone);
        drop(independent);
        drop(original);

        let mut fresh = CodeTreeStore::new();
        let fresh_pin = fresh
            .publish(stamped_expression_tree(b"fresh", 808))
            .unwrap();
        assert_ne!(fresh.owner(), owner);
        assert_eq!(fresh_pin.version(), CodeTreeVersion(1));
    });
}

#[test]
fn journals_authenticate_the_issuer_before_publication() {
    jai_base::run_on_compiler_stack(|| {
        let source_a = b"11";
        let mut store_a = CodeTreeStore::new();
        let version_a = store_a
            .publish(expression(UnitId(820), FileId(820), source_a))
            .unwrap()
            .version();
        let owner_a = store_a.owner();
        let mut journal = store_a.begin_journal(version_a).unwrap();
        journal
            .set_literal_s64(
                CodeNodeHandle {
                    version: version_a,
                    node: CodeNodeId(0),
                },
                15,
            )
            .unwrap();

        let source_b = b"22";
        let mut store_b = CodeTreeStore::new();
        let version_b = store_b
            .publish(expression(UnitId(821), FileId(821), source_b))
            .unwrap()
            .version();
        let owner_b = store_b.owner();
        assert_ne!(owner_a, owner_b);
        assert_eq!(version_a, version_b);
        assert_eq!(journal.owner(), owner_a);
        assert!(journal.authenticates_store(&store_a));
        assert!(!journal.authenticates_store(&store_b));

        let next_b = store_b.next_version();
        assert_eq!(
            journal.clone().commit(&mut store_b),
            Err(CodeTreeError::JournalIssuerMismatch {
                expected: owner_a,
                actual: owner_b,
            })
        );
        assert_eq!(store_b.next_version(), next_b);
        assert!(store_b.live(version_b).is_some());
        assert_eq!(
            store_b.published(version_b).unwrap().source.as_slice(),
            source_b
        );

        let mut empty_a = store_a.empty_same_owner();
        let next_a = store_a.next_version();
        assert_eq!(
            journal.clone().commit(&mut empty_a),
            Err(CodeTreeError::StaleHandle(version_a))
        );
        assert_eq!(store_a.next_version(), next_a);
        assert!(empty_a.is_empty());

        let mut same_issuer = store_a.clone();
        let edited_version = journal.commit(&mut same_issuer).unwrap();
        assert!(same_issuer.live(version_a).is_none());
        assert!(store_a.live(version_a).is_some());
        assert_eq!(
            same_issuer
                .published(edited_version)
                .unwrap()
                .tree()
                .node_text(CodeNodeId(0))
                .unwrap(),
            "15"
        );
        assert_eq!(
            store_a
                .published(version_a)
                .unwrap()
                .tree()
                .node_text(CodeNodeId(0))
                .unwrap(),
            "11"
        );
    });
}

#[test]
fn expired_owner_reference_cannot_resolve_to_a_recreated_version_pair() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1";
        let (target_owner, target) = {
            let mut store = CodeTreeStore::new();
            let pin = store
                .publish(expression(UnitId(805), FileId(805), source))
                .unwrap();
            (store.owner(), CodeNodeHandle {
                version: pin.version(),
                node: pin.root,
            })
        };

        let mut source_store = CodeTreeStore::new();
        let mut source_tree = expression(UnitId(806), FileId(806), source);
        source_tree.nodes[source_tree.root.0 as usize].enclosing_load =
            Some(CodeNodeReference::Owned {
                owner: target_owner,
                handle: target,
            });
        let source_pin = source_store.publish(source_tree).unwrap();

        let mut replacement = CodeTreeStore::new();
        let replacement_owner = replacement.owner();
        let replacement_pin = replacement
            .publish(expression(UnitId(807), FileId(807), b"22"))
            .unwrap();
        assert_ne!(replacement_owner, target_owner);
        assert_eq!(replacement_pin.version(), target.version);

        assert_eq!(
            CodeGraphImage::close(source_pin, |_, version| {
                (version == replacement_pin.version())
                    .then(|| replacement.published(version))
                    .flatten()
            })
            .unwrap_err(),
            crate::CodeGraphImageError::PinIdentityMismatch {
                expected_owner: target_owner,
                expected_version: target.version,
                actual_owner: replacement_owner,
                actual_version: replacement_pin.version(),
            }
        );
    });
}

#[test]
fn version_space_exhaustion_does_not_wrap() {
    jai_base::run_on_compiler_stack(|| {
        let store = CodeTreeStore::new();
        store.next_version.next.store(u64::MAX, Ordering::Relaxed);

        assert_eq!(
            store.reserve_versions(1).unwrap_err(),
            CodeTreeError::VersionSpaceExhausted
        );
        assert_eq!(store.next_version(), u64::MAX);
    });
}

#[test]
fn rolling_back_publication_does_not_reuse_its_version() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let checkpoint = store.checkpoint();
        let published = store
            .publish(stamped_expression_tree(b"rolled_back", 808))
            .unwrap();

        store.rollback(&checkpoint);
        assert!(store.published(published.version()).is_none());
        assert_eq!(store.next_version(), published.version().0 + 1);

        let next = store
            .publish(stamped_expression_tree(b"after_rollback", 809))
            .unwrap();
        assert!(next.version() > published.version());
    });
}

#[test]
fn code_graph_image_closes_exact_external_revision_pins_and_reference_cycles() {
    jai_base::run_on_compiler_stack(|| {
        let mut store = CodeTreeStore::new();
        let owner = store.owner();
        let reservation = store.reserve_versions(2).unwrap();
        let [first_version, second_version] = reservation
            .versions()
            .try_into()
            .expect("two reserved versions");
        let source = b"1";
        let mut first = expression(UnitId(811), FileId(811), source);
        let mut second = expression(UnitId(812), FileId(812), source);
        first.version = first_version;
        second.version = second_version;
        first.nodes[first.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
            owner,
            handle: CodeNodeHandle {
                version: second_version,
                node: second.root,
            },
        });
        second.nodes[second.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
            owner,
            handle: CodeNodeHandle {
                version: first_version,
                node: first.root,
            },
        });
        let pins = store
            .publish_group(reservation, vec![first, second])
            .unwrap();
        let image = CodeGraphImage::close(pins[0].clone(), |owner, version| {
            (owner == store.owner())
                .then(|| store.published(version))
                .flatten()
        })
        .unwrap();
        assert!(
            image
                .tree(owner, first_version)
                .unwrap()
                .same_revision(&pins[0])
        );
        assert!(
            image
                .tree(owner, second_version)
                .unwrap()
                .same_revision(&pins[1])
        );
        drop(store);
        drop(pins);

        assert_eq!(image.len(), 2);
        let first = image.tree(owner, first_version).unwrap();
        assert_eq!(first.owner(), owner);
        assert_eq!(first.version(), first_version);
        assert_eq!(first.tree().source.as_slice(), b"1");
        let second = image.tree(owner, second_version).unwrap();
        assert_eq!(second.owner(), owner);
        assert_eq!(second.version(), second_version);
        assert_eq!(second.tree().source.as_slice(), b"1");
    });
}

#[test]
fn code_graph_image_rejects_missing_and_mismatched_reference_pins() {
    jai_base::run_on_compiler_stack(|| {
        let mut source_store = CodeTreeStore::new();
        let (target_owner, target_version) = {
            let mut target_store = CodeTreeStore::new();
            let owner = target_store.owner();
            let pin = target_store
                .publish(expression(UnitId(820), FileId(820), b"1"))
                .unwrap();
            (owner, pin.version())
        };
        let source = b"1";
        let mut tree = expression(UnitId(821), FileId(821), source);
        tree.nodes[tree.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
            owner: target_owner,
            handle: CodeNodeHandle {
                version: target_version,
                node: CodeNodeId(0),
            },
        });
        let primary = source_store.publish(tree).unwrap();
        assert!(matches!(
            CodeGraphImage::close(primary.clone(), |_, _| None),
            Err(crate::CodeGraphImageError::MissingGraph { owner, version })
                if owner == target_owner && version == target_version
        ));

        let mut wrong_store = CodeTreeStore::new();
        let wrong_pin = wrong_store
            .publish(expression(UnitId(822), FileId(822), source))
            .unwrap();
        assert!(matches!(
            CodeGraphImage::close(primary, |_, _| Some(wrong_pin.clone())),
            Err(crate::CodeGraphImageError::PinIdentityMismatch {
                expected_owner,
                expected_version,
                actual_owner,
                actual_version,
            }) if expected_owner == target_owner
                && expected_version == CodeTreeVersion(1)
                && actual_owner == wrong_pin.owner()
                && actual_version == wrong_pin.version()
        ));
    });
}

#[test]
fn code_graph_closure_authenticates_references_from_every_metadata_field() {
    jai_base::run_on_compiler_stack(|| {
        let mut target_store = CodeTreeStore::new();
        let target = target_store
            .publish(stamped_expression_tree(b"target", 823))
            .unwrap();
        let reference = CodeNodeReference::Owned {
            owner: target.owner(),
            handle: CodeNodeHandle {
                version: target.version(),
                node: target.root,
            },
        };

        let attach = |tree: &mut CodeTree, field, reference| {
            let node = &mut tree.nodes[tree.root.0 as usize];
            match field {
                0 => node.enclosing_load = Some(reference),
                1 => {
                    node.metadata = crate::CodeNodeData::For {
                        flags: crate::CodeForFlags::default(),
                        v2: false,
                        macro_selector: None,
                        macro_expansion_procedure_call: Some(reference),
                    };
                },
                2 => {
                    node.metadata = crate::CodeNodeData::ProcedureBody {
                        header: Some(reference),
                    };
                },
                _ => {
                    let mut call = crate::CodeProcedureCallMetadata {
                        resolved_procedure_expression: None,
                        arguments_sorted: vec![None],
                        macro_expansion_block: None,
                        num_return_values_received: 0,
                    };
                    match field {
                        3 => call.resolved_procedure_expression = Some(reference),
                        4 => call.arguments_sorted.push(Some(reference)),
                        5 => call.macro_expansion_block = Some(reference),
                        _ => unreachable!(),
                    }
                    node.procedure_call = Some(call);
                },
            }
        };
        for field in 0..6 {
            let mut tree = stamped_expression_tree(b"source", 824);
            attach(&mut tree, field, reference);
            let mut source_store = CodeTreeStore::new();
            let primary = source_store.publish(tree).unwrap();
            assert!(matches!(
                CodeGraphImage::close(primary.clone(), |_, _| None),
                Err(crate::CodeGraphImageError::MissingGraph { owner, version })
                    if owner == target.owner() && version == target.version()
            ));
            let image = CodeGraphImage::close(primary, |owner, version| {
                (owner == target.owner() && version == target.version()).then(|| target.clone())
            })
            .unwrap();
            assert!(
                image
                    .tree(target.owner(), target.version())
                    .unwrap()
                    .same_revision(&target)
            );

            let mut invalid = stamped_expression_tree(b"source", 824);
            let missing = CodeNodeId(u32::MAX);
            attach(&mut invalid, field, CodeNodeReference::Local(missing));
            assert!(matches!(
                CodeTreeStore::new().publish(invalid),
                Err(CodeTreeError::UnknownNode(node)) if node == missing
            ));
        }
    });
}

#[test]
fn cloned_store_mutations_do_not_change_the_original() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"answer", 81);
        let mut original = CodeTreeStore::new();
        let version = original.publish(tree.clone()).unwrap().version();
        let mut branch = original.clone();

        branch
            .publish(stamped_expression_tree(b"next", 82))
            .unwrap();
        let mut replacement = CodeNode {
            text: Some("changed".into()),
            ..tree.nodes[tree.root.0 as usize].clone()
        };
        replacement.source = original
            .published(version)
            .unwrap()
            .syntax_source(tree.root)
            .unwrap();
        let edited = branch.edit(version, tree.root, replacement).unwrap();

        assert_eq!(original.trees().len(), 1);
        assert_eq!(branch.trees().len(), 3);
        assert_eq!(
            original.published(version).unwrap().nodes[tree.root.0 as usize]
                .text
                .as_deref(),
            tree.nodes[tree.root.0 as usize].text.as_deref()
        );
        assert!(original.retired_versions().is_empty());
        assert!(branch.published(version).is_some());
        assert!(branch.live(version).is_none());
        assert_eq!(
            branch.published(edited).unwrap().nodes[tree.root.0 as usize]
                .text
                .as_deref(),
            Some("changed")
        );
    });
}

#[test]
fn store_edits_are_transactional_and_versioned() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"answer";
        let mut tree = expression(UnitId(80), FileId(8), source);
        let semantic_owner = CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: UnitId(80),
                instance: UnitInstanceFingerprint([80; 32]),
            }),
            file: FileId(8),
            revision: SourceRevision(3),
        };
        let capture_origin = CodeCaptureOrigin {
            owner: semantic_owner,
            capture: CodeCaptureId(11),
        };
        tree.capture_origin = Some(capture_origin);
        tree.semantic_hir_owner = Some(semantic_owner);
        tree.nodes[tree.root.0 as usize].type_info_id = Some(jai_base::TypeInfoId::Interned(7));
        tree.set_semantic_expression_id(tree.root, 11);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let mut replacement = CodeNode {
            text: Some("changed".into()),
            ..tree.nodes[tree.root.0 as usize].clone()
        };
        replacement.source = store
            .published(version)
            .unwrap()
            .syntax_source(tree.root)
            .unwrap();
        let next = store.edit(version, tree.root, replacement).unwrap();
        assert_ne!(version, next);
        assert!(store.published(version).is_some());
        assert!(store.live(version).is_none());
        assert_eq!(
            store
                .node(CodeNodeHandle {
                    version,
                    node: tree.root
                })
                .unwrap()
                .text,
            tree.nodes[tree.root.0 as usize].text
        );
        assert_eq!(
            store.published(next).unwrap().nodes[0].text.as_deref(),
            Some("changed")
        );
        assert!(
            store.published(next).unwrap().nodes[0]
                .type_info_id
                .is_none()
        );
        assert!(
            store
                .published(next)
                .unwrap()
                .semantic_expression_id(tree.root)
                .is_none()
        );
        let published = store.published(next).unwrap();
        assert_eq!(published.capture_origin, Some(capture_origin));
        assert_eq!(published.semantic_hir_owner, Some(semantic_owner));
        let extracted = published.extract_subgraph(tree.root).unwrap();
        assert_eq!(extracted.capture_origin, Some(capture_origin));
        assert_eq!(extracted.semantic_hir_owner, Some(semantic_owner));
    });
}

#[test]
fn journal_noops_do_not_clear_valid_metadata_or_mark_changes() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"f(1 + \"before\")", 83);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let root = CodeNodeHandle {
            version,
            node: tree.root,
        };
        let ident = tree
            .nodes
            .iter()
            .find(|node| node.kind == CodeNodeKind::Ident)
            .map(|node| CodeNodeHandle {
                version,
                node: node.id,
            })
            .unwrap();
        let number =
            tree.nodes
                .iter()
                .find(|node| {
                    node.kind == CodeNodeKind::Literal
                        && node.literal.as_ref().is_some_and(|literal| {
                            matches!(literal, CodeLiteralValue::Number { .. })
                        })
                })
                .map(|node| CodeNodeHandle {
                    version,
                    node: node.id,
                })
                .unwrap();
        let string = tree
            .nodes
            .iter()
            .find(|node| {
                node.kind == CodeNodeKind::Literal
                    && node
                        .literal
                        .as_ref()
                        .is_some_and(|literal| matches!(literal, CodeLiteralValue::String(_)))
            })
            .map(|node| CodeNodeHandle {
                version,
                node: node.id,
            })
            .unwrap();
        let mut journal = store.begin_journal(version).unwrap();
        let unchanged = journal.node(root).unwrap().clone();
        journal.replace_node(tree.root, unchanged).unwrap();
        journal
            .set_text(root, tree.nodes[tree.root.0 as usize].text.clone())
            .unwrap();
        journal
            .set_identifier_name(
                ident,
                tree.nodes[ident.node.0 as usize].text.clone().unwrap(),
            )
            .unwrap();
        journal
            .set_flags(root, tree.nodes[tree.root.0 as usize].flags)
            .unwrap();
        journal.set_literal_s64(number, 1).unwrap();
        journal.set_literal_string(string, "before".into()).unwrap();
        let child_edges = journal.child_edges(root).unwrap();
        journal.set_child_edges(root, &child_edges).unwrap();
        assert!(journal.changed_nodes().is_empty());
        assert_eq!(journal.tree.root_type, tree.root_type);
        assert_eq!(
            journal.tree.semantic_expression_ids,
            tree.semantic_expression_ids
        );
        assert_eq!(journal.tree.expression_node_ids, tree.expression_node_ids);
        let next = journal.commit(&mut store).unwrap();
        let published = store.published(next).unwrap();
        assert_eq!(published.root_type, tree.root_type);
        assert_eq!(
            published.semantic_expression_ids,
            tree.semantic_expression_ids
        );
        assert_eq!(published.expression_node_ids, tree.expression_node_ids);
    });
}

#[test]
fn journal_commit_materializes_shared_children() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"f(1 + x)", 84);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let root = CodeNodeHandle {
            version,
            node: tree.root,
        };
        let child = tree.nodes[tree.root.0 as usize]
            .child(CodeChildRole::CallProcedureExpression)
            .unwrap();
        let mut journal = store.begin_journal(version).unwrap();
        journal
            .set_child_edges(root, &[
                CodeNodeChildHandle {
                    modifier: Default::default(),
                    role: CodeChildRole::CallProcedureExpression,
                    handle: CodeNodeHandle {
                        version,
                        node: child,
                    },
                },
                CodeNodeChildHandle {
                    modifier: Default::default(),
                    role: CodeChildRole::CallArgumentExpression(0),
                    handle: CodeNodeHandle {
                        version,
                        node: child,
                    },
                },
            ])
            .unwrap();
        let next = journal.commit(&mut store).unwrap();
        assert!(store.published(version).is_some());
        assert!(store.live(version).is_none());
        let published = store.published(next).unwrap();
        assert!(published.root_type.is_none());
        let children = &published.nodes[published.root.0 as usize].child_edges;
        assert_eq!(children.len(), 2);
        assert_eq!(
            children[0].node, children[1].node,
            "one shared syntax identity"
        );
        assert_eq!(children[0].role, CodeChildRole::CallProcedureExpression);
        assert_eq!(children[1].role, CodeChildRole::CallArgumentExpression(0));
        assert_eq!(
            published.nodes[children[0].node.0 as usize].type_info_id,
            tree.nodes[child.0 as usize].type_info_id
        );
        assert!(published.semantic_expression_ids.len() <= tree.semantic_expression_ids.len());
    });
}

#[test]
fn journal_rejects_invalid_source_backing_without_retiring_the_base() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"x";
        let tree = expression(UnitId(91), FileId(9), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let mut replacement = tree.nodes[0].clone();
        replacement.source.authored_mut().unwrap().range =
            jai_base::TextRange::new(0, source.len() + 1);
        let error = store.edit(version, tree.root, replacement).unwrap_err();
        assert!(matches!(error, CodeTreeError::InvalidSourceRange {
            node: CodeNodeId(0),
            ..
        }));
        assert!(store.published(version).is_some());
        assert!(store.retired_versions().is_empty());
    });
}

#[test]
fn returns_schema_ordered_preorder_handles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + x)";
        let tree = expression(UnitId(100), FileId(10), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let handles = store.preorder(store.code_handle(version).unwrap()).unwrap();
        assert_eq!(
            handles.iter().map(|handle| handle.node).collect::<Vec<_>>(),
            (0..tree.nodes.len())
                .map(|id| CodeNodeId(id as u32))
                .collect::<Vec<_>>()
        );
        assert!(matches!(
            store.preorder(CodeHandle {
                version: CodeTreeVersion(version.0 + 1),
                root: tree.root
            }),
            Err(CodeTreeError::StaleHandle(_))
        ));
    });
}

#[test]
fn renders_nested_edits_using_original_source_gaps() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + x)";
        let tree = expression(UnitId(110), FileId(11), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let child = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("x"))
            .map(|node| node.id)
            .unwrap();
        let replacement = CodeNode {
            text: Some("42".into()),
            ..tree.nodes[child.0 as usize].clone()
        };
        let next = store.edit(version, child, replacement).unwrap();
        let handle = store.code_handle(next).unwrap();
        assert_eq!(
            store
                .render(CodeNodeHandle {
                    version: next,
                    node: handle.root
                })
                .unwrap(),
            "f(1 + 42)"
        );
    });
}

#[test]
fn journals_multiple_edits_and_rejects_a_stale_commit() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + x)";
        let tree = expression(UnitId(140), FileId(14), source);
        let mut store = CodeTreeStore::new();
        let base = store.publish(tree.clone()).unwrap().version();
        let mut journal = store.begin_journal(base).unwrap();
        let literals = tree
            .nodes
            .iter()
            .filter(|node| node.text.as_deref() == Some("1") || node.text.as_deref() == Some("x"))
            .map(|node| node.id)
            .collect::<Vec<_>>();
        let first = journal
            .node(CodeNodeHandle {
                version: base,
                node: literals[0],
            })
            .unwrap()
            .clone();
        let second = journal
            .node(CodeNodeHandle {
                version: base,
                node: literals[1],
            })
            .unwrap()
            .clone();
        journal
            .replace_node(literals[0], CodeNode {
                text: Some("2".into()),
                ..first
            })
            .unwrap();
        journal
            .replace_node(literals[1], CodeNode {
                text: Some("y".into()),
                ..second
            })
            .unwrap();
        assert_eq!(journal.changed_nodes().len(), 2);
        let next = journal.commit(&mut store).unwrap();
        let handle = store.code_handle(next).unwrap();
        assert_eq!(
            store
                .render(CodeNodeHandle {
                    version: next,
                    node: handle.root
                })
                .unwrap(),
            "f(2 + y)"
        );

        let stale_journal = store.begin_journal(next).unwrap();
        let _newer = store
            .edit(
                next,
                handle.root,
                tree.nodes[handle.root.0 as usize].clone(),
            )
            .unwrap();
        assert!(matches!(
            stale_journal.commit(&mut store),
            Err(CodeTreeError::StaleHandle(_))
        ));
    });
}

#[test]
fn journals_schema_fields_and_materializes_shared_children() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + x)";
        let tree = expression(UnitId(150), FileId(15), source);
        let mut store = CodeTreeStore::new();
        let base = store.publish(tree.clone()).unwrap().version();
        let root = CodeNodeHandle {
            version: base,
            node: tree.root,
        };
        let snapshot = store.snapshot(root).unwrap();
        assert_eq!(snapshot.kind, CodeNodeKind::ProcedureCall);
        assert_eq!(
            snapshot.child_edges.len(),
            tree.nodes[tree.root.0 as usize].child_edges.len()
        );

        let mut journal = store.begin_journal(base).unwrap();
        journal.set_text(root, Some("rewritten".into())).unwrap();
        let foreign = CodeNodeHandle {
            version: CodeTreeVersion(base.0 + 1),
            node: tree.root,
        };
        assert!(matches!(
            journal.set_text(foreign, None),
            Err(CodeTreeError::ForeignHandle { .. })
        ));
        let callee = snapshot.child_edges[0];
        let duplicate = [callee, CodeNodeChildHandle {
            modifier: Default::default(),
            role: CodeChildRole::CallArgumentExpression(0),
            handle: callee.handle,
        }];
        journal.set_child_edges(root, &duplicate).unwrap();
        let next = journal.commit(&mut store).unwrap();
        assert!(store.published(base).is_some());
        assert!(store.live(base).is_none());
        let published = store.published(next).unwrap();
        let children = &published.nodes[published.root.0 as usize].child_edges;
        assert_eq!(children.len(), 2);
        assert_eq!(
            children[0].node, children[1].node,
            "one shared syntax identity"
        );
        assert_eq!(children[0].role, CodeChildRole::CallProcedureExpression);
        assert_eq!(children[1].role, CodeChildRole::CallArgumentExpression(0));
    });
}

#[test]
fn preserves_unicode_string_literal_payloads_and_spelling() {
    jai_base::run_on_compiler_stack(|| {
        let source = "\"zażółć\"".as_bytes();
        let tree = expression(UnitId(160), FileId(16), source);
        assert_eq!(
            tree.nodes[0].literal,
            Some(CodeLiteralValue::String("zażółć".into()))
        );
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let mut journal = store.begin_journal(version).unwrap();
        journal
            .set_literal_string(
                CodeNodeHandle {
                    version,
                    node: CodeNodeId(0),
                },
                "東京".into(),
            )
            .unwrap();
        let next = journal.commit(&mut store).unwrap();
        assert_eq!(
            store
                .render(CodeNodeHandle {
                    version: next,
                    node: CodeNodeId(0)
                })
                .unwrap(),
            "\"東京\""
        );
    });
}

#[test]
fn revision_view_aliases_and_leaves_the_snapshot_unchanged() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1";
        let tree = expression(UnitId(170), FileId(17), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        store.ensure_view(version).unwrap().nodes[0].text = Some("2".into());
        assert_eq!(
            store.live(version).unwrap().nodes[0].text.as_deref(),
            Some("2")
        );
        assert_eq!(
            store.published(version).unwrap().nodes[0].text.as_deref(),
            Some("1")
        );
        let _ = store.ensure_view(version).unwrap();
        assert_eq!(store.views.len(), 1);
    });
}

#[test]
fn retired_version_is_absent_from_live_and_ensure_view() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1";
        let tree = expression(UnitId(173), FileId(17), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        store.ensure_view(version).unwrap().nodes[0].text = Some("9".into());
        assert_eq!(
            store.live(version).unwrap().nodes[0].text.as_deref(),
            Some("9")
        );
        let mut journal = store.begin_journal(version).unwrap();
        journal
            .set_literal_s64(
                CodeNodeHandle {
                    version,
                    node: CodeNodeId(0),
                },
                2,
            )
            .unwrap();
        let next = journal.commit(&mut store).unwrap();
        assert_ne!(next, version);
        assert!(
            store.published(version).is_some(),
            "retirement keeps the immutable pin readable"
        );
        assert!(
            store.live(version).is_none(),
            "retired version must not revive through a leftover view"
        );
        assert!(
            matches!(store.ensure_view(version), Err(CodeTreeError::StaleHandle(stale)) if stale == version)
        );
        assert!(!store.views.contains_key(&version));
        assert_eq!(
            store.live(next).unwrap().nodes[0].text.as_deref(),
            Some("2")
        );
    });
}

#[test]
fn snapshot_from_interior_node_publishes_an_independent_revision() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1 + 2";
        let tree = expression(UnitId(171), FileId(17), source);
        let interior = tree.nodes[tree.root.0 as usize]
            .child(CodeChildRole::BinaryLeft)
            .unwrap();
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let extracted = store
            .snapshot_from_node(CodeNodeHandle {
                version,
                node: interior,
            })
            .unwrap();
        assert_ne!(extracted, version);
        assert!(store.published(version).is_some());
        store.ensure_view(extracted).unwrap().nodes[0].text = Some("9".into());
        assert_ne!(
            store.live(extracted).unwrap().nodes[0].text,
            store.published(version).unwrap().nodes[interior.0 as usize].text
        );
    });
}

#[test]
fn journal_renders_a_shared_operand_in_each_original_slot() {
    jai_base::run_on_compiler_stack(|| {
        let tree = stamped_expression_tree(b"f(1, 2) + 3", 84);
        let mut store = CodeTreeStore::new();
        let pin = store.publish(tree).unwrap();
        let mut replacement = pin.nodes[pin.root.0 as usize].clone();
        replacement.source = pin.syntax_source(pin.root).unwrap();
        let left = replacement.child(CodeChildRole::BinaryLeft).unwrap();
        for edge in &mut replacement.child_edges {
            if edge.role == CodeChildRole::BinaryRight {
                edge.node = left;
            }
        }
        let mut journal = store.begin_journal(pin.version()).unwrap();
        journal.replace_node(pin.root, replacement).unwrap();
        assert_eq!(
            journal.render(pin.tree().handle(pin.root)).unwrap(),
            "f(1, 2) + f(1, 2)"
        );
    });
}
