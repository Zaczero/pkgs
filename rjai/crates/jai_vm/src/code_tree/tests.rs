use std::collections::BTreeMap;

use jai_base::{FileId, TextRange, UnitId};
use jai_codetree::{
    CodeChildRole, CodeNodeChild, CodeNodeFlags, CodeNodeReference, CodeProcedureCallMetadata,
    CodeTreeStore,
};
use jai_comptime_protocol::CodeLiteralValueFlags;

use super::*;
use crate::code_fixtures::{append_procedure_header, expression, procedure_header, quoted_tree};

mod module_paths;

fn literal_store(source: &[u8], unit: u32) -> (CodeTreeStore, jai_codetree::CodeHandle) {
    let tree = expression(UnitId(unit), FileId(unit), source);
    let mut store = CodeTreeStore::new();
    let pin = store.publish(tree).unwrap();
    let handle = store.code_handle(pin.version()).unwrap();
    (store, handle)
}

#[test]
fn snapshot_stringification_preserves_resource_failures() {
    jai_base::run_on_compiler_stack(|| {
        let (store, handle) = literal_store(b"42", 17);
        let value = CodeValue::Code(OwnedCode {
            owner: store.owner().into(),
            handle,
        });
        let runtime = CodeTreeRuntime::new(&store);
        assert_eq!(runtime.stringify_bytes(value).unwrap(), b"42");
        jai_base::initialize_stack_floor_with_size(0);
        assert_eq!(
            runtime.stringify_bytes(value),
            Err(CodeTreeRuntimeError::CompilerStack)
        );
    });
}

#[test]
fn captured_syntax_publication_rolls_back_missing_dependencies_and_retries_with_their_owner() {
    use std::cell::RefCell;
    use std::rc::Rc;
    let (destination, original) = literal_store(b"37", 1111);
    let (provider, provider_root) = literal_store(b"79", 1112);
    let mut syntax = destination
        .published(original.version)
        .unwrap()
        .tree()
        .clone();
    syntax.nodes[syntax.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
        owner: provider.owner(),
        handle: jai_codetree::CodeNodeHandle {
            version: provider_root.version,
            node: provider_root.root,
        },
    });
    let destination = Rc::new(RefCell::new(destination));
    let cells = CodeCells {
        destination: Some(Rc::clone(&destination)),
        stores: Rc::new(BTreeMap::new()),
    };
    let original_pin = destination.borrow().published(original.version).unwrap();
    let before = (
        destination.borrow().len(),
        destination.borrow().next_version(),
    );
    assert!(matches!(
        cells.publish_syntax(syntax.clone()),
        Err(CodeValueCaptureError::Runtime(
            CodeTreeRuntimeError::InvalidValue,
        ))
    ));
    assert_eq!(
        (
            destination.borrow().len(),
            destination.borrow().next_version()
        ),
        before
    );
    assert!(
        destination
            .borrow()
            .published(original.version)
            .unwrap()
            .same_revision(&original_pin)
    );
    let provider_owner = provider.owner().into();
    let cells = CodeCells {
        stores: Rc::new(BTreeMap::from([(
            provider_owner,
            Rc::new(RefCell::new(provider)),
        )])),
        ..cells
    };
    let pin = cells
        .publish_syntax(syntax)
        .expect("publish with the actual provider available");
    assert_eq!(pin.graph().len(), 2);
    assert_eq!(
        CodeTreeRuntime::from_graph(pin.graph()).literal_s64(pin.value()),
        Ok(37)
    );
    assert_eq!(destination.borrow().len(), before.0 + 1);
}

#[test]
fn captured_syntax_publication_reports_busy_owner_without_mutation() {
    use std::cell::RefCell;
    use std::rc::Rc;
    let (destination, original) = literal_store(b"37", 1111);
    let syntax = destination
        .published(original.version)
        .unwrap()
        .tree()
        .clone();
    let destination = Rc::new(RefCell::new(destination));
    let cells = CodeCells {
        destination: Some(Rc::clone(&destination)),
        stores: Rc::new(BTreeMap::new()),
    };
    let guard = destination.borrow_mut();
    let before = (guard.len(), guard.next_version());
    assert!(matches!(
        cells.publish_syntax(syntax),
        Err(CodeValueCaptureError::PublicationOwnerBusy)
    ));
    assert_eq!((guard.len(), guard.next_version()), before);
}

#[test]
fn pinned_code_reader_ignores_internal_edits_and_outlives_source_services() {
    fn transferable<T: Send + Sync>() {}
    transferable::<PinnedCodeValue>();
    let (store, handle) = literal_store(b"37", 1113);
    let owner = store.owner().into();
    let store = std::rc::Rc::new(std::cell::RefCell::new(store));
    let cells = CodeCells {
        destination: Some(std::rc::Rc::clone(&store)),
        stores: std::rc::Rc::new(BTreeMap::new()),
    };
    let value = CodeValue::Code(OwnedCode { owner, handle });
    let pin = cells.pin(value).unwrap();
    cells
        .edit(value, |store, node| store.set_literal_s64(node, 79))
        .unwrap();
    assert_eq!(
        cells
            .query(value, |runtime| runtime.literal_s64(value))
            .unwrap(),
        79
    );
    drop(cells);
    drop(store);
    let runtime = CodeTreeRuntime::from_graph(pin.graph());
    let (root, nodes) = runtime.get_nodes(value).unwrap();
    assert_eq!(runtime.literal_s64(root).unwrap(), 37);
    assert_eq!(nodes, vec![root]);
    assert_eq!(runtime.stringify(value).unwrap(), "37");
}

#[test]
fn transferred_source_keeps_presentation_without_minting_a_lexical_pin() {
    let (store, handle) = literal_store(b"7", 1116);
    let pin = store.published(handle.version).unwrap();
    let mut node = pin.nodes[pin.root.0 as usize].clone();
    node.id = jai_codetree::CodeNodeId(0);
    node.source = pin.syntax_source(pin.root).unwrap();
    let captured =
        jai_codetree::CodeTree::from_syntax(jai_codetree::CodeNodeId(0), vec![node]).unwrap();
    captured.validate().unwrap();
    assert!(captured.lexical_origin(captured.root).is_some());
    let wire = postcard::to_allocvec(&captured).unwrap();
    let transferred: jai_codetree::CodeTree = postcard::from_bytes(&wire).unwrap();
    transferred.validate().unwrap();
    assert_eq!(transferred.render_node(transferred.root).unwrap(), "7");
    assert!(transferred.lexical_origin(transferred.root).is_none());
    assert!(transferred.nodes[0].source.syntax_context().is_none());
}

#[test]
fn transferred_edit_retains_original_source_gaps_and_filename() {
    let source = "// é\nanswer :: 17; // retained\n".as_bytes();
    let tree = crate::code_fixtures::source_file(
        jai_base::UnitId(1117),
        jai_base::FileId(1117),
        source,
        b"/project/original.jai",
    );
    let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
    let mut edited = pin.tree().clone();
    for node in &mut edited.nodes {
        node.source = pin.syntax_source(node.id).unwrap();
    }
    let literal = edited
        .nodes
        .iter()
        .find(|node| {
            matches!(
                node.literal,
                Some(jai_codetree::CodeLiteralValue::Number { .. })
            )
        })
        .unwrap()
        .id;
    edited.set_literal_s64(literal, 23).unwrap();
    let expected = edited.render_node(edited.root).unwrap();
    assert!(expected.contains("answer :: 23;"));
    let bytes = postcard::to_allocvec(&edited).unwrap();
    assert!(
        postcard::from_bytes::<jai_codetree::CodeTree>(&bytes[..bytes.len() - 1]).is_err(),
        "a truncated transfer cannot become a Code tree"
    );
    let decoded: jai_codetree::CodeTree = postcard::from_bytes(&bytes).unwrap();
    decoded.validate().unwrap();
    assert_eq!(decoded.render_node(decoded.root).unwrap(), expected);
    assert_eq!(
        decoded.presentation_name(literal).unwrap().0,
        Some(&b"/project/original.jai"[..])
    );
    assert!(decoded.lexical_origin(literal).is_none());
    assert_eq!(
        decoded.source_location(literal).unwrap().range,
        pin.tree().source_location(literal).unwrap().range
    );
    let mut store = CodeTreeStore::new();
    let version = store.publish(decoded).unwrap().version();
    let runtime = CodeTreeRuntime::new(&store);
    let node = CodeValue::Node(OwnedCodeNode {
        owner: store.owner().into(),
        handle: jai_codetree::CodeNodeHandle {
            version,
            node: literal,
        },
    });
    assert_eq!(
        runtime.source_span(node).unwrap(),
        Some((FileId(1117), 2, 11, 2, 12))
    );
    assert_eq!(
        runtime.source_filename(node, Some("/ambient.jai")).unwrap(),
        b"/project/original.jai"
    );
}

#[test]
fn standalone_transfer_encodes_each_original_backing_once_across_revisions() {
    fn encoded(count: usize) -> (Vec<u8>, Vec<u8>) {
        let marker = b"UNIQUE_STANDALONE_SOURCE_MARKER_b7482c31";
        let mut source = format!("// {}\n", std::str::from_utf8(marker).unwrap());
        for i in 0..count {
            source.push_str(&format!("item_{i} :: {i};\n"));
        }
        let tree = crate::code_fixtures::source_file(
            UnitId(1118),
            FileId(1118),
            source.as_bytes(),
            b"/project/shared.jai",
        );
        let mut store = CodeTreeStore::new();
        let original = store.publish(tree).unwrap();
        let mut first = original.tree().clone();
        for node in &mut first.nodes {
            node.source = original.syntax_source(node.id).unwrap();
        }
        let first = store.publish(first).unwrap();
        let mut second = first.tree().clone();
        for node in &mut second.nodes {
            node.source = first.syntax_source(node.id).unwrap();
        }
        let bytes = postcard::to_allocvec(&second).unwrap();
        let transferred: jai_codetree::CodeTree = postcard::from_bytes(&bytes).unwrap();
        transferred.validate().unwrap();
        let reencoded = postcard::to_allocvec(&transferred).unwrap();
        assert_eq!(
            reencoded
                .windows(marker.len())
                .filter(|window| *window == marker.as_slice())
                .count(),
            2,
            "re-encoding must keep the two original backings distinct"
        );
        assert_eq!(
            transferred.render_node(transferred.root).unwrap(),
            second.render_node(second.root).unwrap()
        );
        assert!(transferred.lexical_origin(transferred.root).is_none());
        (bytes, marker.to_vec())
    }
    let (small, marker) = encoded(16);
    let (large, _) = encoded(32);
    for bytes in [&small, &large] {
        assert_eq!(
            bytes
                .windows(marker.len())
                .filter(|window| *window == marker.as_slice())
                .count(),
            2,
            "one current graph source and one distinct retained original"
        );
    }
    assert!(
        large.len() < small.len() * 3,
        "doubling syntax must not quadruple wire bytes"
    );
}

#[test]
fn store_copies_share_their_original_presentation_backing_on_transfer() {
    let marker = b"UNIQUE_STORE_SOURCE_MARKER_f91d3c2a";
    let source = format!(
        "// {}\nanswer :: 17;\n",
        std::str::from_utf8(marker).unwrap()
    );
    let tree = crate::code_fixtures::source_file(
        UnitId(1119),
        FileId(1119),
        source.as_bytes(),
        b"/project/store-copy.jai",
    );
    let mut store = CodeTreeStore::new();
    let original = store.publish(tree).unwrap();
    let extracted = original.extract_subgraph(original.root).unwrap();
    let extracted_bytes = postcard::to_allocvec(&extracted).unwrap();
    let view = store.ensure_view(original.version()).unwrap();
    let view_bytes = postcard::to_allocvec(view).unwrap();
    let snapshot = store
        .snapshot_from_node(original.tree().handle(original.root))
        .unwrap();
    let snapshot_bytes = postcard::to_allocvec(store.published(snapshot).unwrap().tree()).unwrap();
    for bytes in [extracted_bytes, view_bytes, snapshot_bytes] {
        assert_eq!(
            bytes
                .windows(marker.len())
                .filter(|window| *window == marker)
                .count(),
            1,
            "an owner-preserving copy must transfer the original backing once"
        );
        let decoded: jai_codetree::CodeTree = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.render_node(decoded.root).unwrap(), source);
        assert!(decoded.lexical_origin(decoded.root).is_none());
    }
}

#[test]
fn shared_subnode_pins_keep_foreign_revision_ordinals_distinct() {
    let (foreign, foreign_handle) = literal_store(b"79", 1114);
    let foreign_pin = foreign.published(foreign_handle.version).unwrap();
    let mut tree = expression(UnitId(1115), FileId(1115), b"37");
    let root = tree.root;
    tree.nodes[root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
        owner: foreign.owner(),
        handle: foreign_pin.tree().handle(foreign_handle.root),
    });
    let mut store = CodeTreeStore::new();
    let primary = store.publish(tree).unwrap();
    let graph = jai_codetree::CodeGraphImage::close(primary.clone(), |owner, version| {
        (owner == foreign_pin.owner() && version == foreign_pin.version())
            .then(|| foreign_pin.clone())
    })
    .unwrap();
    let value = CodeValue::Code(OwnedCode {
        owner: store.owner().into(),
        handle: store.code_handle(primary.version()).unwrap(),
    });
    let pin = PinnedCodeValue::from_graph(value, graph).unwrap();
    let local = pin
        .for_node(OwnedCodeNode {
            owner: store.owner().into(),
            handle: primary.tree().handle(root),
        })
        .unwrap();
    let remote = pin
        .for_node(OwnedCodeNode {
            owner: foreign.owner().into(),
            handle: foreign_pin.tree().handle(foreign_handle.root),
        })
        .unwrap();
    assert_eq!(local.value().node().node, remote.value().node().node);
    assert!(std::ptr::eq(pin.graph(), local.graph()));
    assert!(std::ptr::eq(pin.graph(), remote.graph()));
    assert_ne!(local.value_key(), remote.value_key());
    let direct = PinnedCodeValue::from_graph(
        remote.value(),
        jai_codetree::CodeGraphImage::close(foreign_pin.clone(), |_, _| None).unwrap(),
    )
    .unwrap();
    assert_eq!(
        remote.value_key(),
        direct.value_key(),
        "a subnode's identity does not depend on an unrelated retaining primary"
    );
    drop(store);
    drop(foreign);
    let runtime = CodeTreeRuntime::from_graph(pin.graph());
    assert_eq!(runtime.literal_s64(local.value()).unwrap(), 37);
    assert_eq!(runtime.literal_s64(remote.value()).unwrap(), 79);
}

#[test]
fn code_cells_pin_published_revisions_while_recapture_observes_the_edited_view() {
    jai_base::run_on_compiler_stack(|| {
        let (store, handle) = literal_store(b"37", 1103);
        let owner = store.owner().into();
        let store = std::rc::Rc::new(std::cell::RefCell::new(store));
        let cells = CodeCells {
            destination: Some(std::rc::Rc::clone(&store)),
            stores: std::rc::Rc::new(std::collections::BTreeMap::new()),
        };
        let value = CodeValue::Code(OwnedCode { owner, handle });
        let first = cells.pin(value).unwrap();
        let alias = cells.pin(value).unwrap();
        assert_eq!(first.value_key(), alias.value_key());
        assert!(
            first
                .graph()
                .primary()
                .same_revision(alias.graph().primary())
        );
        cells
            .edit(value, |store, node| store.set_literal_s64(node, 79))
            .unwrap();
        let second = cells.pin(value).unwrap();
        assert_eq!(first.value_key(), second.value_key());
        assert_eq!(
            first.graph().primary().revision_identity(),
            second.graph().primary().revision_identity()
        );
        let node = handle.root;
        assert_eq!(first.graph().primary().node_text(node).unwrap(), "37");
        assert_eq!(second.graph().primary().node_text(node).unwrap(), "37");
        let recaptured_value = cells.get_code(value).unwrap();
        let recaptured = cells.pin(recaptured_value).unwrap();
        assert_ne!(first.value_key(), recaptured.value_key());
        assert_ne!(
            first.graph().revision_identity(),
            recaptured.graph().revision_identity()
        );
        assert_eq!(
            recaptured
                .graph()
                .primary()
                .node_text(recaptured_value.node().node)
                .unwrap(),
            "79"
        );
        let same_text_value = cells.get_code(value).unwrap();
        let same_text = cells.pin(same_text_value).unwrap();
        assert_ne!(recaptured.value_key(), same_text.value_key());
        assert_eq!(
            same_text
                .graph()
                .primary()
                .node_text(same_text_value.node().node)
                .unwrap(),
            "79"
        );
        assert_ne!(
            recaptured.graph().revision_identity(),
            same_text.graph().revision_identity()
        );
        drop(cells);
        drop(store);
        assert_eq!(first.graph().primary().node_text(node).unwrap(), "37");
    });
}

#[test]
fn code_cells_pin_reports_borrow_refusal_and_can_retry() {
    jai_base::run_on_compiler_stack(|| {
        let (store, handle) = literal_store(b"51", 1104);
        let owner = store.owner().into();
        let store = std::rc::Rc::new(std::cell::RefCell::new(store));
        let cells = CodeCells {
            destination: Some(std::rc::Rc::clone(&store)),
            stores: std::rc::Rc::new(std::collections::BTreeMap::new()),
        };
        let value = CodeValue::Code(OwnedCode { owner, handle });
        let borrowed = store.borrow_mut();
        assert!(matches!(
            cells.pin(value),
            Err(CodeValueCaptureError::Runtime(
                CodeTreeRuntimeError::BorrowUnavailable { owner: actual }
            )) if actual == owner
        ));
        drop(borrowed);
        let pin = cells.pin(value).unwrap();
        assert_eq!(pin.value(), value);
        assert_eq!(pin.graph().primary().node_text(handle.root).unwrap(), "51");
    });
}

#[test]
fn code_graph_pins_keep_original_provider_revisions_and_recapture_reads_the_view() {
    jai_base::run_on_compiler_stack(|| {
        let (provider, provider_handle) = literal_store(b"51", 1105);
        let provider_owner = provider.owner();
        let provider = std::rc::Rc::new(std::cell::RefCell::new(provider));
        let mut consumer = CodeTreeStore::new();
        let consumer_owner = consumer.owner();
        let mut tree = expression(UnitId(1106), FileId(1106), b"79");
        tree.nodes[tree.root.0 as usize].enclosing_load = Some(CodeNodeReference::Owned {
            owner: provider_owner,
            handle: jai_codetree::CodeNodeHandle {
                version: provider_handle.version,
                node: provider_handle.root,
            },
        });
        let version = consumer.publish(tree).unwrap().version();
        let value = CodeValue::Code(OwnedCode {
            owner: consumer_owner.into(),
            handle: consumer.code_handle(version).unwrap(),
        });
        let consumer = std::rc::Rc::new(std::cell::RefCell::new(consumer));
        let cells = CodeCells {
            destination: Some(consumer),
            stores: std::rc::Rc::new(std::collections::BTreeMap::from([(
                provider_owner.into(),
                std::rc::Rc::clone(&provider),
            )])),
        };
        let before = cells.pin(value).unwrap();
        provider
            .borrow_mut()
            .set_literal_s64(
                jai_codetree::CodeNodeHandle {
                    version: provider_handle.version,
                    node: provider_handle.root,
                },
                113,
            )
            .unwrap();
        let after = cells.pin(value).unwrap();
        assert!(
            before
                .graph()
                .primary()
                .same_revision(after.graph().primary())
        );
        assert_eq!(
            before.graph().revision_identity(),
            after.graph().revision_identity()
        );
        assert_eq!(
            before
                .graph()
                .tree(provider_owner, provider_handle.version)
                .unwrap()
                .node_text(provider_handle.root)
                .unwrap(),
            "51"
        );
        assert_eq!(
            after
                .graph()
                .tree(provider_owner, provider_handle.version)
                .unwrap()
                .node_text(provider_handle.root)
                .unwrap(),
            "51"
        );
        let provider_value = CodeValue::Code(OwnedCode {
            owner: provider_owner.into(),
            handle: provider_handle,
        });
        let recaptured_value = cells.get_code(provider_value).unwrap();
        let recaptured = cells.pin(recaptured_value).unwrap();
        assert_eq!(
            recaptured
                .graph()
                .primary()
                .node_text(recaptured_value.node().node)
                .unwrap(),
            "113"
        );
    });
}

#[test]
fn code_cells_publish_and_resolve_through_the_destination_issuer() {
    jai_base::run_on_compiler_stack(|| {
        let source_store = std::rc::Rc::new(std::cell::RefCell::new(CodeTreeStore::new()));
        let source_version = source_store
            .borrow_mut()
            .publish(expression(UnitId(47), FileId(47), b"11"))
            .unwrap()
            .version();
        let source_owner = jai_semantic_model::MetadataOwnerId::from(source_store.borrow().owner());
        let source_handle = source_store.borrow().code_handle(source_version).unwrap();

        let destination_store = std::rc::Rc::new(std::cell::RefCell::new(CodeTreeStore::new()));
        let destination_owner =
            jai_semantic_model::MetadataOwnerId::from(destination_store.borrow().owner());
        let wrong_provider_store = std::cell::RefCell::new(CodeTreeStore::new());
        let wrong_provider_owner =
            jai_semantic_model::MetadataOwnerId::from(wrong_provider_store.borrow().owner());
        let stores = std::rc::Rc::new(std::collections::BTreeMap::from([
            (source_owner, source_store.clone()),
            (wrong_provider_owner, destination_store.clone()),
        ]));
        let cells = crate::CodeCells {
            destination: Some(destination_store.clone()),
            stores: stores.clone(),
        };
        let source = CodeValue::Code(crate::OwnedCode {
            owner: source_owner,
            handle: source_handle,
        });

        let copied = cells.get_code(source).unwrap();
        let CodeValue::Code(copied) = copied else {
            panic!("compiler_get_code returns Code");
        };
        assert_eq!(copied.owner, destination_owner);
        let copied_pin = destination_store
            .borrow()
            .published(copied.handle.version)
            .unwrap();
        let (retained, original) = copied_pin
            .node(copied.handle.root)
            .unwrap()
            .source
            .retained_source()
            .expect("compiler_get_code retains the actual source node");
        assert_eq!(retained.owner(), source_store.borrow().owner());
        assert_eq!(retained.version(), source_version);
        assert_eq!(original, source_handle.root);
        assert_eq!(
            destination_store
                .borrow()
                .code(copied.handle)
                .unwrap()
                .source
                .as_slice(),
            b"11"
        );
        assert_eq!(
            cells
                .query(CodeValue::Code(copied), |runtime| {
                    runtime.literal_s64(CodeValue::Code(copied))
                })
                .unwrap(),
            11
        );
        assert!(matches!(
            cells.query(
                CodeValue::Code(crate::OwnedCode {
                    owner: wrong_provider_owner,
                    handle: copied.handle,
                }),
                |runtime| {
                    runtime.literal_s64(CodeValue::Code(crate::OwnedCode {
                        owner: wrong_provider_owner,
                        handle: copied.handle,
                    }))
                },
            ),
            Err(CodeTreeRuntimeError::ForeignOwner {
                expected,
                actual,
            }) if expected == wrong_provider_owner && actual == destination_owner
        ));

        let source_only = crate::CodeCells {
            destination: None,
            stores: stores.clone(),
        };
        assert_eq!(
            source_only.get_code(source),
            Err(CodeTreeRuntimeError::InvalidValue)
        );
        source_only
            .edit(source, |store, handle| store.set_literal_s64(handle, 12))
            .unwrap();
        assert_eq!(
            source_only
                .query(source, |runtime| runtime.literal_s64(source))
                .unwrap(),
            12
        );
        let callback_error = CodeTreeRuntimeError::InvalidLiteral(jai_codetree::CodeNodeId(7));
        assert_eq!(
            source_only.query(source, |_| Err::<(), _>(callback_error.clone())),
            Err(callback_error)
        );
        source_only
            .edit(source, |store, handle| store.set_literal_s64(handle, 13))
            .unwrap();
        assert_eq!(
            cells
                .query(source, |runtime| runtime.literal_s64(source))
                .unwrap(),
            13
        );
    });
}

#[test]
fn code_cells_extract_interior_node_with_its_original_pin() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"1 + 2";
        let tree = expression(UnitId(99323), FileId(99323), source);
        let child = tree.nodes[tree.root.0 as usize]
            .child(jai_codetree::CodeChildRole::BinaryRight)
            .unwrap();
        let store = std::rc::Rc::new(std::cell::RefCell::new(CodeTreeStore::new()));
        let pin = store.borrow_mut().publish(tree).unwrap();
        let owner = jai_semantic_model::MetadataOwnerId::from(pin.owner());
        let cells = crate::CodeCells {
            destination: Some(store.clone()),
            stores: std::rc::Rc::new(std::collections::BTreeMap::from([(owner, store.clone())])),
        };
        let node = CodeValue::Node(crate::OwnedCodeNode {
            owner,
            handle: pin.tree().handle(child),
        });
        let CodeValue::Code(copied) = cells.get_code(node).unwrap() else {
            panic!("compiler_get_code returns Code");
        };
        let copied_pin = store.borrow().published(copied.handle.version).unwrap();
        let (source_pin, original) = copied_pin
            .node(copied.handle.root)
            .unwrap()
            .source
            .retained_source()
            .expect("the copied interior node retains its source");
        assert!(source_pin.same_revision(&pin));
        assert_eq!(original, child);
        assert_ne!(copied.handle.root, child);
    });
}

#[test]
fn code_constants_authenticate_the_selected_issuer_before_admission() {
    jai_base::run_on_compiler_stack(|| {
        let (store_a, handle_a) = literal_store(b"11", 161);
        let (store_b, handle_b) = literal_store(b"22", 162);
        let owner_a = jai_semantic_model::MetadataOwnerId::from(store_a.owner());
        let owner_b = jai_semantic_model::MetadataOwnerId::from(store_b.owner());
        assert_ne!(owner_a, owner_b);
        assert_eq!(handle_a.version, handle_b.version);
        assert_eq!(handle_a.root, handle_b.root);
        assert_eq!(handle_a.root, jai_codetree::CodeNodeId(0));

        let cell_a = std::cell::RefCell::new(store_a);
        let cell_b = std::cell::RefCell::new(store_b);
        let mut constants = jai_semantic_model::ConstantInterner::new();
        let code_a = constants.intern(jai_semantic_model::ConstantValue::Code {
            owner: owner_a,
            handle: handle_a,
        });
        let node_a = constants.intern(jai_semantic_model::ConstantValue::CodeNode {
            owner: owner_a,
            handle: jai_codetree::CodeNodeHandle {
                version: handle_a.version,
                node: handle_a.root,
            },
        });
        let code_b = constants.intern(jai_semantic_model::ConstantValue::Code {
            owner: owner_b,
            handle: handle_b,
        });
        let node_b = constants.intern(jai_semantic_model::ConstantValue::CodeNode {
            owner: owner_b,
            handle: jai_codetree::CodeNodeHandle {
                version: handle_b.version,
                node: handle_b.root,
            },
        });
        let mut type_infos = jai_semantic_model::TypeInfoStore::new();
        type_infos.set_metadata_owner(owner_b);
        let cells = std::collections::BTreeMap::from([(owner_a, &cell_a), (owner_b, &cell_b)]);
        let mutable = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_b,
            code_trees: None,
            code_graphs: None,
            code_cells: Some(&cells),
            source_type_info_graph: None,
        };

        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, code_a, &mutable),
            Some(crate::Value::Code(crate::OwnedCode {
                owner: owner_a,
                handle: handle_a,
            }))
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, node_a, &mutable),
            Some(crate::Value::CodeNode(crate::OwnedCodeNode {
                owner: owner_a,
                handle: jai_codetree::CodeNodeHandle {
                    version: handle_a.version,
                    node: handle_a.root,
                },
            }))
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, code_b, &mutable),
            Some(crate::Value::Code(crate::OwnedCode {
                owner: owner_b,
                handle: handle_b,
            }))
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, node_b, &mutable),
            Some(crate::Value::CodeNode(crate::OwnedCodeNode {
                owner: owner_b,
                handle: jai_codetree::CodeNodeHandle {
                    version: handle_b.version,
                    node: handle_b.root,
                },
            }))
        );

        let frozen_pin = cell_a
            .borrow()
            .published(handle_a.version)
            .expect("the frozen graph retains A's exact published revision");
        let frozen = std::sync::Arc::new(
            jai_codetree::CodeGraphImage::close(frozen_pin, |_, _| None).unwrap(),
        );
        let graphs = std::collections::BTreeMap::from([((owner_a, handle_a.version), frozen)]);

        let wrong_cells = std::collections::BTreeMap::from([(owner_a, &cell_b)]);
        let wrong_cell = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_a,
            code_trees: None,
            code_graphs: Some(&graphs),
            code_cells: Some(&wrong_cells),
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                code_a,
                &wrong_cell
            ),
            None,
            "a valid frozen pin cannot replace a selected wrong mutable issuer"
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                node_a,
                &wrong_cell
            ),
            None
        );

        let store_b = cell_b.borrow();
        let wrong_single = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_a,
            code_trees: Some(&store_b),
            code_graphs: Some(&graphs),
            code_cells: None,
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                code_a,
                &wrong_single
            ),
            None,
            "execution-owner selection authenticates the actual single store"
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                node_a,
                &wrong_single
            ),
            None
        );

        let empty_a = std::cell::RefCell::new(cell_a.borrow().empty_same_owner());
        let missing_revision_cells = std::collections::BTreeMap::from([(owner_a, &empty_a)]);
        let missing_revision = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_a,
            code_trees: None,
            code_graphs: Some(&graphs),
            code_cells: Some(&missing_revision_cells),
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                code_a,
                &missing_revision
            ),
            None,
            "a selected mutable store missing the version cannot fall through to frozen data"
        );

        drop(cell_a);
        let frozen_only = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_b,
            code_trees: Some(&store_b),
            code_graphs: Some(&graphs),
            code_cells: None,
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                code_a,
                &frozen_only
            ),
            Some(crate::Value::Code(crate::OwnedCode {
                owner: owner_a,
                handle: handle_a,
            })),
            "the exact frozen graph remains an independent backing capability"
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                node_a,
                &frozen_only
            ),
            Some(crate::Value::CodeNode(crate::OwnedCodeNode {
                owner: owner_a,
                handle: jai_codetree::CodeNodeHandle {
                    version: handle_a.version,
                    node: handle_a.root,
                },
            }))
        );

        let absent = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_b,
            code_trees: None,
            code_graphs: None,
            code_cells: None,
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, code_a, &absent),
            None
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(&constants, node_a, &absent),
            None
        );
    });
}

#[test]
fn nested_constants_preserve_authenticated_code_backing() {
    jai_base::run_on_compiler_stack(|| {
        let (store_a, handle_a) = literal_store(b"11", 163);
        let owner_a = jai_semantic_model::MetadataOwnerId::from(store_a.owner());
        let cell_a = std::cell::RefCell::new(store_a);
        let mut constants = jai_semantic_model::ConstantInterner::new();
        let code = constants.intern(jai_semantic_model::ConstantValue::Code {
            owner: owner_a,
            handle: handle_a,
        });
        let node = constants.intern(jai_semantic_model::ConstantValue::CodeNode {
            owner: owner_a,
            handle: jai_codetree::CodeNodeHandle {
                version: handle_a.version,
                node: handle_a.root,
            },
        });
        let aggregate = constants.intern(jai_semantic_model::ConstantValue::Aggregate {
            ty: jai_semantic_model::TypeId(0),
            fields: vec![(Some("syntax".into()), code)],
        });
        let storage = constants.intern(jai_semantic_model::ConstantValue::ArrayStorage {
            ty: jai_semantic_model::TypeId(0),
            fields: vec![(Some("0".into()), node)],
            trailing_bytes: Vec::new(),
        });
        let descriptor = constants.intern(jai_semantic_model::ConstantValue::ArrayDescriptor {
            ty: jai_semantic_model::TypeId(0),
            data: storage,
            count: 1.into(),
            capacity: Some(1.into()),
        });

        let store_owner = jai_semantic_model::SemanticStoreOwner::new();
        let witness = store_owner.intern_type(jai_semantic_model::Type::Primitive(
            jai_semantic_model::PrimitiveType::Code,
        ));
        let mut type_infos = jai_semantic_model::TypeInfoStore::new();
        type_infos.set_metadata_owner(owner_a);
        type_infos
            .type_info(
                &mut store_owner.construction(),
                witness,
                &jai_semantic_model::TargetSpec::linux_x86_64(),
            )
            .unwrap();
        let any = constants.intern(jai_semantic_model::ConstantValue::Any {
            witness,
            payload: code,
        });
        let cells = std::collections::BTreeMap::from([(owner_a, &cell_a)]);
        let context = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_a,
            code_trees: None,
            code_graphs: None,
            code_cells: Some(&cells),
            source_type_info_graph: None,
        };

        assert!(matches!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                aggregate,
                &context
            ),
            Some(crate::Value::Aggregate(value))
                if value.fields.get(&crate::AggregateKey::Member("syntax".into()))
                    == Some(&crate::Value::Code(crate::OwnedCode {
                        owner: owner_a,
                        handle: handle_a,
                    }))
        ));
        assert!(matches!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                descriptor,
                &context
            ),
                Some(crate::Value::ArrayDescriptor { data, .. })
                if matches!(
                    &*data,
                    crate::Value::Aggregate(value)
                        if value.fields.get(&crate::AggregateKey::Index(0))
                            == Some(&crate::Value::CodeNode(crate::OwnedCodeNode {
                                owner: owner_a,
                                handle: jai_codetree::CodeNodeHandle {
                                    version: handle_a.version,
                                    node: handle_a.root,
                                },
                            }))
                )
        ));
        assert!(matches!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                any,
                &context
            ),
                Some(crate::Value::Any {
                    witness: actual_witness,
                    type_info,
                    value,
                })
                if actual_witness == witness && type_info.owner_id() == Some(owner_a)
                    && matches!(
                        &*value,
                        crate::Value::Code(crate::OwnedCode {
                            owner,
                            handle,
                        }) if *owner == owner_a && *handle == handle_a
                    )
        ));

        let wrong_cell = std::cell::RefCell::new({
            let (store_b, _) = literal_store(b"22", 164);
            store_b
        });
        let wrong_cells = std::collections::BTreeMap::from([(owner_a, &wrong_cell)]);
        let wrong_context = crate::ConstantExecutionContext {
            type_infos: &type_infos,
            execution_owner: owner_a,
            code_trees: None,
            code_graphs: None,
            code_cells: Some(&wrong_cells),
            source_type_info_graph: None,
        };
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                aggregate,
                &wrong_context
            ),
            None
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                descriptor,
                &wrong_context
            ),
            None
        );
        assert_eq!(
            crate::ConstantProvider::constant_with_execution_context(
                &constants,
                any,
                &wrong_context
            ),
            None
        );
    });
}

#[test]
fn array_literal_members_use_the_compiler_child_roles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"[2]s32.[1, 2]";
        let tree = expression(UnitId(155), FileId(15), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let code = runtime.materialize(version).unwrap();
        let (_, nodes) = runtime.get_nodes(code).unwrap();
        let literal = nodes
            .into_iter()
            .find(|node| runtime.literal_value_type(*node).ok() == Some(7))
            .expect("array literal node");
        let values = runtime.literal_values(literal).unwrap();

        let element_type = values.array_element_type.expect("element type");
        assert_eq!(runtime.kind(element_type).unwrap(), "TYPE_INSTANTIATION");
        assert_eq!(runtime.stringify(element_type).unwrap(), "s32");
        assert_eq!(
            values
                .array_members
                .iter()
                .map(|member| runtime.stringify(*member).unwrap())
                .collect::<Vec<_>>(),
            ["1", "2"]
        );
        assert_eq!(values.array_alignment, None);
    });
}

#[test]
fn declaration_and_header_notes_decode_text_without_changing_source_spelling() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"#code {
    value :: 7; @plain:tag @"decl\nlabel" @field(5)
    sample :: () {} @procedure @"header label" @arg(9)
}"#;
        let tree = quoted_tree(UnitId(104), FileId(104), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let code = runtime.materialize(version).unwrap();
        let (_, nodes) = runtime.get_nodes(code).unwrap();
        let declaration = nodes
            .iter()
            .copied()
            .find(|value| {
                runtime.snapshot(*value).unwrap().kind == jai_codetree::CodeNodeKind::Declaration
            })
            .unwrap();
        let header = nodes
            .iter()
            .copied()
            .find(|value| {
                runtime.snapshot(*value).unwrap().kind
                    == jai_codetree::CodeNodeKind::ProcedureHeader
            })
            .unwrap();
        assert_eq!(runtime.declaration_notes(declaration).unwrap(), [
            b"plain:tag".to_vec(),
            b"decl\nlabel".to_vec(),
            b"field(5)".to_vec()
        ]);
        assert_eq!(runtime.procedure_header_notes(header).unwrap(), [
            b"procedure".to_vec(),
            b"header label".to_vec(),
            b"arg(9)".to_vec()
        ]);
        let printed = runtime.stringify(code).unwrap();
        assert!(printed.contains(r#"@"decl\nlabel""#), "{printed}");
        assert!(printed.contains(r#"@"header label""#), "{printed}");
        assert!(printed.contains("@field(5)"), "{printed}");
    });
}

#[test]
fn declaration_note_reports_its_decode_failure() {
    jai_base::run_on_compiler_stack(|| {
        let mut tree = quoted_tree(UnitId(104), FileId(104), b"#code { value :: 7; @plain }");
        let note = tree
            .nodes
            .iter_mut()
            .find(|node| node.kind == jai_codetree::CodeNodeKind::Note)
            .unwrap();
        let note_id = note.id;
        note.text = Some(r#"@"\q""#.into());
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let code = runtime.materialize(version).unwrap();
        let (_, nodes) = runtime.get_nodes(code).unwrap();
        let declaration = nodes
            .into_iter()
            .find(|value| {
                runtime.snapshot(*value).unwrap().kind == jai_codetree::CodeNodeKind::Declaration
            })
            .unwrap();
        assert!(matches!(
            runtime.declaration_notes(declaration),
            Err(CodeTreeRuntimeError::InvalidNote {
                node,
                cause: jai_parse::StringLiteralError {
                    kind: jai_parse::StringLiteralErrorKind::UnsupportedEscape { escape: b'q' },
                    ..
                },
            }) if node == note_id
        ));
    });
}

#[test]
fn materializes_and_traverses_generation_checked_code_handles() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"make(1 + 2)";
        let tree = expression(UnitId(41), FileId(41), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let code = {
            let runtime = CodeTreeRuntime::new(&store);
            let code = runtime.materialize(version).unwrap();
            let children = runtime.children(code).unwrap();
            let snapshot = runtime.snapshot(code).unwrap();
            assert_eq!(snapshot.kind, jai_codetree::CodeNodeKind::ProcedureCall);
            assert_eq!(snapshot.child_edges.len(), children.len());
            assert_eq!(runtime.preorder(code).unwrap().len(), tree.nodes.len());
            let (root, nodes) = runtime.get_nodes(code).unwrap();
            assert_eq!(nodes.last(), Some(&root));
            assert_eq!(runtime.stringify(code).unwrap(), "make(1 + 2)");
            assert_eq!(runtime.get_code(root).unwrap(), code);
            assert!(matches!(
                runtime.cast_node(root, jai_codetree::CodeNodeKind::ProcedureCall),
                Ok(CodeValue::Node(_))
            ));
            assert!(matches!(
                runtime.cast_node(root, jai_codetree::CodeNodeKind::Literal),
                Err(CodeTreeRuntimeError::WrongNodeKind { .. })
            ));
            assert!(matches!(
                runtime.get_code(nodes[1]),
                Err(CodeTreeRuntimeError::InvalidNode(_))
            ));
            assert!(matches!(
                CodeValue::try_from(&Value::Bool(true)),
                Err(CodeTreeRuntimeError::InvalidValue)
            ));
            assert_eq!(children.len(), 2);
            assert!(
                matches!(runtime.node(children[0]), Ok(node) if matches!(node.kind, jai_codetree::CodeNodeKind::Ident))
            );
            code
        };
        let replacement = tree.nodes[tree.root.0 as usize].clone();
        let next = store.edit(version, tree.root, replacement).unwrap();
        let stale = CodeTreeRuntime::new(&store);
        assert!(matches!(
            stale.node(code),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            stale.stringify(code),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(stale.materialize(next).is_ok());
        assert_eq!(
            store
                .node(jai_codetree::CodeNodeHandle {
                    version,
                    node: tree.root,
                })
                .unwrap(),
            tree.node(tree.root).unwrap(),
            "retiring a version does not invalidate its immutable publication pin"
        );
    });
}

#[test]
fn exposes_array_type_operands_on_code_type_instantiations() {
    jai_base::run_on_compiler_stack(|| {
        for (source, has_dimension) in [
            (b"[0]int".as_slice(), true),
            (b"[]int", false),
            (b"[..]int", false),
        ] {
            let tree = expression(UnitId(43), FileId(43), source);
            assert_eq!(
                tree.nodes[tree.root.0 as usize].kind,
                jai_codetree::CodeNodeKind::TypeInstantiation,
                "source: {:?}",
                String::from_utf8_lossy(source)
            );
            let mut store = CodeTreeStore::new();
            let version = store.publish(tree).unwrap().version();
            let runtime = CodeTreeRuntime::new(&store);
            let code = runtime.materialize(version).unwrap();
            let element = runtime
                .child_by_role(
                    runtime.get_nodes(code).unwrap().0,
                    CodeChildRole::TypeArrayElementType,
                )
                .unwrap();
            assert!(
                matches!(element, Some(CodeValue::Node(_))),
                "array element operand: {element:?}"
            );
            let dimension = runtime
                .child_by_role(
                    runtime.get_nodes(code).unwrap().0,
                    CodeChildRole::TypeArrayDimension,
                )
                .unwrap();
            assert_eq!(
                matches!(dimension, Some(CodeValue::Node(_))),
                has_dimension,
                "array dimension operand: {dimension:?}"
            );
        }
    });
}

#[test]
fn published_source_procedure_body_references_its_own_header() {
    jai_base::run_on_compiler_stack(|| {
        let tree = crate::code_fixtures::source_file(
            UnitId(5049),
            FileId(5049),
            b"sample :: () { if true { while false { for 0..1 { value := it; } } } }",
            b"sample.jai",
        );
        let header_id = tree
            .nodes
            .iter()
            .find(|node| {
                node.kind == jai_codetree::CodeNodeKind::ProcedureHeader
                    && node.text.as_deref() == Some("sample")
            })
            .expect("source procedure header")
            .id;
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let header = CodeValue::Node(OwnedCodeNode {
            owner: store.owner().into(),
            handle: jai_codetree::CodeNodeHandle {
                version,
                node: header_id,
            },
        });
        let body = runtime
            .procedure_header_body(header)
            .unwrap()
            .expect("body");
        let back = runtime
            .node_reference_field(
                body,
                jai_codetree::CodeNodeReferenceField::ProcedureBodyHeader,
            )
            .unwrap()
            .expect("body header");
        assert_eq!(back, header);
        let block = runtime
            .child_by_role(body, CodeChildRole::ProcedureBodyBlock)
            .unwrap()
            .expect("body block");
        assert_eq!(
            runtime.node(block).unwrap().kind,
            jai_codetree::CodeNodeKind::Block
        );
        assert_ne!(body, header);
    });
}

#[test]
fn header_formal_answers_pointer_to_only_for_a_pointer() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f :: (a: s32, b: [4]int, c: *int) { }";
        let tree = procedure_header(UnitId(49), FileId(49), source, &[]);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let header = runtime
            .get_nodes(runtime.materialize(version).unwrap())
            .unwrap()
            .0;
        let pointee = |index| {
            let formal = runtime
                .child_by_role(header, CodeChildRole::ProcedureParameter(index as u32))
                .unwrap()
                .unwrap();
            let formal_type = runtime.declaration_type_inst(formal).unwrap().unwrap();
            runtime
                .child_by_role(formal_type, CodeChildRole::TypePointerTo)
                .unwrap()
                .map(|value| runtime.node(value).unwrap().text.clone())
        };
        assert_eq!(pointee(0), None);
        assert_eq!(pointee(1), None);
        assert_eq!(pointee(2), Some(Some("int".into())));
    });
}

#[test]
fn header_formal_array_type_answers_its_dimension_and_element() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f :: (a: [4]int) { }";
        let tree = procedure_header(UnitId(48), FileId(48), source, &[]);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let header = runtime
            .get_nodes(runtime.materialize(version).unwrap())
            .unwrap()
            .0;
        let formal = runtime
            .child_by_role(header, CodeChildRole::ProcedureParameter(0))
            .unwrap()
            .unwrap();
        let formal_type = runtime.declaration_type_inst(formal).unwrap().unwrap();
        let text = |value: Option<CodeValue>| runtime.node(value.unwrap()).unwrap().text.clone();
        assert_eq!(
            text(
                runtime
                    .child_by_role(formal_type, CodeChildRole::TypeArrayDimension)
                    .unwrap()
            ),
            Some("4".into())
        );
        assert_eq!(
            text(
                runtime
                    .child_by_role(formal_type, CodeChildRole::TypeArrayElementType)
                    .unwrap()
            ),
            Some("int".into())
        );
    });
}

#[test]
fn edits_materialized_code_through_an_atomic_schema_editor() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + 2 + \"before\")";
        let mut tree = expression(UnitId(42), FileId(42), source);
        let node_ids = tree.nodes.iter().map(|node| node.id).collect::<Vec<_>>();
        for node in &mut tree.nodes {
            node.type_info_id = Some(jai_semantic_model::TypeInfoId::Interned(100 + node.id.0));
        }
        for node in node_ids {
            tree.semantic_expression_ids.insert(node, 200 + node.0);
        }
        tree.root_type = Some(jai_codetree::TypeFingerprint(300));
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let (negative, minimum, string) = {
            let runtime = CodeTreeRuntime::new(&store);
            let nodes = runtime.preorder(code).unwrap();
            let negative = nodes
                .iter()
                .find(|value| runtime.snapshot(**value).unwrap().text.as_deref() == Some("1"))
                .cloned()
                .unwrap();
            let minimum = nodes
                .iter()
                .find(|value| runtime.snapshot(**value).unwrap().text.as_deref() == Some("2"))
                .cloned()
                .unwrap();
            let string = nodes
                .iter()
                .find(|value| {
                    runtime.snapshot(**value).unwrap().text.as_deref() == Some("\"before\"")
                })
                .cloned()
                .unwrap();
            (negative, minimum, string)
        };
        let negative_id = CodeTreeRuntime::new(&store)
            .snapshot(negative)
            .unwrap()
            .handle
            .node;
        let minimum_id = CodeTreeRuntime::new(&store)
            .snapshot(minimum)
            .unwrap()
            .handle
            .node;
        let string_id = CodeTreeRuntime::new(&store)
            .snapshot(string)
            .unwrap()
            .handle
            .node;
        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor.set_literal_s64(negative, -7).unwrap();
            editor.set_literal_s64(minimum, i64::MIN).unwrap();
            editor.set_literal_string(string, "after".into()).unwrap();
            assert!(matches!(
                editor.set_literal_s64(string, 8),
                Err(CodeTreeRuntimeError::InvalidLiteral(_))
            ));
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        assert_eq!(
            runtime.stringify(edited).unwrap(),
            "f(-7 + -9223372036854775808 + \"after\")"
        );
        let (_, edited_nodes) = runtime.get_nodes(edited).unwrap();
        let edited_negative = edited_nodes
            .iter()
            .copied()
            .find(|value| runtime.snapshot(*value).unwrap().text.as_deref() == Some("-7"))
            .unwrap();
        let negative_values = runtime.literal_values(edited_negative).map(|values| {
            (
                values.float64.to_bits(),
                values.u64,
                values.s64,
                values.flags,
            )
        });
        assert_eq!(
            negative_values,
            Ok((
                0xC01C_0000_0000_0000,
                0,
                -7,
                CodeLiteralValueFlags::MINUS_SIGN
            ))
        );
        let edited_minimum = edited_nodes
            .iter()
            .copied()
            .find(|value| {
                runtime.snapshot(*value).unwrap().text.as_deref() == Some("-9223372036854775808")
            })
            .unwrap();
        let minimum_values = runtime.literal_values(edited_minimum).map(|values| {
            (
                values.float64.to_bits(),
                values.u64,
                values.s64,
                values.flags,
            )
        });
        assert_eq!(
            minimum_values,
            Ok((
                0xC3E0_0000_0000_0000,
                0,
                i64::MIN,
                CodeLiteralValueFlags::MINUS_SIGN
            ))
        );
        for id in [
            negative_id,
            minimum_id,
            string_id,
            runtime.snapshot(edited).unwrap().handle.node,
        ] {
            let node = edited_nodes
                .iter()
                .find(|value| runtime.snapshot(**value).unwrap().handle.node == id)
                .unwrap();
            assert!(runtime.snapshot(*node).unwrap().type_info_id.is_none());
        }
        assert!(matches!(
            runtime.stringify(code),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
    });
}

#[test]
fn public_editor_invalidates_nested_metadata_and_preserves_untouched_nodes() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + x)";
        let mut tree = expression(UnitId(45), FileId(45), source);
        let node_ids = tree.nodes.iter().map(|node| node.id).collect::<Vec<_>>();
        for node in &mut tree.nodes {
            node.type_info_id = Some(jai_semantic_model::TypeInfoId::Interned(100 + node.id.0));
        }
        for node in node_ids {
            tree.semantic_expression_ids.insert(node, 200 + node.0);
        }
        tree.root_type = Some(jai_codetree::TypeFingerprint(300));
        let child = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("1"))
            .unwrap()
            .id;
        let sibling = tree
            .nodes
            .iter()
            .find(|node| node.text.as_deref() == Some("x"))
            .unwrap()
            .id;
        let parent = tree
            .nodes
            .iter()
            .find(|node| node.child_edges.iter().any(|edge| edge.node == child))
            .unwrap()
            .id;
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let runtime = CodeTreeRuntime::new(&store);
        let nodes = runtime.preorder(code).unwrap();
        let number = *nodes
            .iter()
            .find(|value| runtime.snapshot(**value).unwrap().handle.node == child)
            .unwrap();
        let sibling_value = *nodes
            .iter()
            .find(|value| runtime.snapshot(**value).unwrap().handle.node == sibling)
            .unwrap();
        let parent_value = *nodes
            .iter()
            .find(|value| runtime.snapshot(**value).unwrap().handle.node == parent)
            .unwrap();
        let ident_value = *nodes
            .iter()
            .find(|value| {
                runtime.snapshot(**value).unwrap().kind == jai_codetree::CodeNodeKind::Ident
            })
            .unwrap();
        let root_value = nodes[0];
        let edited_flags = CodeNodeFlags::from_bits_retain(0x8000_0010);
        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor.set_text(number, Some("2".into())).unwrap();
            editor
                .set_child_edges(parent_value, &[
                    (CodeChildRole::BinaryLeft, sibling_value, Default::default()),
                    (CodeChildRole::BinaryRight, number, Default::default()),
                ])
                .unwrap();
            editor.set_identifier_name(ident_value, "g".into()).unwrap();
            editor.set_flags(root_value, edited_flags).unwrap();
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        let (edited_root, edited_nodes) = runtime.get_nodes(edited).unwrap();
        for id in [child, parent, tree.root] {
            let value = edited_nodes
                .iter()
                .find(|value| runtime.snapshot(**value).unwrap().handle.node == id)
                .unwrap();
            let snapshot = runtime.snapshot(*value).unwrap();
            assert!(snapshot.type_info_id.is_none());
        }
        let untouched = runtime
            .snapshot(
                *edited_nodes
                    .iter()
                    .find(|value| runtime.snapshot(**value).unwrap().handle.node == sibling)
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(
            untouched.type_info_id,
            Some(jai_semantic_model::TypeInfoId::Interned(100 + sibling.0))
        );
        let edited_ident = edited_nodes
            .iter()
            .find(|value| {
                runtime.snapshot(**value).unwrap().kind == jai_codetree::CodeNodeKind::Ident
            })
            .unwrap();
        assert_eq!(runtime.identifier_name(*edited_ident).unwrap(), "g");
        assert!(
            runtime
                .snapshot(*edited_ident)
                .unwrap()
                .type_info_id
                .is_none()
        );
        assert_eq!(runtime.node_flags(edited_root).unwrap(), edited_flags);
        assert_eq!(runtime.stringify(edited).unwrap(), "g(x + 2)");
        assert_eq!(
            runtime
                .children(
                    *edited_nodes
                        .iter()
                        .find(|value| runtime.snapshot(**value).unwrap().handle.node == parent)
                        .unwrap()
                )
                .unwrap()
                .iter()
                .map(|value| runtime.snapshot(*value).unwrap().handle.node)
                .collect::<Vec<_>>(),
            vec![sibling, child]
        );
        let CodeValue::Code(edited_handle) = edited else {
            unreachable!()
        };
        let edited_tree = store.published(edited_handle.handle.version).unwrap();
        assert!(edited_tree.root_type.is_none());
        assert!(edited_tree.semantic_expression_id(child).is_none());
        assert!(edited_tree.semantic_expression_id(parent).is_none());
        assert!(matches!(
            runtime.node(number),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
    });
}

#[test]
fn public_editor_invalidates_typechecked_declaration_metadata_and_drop_rolls_back() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"sample :: (value: s32) -> s32 { return value; }";
        let mut tree = jai_codetree::procedure_header_graph(
            UnitId(46),
            FileId(46),
            source,
            Some(b"/project/typechecked.jai"),
        );
        let header = append_procedure_header(UnitId(46), FileId(46), source, &[], &mut tree);
        tree.nodes[tree.root.0 as usize]
            .child_edges
            .push(CodeNodeChild {
                modifier: Default::default(),
                role: CodeChildRole::BlockMember(0),
                node: header,
            });
        let node_ids = tree.nodes.iter().map(|node| node.id).collect::<Vec<_>>();
        for node in &mut tree.nodes {
            node.type_info_id = Some(jai_semantic_model::TypeInfoId::Interned(100 + node.id.0));
        }
        for node in node_ids {
            tree.semantic_expression_ids.insert(node, 200 + node.0);
        }
        tree.root_type = Some(jai_codetree::TypeFingerprint(300));
        tree.validate().unwrap();
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree.clone()).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let runtime = CodeTreeRuntime::new(&store);
        let (_, nodes) = runtime.get_nodes(code).unwrap();
        let declaration = *nodes
            .iter()
            .find(|value| {
                runtime.snapshot(**value).unwrap().kind == jai_codetree::CodeNodeKind::Declaration
            })
            .unwrap();
        let declaration_id = runtime.snapshot(declaration).unwrap().handle.node;
        let header_value = *nodes
            .iter()
            .find(|value| {
                runtime.snapshot(**value).unwrap().kind
                    == jai_codetree::CodeNodeKind::ProcedureHeader
            })
            .unwrap();
        let header_id = runtime.snapshot(header_value).unwrap().handle.node;
        assert_eq!(runtime.node_name(declaration).unwrap(), "value");
        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_text(declaration, Some("renamed".into()))
                .unwrap();
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        let (_, edited_nodes) = runtime.get_nodes(edited).unwrap();
        let edited_declaration = edited_nodes
            .iter()
            .find(|value| runtime.snapshot(**value).unwrap().handle.node == declaration_id)
            .unwrap();
        assert_eq!(runtime.node_name(*edited_declaration).unwrap(), "renamed");
        for id in [tree.root, header_id, declaration_id] {
            let value = edited_nodes
                .iter()
                .find(|value| runtime.snapshot(**value).unwrap().handle.node == id)
                .unwrap();
            assert!(runtime.snapshot(*value).unwrap().type_info_id.is_none());
        }
        let type_inst = edited_nodes
            .iter()
            .find(|value| {
                runtime.snapshot(**value).unwrap().kind
                    == jai_codetree::CodeNodeKind::TypeInstantiation
            })
            .unwrap();
        assert_eq!(
            runtime.snapshot(*type_inst).unwrap().type_info_id,
            Some(jai_semantic_model::TypeInfoId::Interned(
                100 + runtime.snapshot(*type_inst).unwrap().handle.node.0
            ))
        );
        assert!(matches!(
            runtime.node(declaration),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));

        let CodeValue::Code(edited_handle) = edited else {
            unreachable!()
        };
        let before_drop = store
            .published(edited_handle.handle.version)
            .unwrap()
            .clone();
        let edited_code = Value::Code(edited_handle);
        let edited_declaration = CodeTreeRuntime::new(&store)
            .get_nodes(CodeValue::try_from(&edited_code).unwrap())
            .unwrap()
            .1
            .into_iter()
            .find(|value| {
                CodeTreeRuntime::new(&store)
                    .snapshot(*value)
                    .unwrap()
                    .handle
                    .node
                    == declaration_id
            })
            .unwrap();
        {
            let mut editor =
                CodeTreeEditor::begin(&mut store, CodeValue::try_from(&edited_code).unwrap())
                    .unwrap();
            editor
                .set_text(edited_declaration, Some("discarded".into()))
                .unwrap();
        }
        assert!(
            store
                .published(edited_handle.handle.version)
                .is_some_and(|pin| pin.same_revision(&before_drop))
        );
    });
}

#[test]
fn shared_typechecked_header_handles_mutate_and_reject_stale_generations() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"sample :: (value: s32) -> s32 { return value; }";
        let mut tree = jai_codetree::procedure_header_graph(
            UnitId(44),
            FileId(44),
            source,
            Some(b"/project/mutated.jai"),
        );
        let header = append_procedure_header(UnitId(44), FileId(44), source, &[], &mut tree);
        tree.nodes[tree.root.0 as usize]
            .child_edges
            .push(CodeNodeChild {
                modifier: Default::default(),
                role: CodeChildRole::BlockMember(0),
                node: header,
            });
        tree.validate().unwrap();
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let runtime = CodeTreeRuntime::new(&store);
        let header_value = runtime
            .block_members(runtime.get_nodes(code).unwrap().0)
            .unwrap()[0];
        let header_node = CodeTreeRuntime::new(&store)
            .snapshot(header_value)
            .unwrap()
            .handle
            .node;
        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_flags(header_value, CodeNodeFlags::ALLOWED_BY_CONTEXT)
                .unwrap();
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        let (_, edited_nodes) = runtime.get_nodes(edited).unwrap();
        let edited_header = edited_nodes
            .iter()
            .find(|node| runtime.snapshot(**node).unwrap().handle.node == header_node)
            .unwrap();
        assert_eq!(
            runtime
                .source_filename(*edited_header, Some("/parent/metaprogram.jai"))
                .unwrap(),
            b"/project/mutated.jai"
        );
        assert_eq!(
            runtime.node_flags(*edited_header).unwrap(),
            CodeNodeFlags::ALLOWED_BY_CONTEXT
        );
        assert!(matches!(
            runtime.node(header_value),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
    });
}

#[test]
fn journal_projections_use_one_mutated_snapshot_until_commit_or_rollback() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(1 + \"before\")";
        let mut tree = expression(UnitId(45), FileId(45), source);
        tree.nodes[tree.root.0 as usize].type_info_id =
            Some(jai_semantic_model::TypeInfoId::Interned(7));
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let (root, nodes) = {
            let runtime = CodeTreeRuntime::new(&store);
            let (root, nodes) = runtime.get_nodes(code).unwrap();
            (root, nodes)
        };
        let (ident, number, string, binary) = {
            let runtime = CodeTreeRuntime::new(&store);
            let ident = nodes
                .iter()
                .find(|node| runtime.kind(**node).unwrap() == "IDENT")
                .cloned()
                .unwrap();
            let number = nodes
                .iter()
                .find(|node| runtime.literal_s64(**node).is_ok_and(|value| value == 1))
                .cloned()
                .unwrap();
            let string = nodes
                .iter()
                .find(|node| {
                    runtime
                        .literal_string(**node)
                        .is_ok_and(|value| value == b"before")
                })
                .cloned()
                .unwrap();
            let binary = nodes
                .iter()
                .find(|node| runtime.kind(**node).unwrap() == "BINARY_OPERATOR")
                .cloned()
                .unwrap();
            (ident, number, string, binary)
        };

        {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_flags(
                    root,
                    CodeNodeFlags::IS_PARENTHESIZED | CodeNodeFlags::ALLOWED_BY_CONTEXT,
                )
                .unwrap();
            editor.set_identifier_name(ident, "renamed".into()).unwrap();
            editor.set_literal_s64(number, 50).unwrap();
            editor.set_literal_string(string, "after".into()).unwrap();
            let runtime = CodeTreeRuntime::new(&*editor.store)
                .with_journal(&editor.journal)
                .unwrap();

            let flags = CodeNodeFlags::IS_PARENTHESIZED | CodeNodeFlags::ALLOWED_BY_CONTEXT;
            assert_eq!(runtime.node(root).unwrap().flags, flags);
            assert_eq!(runtime.snapshot(root).unwrap().flags, flags);
            assert_eq!(runtime.snapshot(root).unwrap().child_edges.len(), 2);
            assert_eq!(runtime.kind(root).unwrap(), "PROCEDURE_CALL");
            assert_eq!(
                runtime.kind_value(root).unwrap(),
                u64::from(jai_codetree::JaiCodeNodeKindTag::ProcedureCall.value())
            );
            assert!(matches!(
                runtime.cast_node(root, jai_codetree::CodeNodeKind::ProcedureCall),
                Ok(CodeValue::Node(_))
            ));
            assert!(matches!(
                runtime.cast_node(number, jai_codetree::CodeNodeKind::Literal),
                Ok(CodeValue::Node(_))
            ));
            assert_eq!(runtime.children(root).unwrap().len(), 2);
            assert_eq!(runtime.stringify(root).unwrap(), "renamed(50 + \"after\")");
            assert_eq!(runtime.source_span(root).unwrap().unwrap().0, FileId(45));
            assert_eq!(
                runtime.source_filename(root, Some("ambient.jai")).unwrap(),
                b"ambient.jai"
            );
            assert_eq!(runtime.get_code(root).unwrap(), code);
            assert!(matches!(
                runtime.get_code(ident),
                Err(CodeTreeRuntimeError::InvalidNode(_))
            ));
            assert_eq!(runtime.type_value(root).unwrap(), None);
            assert_eq!(runtime.literal_s64(number).unwrap(), 50);
            assert_eq!(runtime.literal_string(string).unwrap(), b"after");
            assert_eq!(runtime.literal_value_type(number).unwrap(), 0);
            assert_eq!(runtime.literal_value_type(string).unwrap(), 1);
            assert_eq!(runtime.identifier_name(ident).unwrap(), "renamed");
            assert_eq!(runtime.procedure_expression(root).unwrap(), Some(ident));
            assert_eq!(runtime.procedure_arguments(root).unwrap(), vec![(
                match &binary {
                    CodeValue::Node(node) => node.handle,
                    _ => unreachable!(),
                },
                None
            )]);
            assert_eq!(runtime.children(binary).unwrap().len(), 2);
            assert_eq!(runtime.preorder(code).unwrap().len(), nodes.len());
            let (returned_root, returned_nodes) = runtime.get_nodes(code).unwrap();
            assert_eq!(returned_nodes.last(), Some(&returned_root));
            assert_eq!(runtime.literal_values(number).unwrap().s64, 50);
        }

        {
            let runtime = CodeTreeRuntime::new(&store);
            assert_eq!(runtime.node(root).unwrap().flags, CodeNodeFlags::default());
            assert_eq!(runtime.identifier_name(ident).unwrap(), "f");
            assert_eq!(runtime.literal_s64(number).unwrap(), 1);
            assert_eq!(runtime.literal_string(string).unwrap(), b"before");
            assert_ne!(runtime.type_value(root).unwrap(), None);
        }

        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_flags(root, CodeNodeFlags::ALLOWED_BY_CONTEXT)
                .unwrap();
            editor
                .set_identifier_name(ident, "committed_name".into())
                .unwrap();
            editor.set_literal_s64(number, 77).unwrap();
            editor
                .set_literal_string(string, "committed".into())
                .unwrap();
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        let CodeValue::Code(edited_handle) = &edited else {
            unreachable!()
        };
        let edited_root = Value::CodeNode(crate::OwnedCodeNode {
            owner: edited_handle.owner,
            handle: jai_codetree::CodeNodeHandle {
                version: edited_handle.handle.version,
                node: edited_handle.handle.root,
            },
        });
        assert_eq!(
            runtime
                .node(CodeValue::try_from(&edited_root).unwrap())
                .unwrap()
                .flags,
            CodeNodeFlags::ALLOWED_BY_CONTEXT
        );
        assert_eq!(
            runtime.stringify(edited).unwrap(),
            "committed_name(77 + \"committed\")"
        );
        let edited_nodes = runtime.preorder(edited).unwrap();
        let edited_ident = edited_nodes
            .iter()
            .find(|node| runtime.kind(**node).unwrap() == "IDENT")
            .unwrap();
        let edited_number = edited_nodes
            .iter()
            .find(|node| runtime.literal_s64(**node).is_ok_and(|value| value == 77))
            .unwrap();
        let edited_string = edited_nodes
            .iter()
            .find(|node| {
                runtime
                    .literal_string(**node)
                    .is_ok_and(|value| value == b"committed")
            })
            .unwrap();
        assert_eq!(
            runtime.identifier_name(*edited_ident).unwrap(),
            "committed_name"
        );
        assert_eq!(runtime.literal_s64(*edited_number).unwrap(), 77);
        assert_eq!(
            runtime.literal_string(*edited_string).unwrap(),
            b"committed"
        );
        assert!(matches!(
            runtime.node(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.snapshot(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.kind(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.kind_value(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.cast_node(root, jai_codetree::CodeNodeKind::ProcedureCall),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.children(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.stringify(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.source_span(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.source_filename(root, None),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.get_code(root),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.preorder(code),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.identifier_name(ident),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.literal_s64(number),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.literal_string(string),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
    });
}

#[test]
fn code_literal_values_use_number_kind_for_float_flags_and_numeric_projection() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"f(50, 1.5, 0x1._8p+1, 0h3c00, 0h3e00, 0h3f800000, 1.0, 0x1.0p0, 0x1.0p-149, 0xdead, 0b10101, 0o77, 0x8000000000000000, 0xffffffffffffffff, 0x10000000000000000, 18446744073709551616, -0.0)";
        let tree = expression(UnitId(46), FileId(46), source);
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let runtime = CodeTreeRuntime::new(&store);
        let code = runtime.materialize(version).unwrap();
        let (_, nodes) = runtime.get_nodes(code).unwrap();
        let values = nodes
            .iter()
            .filter(|node| runtime.literal_value_type(**node).ok() == Some(0))
            .map(|node| {
                let spelling = runtime.snapshot(*node).unwrap().text.unwrap();
                runtime.literal_values(*node).map(|value| {
                    (
                        spelling,
                        value.float64.to_bits(),
                        value.u64,
                        value.s64,
                        value.flags,
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>();

        let empty = CodeLiteralValueFlags::empty();
        let float = CodeLiteralValueFlags::FLOAT;
        assert_eq!(
            values,
            Ok(vec![
                ("50".into(), 0x4049_0000_0000_0000, 50, 50, empty),
                ("1.5".into(), 0x3FF8_0000_0000_0000, 0, 0, float),
                ("0x1._8p+1".into(), 0x4008_0000_0000_0000, 0, 0, float),
                ("0h3c00".into(), 0x377E_0000_0000_0000, 0, 0, float),
                ("0h3e00".into(), 0x377F_0000_0000_0000, 0, 0, float),
                ("0h3f800000".into(), 0x3FF0_0000_0000_0000, 0, 0, float),
                ("1.0".into(), 0x3FF0_0000_0000_0000, 0, 0, float),
                ("0x1.0p0".into(), 0x3FF0_0000_0000_0000, 0, 0, float),
                ("0x1.0p-149".into(), 0x36A0_0000_0000_0000, 0, 0, float),
                (
                    "0xdead".into(),
                    0x40EB_D5A0_0000_0000,
                    0xDEAD,
                    0xDEAD,
                    empty
                ),
                ("0b10101".into(), 0x4035_0000_0000_0000, 21, 21, empty),
                ("0o77".into(), 0x404F_8000_0000_0000, 63, 63, empty),
                (
                    "0x8000000000000000".into(),
                    0x43E0_0000_0000_0000,
                    0x8000_0000_0000_0000,
                    0,
                    empty,
                ),
                (
                    "0xffffffffffffffff".into(),
                    0x43F0_0000_0000_0000,
                    u64::MAX,
                    0,
                    empty,
                ),
                (
                    "0x10000000000000000".into(),
                    0x43F0_0000_0000_0000,
                    0,
                    0,
                    empty,
                ),
                (
                    "18446744073709551616".into(),
                    0x43F0_0000_0000_0000,
                    0,
                    0,
                    empty,
                ),
                ("0.0".into(), 0, 0, 0, float),
            ])
        );
    });
}

#[test]
fn invalid_integer_code_literal_payloads_report_their_decode_failure() {
    jai_base::run_on_compiler_stack(|| {
        for (spelling, kind, s64) in [
            ("0b102", jai_parse::NumberKind::BinaryInteger, None),
            ("-0b10", jai_parse::NumberKind::BinaryInteger, None),
            ("-", jai_parse::NumberKind::DecimalInteger, None),
            ("-8", jai_parse::NumberKind::DecimalInteger, Some(-7)),
        ] {
            let source = b"0b10";
            let mut tree = expression(UnitId(46), FileId(46), source);
            let literal = tree
                .nodes
                .iter()
                .find(|node| {
                    node.kind == jai_codetree::CodeNodeKind::Literal
                        && node.text.as_deref() == Some("0b10")
                })
                .unwrap()
                .id;
            let literal_node = &mut tree.nodes[literal.0 as usize];
            literal_node.text = Some(spelling.into());
            literal_node.literal = Some(jai_codetree::CodeLiteralValue::Number {
                text: spelling.into(),
                kind,
                s64,
            });

            let mut store = CodeTreeStore::new();
            let version = store.publish(tree).unwrap().version();
            let runtime = CodeTreeRuntime::new(&store);
            let code = runtime.materialize(version).unwrap();
            let invalid = runtime
                .get_nodes(code)
                .unwrap()
                .1
                .into_iter()
                .find(|node| runtime.snapshot(*node).unwrap().text.as_deref() == Some(spelling))
                .unwrap();
            let result = runtime.literal_values(invalid);

            assert!(
                matches!(
                    result,
                    Err(CodeTreeRuntimeError::InvalidLiteral(node)) if node == literal
                ),
                "{spelling:?}: {result:?}"
            );
        }
    });
}

#[test]
fn journal_rejects_a_valid_foreign_version_instead_of_falling_back() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"value";
        let tree = expression(UnitId(46), FileId(46), source);
        let mut store = CodeTreeStore::new();
        let base = store.publish(tree.clone()).unwrap().version();
        let journal = store.begin_journal(base).unwrap();
        let foreign = store.publish(tree).unwrap().version();
        let foreign_node = Value::CodeNode(crate::OwnedCodeNode {
            owner: store.owner().into(),
            handle: jai_codetree::CodeNodeHandle {
                version: foreign,
                node: jai_codetree::CodeNodeId(0),
            },
        });
        let foreign_code = Value::Code(crate::OwnedCode {
            owner: store.owner().into(),
            handle: jai_codetree::CodeHandle {
                version: foreign,
                root: jai_codetree::CodeNodeId(0),
            },
        });
        let runtime = CodeTreeRuntime::new(&store).with_journal(&journal).unwrap();
        assert!(
            matches!(runtime.materialize(foreign), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.node(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.snapshot(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.kind(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.kind_value(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.cast_node(CodeValue::try_from(&foreign_node).unwrap(), jai_codetree::CodeNodeKind::Ident), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.children(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.stringify(CodeValue::try_from(&foreign_node).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.source_filename(CodeValue::try_from(&foreign_node).unwrap(), None), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.preorder(CodeValue::try_from(&foreign_code).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
        assert!(
            matches!(runtime.get_nodes(CodeValue::try_from(&foreign_code).unwrap()), Err(CodeTreeRuntimeError::ForeignHandle { expected, actual }) if expected == base && actual == foreign)
        );
    });
}

#[test]
fn journals_route_by_issuer_without_shadowing_foreign_providers() {
    jai_base::run_on_compiler_stack(|| {
        let (store_a, code_a) = literal_store(b"11", 165);
        let (store_b, code_b) = literal_store(b"22", 166);
        let owner_a = jai_semantic_model::MetadataOwnerId::from(store_a.owner());
        let owner_b = jai_semantic_model::MetadataOwnerId::from(store_b.owner());
        assert_eq!(code_a.version, code_b.version);

        let cell_a = std::rc::Rc::new(std::cell::RefCell::new(store_a));
        let cell_b = std::rc::Rc::new(std::cell::RefCell::new(store_b));
        let mut journal_a = cell_a.borrow().begin_journal(code_a.version).unwrap();
        let node_a = jai_codetree::CodeNodeHandle {
            version: code_a.version,
            node: code_a.root,
        };
        journal_a.set_literal_s64(node_a, 15).unwrap();

        let store_a = cell_a.borrow();
        let store_b = cell_b.borrow();
        let owners = std::collections::BTreeMap::from([(owner_a, &*store_a), (owner_b, &*store_b)]);
        let runtime = CodeTreeRuntime::new(&store_a)
            .with_journal(&journal_a)
            .unwrap()
            .with_owners(&owners);
        let value_a = CodeValue::Node(crate::OwnedCodeNode {
            owner: owner_a,
            handle: node_a,
        });
        let value_b = CodeValue::Node(crate::OwnedCodeNode {
            owner: owner_b,
            handle: jai_codetree::CodeNodeHandle {
                version: code_b.version,
                node: code_b.root,
            },
        });
        assert_eq!(runtime.literal_s64(value_a).unwrap(), 15);
        assert_eq!(runtime.literal_s64(value_b).unwrap(), 22);

        let stores = std::collections::BTreeMap::from([
            (owner_a, cell_a.clone()),
            (owner_b, cell_b.clone()),
        ]);
        let cells = crate::CodeCells {
            destination: None,
            stores: std::rc::Rc::new(stores),
        };
        assert_eq!(
            cells
                .query(value_a, |runtime| runtime.literal_s64(value_a))
                .unwrap(),
            11,
            "read queries use published source stores, not a detached editor journal"
        );
        assert_eq!(
            cells
                .query(value_b, |runtime| runtime.literal_s64(value_b))
                .unwrap(),
            22
        );

        let journal_b = store_b.begin_journal(code_b.version).unwrap();
        assert!(matches!(
            CodeTreeRuntime::new(&store_a).with_journal(&journal_b),
            Err(CodeTreeRuntimeError::ForeignOwner { expected, actual })
                if expected == owner_a && actual == owner_b
        ));

        let wrong_owners = std::collections::BTreeMap::from([(owner_a, &*store_b)]);
        let runtime_with_wrong_primary = CodeTreeRuntime::new(&store_a)
            .with_journal(&journal_a)
            .unwrap()
            .with_owners(&wrong_owners);
        assert!(matches!(
            runtime_with_wrong_primary.literal_s64(value_a),
            Err(CodeTreeRuntimeError::ForeignOwner { expected, actual })
                if expected == owner_a && actual == owner_b
        ));
    });
}

#[test]
fn journal_nested_header_type_and_block_projections_share_the_mutated_graph() {
    jai_base::run_on_compiler_stack(|| {
        let source = b"sample :: (value: s32) -> s32 { return value; } @old";
        let mut tree = jai_codetree::procedure_header_graph(
            UnitId(47),
            FileId(47),
            source,
            Some(b"/project/header.jai"),
        );
        let header = append_procedure_header(
            UnitId(47),
            FileId(47),
            source,
            &[TextRange::new(source.len() - 4, source.len())],
            &mut tree,
        );
        tree.nodes[tree.root.0 as usize]
            .child_edges
            .push(CodeNodeChild {
                modifier: Default::default(),
                role: CodeChildRole::BlockMember(0),
                node: header,
            });
        tree.validate().unwrap();
        let mut store = CodeTreeStore::new();
        let version = store.publish(tree).unwrap().version();
        let code = CodeTreeRuntime::new(&store).materialize(version).unwrap();
        let (root, header_value, declaration, return_declaration, type_inst, note) = {
            let runtime = CodeTreeRuntime::new(&store);
            let root = runtime.get_nodes(code).unwrap().0;
            let header_value = runtime
                .block_members(root)
                .unwrap()
                .into_iter()
                .next()
                .unwrap();
            let header_children = runtime.children(header_value).unwrap();
            let declarations = header_children
                .iter()
                .filter(|child| runtime.kind(**child).unwrap() == "DECLARATION")
                .cloned()
                .collect::<Vec<_>>();
            let declaration = declarations[0];
            let return_declaration = declarations[1];
            let type_inst = runtime.declaration_type_inst(declaration).unwrap();
            let note = header_children
                .iter()
                .find(|child| runtime.kind(**child).unwrap() == "NOTE")
                .cloned()
                .unwrap();
            (
                root,
                header_value,
                declaration,
                return_declaration,
                type_inst,
                note,
            )
        };
        let original_header_name = CodeTreeRuntime::new(&store)
            .node_name(header_value)
            .unwrap();
        let original_declaration_name =
            CodeTreeRuntime::new(&store).node_name(declaration).unwrap();

        {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_declaration_name(header_value, "renamed".into())
                .unwrap();
            editor
                .set_text(declaration, Some("renamed_value : s32".into()))
                .unwrap();
            editor.set_text(note, Some("@changed".into())).unwrap();
            editor
                .set_flags(header_value, CodeNodeFlags::IS_PARENTHESIZED)
                .unwrap();
            let header_edges = {
                let runtime = CodeTreeRuntime::new(&*editor.store)
                    .with_journal(&editor.journal)
                    .unwrap();
                runtime.snapshot(header_value).unwrap().child_edges
            };
            let reversed = header_edges
                .into_iter()
                .rev()
                .map(|edge| {
                    (
                        edge.role,
                        CodeValue::Node(crate::OwnedCodeNode {
                            owner: header_value.owner(),
                            handle: edge.handle,
                        }),
                        edge.modifier,
                    )
                })
                .collect::<Vec<_>>();
            editor.set_child_edges(header_value, &reversed).unwrap();
            let runtime = CodeTreeRuntime::new(&*editor.store)
                .with_journal(&editor.journal)
                .unwrap();

            assert_eq!(runtime.kind(header_value).unwrap(), "PROCEDURE_HEADER");
            assert_eq!(
                runtime.kind_value(header_value).unwrap(),
                u64::from(jai_codetree::JaiCodeNodeKindTag::ProcedureHeader.value())
            );
            assert_eq!(
                runtime.node_flags(header_value).unwrap(),
                CodeNodeFlags::IS_PARENTHESIZED
            );
            assert!(runtime.procedure_flags(header_value).unwrap().is_empty());
            assert_eq!(runtime.node_name(header_value).unwrap(), "renamed");
            assert_eq!(runtime.node_name(declaration).unwrap(), "renamed_value");
            assert_eq!(
                runtime
                    .source_filename(header_value, Some("ambient.jai"))
                    .unwrap(),
                b"/project/header.jai"
            );
            assert_eq!(runtime.block_members(root).unwrap(), vec![header_value]);
            assert!(runtime.block_statements(root).unwrap().is_empty());
            assert_eq!(
                runtime.procedure_header_arguments(header_value),
                Ok(vec![match &declaration {
                    CodeValue::Node(node) => node.handle,
                    _ => unreachable!(),
                }])
            );
            assert_eq!(
                runtime.procedure_header_returns(header_value),
                Ok(vec![match &return_declaration {
                    CodeValue::Node(node) => node.handle,
                    _ => unreachable!(),
                }])
            );
            assert_eq!(runtime.procedure_header_notes(header_value).unwrap(), vec![
                b"changed".to_vec()
            ]);
            assert_eq!(
                runtime.declaration_notes(declaration).unwrap(),
                Vec::<Vec<u8>>::new()
            );
            assert_eq!(runtime.declaration_expression(declaration).unwrap(), None);
            assert_eq!(
                runtime.kind(type_inst.unwrap()).unwrap(),
                "TYPE_INSTANTIATION"
            );
            assert!(
                matches!(runtime.child_by_role(type_inst.unwrap(), CodeChildRole::TypeValuedExpression).unwrap(), Some(CodeValue::Node(node)) if node.handle.version == version)
            );
            assert_eq!(
                runtime
                    .type_instantiation_result(type_inst.unwrap())
                    .unwrap(),
                None
            );
            assert_eq!(
                runtime
                    .child_by_role(type_inst.unwrap(), CodeChildRole::TypeArrayElementType)
                    .unwrap(),
                None
            );
            assert_eq!(
                runtime
                    .child_by_role(type_inst.unwrap(), CodeChildRole::TypeArrayDimension)
                    .unwrap(),
                None
            );
            assert!(runtime.get_code(header_value).is_err());
            let rendered = runtime.stringify(header_value).unwrap();
            assert_eq!(rendered.matches("::").count(), 1, "{rendered}");
            assert!(rendered.contains("renamed_value"), "{rendered}");
        }

        {
            let runtime = CodeTreeRuntime::new(&store);
            assert_eq!(
                runtime.node_name(header_value).unwrap(),
                original_header_name
            );
            assert_eq!(
                runtime.node_name(declaration).unwrap(),
                original_declaration_name
            );
            assert_eq!(runtime.procedure_header_notes(header_value).unwrap(), vec![
                b"old".to_vec()
            ]);
            assert_eq!(
                runtime.node_flags(header_value).unwrap(),
                CodeNodeFlags::default()
            );
        }

        let edited = {
            let mut editor = CodeTreeEditor::begin(&mut store, code).unwrap();
            editor
                .set_declaration_name(header_value, "committed".into())
                .unwrap();
            editor
                .set_text(declaration, Some("committed_value : s32".into()))
                .unwrap();
            editor.commit().unwrap()
        };
        let runtime = CodeTreeRuntime::new(&store);
        assert_eq!(
            runtime
                .node_name(runtime.block_members(edited).unwrap()[0])
                .unwrap(),
            "committed"
        );
        assert_eq!(
            runtime
                .source_filename(runtime.block_members(edited).unwrap()[0], None)
                .unwrap(),
            b"/project/header.jai"
        );
        assert!(matches!(
            runtime.node_name(header_value),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.children(header_value),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.declaration_type_inst(declaration),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
        assert!(matches!(
            runtime.child_by_role(type_inst.unwrap(), CodeChildRole::TypeValuedExpression),
            Err(CodeTreeRuntimeError::StaleHandle(_))
        ));
    });
}

#[test]
fn projects_selected_procedure_call_facts_through_owned_code_node_references() {
    jai_base::run_on_compiler_stack(|| {
        let header_source = b"target :: (format: string, args: ..Any) {} @PrintLike";
        let mut procedure_store = CodeTreeStore::new();
        let procedure_owner = procedure_store.owner();
        let header_tree =
            procedure_header(UnitId(101), FileId(101), header_source, &[TextRange::new(
                header_source.len() - 10,
                header_source.len(),
            )]);
        let header_root = header_tree.root;
        let procedure_version = procedure_store.publish(header_tree).unwrap().version();

        let block_source = b"#code {}";
        let mut expansion_store = CodeTreeStore::new();
        let expansion_owner = expansion_store.owner();
        let expansion_tree = quoted_tree(UnitId(102), FileId(102), block_source);
        let expansion_root = expansion_tree.root;
        let expansion_version = expansion_store.publish(expansion_tree).unwrap().version();

        let call_source = b"target(\"%\", 7)";
        let mut call_tree = expression(UnitId(103), FileId(103), call_source);
        let call = call_tree.root;
        let arguments = call_tree.arguments(call).unwrap();
        assert_eq!(arguments.len(), 2);
        let call_handle = jai_codetree::CodeNodeHandle {
            version: procedure_version,
            node: header_root,
        };
        let expansion_handle = jai_codetree::CodeNodeHandle {
            version: expansion_version,
            node: expansion_root,
        };
        call_tree.nodes[call.0 as usize].procedure_call = Some(CodeProcedureCallMetadata {
            resolved_procedure_expression: Some(CodeNodeReference::Owned {
                owner: procedure_owner,
                handle: call_handle,
            }),
            arguments_sorted: vec![
                Some(CodeNodeReference::Local(arguments[0].expression)),
                None,
            ],
            macro_expansion_block: Some(CodeNodeReference::Owned {
                owner: expansion_owner,
                handle: expansion_handle,
            }),
            num_return_values_received: 1,
        });

        let mut call_store = CodeTreeStore::new();
        let call_owner = call_store.owner();
        let typed_version = call_store.publish(call_tree.clone()).unwrap().version();
        let mut dangling = call_tree.clone();
        dangling.nodes[call.0 as usize]
            .procedure_call
            .as_mut()
            .unwrap()
            .resolved_procedure_expression = Some(CodeNodeReference::Owned {
            owner: procedure_owner,
            handle: jai_codetree::CodeNodeHandle {
                version: procedure_version,
                node: jai_codetree::CodeNodeId(u32::MAX),
            },
        });
        let dangling_version = call_store.publish(dangling).unwrap().version();
        call_tree.nodes[call.0 as usize].procedure_call = None;
        let untyped_version = call_store.publish(call_tree).unwrap().version();
        let code_owners = std::collections::BTreeMap::from([
            (procedure_owner.into(), &procedure_store),
            (expansion_owner.into(), &expansion_store),
            (call_owner.into(), &call_store),
        ]);
        let runtime = CodeTreeRuntime::new(&call_store).with_owners(&code_owners);

        let typed_code = runtime.materialize(typed_version).unwrap();
        let (call_node, _) = runtime.get_nodes(typed_code).unwrap();
        let resolved = runtime
            .resolved_procedure_expression(call_node)
            .unwrap()
            .expect("the selected call carries its exact procedure header");
        assert_eq!(runtime.node_name(resolved).unwrap(), "target");
        assert_eq!(runtime.procedure_header_notes(resolved).unwrap(), vec![
            b"PrintLike".to_vec()
        ]);
        let sorted = runtime.arguments_sorted(call_node).unwrap();
        assert_eq!(sorted.len(), 2);
        assert_eq!(
            runtime
                .literal_string(sorted[0].expect("format argument"))
                .unwrap(),
            b"%"
        );
        assert!(
            sorted[1].is_none(),
            "the variadic formal has no scalar node"
        );
        let expansion = runtime
            .macro_expansion_block(call_node)
            .unwrap()
            .expect("the call carries its expansion block");
        assert_eq!(runtime.kind(expansion).unwrap(), "BLOCK");
        assert_eq!(runtime.num_return_values_received(call_node).unwrap(), 1);

        let untyped_code = runtime.materialize(untyped_version).unwrap();
        let (untyped_call, _) = runtime.get_nodes(untyped_code).unwrap();
        assert!(
            runtime
                .resolved_procedure_expression(untyped_call)
                .unwrap()
                .is_none()
        );
        assert!(runtime.arguments_sorted(untyped_call).unwrap().is_empty());
        assert!(
            runtime
                .macro_expansion_block(untyped_call)
                .unwrap()
                .is_none()
        );
        assert_eq!(runtime.num_return_values_received(untyped_call).unwrap(), 0);

        let dangling_code = runtime.materialize(dangling_version).unwrap();
        let (dangling_call, _) = runtime.get_nodes(dangling_code).unwrap();
        assert!(matches!(
            runtime.resolved_procedure_expression(dangling_call),
            Err(CodeTreeRuntimeError::InvalidNode(jai_codetree::CodeNodeId(
                u32::MAX
            )))
        ));

        let procedure_cell = std::rc::Rc::new(std::cell::RefCell::new(procedure_store));
        let expansion_cell = std::rc::Rc::new(std::cell::RefCell::new(expansion_store));
        let call_cell = std::rc::Rc::new(std::cell::RefCell::new(call_store));
        let source_stores = std::collections::BTreeMap::from([
            (procedure_owner.into(), procedure_cell.clone()),
            (expansion_owner.into(), expansion_cell.clone()),
            (call_owner.into(), call_cell.clone()),
        ]);
        let source_cells = crate::CodeCells {
            destination: None,
            stores: std::rc::Rc::new(source_stores),
        };
        let call_value = CodeValue::Code(crate::OwnedCode {
            owner: call_owner.into(),
            handle: jai_codetree::CodeHandle {
                version: typed_version,
                root: call,
            },
        });
        let (resolved, notes, expansion) = source_cells
            .query(call_value, |runtime| {
                let (call_node, _) = runtime.get_nodes(call_value)?;
                let resolved = runtime
                    .resolved_procedure_expression(call_node)?
                    .ok_or(CodeTreeRuntimeError::InvalidValue)?;
                let notes = runtime.procedure_header_notes(resolved)?;
                let expansion = runtime
                    .macro_expansion_block(call_node)?
                    .ok_or(CodeTreeRuntimeError::InvalidValue)?;
                Ok((resolved, notes, expansion))
            })
            .unwrap();
        assert_eq!(notes, vec![b"PrintLike".to_vec()]);
        assert_eq!(
            source_cells
                .query(resolved, |runtime| runtime.node_name(resolved))
                .unwrap(),
            "target"
        );
        assert_eq!(
            source_cells
                .query(expansion, |runtime| runtime.kind(expansion))
                .unwrap(),
            "BLOCK"
        );

        let missing_cells = crate::CodeCells {
            destination: None,
            stores: std::rc::Rc::new(std::collections::BTreeMap::from([
                (expansion_owner.into(), expansion_cell.clone()),
                (call_owner.into(), call_cell.clone()),
            ])),
        };
        assert_eq!(
            missing_cells
                .query(call_value, |runtime| {
                    let (call_node, _) = runtime.get_nodes(call_value)?;
                    runtime.resolved_procedure_expression(call_node)
                })
                .unwrap(),
            None
        );

        let malformed_sources = std::collections::BTreeMap::from([
            (procedure_owner.into(), expansion_cell.clone()),
            (expansion_owner.into(), expansion_cell.clone()),
            (call_owner.into(), call_cell.clone()),
        ]);
        let malformed_cells = crate::CodeCells {
            destination: None,
            stores: std::rc::Rc::new(malformed_sources),
        };
        assert!(matches!(
            malformed_cells
                .query(call_value, |runtime| {
                    let (call_node, _) = runtime.get_nodes(call_value)?;
                    runtime.resolved_procedure_expression(call_node)
                }),
            Err(CodeTreeRuntimeError::ForeignOwner { expected, actual })
                if expected == procedure_owner.into() && actual == expansion_owner.into()
        ));
    });
}
