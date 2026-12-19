//! The workspace host receives syntax plus identity, not a mutable guest address.

use jai_base::{FileId, UnitId};
use jai_codetree::{CodeGraphImage, CodeNodeKind, CodeTreeStore};
use jai_semantic_model::AggregateKind;
use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;

use super::*;
use crate::machine::{ActivationIdentity, ProcedureBodyEdit, WorkspaceOperation, WorkspaceReply};

#[test]
fn modify_procedure_routes_body_proof_and_workspace_to_host() {
    let tree = crate::code_fixtures::source_file(
        UnitId(31),
        FileId(31),
        b"submitted :: () { return; }",
        b"submitted.jai",
    );
    let body = tree
        .nodes
        .iter()
        .find(|node| node.kind == CodeNodeKind::ProcedureBody)
        .unwrap()
        .id;
    let edited = tree.extract_subgraph(body).unwrap();
    let mut store = CodeTreeStore::new();
    let pin = store.publish(tree).unwrap();
    let value = crate::CodeValue::Node(crate::OwnedCodeNode {
        owner: store.owner().into(),
        handle: pin.tree().handle(body),
    });
    let graph = CodeGraphImage::close(pin, |_, _| None).unwrap();
    let original = crate::PinnedCodeValue::from_graph(value, graph).unwrap();
    let original_key = original.value_key();
    let body = ProcedureBodyEdit {
        original,
        edited: Arc::new(edited),
    };
    let host = Bodies::default();
    let result = super::super::workspace::serve_workspace_operation(
        &host,
        ActivationIdentity::fresh(),
        &mut 1,
        &mut None,
        None,
        None,
        None,
        WorkspaceOperation::ModifyProcedure {
            workspace: 17,
            body,
        },
        None,
    )
    .unwrap();
    assert!(matches!(result, WorkspaceReply::Unit));
    drop(store);
    let received = host.captured_procedure_edits.borrow();
    assert_eq!(received.len(), 1);
    let (workspace, body) = &received[0];
    assert_eq!(*workspace, 17);
    assert_eq!(body.original().value_key(), original_key);
    assert_eq!(
        body.edited().node(body.edited().root).unwrap().kind,
        CodeNodeKind::ProcedureBody
    );
}

#[test]
fn modify_procedure_refuses_an_unissued_managed_body_address() {
    let fixture = Fixture::new();
    let mut machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(16, 8).unwrap();
    let fault = machine
        .capture_procedure_edit(
            &fixture.image(),
            &allocation.reference.pointer_representation(),
        )
        .unwrap_err();
    assert!(fault.message.contains("issued Code_Procedure_Body"));
    assert_eq!(
        fault.kind,
        super::super::FaultKind::ProgramBehavior(super::super::ProgramBehaviorKind::CompilerInput)
    );
}

#[test]
fn decoded_modify_procedure_rejects_null_before_calling_the_workspace_host() {
    let mut fixture = Fixture::new();
    let workspace_type = fixture.primitive(PrimitiveType::S64);
    let definition = fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Code_Procedure_Body".into(),
            source_fingerprint: 1,
        });
    let record = fixture.aggregates.get_mut(definition).unwrap();
    record.code_node_kind = Some(CodeNodeKind::ProcedureBody);
    record.publish_test_fields(Vec::new());
    let pointee = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let pointer = fixture.types.intern(Type::Pointer {
        pointee,
        typed: true,
    });
    let null = fixture.constants.intern(ConstantValue::Null);
    let workspace = fixture.integer(17);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let workspace = builder
        .append_constant(entry, workspace_type, workspace, None)
        .unwrap();
    let body = builder.append_constant(entry, pointer, null, None).unwrap();
    builder
        .append_compile_time(
            entry,
            jai_jir::CompileTimeOp::CompilerModifyProcedure { workspace, body },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut host = Bodies::default();
    let entry = key(1);
    host.functions
        .insert(entry.clone(), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let fault = machine
        .run(
            host.execution_inputs(&fixture.image()),
            &entry,
            &[],
            None,
            jai_engine::RuntimeCheckMode::FATAL,
        )
        .err()
        .unwrap();
    assert!(
        fault.message.contains("issued Code_Procedure_Body"),
        "{fault:?}"
    );
    assert!(host.captured_procedure_edits.borrow().is_empty());
}
