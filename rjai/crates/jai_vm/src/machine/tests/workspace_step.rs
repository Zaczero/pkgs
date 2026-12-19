//! The coordinator can service another activation while the first is parked.
use jai_engine::RuntimeCheckMode;
use jai_jir::CompileTimeOp;

use super::*;
use crate::machine::{
    CleanWorkspaceReply as Reply, Outcome, WorkspaceOperation as Op, WorkspaceStepOutcome as Step,
    WorkspaceYield,
};

fn request(step: Step) -> WorkspaceYield {
    let Step::Workspace(request) = step else {
        panic!("expected a workspace operation")
    };
    *request
}

fn message_type(fixture: &mut Fixture, word: TypeId) -> TypeId {
    use jai_comptime_protocol::CompilerMessageKind;
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
    use jai_semantic_model::{
        AggregateKey, AggregateKind, EnumMemberBuilder, EnumMemberPublication,
    };

    let byte = fixture.primitive(PrimitiveType::U8);
    let tag = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: jai_semantic_model::admitted_nested_aggregate_name(
            "Message",
            Some("kind"),
            AggregateKind::Enum,
            0,
        ),
        source_fingerprint: 0,
    });
    let mut members = EnumMemberBuilder::new();
    for (index, (kind, name)) in CompilerMessageKind::ALL.iter().enumerate() {
        let value = fixture.integer(kind.abi_value());
        members
            .push(compiler_owned_enum_member(tag, index as u32, name, value))
            .unwrap();
    }
    let enumeration = fixture.aggregates.get_mut(tag).unwrap();
    enumeration.anonymous = true;
    enumeration.source_complete = true;
    enumeration.underlying = Some(byte);
    enumeration.enum_members = EnumMemberPublication::complete(members);
    let tag = fixture.types.intern(Type::Aggregate {
        definition: tag,
        arguments: Vec::new(),
    });
    let message = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Message".into(),
        source_fingerprint: 0,
    });
    let record = fixture.aggregates.get_mut(message).unwrap();
    record.source_complete = true;
    record.publish_test_fields(vec![
        (
            "kind".into(),
            jai_semantic_model::test_fixtures::default_field(tag),
            Vec::new(),
        ),
        (
            "workspace".into(),
            jai_semantic_model::test_fixtures::default_field(word),
            Vec::new(),
        ),
    ]);
    fixture.types.intern(Type::Aggregate {
        definition: message,
        arguments: Vec::new(),
    })
}

#[test]
fn workspace_steps_release_the_machine_without_a_legacy_intercept_cursor() {
    deliver_message(true);
}

#[test]
fn expired_message_producer_faults_at_wait_before_guest_resume() {
    deliver_message(false);
}

fn deliver_message(producer_live: bool) {
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::S64);
    let string = fixture.primitive(PrimitiveType::String);
    let message = message_type(&mut fixture, word);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: message,
        typed: true,
    });
    let title = fixture
        .constants
        .intern(ConstantValue::String(b"target".to_vec()));
    let none = fixture.integer(0);
    let answer = fixture.integer(83);
    let mut bodies = Bodies::default();
    bodies.record_types.insert("Message".into(), message);
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![word, pointer]));
    b.set_runtime(false);
    let entry = b.create_block();
    let name = b.append_constant(entry, string, title, None).unwrap();
    let flags = b.append_constant(entry, word, none, None).unwrap();
    let workspace = b
        .append_compile_time_value(
            entry,
            word,
            CompileTimeOp::CompilerCreateWorkspace { name },
            None,
        )
        .unwrap();
    b.append_compile_time(
        entry,
        CompileTimeOp::CompilerBeginIntercept { workspace, flags },
        None,
    )
    .unwrap();
    let message = b
        .append_compile_time_value(entry, pointer, CompileTimeOp::CompilerWaitForMessage, None)
        .unwrap();
    b.append_compile_time(
        entry,
        CompileTimeOp::CompilerEndIntercept { workspace },
        None,
    )
    .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![workspace, message],
        },
        None,
    )
    .unwrap();
    bodies.functions.insert(key(1), b.finish().unwrap());

    let mut b = FunctionBuilder::new(SignatureId(2), signature(vec![], vec![word]));
    let entry = b.create_block();
    let answer = b.append_constant(entry, word, answer, None).unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![answer],
        },
        None,
    )
    .unwrap();
    bodies.functions.insert(key(2), b.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let budget = crate::VmExecutionBudget::unlimited();
    let mut machine = Machine::new().unwrap();
    let create = request(
        machine
            .run_yielding_workspace(
                Rc::clone(&inputs),
                &key(1),
                &[],
                Some(&budget),
                RuntimeCheckMode::FATAL,
            )
            .unwrap(),
    );
    assert!(matches!(create.operation, Op::Create { name } if name == "target"));
    let activation = create.identity.activation;
    assert_eq!(create.identity.operation, 1);
    let (_, count, ns) = machine.measure_foreground(|_| ());
    assert_eq!((count, ns), (0, 0), "parked time is not measured");
    let (resumed, count, _) = machine.measure_foreground(|machine| {
        machine.resume_workspace(create.continuation, Reply::WorkspaceId(27), Some(&budget))
    });
    assert_eq!(count, 1, "the resumed slice executes exactly once");
    let begin = request(resumed.unwrap());
    assert!(matches!(begin.operation, Op::BeginIntercept {
        workspace: 27,
        flags: 0
    }));
    assert_eq!(begin.identity.operation, 2);
    assert_eq!(begin.identity.activation, activation);
    let wait = request(
        machine
            .resume_workspace(begin.continuation, Reply::Unit, Some(&budget))
            .unwrap(),
    );
    assert!(matches!(wait.operation, Op::WaitForMessage));
    assert_eq!(wait.identity.operation, 3);
    assert_eq!(wait.identity.activation, activation);

    let Outcome::Returned(other) = machine
        .run(inputs, &key(2), &[], None, RuntimeCheckMode::FATAL)
        .unwrap()
    else {
        panic!("unrelated activation returns")
    };
    assert_eq!(other.bytes(0).unwrap(), &83_i64.to_le_bytes());
    let messages = std::sync::Arc::new(crate::machine::WorkspaceMessages::default());
    let kind = jai_comptime_protocol::CompilerMessageKind::Error;
    let message = jai_comptime_protocol::CompilerMessageData {
        kind,
        phase: 0,
        workspace: 27,
        sequence: 1,
        text: Vec::new(),
        location: None,
        payload: Default::default(),
    };
    let reply = Reply::Message(Some(crate::machine::MessageDelivery {
        message: Box::new(message),
        storage: std::sync::Arc::downgrade(&messages),
        parts: Vec::new(),
    }));
    if !producer_live {
        drop(messages);
        let (resumed, count, ns) = machine.measure_foreground(|machine| {
            machine.resume_workspace(wait.continuation, reply, Some(&budget))
        });
        assert_eq!(
            (count, ns),
            (0, 0),
            "a failed reply did not enter the interpreter"
        );
        let fault = resumed.err().unwrap();
        assert_eq!(
            fault.message,
            "compiler message producer was destroyed before delivery"
        );
        return;
    }
    let end = request(
        machine
            .resume_workspace(wait.continuation, reply, Some(&budget))
            .unwrap(),
    );
    assert!(matches!(end.operation, Op::EndIntercept { workspace: 27 }));
    assert_eq!(end.identity.operation, 4);
    assert_eq!(end.identity.activation, activation);
    let Step::Vm(Outcome::Returned(value)) = machine
        .resume_workspace(end.continuation, Reply::Unit, Some(&budget))
        .unwrap()
    else {
        panic!("resumed activation returns")
    };
    assert_eq!(value.bytes(0).unwrap(), &27_i64.to_le_bytes());
    let address = u64::from_le_bytes(value.bytes(1).unwrap().try_into().unwrap());
    let mut record = [0; 16];
    machine.memory.read(address, &mut record).unwrap();
    assert_eq!(
        i64::from_le_bytes(record[..8].try_into().unwrap()),
        kind.abi_value()
    );
    assert_eq!(&record[8..], &27_i64.to_le_bytes());
    drop(messages);
    assert_eq!(machine.memory.allocation_extent(address), None);
    assert_eq!(budget.metrics().instructions, 7);
    assert_eq!(budget.metrics().frames, 1);
}

#[test]
fn a_cursor_free_coordinator_refusal_keeps_the_wait_site() {
    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::S64);
    let source = jai_jir::SourceSpan {
        file: jai_base::FileId(0),
        range: jai_base::TextRange::new(2, 4),
    };
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![], vec![word]));
    b.set_runtime(false);
    let entry = b.create_block();
    let workspace = b
        .append_compile_time_value(
            entry,
            word,
            CompileTimeOp::CompilerCurrentWorkspace,
            Some(debug_test_position(source)),
        )
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![workspace],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let current = request(
        machine
            .run_yielding_workspace(
                bodies.execution_inputs(&fixture.image()),
                &key(1),
                &[],
                None,
                RuntimeCheckMode::FATAL,
            )
            .unwrap(),
    );
    assert!(matches!(current.operation, Op::Current));
    assert_eq!(current.identity.source_span, Some(source));
    let fault = machine
        .resume_workspace(
            current.continuation,
            Reply::Fault("workspace not admitted".into()),
            None,
        )
        .err()
        .unwrap();
    assert_eq!(fault.message, "workspace not admitted");
    assert_eq!(
        fault.trace[0].site(),
        Some(crate::machine::FaultSite::Instruction(InstId(0)))
    );
}

/// Only the Code fields used by this edit. `code_node_base` and `code_node_kind`
/// attest those layouts to the same VM view encoder/recapturer as real Code.
fn code_edit_record(
    fixture: &mut Fixture,
    name: &str,
    kind: Option<jai_codetree::CodeNodeKind>,
    fields: &[(&str, TypeId)],
) -> TypeId {
    use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
    use jai_semantic_model::{AggregateKey, AggregateKind, AggregateSourceId};

    let definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: 0,
    });
    // Code layouts fingerprint the declaration identity, not its local ID
    // or the flags that select the VM codec. Install it before completion.
    fixture
        .aggregates
        .set_source(
            definition,
            AggregateSourceId::compiler_abi(
                0,
                jai_base::TextRange::new(0, 0),
                AggregateKind::Struct,
                name,
            ),
        )
        .unwrap();
    let record = fixture.aggregates.get_mut(definition).unwrap();
    record.source_complete = true;
    record.code_node_base = kind.is_none();
    record.code_node_kind = kind;
    record.publish_test_fields(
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
    fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

#[test]
fn modify_procedure_yields_the_detached_edit_and_original_pin() {
    use jai_codetree::{
        CodeChildRole as Role, CodeGraphImage, CodeNode, CodeNodeChild, CodeNodeId,
        CodeNodeKind as Kind, CodeTree, CodeTreeStore,
    };

    use crate::machine::{ExecutionArgument, OwnedCodeReference};

    let mut fixture = Fixture::new();
    let word = fixture.primitive(PrimitiveType::S64);
    let tag = fixture.primitive(PrimitiveType::U8);
    let base = code_edit_record(&mut fixture, "Code_Node", None, &[("kind", tag)]);
    let block = code_edit_record(&mut fixture, "Code_Block", Some(Kind::Block), &[(
        "node", base,
    )]);
    let block_pointer = fixture.types.intern(Type::Pointer {
        pointee: block,
        typed: true,
    });
    let body = code_edit_record(
        &mut fixture,
        "Code_Procedure", // Code_Procedure_Body is its public alias.
        Some(Kind::ProcedureBody),
        &[("node", base), ("block", block_pointer)],
    );
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: body,
        typed: true,
    });
    code_edit_record(&mut fixture, "Code_Return", Some(Kind::Return), &[(
        "node", base,
    )]);

    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![word, pointer], vec![word]));
    b.set_runtime(false);
    let entry = b.create_block();
    let workspace = b
        .add_block_parameter(entry, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    let procedure = b
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    b.append_compile_time(
        entry,
        CompileTimeOp::CompilerModifyProcedure {
            workspace,
            body: procedure,
        },
        None,
    )
    .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![workspace],
        },
        None,
    )
    .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());

    let mut b = FunctionBuilder::new(SignatureId(2), signature(vec![], vec![word]));
    let entry = b.create_block();
    let value = b
        .append_constant(entry, word, fixture.integer(83), None)
        .unwrap();
    b.set_terminator(
        entry,
        Terminator::Return {
            values: vec![value],
        },
        None,
    )
    .unwrap();
    bodies.functions.insert(key(2), b.finish().unwrap());
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);

    let [root, contents, statement] = [CodeNodeId(0), CodeNodeId(1), CodeNodeId(2)];
    let mut root_node = CodeNode::unbound(root, Kind::ProcedureBody);
    root_node.child_edges.push(CodeNodeChild {
        role: Role::ProcedureBodyBlock,
        node: contents,
        modifier: jai_codetree::CodeArgumentModifier::None,
    });
    let mut block_node = CodeNode::unbound(contents, Kind::Block);
    block_node.child_edges.push(CodeNodeChild {
        role: Role::BlockStatement(0),
        node: statement,
        modifier: jai_codetree::CodeArgumentModifier::None,
    });
    let tree = CodeTree::from_syntax(root, vec![
        root_node,
        block_node,
        CodeNode::unbound(statement, Kind::Return),
    ])
    .unwrap();
    let mut store = CodeTreeStore::new();
    let mut machine = Machine::new().unwrap();
    let messages = std::sync::Arc::new(crate::machine::WorkspaceMessages::default());
    let mut issue = |tree: CodeTree| {
        let root = tree.root;
        let pin = store.publish(tree).unwrap();
        let value = crate::CodeValue::Node(crate::OwnedCodeNode {
            owner: store.owner().into(),
            handle: pin.tree().handle(root),
        });
        let graph = CodeGraphImage::close(pin, |_, _| None).unwrap();
        let original = crate::PinnedCodeValue::from_graph(value, graph).unwrap();
        OwnedCodeReference::from_pin(original, None)
    };
    let view = machine
        .materialize_code_view(&image, inputs.as_ref(), issue(tree), None, Some(&messages))
        .unwrap();
    let mut new_block =
        || issue(CodeTree::from_syntax(root, vec![CodeNode::unbound(root, Kind::Block)]).unwrap());
    let replacement = machine
        .code_node_view(&image, inputs.as_ref(), new_block())
        .unwrap();
    let original_key = view.source.captured().value_key();
    let block_offset = machine
        .named_fields(&image, body)
        .unwrap()
        .into_iter()
        .find_map(|(name, offset, _)| (name == "block").then_some(offset))
        .unwrap();
    let block_field = view.nodes[root.0 as usize]
        .offset_bytes(block_offset as i128)
        .unwrap();
    // Replace the body block in ordinary guest memory. The original block's
    // return is still retained in the pin and must not appear in the edit.
    let original_block = view.nodes[contents.0 as usize].pointer_representation();
    machine
        .memory
        .domain()
        .write_reference(
            &block_field,
            &replacement.nodes[root.0 as usize].pointer_representation(),
        )
        .unwrap();
    let arguments = [
        ExecutionArgument::scalar(&17_i64.to_le_bytes()).unwrap(),
        ExecutionArgument::encoded(
            view.nodes[root.0 as usize].pointer_representation(),
            &machine,
        ),
    ];
    let edit = request(
        machine
            .run_yielding_workspace(
                Rc::clone(&inputs),
                &key(1),
                &arguments,
                None,
                RuntimeCheckMode::FATAL,
            )
            .unwrap(),
    );
    let Op::ModifyProcedure {
        workspace: 17,
        body,
    } = edit.operation
    else {
        panic!("expected a detached procedure edit")
    };
    machine
        .memory
        .domain()
        .write_reference(&block_field, &original_block)
        .unwrap();
    let Outcome::Returned(unrelated) = machine
        .run(inputs.clone(), &key(2), &[], None, RuntimeCheckMode::FATAL)
        .unwrap()
    else {
        panic!("the machine can run another activation")
    };
    assert_eq!(unrelated.bytes(0).unwrap(), &83_i64.to_le_bytes());
    assert_eq!(body.original().value_key(), original_key);
    assert_eq!(
        view.pin
            .tree()
            .node(contents)
            .unwrap()
            .child(Role::BlockStatement(0)),
        Some(statement)
    );
    let edited = body.edited();
    let procedure = edited.node(edited.root).unwrap();
    assert_eq!(procedure.kind, Kind::ProcedureBody);
    let block = edited
        .node(procedure.child(Role::ProcedureBodyBlock).unwrap())
        .unwrap();
    assert_eq!(block.kind, Kind::Block);
    assert_eq!(block.child(Role::BlockStatement(0)), None);
    assert!(bodies.captured_procedure_edits.borrow().is_empty());
    let Step::Vm(Outcome::Returned(returned)) = machine
        .resume_workspace(edit.continuation, Reply::Unit, None)
        .unwrap()
    else {
        panic!("edit acknowledged")
    };
    assert_eq!(returned.bytes(0).unwrap(), &17_i64.to_le_bytes());

    // A guest may already have freed a node. Publish an independent caller
    // view at the same address before the producing workspace is destroyed.
    let released = view.nodes[contents.0 as usize].address();
    machine.memory.free(released).unwrap();
    let reused = machine
        .code_node_view(&image, inputs.as_ref(), new_block())
        .unwrap();
    assert_eq!(reused.nodes[0].address(), released);
    drop(messages);
    for node in &view.nodes {
        if node.address() != released {
            assert_eq!(machine.memory.allocation_extent(node.address()), None);
            assert!(
                !machine
                    .code_values()
                    .node_views
                    .contains_key(&node.address())
            );
        }
    }
    assert!(
        !machine
            .code_values()
            .views
            .contains_key(&view.pin.revision_identity())
    );
    for caller in [replacement, reused] {
        let source = machine
            .code_view_reference(caller.nodes[0].address())
            .unwrap()
            .unwrap();
        assert_eq!(
            source.captured().value_key(),
            caller.source.captured().value_key()
        );
    }
}

#[test]
fn workspace_report_retains_the_issued_message_and_filename() {
    use jai_semantic_model::test_fixtures::{AggregateFieldTestSetup, default_field};
    use jai_semantic_model::{AggregateKey, AggregateKind};

    use crate::machine::ExecutionArgument;

    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let word = fixture.primitive(PrimitiveType::S64);
    let info = fixture.integer(jai_engine::CompilerReportMode::Info.abi_value());
    let definition = fixture.aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Source_Code_Location".into(),
        source_fingerprint: 0,
    });
    let record = fixture.aggregates.get_mut(definition).unwrap();
    record.source_complete = true;
    record.publish_test_fields(vec![
        (
            "fully_pathed_filename".into(),
            default_field(string),
            vec![],
        ),
        ("line_number".into(), default_field(word), vec![]),
        ("character_number".into(), default_field(word), vec![]),
    ]);
    let location_ty = fixture.types.intern(Type::Aggregate {
        definition,
        arguments: vec![],
    });
    let mut b = FunctionBuilder::new(SignatureId(1), signature(vec![string, location_ty], vec![]));
    b.set_runtime(false);
    let entry = b.create_block();
    let message = b
        .add_block_parameter(entry, string, jai_jir::ValueClass::Runtime)
        .unwrap();
    let location = b
        .add_block_parameter(entry, location_ty, jai_jir::ValueClass::Runtime)
        .unwrap();
    let mode = b.append_constant(entry, word, info, None).unwrap();
    b.append_compile_time(
        entry,
        CompileTimeOp::CompilerReport {
            message,
            location,
            mode,
        },
        None,
    )
    .unwrap();
    b.set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), b.finish().unwrap());
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();

    // Both descriptors have identical bytes. Only the issued allocation differs.
    let mut old = Representation::initialized(&[0; 16]).unwrap();
    machine
        .encode_text(&image, string, b"a.jai", &mut old)
        .unwrap();
    let (data, _) = machine.descriptor_fields(&image, string).unwrap();
    let address = u64::from_le_bytes(*old.initialized_array(data).unwrap());
    machine.memory.free(address).unwrap();
    let mut live = Representation::initialized(&[0; 16]).unwrap();
    machine
        .encode_text(&image, string, b"b.jai", &mut live)
        .unwrap();
    assert_eq!(
        old.initialized_bytes(0..16).unwrap(),
        live.initialized_bytes(0..16).unwrap()
    );
    // A provider can supply a raw descriptor backed by its own immutable bytes.
    let provider = b"c.jai";
    machine.memory.mark_foreign();
    let mut raw = live.project(0..16).unwrap();
    drop(
        raw.write_initialized(data..data + 8, &(provider.as_ptr() as u64).to_le_bytes())
            .unwrap(),
    );

    let mut report = |message: &Representation<_>, filename: &Representation<_>| {
        let mut location = Representation::initialized(&[0; 32]).unwrap();
        drop(location.replace(0..16, filename, 0..16).unwrap());
        let arguments = [
            ExecutionArgument::encoded(message.project(0..16).unwrap(), &machine),
            ExecutionArgument::encoded(location, &machine),
        ];
        machine
            .run_yielding_workspace(
                Rc::clone(&inputs),
                &key(1),
                &arguments,
                None,
                RuntimeCheckMode::FATAL,
            )
            .map(request)
    };
    for (descriptor, expected) in [(&live, "b.jai"), (&raw, "c.jai")] {
        let Op::Report {
            message,
            location: Some(location),
            ..
        } = report(descriptor, descriptor).unwrap().operation
        else {
            panic!("expected a report with location");
        };
        assert_eq!(message, expected);
        assert_eq!(location.fully_pathed_filename, expected.as_bytes());
    }
    for (message, filename) in [(&old, &live), (&live, &old)] {
        let fault = report(message, filename).unwrap_err();
        assert_eq!(fault.message, "a memory reference names expired storage");
    }
}
