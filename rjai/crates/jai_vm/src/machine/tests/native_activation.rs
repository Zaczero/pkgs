use super::super::{NativeActivation, ResumeInput, ResumeRequest};
use super::*;

#[path = "native_activation/global_input.rs"]
mod global_input;
#[cfg(unix)]
#[path = "native_activation/terminal.rs"]
mod terminal;

fn native_ready(
    execution: &crate::CompilationExecution,
    expected: super::super::ActivationIdentity,
) {
    loop {
        match execution.services().next().expect("native owner progress") {
            crate::ExecutionProgress::NativeReady(actual) => {
                assert_eq!(actual.activation, expected);
                break;
            },
            crate::ExecutionProgress::Reply(reply) => {
                assert!(
                    reply.try_deliver().is_ok(),
                    "admit the original service reply"
                );
            },
            crate::ExecutionProgress::Compiler(_) => {
                panic!("this activation issued no Compiler demand")
            },
            crate::ExecutionProgress::CompilationService(_) => {
                panic!("this activation admitted no independent callback")
            },
            crate::ExecutionProgress::Query(_) => {
                panic!("this activation issued no executable query")
            },
        }
    }
}

fn prepare_native(
    machine: &mut Machine,
    execution: &crate::CompilationExecution,
    inputs: Rc<dyn super::super::ExecutionInputs>,
    entry: jai_jir::ExecutableBodyKey,
) -> NativeActivation {
    let activation = machine.prepare_start(start_input(inputs, entry)).unwrap();
    NativeActivation::spawn(
        execution,
        machine.detach_unentered(activation).unwrap(),
        &execution.native_execution_context().unwrap(),
    )
    .unwrap()
}

fn with_native_code_query(
    test: impl FnOnce(
        &crate::CompilationExecution,
        &mut Machine,
        &NativeActivation,
        &crate::CodeCells,
        crate::CodeValue,
    ),
) {
    let mut store = jai_codetree::CodeTreeStore::new();
    let pin = store
        .publish(crate::code_fixtures::expression(
            jai_base::UnitId(901),
            jai_base::FileId(901),
            b"73",
        ))
        .unwrap();
    let code = crate::CodeValue::Code(crate::OwnedCode {
        owner: store.owner().into(),
        handle: store.code_handle(pin.version()).unwrap(),
    });
    let store = Rc::new(RefCell::new(store));
    let cells = crate::CodeCells {
        destination: Some(Rc::clone(&store)),
        stores: Rc::new(BTreeMap::from([(code.owner(), store)])),
    };
    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let code_type = fixture.primitive(PrimitiveType::Code);
    let crate::CodeValue::Code(owned_code) = code else {
        unreachable!()
    };
    let code_constant = fixture.constants.intern(ConstantValue::Code {
        owner: owned_code.owner,
        handle: owned_code.handle,
    });
    let mut builder =
        jai_jir::FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![string]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let code_value = builder
        .append_constant(entry, code_type, code_constant, None)
        .unwrap();
    let text = builder
        .append_compile_time_value(
            entry,
            string,
            jai_jir::CompileTimeOp::CompilerCodeToString { code: code_value },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![text] }, None)
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        code_cells: Some(cells.clone()),
        ..Default::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let activation = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let product = inputs.executable_product(&key(1));
    machine
        .bind_execution_services(product.service_owner().unwrap(), inputs.as_ref())
        .unwrap();
    let native = NativeActivation::spawn(
        &execution,
        machine.detach_unentered(activation).unwrap(),
        &execution.native_execution_context().unwrap(),
    )
    .unwrap();
    test(&execution, &mut machine, &native, &cells, code);
    execution.finish_callbacks();
}

#[test]
fn native_code_queries_read_the_retained_immutable_snapshot() {
    with_native_code_query(|execution, machine, native, cells, code| {
        let services = execution.services();
        let (parked, observe_park) = std::sync::mpsc::channel();
        let (resume, permit_publication) = std::sync::mpsc::channel();
        services.after_next_guest_park(move || {
            parked.send(()).unwrap();
            // A dropped permit on the test thread also lets teardown continue.
            let _released = permit_publication.recv();
        });
        let started = native.start(Vec::new()).unwrap();
        observe_park.recv().unwrap();
        assert!(native.is_service_parked());
        assert!(
            services.source_inboxes_are_locked(),
            "park must not be visible with an empty inbox"
        );
        resume.send(()).unwrap();
        let owner = crate::ExecutionProgressOwner {
            workspace: None,
            activation: native.identity(),
        };
        let frontier = crate::SourceProgressFrontier {
            owners: &[owner],
            resumes: &[owner],
            retry_parked: &[],
            callbacks: None,
        };
        // The source pump observed Parked and elected no independent producer.
        // It must see the actual request and finish the command, not report EOF.
        let crate::SourceWait::Progress(crate::ExecutionProgress::Query(demand)) =
            services.next_source(&frontier, &[])
        else {
            panic!("the parked native command lost its published query");
        };
        assert!(
            demand
                .serve(|input| machine.serve_execution_query(input))
                .is_ok()
        );
        let crate::SourceWait::Progress(crate::ExecutionProgress::Reply(reply)) =
            services.next_source(&frontier, &[])
        else {
            panic!("expected the retained query reply");
        };
        assert!(started.try_complete().unwrap().is_none());
        assert!(reply.try_deliver().is_ok());
        native_ready(execution, native.identity());
        let observed = started.try_complete().unwrap().unwrap().unwrap();
        assert_eq!(
            observed.stop,
            Some(super::super::ActivationStop::Returned),
            "fault: {:?}",
            observed.fault
        );
        let raw = observed.returned.unwrap();
        let descriptor = raw.bytes(0).unwrap();
        assert_eq!(u64::from_le_bytes(descriptor[0..8].try_into().unwrap()), 2);
        let address = u64::from_le_bytes(descriptor[8..16].try_into().unwrap());
        let mut text = [0; 2];
        machine.memory.read(address, &mut text).unwrap();
        assert_eq!(&text, b"73");
        assert_eq!(
            cells.query(code, |runtime| runtime.literal_s64(code)),
            Ok(73)
        );
    });
}

#[test]
fn native_worker_panic_reports_original_cause_to_the_pending_command() {
    with_native_code_query(|execution, _, native, _, _| {
        let services = execution.services();
        services.after_next_guest_park(|| panic!("fault while publishing the native query"));
        let started = native.start(Vec::new()).unwrap();
        native_ready(execution, native.identity());
        let fault = started.try_complete().unwrap_err();
        assert_eq!(
            fault.message,
            "the native activation owner panicked: fault while publishing the native query"
        );
        assert_eq!(native.observe().unwrap_err().message, fault.message);
    });
}

#[test]
fn source_wait_distinguishes_blocked_publishers_from_a_closed_route() {
    let execution = crate::CompilationExecution::default();
    let services = execution.services();
    let owner = crate::ExecutionProgressOwner {
        workspace: None,
        activation: super::super::ActivationIdentity::fresh(),
    };
    let route = services.register(owner).unwrap();
    let frontier = crate::SourceProgressFrontier {
        owners: &[owner],
        resumes: &[],
        retry_parked: &[],
        callbacks: None,
    };
    assert!(matches!(
        services.next_source(&frontier, &[]),
        crate::SourceWait::Blocked
    ));
    drop(route);
    assert!(matches!(
        services.next_source(&frontier, &[owner]),
        crate::SourceWait::Closed
    ));
}

#[test]
fn native_code_view_mutation_is_shared_and_recaptures_a_successor() {
    super::super::placement_tests::with_compiler_records(|source_image, records| {
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store
            .publish(crate::code_fixtures::expression(
                jai_base::UnitId(902),
                jai_base::FileId(902),
                b"73",
            ))
            .unwrap();
        let owned = crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        };
        let code = crate::CodeValue::Code(owned);
        let store = Rc::new(RefCell::new(store));
        let cells = crate::CodeCells {
            destination: Some(Rc::clone(&store)),
            stores: Rc::new(BTreeMap::from([(code.owner(), store)])),
        };
        let original = source_image.semantic.unwrap();
        let mut stores = original.semantic_stores_builder();
        let code_type = stores.types.intern(Type::Primitive(PrimitiveType::Code));
        let string = stores.types.intern(Type::Primitive(PrimitiveType::String));
        let s64 = stores.types.intern(Type::Primitive(PrimitiveType::S64));
        let node = records.record_type("Code_Node").unwrap();
        let literal = records.record_type("Code_Literal").unwrap();
        let node_pointer = stores.types.intern(Type::Pointer {
            pointee: node,
            typed: true,
        });
        let literal_pointer = stores.types.intern(Type::Pointer {
            pointee: literal,
            typed: true,
        });
        let nodes_type = stores.types.intern(Type::ArrayView {
            element: node_pointer,
        });
        let code_constant = stores.constants.intern(ConstantValue::Code {
            owner: owned.owner,
            handle: owned.handle,
        });
        let replacement = stores.constants.intern(ConstantValue::Integer(89.into()));
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut machine = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let offset =
            super::super::placement_tests::literal_word_offset(&mut machine, source_image, literal);
        let mut builder = FunctionBuilder::new(
            SignatureId(1),
            signature(Vec::new(), vec![
                s64,
                s64,
                node_pointer,
                node_pointer,
                string,
                string,
            ]),
        );
        builder.set_runtime(false);
        let entry = builder.create_block();
        let resume = builder.create_block();
        let value = builder
            .append_constant(entry, code_type, code_constant, None)
            .unwrap();
        let first = builder
            .append_compile_time_values(
                entry,
                &[node_pointer, nodes_type],
                jai_jir::CompileTimeOp::CompilerGetNodes { code: value },
                None,
            )
            .unwrap()[0];
        let repeated = builder
            .append_compile_time_values(
                entry,
                &[node_pointer, nodes_type],
                jai_jir::CompileTimeOp::CompilerGetNodes { code: value },
                None,
            )
            .unwrap()[0];
        let literal_value = builder
            .append_cast(entry, literal_pointer, first, CastKind::Pointer, None)
            .unwrap();
        let literal_place = builder
            .append_project_dereference(entry, literal_value, literal, 8, None)
            .unwrap();
        let field = builder
            .append_project_member(
                entry,
                literal_place,
                jai_jir::MemberProjection::new("_s64", s64, offset),
                None,
            )
            .unwrap();
        let before = builder.append_load(entry, field, None).unwrap();
        let replacement = builder
            .append_constant(entry, s64, replacement, None)
            .unwrap();
        builder
            .append_store(entry, field, replacement, None)
            .unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Suspend {
                    dependency: "retain-code-view".into(),
                    resume,
                    resume_arguments: Vec::new(),
                },
                None,
            )
            .unwrap();
        let repeated_literal = builder
            .append_cast(resume, literal_pointer, repeated, CastKind::Pointer, None)
            .unwrap();
        let repeated_place = builder
            .append_project_dereference(resume, repeated_literal, literal, 8, None)
            .unwrap();
        let repeated_field = builder
            .append_project_member(
                resume,
                repeated_place,
                jai_jir::MemberProjection::new("_s64", s64, offset),
                None,
            )
            .unwrap();
        let after = builder.append_load(resume, repeated_field, None).unwrap();
        let successor = builder
            .append_compile_time_value(
                resume,
                code_type,
                jai_jir::CompileTimeOp::CompilerGetCode {
                    root: first,
                    scope: value,
                },
                None,
            )
            .unwrap();
        let original_text = builder
            .append_compile_time_value(
                resume,
                string,
                jai_jir::CompileTimeOp::CompilerCodeToString { code: value },
                None,
            )
            .unwrap();
        let successor_text = builder
            .append_compile_time_value(
                resume,
                string,
                jai_jir::CompileTimeOp::CompilerCodeToString { code: successor },
                None,
            )
            .unwrap();
        builder
            .set_terminator(
                resume,
                Terminator::Return {
                    values: vec![
                        before,
                        after,
                        first,
                        repeated,
                        original_text,
                        successor_text,
                    ],
                },
                None,
            )
            .unwrap();
        let mut bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            code_cells: Some(cells.clone()),
            ..Default::default()
        };
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let frozen = jai_jir::FrozenSemanticImage::from_functions(
            stores.finish(),
            *source_image.target,
            original.execution_owner(),
            [],
            [pin.clone()],
            bodies.functions.values(),
        )
        .unwrap();
        let image = Image {
            owner: frozen.semantic_store_owner(),
            types: frozen.types(),
            aggregates: frozen.aggregates(),
            constants: frozen.constants(),
            semantic: Some(&frozen),
            ..*source_image
        };
        let inputs = bodies.execution_inputs(&image);
        let activation = machine
            .prepare_start(start_input(Rc::clone(&inputs), key(1)))
            .unwrap();
        let product = inputs.executable_product(&key(1));
        machine
            .bind_execution_services(product.service_owner().unwrap(), inputs.as_ref())
            .unwrap();
        let native = NativeActivation::spawn(
            &execution,
            machine.detach_unentered(activation).unwrap(),
            &execution.native_execution_context().unwrap(),
        )
        .unwrap();
        let started = native.start(Vec::new()).unwrap();
        loop {
            match execution
                .services()
                .next()
                .expect("native Code view progress")
            {
                crate::ExecutionProgress::Query(demand) => {
                    assert!(
                        demand
                            .serve(|input| machine.serve_execution_query(input))
                            .is_ok()
                    );
                },
                crate::ExecutionProgress::NativeReady(identity) => {
                    assert_eq!(identity.activation, native.identity());
                    break;
                },
                crate::ExecutionProgress::Compiler(_) => panic!("unexpected workspace request"),
                crate::ExecutionProgress::CompilationService(_) => {
                    panic!("the Code view operation admitted no independent callback")
                },
                crate::ExecutionProgress::Reply(reply) => {
                    assert!(reply.try_deliver().is_ok());
                },
            }
        }
        let suspended = started.try_complete().unwrap().unwrap().unwrap();
        assert!(matches!(
            suspended.stop,
            Some(super::super::ActivationStop::Dependency(_))
        ));
        let resumed = native
            .advance(ResumeRequest {
                expected_program: None,
                input: ResumeInput::Dependency,
            })
            .unwrap();
        loop {
            match execution
                .services()
                .next()
                .expect("resumed Code view progress")
            {
                crate::ExecutionProgress::Query(demand) => {
                    assert!(
                        demand
                            .serve(|input| machine.serve_execution_query(input))
                            .is_ok()
                    );
                },
                crate::ExecutionProgress::NativeReady(identity) => {
                    assert_eq!(identity.activation, native.identity());
                    break;
                },
                crate::ExecutionProgress::Compiler(_) => panic!("unexpected workspace request"),
                crate::ExecutionProgress::CompilationService(_) => {
                    panic!("the resumed Code view admitted no independent callback")
                },
                crate::ExecutionProgress::Reply(reply) => {
                    assert!(reply.try_deliver().is_ok());
                },
            }
        }
        let observed = resumed.try_complete().unwrap().unwrap().unwrap();
        assert_eq!(
            observed.stop,
            Some(super::super::ActivationStop::Returned),
            "{:?}",
            observed.fault
        );
        let returned = observed.returned.unwrap();
        assert_eq!(returned.bytes(0).unwrap(), &73_i64.to_le_bytes());
        assert_eq!(returned.bytes(1).unwrap(), &89_i64.to_le_bytes());
        assert_eq!(returned.bytes(2).unwrap(), returned.bytes(3).unwrap());
        assert_ne!(returned.bytes(2).unwrap(), &[0; 8]);
        for (index, expected) in [(4, b"73".as_slice()), (5, b"89".as_slice())] {
            let descriptor = returned.bytes(index).unwrap();
            assert_eq!(
                u64::from_le_bytes(descriptor[..8].try_into().unwrap()),
                expected.len() as u64
            );
            let address = u64::from_le_bytes(descriptor[8..16].try_into().unwrap());
            let mut actual = vec![0; expected.len()];
            machine.memory.read(address, &mut actual).unwrap();
            assert_eq!(actual, expected);
        }
        let node_address = u64::from_le_bytes(returned.bytes(2).unwrap().try_into().unwrap());
        drop(native);
        execution.finish_callbacks();
        let mut retained_value = [0; 8];
        machine
            .memory
            .read(node_address + offset, &mut retained_value)
            .unwrap();
        assert_eq!(
            i64::from_le_bytes(retained_value),
            89,
            "the shared ordinary view remains live after the native owner quiesces"
        );
        assert_eq!(
            cells.query(code, |runtime| runtime.literal_s64(code)),
            Ok(73)
        );
    });
}

#[test]
fn waiting_native_owners_keep_their_pthreads_when_a_terminal_owner_is_reused() {
    waiting_native_owner_reuse(false);
}

#[test]
fn waiting_native_owners_keep_their_pthreads_when_the_later_owner_is_reused() {
    waiting_native_owner_reuse(true);
}

fn waiting_native_owner_reuse(reuse_second: bool) {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Default::default()
    };
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 73, "child"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let dropped = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    inputs
        .executable_product(&key(1))
        .service_owner()
        .unwrap()
        .register_owned_native_resource(super::super::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 1,
                dropped: std::sync::Arc::clone(&dropped),
            },
        ))
        .unwrap();
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let first = prepare_native(&mut machine, &execution, Rc::clone(&inputs), key(1));
    let first_wait = first.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert!(matches!(
        first_wait.stop,
        Some(super::super::ActivationStop::Dependency(_))
    ));
    let second = prepare_native(&mut machine, &execution, Rc::clone(&inputs), key(1));
    assert_eq!(first.identity(), second.identity());
    let second_wait = second.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert_ne!(second_wait.thread, first_wait.thread);
    let resume = || ResumeRequest {
        expected_program: None,
        input: ResumeInput::Dependency,
    };
    let (terminal, terminal_thread, waiting, waiting_thread) = if reuse_second {
        (&second, second_wait.thread, &first, first_wait.thread)
    } else {
        (&first, first_wait.thread, &second, second_wait.thread)
    };
    let returned = terminal.advance(resume()).unwrap().wait().unwrap().unwrap();
    assert_eq!(returned.thread, terminal_thread);
    assert!(dropped.lock().unwrap().is_empty());
    assert_eq!(returned.stop, Some(super::super::ActivationStop::Returned));
    assert_eq!(
        i64::from_le_bytes(
            returned
                .returned
                .unwrap()
                .bytes(0)
                .unwrap()
                .try_into()
                .unwrap()
        ),
        73
    );
    let third = prepare_native(&mut machine, &execution, Rc::clone(&inputs), key(1));
    let third_wait = third.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert_eq!(third_wait.thread, terminal_thread);
    assert!(matches!(
        third_wait.stop,
        Some(super::super::ActivationStop::Dependency(_))
    ));

    // Observing an old result cannot relinquish the new producer's reservation.
    assert_eq!(
        terminal.observe().unwrap().wait().unwrap().stop,
        Some(super::super::ActivationStop::Returned)
    );
    let fourth = prepare_native(&mut machine, &execution, inputs, key(1));
    let fourth_wait = fourth.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert_ne!(fourth_wait.thread, third_wait.thread);
    assert_ne!(fourth_wait.thread, waiting_thread);
    for (native, thread) in [
        (waiting, waiting_thread),
        (&third, third_wait.thread),
        (&fourth, fourth_wait.thread),
    ] {
        let returned = native.advance(resume()).unwrap().wait().unwrap().unwrap();
        assert_eq!(returned.thread, thread);
        assert_eq!(returned.stop, Some(super::super::ActivationStop::Returned));
        assert_eq!(
            i64::from_le_bytes(
                returned
                    .returned
                    .unwrap()
                    .bytes(0)
                    .unwrap()
                    .try_into()
                    .unwrap()
            ),
            73
        );
    }
    assert_eq!(*dropped.lock().unwrap(), [1]);
    execution.finish_callbacks();
}

#[test]
fn native_owner_reuse_preserves_each_producers_instruction_count() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 73, "child"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let first = prepare_native(&mut machine, &execution, Rc::clone(&inputs), key(1));
    first.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    let returned = first
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::Dependency,
        })
        .unwrap()
        .wait()
        .unwrap()
        .unwrap();
    assert_eq!(returned.stop, Some(super::super::ActivationStop::Returned));
    assert!(returned.instructions > 0);

    let second = prepare_native(&mut machine, &execution, inputs, key(1));
    let prepared = second.observe().unwrap().wait().unwrap();
    assert_eq!(prepared.thread, returned.thread);
    assert!(prepared.stop.is_none());
    assert_eq!(prepared.instructions, 0);
    let waiting = second.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    assert!(matches!(
        waiting.stop,
        Some(super::super::ActivationStop::Dependency(_))
    ));
    assert_ne!(waiting.instructions, returned.instructions);
    assert_eq!(
        first.observe().unwrap().wait().unwrap().instructions,
        returned.instructions
    );
    assert_eq!(
        second.observe().unwrap().wait().unwrap().instructions,
        waiting.instructions
    );
    execution.finish_callbacks();
}

#[test]
fn native_owner_reuse_does_not_cross_worlds_in_the_same_compilation() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 89, "child"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let new_machine = || {
        Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap()
    };
    let mut first_world = new_machine();
    let mut second_world = new_machine();
    let first = prepare_native(&mut first_world, &execution, Rc::clone(&inputs), key(1));
    first.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    let returned = first
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::Dependency,
        })
        .unwrap()
        .wait()
        .unwrap()
        .unwrap();
    assert_eq!(returned.stop, Some(super::super::ActivationStop::Returned));
    let second = prepare_native(&mut second_world, &execution, inputs, key(1));
    let prepared = second.observe().unwrap().wait().unwrap();
    assert_ne!(prepared.thread, returned.thread);
    assert!(prepared.stop.is_none());
    assert!(matches!(
        second
            .start(Vec::new())
            .unwrap()
            .wait()
            .unwrap()
            .unwrap()
            .stop,
        Some(super::super::ActivationStop::Dependency(_))
    ));
    execution.finish_callbacks();
}

#[test]
fn native_owner_progress_keeps_the_same_activation_and_original_resume_request() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 73, "child"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let source = Rc::downgrade(&inputs);
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let memory = machine.memory.clone();
    let activation = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let identity = activation.identity(&machine).unwrap();
    let unentered = machine.detach_unentered(activation).unwrap();
    let native = NativeActivation::spawn(
        &execution,
        unentered,
        &execution.native_execution_context().unwrap(),
    )
    .unwrap();
    assert_eq!(native.identity(), identity);
    drop(inputs);
    drop(machine);
    assert!(source.upgrade().is_none());

    let prepared = native.observe().unwrap();
    native_ready(&execution, identity);
    let prepared = prepared.try_complete().unwrap().unwrap();
    assert!(prepared.stop.is_none());
    assert!(prepared.returned.is_none());
    let wrong_start = native
        .start(vec![
            super::super::ExecutionArgument::scalar(&13_i64.to_le_bytes()).unwrap(),
        ])
        .unwrap();
    native_ready(&execution, identity);
    let refused = wrong_start.try_complete().unwrap().unwrap().unwrap_err();
    assert_eq!(
        *refused.reason,
        super::super::StartRefusal::WrongArgumentCount {
            expected: 0,
            actual: 1
        }
    );
    assert_eq!(
        refused.input[0]
            .admit(&memory)
            .representation()
            .initialized_bytes(0..8)
            .unwrap(),
        &13_i64.to_le_bytes()
    );
    let started = native.start(Vec::new()).unwrap();
    native_ready(&execution, identity);
    let observation = started.try_complete().unwrap().unwrap().unwrap();
    assert_eq!(observation.activation, identity);
    assert!(matches!(
        observation.stop,
        Some(super::super::ActivationStop::Dependency(wait)) if wait.name == "child"
    ));
    let wrong = ResumeRequest {
        expected_program: None,
        input: ResumeInput::ApplyCapturedReply,
    };
    let refused = native.advance(wrong).unwrap();
    native_ready(&execution, identity);
    let refused = refused.try_complete().unwrap().unwrap().unwrap_err();
    assert!(matches!(
        refused.input.input,
        ResumeInput::ApplyCapturedReply
    ));
    assert_eq!(*refused.reason, super::super::ResumeRefusal::WrongWaitKind);
    let completed = native
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::Dependency,
        })
        .unwrap();
    native_ready(&execution, identity);
    let completed = completed.try_complete().unwrap().unwrap().unwrap();
    assert_eq!(completed.stop, Some(super::super::ActivationStop::Returned));
    let returned = completed.returned.unwrap();
    execution.finish_callbacks();
    let refused = native
        .start(vec![
            super::super::ExecutionArgument::scalar(&[7, 19]).unwrap(),
        ])
        .unwrap_err();
    assert_eq!(
        refused.input[0]
            .admit(&memory)
            .representation()
            .initialized_bytes(0..2)
            .unwrap(),
        &[7, 19]
    );
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        73
    );
    assert!(execution.services().next().is_none());
}

#[test]
fn native_owner_keeps_the_original_applied_effect_reply_and_later_source_fault() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        callback_output_fault_body(&mut fixture, 1, b"native-owned output\n"),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let native = NativeActivation::spawn(
        &execution,
        machine.detach_unentered(activation).unwrap(),
        &execution.native_execution_context().unwrap(),
    )
    .unwrap();
    let started = native.start(Vec::new()).unwrap().wait().unwrap().unwrap();
    let wait = match started.stop {
        Some(super::super::ActivationStop::HostEffect(wait)) => wait,
        other => panic!("expected the original output wait, got {other:?}"),
    };
    assert!(
        started
            .host_reply
            .as_ref()
            .unwrap()
            .same_slot(&wait.reply_slot)
    );
    let mut provider = crate::LocalEffectProvider::new(crate::OutputPolicy::Allow);
    let reply = provider.perform(wait.request).unwrap();
    *wait.reply_slot.try_write().unwrap() = Some(crate::HostCompletion::Returned(Ok(reply)));
    let failed = native
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::ApplyCapturedReply,
        })
        .unwrap()
        .wait()
        .unwrap()
        .unwrap();
    assert_eq!(failed.stop, Some(super::super::ActivationStop::Failed));
    let fault = failed.fault.unwrap();
    assert_eq!(fault.message, "assertion failed");
    assert_eq!(
        fault
            .trace
            .last()
            .and_then(super::super::ExecutionSite::source_span),
        Some(jai_jir::SourceSpan {
            file: jai_base::FileId(0),
            range: jai_base::TextRange::new(0, 1),
        })
    );
    assert!(
        failed
            .applied_reply
            .as_ref()
            .unwrap()
            .same_slot(&wait.reply_slot)
    );
    let refused = native
        .advance(ResumeRequest {
            expected_program: None,
            input: ResumeInput::ApplyCapturedReply,
        })
        .unwrap()
        .wait()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        refused.input.input,
        ResumeInput::ApplyCapturedReply
    ));
    let observed = native.observe().unwrap().wait().unwrap();
    let observed_fault = observed.fault.unwrap();
    assert_eq!(observed_fault.message, fault.message);
    assert_eq!(observed_fault.trace, fault.trace);
    assert!(
        observed
            .applied_reply
            .as_ref()
            .unwrap()
            .same_slot(&wait.reply_slot)
    );
    assert_eq!(
        jai_comptime_protocol::EffectProvider::log(&provider)
            .records()
            .len(),
        1
    );
    execution.finish_callbacks();
}

#[test]
fn compilation_retirement_drains_admitted_commands_after_the_producer_route_drops() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 89, "retire"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let native = NativeActivation::spawn(
        &execution,
        machine.detach_unentered(activation).unwrap(),
        &execution.native_execution_context().unwrap(),
    )
    .unwrap();
    let started = native.start(Vec::new()).unwrap();
    let observed = native.observe().unwrap();
    drop(native);
    execution.finish_callbacks();
    assert!(matches!(
        started.wait().unwrap().unwrap().stop,
        Some(super::super::ActivationStop::Dependency(wait)) if wait.name == "retire"
    ));
    assert!(matches!(
        observed.wait().unwrap().stop,
        Some(super::super::ActivationStop::Dependency(wait)) if wait.name == "retire"
    ));
    assert!(execution.services().next().is_none());
}

#[test]
fn retired_compilation_refuses_native_entry_without_consuming_prepared_work() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let retired = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&retired),
    )
    .unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let identity = activation.identity(&machine).unwrap();
    let unentered = machine.detach_unentered(activation).unwrap();
    retired.finish_callbacks();
    let refused = match NativeActivation::spawn(
        &retired,
        unentered,
        &retired.native_execution_context().unwrap(),
    ) {
        Err(refused) => refused,
        result => panic!("expected pre-entry refusal, got {result:?}"),
    };
    let (machine, activation, _) = refused.input.into_local();
    assert_eq!(activation.identity(&machine), Ok(identity));
    assert!(activation.check_start(&machine).is_ok());
}

#[test]
fn native_owner_refuses_another_compilation_even_when_the_policy_is_shared() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let original = Rc::new(crate::CompilationExecution::default());
    let other = crate::CompilationExecution::new(Arc::clone(original.policy()));
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&original),
    )
    .unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let identity = activation.identity(&machine).unwrap();
    let refused = match NativeActivation::spawn(
        &other,
        machine.detach_unentered(activation).unwrap(),
        &other.native_execution_context().unwrap(),
    ) {
        Err(refused) => refused,
        result => panic!("expected another-compilation refusal, got {result:?}"),
    };
    assert!(refused.reason.message.contains("another compilation"));
    let refused = match NativeActivation::spawn(
        &original,
        *refused.input,
        &other.native_execution_context().unwrap(),
    ) {
        Err(refused) => refused,
        result => panic!("expected another-compilation context refusal, got {result:?}"),
    };
    assert!(
        refused
            .reason
            .message
            .contains("execution context belongs to another compilation")
    );
    let native = NativeActivation::spawn(
        &original,
        *refused.input,
        &original.native_execution_context().unwrap(),
    )
    .unwrap();
    let prepared = native.observe().unwrap();
    native_ready(&original, identity);
    assert!(prepared.try_complete().unwrap().unwrap().stop.is_none());
    original.finish_callbacks();
}
